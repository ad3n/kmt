package command

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"unicode/utf8"

	"github.com/ad3n/kmt/v3/pkg/config"
	"github.com/ad3n/kmt/v3/pkg/db"
	pg "github.com/pganalyze/pg_query_go/v6"
	pgquery "github.com/wasilibs/go-pgquery"
)

const maxAnalysisBytes = 8 << 20

type (
	MigrationAnalysis struct {
		Schema   string              `json:"schema"`
		Files    []SQLFile           `json:"files"`
		Findings []ValidationFinding `json:"findings"`
	}

	SQLFile struct {
		Kinds      map[string]int `json:"statement_types"`
		Name       string         `json:"name"`
		Direction  string         `json:"direction"`
		Risks      []RiskFinding  `json:"risks"`
		Version    uint           `json:"version"`
		Bytes      int            `json:"bytes"`
		Statements int            `json:"statements"`
	}
)

func SchemaContext(ctx context.Context, cfg *config.Migration, connection, schema, table string) ([]db.SchemaObject, error) {
	conn := cfg.Connections[connection]
	if conn == nil {
		return nil, fmt.Errorf("unknown connection %q", connection)
	}

	if _, ok := conn.Schemas[schema]; !ok || schema == "" {
		return nil, fmt.Errorf("schema %q is not configured on %q", schema, connection)
	}

	objects, err := readSchema(ctx, conn, schema, table)
	if err != nil {
		return nil, err
	}

	if table != "" && len(objects) == 0 {
		return nil, fmt.Errorf("table %q does not exist", table)
	}

	return objects, nil
}

func openAnalysisFolder(folder, schema string) (dir *os.Root, err error) {
	if !validMigrationComponent(schema) || schema == ".." {
		return nil, fmt.Errorf("invalid migration schema %q", schema)
	}

	base, err := os.OpenRoot(folder)
	if err != nil {
		return nil, err
	}

	dir, err = base.OpenRoot(schema)
	if closeErr := base.Close(); closeErr != nil {
		if dir != nil {
			return nil, errors.Join(closeErr, dir.Close())
		}

		return nil, errors.Join(err, closeErr)
	}

	return dir, err
}

func readSQL(dir *os.Root, name string) (data []byte, err error) {
	info, err := dir.Lstat(name)
	if err != nil {
		return nil, err
	}

	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("expected regular migration file %q", name)
	}

	file, err := dir.Open(name)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, file.Close()) }()

	data, err = io.ReadAll(io.LimitReader(file, maxAnalysisBytes+1))
	if err != nil {
		return nil, err
	}

	if len(data) > maxAnalysisBytes {
		return nil, fmt.Errorf("%s exceeds the 8 MiB SQL analysis limit", name)
	}

	return data, nil
}

func parseSQL(data []byte) ([]*pg.RawStmt, string) {
	if !utf8.Valid(data) || bytes.IndexByte(data, 0) >= 0 {
		return nil, "invalid_encoding"
	}

	tree, err := pgquery.Parse(string(data))
	if err != nil {
		return nil, "invalid_sql"
	}

	if len(tree.Stmts) == 0 {
		return nil, "empty_sql"
	}

	return tree.Stmts, ""
}

func AnalyzeMigrations(ctx context.Context, folder, schema string) (report MigrationAnalysis, err error) {
	dir, err := openAnalysisFolder(folder, schema)
	if err != nil {
		return report, err
	}
	defer func() { err = errors.Join(err, dir.Close()) }()

	files, err := config.ScanMigrationFiles(filepath.Join(folder, schema))
	if err != nil {
		return report, err
	}

	report.Schema = schema
	report.Files = make([]SQLFile, 0, len(files))
	report.Findings = append([]ValidationFinding{}, validateMigrationFiles(schema, files)...)
	for _, file := range files {
		if err := ctx.Err(); err != nil {
			return report, err
		}

		if file.Counterpart == "" || !strings.HasSuffix(file.Name, ".sql") {
			continue
		}

		data, err := readSQL(dir, file.Name)
		if err != nil {
			return report, err
		}

		statements, code := parseSQL(data)
		if code != "" {
			message := "PostgreSQL parser rejected the SQL"
			switch code {
			case "empty_sql":
				message = "no executable SQL statements"
			case "invalid_encoding":
				message = "expected UTF-8 SQL without NUL bytes"
			}

			report.Findings = append(report.Findings, ValidationFinding{Schema: schema, File: file.Name, Code: code, Message: message})
		}

		row := SQLFile{
			Risks: statementRisks(file.Name, statements),
			Name:  file.Name, Direction: string(file.Direction), Version: file.Version,
			Bytes: len(data), Statements: len(statements), Kinds: make(map[string]int),
		}
		for _, stmt := range statements {
			node := stmt.Stmt.ProtoReflect()
			field := node.WhichOneof(node.Descriptor().Oneofs().Get(0))
			row.Kinds[string(field.Name())]++
		}

		report.Files = append(report.Files, row)
	}

	return report, nil
}
