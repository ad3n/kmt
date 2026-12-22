package command

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"unicode/utf8"

	"github.com/ad3n/kmt/v3/pkg/config"
	"github.com/ad3n/kmt/v3/pkg/db"
	pg "github.com/pganalyze/pg_query_go/v6"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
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

	opened, err := file.Stat()
	if err != nil {
		return nil, err
	}

	if !os.SameFile(info, opened) || !opened.Mode().IsRegular() {
		return nil, fmt.Errorf("migration file changed: %q", name)
	}

	if opened.Size() > maxAnalysisBytes {
		return nil, fmt.Errorf("%s exceeds the 8 MiB SQL analysis limit", name)
	}

	data = make([]byte, opened.Size()+1)
	n, err := io.ReadFull(file, data)
	if err != nil && !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, io.EOF) {
		return nil, err
	}

	if int64(n) != opened.Size() {
		return nil, fmt.Errorf("migration file size changed: %q", name)
	}

	return data[:n], nil
}

func validSQLText(data []byte) bool {
	return utf8.Valid(data) && bytes.IndexByte(data, 0) < 0
}

func parseSQL(ctx context.Context, data []byte, lint bool) ([]*pg.RawStmt, string, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}

	if !validSQLText(data) {
		return nil, "invalid_encoding", nil
	}

	wire, err := parsePostgres(string(data))
	if ctx.Err() != nil {
		return nil, "", ctx.Err()
	}

	if err != nil {
		return nil, "invalid_sql", nil
	}

	if lint {
		return nil, lintResult(wire), ctx.Err()
	}

	var tree pg.ParseResult
	if err := proto.Unmarshal(wire, &tree); err != nil {
		return nil, "invalid_sql", ctx.Err()
	}

	if len(tree.Stmts) == 0 {
		return nil, "empty_sql", ctx.Err()
	}

	return tree.Stmts, "", ctx.Err()
}

func lintResult(wire []byte) string {
	const parseResultStmts protowire.Number = 2
	for len(wire) > 0 {
		field, kind, n := protowire.ConsumeField(wire)
		if n < 0 {
			return "invalid_sql"
		}

		if field == parseResultStmts && kind == protowire.BytesType {
			return ""
		}

		wire = wire[n:]
	}

	return "empty_sql"
}

func AnalyzeMigrations(ctx context.Context, folder, schema string) (MigrationAnalysis, error) {
	return analyzeMigrations(ctx, folder, schema, false)
}

func LintMigrations(ctx context.Context, folder, schema string) (MigrationAnalysis, error) {
	return analyzeMigrations(ctx, folder, schema, true)
}

func analyzeMigrations(ctx context.Context, folder, schema string, lint bool) (report MigrationAnalysis, err error) {
	dir, err := config.OpenSchemaRoot(folder, schema)
	if err != nil {
		return report, err
	}
	defer func() { err = errors.Join(err, dir.Close()) }()

	files, err := config.ScanMigrationRoot(dir)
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

		row := SQLFile{
			Name: file.Name, Direction: string(file.Direction), Version: file.Version, Bytes: len(data),
		}
		if !lint {
			if err := ctx.Err(); err != nil {
				return report, err
			}

			if count := plainInsertCount(data); count > 0 {
				row.Kinds = map[string]int{"insert_stmt": count}
				row.Statements = count
				row.Risks = []RiskFinding{}
				report.Files = append(report.Files, row)

				continue
			}
		}

		statements, code, err := parseSQL(ctx, data, lint)
		if err != nil {
			return report, err
		}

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

		if lint {
			report.Files = append(report.Files, row)

			continue
		}

		row.Risks = statementRisks(file.Name, statements)
		row.Statements = len(statements)
		row.Kinds = make(map[string]int)
		for _, stmt := range statements {
			node := stmt.Stmt.ProtoReflect()
			field := node.WhichOneof(node.Descriptor().Oneofs().Get(0))
			row.Kinds[string(field.Name())]++
		}

		report.Files = append(report.Files, row)
	}

	return report, ctx.Err()
}
