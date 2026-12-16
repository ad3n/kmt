package db

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ad3n/kmt/v3/pkg/config"
)

var (
	dumpReaderPool = sync.Pool{
		New: func() any {
			return bufio.NewReaderSize(nil, 64*1024)
		},
	}

	reReference = regexp.MustCompile(`fkey|fk|foreign|foreign_key|foreignkey|foreignk|pkey|pk`)
	reForeign   = regexp.MustCompile(`fkey|fk|foreign|foreign_key|foreignkey|foreignk`)

	ddlReplacer = strings.NewReplacer(
		CREATE_TABLE, SECURE_CREATE_TABLE,
		CREATE_SEQUENCE, SECURE_CREATE_SEQUENCE,
		CREATE_INDEX, SECURE_CREATE_INDEX,
		CREATE_UNIQUE_INDEX, SECURE_CREATE_UNIQUE_INDEX,
	)
)

type (
	Table struct {
		db      *sql.DB
		config  *config.Connection
		command string
	}

	dumpInserts struct {
		quote      byte
		escapes    bool
		continuing bool
		seen       bool
	}

	dumpErrorOutput struct {
		text strings.Builder
	}

	Ddl struct {
		Definition *Migration
		Reference  *Migration
		ForeignKey *Migration
		HasInsert  bool
	}
)

func NewTable(command string, config *config.Connection, db *sql.DB) *Table {
	return &Table{command: command, config: config, db: db}
}

func (t *Table) Detail(schema, table string) (map[string]*Column, error) {
	rows, err := t.db.Query(fmt.Sprintf(QUERY_DESCRIBE_TABLE, schema, table))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	result := make(map[string]*Column)

	for rows.Next() {
		column := Column{}
		if err := rows.Scan(&column.Name, &column.DefaultValue, &column.NullableText, &column.DataType); err != nil {
			return nil, err
		}

		column.Nullable = column.NullableText != "no"

		result[column.Name] = &column
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	return result, nil
}

func (t *Table) GenerateContext(ctx context.Context, name string, insertUp, insertDown io.StringWriter) (*Ddl, error) {
	schemaOnly := insertUp == nil
	options := []string{
		"--no-comments",
		"--no-publications",
		"--no-security-labels",
		"--no-subscriptions",
		"--no-tablespaces",
		"--no-unlogged-table-data",
		"--no-owner",
		"--if-exists",
		"--no-privileges",
		"--no-blobs",
		"--clean",
		"--username", t.config.User,
		"--port", strconv.Itoa(t.config.Port),
		"--host", t.config.Host,
		"--table", name,
		t.config.Name,
	}

	if !schemaOnly {
		options = append(options, "--inserts")
	}

	if schemaOnly {
		options = append(options, "--schema-only")
	}

	var primaryKey string
	if !schemaOnly {
		var err error
		primaryKey, err = t.primaryKey(ctx, name)
		if err != nil {
			return nil, fmt.Errorf("read primary key for table %s: %w", name, err)
		}

		if primaryKey == name {
			primaryKey = ""
		}
	}

	cli := exec.CommandContext(ctx, t.command, options...)
	cli.WaitDelay = time.Second
	cli.Env = append(os.Environ(), "PGPASSWORD="+t.config.Password)

	stdout, err := cli.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("read pg_dump output for table %s: %w", name, err)
	}

	var upScript strings.Builder
	var downScript strings.Builder
	var upReferenceScript strings.Builder
	var downReferenceScript strings.Builder
	var upForeignScript strings.Builder
	var downForeignScript strings.Builder

	var stderr dumpErrorOutput
	cli.Stderr = &stderr
	if err := cli.Start(); err != nil {
		return nil, fmt.Errorf("start pg_dump for table %s: %w", name, errors.Join(ctx.Err(), err))
	}

	stopClosing := context.AfterFunc(ctx, func() {
		_ = stdout.Close()
	})
	defer stopClosing()

	reader := acquireDumpReader(stdout)
	defer releaseDumpReader(reader)

	var readErr, writeErr error
	var pendingAlter []byte
	var inserts dumpInserts
	for {
		var line []byte
		line, readErr = readDumpBytes(reader)
		if readErr != nil {
			if len(pendingAlter) != 0 {
				upScript.Write(pendingAlter)
				upScript.WriteByte('\n')
			}

			break
		}

		if len(pendingAlter) != 0 {
			alter := pendingAlter
			pendingAlter = pendingAlter[:0]
			if bytes.Contains(line, []byte(ADD_CONSTRAINT)) {
				target := &upReferenceScript
				if bytes.Contains(line, []byte(FOREIGN_KEY)) {
					target = &upForeignScript
				}

				target.Write(alter)
				target.WriteByte('\n')
				target.Write(line)
				target.WriteByte('\n')

				continue
			}

			upScript.Write(alter)
			upScript.WriteByte('\n')
		}

		if inserts.continuing || bytes.HasPrefix(line, []byte(INSERT_INTO)) {
			writeErr = inserts.write(line, name, primaryKey, insertUp, insertDown)
			if writeErr != nil {
				break
			}

			continue
		}

		if t.skip(line) {
			continue
		}

		if t.downScript(line) {
			target := &downScript
			if t.downReferenceScript(line) {
				target = &downReferenceScript
				if t.downForeignkey(line) {
					target = &downForeignScript
				}
			}

			target.Write(line)
			target.WriteByte('\n')

			continue
		}

		if bytes.Contains(line, []byte(ALTER_TABLE)) {
			pendingAlter = append(pendingAlter, line...)

			continue
		}

		upScript.Write(line)
		upScript.WriteByte('\n')
	}

	if writeErr != nil || readErr != io.EOF {
		killErr := cli.Process.Kill()
		if errors.Is(killErr, os.ErrProcessDone) {
			killErr = nil
		}

		waitErr := cli.Wait()
		if writeErr != nil {
			return nil, fmt.Errorf("write data migration for table %s: %w", name, errors.Join(writeErr, ctx.Err(), killErr, waitErr))
		}

		return nil, fmt.Errorf("read pg_dump table %s: %w", name, errors.Join(ctx.Err(), readErr, killErr, waitErr))
	}

	waitErr := cli.Wait()
	if err := errors.Join(ctx.Err(), waitErr); err != nil {
		message := strings.TrimSpace(stderr.text.String())
		if t.config.Password != "" {
			message = strings.ReplaceAll(message, t.config.Password, "[redacted]")
		}

		return nil, fmt.Errorf("pg_dump table %s: %w: %s", name, err, message)
	}

	if inserts.continuing {
		return nil, fmt.Errorf("pg_dump table %s: incomplete INSERT statement", name)
	}

	return &Ddl{
		HasInsert: inserts.seen,
		Definition: &Migration{
			UpScript:   ddlReplacer.Replace(upScript.String()),
			DownScript: downScript.String(),
		},
		Reference: &Migration{
			UpScript:   upReferenceScript.String(),
			DownScript: downReferenceScript.String(),
		},
		ForeignKey: &Migration{
			UpScript:   upForeignScript.String(),
			DownScript: downForeignScript.String(),
		},
	}, nil
}

func (d *dumpInserts) write(line []byte, name, primaryKey string, up, down io.StringWriter) error {
	first := !d.continuing
	d.seen = true
	d.quote, d.escapes = insertQuoteState(line, d.quote, d.escapes)
	d.continuing = d.quote != 0 || !bytes.HasSuffix(bytes.TrimSpace(line), []byte(SQL_INSERT_INTO_CLOSE))
	if !first {
		if err := writeDumpStrings(up, "\n"); err != nil {
			return err
		}
	}

	if err := writeDumpBytes(up, line); err != nil {
		return err
	}

	if !d.continuing {
		if err := writeDumpStrings(up, "\n"); err != nil {
			return err
		}
	}

	if !first || primaryKey == "" || down == nil {
		return nil
	}

	if err := writeDumpStrings(down, "DELETE FROM ", name, " WHERE ", primaryKey, " = "); err != nil {
		return err
	}

	if err := writeDumpBytes(down, keyValue(line, name, !d.continuing)); err != nil {
		return err
	}

	return writeDumpStrings(down, ";\n")
}

func writeDumpBytes(writer io.StringWriter, data []byte) error {
	w, ok := writer.(*bufio.Writer)
	if !ok {
		return writeDumpStrings(writer, string(data))
	}

	n, err := w.Write(data)
	if err != nil {
		return err
	}

	if n != len(data) {
		return io.ErrShortWrite
	}

	return nil
}

func writeDumpStrings(writer io.StringWriter, parts ...string) error {
	if writer == nil {
		return nil
	}

	for _, part := range parts {
		n, err := writer.WriteString(part)
		if err != nil {
			return err
		}

		if n != len(part) {
			return io.ErrShortWrite
		}
	}

	return nil
}

func acquireDumpReader(source io.Reader) *bufio.Reader {
	reader := dumpReaderPool.Get().(*bufio.Reader)
	reader.Reset(source)

	return reader
}

func releaseDumpReader(reader *bufio.Reader) {
	reader.Reset(nil)
	dumpReaderPool.Put(reader)
}

func readDumpBytes(reader *bufio.Reader) ([]byte, error) {
	line, err := reader.ReadSlice('\n')
	if err == bufio.ErrBufferFull {
		full := bytes.Clone(line)
		for err == bufio.ErrBufferFull {
			line, err = reader.ReadSlice('\n')
			full = append(full, line...)
		}

		line = full
	}

	if len(line) > 0 && (err == nil || err == io.EOF) {
		return bytes.TrimSuffix(line, []byte("\n")), nil
	}

	return nil, err
}

func (t *Table) primaryKey(ctx context.Context, name string) (string, error) {
	schema, table, qualified := strings.Cut(name, ".")
	if !qualified || strings.Contains(table, ".") {
		return "", nil
	}

	var pk string
	err := t.db.QueryRowContext(ctx, fmt.Sprintf(QUERY_GET_PRIMARY_KEY, schema, table)).Scan(&pk)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}

	return pk, err
}

func (w *dumpErrorOutput) Write(p []byte) (int, error) {
	const limit = 32 * 1024
	n := min(len(p), limit-w.text.Len())
	w.text.Write(p[:n])

	return len(p), nil
}

func keyValue(line []byte, name string, between bool) []byte {
	start, end, _ := strings.Cut(SQL_INSERT_INTO_START, "%s")
	afterStart, startOK := bytes.CutPrefix(line, []byte(start))
	afterName, nameOK := bytes.CutPrefix(afterStart, []byte(name))
	afterEnd, endOK := bytes.CutPrefix(afterName, []byte(end))
	if startOK && nameOK && endOK {
		line = afterEnd
	}

	if between {
		line = bytes.TrimSuffix(line, []byte(SQL_INSERT_INTO_CLOSE))
	}

	return firstValue(line)
}

func firstValue(values []byte) []byte {
	inQuote := false
	for i, r := range values {
		switch r {
		case '\'':
			inQuote = !inQuote
		case ',':
			if !inQuote {
				return bytes.TrimSpace(values[:i])
			}
		}
	}

	return bytes.TrimSpace(values)
}

func (Table) skip(line []byte) bool {
	return len(line) == 0 ||
		bytes.HasPrefix(line, []byte("--")) ||
		bytes.HasPrefix(line, []byte("SET ")) ||
		bytes.HasPrefix(line, []byte("SELECT ")) ||
		bytes.HasPrefix(line, []byte("\\connect ")) ||
		bytes.HasPrefix(line, []byte("\\copy ")) ||
		bytes.HasPrefix(line, []byte("\\restrict ")) ||
		bytes.HasPrefix(line, []byte("\\setrestrict ")) ||
		bytes.HasPrefix(line, []byte("\\unrestrict "))
}

func (Table) downScript(line []byte) bool {
	return bytes.Contains(line, []byte("DROP"))
}

func (Table) downReferenceScript(line []byte) bool {
	return reReference.Match(line)
}

func (Table) downForeignkey(line []byte) bool {
	return reForeign.Match(line)
}

func insertQuoteState(line []byte, quote byte, escapes bool) (byte, bool) {
	for i := 0; i < len(line); i++ {
		c := line[i]
		if quote == 0 {
			if c == '\'' || c == '"' {
				quote = c
				escapes = c == '\'' && i > 0 && (line[i-1] == 'E' || line[i-1] == 'e') &&
					(i == 1 || strings.ContainsRune(" (,\t", rune(line[i-2])))
			}

			continue
		}

		if escapes && c == '\\' {
			i++

			continue
		}

		if c != quote {
			if escapes || len(line)-i < 64 {
				continue
			}

			offset := bytes.IndexByte(line[i:], quote)
			if offset < 0 {
				return quote, escapes
			}

			i += offset
		}

		if i+1 < len(line) && line[i+1] == quote {
			i++

			continue
		}

		quote, escapes = 0, false
	}

	return quote, escapes
}
