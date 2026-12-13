package db

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"io"
	"strings"
	"testing"
)

type readFixture struct {
	metadata   bool
	queries    []string
	schemaRows int
}

func (f *readFixture) Connect(context.Context) (driver.Conn, error) {
	return f, nil
}

func (f *readFixture) Driver() driver.Driver {
	return nil
}

func (f *readFixture) Close() error {
	return nil
}

func (f *readFixture) Prepare(string) (driver.Stmt, error) {
	return nil, fmt.Errorf("use context-aware query")
}

func (f *readFixture) Begin() (driver.Tx, error) {
	return nil, fmt.Errorf("use read-only transaction")
}

func (f *readFixture) BeginTx(_ context.Context, options driver.TxOptions) (driver.Tx, error) {
	if !options.ReadOnly {
		return nil, fmt.Errorf("metadata inspection must use a read-only transaction")
	}

	return f, nil
}

func (f *readFixture) Commit() error {
	return nil
}

func (f *readFixture) Rollback() error {
	return nil
}

func (f *readFixture) ExecContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	if query != "SET LOCAL search_path = pg_catalog" || f.schemaRows == 0 {
		return nil, fmt.Errorf("unexpected execution: %s", query)
	}

	return driver.RowsAffected(0), nil
}

func (f *readFixture) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	f.queries = append(f.queries, query)
	switch {
	case strings.HasPrefix(query, "SELECT pg_catalog.to_regclass"):
		if len(args) != 1 || args[0].Value != `"account""history"."schema_migrations"` {
			return nil, fmt.Errorf("unexpected metadata lookup args: %v", args)
		}

		return &readRows{columns: []string{"exists"}, values: [][]driver.Value{{f.metadata}}}, nil
	case query == `SELECT version, dirty FROM "account""history"."schema_migrations" LIMIT 1`:
		return &readRows{columns: []string{"version", "dirty"}, values: [][]driver.Value{{int64(107), true}}}, nil
	case query == "SELECT pg_catalog.current_setting('server_version_num')::integer" && f.schemaRows > 0:
		return &readRows{columns: []string{"version"}, values: [][]driver.Value{{int64(f.schemaRows)}}}, nil
	case strings.HasPrefix(strings.TrimSpace(query), "WITH ns AS") && f.schemaRows > 0:
		if strings.Contains(query, "a.attidentity") != (f.schemaRows >= 100000) ||
			strings.Contains(query, "a.attgenerated") != (f.schemaRows >= 120000) {
			return nil, fmt.Errorf("catalog query uses unsupported attributes for PostgreSQL %d", f.schemaRows)
		}

		if len(args) != 2 || args[0].Value != "public" || args[1].Value != "orders" {
			return nil, fmt.Errorf("unexpected catalog lookup args: %v", args)
		}

		return &readRows{
			columns: []string{"kind", "relation", "name", "definition", "default", "not_null", "special"},
			values: [][]driver.Value{
				{"schema", "", "", "", "", false, ""},
				{"table", "orders", "", "r", "", false, ""},
				{"column", "orders", "status", "text", "'pending'", true, ""},
				{"constraint", "orders", "orders_pkey", "PRIMARY KEY (id)", "", false, ""},
			},
		}, nil
	}

	return nil, fmt.Errorf("unexpected database query: %s", query)
}

type readRows struct {
	columns []string
	values  [][]driver.Value
}

func (r *readRows) Columns() []string {
	return r.columns
}

func (r *readRows) Close() error {
	return nil
}

func (r *readRows) Next(values []driver.Value) error {
	if len(r.values) == 0 {
		return io.EOF
	}

	copy(values, r.values[0])
	r.values = r.values[1:]

	return nil
}

func TestReadMigrationStateWithoutMetadata(t *testing.T) {
	for _, present := range []bool{false, true} {
		fixture := &readFixture{metadata: present}
		conn := sql.OpenDB(fixture)
		t.Cleanup(func() {
			if err := conn.Close(); err != nil {
				t.Error(err)
			}
		})
		state, err := ReadMigrationState(t.Context(), conn, `account"history`)
		if err != nil {
			t.Fatal(err)
		}

		if present && (state.Version == nil || *state.Version != 107 || !state.Dirty || len(fixture.queries) != 2) {
			t.Fatalf("unexpected state %+v, queries %v", state, fixture.queries)
		}

		if !present && (state.Version != nil || state.Dirty || len(fixture.queries) != 1) {
			t.Fatalf("unexpected state %+v, queries %v", state, fixture.queries)
		}
	}
}

func TestSchemaSnapshotCatalogRows(t *testing.T) {
	for _, version := range []int{90500, 100000, 170000} {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			conn := sql.OpenDB(&readFixture{schemaRows: version})
			t.Cleanup(func() {
				if err := conn.Close(); err != nil {
					t.Error(err)
				}
			})
			objects, err := ReadSchemaSnapshot(t.Context(), conn, "public", "orders")
			if err != nil {
				t.Fatal(err)
			}

			if len(objects) != 3 || objects[1].Default != "'pending'" || !objects[1].NotNull || objects[2].Definition != "PRIMARY KEY (id)" {
				t.Fatalf("unexpected objects %+v", objects)
			}
		})
	}
}
