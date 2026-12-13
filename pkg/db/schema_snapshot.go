package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

type SchemaObject struct {
	Kind       string `json:"kind"`
	Table      string `json:"table"`
	Name       string `json:"name"`
	Definition string `json:"definition"`
	Default    string `json:"default,omitempty"`
	NotNull    bool   `json:"not_null"`
	Special    string `json:"special,omitempty"`
}

const schemaSnapshotQuery = `
WITH ns AS (
	SELECT oid FROM pg_catalog.pg_namespace WHERE nspname = $1
), tables AS (
	SELECT c.oid, c.relname, c.relkind
	FROM pg_catalog.pg_class c JOIN ns ON ns.oid = c.relnamespace
	WHERE c.relkind IN ('r', 'p', 'f') AND c.relname <> 'schema_migrations'
		AND ($2 = '' OR c.relname = $2)
)
SELECT 'schema', '', '', '', '', false, '' FROM ns
UNION ALL
SELECT 'table', t.relname, '', t.relkind::text, '', false, '' FROM tables t
UNION ALL
SELECT 'column', t.relname, a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod),
	COALESCE(pg_catalog.pg_get_expr(d.adbin, d.adrelid), ''), a.attnotnull,
	%s
FROM tables t JOIN pg_catalog.pg_attribute a ON a.attrelid = t.oid
LEFT JOIN pg_catalog.pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
WHERE a.attnum > 0 AND NOT a.attisdropped
UNION ALL
SELECT 'index', t.relname, i.relname, pg_catalog.pg_get_indexdef(i.oid), '', false, ''
FROM tables t JOIN pg_catalog.pg_index x ON x.indrelid = t.oid
JOIN pg_catalog.pg_class i ON i.oid = x.indexrelid
UNION ALL
SELECT 'constraint', t.relname, c.conname, pg_catalog.pg_get_constraintdef(c.oid, false), '', false, ''
FROM tables t JOIN pg_catalog.pg_constraint c ON c.conrelid = t.oid
ORDER BY 2, 1, 3`

func ReadSchemaSnapshot(ctx context.Context, conn *sql.DB, schema, table string) (objects []SchemaObject, err error) {
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer func() {
		if rollbackErr := tx.Rollback(); !errors.Is(rollbackErr, sql.ErrTxDone) {
			err = errors.Join(err, rollbackErr)
		}
	}()

	if _, err := tx.ExecContext(ctx, "SET LOCAL search_path = pg_catalog"); err != nil {
		return nil, err
	}

	var serverVersion int
	if err := tx.QueryRowContext(ctx, "SELECT pg_catalog.current_setting('server_version_num')::integer").Scan(&serverVersion); err != nil {
		return nil, err
	}

	objects, err = readSchemaObjects(ctx, tx, schema, table, serverVersion)
	if err != nil {
		return nil, err
	}

	return objects, tx.Commit()
}

type missingSchemaError struct {
	schema string
}

func (e missingSchemaError) Error() string {
	return fmt.Sprintf("schema %q does not exist", e.schema)
}

func IsMissingSchema(err error) bool {
	var missing missingSchemaError

	return errors.As(err, &missing)
}

func readSchemaObjects(ctx context.Context, tx *sql.Tx, schema, table string, serverVersion int) (objects []SchemaObject, err error) {
	special := "''::text"
	if serverVersion >= 100000 {
		special = "a.attidentity::text"
	}

	if serverVersion >= 120000 {
		special += " || a.attgenerated::text"
	}

	rows, err := tx.QueryContext(ctx, fmt.Sprintf(schemaSnapshotQuery, special), schema, table)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, rows.Close()) }()

	objects = []SchemaObject{}
	found := false
	for rows.Next() {
		var object SchemaObject
		if err := rows.Scan(&object.Kind, &object.Table, &object.Name, &object.Definition, &object.Default, &object.NotNull, &object.Special); err != nil {
			return nil, err
		}

		if object.Kind == "schema" {
			found = true

			continue
		}

		objects = append(objects, object)
	}

	if err := rows.Err(); err != nil {
		return nil, err
	}

	if !found {
		return nil, missingSchemaError{schema}
	}

	return objects, nil
}
