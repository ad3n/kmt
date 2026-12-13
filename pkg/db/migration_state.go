package db

import (
	"context"
	"database/sql"
	"errors"

	"github.com/jackc/pgx/v5"
)

type MigrationState struct {
	Version *int `json:"version"`
	Dirty   bool `json:"dirty"`
}

func ReadMigrationState(ctx context.Context, conn *sql.DB, schema string) (state MigrationState, err error) {
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return state, err
	}
	defer func() {
		if rollbackErr := tx.Rollback(); !errors.Is(rollbackErr, sql.ErrTxDone) {
			err = errors.Join(err, rollbackErr)
		}
	}()

	table := pgx.Identifier{schema, "schema_migrations"}.Sanitize()
	var exists bool
	if err := tx.QueryRowContext(ctx, "SELECT pg_catalog.to_regclass($1) IS NOT NULL", table).Scan(&exists); err != nil {
		return state, err
	}

	if exists {
		var version int
		err := tx.QueryRowContext(ctx, "SELECT version, dirty FROM "+table+" LIMIT 1").Scan(&version, &state.Dirty)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return state, err
		}

		if err == nil && version >= 0 {
			state.Version = &version
		}
	}

	return state, tx.Commit()
}
