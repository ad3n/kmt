package command

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/ad3n/kmt/v3/pkg/config"

	"github.com/briandowns/spinner"
	gomigrate "github.com/golang-migrate/migrate/v4"
	"github.com/golang-migrate/migrate/v4/source"
)

type sync struct {
	config  *config.Migration
	connect func(*config.Connection) (*sql.DB, error)
}

func NewSync(cfg *config.Migration) *sync {
	return &sync{config: cfg, connect: config.NewConnection}
}

func (s *sync) Run(source string, cluster string, schema string) error {
	if !validMigrationComponent(schema) {
		return fmt.Errorf("invalid migration schema %q", schema)
	}

	lists, ok := s.config.Clusters[cluster]
	if !ok {
		return fmt.Errorf("unknown cluster %q", cluster)
	}

	if _, err := resolveTargets(s.config, cluster, nil, schema, "", source); err != nil {
		return err
	}

	for _, name := range lists {
		if name == source {
			continue
		}

		target := s.config.Connections[name]
		if err := s.syncConnection(target, name, schema); err != nil {
			return fmt.Errorf("sync connection %s: %w", name, err)
		}
	}

	config.SuccessColor.Printf("Migration synced on %s schema %s\n", config.BoldColor.Sprint(cluster), config.BoldColor.Sprint(schema))

	return nil
}

func (s *sync) syncConnection(target *config.Connection, name, schema string) (err error) {
	db, err := s.connect(target)
	if err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, db.Close())
	}()

	migrationFolder := filepath.Join(s.config.Folder, schema)
	migrator, migrations, err := config.OpenMigratorWithSource(db, target.Name, schema, migrationFolder)
	if err != nil {
		return err
	}
	defer func() {
		sourceErr, databaseErr := migrator.Close()
		err = errors.Join(err, sourceErr, databaseErr)
	}()

	progress := spinner.New(spinner.CharSets[config.SPINER_INDEX], config.SPINER_DURATION)
	progress.Suffix = fmt.Sprintf(" Running migrations for %s on %s schema", config.SuccessColor.Sprint(name), config.BoldColor.Sprint(schema))
	progress.Start()
	defer progress.Stop()

	upErr := migrator.Up()
	if errors.Is(upErr, gomigrate.ErrNoChange) {
		return nil
	}

	version, dirty, err := migrator.Version()
	if err != nil {
		return errors.Join(upErr, err)
	}

	if version == 0 || !dirty {
		return upErr
	}

	if err := rollbackDirtyMigration(migrator, migrations, version); err != nil {
		return errors.Join(upErr, err)
	}

	var wasDirty gomigrate.ErrDirty
	if errors.As(upErr, &wasDirty) {
		return nil
	}

	return upErr
}

func advanceToVersion(ctx context.Context, connection *config.Connection, schema string, desired int, migrations source.Driver, connect func(*config.Connection) (*sql.DB, error)) (err error) {
	conn, err := connect(connection)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, conn.Close()) }()

	migrator, err := config.OpenMigratorFromSource(conn, connection.Name, schema, forwardMigrationSource{migrations})
	if err != nil {
		return err
	}
	defer func() {
		sourceErr, databaseErr := migrator.Close()
		err = errors.Join(err, sourceErr, databaseErr)
	}()

	if err := ctx.Err(); err != nil {
		return err
	}

	current, dirty, err := migrator.Version()
	if err != nil && !errors.Is(err, gomigrate.ErrNilVersion) {
		return err
	}

	if dirty {
		return fmt.Errorf("target migration version %d is dirty", current)
	}

	if err == nil && int(current) >= desired {
		return nil
	}

	if err := requireMigrationPair(migrations, uint(desired)); err != nil {
		return err
	}

	err = migrator.Migrate(uint(desired))
	if errors.Is(err, gomigrate.ErrNoChange) || errors.Is(err, errTargetAhead) {
		return nil
	}

	return err
}

var errTargetAhead = errors.New("target migrated ahead of the requested version")

type forwardMigrationSource struct {
	source.Driver
}

func (forwardMigrationSource) Prev(uint) (uint, error) {
	// Migrate may try to descend if another process advances between the
	// preflight read and the migration lock. Stop before it reads any down SQL.
	return 0, errTargetAhead
}

func ApplyFrom(ctx context.Context, cfg *config.Migration, target, schema, sourceName string, cluster bool) (_ []MigrationPlan, err error) {
	if !validMigrationComponent(schema) {
		return nil, fmt.Errorf("invalid migration schema %q", schema)
	}

	if strings.TrimSpace(sourceName) == "" {
		return nil, errors.New("--from requires one source connection")
	}

	_, isCluster := cfg.Clusters[target]
	if isCluster != cluster {
		if cluster {
			return nil, fmt.Errorf("unknown cluster %q", target)
		}

		return nil, fmt.Errorf("make requires one destination connection")
	}

	migrations, files, err := config.OpenMigrationSnapshot(filepath.Join(cfg.Folder, schema))
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, migrations.Close()) }()

	steps, err := stepsForMigrationFiles(schema, files)
	if err != nil {
		return nil, err
	}

	load := func(string, string) ([]migrationStep, error) { return steps, nil }

	return applyFrom(ctx, cfg, target, schema, sourceName, readMigrationState, load, func(ctx context.Context, target string, version int) error {
		return advanceToVersion(ctx, cfg.Connections[target], schema, version, migrations, config.NewConnection)
	})
}

func applyFrom(ctx context.Context, cfg *config.Migration, target, schema, sourceName string, read migrationStateReader, load func(string, string) ([]migrationStep, error), advance func(context.Context, string, int) error) ([]MigrationPlan, error) {
	rows, err := planMigrations(ctx, cfg, PlanOptions{Target: target, Schema: schema, From: sourceName}, read, load)
	if err != nil {
		return nil, err
	}

	for _, row := range rows {
		switch row.Status {
		case "error":
			return nil, fmt.Errorf("%s.%s: %s", row.Target, row.Schema, row.Error)
		case "dirty", "missing_local_version":
			return nil, fmt.Errorf("%s.%s: %s", row.Target, row.Schema, row.Status)
		}
	}

	for i := range rows {
		row := &rows[i]
		if row.Status != "pending" {
			continue
		}

		if err := advance(ctx, row.Target, *row.Desired); err != nil {
			return nil, fmt.Errorf("%s.%s: %w", row.Target, row.Schema, err)
		}

		row.Status = "complete"
	}

	return rows, nil
}
