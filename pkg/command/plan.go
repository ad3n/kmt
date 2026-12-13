package command

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"slices"

	"github.com/ad3n/kmt/v3/pkg/config"
	"github.com/ad3n/kmt/v3/pkg/db"
	"github.com/golang-migrate/migrate/v4/source"
)

type PlanOptions struct {
	Target      string
	Schema      string
	From        string
	Exclude     string
	VersionOnly bool
}

type MigrationPlan struct {
	Target  string            `json:"target"`
	Schema  string            `json:"schema"`
	From    string            `json:"from,omitempty"`
	Current db.MigrationState `json:"current"`
	Desired *int              `json:"desired_version"`
	Latest  *int              `json:"latest_version"`
	Status  string            `json:"status"`
	Files   []string          `json:"files"`
	Error   string            `json:"error,omitempty"`
}

type migrationStep struct {
	version int
	name    string
}

type migrationStateReader func(context.Context, *config.Connection, string) (db.MigrationState, error)

func readMigrationState(ctx context.Context, connection *config.Connection, schema string) (state db.MigrationState, err error) {
	conn, err := config.NewConnection(connection)
	if err != nil {
		return state, err
	}
	defer func() { err = errors.Join(err, conn.Close()) }()

	state, err = db.ReadMigrationState(ctx, conn, schema)
	if err != nil {
		return state, safeDatabaseError(ctx, err)
	}

	return state, nil
}

func safeDatabaseError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}

	var sqlError interface{ SQLState() string }
	if errors.As(err, &sqlError) {
		return fmt.Errorf("database query failed (SQLSTATE %s)", sqlError.SQLState())
	}

	return errors.New("database connection or query failed")
}

func loadMigrationSteps(folder, schema string) ([]migrationStep, error) {
	if !validMigrationComponent(schema) {
		return nil, fmt.Errorf("invalid migration schema %q", schema)
	}

	files, err := config.ScanMigrationFiles(filepath.Join(folder, schema))
	if err != nil {
		return nil, err
	}

	return stepsForMigrationFiles(schema, files)
}

func stepsForMigrationFiles(schema string, files []config.MigrationFile) ([]migrationStep, error) {
	steps := []migrationStep{}
	present := make(map[string]bool, len(files))
	for _, file := range files {
		if file.Counterpart != "" {
			present[file.Name] = true
		}
	}

	found := make(map[int]bool)
	for _, file := range files {
		if !present[file.Counterpart] || file.Direction != source.Up {
			continue
		}

		version := int(file.Version)
		if version < 0 || found[version] {
			return nil, fmt.Errorf("invalid or duplicate migration version %d in schema %q", file.Version, schema)
		}

		found[version] = true
		steps = append(steps, migrationStep{version: version, name: file.Name})
	}

	slices.SortFunc(steps, func(a, b migrationStep) int { return compareVersions(&a.version, &b.version) })

	return steps, nil
}

func compareVersions(a, b *int) int {
	switch {
	case a == nil && b == nil:
		return 0
	case a == nil:
		return -1
	case b == nil:
		return 1
	case *a < *b:
		return -1
	case *a > *b:
		return 1
	default:
		return 0
	}
}

func migrationDelta(steps []migrationStep, from, to *int) int {
	delta := 0
	for _, step := range steps {
		afterFrom := compareVersions(&step.version, from) > 0
		afterTo := compareVersions(&step.version, to) > 0
		switch {
		case afterFrom && !afterTo:
			delta++
		case afterTo && !afterFrom:
			delta--
		}
	}

	return delta
}

func latestVersion(steps []migrationStep) *int {
	if len(steps) == 0 {
		return nil
	}

	return &steps[len(steps)-1].version
}

func hasVersion(steps []migrationStep, version *int) bool {
	return version == nil || slices.ContainsFunc(steps, func(step migrationStep) bool {
		return step.version == *version
	})
}

func makePlan(row *MigrationPlan, steps []migrationStep, sourceDirty bool) {
	switch {
	case row.Current.Dirty || sourceDirty:
		row.Status = "dirty"
	case !hasVersion(steps, row.Current.Version) || !hasVersion(steps, row.Desired):
		row.Status = "missing_local_version"
	case compareVersions(row.Current.Version, row.Desired) > 0:
		row.Status = "ahead"
	case compareVersions(row.Current.Version, row.Desired) == 0:
		row.Status = "up_to_date"
	default:
		row.Status = "pending"
		for _, step := range steps {
			if compareVersions(&step.version, row.Current.Version) > 0 && compareVersions(&step.version, row.Desired) <= 0 {
				row.Files = append(row.Files, step.name)
			}
		}
	}
}

func PlanMigrations(ctx context.Context, cfg *config.Migration, opts PlanOptions) ([]MigrationPlan, error) {
	if opts.Exclude != "" && cfg.Connections[opts.Exclude] == nil {
		return nil, fmt.Errorf("unknown excluded connection %q", opts.Exclude)
	}

	return planMigrations(ctx, cfg, opts, readMigrationState, loadMigrationSteps)
}

func planMigrations(ctx context.Context, cfg *config.Migration, opts PlanOptions, read migrationStateReader, load func(string, string) ([]migrationStep, error)) ([]MigrationPlan, error) {
	targets, err := resolveTargets(cfg, opts.Target, nil, opts.Schema, opts.From, opts.Exclude)
	if err != nil {
		return nil, err
	}

	type schemaPlan struct {
		steps []migrationStep
		state db.MigrationState
		err   error
	}

	schemas := make(map[string]schemaPlan)
	for _, target := range targets {
		if _, ok := schemas[target.Schema]; ok {
			continue
		}

		steps, err := load(cfg.Folder, target.Schema)
		schemas[target.Schema] = schemaPlan{steps: steps, err: err}
	}

	if opts.From != "" {
		for _, schema := range slices.Sorted(maps.Keys(schemas)) {
			snapshot := schemas[schema]
			if snapshot.err != nil {
				continue
			}

			snapshot.state, snapshot.err = read(ctx, cfg.Connections[opts.From], schema)
			if snapshot.err != nil {
				snapshot.err = fmt.Errorf("source %q: %w", opts.From, snapshot.err)
			}

			schemas[schema] = snapshot
		}
	}

	rows := make([]MigrationPlan, 0, len(targets))
	for _, target := range targets {
		snapshot := schemas[target.Schema]
		row := MigrationPlan{
			Target: target.Connection, Schema: target.Schema, From: opts.From,
			Latest: latestVersion(snapshot.steps), Files: []string{},
		}
		row.Desired = row.Latest
		if opts.From != "" {
			row.Desired = snapshot.state.Version
		}

		err := snapshot.err
		if err == nil {
			row.Current = snapshot.state
			if target.Connection != opts.From {
				row.Current, err = read(ctx, cfg.Connections[target.Connection], target.Schema)
			}
		}

		if err != nil {
			row.Status, row.Error = "error", err.Error()
		}

		if err == nil {
			makePlan(&row, snapshot.steps, snapshot.state.Dirty)
			if opts.VersionOnly {
				row.Files = []string{}
			}
		}

		rows = append(rows, row)
	}

	return rows, nil
}
