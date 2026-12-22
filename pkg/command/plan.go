package command

import (
	"cmp"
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
	name    string
	version int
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
	steps := make([]migrationStep, 0, len(files)/2)
	present := make(map[string]bool, len(files))
	for _, file := range files {
		if file.Counterpart != "" {
			present[file.Name] = true
		}
	}

	found := make(map[int]bool, len(files)/2)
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

func versionPosition(steps []migrationStep, version *int) (int, bool) {
	if version == nil {
		return 0, true
	}

	index, found := slices.BinarySearchFunc(steps, *version, func(step migrationStep, value int) int {
		return cmp.Compare(step.version, value)
	})

	return index + 1, found
}

func makePlan(row *MigrationPlan, steps []migrationStep, sourceDirty bool) {
	if row.Current.Dirty || sourceDirty {
		row.Status = "dirty"

		return
	}

	current, currentOK := versionPosition(steps, row.Current.Version)
	desired, desiredOK := versionPosition(steps, row.Desired)
	switch {
	case !currentOK || !desiredOK:
		row.Status = "missing_local_version"
	case current > desired:
		row.Status = "ahead"
	case current == desired:
		row.Status = "up_to_date"
	default:
		row.Status = "pending"
		row.Files = make([]string, desired-current)
		for i, step := range steps[current:desired] {
			row.Files[i] = step.name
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
		err   error
		state db.MigrationState
		steps []migrationStep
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
