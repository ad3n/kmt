package command

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/ad3n/kmt/v3/pkg/config"
	"github.com/ad3n/kmt/v3/pkg/db"
)

type DiffOptions struct {
	Target  string
	Targets []string
	Schema  string
	From    string
	Table   string
	Scope   string
}

type DiffEntry struct {
	Kind   string           `json:"kind"`
	Table  string           `json:"table"`
	Name   string           `json:"name,omitempty"`
	Source *db.SchemaObject `json:"source"`
	Target *db.SchemaObject `json:"target"`
}

type VersionDifference struct {
	Source    db.MigrationState `json:"source"`
	Target    db.MigrationState `json:"target"`
	Latest    *int              `json:"latest_version"`
	Different bool              `json:"different"`
	Delta     int               `json:"migration_delta"`
}

type DiffReport struct {
	Target      string             `json:"target"`
	Schema      string             `json:"schema"`
	From        string             `json:"from,omitempty"`
	Versions    *VersionDifference `json:"versions,omitempty"`
	Objects     []db.SchemaObject  `json:"objects,omitempty"`
	Differences []DiffEntry        `json:"differences"`
	Error       string             `json:"error,omitempty"`
}

type schemaReader func(context.Context, *config.Connection, string, string) ([]db.SchemaObject, error)

func readSchema(ctx context.Context, connection *config.Connection, schema, table string) (objects []db.SchemaObject, err error) {
	conn, err := config.NewConnection(connection)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, conn.Close()) }()

	objects, err = db.ReadSchemaSnapshot(ctx, conn, schema, table)
	if err != nil && !db.IsMissingSchema(err) {
		return nil, safeDatabaseError(ctx, err)
	}

	return objects, err
}

func DiffMigrations(ctx context.Context, cfg *config.Migration, opts DiffOptions) ([]DiffReport, error) {
	return diffMigrations(ctx, cfg, opts, readMigrationState, readSchema)
}

func diffMigrations(ctx context.Context, cfg *config.Migration, opts DiffOptions, readState migrationStateReader, readObjects schemaReader) ([]DiffReport, error) {
	targets, err := resolveTargets(cfg, opts.Target, opts.Targets, opts.Schema, opts.From, "")
	if err != nil {
		return nil, err
	}

	if opts.From == "" && (len(targets) != 1 || cfg.Connections[opts.Target] == nil || opts.Table == "" || opts.Schema == "") {
		return nil, errors.New("inspection requires one connection, an explicit schema, and --table")
	}

	type reference struct {
		loaded     bool
		version    db.MigrationState
		steps      []migrationStep
		objects    []db.SchemaObject
		versionErr error
		schemaErr  error
	}

	checkVersions := opts.Scope != "schema" && opts.Table == "" && opts.From != ""
	checkSchema := opts.Scope != "version"
	references := make(map[string]reference)
	if checkVersions {
		for _, target := range targets {
			if _, ok := references[target.Schema]; ok {
				continue
			}

			steps, err := loadMigrationSteps(cfg.Folder, target.Schema)
			references[target.Schema] = reference{steps: steps, versionErr: err}
		}
	}

	reports := make([]DiffReport, 0, len(targets))
	for _, target := range targets {
		report := DiffReport{Target: target.Connection, Schema: target.Schema, From: opts.From, Differences: []DiffEntry{}}
		if opts.From == "" {
			report.Objects, err = readObjects(ctx, cfg.Connections[target.Connection], target.Schema, opts.Table)
			if err == nil && len(report.Objects) == 0 {
				err = fmt.Errorf("table %q does not exist", opts.Table)
			}

			if err != nil {
				report.Error = err.Error()
			}

			reports = append(reports, report)

			continue
		}

		ref := references[target.Schema]
		if !ref.loaded {
			if checkVersions && ref.versionErr == nil {
				ref.version, ref.versionErr = readState(ctx, cfg.Connections[opts.From], target.Schema)
			}

			if checkSchema {
				ref.objects, ref.schemaErr = readObjects(ctx, cfg.Connections[opts.From], target.Schema, opts.Table)
			}

			ref.loaded = true
			references[target.Schema] = ref
		}

		var reportErr error
		if checkVersions {
			reportErr = ref.versionErr
			if ref.versionErr == nil {
				current := ref.version
				var currentErr error
				if target.Connection != opts.From {
					current, currentErr = readState(ctx, cfg.Connections[target.Connection], target.Schema)
				}
				reportErr = errors.Join(reportErr, currentErr)
				if currentErr == nil {
					report.Versions = &VersionDifference{
						Source: ref.version, Target: current, Latest: latestVersion(ref.steps),
						Delta:     migrationDelta(ref.steps, ref.version.Version, current.Version),
						Different: compareVersions(ref.version.Version, current.Version) != 0 || ref.version.Dirty != current.Dirty,
					}
				}
			}
		}

		if checkSchema {
			reportErr = errors.Join(reportErr, ref.schemaErr)
			if ref.schemaErr == nil {
				objects := ref.objects
				var readErr error
				if target.Connection != opts.From {
					objects, readErr = readObjects(ctx, cfg.Connections[target.Connection], target.Schema, opts.Table)
				}
				if readErr == nil && opts.Table != "" && len(ref.objects) == 0 && len(objects) == 0 {
					readErr = fmt.Errorf("table %q is missing from both source and target", opts.Table)
				}

				reportErr = errors.Join(reportErr, readErr)
				if readErr == nil {
					report.Differences = diffSchemaObjects(ref.objects, objects)
				}
			}
		}

		if reportErr != nil {
			report.Error = reportErr.Error()
		}

		reports = append(reports, report)
	}

	return reports, nil
}

type schemaObjectKey struct {
	table string
	kind  string
	name  string
}

type objectPair struct {
	source *db.SchemaObject
	target *db.SchemaObject
}

func diffSchemaObjects(source, target []db.SchemaObject) []DiffEntry {
	pairs := make(map[schemaObjectKey]objectPair, len(source)+len(target))
	for i := range source {
		item := &source[i]
		pairs[schemaObjectKey{item.Table, item.Kind, item.Name}] = objectPair{source: item}
	}

	for i := range target {
		item := &target[i]
		key := schemaObjectKey{item.Table, item.Kind, item.Name}
		pair := pairs[key]
		pair.target = item
		pairs[key] = pair
	}

	keys := slices.SortedFunc(maps.Keys(pairs), func(a, b schemaObjectKey) int {
		return cmp.Or(cmp.Compare(a.table, b.table), cmp.Compare(a.kind, b.kind), cmp.Compare(a.name, b.name))
	})
	differences := []DiffEntry{}
	for _, key := range keys {
		pair := pairs[key]
		if pair.source != nil && pair.target != nil && *pair.source == *pair.target {
			continue
		}

		differences = append(differences, DiffEntry{Kind: key.kind, Table: key.table, Name: key.name, Source: pair.source, Target: pair.target})
	}

	return differences
}
