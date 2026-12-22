package command

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/ad3n/kmt/v3/pkg/config"
	"github.com/ad3n/kmt/v3/pkg/db"
)

func benchmarkReportConfig(b *testing.B, schemas, targets int) *config.Migration {
	b.Helper()

	cfg := &config.Migration{
		Folder:      b.TempDir(),
		Clusters:    map[string][]string{"production": {}},
		Connections: make(map[string]*config.Connection),
	}
	names := make(map[string]map[string][]string)
	for i := range schemas {
		schema := fmt.Sprintf("schema_%02d", i)
		names[schema] = nil
		dir := filepath.Join(cfg.Folder, schema)
		if err := os.Mkdir(dir, 0755); err != nil {
			b.Fatal(err)
		}

		for version := 1; version <= 32; version++ {
			for _, direction := range []string{"up", "down"} {
				name := fmt.Sprintf("%03d_change.%s.sql", version, direction)
				if err := os.WriteFile(filepath.Join(dir, name), nil, 0644); err != nil {
					b.Fatal(err)
				}
			}
		}
	}

	cfg.Connections["source"] = &config.Connection{Name: "source", Schemas: names}
	for i := range targets {
		name := fmt.Sprintf("prod_%02d", i)
		cfg.Connections[name] = &config.Connection{Name: name, Schemas: names}
		cfg.Clusters["production"] = append(cfg.Clusters["production"], name)
	}

	return cfg
}

func benchmarkReportState(_ context.Context, conn *config.Connection, _ string) (db.MigrationState, error) {
	version := 16
	if conn.Name == "source" {
		version = 32
	}

	return db.MigrationState{Version: &version}, nil
}

func BenchmarkPlanMigrations(b *testing.B) {
	for _, size := range []struct{ schemas, targets int }{{1, 1}, {12, 4}} {
		b.Run(fmt.Sprintf("schemas=%d/targets=%d", size.schemas, size.targets), func(b *testing.B) {
			cfg := benchmarkReportConfig(b, size.schemas, size.targets)
			opts := PlanOptions{Target: "production", From: "source"}
			b.ReportAllocs()

			for b.Loop() {
				rows, err := planMigrations(b.Context(), cfg, opts, benchmarkReportState, loadMigrationSteps)
				if err != nil || len(rows) != size.schemas*size.targets || len(rows[0].Files) != 16 {
					b.Fatalf("unexpected plan: %v, %v", rows, err)
				}
			}
		})
	}
}

func BenchmarkDiffMigrations(b *testing.B) {
	source := make([]db.SchemaObject, 64)
	for i := range source {
		source[i] = db.SchemaObject{Kind: "column", Table: "orders", Name: fmt.Sprintf("col_%02d", i), Definition: "text"}
	}

	target := slices.Clone(source)
	target[0].Definition = "integer"
	readObjects := func(_ context.Context, conn *config.Connection, _, _ string) ([]db.SchemaObject, error) {
		if conn.Name == "source" {
			return source, nil
		}

		return target, nil
	}

	for _, size := range []struct{ schemas, targets int }{{1, 1}, {12, 4}} {
		b.Run(fmt.Sprintf("schemas=%d/targets=%d", size.schemas, size.targets), func(b *testing.B) {
			cfg := benchmarkReportConfig(b, size.schemas, size.targets)
			opts := DiffOptions{Target: "production", From: "source", Scope: "all"}
			b.ReportAllocs()

			for b.Loop() {
				rows, err := diffMigrations(b.Context(), cfg, opts, benchmarkReportState, readObjects)
				if err != nil || len(rows) != size.schemas*size.targets || len(rows[0].Differences) != 1 || rows[0].Versions == nil {
					b.Fatalf("unexpected diff: %v, %v", rows, err)
				}
			}
		})
	}
}
