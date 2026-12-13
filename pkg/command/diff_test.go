package command

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ad3n/kmt/v3/pkg/config"
	"github.com/ad3n/kmt/v3/pkg/db"
)

func TestDiffSameVersionWithSchemaDrift(t *testing.T) {
	cfg := planFixture(t)
	readState := func(context.Context, *config.Connection, string) (db.MigrationState, error) {
		return db.MigrationState{Version: new(107)}, nil
	}
	calls := make(map[string]int)
	readSchema := func(_ context.Context, conn *config.Connection, schema, _ string) ([]db.SchemaObject, error) {
		if schema != "public" {
			t.Fatalf("unexpected schema %s", schema)
		}

		calls[conn.Name]++
		switch conn.Name {
		case "prod-c":
			return nil, errors.New("connection failed")
		case "prod-b":
			return []db.SchemaObject{{Kind: "column", Table: "orders", Name: "status", Definition: "text", Default: "'draft'"}}, nil
		default:
			return []db.SchemaObject{
				{Kind: "column", Table: "orders", Name: "status", Definition: "text", Default: "'pending'"},
				{Kind: "index", Table: "orders", Name: "orders_status_idx", Definition: "index statement"},
			}, nil
		}
	}
	rows, err := diffMigrations(t.Context(), cfg, DiffOptions{Target: "production", From: "staging"}, readState, readSchema)
	if err != nil || len(rows) != 3 {
		t.Fatalf("rows %+v, err %v", rows, err)
	}

	if len(rows[0].Differences) != 0 || len(rows[1].Differences) != 2 || rows[1].Versions.Different || rows[2].Error == "" {
		t.Fatalf("unexpected reports %+v", rows)
	}

	if calls["staging"] != 1 {
		t.Fatalf("source snapshot read %d times", calls["staging"])
	}
}

func TestDiffSQLTargetsDestination(t *testing.T) {
	original := db.SchemaObject{Kind: "column", Table: "Order", Name: `order"status`, Definition: "text", Default: "'pending'"}
	target := original
	target.Default = "'draft'"
	extra := db.SchemaObject{Kind: "column", Table: "Order", Name: "obsolete", Definition: "text"}
	differences := diffSchemaObjects([]db.SchemaObject{original}, []db.SchemaObject{target, extra})
	report := DiffReport{Target: "production", From: "staging", Schema: "Store", Differences: differences}
	out, err := RenderDiffSQL(report)
	if err != nil {
		t.Fatal(err)
	}

	for _, want := range []string{
		`-- Target "production", source "staging"`,
		`ALTER TABLE "Store"."Order" DROP COLUMN "obsolete";`,
		`ALTER TABLE "Store"."Order" ALTER COLUMN "order""status" SET DEFAULT 'pending';`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("SQL %q missing %q", out, want)
		}
	}

	report.Differences = append(report.Differences, DiffEntry{Kind: "table", Table: "missing"})
	if out, err := RenderDiffSQL(report); out != "" || err == nil {
		t.Fatalf("incomplete patch rendered: %q, %v", out, err)
	}
}
