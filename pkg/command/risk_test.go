package command

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/ad3n/kmt/v3/pkg/config"
	"github.com/ad3n/kmt/v3/pkg/db"
)

func TestRiskRules(t *testing.T) {
	sql := `
	-- DROP TABLE ignored;
	SELECT 'DELETE FROM ignored;';
	ALTER TABLE t DROP COLUMN x, ALTER COLUMN y TYPE bigint;
	UPDATE t SET y = 1;
	DELETE FROM t WHERE y = 1;
	DELETE FROM t;
	CREATE INDEX idx ON t(y);
	DO $$ BEGIN PERFORM 1; END $$;
	TRUNCATE t;
	DROP TABLE t;
	`
	stmts, code, err := parseSQL(t.Context(), []byte(sql), false)
	if code != "" || err != nil {
		t.Fatal(code, err)
	}

	findings := statementRisks("1.up.sql", stmts)
	var codes []string
	for _, finding := range findings {
		codes = append(codes, finding.Code)
	}

	want := []string{"drop_column", "alter_type", "update_all", "data_change", "delete_all", "index_lock", "procedural_sql", "truncate", "drop"}
	if !slices.Equal(codes, want) || findings[0].Statement != 2 || findings[3].Severity != "review" {
		t.Fatalf("unexpected findings: %+v", findings)
	}
}

func TestRiskUsesPendingFilesPerTarget(t *testing.T) {
	folder := analysisFixture(t, map[string]string{
		"1_x.up.sql":   "DROP TABLE private_fixture;",
		"1_x.down.sql": "SELECT 1;",
		"2_x.up.sql":   "CREATE INDEX idx ON t(y);",
		"2_x.down.sql": "DROP INDEX idx;",
		"3_x.up.sql":   "CREATE TABLE bad(",
		"3_x.down.sql": "SELECT 1;",
	})
	plans := []MigrationPlan{
		{Target: "a", Status: "pending", Files: []string{"1_x.up.sql", "2_x.up.sql"}},
		{Target: "b", Status: "pending", Files: []string{"2_x.up.sql"}},
		{Target: "c", Status: "up_to_date"},
		{Target: "d", Status: "dirty"},
		{Target: "e", Status: "missing_local_version"},
		{Target: "f", Status: "pending", Files: []string{"3_x.up.sql"}},
	}
	dir, err := config.OpenSchemaRoot(folder, "public")
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := dir.Close(); err != nil {
			t.Error(err)
		}
	}()

	rows, err := assessPlans(t.Context(), dir, nil, plans, false)
	if err != nil || len(rows) != len(plans) {
		t.Fatalf("risk reports: %v, %v", rows, err)
	}

	for i, want := range []bool{true, false, false, true, true, true} {
		if rows[i].Blocked != want {
			t.Fatalf("unexpected block: %+v", rows[i])
		}
	}

	if len(rows[0].Findings) != 2 || len(rows[1].Findings) != 1 || len(rows[2].Findings) != 0 || rows[5].Findings[0].Code != "invalid_sql" {
		t.Fatalf("incorrect pending file scope: %+v", rows)
	}

	body, err := json.Marshal(rows)
	if err != nil || strings.Contains(string(body), "private_fixture") {
		t.Fatal("unexpected SQL disclosure")
	}
}

func TestNestedRisks(t *testing.T) {
	stmts, code, err := parseSQL(t.Context(), []byte("DROP OWNED BY a; DROP TABLESPACE b; WITH gone AS (DELETE FROM x RETURNING *) SELECT * FROM gone; EXPLAIN ANALYZE UPDATE x SET a=1; MERGE INTO a USING b ON a.id=b.id WHEN MATCHED THEN DELETE; VACUUM;"), false)
	if code != "" || err != nil {
		t.Fatal(code, err)
	}

	findings := statementRisks("file", stmts)
	var codes []string
	for _, f := range findings {
		codes = append(codes, f.Code)
	}

	if !slices.Equal(codes, []string{"drop", "drop", "delete_all", "update_all", "merge_delete", "unclassified"}) {
		t.Fatal(findings)
	}
}

func TestRiskSnapshotAndStrict(t *testing.T) {
	cfg := planFixture(t)
	cfg.Folder = analysisFixture(t, map[string]string{"1_x.up.sql": "VACUUM;", "1_x.down.sql": "SELECT 1;"})
	opts := PlanOptions{Target: "staging", Schema: "public"}
	mutate := false
	read := func(context.Context, *config.Connection, string) (db.MigrationState, error) {
		if mutate {
			if err := os.WriteFile(filepath.Join(cfg.Folder, "public", "1_x.up.sql"), []byte("SELECT 1;"), 0600); err != nil {
				t.Fatal(err)
			}
		}

		return db.MigrationState{}, nil
	}
	for _, strict := range []bool{false, true} {
		rows, err := migrationRisks(t.Context(), cfg, opts, strict, read)
		if err != nil || len(rows) != 1 || rows[0].Blocked != strict {
			t.Fatalf("%v %v", rows, err)
		}
	}

	mutate = true
	if _, err := migrationRisks(t.Context(), cfg, opts, false, read); err == nil || !strings.Contains(err.Error(), "snapshot changed") {
		t.Fatalf("expected snapshot error, got %v", err)
	}
}
