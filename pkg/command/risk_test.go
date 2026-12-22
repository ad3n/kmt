package command

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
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
	stmts, code := parseSQL([]byte(sql))
	if code != "" {
		t.Fatal(code)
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
	rows, err := assessPlans(t.Context(), folder, "public", plans)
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
