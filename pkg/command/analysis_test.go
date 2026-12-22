package command

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func analysisFixture(t *testing.T, files map[string]string) string {
	t.Helper()

	folder := t.TempDir()
	if err := os.Mkdir(filepath.Join(folder, "public"), 0755); err != nil {
		t.Fatal(err)
	}

	for name, sql := range files {
		if err := os.WriteFile(filepath.Join(folder, "public", name), []byte(sql), 0600); err != nil {
			t.Fatal(err)
		}
	}

	return folder
}

func TestAnalyzeSQL(t *testing.T) {
	folder := analysisFixture(t, map[string]string{
		"1_a.up.sql":   "CREATE TABLE t(i text); INSERT INTO t VALUES ('private;value');",
		"1_a.down.sql": "DROP TABLE t;",
		"2_b.up.sql":   "DO $$ BEGIN PERFORM 1; END $$;",
		"2_b.down.sql": "-- only a comment",
		"3_c.up.sql":   "CREATE TABLE private_invalid(",
		"4_d.up.sql":   "SELECT 1;\x00DROP TABLE t;",
	})
	report, err := AnalyzeMigrations(t.Context(), folder, "public")
	if err != nil || len(report.Files) != 6 || len(report.Findings) != 5 {
		t.Fatalf("unexpected analysis: %+v, %v", report, err)
	}

	if report.Files[1].Statements != 2 || len(report.Files[1].Kinds) != 2 || report.Files[3].Statements != 1 {
		t.Fatalf("incorrect statement boundaries: %+v", report.Files)
	}

	data, err := json.Marshal(report)
	if err != nil || strings.Contains(string(data), "private") {
		t.Fatal("report must exclude statement contents and parser excerpts")
	}
}

func TestAnalysisScope(t *testing.T) {
	folder := analysisFixture(t, map[string]string{"1_x.up.sql": "SELECT 1;"})
	for _, schema := range []string{"..", "../public", ".", ""} {
		if _, err := AnalyzeMigrations(t.Context(), folder, schema); err == nil {
			t.Fatalf("accepted schema %q", schema)
		}
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := AnalyzeMigrations(ctx, folder, "public"); !errors.Is(err, context.Canceled) {
		t.Fatalf("unexpected cancellation: %v", err)
	}

	if err := os.Symlink("1_x.up.sql", filepath.Join(folder, "public", "1_x.down.sql")); err != nil {
		t.Fatal(err)
	}

	if _, err := AnalyzeMigrations(t.Context(), folder, "public"); err == nil {
		t.Fatal("accepted a symlink")
	}
}

func TestReportSchemaIsolation(t *testing.T) {
	folder := t.TempDir()
	external := analysisFixture(t, map[string]string{"1_x.up.sql": "SELECT 1;"})
	if err := os.Symlink(filepath.Join(external, "public"), filepath.Join(folder, "linked")); err != nil {
		t.Fatal(err)
	}

	if _, err := ValidateMigrations(folder, []string{"linked"}); err == nil {
		t.Fatal("validation followed schema link")
	}

	if _, err := loadMigrationSteps(folder, "linked"); err == nil {
		t.Fatal("planning followed schema link")
	}

	if _, err := AnalyzeMigrations(t.Context(), folder, "linked"); err == nil {
		t.Fatal("analysis followed schema link")
	}
}

func TestCanceledAnalysisWithoutFiles(t *testing.T) {
	folder := analysisFixture(t, nil)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := AnalyzeMigrations(ctx, folder, "public"); !errors.Is(err, context.Canceled) {
		t.Fatalf("unexpected result %v", err)
	}
}

func TestLintMatchesAnalysis(t *testing.T) {
	folder := analysisFixture(t, map[string]string{
		"1_x.up.sql":   "SELECT 'a;b'; SELECT 1;",
		"1_x.down.sql": "-- comment",
		"2_x.up.sql":   "DROP TABLE t;",
		"2_x.down.sql": "CREATE TABLE invalid(",
		"3_x.up.sql":   "SELECT 1;\x00",
		"3_x.down.sql": "",
	})
	report, err := AnalyzeMigrations(t.Context(), folder, "public")
	if err != nil {
		t.Fatal(err)
	}

	lint, err := LintMigrations(t.Context(), folder, "public")
	if err != nil || len(lint.Files) != 6 || len(lint.Findings) != 4 || !slices.Equal(lint.Findings, report.Findings) {
		t.Fatalf("unexpected lint findings %v %v", lint.Findings, err)
	}
}

func TestSQLSizeLimit(t *testing.T) {
	folder := analysisFixture(t, map[string]string{"1_x.up.sql": strings.Repeat(" ", maxAnalysisBytes+1)})
	if _, err := LintMigrations(t.Context(), folder, "public"); err == nil || !strings.Contains(err.Error(), "8 MiB") {
		t.Fatalf("expected size error, got %v", err)
	}
}

func TestAnalyzeInsertBatches(t *testing.T) {
	for _, tc := range []struct {
		name    string
		sql     string
		risk    string
		finding string
		inserts int
	}{
		{"batch", "INSERT INTO t VALUES (1);\ninsert into t values (2);", "", "", 2},
		{"quoted", " \tINSERT INTO t VALUES ('a;b');\r\ninsert into t values ($q$; DROP TABLE t;$q$);;", "", "", 2},
		{"multiline", "InSeRt\nINTO t VALUES (1),\n(2) ON CONFLICT DO NOTHING RETURNING *", "", "", 1},
		{"mixed", "INSERT INTO t VALUES (1); DROP TABLE t;", "drop", "", 1},
		{"cte", "INSERT INTO t VALUES (1); WITH gone AS (DELETE FROM t RETURNING *) INSERT INTO x SELECT * FROM gone;", "delete_all", "", 2},
		{"comment", "INSERT INTO t VALUES (1); /* INSERT INTO x */ TRUNCATE t;", "truncate", "", 1},
		{"invalid", "INSERT INTO t VALUES (1); INSERT INTO t VALUES (", "", "invalid_sql", 0},
		{"nul", "INSERT INTO t VALUES (1);\x00DROP TABLE t;", "", "invalid_encoding", 0},
		{"encoding", "INSERT INTO t VALUES ('\xff');", "", "invalid_encoding", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			folder := analysisFixture(t, map[string]string{"1_x.up.sql": tc.sql, "1_x.down.sql": "SELECT 1;"})
			report, err := AnalyzeMigrations(t.Context(), folder, "public")
			if err != nil || len(report.Files) != 2 {
				t.Fatalf("analysis: %v %v", report, err)
			}

			row := report.Files[1]
			if row.Kinds["insert_stmt"] != tc.inserts || row.Bytes != len(tc.sql) || row.Kinds == nil || row.Risks == nil {
				t.Fatalf("unexpected file: %+v", row)
			}

			if tc.finding != "" {
				if len(report.Findings) != 1 || report.Findings[0].Code != tc.finding || row.Statements != 0 || len(row.Risks) != 0 {
					t.Fatalf("unexpected invalid input result: %+v", report)
				}

				return
			}

			if len(report.Findings) != 0 {
				t.Fatal(report.Findings)
			}

			if tc.risk != "" {
				if row.Statements != 2 || len(row.Risks) != 1 || row.Risks[0].Code != tc.risk || row.Risks[0].Statement != 2 {
					t.Fatalf("unexpected risks: %+v", row)
				}

				return
			}

			if row.Statements != tc.inserts || len(row.Kinds) != 1 || len(row.Risks) != 0 {
				t.Fatalf("unexpected insert summary: %+v", row)
			}
		})
	}
}
