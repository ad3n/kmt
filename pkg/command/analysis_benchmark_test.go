package command

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func BenchmarkSQLReport(b *testing.B) {
	for _, mode := range []string{"analyze", "lint"} {
		b.Run(mode, func(b *testing.B) {
			folder := b.TempDir()
			schema := filepath.Join(folder, "public")
			if err := os.Mkdir(schema, 0755); err != nil {
				b.Fatal(err)
			}

			sql := strings.Repeat("INSERT INTO t VALUES (1);\n", 5000)
			for file, body := range map[string]string{"1_x.up.sql": sql, "1_x.down.sql": "DROP TABLE t;"} {
				if err := os.WriteFile(filepath.Join(schema, file), []byte(body), 0600); err != nil {
					b.Fatal(err)
				}
			}

			run := AnalyzeMigrations
			if mode == "lint" {
				run = LintMigrations
			}

			if _, err := run(b.Context(), folder, "public"); err != nil {
				b.Fatal(err)
			}

			b.ReportAllocs()
			for b.Loop() {
				report, err := run(b.Context(), folder, "public")
				if err != nil || len(report.Findings) != 0 || len(report.Files) != 2 {
					b.Fatalf("unexpected report %v %v", report.Findings, err)
				}
			}
		})
	}
}
