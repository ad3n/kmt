package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ad3n/kmt/v3/pkg/command"
	"github.com/ad3n/kmt/v3/pkg/config"
	"github.com/urfave/cli/v3"
)

func TestLintJSON(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "public"), 0755); err != nil {
		t.Fatal(err)
	}

	if err := os.WriteFile(filepath.Join(dir, "public", "001_x.down.sql"), []byte("DROP TABLE x;"), 0600); err != nil {
		t.Fatal(err)
	}

	for _, sql := range []string{"SELECT 1;", "CREATE TABLE private_invalid("} {
		if err := os.WriteFile(filepath.Join(dir, "public", "001_x.up.sql"), []byte(sql), 0600); err != nil {
			t.Fatal(err)
		}

		app := newApp(func() (*config.Migration, error) {
			return &config.Migration{Folder: dir}, nil
		})
		var output bytes.Buffer
		app.Writer = &output
		err := app.Run(t.Context(), []string{"kmt", "lint", "public", "--format", "json"})
		if sql == "SELECT 1;" {
			if err != nil || output.String() != "[]\n" {
				t.Fatalf("clean lint: %v, %q", err, output.String())
			}

			continue
		}

		var exit cli.ExitCoder
		if !errors.As(err, &exit) || exit.ExitCode() != 1 || !strings.Contains(output.String(), "invalid_sql") || strings.Contains(output.String(), "private_invalid") {
			t.Fatalf("unexpected lint outcome: %v, %q", err, output.String())
		}
	}
}

func TestRiskCheckExitCodes(t *testing.T) {
	for _, failure := range []string{"", "read failed"} {
		var out bytes.Buffer
		app := &cli.Command{
			Writer:         &out,
			Flags:          []cli.Flag{formatFlag(), checkFlag()},
			ExitErrHandler: func(context.Context, *cli.Command, error) {},
			Action: func(_ context.Context, cmd *cli.Command) error {
				return renderRisks(cmd, []command.RiskReport{
					{Plan: command.MigrationPlan{Target: "a", Status: "dirty"}, Blocked: true},
					{Plan: command.MigrationPlan{Target: "b", Error: failure}},
				})
			},
		}
		err := app.Run(t.Context(), []string{"risk", "--check", "--format", "json"})
		var exit cli.ExitCoder
		if err == nil || !strings.Contains(out.String(), `"blocked": true`) {
			t.Fatalf("missing risk result: %v, %s", err, out.String())
		}

		if failure == "" && (!errors.As(err, &exit) || exit.ExitCode() != 1) {
			t.Fatalf("expected blocked exit: %v", err)
		}

		if failure != "" && errors.As(err, &exit) {
			t.Fatalf("report error should take priority: %v", err)
		}
	}
}

func TestAnalyzeCountsRisks(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "public"), 0755); err != nil {
		t.Fatal(err)
	}

	for name, sql := range map[string]string{"1_x.up.sql": "SELECT 1;", "1_x.down.sql": "DROP TABLE x;"} {
		if err := os.WriteFile(filepath.Join(dir, "public", name), []byte(sql), 0600); err != nil {
			t.Fatal(err)
		}
	}

	app := newApp(func() (*config.Migration, error) {
		return &config.Migration{Folder: dir}, nil
	})
	var output bytes.Buffer
	app.Writer = &output
	if err := app.Run(t.Context(), []string{"kmt", "analyze", "public"}); err != nil || !strings.Contains(output.String(), "2 SQL files, 1 finding") {
		t.Fatalf("%v %s", err, output.String())
	}
}
