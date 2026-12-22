package main

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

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
