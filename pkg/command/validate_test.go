package command

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestValidateMigrationFiles(t *testing.T) {
	root := t.TempDir()
	schema := filepath.Join(root, "public")
	if err := os.Mkdir(schema, 0755); err != nil {
		t.Fatal(err)
	}

	for _, file := range []string{
		"104_add_orders.up.sql", "107_add_index.up.sql", "107_add_index.down.sql",
		"0107_add_status.up.sql", "0107_add_status.down.sql", "109_broken.sql",
		"112_gap.up.sql", "112_gap.down.sql", "README.md", ".kmt-stage-123",
	} {
		if err := os.WriteFile(filepath.Join(schema, file), nil, 0644); err != nil {
			t.Fatal(err)
		}
	}

	findings, err := ValidateMigrations(root, nil)
	if err != nil {
		t.Fatal(err)
	}

	var codes []string
	for _, finding := range findings {
		codes = append(codes, finding.Code)
	}

	if want := []string{"missing_pair", "duplicate_version", "invalid_name"}; !slices.Equal(codes, want) {
		t.Fatalf("got %+v, want codes %v", findings, want)
	}
}

func TestValidateRejectsVersionOutsideMigratorRange(t *testing.T) {
	root := t.TempDir()
	folder := filepath.Join(root, "public")
	if err := os.Mkdir(folder, 0755); err != nil {
		t.Fatal(err)
	}

	version := uint(math.MaxInt) + 1
	for _, direction := range []string{"up", "down"} {
		path := filepath.Join(folder, fmt.Sprintf("%d_large.%s.sql", version, direction))
		if err := os.WriteFile(path, nil, 0644); err != nil {
			t.Fatal(err)
		}
	}

	findings, err := ValidateMigrations(root, []string{"public"})
	if err != nil || len(findings) != 1 || findings[0].Code != "version_out_of_range" {
		t.Fatalf("findings %+v, err %v", findings, err)
	}
}
