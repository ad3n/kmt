package command

import (
	"cmp"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/ad3n/kmt/v3/pkg/config"
)

type ValidationFinding struct {
	Schema  string `json:"schema"`
	File    string `json:"file"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

func ValidateMigrations(folder string, schemas []string) ([]ValidationFinding, error) {
	if len(schemas) == 0 {
		entries, err := os.ReadDir(folder)
		if err != nil {
			return nil, err
		}

		for _, entry := range entries {
			if entry.IsDir() && !strings.HasPrefix(entry.Name(), ".") {
				schemas = append(schemas, entry.Name())
			}
		}
	}

	findings := []ValidationFinding{}
	for _, schema := range schemas {
		if !validMigrationComponent(schema) {
			return nil, fmt.Errorf("invalid migration schema %q", schema)
		}

		files, err := config.ScanMigrationFiles(filepath.Join(folder, schema))
		if err != nil {
			return nil, fmt.Errorf("scan schema %q: %w", schema, err)
		}

		findings = append(findings, validateMigrationFiles(schema, files)...)
	}

	slices.SortFunc(findings, func(a, b ValidationFinding) int {
		return cmp.Or(cmp.Compare(a.Schema, b.Schema), cmp.Compare(a.File, b.File), cmp.Compare(a.Code, b.Code))
	})

	return findings, nil
}

func validateMigrationFiles(schema string, files []config.MigrationFile) []ValidationFinding {
	var findings []ValidationFinding
	add := func(name, code, message string) {
		findings = append(findings, ValidationFinding{Schema: schema, File: name, Code: code, Message: message})
	}
	valid := make(map[string]bool, len(files))
	for _, file := range files {
		if file.Counterpart != "" && strings.HasSuffix(file.Name, ".sql") {
			valid[file.Name] = true
		}
	}

	versions := make(map[uint]string)
	for _, file := range files {
		if !valid[file.Name] {
			if file.Name[0] >= '0' && file.Name[0] <= '9' {
				add(file.Name, "invalid_name", "expected <version>_<name>.up.sql or <version>_<name>.down.sql")
			}

			continue
		}

		if !valid[file.Counterpart] {
			add(file.Name, "missing_pair", "missing "+file.Counterpart)

			continue
		}

		if !strings.HasSuffix(file.Name, ".up.sql") {
			continue
		}

		if file.Version > math.MaxInt {
			add(file.Name, "version_out_of_range", fmt.Sprintf("version %d exceeds the supported range", file.Version))

			continue
		}

		if first, ok := versions[file.Version]; ok {
			add(file.Name, "duplicate_version", fmt.Sprintf("version %d is also used by %s", file.Version, first))

			continue
		}

		versions[file.Version] = file.Name
	}

	return findings
}
