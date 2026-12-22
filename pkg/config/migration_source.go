package config

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/golang-migrate/migrate/v4/source"
	"github.com/golang-migrate/migrate/v4/source/iofs"
)

type (
	migrationFS struct {
		fs.FS
		root     *os.Root
		snapshot []fs.DirEntry
	}

	borrowedMigrationSource struct {
		source.Driver
	}
)

func (borrowedMigrationSource) Close() error {
	return nil
}

func (m migrationFS) Close() error {
	return m.root.Close()
}

func OpenMigrationSource(folder string) (source.Driver, error) {
	driver, _, err := OpenMigrationSnapshot(folder)

	return driver, err
}

func OpenMigrationSnapshot(folder string) (source.Driver, []MigrationFile, error) {
	dir, err := openDirectory(folder)
	if err != nil {
		return nil, nil, err
	}

	fsys := dir.FS()
	entries, files, err := scanMigrationFiles(fsys, ".")
	if err != nil {
		return nil, nil, errors.Join(err, dir.Close())
	}

	driver, err := iofs.New(migrationFS{FS: fsys, root: dir, snapshot: pairMigrationFiles(entries, files)}, ".")
	if err != nil {
		return nil, nil, errors.Join(err, dir.Close())
	}

	return driver, files, nil
}

func openDirectory(folder string) (*os.Root, error) {
	path := filepath.Clean(folder)
	if path == "." || path == filepath.Dir(path) {
		return os.OpenRoot(path)
	}

	return OpenSchemaRoot(filepath.Dir(path), filepath.Base(path))
}

func OpenSchemaRoot(folder, schema string) (*os.Root, error) {
	if !filepath.IsLocal(schema) || schema == "." || strings.ContainsAny(schema, `/\`) {
		return nil, fmt.Errorf("invalid migration schema %q", schema)
	}

	base, err := os.OpenRoot(folder)
	if err != nil {
		return nil, err
	}

	info, err := base.Lstat(schema)
	if err != nil {
		return nil, errors.Join(err, base.Close())
	}

	if !info.IsDir() {
		return nil, errors.Join(fmt.Errorf("expected a real migration directory for %q", schema), base.Close())
	}

	dir, err := base.OpenRoot(schema)
	if closeErr := base.Close(); closeErr != nil {
		if dir != nil {
			return nil, errors.Join(closeErr, dir.Close())
		}

		return nil, errors.Join(err, closeErr)
	}

	return dir, err
}

type MigrationFile struct {
	Name        string
	Counterpart string
	Version     uint
	Direction   source.Direction
}

func ScanMigrationFiles(folder string) (files []MigrationFile, err error) {
	path := filepath.Clean(folder)
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}

	if !info.IsDir() {
		return nil, fmt.Errorf("expected a real migration directory for %q", path)
	}

	dir, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, dir.Close()) }()

	opened, err := dir.Stat()
	if err != nil {
		return nil, err
	}

	if !os.SameFile(info, opened) {
		return nil, fmt.Errorf("migration directory changed: %q", path)
	}

	entries, err := dir.ReadDir(-1)
	if err != nil {
		return nil, err
	}

	slices.SortFunc(entries, func(a, b fs.DirEntry) int {
		return strings.Compare(a.Name(), b.Name())
	})
	_, files, err = parseMigrationEntries(entries)

	return files, err
}

func ScanMigrationRoot(dir *os.Root) ([]MigrationFile, error) {
	_, files, err := scanMigrationFiles(dir.FS(), ".")

	return files, err
}

func scanMigrationFiles(fsys fs.FS, dir string) ([]fs.DirEntry, []MigrationFile, error) {
	entries, err := fs.ReadDir(fsys, dir)
	if err != nil {
		return nil, nil, err
	}

	return parseMigrationEntries(entries)
}

func migrationName(name string) (uint, source.Direction, bool) {
	prefix, rest, ok := strings.Cut(name, "_")
	if ok && !strings.Contains(rest, "\n") {
		version, err := strconv.ParseUint(prefix, 10, 64)
		switch {
		case err == nil && strings.HasSuffix(rest, ".up.sql"):
			return uint(version), source.Up, true
		case err == nil && strings.HasSuffix(rest, ".down.sql"):
			return uint(version), source.Down, true
		}
	}

	migration, err := source.DefaultParse(name)
	if err != nil {
		return 0, "", false
	}

	return migration.Version, migration.Direction, true
}

func parseMigrationEntries(entries []fs.DirEntry) ([]fs.DirEntry, []MigrationFile, error) {
	files := make([]MigrationFile, 0, len(entries))
	for _, entry := range entries {
		mode := entry.Type()
		if !mode.IsRegular() && mode&fs.ModeSymlink == 0 {
			continue
		}

		name := entry.Name()
		version, direction, ok := migrationName(name)
		if !ok {
			if mode.IsRegular() {
				files = append(files, MigrationFile{Name: name})
			}

			continue
		}

		suffix := "." + string(direction) + "."
		index := strings.LastIndex(name, suffix)
		if index < 0 {
			files = append(files, MigrationFile{Name: name})

			continue
		}

		if mode&fs.ModeSymlink != 0 {
			return nil, nil, fmt.Errorf("migration file %q must not be a symlink", name)
		}

		other := ".down."
		if direction == source.Down {
			other = ".up."
		}

		files = append(files, MigrationFile{
			Name:        name,
			Counterpart: name[:index] + other + name[index+len(suffix):],
			Version:     version,
			Direction:   direction,
		})
	}

	if len(files) == 0 {
		return entries, nil, nil
	}

	return entries, files, nil
}

func (m migrationFS) ReadDir(dir string) ([]fs.DirEntry, error) {
	if dir == "." && m.snapshot != nil {
		return m.snapshot, nil
	}

	entries, files, err := scanMigrationFiles(m.FS, dir)
	if err != nil {
		return nil, err
	}

	return pairMigrationFiles(entries, files), nil
}

func pairMigrationFiles(entries []fs.DirEntry, files []MigrationFile) []fs.DirEntry {
	counterparts := make(map[string]string, len(files))
	for _, file := range files {
		if file.Counterpart != "" {
			counterparts[file.Name] = file.Counterpart
		}
	}

	paired := make([]fs.DirEntry, 0, len(counterparts))
	for _, entry := range entries {
		counterpart := counterparts[entry.Name()]
		if _, ok := counterparts[counterpart]; ok {
			paired = append(paired, entry)
		}
	}

	return paired
}
