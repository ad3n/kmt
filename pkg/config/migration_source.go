package config

import (
	"errors"
	"io/fs"
	"os"
	"path"
	"strings"

	"github.com/golang-migrate/migrate/v4/source"
	"github.com/golang-migrate/migrate/v4/source/iofs"
)

type (
	migrationFS struct {
		fs.FS
		snapshot []fs.DirEntry
	}

	borrowedMigrationSource struct {
		source.Driver
	}
)

func (borrowedMigrationSource) Close() error {
	return nil
}

func OpenMigrationSource(folder string) (source.Driver, error) {
	return iofs.New(migrationFS{FS: os.DirFS(folder)}, ".")
}

func OpenMigrationSnapshot(folder string) (source.Driver, []MigrationFile, error) {
	fsys := os.DirFS(folder)
	entries, files, err := scanMigrationFiles(fsys, ".")
	if err != nil {
		return nil, nil, err
	}

	driver, err := iofs.New(migrationFS{FS: fsys, snapshot: pairMigrationFiles(entries, files)}, ".")

	return driver, files, err
}

type MigrationFile struct {
	Name        string
	Counterpart string
	Version     uint
	Direction   source.Direction
}

func ScanMigrationFiles(folder string) ([]MigrationFile, error) {
	_, files, err := scanMigrationFiles(os.DirFS(folder), ".")

	return files, err
}

func scanMigrationFiles(fsys fs.FS, dir string) ([]fs.DirEntry, []MigrationFile, error) {
	entries, err := fs.ReadDir(fsys, dir)
	if err != nil {
		return nil, nil, err
	}

	files := make([]MigrationFile, 0, len(entries))
	for _, entry := range entries {
		mode := entry.Type()
		if !mode.IsRegular() && mode&fs.ModeSymlink == 0 {
			continue
		}

		name := entry.Name()
		migration, err := source.DefaultParse(name)
		if err != nil {
			if mode.IsRegular() {
				files = append(files, MigrationFile{Name: name})
			}

			continue
		}

		direction := "." + string(migration.Direction) + "."
		index := strings.LastIndex(name, direction)
		if index < 0 {
			files = append(files, MigrationFile{Name: name})

			continue
		}

		if mode&fs.ModeSymlink != 0 {
			info, err := fs.Stat(fsys, path.Join(dir, name))
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}

			if err != nil {
				return nil, nil, err
			}

			if !info.Mode().IsRegular() {
				continue
			}
		}

		other := ".down."
		if migration.Direction == source.Down {
			other = ".up."
		}

		files = append(files, MigrationFile{
			Name:        name,
			Counterpart: name[:index] + other + name[index+len(direction):],
			Version:     migration.Version,
			Direction:   migration.Direction,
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
