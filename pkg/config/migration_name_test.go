package config

import (
	"testing"

	"github.com/golang-migrate/migrate/v4/source"
)

func FuzzMigrationName(f *testing.F) {
	for _, name := range []string{"1_.up.sql", "0_.down.sql", "002_x.down.sql", "1_x.up.down.up.sql", "1_x.up.sql.gz", "1_x.up.", "1_x\n.up.sql", "18446744073709551616_x.up.sql", "+1_x.down.sql", "bad.sql"} {
		f.Add(name)
	}

	f.Fuzz(func(t *testing.T, name string) {
		want, err := source.DefaultParse(name)
		version, direction, ok := migrationName(name)
		if ok != (err == nil) || ok && (version != want.Version || direction != want.Direction) {
			t.Fatalf("mismatch for %q: got %d %s %v, want %v %v", name, version, direction, ok, want, err)
		}
	})
}
