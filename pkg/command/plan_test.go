package command

import (
	"context"
	"errors"
	"io"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"github.com/ad3n/kmt/v3/pkg/config"
	"github.com/ad3n/kmt/v3/pkg/db"
	gomigrate "github.com/golang-migrate/migrate/v4"
	"github.com/golang-migrate/migrate/v4/database"
)

func planFixture(t *testing.T) *config.Migration {
	t.Helper()
	folder := t.TempDir()
	schema := filepath.Join(folder, "public")
	if err := os.Mkdir(schema, 0755); err != nil {
		t.Fatal(err)
	}

	for _, name := range []string{"104_orders", "107_status", "109_index"} {
		for _, suffix := range []string{".up.sql", ".down.sql"} {
			if err := os.WriteFile(filepath.Join(schema, name+suffix), nil, 0644); err != nil {
				t.Fatal(err)
			}
		}
	}

	cfg := &config.Migration{
		Folder:      folder,
		Clusters:    map[string][]string{"production": {"prod-c", "prod-a", "prod-b"}},
		Connections: make(map[string]*config.Connection),
	}
	for _, name := range []string{"staging", "prod-a", "prod-b", "prod-c"} {
		cfg.Connections[name] = &config.Connection{Name: name, Schemas: map[string]map[string][]string{"public": nil}}
	}

	return cfg
}

func TestPlanFromMigrationSnapshot(t *testing.T) {
	cfg := planFixture(t)
	versions := map[string]*int{"staging": new(109), "prod-a": new(104), "prod-b": nil, "prod-c": new(107)}
	calls := make(map[string]int)
	read := func(_ context.Context, connection *config.Connection, _ string) (db.MigrationState, error) {
		calls[connection.Name]++

		return db.MigrationState{Version: versions[connection.Name], Dirty: connection.Name == "prod-c"}, nil
	}
	rows, err := planMigrations(t.Context(), cfg, PlanOptions{Target: "production", From: "staging"}, read, loadMigrationSteps)
	if err != nil {
		t.Fatal(err)
	}

	if len(rows) != 3 || !slices.Equal(rows[0].Files, []string{"107_status.up.sql", "109_index.up.sql"}) ||
		!slices.Equal(rows[1].Files, []string{"104_orders.up.sql", "107_status.up.sql", "109_index.up.sql"}) ||
		rows[2].Status != "dirty" {
		t.Fatalf("unexpected plans: %+v", rows)
	}

	if !maps.Equal(calls, map[string]int{"staging": 1, "prod-a": 1, "prod-b": 1, "prod-c": 1}) {
		t.Fatalf("unexpected reads: %v", calls)
	}
}

func TestSyncFromUsesSourceVersion(t *testing.T) {
	cfg := planFixture(t)
	versions := map[string]*int{"staging": new(107), "prod-a": new(104), "prod-b": new(107), "prod-c": new(109)}
	for _, sourceDirty := range []bool{false, true} {
		read := func(_ context.Context, connection *config.Connection, _ string) (db.MigrationState, error) {
			return db.MigrationState{Version: versions[connection.Name], Dirty: sourceDirty && connection.Name == "staging"}, nil
		}
		got := make(map[string]int)
		_, err := applyFrom(t.Context(), cfg, "production", "public", "staging", read, loadMigrationSteps, func(_ context.Context, target string, version int) error {
			got[target] = version

			return nil
		})
		if sourceDirty {
			if err == nil || len(got) != 0 {
				t.Fatalf("dirty source allowed writes: %v, err %v", got, err)
			}

			continue
		}

		if err != nil || !reflect.DeepEqual(got, map[string]int{"prod-a": 107}) {
			t.Fatalf("writes %v, error %v", got, err)
		}
	}
}

type advancedTarget struct {
	database.Driver
	ran bool
}

func (*advancedTarget) Lock() error   { return nil }
func (*advancedTarget) Unlock() error { return nil }
func (*advancedTarget) Close() error  { return nil }

func (*advancedTarget) Version() (int, bool, error) {
	return 109, false, nil
}

func (d *advancedTarget) SetVersion(int, bool) error {
	d.ran = true

	return errors.New("unexpected version write")
}

func (d *advancedTarget) Run(io.Reader) error {
	d.ran = true

	return errors.New("unexpected migration SQL")
}

func TestForwardMigrationSourceDoesNotRollBackConcurrentAdvance(t *testing.T) {
	cfg := planFixture(t)
	source, err := config.OpenMigrationSource(filepath.Join(cfg.Folder, "public"))
	if err != nil {
		t.Fatal(err)
	}

	target := &advancedTarget{}
	migrator, err := gomigrate.NewWithInstance("iofs", forwardMigrationSource{source}, "fixture", target)
	if err != nil {
		t.Fatal(errors.Join(err, source.Close()))
	}
	t.Cleanup(func() {
		sourceErr, dbErr := migrator.Close()
		if err := errors.Join(sourceErr, dbErr); err != nil {
			t.Error(err)
		}
	})
	if err := migrator.Migrate(107); !errors.Is(err, errTargetAhead) || target.ran {
		t.Fatalf("migration error %v, executed SQL or version write %t", err, target.ran)
	}
}

func TestPlanVersionRange(t *testing.T) {
	steps := []migrationStep{
		{version: 0, name: "zero"},
		{version: 3, name: "three"},
		{version: 7, name: "seven"},
	}
	for _, tc := range []struct {
		current, desired *int
		status           string
		files            []string
	}{
		{nil, nil, "up_to_date", []string{}},
		{nil, new(0), "pending", []string{"zero"}},
		{new(0), new(7), "pending", []string{"three", "seven"}},
		{new(3), new(3), "up_to_date", []string{}},
		{new(7), new(3), "ahead", []string{}},
		{new(0), nil, "ahead", []string{}},
		{new(1), new(3), "missing_local_version", []string{}},
		{new(3), new(8), "missing_local_version", []string{}},
	} {
		row := MigrationPlan{Current: db.MigrationState{Version: tc.current}, Desired: tc.desired, Files: []string{}}
		makePlan(&row, steps, false)
		if row.Status != tc.status || !reflect.DeepEqual(row.Files, tc.files) {
			t.Fatalf("got %s %v, want %s %v", row.Status, row.Files, tc.status, tc.files)
		}
	}
}
