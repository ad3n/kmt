package ai

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/ad3n/kmt/v3/pkg/config"
)

func writeFixture(t *testing.T, path, content string) {
	t.Helper()

	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		t.Fatal(err)
	}

	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
}

func checkFile(t *testing.T, path, want string) {
	t.Helper()

	data, err := os.ReadFile(path)
	if err != nil || string(data) != want {
		t.Fatalf("unexpected contents of %s, error %v", path, err)
	}
}

func TestUpdateAndUninstall(t *testing.T) {
	t.Chdir(t.TempDir())
	path := filepath.Join(".claude", "skills", "kmt", "SKILL.md")
	extra := filepath.Join(filepath.Dir(path), "local.md")
	old := skill("v3.0.3")
	writeFixture(t, path, old)
	writeFixture(t, extra, "user file")

	rows, err := Run("update", nil, Options{DryRun: true})
	if err != nil || len(rows) != 2 || rows[0].Status != "outdated" || rows[0].Action != "update" || rows[1].Action != "" {
		t.Fatalf("preview: %+v, %v", rows, err)
	}

	checkFile(t, path, old)
	if _, err := Run("update", nil, Options{}); err != nil {
		t.Fatal(err)
	}

	current := skill(config.VERSION_STRING)
	checkFile(t, path, current)
	if _, err := os.Stat(".agents"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("update created a missing installation: %v", err)
	}

	agents := []string{"claude"}
	edited := current + "local edits"
	writeFixture(t, path, edited)
	for _, op := range []string{"install", "update", "uninstall"} {
		if _, err := Run(op, agents, Options{}); err == nil {
			t.Fatalf("%s accepted modified file", op)
		}

		checkFile(t, path, edited)
	}

	if _, err := Run("update", agents, Options{Force: true}); err != nil {
		t.Fatal(err)
	}

	checkFile(t, path, current)
	if _, err := Run("uninstall", agents, Options{DryRun: true}); err != nil {
		t.Fatal(err)
	}

	checkFile(t, path, current)
	for range 2 {
		if _, err := Run("uninstall", agents, Options{}); err != nil {
			t.Fatal(err)
		}
	}

	checkFile(t, extra, "user file")
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("skill remains: %v", err)
	}
}

func TestUnmanagedSkillBlocksBatch(t *testing.T) {
	t.Chdir(t.TempDir())
	path := filepath.Join(".agents", "skills", "kmt", "SKILL.md")
	writeFixture(t, path, "custom skill")
	for _, op := range []string{"install", "update", "uninstall"} {
		if _, err := Run(op, []string{"claude", "codex"}, Options{Force: true}); err == nil {
			t.Fatalf("%s accepted unmanaged file", op)
		}

		checkFile(t, path, "custom skill")
		if _, err := os.Stat(".claude"); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("unexpected partial install: %v", err)
		}
	}
}

func TestRejectSkillSymlinks(t *testing.T) {
	t.Chdir(t.TempDir())
	outside := t.TempDir()
	if err := os.Symlink(outside, ".agents"); err != nil {
		t.Fatal(err)
	}

	agent := []string{"codex"}
	if _, err := Run("install", agent, Options{Force: true}); err == nil {
		t.Fatal("accepted linked agent directory")
	}

	if entries, err := os.ReadDir(outside); err != nil || len(entries) != 0 {
		t.Fatalf("unexpected files outside project: %v, %v", entries, err)
	}
}
