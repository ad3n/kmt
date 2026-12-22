package ai

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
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
	if err != nil || len(rows) != 4 || rows[0].Status != "outdated" || rows[0].Action != "update" || rows[1].Action != "" {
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

func TestNewerSkillAndLegacyUpgrade(t *testing.T) {
	t.Chdir(t.TempDir())
	path := filepath.Join(".agents", "skills", "kmt", "SKILL.md")
	writeFixture(t, path, skill("v3.12.10"))
	names := []string{"codex"}
	rows, err := Run("doctor", names, Options{})
	if err != nil || rows[0].Status != "newer" || len(rows[0].Advice) == 0 {
		t.Fatalf("unexpected diagnosis %v: %v", rows, err)
	}

	for _, op := range []string{"install", "update"} {
		if _, err := Run(op, names, Options{Force: true}); err == nil {
			t.Fatalf("allowed downgrade with %s", op)
		}

		checkFile(t, path, skill("v3.12.10"))
	}

	if _, err := Run("update", names, Options{AllowDowngrade: true}); err != nil {
		t.Fatal(err)
	}

	checkFile(t, path, skill(config.VERSION_STRING))
	writeFixture(t, path, strings.Replace(skill("v3.5.0"), marker, legacyMarker, 1))
	if _, err := Run("update", names, Options{}); err != nil {
		t.Fatal(err)
	}

	checkFile(t, path, skill(config.VERSION_STRING))
}

func TestRollbackBatchAfterConflict(t *testing.T) {
	t.Chdir(t.TempDir())
	root, err := os.OpenRoot(".")
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := root.Close(); err != nil {
			t.Error(err)
		}
	}()

	b := batch{root: root}
	for _, path := range []string{"update", "remove"} {
		writeFixture(t, path, "original")
		file, err := readLocal(root, path)
		if err != nil {
			t.Fatal(err)
		}

		content := ""
		if path == "update" {
			content = "new"
		}

		b.add(file, content)
	}

	b.add(localFile{path: filepath.Join("created", "file")}, "staged")
	b.add(localFile{path: "conflict"}, "staged")
	writeFixture(t, "conflict", "concurrent")
	if err := b.run(); err == nil {
		t.Fatal("expected failure during publish")
	}

	checkFile(t, "update", "original")
	checkFile(t, "remove", "original")
	checkFile(t, "conflict", "concurrent")
	if items, err := os.ReadDir("."); err != nil || len(items) != 3 {
		t.Fatalf("unexpected output after rollback: %v, %v", items, err)
	}
}

func TestMCPNeedsOwnership(t *testing.T) {
	t.Chdir(t.TempDir())
	path, snippet, err := MCPConfig("claude")
	if err != nil {
		t.Fatal(err)
	}

	writeFixture(t, path, snippet)
	for _, op := range []string{"install", "uninstall"} {
		if _, err := Run(op, []string{"claude"}, Options{Force: true, MCP: true}); err == nil {
			t.Fatal("accepted manual config")
		}

		checkFile(t, path, snippet)
	}
}

func TestDoctorDoesNotRunUnknownBinary(t *testing.T) {
	t.Chdir(t.TempDir())
	bin := t.TempDir()
	t.Setenv("PATH", bin)
	if err := os.WriteFile(filepath.Join(bin, "kmt"), []byte("#!/bin/sh\necho ran > invoked\n"), 0755); err != nil {
		t.Fatal(err)
	}

	if binaryAdvice() == "" {
		t.Fatal("expected unverified executable warning")
	}

	if _, err := os.Stat("invoked"); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("doctor executed untrusted binary")
	}
}
