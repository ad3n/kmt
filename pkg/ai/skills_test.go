package ai

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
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
	if err != nil || len(rows) != 5 || rows[0].Status != "outdated" || rows[0].Action != "update" || rows[1].Action != "" || rows[4].Agent != "opencode" || rows[4].Action != "" {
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

func TestOpenCodeProjectConfigConflicts(t *testing.T) {
	paths := []string{"opencode.json", "opencode.jsonc", filepath.Join(".opencode", "opencode.json"), filepath.Join(".opencode", "opencode.jsonc")}
	for _, path := range paths {
		t.Run(path, func(t *testing.T) {
			t.Chdir(t.TempDir())
			const existing = `{"mcp":{"servers":{"kmt":{"type":"local","command":["existing"]}}}}`
			writeFixture(t, path, existing)
			if _, err := Run("install", []string{"opencode"}, Options{Force: true, MCP: true}); err == nil || !strings.Contains(err.Error(), "kmt mcp config opencode") {
				t.Fatalf("expected manual merge for %s, got %v", path, err)
			}

			checkFile(t, path, existing)
			for _, candidate := range paths {
				if candidate != path {
					if _, err := os.Stat(candidate); !errors.Is(err, os.ErrNotExist) {
						t.Fatalf("created conflicting config %s: %v", candidate, err)
					}
				}
			}

			if _, err := os.Stat(filepath.Join(".opencode", "skills")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("failed registration wrote a skill: %v", err)
			}
		})
	}
}

func TestOpenCodeMCPSnippet(t *testing.T) {
	_, snippet, err := MCPConfig("opencode")
	if err != nil {
		t.Fatal(err)
	}

	var settings struct {
		MCP struct {
			Servers map[string]struct {
				Type    string
				Command []string
			}
		}
	}
	if err := json.Unmarshal([]byte(snippet), &settings); err != nil {
		t.Fatal(err)
	}

	server := settings.MCP.Servers["kmt"]
	if server.Type != "local" || !slices.Equal(server.Command, []string{"kmt", "mcp", "serve"}) {
		t.Fatalf("unexpected OpenCode MCP server: %+v", server)
	}
}

func TestOpenCodeInheritedMCPConflict(t *testing.T) {
	parent := t.TempDir()
	project := filepath.Join(parent, "project")
	if err := os.Mkdir(project, 0755); err != nil {
		t.Fatal(err)
	}

	t.Chdir(project)
	for _, key := range []string{"OPENCODE_CONFIG", "OPENCODE_CONFIG_CONTENT", "OPENCODE_CONFIG_DIR"} {
		t.Setenv(key, "")
	}

	path := filepath.Join(parent, ".opencode", "opencode.jsonc")
	const existing = `{"mcp":{"servers":{"kmt":{"type":"local","command":["existing"]}}}}`
	writeFixture(t, path, existing)
	if _, err := Run("install", []string{"opencode"}, Options{MCP: true}); err == nil || !strings.Contains(err.Error(), "inherited KMT MCP server") {
		t.Fatalf("expected inherited config conflict, got %v", err)
	}

	checkFile(t, path, existing)
	destination, _, err := MCPConfig("opencode")
	if err != nil {
		t.Fatal(err)
	}

	if _, err := os.Stat(destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("created a config that shadows an inherited server: %v", err)
	}

	t.Run("symlinked working directory", func(t *testing.T) {
		link := filepath.Join(t.TempDir(), "project-link")
		if err := os.Symlink(project, link); err != nil {
			t.Skipf("symlink unavailable: %v", err)
		}

		t.Chdir(link)
		if _, err := Run("install", []string{"opencode"}, Options{MCP: true}); err == nil || !strings.Contains(err.Error(), "inherited KMT MCP server") {
			t.Fatalf("expected a conflict from the physical parent, got %v", err)
		}

		if _, err := os.Stat(destination); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("created a config that shadows an inherited server: %v", err)
		}
	})
}

func TestOpenCodeRefusesInheritedConfigSubstitutions(t *testing.T) {
	for _, test := range []struct {
		name     string
		location string
		body     string
	}{
		{
			name:     "environment server name",
			location: "parent/opencode.json",
			body:     `{"mcp":{"servers":{"{env:KMT_TEST_SERVER_ID}":{"type":"local","command":["existing"]}}}}`,
		},
		{
			name:     "file server name",
			location: "xdg/opencode/opencode.jsonc",
			body:     `{"mcp":{"servers":{"{file:server-id}":{"type":"local","command":["existing"]}}}}`,
		},
		{
			name:     "environment section name",
			location: "parent/opencode.json",
			body:     `{"{env:KMT_TEST_SECTION}":{"servers":{"kmt":{"type":"local","command":["existing"]}}}}`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			root := t.TempDir()
			project := filepath.Join(root, "parent", "project")
			if err := os.MkdirAll(project, 0755); err != nil {
				t.Fatal(err)
			}

			t.Chdir(project)
			for _, key := range []string{"OPENCODE_CONFIG", "OPENCODE_CONFIG_CONTENT", "OPENCODE_CONFIG_DIR"} {
				t.Setenv(key, "")
			}

			t.Setenv("XDG_CONFIG_HOME", filepath.Join(root, "xdg"))
			t.Setenv("KMT_TEST_SERVER_ID", "kmt")
			t.Setenv("KMT_TEST_SECTION", "mcp")
			inherited := filepath.Join(root, filepath.FromSlash(test.location))
			writeFixture(t, inherited, test.body)
			if test.name == "file server name" {
				writeFixture(t, filepath.Join(filepath.Dir(inherited), "server-id"), "kmt")
			}

			if _, err := Run("install", []string{"opencode"}, Options{MCP: true, Force: true}); err == nil || !strings.Contains(err.Error(), "kmt mcp config opencode") {
				t.Fatalf("expected automatic registration to be refused with manual merge guidance, got %v", err)
			}

			checkFile(t, inherited, test.body)
			for _, path := range []string{".opencode", ".kmt"} {
				if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("refused registration wrote %s: %v", path, err)
				}
			}

			if _, err := Run("install", []string{"opencode"}, Options{}); err != nil {
				t.Fatalf("skill-only install failed: %v", err)
			}

			checkFile(t, filepath.Join(".opencode", "skills", "kmt", "SKILL.md"), skill(config.VERSION_STRING))
			if _, err := os.Stat(filepath.Join(".opencode", "opencode.jsonc")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("skill-only install registered MCP: %v", err)
			}
		})
	}
}

func TestOpenCodeGlobalSkill(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	t.Setenv("XDG_CONFIG_HOME", "")
	rows, err := Run("install", []string{"opencode"}, Options{Global: true})
	path := filepath.Join(home, ".config", "opencode", "skills", "kmt", "SKILL.md")
	if err != nil || len(rows) != 1 || rows[0].Path != path {
		t.Fatalf("unexpected global install: %+v, %v", rows, err)
	}

	checkFile(t, path, skill(config.VERSION_STRING))
	if _, err := os.Stat(filepath.Join(home, ".config", "opencode", "opencode.jsonc")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("skill install unexpectedly registered MCP: %v", err)
	}
}

func TestOpenCodeGlobalSkillUsesXDG(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	configDir := filepath.Join(t.TempDir(), "custom")
	t.Setenv("XDG_CONFIG_HOME", configDir)
	if _, err := Run("install", []string{"opencode"}, Options{Global: true}); err != nil {
		t.Fatal(err)
	}

	checkFile(t, filepath.Join(configDir, "opencode", "skills", "kmt", "SKILL.md"), skill(config.VERSION_STRING))
	if _, err := os.Stat(filepath.Join(home, ".config", "opencode")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("skill install used the default config directory: %v", err)
	}

	for _, key := range []string{"OPENCODE_CONFIG", "OPENCODE_CONFIG_CONTENT", "OPENCODE_CONFIG_DIR"} {
		t.Setenv(key, "")
	}

	t.Chdir(t.TempDir())
	config := filepath.Join(configDir, "opencode", "opencode.json")
	const existing = `{"mcp":{"servers":{"kmt":{"type":"local","command":["existing"]}}}}`
	writeFixture(t, config, existing)
	if _, err := Run("install", []string{"opencode"}, Options{MCP: true}); err == nil || !strings.Contains(err.Error(), "inherited KMT MCP server") {
		t.Fatalf("expected a conflict from the XDG config directory, got %v", err)
	}

	checkFile(t, config, existing)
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
