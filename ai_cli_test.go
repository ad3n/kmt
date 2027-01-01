package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/ad3n/kmt/v3/pkg/ai"
	"github.com/ad3n/kmt/v3/pkg/config"
)

func runSkillCLI(t *testing.T, args ...string) ([]ai.Result, error) {
	t.Helper()

	var out bytes.Buffer
	app := newApp(func() (*config.Migration, error) {
		t.Fatal("AI command loaded Kmtfile.yml")

		return nil, nil
	})
	app.Writer = &out
	app.ErrWriter = &out
	argv := append([]string{"kmt", "ai"}, args...)
	if err := app.Run(t.Context(), append(argv, "--format", "json")); err != nil {
		return nil, err
	}

	var rows []ai.Result
	if err := json.Unmarshal(out.Bytes(), &rows); err != nil {
		t.Fatalf("invalid JSON %q: %v", out.String(), err)
	}

	return rows, nil
}

func TestOfflineSkills(t *testing.T) {
	t.Chdir(t.TempDir())
	t.Setenv("PATH", t.TempDir())
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)

	rows, err := runSkillCLI(t, "list")
	if err != nil || len(rows) != 5 || rows[0].Detected || rows[1].Detected || rows[4].Agent != "opencode" || rows[4].Detected {
		t.Fatalf("list: %+v, %v", rows, err)
	}

	rows, err = runSkillCLI(t, "install", "claude", "codex", "--dry-run")
	if err != nil || len(rows) != 2 || !rows[0].DryRun || rows[1].Action != "install" {
		t.Fatalf("preview: %+v, %v", rows, err)
	}

	if entries, err := os.ReadDir("."); err != nil || len(entries) != 0 {
		t.Fatalf("unexpected project files: %v, %v", entries, err)
	}

	rows, err = runSkillCLI(t, "install", "claude", "codex", "--project")
	if err != nil || len(rows) != 2 {
		t.Fatalf("install: %+v, %v", rows, err)
	}

	for i, dir := range []string{".claude", ".agents"} {
		path := filepath.Join(dir, "skills", "kmt", "SKILL.md")
		data, err := os.ReadFile(path)
		if err != nil || !bytes.HasPrefix(data, []byte("---\nname: kmt\n")) || rows[i].Path != path {
			t.Fatalf("unexpected skill %s: %v", path, err)
		}
	}

	rows, err = runSkillCLI(t, "install", "codex", "-g")
	if err != nil || len(rows) != 1 || rows[0].Path != filepath.Join(home, ".agents", "skills", "kmt", "SKILL.md") {
		t.Fatalf("global: %+v, %v", rows, err)
	}

	for _, args := range [][]string{{"install", "claude", "codex"}, {"update"}, {"status"}} {
		rows, err := runSkillCLI(t, args...)
		if err != nil || len(rows) < 2 {
			t.Fatalf("%v: %+v, %v", args, rows, err)
		}

		for _, row := range rows[:2] {
			if row.Action != "" || row.Status != "installed" || row.Version != config.VERSION_STRING {
				t.Fatalf("unexpected change: %+v", row)
			}
		}
	}

	if _, err := runSkillCLI(t, "uninstall", "codex"); err != nil {
		t.Fatal(err)
	}

	rows, err = runSkillCLI(t, "status", "codex", "--global")
	if err != nil || len(rows) != 1 || rows[0].Status != "installed" {
		t.Fatalf("global scope changed: %+v, %v", rows, err)
	}

	if _, err := os.Stat(filepath.Join(".agents", "skills", "kmt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("project skill remains: %v", err)
	}
}

func TestSkillAgentSelection(t *testing.T) {
	t.Chdir(t.TempDir())
	bin := t.TempDir()
	t.Setenv("PATH", bin)
	for _, args := range [][]string{
		{"install"}, {"uninstall"}, {"list", "claude"}, {"install", "--all"},
		{"install", "claude", "--all"}, {"install", "claude", "../other"},
		{"install", "codex", "--project", "--global"},
	} {
		if _, err := runSkillCLI(t, args...); err == nil {
			t.Fatalf("accepted %v", args)
		}
	}

	if err := os.WriteFile(filepath.Join(bin, "claude"), []byte("#!/bin/sh\nexit 1\n"), 0755); err != nil {
		t.Fatal(err)
	}

	rows, err := runSkillCLI(t, "install", "--all")
	if err != nil || len(rows) != 1 || rows[0].Agent != "claude" || !rows[0].Detected || rows[0].Action != "install" {
		t.Fatalf("detected agents: %+v, %v", rows, err)
	}
}

func TestMultiAgentDoctor(t *testing.T) {
	t.Chdir(t.TempDir())
	bin := t.TempDir()
	t.Setenv("PATH", bin)
	for _, name := range []string{"gemini", "cursor-agent"} {
		if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\nexit 1\n"), 0755); err != nil {
			t.Fatal(err)
		}
	}

	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}

	if err := os.Symlink(executable, filepath.Join(bin, "kmt")); err != nil {
		t.Fatal(err)
	}

	rows, err := runSkillCLI(t, "install", "--all")
	if err != nil || len(rows) != 2 || rows[0].Agent != "cursor" || rows[1].Agent != "gemini" {
		t.Fatalf("unexpected selection: %+v, %v", rows, err)
	}

	rows, err = runSkillCLI(t, "doctor")
	if err != nil || len(rows) != 5 || len(rows[0].Advice) == 0 || rows[4].Agent != "opencode" || rows[4].Detected || rows[4].Status != "missing" || len(rows[4].Advice) == 0 {
		t.Fatalf("missing advice: %+v, %v", rows, err)
	}

	for _, row := range rows[2:4] {
		if row.Path != filepath.Join("."+row.Agent, "skills", "kmt", "SKILL.md") || len(row.Advice) != 0 || row.Status != "installed" {
			t.Fatalf("unexpected diagnosis: %+v", row)
		}
	}
}

func TestMCPRegistration(t *testing.T) {
	t.Chdir(t.TempDir())
	home := t.TempDir()
	for _, key := range []string{"HOME", "XDG_CONFIG_HOME", "APPDATA"} {
		t.Setenv(key, home)
	}

	for _, key := range []string{"OPENCODE_CONFIG", "OPENCODE_CONFIG_CONTENT", "OPENCODE_CONFIG_DIR"} {
		t.Setenv(key, "")
	}

	for _, name := range []string{"claude", "codex", "gemini", "cursor", "opencode"} {
		path, snippet, err := ai.MCPConfig(name)
		if err != nil {
			t.Fatal(err)
		}

		for _, flag := range []string{"--dry-run", "--project", "--project"} {
			rows, err := runSkillCLI(t, "install", name, "--mcp", flag)
			if err != nil || len(rows) != 2 || !rows[1].MCP {
				t.Fatalf("%s registration: %+v, %v", name, rows, err)
			}

			if flag == "--dry-run" {
				if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("preview wrote %s", path)
				}

				continue
			}

			if data, err := os.ReadFile(path); err != nil || string(data) != snippet {
				t.Fatalf("unexpected registration %s: %v", path, err)
			}
		}

		if _, err := runSkillCLI(t, "uninstall", name, "--mcp"); err != nil {
			t.Fatal(err)
		}

		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("registration remains: %v", err)
		}

		if err := os.WriteFile(path, []byte("custom"), 0600); err != nil {
			t.Fatal(err)
		}

		if _, err := runSkillCLI(t, "install", name, "--mcp", "--force"); err == nil {
			t.Fatal("accepted existing configuration")
		}

		if data, err := os.ReadFile(path); err != nil || string(data) != "custom" {
			t.Fatal("custom settings changed")
		}
	}
}
