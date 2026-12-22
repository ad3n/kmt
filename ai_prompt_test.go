package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ad3n/kmt/v3/pkg/config"
	"github.com/urfave/cli/v3"
)

func promptCLI(ctx context.Context, t *testing.T, args ...string) (string, string, error) {
	t.Helper()

	var stdout, stderr bytes.Buffer
	app := newApp(func() (*config.Migration, error) {
		t.Fatal("prompt loaded Kmtfile.yml")

		return nil, nil
	})
	app.Writer = &stdout
	app.ErrWriter = &stderr
	err := app.Run(ctx, append([]string{"kmt", "ai"}, args...))

	return stdout.String(), stderr.String(), err
}

func TestAgentPrompts(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	t.Setenv("PATH", dir)
	prompt := "buat tabel 'items'\n$(touch bad) $HOME ; --force"
	for _, tc := range []struct {
		name   string
		binary string
		flags  string
		prefix string
	}{
		{"codex", "codex", "exec\n--sandbox\nworkspace-write\n", "$kmt "},
		{"claude", "claude", "-p\n", "Use the KMT migration skill. "},
		{"cursor", "cursor-agent", "-p\n--output-format\ntext\n", "Use the KMT migration skill. "},
		{"gemini", "gemini", "-p\n", "Use the KMT migration skill. "},
	} {
		script := "#!/bin/sh\nprintf '%s\\n' \"$@\"\nprintf 'agent progress' >&2\n"
		if err := os.WriteFile(filepath.Join(dir, tc.binary), []byte(script), 0755); err != nil {
			t.Fatal(err)
		}

		args := []string{"--agent", tc.name, prompt}
		out, stderr, err := promptCLI(t.Context(), t, args...)
		if err != nil || out != tc.flags+tc.prefix+prompt+"\n" || stderr != "agent progress" {
			t.Fatalf("%s: %q %q %v", tc.name, out, stderr, err)
		}
	}

	out, _, err := promptCLI(t.Context(), t, prompt)
	if err != nil || out != "exec\n--sandbox\nworkspace-write\n$kmt "+prompt+"\n" {
		t.Fatalf("default agent: %q %v", out, err)
	}

	if _, err := os.Stat("bad"); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("unexpected shell execution")
	}
}

func TestAgentErrors(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	t.Setenv("PATH", dir)
	for _, name := range []string{"codex", "cursor"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("#!/bin/sh\necho launched\nexit 17\n"), 0755); err != nil {
			t.Fatal(err)
		}
	}

	for _, args := range [][]string{
		{" "}, {"two", "arguments"}, {"--agent", "../codex", "test"}, {"--agent", "unknown", "test"},
		{"--agent", "claude", "test"}, {"--agent", "cursor", "test"}, {"--agent", "codex"},
		{"--agent", "codex", "--agent", "gemini", "test"}, {"--agent", "codex", "list"},
	} {
		out, _, err := promptCLI(t.Context(), t, args...)
		if err == nil || strings.Contains(out, "launched") {
			t.Fatalf("unexpected launch %q %q %v", args, out, err)
		}
	}

	out, _, err := promptCLI(t.Context(), t)
	if err != nil || !strings.Contains(out, "install") || strings.Contains(out, "launched") {
		t.Fatalf("missing help: %q %v", out, err)
	}

	_, _, err = promptCLI(t.Context(), t, "private prompt")
	var exit cli.ExitCoder
	if !errors.As(err, &exit) || exit.ExitCode() != 17 || strings.Contains(err.Error(), "private prompt") {
		t.Fatalf("agent failure: %v", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := promptCLI(ctx, t, "test"); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation: %v", err)
	}
}
