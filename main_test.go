package main

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/ad3n/kmt/v3/pkg/command"
	"github.com/ad3n/kmt/v3/pkg/config"
	"github.com/urfave/cli/v3"
)

func TestParseFlagList(t *testing.T) {
	tests := []struct {
		name  string
		value string
		want  []string
	}{
		{
			name:  "single",
			value: "users",
			want:  []string{"users"},
		},
		{
			name:  "trim empty and duplicate",
			value: " users, orders,users, , ",
			want:  []string{"users", "orders"},
		},
		{
			name:  "all",
			value: "all",
			want:  []string{"all"},
		},
		{
			name:  "all overrides names",
			value: "users,all,orders",
			want:  []string{"all"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := parseFlagList(tt.value)
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("parseFlagList(%q) = %v, want %v", tt.value, got, tt.want)
			}
		})
	}
}

func TestV3CommandArguments(t *testing.T) {
	for _, args := range [][]string{
		{"make", "public", "staging", "production"},
		{"sync", "staging", "production", "public"},
		{"generate", "staging"},
		{"make", "production", "public", "--from", "a", "--from", "b"},
		{"sync", "production", "public", "--from", "a", "--exclude", "b"},
		{"up", "production", "public", "extra"},
		{"sync", "production", ""},
		{"sync", "production", "", "--from", "staging"},
		{"make", "production", "", "--from", "staging"},
		{"diff", "production", "", "--from", "staging", "--table", "orders", "--format", "sql"},
		{"compare", "staging", "production"},
		{"inspect", "orders", "public", "production"},
	} {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			app := newApp(func() (*config.Migration, error) {
				t.Fatal("invalid arguments loaded configuration")

				return nil, nil
			})
			if err := app.Run(t.Context(), append([]string{"kmt"}, args...)); err == nil {
				t.Fatal("expected usage error")
			}
		})
	}
}

func TestHelpAboutAndUpgradeWithoutConfig(t *testing.T) {
	for _, args := range [][]string{
		{"help"},
		{"help", "up"},
		{"about"},
		{"a"},
		{"upgrade", "--help"},
		{"u", "--help"},
		{"up", "--help"},
		{"diff", "--help"},
	} {
		app := newApp(func() (*config.Migration, error) {
			t.Fatal("command loaded configuration")

			return nil, nil
		})
		if err := app.Run(t.Context(), append([]string{"kmt"}, args...)); err != nil {
			t.Fatal(err)
		}
	}
}

func TestConfiguredCommandsLoadOnce(t *testing.T) {
	for _, args := range [][]string{
		{"sync", "cluster", "public"},
		{"up", "prod", "public"},
		{"make", "prod", "public", "--from", "dev"},
		{"rollback", "prod", "public", "1"},
		{"run", "prod", "public", "1"},
		{"set", "prod", "public", "1"},
		{"migrate", "prod", "public", "1"},
		{"down", "prod", "public"},
		{"drop", "prod", "public"},
		{"clean", "prod", "public"},
		{"create", "public", "users"},
		{"generate", "--from", "dev"},
		{"test"},
		{"validate"},
		{"plan", "prod"},
		{"version", "prod"},
		{"v", "prod"},
		{"diff", "prod", "--from", "dev"},
	} {
		t.Run(strings.Join(args, " "), func(t *testing.T) {
			loadErr := errors.New("configuration unavailable")
			calls := 0
			app := newApp(func() (*config.Migration, error) {
				calls++

				return nil, loadErr
			})

			err := app.Run(t.Context(), append([]string{"kmt"}, args...))
			if calls != 1 || !errors.Is(err, loadErr) {
				t.Fatalf("loader called %d times, command returned %v", calls, err)
			}
		})
	}
}

func TestValidateUsesConfiguredFolder(t *testing.T) {
	folder := t.TempDir()
	app := newApp(func() (*config.Migration, error) {
		return &config.Migration{Folder: folder}, nil
	})

	if err := app.Run(t.Context(), []string{"kmt", "validate"}); err != nil {
		t.Fatal(err)
	}
}

func TestDiffCheckErrorPrecedesDrift(t *testing.T) {
	var out bytes.Buffer
	app := &cli.Command{
		Writer:         &out,
		ExitErrHandler: func(context.Context, *cli.Command, error) {},
		Flags:          []cli.Flag{formatFlag(), checkFlag()},
		Action: func(_ context.Context, cmd *cli.Command) error {
			return renderDiff(cmd, []command.DiffReport{
				{Target: "prod-a", Schema: "public", Differences: []command.DiffEntry{{Kind: "table"}}},
				{Target: "prod-b", Schema: "public", Error: "connection failed"},
			})
		},
	}
	err := app.Run(t.Context(), []string{"diff", "--check", "--format", "json"})
	var code cli.ExitCoder
	if err == nil || errors.As(err, &code) || !strings.Contains(err.Error(), "prod-b.public") {
		t.Fatalf("unexpected error %v", err)
	}

	if output := out.String(); !strings.Contains(output, "prod-a") || !strings.Contains(output, "prod-b") {
		t.Fatalf("partial results missing from %q", output)
	}
}
