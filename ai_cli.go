package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"strings"

	"github.com/ad3n/kmt/v3/pkg/ai"
	"github.com/urfave/cli/v3"
)

func aiCommand() *cli.Command {
	return &cli.Command{
		Name:      "ai",
		Usage:     "Send one prompt to an agent CLI or manage KMT skills offline",
		UsageText: "kmt ai [--agent codex|claude|cursor|gemini|opencode] \"<prompt>\"\n   kmt ai <command> [options]",
		Action:    runPrompt,
		Flags: []cli.Flag{
			&cli.StringFlag{Name: "agent", Value: "codex", Usage: "Agent CLI for prompts (codex, claude, cursor, gemini, opencode)", OnlyOnce: true},
		},
		Commands: []*cli.Command{
			aiAction("list", "List supported agents and CLI detection"),
			aiAction("doctor", "Check CLI detection and skill health"),
			aiAction("status", "Inspect skill installations"),
			aiAction("install", "Install the bundled skill for named agents or --all"),
			aiAction("update", "Refresh installed skills from this binary"),
			aiAction("uninstall", "Remove the managed skill for named agents"),
		},
	}
}

func runPrompt(ctx context.Context, cmd *cli.Command) error {
	if cmd.NArg() == 0 && !cmd.IsSet("agent") {
		return cli.ShowCommandHelp(ctx, cmd.Root(), "ai")
	}

	prompt := cmd.Args().First()
	if cmd.NArg() != 1 || strings.TrimSpace(prompt) == "" {
		return errors.New(`usage: kmt ai [--agent codex|claude|cursor|gemini|opencode] "<prompt>"`)
	}

	ctx, stop := signal.NotifyContext(ctx, os.Interrupt)
	defer stop()

	err := ai.Prompt(ctx, cmd.String("agent"), prompt, cmd.Writer, cmd.ErrWriter)
	var exit *exec.ExitError
	if errors.As(err, &exit) && exit.ExitCode() > 0 {
		return cli.Exit(err, exit.ExitCode())
	}

	return err
}

func aiAction(name, usage string) *cli.Command {
	cmd := &cli.Command{
		Name:   name,
		Usage:  usage,
		Flags:  []cli.Flag{formatFlag()},
		Action: runAI,
	}

	if name == "list" {
		return cmd
	}

	cmd.ArgsUsage = "[claude] [codex] [cursor] [gemini] [opencode]"
	cmd.Flags = append(cmd.Flags,
		&cli.BoolFlag{Name: "global", Aliases: []string{"g"}, Usage: "Use the user home directory"},
		&cli.BoolFlag{Name: "project", Usage: "Use the current directory (default)"},
	)
	if name == "status" || name == "doctor" {
		return cmd
	}

	cmd.Flags = append(cmd.Flags,
		&cli.BoolFlag{Name: "dry-run", Usage: "Preview changes without writing files"},
		&cli.BoolFlag{Name: "force", Usage: "Allow changes to locally edited KMT skills"},
	)
	if name == "install" || name == "update" {
		cmd.Flags = append(cmd.Flags, &cli.BoolFlag{Name: "allow-downgrade", Usage: "Explicitly allow replacing a newer KMT skill"})
	}

	if name == "install" || name == "uninstall" {
		cmd.Flags = append(cmd.Flags, &cli.BoolFlag{Name: "mcp", Usage: "Also manage the project MCP registration"})
	}

	if name == "install" {
		cmd.Flags = append(cmd.Flags, &cli.BoolFlag{Name: "all", Usage: "Install for every agent CLI found on PATH"})
	}

	return cmd
}

func runAI(_ context.Context, cmd *cli.Command) error {
	if cmd.IsSet("agent") {
		return errors.New("--agent is only valid for prompts")
	}

	format := cmd.String("format")
	if format != "text" && format != "json" {
		return fmt.Errorf("unsupported output format %q", format)
	}

	if cmd.Bool("global") && cmd.Bool("project") {
		return fmt.Errorf("--global and --project cannot be combined")
	}

	rows, err := ai.Run(cmd.Name, cmd.Args().Slice(), ai.Options{
		AllowDowngrade: cmd.Bool("allow-downgrade"),
		MCP:            cmd.Bool("mcp"),
		Global:         cmd.Bool("global"), All: cmd.Bool("all"),
		DryRun: cmd.Bool("dry-run"), Force: cmd.Bool("force"),
	})
	if err != nil {
		return err
	}

	if format == "json" {
		return writeJSON(cmd.Writer, rows)
	}

	for _, row := range rows {
		var line strings.Builder
		line.WriteString(fmt.Sprintf("%s  detected=%t", row.Agent, row.Detected))
		if row.Path != "" {
			line.WriteString("  " + row.Status)
			if row.Version != "" {
				line.WriteString(" " + row.Version)
			}

			line.WriteString("  " + row.Path)
		}

		if row.Action != "" {
			line.WriteString("  action=" + row.Action)
		}

		if row.DryRun {
			line.WriteString(" (dry run)")
		}

		for _, advice := range row.Advice {
			line.WriteString("\n  " + advice)
		}

		if _, err := fmt.Fprintln(cmd.Writer, line.String()); err != nil {
			return err
		}
	}

	return nil
}
