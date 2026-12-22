package main

import (
	"context"
	"fmt"

	"github.com/ad3n/kmt/v3/pkg/ai"
	"github.com/urfave/cli/v3"
)

func aiCommand() *cli.Command {
	return &cli.Command{
		Name:  "ai",
		Usage: "Manage bundled KMT skills for Claude Code, Codex, Cursor and Gemini CLI offline",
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

	cmd.ArgsUsage = "[claude] [codex] [cursor] [gemini]"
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
		line := fmt.Sprintf("%s  detected=%t", row.Agent, row.Detected)
		if row.Path != "" {
			line += "  " + row.Status
			if row.Version != "" {
				line += " " + row.Version
			}

			line += "  " + row.Path
		}

		if row.Action != "" {
			line += "  action=" + row.Action
		}

		if row.DryRun {
			line += " (dry run)"
		}

		for _, advice := range row.Advice {
			line += "\n  " + advice
		}

		if _, err := fmt.Fprintln(cmd.Writer, line); err != nil {
			return err
		}
	}

	return nil
}
