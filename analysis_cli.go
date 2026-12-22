package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/ad3n/kmt/v3/pkg/command"
	"github.com/ad3n/kmt/v3/pkg/config"
	"github.com/urfave/cli/v3"
)

func analysisCommands(load configLoader) []*cli.Command {
	return []*cli.Command{
		analysisCommand(load, "context", "Show configured PostgreSQL schema metadata", "<connection> <schema>", 2, &cli.StringFlag{Name: "table", OnlyOnce: true}),
		analysisCommand(load, "analyze", "Summarize local migration statements", "<schema>", 1),
		analysisCommand(load, "risk", "Review pending migrations and blocked targets", "<target> <schema>", 2, fromFlag(), &cli.StringFlag{Name: "exclude", OnlyOnce: true}, checkFlag(), &cli.BoolFlag{Name: "strict", Usage: "Fail on any risk finding, including unknown statements"}),
		analysisCommand(load, "lint", "Check migration pairs and PostgreSQL syntax", "<schema>", 1),
	}
}

func analysisCommand(load configLoader, name, usage, args string, count int, flags ...cli.Flag) *cli.Command {
	run := withConfig(load, showAnalysis)

	return &cli.Command{
		Name: name, Usage: usage, ArgsUsage: args,
		Flags: append([]cli.Flag{formatFlag()}, flags...),
		Action: func(ctx context.Context, cmd *cli.Command) error {
			if cmd.NArg() != count || slices.ContainsFunc(cmd.Args().Slice(), func(s string) bool { return strings.TrimSpace(s) == "" }) {
				return fmt.Errorf("usage: kmt %s %s", name, args)
			}

			if cmd.String("format") != "text" && cmd.String("format") != "json" {
				return errors.New("expected --format text or json")
			}

			if cmd.IsSet("table") && strings.TrimSpace(cmd.String("table")) == "" {
				return errors.New("--table requires a name")
			}

			for _, key := range []string{"from", "exclude"} {
				if cmd.IsSet(key) && strings.TrimSpace(cmd.String(key)) == "" {
					return fmt.Errorf("--%s requires a connection", key)
				}
			}

			if cmd.IsSet("from") && cmd.IsSet("exclude") {
				return errors.New("choose either --from or --exclude")
			}

			return run(ctx, cmd)
		},
	}
}

func showAnalysis(ctx context.Context, cmd *cli.Command, cfg *config.Migration) error {
	if cmd.Name == "risk" {
		rows, err := command.CheckMigrationRisks(ctx, cfg, command.PlanOptions{
			Target: cmd.Args().First(), Schema: cmd.Args().Get(1), From: cmd.String("from"), Exclude: cmd.String("exclude"),
		}, cmd.Bool("strict"))
		if err != nil {
			return err
		}

		return renderRisks(cmd, rows)
	}

	jsonFormat := cmd.String("format") == "json"
	var out strings.Builder
	if cmd.Name == "context" {
		objects, err := command.SchemaContext(ctx, cfg, cmd.Args().First(), cmd.Args().Get(1), cmd.String("table"))
		if err != nil {
			return err
		}

		if jsonFormat {
			return writeJSON(cmd.Writer, objects)
		}

		for _, obj := range objects {
			fmt.Fprintf(&out, "%s  %s  %s  %s\n", obj.Kind, obj.Table, obj.Name, describeObject(&obj))
		}

		_, err = io.WriteString(cmd.Writer, out.String())

		return err
	}

	analyze := command.AnalyzeMigrations
	if cmd.Name == "lint" {
		analyze = command.LintMigrations
	}

	report, err := analyze(ctx, cfg.Folder, cmd.Args().First())
	if err != nil {
		return err
	}

	if jsonFormat {
		if cmd.Name == "analyze" {
			return writeJSON(cmd.Writer, report)
		}

		err = writeJSON(cmd.Writer, report.Findings)
	}

	if !jsonFormat {
		count := len(report.Findings)
		if cmd.Name == "analyze" {
			for _, file := range report.Files {
				fmt.Fprintf(&out, "%s  %d bytes  %d statements  %v\n", file.Name, file.Bytes, file.Statements, file.Kinds)
				writeFindings(&out, file.Risks)
				count += len(file.Risks)
			}
		}

		for _, finding := range report.Findings {
			fmt.Fprintf(&out, "%s/%s  %s\n", finding.Schema, finding.File, finding.Message)
		}

		label := "findings"
		if count == 1 {
			label = "finding"
		}

		fmt.Fprintf(&out, "%d SQL files, %d %s\n", len(report.Files), count, label)
		_, err = io.WriteString(cmd.Writer, out.String())
	}

	if err != nil {
		return err
	}

	if cmd.Name == "lint" && len(report.Findings) > 0 {
		return cli.Exit("migration lint found problems", 1)
	}

	return nil
}

func writeFindings(out *strings.Builder, findings []command.RiskFinding) {
	for _, f := range findings {
		fmt.Fprintf(out, "  %s  %s  %s  %s\n", f.Severity, f.File, f.Code, f.Message)
	}
}

func renderRisks(cmd *cli.Command, rows []command.RiskReport) error {
	var reportErr error
	var out strings.Builder
	blocked := false
	for _, row := range rows {
		p := row.Plan
		blocked = blocked || row.Blocked
		if p.Error != "" {
			reportErr = errors.Join(reportErr, fmt.Errorf("%s.%s: %s", p.Target, p.Schema, p.Error))
		}

		if cmd.String("format") == "text" {
			fmt.Fprintf(&out, "%s  %s  %s  %d pending  blocked=%t\n", p.Target, p.Schema, p.Status, len(p.Files), row.Blocked)
			writeFindings(&out, row.Findings)
		}
	}

	if cmd.String("format") == "json" {
		if err := writeJSON(cmd.Writer, rows); err != nil {
			return err
		}
	}

	if out.Len() > 0 {
		if _, err := io.WriteString(cmd.Writer, out.String()); err != nil {
			return err
		}
	}

	if reportErr != nil {
		return reportErr
	}

	if blocked && (cmd.Bool("check") || cmd.Bool("strict")) {
		return cli.Exit("migration risk check blocked", 1)
	}

	return nil
}
