package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/ad3n/kmt/v3/pkg/command"
	"github.com/ad3n/kmt/v3/pkg/config"
	"github.com/ad3n/kmt/v3/pkg/db"
	"github.com/urfave/cli/v3"
)

func migrationReportCommands(load configLoader) []*cli.Command {
	return []*cli.Command{
		{
			Name: "validate", Description: "validate [<schema>] [--format text|json]",
			Usage: "Validate local migration pairs",
			Flags: []cli.Flag{formatFlag()},
			Action: withConfig(load, func(_ context.Context, cmd *cli.Command, cfg *config.Migration) error {
				findings, err := command.ValidateMigrations(cfg.Folder, cmd.Args().Slice())
				if err != nil {
					return err
				}

				if cmd.String("format") == "json" {
					err = writeJSON(cmd.Writer, findings)
				}

				if cmd.String("format") == "text" {
					for _, finding := range findings {
						_, err = fmt.Fprintf(cmd.Writer, "%s/%s  %s\n", finding.Schema, finding.File, finding.Message)
						if err != nil {
							return err
						}
					}

					if len(findings) == 0 {
						_, err = fmt.Fprintln(cmd.Writer, "Migration files are valid")
					}
				}

				if err != nil {
					return err
				}

				if len(findings) > 0 {
					return cli.Exit("migration validation found problems", 1)
				}

				return nil
			}),
		},
		{
			Name: "plan", Description: "plan <target> [<schema>] [--from <source> | --exclude <connection>]",
			Usage: "Preview pending migrations",
			Flags: []cli.Flag{formatFlag(), fromFlag(), checkFlag(), &cli.StringFlag{Name: "exclude", OnlyOnce: true}},
			Action: withConfig(load, func(ctx context.Context, cmd *cli.Command, cfg *config.Migration) error {
				return showPlans(ctx, cmd, cfg, false)
			}),
		},
		{
			Name: "version", Aliases: []string{"v"}, Description: "version <target> [<schema>]",
			Usage: "Show migration versions for a connection or cluster",
			Flags: []cli.Flag{formatFlag()},
			Action: withConfig(load, func(ctx context.Context, cmd *cli.Command, cfg *config.Migration) error {
				return showPlans(ctx, cmd, cfg, true)
			}),
		},
		{
			Name: "diff", Description: "diff <target> [<schema>] [--from <source>] [--table <table>]",
			Usage:                     "Inspect a table or compare database versions and schema",
			DisableSliceFlagSeparator: true,
			Flags: []cli.Flag{
				formatFlag(), fromFlag(), checkFlag(),
				&cli.StringFlag{Name: "scope", Value: "all", OnlyOnce: true},
				&cli.StringFlag{Name: "table", OnlyOnce: true},
				&cli.StringSliceFlag{Name: "target"},
			},
			Action: withConfig(load, func(ctx context.Context, cmd *cli.Command, cfg *config.Migration) error {
				return showDiff(ctx, cmd, cfg)
			}),
		},
		legacyCommand("compare", "c", "kmt diff <target> [<schema>] --from <source> --scope version"),
		legacyCommand("inspect", "d", "kmt diff <target> <schema> --table <table> [--from <source>]"),
	}
}

func legacyCommand(name, alias, replacement string) *cli.Command {
	return &cli.Command{
		Name: name, Aliases: []string{alias}, Hidden: true, SkipFlagParsing: true,
		Action: func(context.Context, *cli.Command) error {
			return fmt.Errorf("%s was replaced in v3. Use %s", name, replacement)
		},
	}
}

func formatFlag() *cli.StringFlag {
	return &cli.StringFlag{Name: "format", Value: "text", Usage: "Output format", OnlyOnce: true}
}

func checkFlag() *cli.BoolFlag {
	return &cli.BoolFlag{Name: "check", Usage: "Return exit status 1 for findings"}
}

func validateReportFlags(cmd *cli.Command) error {
	switch cmd.Name {
	case "validate", "version", "plan", "diff":
	default:
		return nil
	}

	format := cmd.String("format")
	if format != "text" && format != "json" && (cmd.Name != "diff" || format != "sql") {
		return fmt.Errorf("unsupported output format %q", format)
	}

	if cmd.Name != "diff" {
		return nil
	}

	table, from, scope := cmd.String("table"), cmd.String("from"), cmd.String("scope")
	if scope != "all" && scope != "version" && scope != "schema" {
		return fmt.Errorf("unsupported diff scope %q", scope)
	}

	if cmd.IsSet("table") && (strings.TrimSpace(table) == "" || scope == "version") {
		return errors.New("--table requires a table in schema scope")
	}

	for _, target := range cmd.StringSlice("target") {
		if strings.TrimSpace(target) == "" {
			return errors.New("--target requires a connection")
		}
	}

	if from == "" && (cmd.NArg() != 2 || table == "" || len(cmd.StringSlice("target")) > 0 || cmd.Bool("check")) {
		return errors.New("diff without --from requires <connection> <schema> --table <table>")
	}

	if format == "sql" && (from == "" || cmd.NArg() != 2 || table == "" || len(cmd.StringSlice("target")) > 0) {
		return errors.New("SQL output requires one target connection, a schema, --from, and --table")
	}

	return nil
}

func showPlans(ctx context.Context, cmd *cli.Command, cfg *config.Migration, versionOnly bool) error {
	rows, err := command.PlanMigrations(ctx, cfg, command.PlanOptions{
		Target: cmd.Args().First(), Schema: cmd.Args().Get(1),
		From: cmd.String("from"), Exclude: cmd.String("exclude"), VersionOnly: versionOnly,
	})
	if err != nil {
		return err
	}

	if cmd.String("format") == "json" {
		err = writeJSON(cmd.Writer, rows)
	}

	if cmd.String("format") == "text" {
		var out strings.Builder
		for _, row := range rows {
			fmt.Fprintf(&out, "%s  %s  %s -> %s  %s\n", row.Target, row.Schema, formatVersion(row.Current.Version), formatVersion(row.Desired), row.Status)
			for _, file := range row.Files {
				fmt.Fprintf(&out, "  %s\n", file)
			}
		}

		_, err = io.WriteString(cmd.Writer, out.String())
	}

	if err != nil {
		return err
	}

	var reportErr error
	blocked := false
	for _, row := range rows {
		if row.Error != "" {
			reportErr = errors.Join(reportErr, fmt.Errorf("%s.%s: %s", row.Target, row.Schema, row.Error))
		}

		blocked = blocked || row.Status == "dirty" || row.Status == "missing_local_version"
	}

	if reportErr != nil {
		return reportErr
	}

	if blocked && cmd.Bool("check") {
		return cli.Exit("migration plan is blocked", 1)
	}

	return nil
}

func showDiff(ctx context.Context, cmd *cli.Command, cfg *config.Migration) error {
	target := cmd.Args().First()
	if cmd.String("format") == "sql" {
		if _, cluster := cfg.Clusters[target]; cluster || cfg.Connections[target] == nil {
			return errors.New("SQL output requires one target connection")
		}
	}

	rows, err := command.DiffMigrations(ctx, cfg, command.DiffOptions{
		Target: target, Targets: cmd.StringSlice("target"), Schema: cmd.Args().Get(1),
		From: cmd.String("from"), Table: cmd.String("table"), Scope: cmd.String("scope"),
	})
	if err != nil {
		return err
	}

	return renderDiff(cmd, rows)
}

func renderDiff(cmd *cli.Command, rows []command.DiffReport) error {
	var reportErr error
	changed := false
	for _, row := range rows {
		if row.Error != "" {
			reportErr = errors.Join(reportErr, fmt.Errorf("%s.%s: %s", row.Target, row.Schema, row.Error))
		}

		changed = changed || len(row.Differences) > 0 || row.Versions != nil && row.Versions.Different
	}

	switch cmd.String("format") {
	case "sql":
		if reportErr != nil {
			return reportErr
		}

		script, err := command.RenderDiffSQL(rows[0])
		if err != nil {
			return err
		}

		_, err = io.WriteString(cmd.Writer, script)
		if err != nil {
			return err
		}
	case "json":
		if err := writeJSON(cmd.Writer, rows); err != nil {
			return err
		}
	case "text":
		if err := writeDiffText(cmd.Writer, rows); err != nil {
			return err
		}
	}

	if reportErr != nil {
		return reportErr
	}

	if changed && cmd.Bool("check") {
		return cli.Exit("database differences found", 1)
	}

	return nil
}

func formatVersion(version *int) string {
	if version == nil {
		return "unversioned"
	}

	return fmt.Sprint(*version)
}

func writeJSON(writer io.Writer, value any) error {
	encoder := json.NewEncoder(writer)
	encoder.SetIndent("", "  ")

	return encoder.Encode(value)
}

func writeDiffText(writer io.Writer, rows []command.DiffReport) error {
	var out strings.Builder
	for _, row := range rows {
		fmt.Fprintf(&out, "%s  %s", row.Target, row.Schema)
		if row.From != "" {
			fmt.Fprintf(&out, "  source %s", row.From)
		}

		out.WriteByte('\n')
		if row.Versions != nil {
			v := row.Versions
			fmt.Fprintf(&out, "  version source=%s dirty=%t  target=%s dirty=%t  latest=%s  migration_delta=%d\n",
				formatVersion(v.Source.Version), v.Source.Dirty, formatVersion(v.Target.Version), v.Target.Dirty, formatVersion(v.Latest), v.Delta)
		}

		for _, object := range row.Objects {
			fmt.Fprintf(&out, "  %s %s %s  %s\n", object.Kind, object.Table, object.Name, describeObject(&object))
		}

		for _, diff := range row.Differences {
			fmt.Fprintf(&out, "  %s %s %s  source=%s  target=%s\n",
				diff.Kind, diff.Table, diff.Name, describeObject(diff.Source), describeObject(diff.Target))
		}
	}

	_, err := io.WriteString(writer, out.String())

	return err
}

func describeObject(object *db.SchemaObject) string {
	if object == nil {
		return "<missing>"
	}

	if object.Kind == "column" {
		definition := fmt.Sprintf("%s default=%q not_null=%t", object.Definition, object.Default, object.NotNull)
		if object.Special != "" {
			definition += " generated_or_identity=" + object.Special
		}

		return definition
	}

	return object.Definition
}
