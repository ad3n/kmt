package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"strings"

	"github.com/ad3n/kmt/v3/pkg/command"
	"github.com/ad3n/kmt/v3/pkg/config"

	"github.com/fatih/color"
	"github.com/urfave/cli/v3"
)

type configLoader func() (*config.Migration, error)

func parseFlagList(value string) []string {
	if value == "" {
		return nil
	}

	itemCount := strings.Count(value, ",") + 1
	result := make([]string, 0, itemCount)
	seen := make(map[string]struct{}, itemCount)
	for item := range strings.SplitSeq(value, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}

		if item == "all" {
			return []string{"all"}
		}

		if _, ok := seen[item]; ok {
			continue
		}

		seen[item] = struct{}{}
		result = append(result, item)
	}

	return result
}

func main() {
	app := newApp(func() (*config.Migration, error) {
		cfg, err := config.Load(config.CONFIG_FILE)
		if err != nil {
			return nil, err
		}

		return cfg.Migration, nil
	})
	if err := app.Run(context.Background(), os.Args); err != nil {
		fmt.Fprintln(app.ErrWriter, err)
		if exit, ok := errors.AsType[cli.ExitCoder](err); ok {
			os.Exit(exit.ExitCode())
		}

		os.Exit(2)
	}
}

func withConfig(load configLoader, action func(context.Context, *cli.Command, *config.Migration) error) cli.ActionFunc {
	return func(ctx context.Context, cmd *cli.Command) error {
		cfg, err := load()
		if err != nil {
			return err
		}

		return action(ctx, cmd, cfg)
	}
}

func newApp(load configLoader) *cli.Command {
	app := &cli.Command{
		Writer:                 os.Stdout,
		ErrWriter:              os.Stderr,
		ExitErrHandler:         func(context.Context, *cli.Command, error) {},
		Name:                   "kmt",
		Usage:                  "Kejawen Migration Tool (KMT)",
		Description:            "kmt help",
		UseShortOptionHandling: true,
		Commands: []*cli.Command{
			{
				Name:        "sync",
				Aliases:     []string{"sy"},
				Description: "sync <cluster> <schema> [--from <source> | --exclude <connection>]",
				Usage:       "Run migrations on a cluster",
				Flags:       []cli.Flag{fromFlag(), &cli.StringFlag{Name: "exclude", OnlyOnce: true}},
				Action: withConfig(load, func(ctx context.Context, cmd *cli.Command, cfg *config.Migration) error {
					cluster, schema := cmd.Args().Get(0), cmd.Args().Get(1)
					if from := cmd.String("from"); from != "" {
						return runFrom(ctx, cmd, cfg, cluster, schema, from, true)
					}

					exclude := cmd.String("exclude")
					if exclude != "" && cfg.Connections[exclude] == nil {
						return fmt.Errorf("unknown excluded connection %q", exclude)
					}

					return command.NewSync(cfg).Run(exclude, cluster, schema)
				}),
			},
			{
				Name:        "up",
				Description: "up <connection> <schema>",
				Usage:       "Migration up",
				Action: withConfig(load, func(ctx context.Context, cmd *cli.Command, cfg *config.Migration) error {
					return command.NewUp(cfg).Call(cmd.Args().Get(0), cmd.Args().Get(1))
				}),
			},
			{
				Name:        "make",
				Aliases:     []string{"mk"},
				Description: "make <destination> <schema> --from <source>",
				Flags:       []cli.Flag{fromFlag()},
				Usage:       "Make <schema> on the <destination> has same version with the <connection>",
				Action: withConfig(load, func(ctx context.Context, cmd *cli.Command, cfg *config.Migration) error {
					return runFrom(ctx, cmd, cfg, cmd.Args().Get(0), cmd.Args().Get(1), cmd.String("from"), false)
				}),
			},
			{
				Name:        "rollback",
				Aliases:     []string{"rb"},
				Description: "rollback <connection> <schema> <step>",
				Usage:       "Rollback migration on <connection> <schema> for <step> step(s)",
				Action: withConfig(load, func(ctx context.Context, cmd *cli.Command, cfg *config.Migration) error {
					n, err := strconv.ParseInt(cmd.Args().Get(2), 10, 0)
					if err != nil {
						return fmt.Errorf("invalid migration step %q", cmd.Args().Get(2))
					}

					return command.NewRollback(cfg).Call(cmd.Args().Get(0), cmd.Args().Get(1), int(n))
				}),
			},
			{
				Name:        "run",
				Aliases:     []string{"rn"},
				Description: "run <connection> <schema> <step>",
				Usage:       "Run migration on <connection> <schema> for <step> step(s)",
				Action: withConfig(load, func(ctx context.Context, cmd *cli.Command, cfg *config.Migration) error {
					n, err := strconv.ParseInt(cmd.Args().Get(2), 10, 0)
					if err != nil {
						return fmt.Errorf("invalid migration step %q", cmd.Args().Get(2))
					}

					return command.NewRun(cfg).Call(cmd.Args().Get(0), cmd.Args().Get(1), int(n))
				}),
			},
			{
				Name:        "set",
				Aliases:     []string{"st"},
				Description: "set <connection> <schema> <version>",
				Usage:       "Set migration on <connection> <schema> to <version> without running migration file(s)",
				Action: withConfig(load, func(ctx context.Context, cmd *cli.Command, cfg *config.Migration) error {
					n, err := strconv.ParseInt(cmd.Args().Get(2), 10, 0)
					if err != nil {
						return fmt.Errorf("invalid migration version %q", cmd.Args().Get(2))
					}

					return command.NewSet(cfg).Call(cmd.Args().Get(0), cmd.Args().Get(1), int(n))
				}),
			},
			{
				Name:        "migrate",
				Aliases:     []string{"mg"},
				Description: "migrate <connection> <schema> <version>",
				Usage:       "Migrate <connection> <schema> to specific <version>",
				Action: withConfig(load, func(ctx context.Context, cmd *cli.Command, cfg *config.Migration) error {
					n, err := strconv.ParseInt(cmd.Args().Get(2), 10, 0)
					if err != nil {
						return fmt.Errorf("invalid migration version %q", cmd.Args().Get(2))
					}

					return command.NewMigrate(cfg).Call(cmd.Args().Get(0), cmd.Args().Get(1), int(n))
				}),
			},
			{
				Name:        "down",
				Aliases:     []string{"dw"},
				Description: "down <connection> <schema>",
				Usage:       "Downing migration on <connection> <schema>",
				Action: withConfig(load, func(ctx context.Context, cmd *cli.Command, cfg *config.Migration) error {
					return command.NewDown(cfg).Call(cmd.Args().Get(0), cmd.Args().Get(1))
				}),
			},
			{
				Name:        "drop",
				Aliases:     []string{"dp"},
				Description: "drop <connection> <schema>",
				Usage:       "Dropping migration on <connection> <schema>",
				Action: withConfig(load, func(ctx context.Context, cmd *cli.Command, cfg *config.Migration) error {
					return command.NewDrop(cfg).Call(cmd.Args().Get(0), cmd.Args().Get(1))
				}),
			},
			{
				Name:        "clean",
				Aliases:     []string{"cl"},
				Description: "clean <connection> <schema>",
				Usage:       "Clean dirty migration on <connection> <schema>",
				Action: withConfig(load, func(ctx context.Context, cmd *cli.Command, cfg *config.Migration) error {
					return command.NewClean(cfg).Call(cmd.Args().Get(0), cmd.Args().Get(1))
				}),
			},
			{
				Name:        "create",
				Aliases:     []string{"cr"},
				Description: "create <schema> <name>",
				Usage:       "Create new migration files for <schema> with name <name>",
				Action: withConfig(load, func(ctx context.Context, cmd *cli.Command, cfg *config.Migration) error {
					return command.NewCreate(cfg).Call(cmd.Args().Get(0), cmd.Args().Get(1))
				}),
			},
			{
				Name:    "generate",
				Aliases: []string{"gn"},
				Flags: []cli.Flag{
					fromFlag(),
					&cli.StringFlag{
						Name:    "table",
						Aliases: []string{"tables"},
						Usage:   "comma-separated tables to generate, or 'all'",
					},
					&cli.StringFlag{
						Name:    "view",
						Aliases: []string{"views"},
						Usage:   "comma-separated views to generate, or 'all'",
					},
					&cli.StringFlag{
						Name:    "function",
						Aliases: []string{"functions"},
						Usage:   "comma-separated functions to generate, or 'all'",
					},
					&cli.StringFlag{
						Name:    "mview",
						Aliases: []string{"mviews"},
						Usage:   "comma-separated materialized views to generate, or 'all'",
					},
					&cli.StringFlag{
						Name:    "enum",
						Aliases: []string{"enums"},
						Usage:   "comma-separated enums to generate, or 'all'",
					},
					&cli.BoolFlag{
						Name:    "include-data",
						Aliases: []string{"data"},
						Usage:   "include data for every generated table",
					},
				},
				Description: "generate [<schema>] --from <source> [flags]",
				Usage:       "Generate migrations from a database",
				Action: withConfig(load, func(ctx context.Context, cmd *cli.Command, cfg *config.Migration) (err error) {
					connection := cmd.String("from")
					source, ok := cfg.Connections[connection]
					if !ok {
						return fmt.Errorf("connection '%s' not found", connection)
					}

					db, err := config.NewConnection(source)
					if err != nil {
						return err
					}
					defer func() { err = errors.Join(err, db.Close()) }()

					ctx, stop := signal.NotifyContext(ctx, os.Interrupt)
					defer stop()

					cmdGenerate := command.NewGenerate(cfg, db)
					scope := generateScope(cmd)
					if cmd.NArg() == 0 {
						return cmdGenerate.CallConfiguredContext(ctx, connection, scope)
					}

					return cmdGenerate.CallContext(ctx, connection, cmd.Args().First(), scope)
				}),
			},
			{
				Name:        "test",
				Aliases:     []string{"t"},
				Description: "test",
				Usage:       "Test kmt configuration",
				Action: withConfig(load, func(ctx context.Context, cmd *cli.Command, cfg *config.Migration) error {
					return command.NewTest(cfg).Call()
				}),
			},
			{
				Name:        "upgrade",
				Aliases:     []string{"u"},
				Description: "upgrade",
				Usage:       "Upgrade kmt to latest version",
				Action: func(ctx context.Context, cmd *cli.Command) error {
					return command.NewUpgrade().Call()
				},
			},
			{
				Name:        "about",
				Aliases:     []string{"a"},
				Description: "about",
				Usage:       "Show kmt profile",
				Action: func(ctx context.Context, cmd *cli.Command) error {
					gColor := color.New(color.FgGreen)
					bColor := color.New(color.Bold)

					fmt.Printf("%s\n\n", gColor.Sprintf("Kejawen Migration Tool (KMT) - %s", bColor.Sprint(config.VERSION_STRING)))
					fmt.Printf("%s<surya.iksanudin@gmail.com>\n", gColor.Sprint("Muhamad Surya Iksanudin"))

					return nil
				},
			},
		},
	}

	app.Commands = append(app.Commands, migrationReportCommands(load)...)
	for _, entry := range app.Commands {
		action := entry.Action
		entry.Action = func(ctx context.Context, cmd *cli.Command) error {
			if err := validateCommandArguments(cmd); err != nil {
				return err
			}

			return action(ctx, cmd)
		}
	}

	app.Commands = append(app.Commands, aiCommand(), mcpCommand(load))
	app.Commands = append(app.Commands, analysisCommands(load)...)

	return app
}

func fromFlag() *cli.StringFlag {
	return &cli.StringFlag{Name: "from", Usage: "Source connection", OnlyOnce: true}
}

func validateCommandArguments(cmd *cli.Command) error {
	minimum, maximum := 0, 0
	switch cmd.Name {
	case "generate", "validate":
		maximum = 1
	case "version", "plan", "diff":
		minimum, maximum = 1, 2
	case "sync", "make", "up", "down", "drop", "clean", "create":
		minimum, maximum = 2, 2
	case "rollback", "run", "set", "migrate":
		minimum, maximum = 3, 3
	case "compare", "inspect":
		return nil
	}

	if cmd.NArg() < minimum || cmd.NArg() > maximum {
		usage := cmd.Description
		if usage == "" {
			usage = cmd.Name
		}

		return fmt.Errorf("usage: kmt %s", usage)
	}

	for _, arg := range cmd.Args().Slice() {
		if strings.TrimSpace(arg) == "" {
			return fmt.Errorf("%s requires non-empty arguments", cmd.Name)
		}
	}

	if cmd.IsSet("from") || cmd.Name == "generate" || cmd.Name == "make" {
		if strings.TrimSpace(cmd.String("from")) == "" {
			return errors.New("--from requires one source connection")
		}
	}

	if cmd.IsSet("exclude") && (strings.TrimSpace(cmd.String("exclude")) == "" || cmd.IsSet("from")) {
		return errors.New("--exclude requires a connection and cannot be combined with --from")
	}

	return validateReportFlags(cmd)
}

func generateScope(cmd *cli.Command) *command.GenerateScope {
	return &command.GenerateScope{
		Tables:            parseFlagList(cmd.String("table")),
		Enums:             parseFlagList(cmd.String("enum")),
		Functions:         parseFlagList(cmd.String("function")),
		Views:             parseFlagList(cmd.String("view")),
		MaterializedViews: parseFlagList(cmd.String("mview")),
		IncludeData:       cmd.Bool("include-data"),
	}
}

func runFrom(ctx context.Context, cmd *cli.Command, cfg *config.Migration, target, schema, from string, cluster bool) error {
	rows, err := command.ApplyFrom(ctx, cfg, target, schema, from, cluster)
	if err != nil {
		return err
	}

	for _, row := range rows {
		if _, err := fmt.Fprintf(cmd.Writer, "%s  %s  %s (source version %s)\n", row.Target, row.Schema, row.Status, formatVersion(row.Desired)); err != nil {
			return err
		}
	}

	return nil
}
