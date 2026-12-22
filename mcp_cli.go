package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"

	"github.com/ad3n/kmt/v3/pkg/ai"
	"github.com/ad3n/kmt/v3/pkg/config"
	"github.com/ad3n/kmt/v3/pkg/mcpserver"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/urfave/cli/v3"
)

func mcpCommand(load configLoader) *cli.Command {
	serve := withConfig(load, func(ctx context.Context, _ *cli.Command, cfg *config.Migration) error {
		ctx, stop := signal.NotifyContext(ctx, os.Interrupt)
		defer stop()

		return mcpserver.New(cfg).Run(ctx, &mcp.StdioTransport{})
	})

	return &cli.Command{
		Name:  "mcp",
		Usage: "Expose read-only KMT tools over local stdio",
		Commands: []*cli.Command{
			{
				Name:  "serve",
				Usage: "Serve the current Kmtfile.yml over stdin and stdout",
				Action: func(ctx context.Context, cmd *cli.Command) error {
					if cmd.NArg() != 0 {
						return errors.New("usage: kmt mcp serve")
					}

					return serve(ctx, cmd)
				},
			},
			{
				Name:      "config",
				Usage:     "Print a project configuration snippet for one agent",
				ArgsUsage: "<agent>",
				Action: func(_ context.Context, cmd *cli.Command) error {
					if cmd.NArg() != 1 {
						return errors.New("usage: kmt mcp config <agent>")
					}

					_, snippet, err := ai.MCPConfig(cmd.Args().First())
					if err != nil {
						return err
					}

					_, err = fmt.Fprint(cmd.Writer, snippet)

					return err
				},
			},
		},
	}
}
