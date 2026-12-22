package mcpserver

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/ad3n/kmt/v3/pkg/command"
	"github.com/ad3n/kmt/v3/pkg/config"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const maxResultBytes = 4 << 20

type (
	toolServer struct {
		*mcp.Server
		slots  chan struct{}
		parser chan struct{}
	}

	contextInput struct {
		Connection string `json:"connection"`
		Schema     string `json:"schema"`
		Table      string `json:"table,omitempty"`
	}

	riskInput struct {
		Target  string `json:"target"`
		Schema  string `json:"schema"`
		From    string `json:"from,omitempty"`
		Exclude string `json:"exclude,omitempty"`
		Strict  bool   `json:"strict,omitempty"`
	}

	schemaInput struct {
		Schema string `json:"schema"`
	}

	targetInput struct {
		Target string `json:"target"`
		Schema string `json:"schema,omitempty"`
	}

	planInput struct {
		Target  string `json:"target"`
		Schema  string `json:"schema,omitempty"`
		From    string `json:"from,omitempty"`
		Exclude string `json:"exclude,omitempty"`
	}

	diffInput struct {
		Target string `json:"target"`
		Schema string `json:"schema,omitempty"`
		From   string `json:"from,omitempty"`
		Table  string `json:"table,omitempty"`
		Scope  string `json:"scope,omitempty"`
	}

	output struct {
		Results any `json:"results"`
	}
)

func register[T any](server *toolServer, name, description string, run func(context.Context, T) (any, error)) {
	tool := &mcp.Tool{
		Name:        "kmt_" + name,
		Description: description,
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}
	mcp.AddTool(server.Server, tool, func(ctx context.Context, _ *mcp.CallToolRequest, input T) (*mcp.CallToolResult, output, error) {
		ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()

		return server.execute(ctx, name, func() (any, error) {
			return run(ctx, input)
		})
	})
}

func (server *toolServer) execute(ctx context.Context, name string, run func() (any, error)) (*mcp.CallToolResult, output, error) {
	if err := ctx.Err(); err != nil {
		return nil, output{}, err
	}

	select {
	case server.slots <- struct{}{}:
		defer func() { <-server.slots }()
	default:
		return nil, output{}, errors.New("KMT is busy, retry later")
	}

	switch name {
	case "analyze", "lint", "risk":
		select {
		case server.parser <- struct{}{}:
			defer func() { <-server.parser }()
		default:
			return nil, output{}, errors.New("SQL analysis is busy, retry later")
		}
	}

	rows, err := run()
	if err != nil {
		return nil, output{}, err
	}

	if err := ctx.Err(); err != nil {
		return nil, output{}, err
	}

	result := output{Results: rows}
	data, err := json.Marshal(result)
	if err != nil {
		return nil, output{}, err
	}

	if len(data) > maxResultBytes {
		return nil, output{}, errors.New("KMT result exceeds 4 MiB, narrow the request or use the CLI")
	}

	return nil, result, ctx.Err()
}

func New(cfg *config.Migration) *mcp.Server {
	server := &toolServer{
		Server: mcp.NewServer(&mcp.Implementation{Name: "kmt", Version: config.VERSION_STRING}, nil),
		slots:  make(chan struct{}, 4),
		parser: make(chan struct{}, 1),
	}
	register(server, "list_connections", "List connection and cluster names without credentials", func(context.Context, struct{}) (any, error) {
		return map[string][]string{
			"connections": slices.Sorted(maps.Keys(cfg.Connections)),
			"clusters":    slices.Sorted(maps.Keys(cfg.Clusters)),
		}, nil
	})

	register(server, "list_schemas", "List configured schemas per connection", func(context.Context, struct{}) (any, error) {
		schemas := make(map[string][]string, len(cfg.Connections))
		for name, conn := range cfg.Connections {
			schemas[name] = slices.Sorted(maps.Keys(conn.Schemas))
		}

		return schemas, nil
	})

	register(server, "validate", "Validate local migration pairs in one schema", func(_ context.Context, in schemaInput) (any, error) {
		return command.ValidateMigrations(cfg.Folder, []string{in.Schema})
	})

	register(server, "version", "Report migration versions for a connection or cluster", func(ctx context.Context, in targetInput) (any, error) {
		return command.PlanMigrations(ctx, cfg, command.PlanOptions{Target: in.Target, Schema: in.Schema, VersionOnly: true})
	})

	register(server, "plan", "Preview pending migrations, optionally bounded by a source connection", func(ctx context.Context, in planInput) (any, error) {
		if in.From != "" && in.Exclude != "" {
			return nil, errors.New("choose either from or exclude")
		}

		return command.PlanMigrations(ctx, cfg, command.PlanOptions{
			Target: in.Target, Schema: in.Schema, From: in.From, Exclude: in.Exclude,
		})
	})

	register(server, "diff", "Compare a target with a source or inspect one table. Scope is all, schema or version", func(ctx context.Context, in diffInput) (any, error) {
		switch in.Scope {
		case "", "all", "schema":
		case "version":
			if in.Table != "" {
				return nil, errors.New("table requires schema scope")
			}
		default:
			return nil, errors.New("invalid diff scope")
		}

		return command.DiffMigrations(ctx, cfg, command.DiffOptions{
			Target: in.Target, Schema: in.Schema, From: in.From, Table: in.Table, Scope: in.Scope,
		})
	})

	register(server, "context", "Read catalog metadata for a configured connection and schema, optionally filtered by table", func(ctx context.Context, in contextInput) (any, error) {
		return command.SchemaContext(ctx, cfg, in.Connection, in.Schema, in.Table)
	})

	register(server, "analyze", "Summarize local migration statements and risks without returning SQL", func(ctx context.Context, in schemaInput) (any, error) {
		return command.AnalyzeMigrations(ctx, cfg.Folder, in.Schema)
	})

	register(server, "lint", "Check file pairing and SQL syntax for local migrations", func(ctx context.Context, in schemaInput) (any, error) {
		report, err := command.LintMigrations(ctx, cfg.Folder, in.Schema)

		return report.Findings, err
	})

	register(server, "risk", "Check pending up migrations and blocked targets without applying changes", func(ctx context.Context, in riskInput) (any, error) {
		return command.CheckMigrationRisks(ctx, cfg, command.PlanOptions{Target: in.Target, Schema: in.Schema, From: in.From, Exclude: in.Exclude}, in.Strict)
	})

	return server.Server
}
