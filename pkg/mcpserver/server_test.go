package mcpserver

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/ad3n/kmt/v3/pkg/config"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestReadOnlyTools(t *testing.T) {
	cfg := &config.Migration{
		Folder: t.TempDir(),
		Connections: map[string]*config.Connection{
			"local": {Password: "secret-fixture", Host: "private-fixture", Schemas: map[string]map[string][]string{"public": nil}},
		},
	}
	if err := os.Mkdir(filepath.Join(cfg.Folder, "public"), 0755); err != nil {
		t.Fatal(err)
	}

	ctx := t.Context()
	clientSide, serverSide := mcp.NewInMemoryTransports()
	server, err := New(cfg).Connect(ctx, serverSide, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := server.Close(); err != nil {
			t.Error(err)
		}
	}()

	client := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1"}, nil)
	session, err := client.Connect(ctx, clientSide, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := session.Close(); err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	}()

	list, err := session.ListTools(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}

	var names []string
	for _, tool := range list.Tools {
		if tool.Annotations == nil || !tool.Annotations.ReadOnlyHint {
			t.Fatalf("missing read-only annotation on %s", tool.Name)
		}

		names = append(names, tool.Name)
	}

	slices.Sort(names)
	if !slices.Equal(names, []string{"kmt_analyze", "kmt_context", "kmt_diff", "kmt_lint", "kmt_list_connections", "kmt_list_schemas", "kmt_plan", "kmt_risk", "kmt_validate", "kmt_version"}) {
		t.Fatalf("unexpected tools %v", names)
	}

	for _, name := range []string{"kmt_list_connections", "kmt_list_schemas", "kmt_validate", "kmt_lint", "kmt_analyze"} {
		args := map[string]string{}
		if name == "kmt_validate" || name == "kmt_analyze" || name == "kmt_lint" {
			args["schema"] = "public"
		}

		res, err := session.CallTool(ctx, &mcp.CallToolParams{Name: name, Arguments: args})
		if err != nil || res.IsError || res.StructuredContent == nil {
			t.Fatalf("%s failed: %v, %v", name, res, err)
		}

		body, err := json.Marshal(res)
		if err != nil || strings.Contains(string(body), "-fixture") {
			t.Fatalf("invalid or sensitive response from %s", name)
		}
	}
}

func TestResourceLimits(t *testing.T) {
	server := &toolServer{slots: make(chan struct{}, 2), parser: make(chan struct{}, 1)}
	fail := func() (any, error) {
		t.Fatal("busy server executed a request")

		return nil, nil
	}
	ctx := t.Context()
	_, _, err := server.execute(ctx, "risk", func() (any, error) {
		for _, name := range []string{"lint", "risk", "analyze"} {
			if _, _, err := server.execute(ctx, name, fail); err == nil {
				t.Fatalf("accepted concurrent %s", name)
			}
		}

		_, _, err := server.execute(ctx, "plan", func() (any, error) {
			if _, _, err := server.execute(ctx, "validate", fail); err == nil {
				t.Fatal("accepted too many requests")
			}

			return nil, nil
		})

		return nil, err
	})
	if err != nil {
		t.Fatal(err)
	}

	_, _, err = server.execute(ctx, "analyze", func() (any, error) {
		return strings.Repeat("x", maxResultBytes), nil
	})
	if err == nil || !strings.Contains(err.Error(), "4 MiB") {
		t.Fatalf("unexpected oversized result %v", err)
	}

	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	_, _, err = server.execute(canceled, "lint", func() (any, error) {
		cancel()

		return true, nil
	})
	if !errors.Is(err, context.Canceled) || len(server.slots) != 0 || len(server.parser) != 0 {
		t.Fatalf("expected cancellation and released capacity, got %v", err)
	}
}
