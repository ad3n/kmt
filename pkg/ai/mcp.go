package ai

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

const (
	jsonServer = `{
  "mcpServers": {
    "kmt": {
      "command": "kmt",
      "args": ["mcp", "serve"]
    }
  }
}
`
	tomlServer = `[mcp_servers.kmt]
command = "kmt"
args = ["mcp", "serve"]
`
)

func MCPConfig(agent string) (string, string, error) {
	switch agent {
	case "claude":
		return ".mcp.json", jsonServer, nil
	case "codex":
		return filepath.Join(".codex", "config.toml"), tomlServer, nil
	case "gemini":
		return filepath.Join(".gemini", "settings.json"), jsonServer, nil
	case "cursor":
		return filepath.Join(".cursor", "mcp.json"), jsonServer, nil
	}

	return "", "", fmt.Errorf("unsupported agent %q", agent)
}

func registration(root *os.Root, agent, operation string) (Result, error) {
	path, snippet, err := MCPConfig(agent)
	if err != nil {
		return Result{}, err
	}

	status, _, err := inspect(root, path)
	if err != nil {
		return Result{}, err
	}

	row := Result{Path: path, Agent: agent, Status: status, Detected: detect(agent)}
	if status == "missing" {
		if operation == "install" {
			row.Action = "install"
		}

		return row, nil
	}

	data, err := root.ReadFile(path)
	if err != nil {
		return Result{}, err
	}

	if string(data) != snippet {
		return Result{}, fmt.Errorf("%s already contains custom settings, manage the entry manually with kmt mcp config %s", path, agent)
	}

	row.Status = "registered"
	if operation == "uninstall" {
		row.Action = "uninstall"
	}

	return row, nil
}

func applyRegistration(root *os.Root, row Result) error {
	path, snippet, err := MCPConfig(row.Agent)
	if err != nil {
		return err
	}

	if row.Action == "install" {
		return publish(root, row, snippet)
	}

	current, err := registration(root, row.Agent, "uninstall")
	if err != nil {
		return err
	}

	if current.Action != "uninstall" {
		return errors.New("MCP registration changed during uninstall")
	}

	return root.Remove(path)
}
