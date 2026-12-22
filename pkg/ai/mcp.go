package ai

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"path/filepath"

	"github.com/ad3n/kmt/v3/pkg/config"
	"golang.org/x/mod/semver"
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

type manifest struct {
	Path     string `json:"path"`
	Version  string `json:"version"`
	Checksum string `json:"sha256"`
}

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

func (b *batch) registration(agent, operation string) (Result, error) {
	path, snippet, err := MCPConfig(agent)
	if err != nil {
		return Result{}, err
	}

	file, err := readLocal(b.root, path)
	if err != nil {
		return Result{}, err
	}

	record, err := readLocal(b.root, filepath.Join(".kmt", "mcp", agent+".json"))
	if err != nil {
		return Result{}, err
	}

	row := Result{Agent: agent, Path: path, Detected: detect(agent), Status: "missing"}
	if file.info == nil && record.info == nil {
		if operation == "install" {
			row.Action = "install"
			data, err := json.Marshal(manifest{Path: path, Version: config.VERSION_STRING, Checksum: fmt.Sprintf("%x", sha256.Sum256([]byte(snippet)))})
			if err != nil {
				return Result{}, err
			}

			b.add(file, snippet)
			b.add(record, string(data)+"\n")
		}

		return row, nil
	}

	var owner manifest
	if record.info == nil || json.Unmarshal([]byte(record.body), &owner) != nil || owner.Path != path || !semver.IsValid(owner.Version) || file.body != snippet || owner.Checksum != fmt.Sprintf("%x", sha256.Sum256([]byte(file.body))) {
		return Result{}, fmt.Errorf("unmanaged or changed MCP settings at %s, review %s and kmt mcp config %s", path, record.path, agent)
	}

	row.Status = "registered"
	if operation == "uninstall" {
		row.Action = "uninstall"
		b.add(file, "")
		b.add(record, "")
	}

	return row, nil
}
