package ai

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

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
	opencodeServer = `{
  "mcp": {
    "servers": {
      "kmt": {
        "type": "local",
        "command": ["kmt", "mcp", "serve"]
      }
    }
  }
}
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
	case "opencode":
		return filepath.Join(".opencode", "opencode.jsonc"), opencodeServer, nil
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
			if agent == "opencode" {
				if err := checkOpenCodeRegistration(b.root, path); err != nil {
					return Result{}, fmt.Errorf("cannot register OpenCode MCP automatically because of %w. Use kmt mcp config opencode to merge manually", err)
				}
			}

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

func checkOpenCodeRegistration(root *os.Root, destination string) error {
	paths := []string{"opencode.json", "opencode.jsonc", filepath.Join(".opencode", "opencode.json"), filepath.Join(".opencode", "opencode.jsonc")}
	for _, path := range paths {
		if path == destination {
			continue
		}

		info, err := inspectPath(root, path)
		if err != nil {
			return err
		}

		if info != nil {
			return fmt.Errorf("existing project configuration at %s", path)
		}
	}

	for _, variable := range []string{"OPENCODE_CONFIG", "OPENCODE_CONFIG_CONTENT", "OPENCODE_CONFIG_DIR"} {
		if os.Getenv(variable) != "" {
			return fmt.Errorf("configuration is supplied through %s", variable)
		}
	}

	cwd, err := os.Getwd()
	if err != nil {
		return err
	}

	cwd, err = filepath.EvalSymlinks(cwd)
	if err != nil {
		return err
	}

	for directory := filepath.Dir(cwd); directory != cwd; directory = filepath.Dir(directory) {
		if err := checkInheritedOpenCodeConfig(directory, paths); err != nil {
			return err
		}

		cwd = directory
	}

	configDir, err := openCodeConfigDir()
	if err != nil {
		return err
	}

	return checkInheritedOpenCodeConfig(configDir, paths[:2])
}

func checkInheritedOpenCodeConfig(directory string, paths []string) (err error) {
	root, err := os.OpenRoot(directory)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}

	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, root.Close()) }()

	for _, path := range paths {
		file, err := readLocal(root, path)
		if err != nil {
			return err
		}

		if file.info == nil {
			continue
		}

		// OpenCode substitutes variables before parsing the document, including its keys.
		if strings.Contains(file.body, "{env:") || strings.Contains(file.body, "{file:") {
			return fmt.Errorf("inherited configuration uses variable substitutions at %s", filepath.Join(directory, path))
		}

		var settings struct {
			MCP map[string]json.RawMessage `json:"mcp"`
		}

		if err := json.Unmarshal([]byte(file.body), &settings); err != nil {
			return fmt.Errorf("cannot verify inherited configuration at %s", filepath.Join(directory, path))
		}

		var servers map[string]json.RawMessage
		if raw, ok := settings.MCP["servers"]; ok {
			if err := json.Unmarshal(raw, &servers); err != nil {
				return fmt.Errorf("cannot verify inherited MCP servers at %s", filepath.Join(directory, path))
			}
		}

		_, legacy := settings.MCP["kmt"]
		if _, exists := servers["kmt"]; legacy || exists {
			return fmt.Errorf("inherited KMT MCP server at %s", filepath.Join(directory, path))
		}
	}

	return nil
}
