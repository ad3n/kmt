package ai

import (
	"crypto/sha256"
	_ "embed"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	"github.com/ad3n/kmt/v3/pkg/config"
)

const marker = "\n<!-- managed by kmt ai "

var (
	//go:embed templates/kmt/SKILL.md
	template string

	agents = map[string]string{
		"claude": ".claude",
		"codex":  ".agents",
		"cursor": ".cursor",
		"gemini": ".gemini",
	}
)

type (
	Options struct {
		MCP    bool
		Global bool
		All    bool
		DryRun bool
		Force  bool
	}

	Result struct {
		Agent    string   `json:"agent"`
		Path     string   `json:"path,omitempty"`
		Status   string   `json:"status,omitempty"`
		Version  string   `json:"version,omitempty"`
		Action   string   `json:"action,omitempty"`
		Advice   []string `json:"advice,omitempty"`
		MCP      bool     `json:"mcp,omitempty"`
		Detected bool     `json:"detected"`
		DryRun   bool     `json:"dry_run,omitempty"`
	}
)

func detect(agent string) bool {
	if _, err := exec.LookPath(agent); err == nil {
		return true
	}

	if agent == "cursor" {
		_, err := exec.LookPath("cursor-agent")

		return err == nil
	}

	return false
}

func diagnose(row Result) []string {
	var advice []string
	if !row.Detected {
		advice = append(advice, "CLI not found on PATH, check your agent installation")
	}

	if _, err := exec.LookPath("kmt"); err != nil {
		advice = append(advice, "Add kmt to PATH so agents can run migration commands")
	}

	switch row.Status {
	case "missing":
		advice = append(advice, "Install the skill in this scope")
	case "outdated":
		advice = append(advice, "Run kmt ai update in this scope")
	case "modified", "unmanaged":
		advice = append(advice, "Review the local skill before replacing it")
	}

	return advice
}

func selectAgents(operation string, names []string, opts Options) ([]Result, error) {
	if opts.All && (operation != "install" || len(names) > 0) {
		return nil, errors.New("use --all with install instead of agent names")
	}

	switch operation {
	case "list":
		if len(names) != 0 {
			return nil, errors.New("usage: kmt ai list")
		}
	case "install", "uninstall":
		if len(names) == 0 && !opts.All {
			return nil, fmt.Errorf("kmt ai %s requires an agent name (claude, codex, cursor or gemini)", operation)
		}
	case "update", "status", "doctor":
	default:
		return nil, fmt.Errorf("unknown skill operation %q", operation)
	}

	for _, name := range names {
		if _, ok := agents[name]; !ok {
			return nil, fmt.Errorf("unsupported agent %q (choose claude, codex, cursor or gemini)", name)
		}
	}

	results := make([]Result, 0, len(agents))
	for _, agent := range slices.Sorted(maps.Keys(agents)) {
		if len(names) > 0 && !slices.Contains(names, agent) {
			continue
		}

		detected := detect(agent)
		if opts.All && !detected {
			continue
		}

		row := Result{Agent: agent, Detected: detected, DryRun: opts.DryRun}
		if operation != "list" {
			row.Path = filepath.Join(agents[agent], "skills", "kmt", "SKILL.md")
		}

		results = append(results, row)
	}

	if len(results) == 0 {
		return nil, errors.New("no supported agents found on PATH, specify claude, codex, cursor or gemini explicitly")
	}

	return results, nil
}

func Run(operation string, names []string, opts Options) (results []Result, err error) {
	if opts.MCP && (opts.Global || operation != "install" && operation != "uninstall") {
		return nil, errors.New("--mcp supports project install and uninstall only")
	}

	results, err = selectAgents(operation, names, opts)
	if err != nil || operation == "list" {
		return results, err
	}

	base := "."
	if opts.Global {
		base, err = os.UserHomeDir()
		if err != nil {
			return nil, err
		}
	}

	root, err := os.OpenRoot(base)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, root.Close()) }()

	for i := range results {
		row := &results[i]
		row.Status, row.Version, err = inspect(root, row.Path)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", row.Path, err)
		}

		if operation == "doctor" {
			row.Advice = diagnose(*row)

			continue
		}

		row.Action, err = action(operation, row.Status, opts.Force)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", row.Path, err)
		}
	}

	if opts.MCP {
		for _, skill := range results {
			row, err := registration(root, skill.Agent, operation)
			if err != nil {
				return nil, err
			}

			row.MCP = true
			row.DryRun = opts.DryRun
			results = append(results, row)
		}
	}

	for i := range results {
		row := &results[i]
		if row.MCP && row.Action != "" && !opts.DryRun {
			if err := applyRegistration(root, *row); err != nil {
				return nil, fmt.Errorf("%s: %w", row.Path, err)
			}

			row.Status = "registered"
			if row.Action == "uninstall" {
				row.Status = "missing"
			}

			continue
		}

		if row.Action != "" && !opts.DryRun {
			if err := apply(root, *row); err != nil {
				return nil, fmt.Errorf("%s: %w", row.Path, err)
			}

			row.Status, row.Version = "installed", config.VERSION_STRING
			if row.Action == "uninstall" {
				row.Status, row.Version = "missing", ""
			}
		}

		row.Path = filepath.Join(base, row.Path)
	}

	return results, nil
}

func action(operation, status string, force bool) (string, error) {
	if operation == "status" {
		return "", nil
	}

	switch status {
	case "unmanaged":
		return "", errors.New("refusing to change a skill not managed by KMT")
	case "modified":
		if !force {
			return "", errors.New("locally modified KMT skill, review it before using --force")
		}
	case "missing":
		if operation == "install" {
			return "install", nil
		}

		return "", nil
	case "installed":
		if operation != "uninstall" {
			return "", nil
		}
	}

	if operation == "uninstall" {
		return "uninstall", nil
	}

	return "update", nil
}

func skill(version string) string {
	return fmt.Sprintf("%s%s%s %x -->\n", template, marker, version, sha256.Sum256([]byte(template)))
}

func inspect(root *os.Root, path string) (string, string, error) {
	part := ""
	for _, name := range strings.Split(path, string(filepath.Separator)) {
		part = filepath.Join(part, name)
		info, err := root.Lstat(part)
		if errors.Is(err, os.ErrNotExist) {
			return "missing", "", nil
		}

		if err != nil {
			return "", "", err
		}

		if (part != path && !info.IsDir()) || (part == path && !info.Mode().IsRegular()) {
			return "", "", fmt.Errorf("unexpected file type or symlink at %s", part)
		}
	}

	data, err := root.ReadFile(path)
	if err != nil {
		return "", "", err
	}

	body, footer, ok := strings.Cut(string(data), marker)
	version, _, valid := strings.Cut(footer, " ")
	if !ok || !valid || !strings.HasPrefix(version, "v") || strings.Trim(version[1:], "0123456789.") != "" {
		return "unmanaged", "", nil
	}

	if footer != fmt.Sprintf("%s %x -->\n", version, sha256.Sum256([]byte(body))) {
		return "modified", version, nil
	}

	if version == config.VERSION_STRING && body == template {
		return "installed", version, nil
	}

	return "outdated", version, nil
}
