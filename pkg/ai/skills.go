package ai

import (
	"crypto/sha256"
	"debug/buildinfo"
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
	"golang.org/x/mod/semver"
)

const (
	marker       = "\n<!-- kmt-managed skill "
	legacyMarker = "\n<!-- managed by kmt ai "
)

var (
	//go:embed templates/kmt/SKILL.md
	template string

	agents = map[string]string{
		"claude":   ".claude",
		"codex":    ".agents",
		"cursor":   ".cursor",
		"gemini":   ".gemini",
		"opencode": ".opencode",
	}
)

type (
	Options struct {
		AllowDowngrade bool
		MCP            bool
		Global         bool
		All            bool
		DryRun         bool
		Force          bool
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

func binaryAdvice() string {
	path, err := exec.LookPath("kmt")
	if err != nil {
		return "Add kmt to PATH so agents can run migration commands"
	}

	executable, err := os.Executable()
	if err != nil {
		return "Cannot determine running KMT executable"
	}

	current, err := os.Stat(executable)
	if err != nil {
		return "Cannot inspect running KMT executable"
	}

	installed, err := os.Stat(path)
	if err != nil {
		return "Cannot inspect KMT on PATH"
	}

	if os.SameFile(current, installed) {
		return ""
	}

	info, err := buildinfo.ReadFile(path)
	if err != nil || info.Path != "github.com/ad3n/kmt/v3" || !semver.IsValid(info.Main.Version) {
		return "Cannot verify the version of the other kmt executable on PATH"
	}

	if semver.Compare(info.Main.Version, config.VERSION_STRING) < 0 {
		return "Upgrade KMT on PATH from " + info.Main.Version + " to " + config.VERSION_STRING + " or later"
	}

	return ""
}

func diagnose(row Result, binary string) []string {
	var advice []string
	if !row.Detected {
		advice = append(advice, "CLI not found on PATH, check your agent installation")
	}

	if binary != "" {
		advice = append(advice, binary)
	}

	switch row.Status {
	case "missing":
		advice = append(advice, "Install the skill in this scope")
	case "newer":
		advice = append(advice, "Upgrade KMT before refreshing this newer skill")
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
			return nil, fmt.Errorf("kmt ai %s requires an agent name (claude, codex, cursor, gemini or opencode)", operation)
		}
	case "update", "status", "doctor":
	default:
		return nil, fmt.Errorf("unknown skill operation %q", operation)
	}

	for _, name := range names {
		if _, ok := agents[name]; !ok {
			return nil, fmt.Errorf("unsupported agent %q (choose claude, codex, cursor, gemini or opencode)", name)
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
		return nil, errors.New("no supported agents found on PATH, specify claude, codex, cursor, gemini or opencode explicitly")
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
		base, err = globalSkillPaths(results)
		if err != nil {
			return nil, err
		}
	}

	root, err := os.OpenRoot(base)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, root.Close()) }()

	changes := batch{root: root}
	var binary string
	if operation == "doctor" {
		binary = binaryAdvice()
	}

	for i := range results {
		row := &results[i]
		file, err := readLocal(root, row.Path)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", row.Path, err)
		}

		row.Status, row.Version = skillStatus(file)
		if operation == "doctor" {
			row.Advice = diagnose(*row, binary)

			continue
		}

		if (operation == "install" || operation == "update") && semver.Compare(row.Version, config.VERSION_STRING) > 0 && !opts.AllowDowngrade {
			return nil, fmt.Errorf("%s is newer (%s), use --allow-downgrade to replace it", row.Path, row.Version)
		}

		row.Action, err = action(operation, row.Status, opts.Force)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", row.Path, err)
		}

		switch row.Action {
		case "uninstall":
			changes.add(file, "")
		case "install", "update":
			changes.add(file, skill(config.VERSION_STRING))
		}
	}

	if opts.MCP {
		for _, item := range results {
			row, err := changes.registration(item.Agent, operation)
			if err != nil {
				return nil, err
			}

			row.MCP = true
			row.DryRun = opts.DryRun
			results = append(results, row)
		}
	}

	if !opts.DryRun {
		if err := changes.run(); err != nil {
			return nil, err
		}
	}

	for i := range results {
		row := &results[i]
		if !opts.DryRun && row.Action != "" {
			switch {
			case row.Action == "uninstall":
				row.Status, row.Version = "missing", ""
				if !row.MCP {
					if err := removeEmpty(root, filepath.Dir(row.Path)); err != nil {
						return nil, err
					}
				}
			case row.MCP:
				row.Status = "registered"
			default:
				row.Status, row.Version = "installed", config.VERSION_STRING
			}
		}

		row.Path = filepath.Join(base, row.Path)
	}

	return results, nil
}

func openCodeConfigDir() (string, error) {
	if dir := os.Getenv("XDG_CONFIG_HOME"); dir != "" {
		return filepath.Abs(filepath.Join(dir, "opencode"))
	}

	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}

	return filepath.Join(home, ".config", "opencode"), nil
}

func globalSkillPaths(rows []Result) (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}

	index := slices.IndexFunc(rows, func(row Result) bool { return row.Agent == "opencode" })
	if index < 0 {
		return home, nil
	}

	opencode, err := openCodeConfigDir()
	if err != nil {
		return "", err
	}

	directory, err := filepath.Rel(home, opencode)
	base := home
	if err != nil || !filepath.IsLocal(directory) {
		if len(rows) != 1 {
			return "", errors.New("manage OpenCode separately when its configuration is outside the home directory")
		}

		base = filepath.Dir(opencode)
		for {
			_, err := os.Stat(base)
			if err == nil {
				break
			}

			if !errors.Is(err, os.ErrNotExist) || filepath.Dir(base) == base {
				return "", err
			}

			base = filepath.Dir(base)
		}

		directory, err = filepath.Rel(base, opencode)
		if err != nil {
			return "", err
		}
	}

	rows[index].Path = filepath.Join(directory, "skills", "kmt", "SKILL.md")

	return base, nil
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

func skillStatus(file localFile) (string, string) {
	if file.info == nil {
		return "missing", ""
	}

	body, footer, ok := strings.Cut(file.body, marker)
	if !ok {
		body, footer, ok = strings.Cut(file.body, legacyMarker)
	}

	version, _, valid := strings.Cut(footer, " ")
	if !ok || !valid || !semver.IsValid(version) {
		return "unmanaged", ""
	}

	if footer != fmt.Sprintf("%s %x -->\n", version, sha256.Sum256([]byte(body))) {
		return "modified", version
	}

	if semver.Compare(version, config.VERSION_STRING) > 0 {
		return "newer", version
	}

	if version == config.VERSION_STRING && body == template {
		return "installed", version
	}

	return "outdated", version
}
