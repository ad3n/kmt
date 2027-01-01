package ai

import (
	"context"
	"fmt"
	"io"
	"os/exec"
)

func Prompt(ctx context.Context, agent, prompt string, stdout, stderr io.Writer) error {
	const instruction = "Use the KMT migration skill. "
	var args []string
	binary := agent
	switch agent {
	case "codex":
		args = []string{"exec", "--sandbox", "workspace-write", "$kmt " + prompt}
	case "claude", "gemini":
		args = []string{"-p", instruction + prompt}
	case "cursor":
		binary = "cursor-agent"
		args = []string{"-p", "--output-format", "text", instruction + prompt}
	case "opencode":
		binary = "opencode"
		args = []string{"run", "--", prompt}
	default:
		return fmt.Errorf("unsupported agent %q (choose codex, claude, cursor, gemini or opencode)", agent)
	}

	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		return fmt.Errorf("run %s CLI: %w", binary, err)
	}

	return nil
}
