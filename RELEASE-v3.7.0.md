# KMT v3.7.0

## OpenCode support

Use `kmt ai --agent opencode` to send a single quoted prompt to the local
OpenCode CLI. `kmt ai` still selects Codex by default. Install the bundled
OpenCode skill from your project directory.

```sh
kmt ai install opencode
kmt ai --agent opencode 'Use the KMT migration skill to lint the local migrations.'
```

The project skill lives in `.opencode/skills/kmt/SKILL.md`. Use
`kmt ai install opencode --global` for a personal installation.

## Optional MCP registration

Add `--mcp` to opt in to the project registration for OpenCode v2. Use
`--dry-run` to preview the installation.

```sh
kmt ai install opencode --mcp --dry-run
kmt ai install opencode --mcp
```

KMT preserves existing project configuration and refuses automatic registration
when it finds an inherited `kmt` server or an inherited configuration that uses
`{env:…}` or `{file:…}` substitutions. For these projects, inspect the output of
`kmt mcp config opencode` and merge `mcp.servers.kmt` into your OpenCode settings
manually. Skill installation without `--mcp` leaves MCP settings untouched.

## Go modernization

Updated CLI output construction, error type checks, and iteration over paths
and rollback entries to current Go idioms. CLI output and exit codes, migration
ordering, and rollback behavior are preserved. The Go requirement remains
1.27.4 or later.

## Upgrade

After the release tag is published, install the pinned version and confirm it
with `kmt about`.

```sh
go install github.com/ad3n/kmt/v3@v3.7.0
kmt about
```
