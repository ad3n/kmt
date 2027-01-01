# Kejawen Migration Tool (KMT)

Manage PostgreSQL migrations across connections, schemas, and clusters.

## Requirements

- Postgresql 9.5 or above

- Go 1.27.4 or above

- `pg_dump` (optional) to support reverse migration

## Features

- Support multiple connections and schemas

- Reverse migration from existing database

- Auto clean dirty migration

- Offline KMT skill installation for Claude Code, Codex, Cursor, Gemini CLI, and OpenCode

## Install

Install KMT v3.7.0 once the release tag is published.

```sh
go install github.com/ad3n/kmt/v3@v3.7.0
kmt help
```

To build the current checkout, run `go build -o kmt .`.

See the [v3.7.0 release notes](RELEASE-v3.7.0.md) for OpenCode setup and upgrade details.

## Upgrade

`kmt upgrade` can install a newer major version. Update automation using the
[v2 to v3 migration guide](MIGRATING-v3.md).

## Commands

| Command | Purpose |
| --- | --- |
| `create <schema> <name>` | Create a local migration pair. |
| `validate [<schema>]` | Check local migration names, pairs, and versions. |
| `generate [<schema>] --from <source>` | Generate migration pairs from a PostgreSQL database. |
| `plan <target> [<schema>] [--from <source>]` | Preview upward migrations for a connection or cluster. |
| `diff <target> [<schema>] --from <source>` | Compare migration versions and schema objects. |
| `diff <connection> <schema> --table <table>` | Inspect a single table. |
| `version <target> [<schema>]` | Show migration states for a connection or cluster. |
| `make <destination> <schema> --from <source>` | Advance one destination to the source version. |
| `sync <cluster> <schema> [--from <source>]` | Advance the cluster using local migrations or a source version. |
| `up <connection> <schema>` | Apply pending migrations. |
| `down <connection> <schema>` | Apply down migrations. |
| `run <connection> <schema> <step>` | Apply a number of up migrations. |
| `rollback <connection> <schema> <step>` | Apply a number of down migrations. |
| `migrate <connection> <schema> <version>` | Migrate to a specific version. |
| `set <connection> <schema> <version>` | Set the tracked version without executing migration SQL. |
| `clean <connection> <schema>` | Recover a dirty migration. |
| `drop <connection> <schema>` | Drop migrations for a connection and schema. |
| `test` | Test the configuration. |
| `context <connection> <schema> [--table <table>]` | Inspect PostgreSQL catalog metadata. |
| `analyze <schema>` | Summarize local SQL files and risk findings. |
| `lint <schema>` | Check migration pairs and PostgreSQL syntax. |
| `risk <target> <schema> [--check]` | Assess pending migrations by target. |
| `mcp serve` | Serve read-only tools over stdio. |
| `mcp config <agent>` | Print the project MCP configuration snippet. |
| `ai [--agent <name>] "<prompt>"` | Run a single prompt through a local agent CLI. Defaults to Codex. |
| `ai <command>` | Manage KMT skills for Claude Code, Codex, Cursor, Gemini CLI, and OpenCode. |
| `upgrade` | Upgrade the KMT binary. |
| `about` | Show the installed version. |
| `help [<command>]` | Show command usage. |

Use `--format json` with `validate`, `plan`, `diff`, or `version` for CI.
`generate` accepts `--table`, `--enum`, `--function`, `--view`, `--mview`,
and `--include-data`.

## Agent prompts

Install and sign in to the agent CLI you want to use. From a trusted project,
install the matching KMT skill once, then pass one quoted prompt. Codex is the
default when you omit `--agent`.

```sh
kmt ai install codex
kmt ai "Create a migration pair for public.products and lint it. Do not apply it."
```

Choose another CLI per request. Install its skill with `kmt ai install <agent>`.
MCP registration is optional.

```sh
kmt ai --agent codex 'Review the public migrations for data loss'
kmt ai --agent claude 'Draft a reversible index migration for public.orders'
kmt ai --agent cursor 'Explain the latest migration pair'
kmt ai --agent gemini 'Check the local migration files for syntax errors'
```

OpenCode support starts with KMT v3.7.0. [Install KMT or build this checkout](#install),
put `kmt` and `opencode` on PATH, then select OpenCode explicitly.

```sh
kmt ai install opencode
kmt ai --agent opencode 'Use the KMT migration skill to lint the local migrations.'
```

| Agent | Local command | Prompt prefix |
|---|---|---|
| [Codex](https://developers.openai.com/codex/noninteractive/) (default) | `codex exec --sandbox workspace-write` | `$kmt` |
| [Claude Code](https://code.claude.com/docs/en/cli-reference) | `claude -p` | Use the KMT migration skill. |
| Cursor | `cursor-agent -p --output-format text` | Use the KMT migration skill. |
| [Gemini CLI](https://geminicli.com/docs/cli/headless/) | `gemini -p` | Use the KMT migration skill. |
| [OpenCode](https://opencode.ai/docs/cli/) | `opencode run --` | None |

KMT runs the selected executable from PATH in the current directory, with no
provider fallback. Cursor prompts require `cursor-agent` even if the editor
launcher `cursor` is detected. KMT forwards stdout, stderr and normal agent
exit codes. Use single quotes in your shell to keep dollar signs literal.
The exact names of management commands such as `list` and `install` remain
reserved. Use `kmt ai` without arguments for help.

Prompt dispatch does not load Kmtfile.yml or install anything. The agent may
use a remote model, read project files, run commands or write changes under
its own permissions. Review those permissions first. Keep credentials out
of prompts, which may appear in shell history and process listings. Run
migration tasks in the project containing Kmtfile.yml.

## Agent skills

From your project directory, install the bundled KMT instructions for one or more agents.

```sh
kmt ai list
kmt ai doctor
kmt ai install claude codex --dry-run
kmt ai install claude codex
kmt ai status --format json
```

| Agent | Project skill | Global skill (`--global` or `-g`) |
| --- | --- | --- |
| Claude Code | `.claude/skills/kmt/SKILL.md` | `~/.claude/skills/kmt/SKILL.md` |
| Gemini CLI | `.gemini/skills/kmt/SKILL.md` | `~/.gemini/skills/kmt/SKILL.md` |
| Cursor | `.cursor/skills/kmt/SKILL.md` | `~/.cursor/skills/kmt/SKILL.md` |
| Codex | `.agents/skills/kmt/SKILL.md` | `~/.agents/skills/kmt/SKILL.md` |
| OpenCode | `.opencode/skills/kmt/SKILL.md` | `~/.config/opencode/skills/kmt/SKILL.md` |

The default scope is the current directory (`--project`). Use `kmt ai install codex -g`
for a personal installation across projects. Explicit names work even before the
agent CLI is installed. `kmt ai install --all` selects the supported executables
found on PATH. Detection checks availability only and never launches an agent.

OpenCode uses `$XDG_CONFIG_HOME/opencode` when `XDG_CONFIG_HOME` is set. If that
directory is outside your home directory, manage the global OpenCode skill in a
separate command, such as `kmt ai install opencode --global`.

Use `kmt ai install gemini cursor` for Gemini CLI and Cursor. Detection accepts
either `cursor` or `cursor-agent`. Run `kmt ai doctor [agent...]` for local setup advice.
Some agents also discover skills in `.agents/skills`. Check for overlapping installations
if a different copy is selected. Status and doctor inspect each designated path.

Start a new agent session with KMT on PATH. Try `/kmt` in Claude Code or
`$kmt` in Codex with a request such as “Validate the public migration pairs and
summarize any problems without changing the database.”

- `kmt ai status [agent...]` checks the selected scope. Omit names to inspect all supported agents in that scope.
- `kmt ai update` refreshes existing installations from the current binary after a KMT upgrade. Optionally specify agent names. Use `--global` to refresh personal skills.
- `kmt ai uninstall claude` removes only the managed skill and preserves other files.
- Use `--dry-run` with install, update or uninstall to preview changes. Review local edits before using `--force` to replace or remove a modified managed file. Unmanaged files and symlinks are refused even with `--force`.
- All six commands support `--format json`. The status describes the current file, and the action describes a completed or proposed change.

Skill management runs offline without a Kmtfile, API key, database connection or model.
The agent controls its own model access and permissions. Skill instructions guide
the agent but cannot enforce access restrictions. Use restricted database roles
and review agent permissions before sharing schema information or applying changes.

## Usage

- Create new project folder

- Copy Kmtfile.yml below

```yaml
migration:
    pg_dump: /usr/bin/pg_dump
    folder: migrations
    clusters:
        local: [local]
    connections:
        default:
            host: default
            port: 5432
            name: database
            user: user
            password: s3cret
        local:
            host: localhost
            port: 5432
            name: database
            user: user
            password: s3cret
            options:
                sslmode: disable
            schemas:
                public:
                    excludes:
                        - exclude_tables
                    with_data:
                        - data_included_tables
                user:
                    excludes:
                        - exclude_tables
                    with_data:
                        - data_included_tables
```

- Create a migration or run `kmt generate public --from default`

Newer skills are protected even with `--force`. Only use `--allow-downgrade`
with install or update if you intend to revert a skill. Doctor compares the
running binary with Go build metadata for KMT on PATH without launching it.
Installers stage the full batch and roll back published changes on write errors.
This does not guarantee recovery after a process crash.

## Read-only MCP server

Run `kmt mcp serve` in a trusted project containing Kmtfile.yml. It reads the
configuration at startup and speaks MCP over stdin/stdout. No network listener,
AI account or provider SDK is required. Database tools connect to the configured
PostgreSQL servers. Use a read-only database role and approve access only for
trusted clients. Reports can expose schema definitions, defaults, connection
aliases and file names. No tools accept arbitrary SQL or mutate the database.

Use `kmt ai install claude --mcp` (or `codex`, `cursor`, `gemini`, `opencode`) to install
the skill and create project registration. KMT must be on PATH. The client must
start the server in the project directory. Review and enable the server in your
agent before use. Registration is project-only and opt-in.

| Agent | Project configuration |
| --- | --- |
| Claude Code | `.mcp.json` |
| Codex | `.codex/config.toml` |
| Gemini CLI | `.gemini/settings.json` |
| Cursor | `.cursor/mcp.json` |
| OpenCode | `.opencode/opencode.jsonc` |

For existing settings, merge the output of `kmt mcp config <agent>` manually.
KMT refuses to overwrite custom settings even with `--force`.

For OpenCode v2, preview the optional project registration before installing it.

```sh
kmt ai install opencode --mcp --dry-run
kmt ai install opencode --mcp
```

For a new OpenCode registration, KMT checks all four project configuration paths
(`opencode.json`, `opencode.jsonc`, `.opencode/opencode.json`, and
`.opencode/opencode.jsonc`). KMT stops if it finds an existing project config,
an inherited `kmt` server, or an inherited config it cannot parse. It also stops
when an inherited config uses `{env:VAR}` or `{file:path}` substitutions.
OpenCode expands these before parsing, so they can change server names or other
configuration keys. Run `kmt mcp config opencode` and review the
`mcp.servers.kmt` entry before merging it into your effective OpenCode config.
Use `kmt ai install opencode` to install the skill alone.

`kmt ai uninstall claude --mcp` removes the skill and the matching unmodified
registration. Ownership records live in `.kmt/mcp/<agent>.json`. Keep these
alongside project settings. Configurations from older versions without a record
must be managed manually, even when the contents match. Without `--mcp`, skill management leaves MCP settings alone.

Tools include `kmt_list_connections`, `kmt_list_schemas`, `kmt_validate`,
`kmt_version`, `kmt_plan`, `kmt_diff`, `kmt_context`, `kmt_analyze`, `kmt_lint` and `kmt_risk`. Inspect per-target errors in results.

Each MCP server runs up to four tool handlers at once, including at most one
of `analyze`, `lint` and `risk`. Retry busy requests later. The server rejects
structured results over 4 MiB instead of truncating them. Narrow the query or
use the CLI. The 30-second deadline is cooperative. An active parser call
finishes before cancellation can be reported.

Use real schema directories and regular migration files. KMT rejects symlinked
schema directories and migration files when opening a schema.

## Schema context and local SQL analysis

```sh
kmt context staging public --table orders --format json
kmt analyze public --format json
kmt lint public --format json
```

- `context` reads catalog metadata for a configured connection and schema. It includes definitions and defaults, which can contain sensitive literals. It does not fetch table rows.
- `analyze` summarizes risk findings, statement kinds, counts and sizes for both directions and includes validation findings. It never emits raw SQL.
- `lint` checks file pairing, names, versions, PostgreSQL syntax, empty scripts and invalid text. It exits with 1 for findings and 2 for operational errors. `analyze` exits successfully when it can produce the report even with findings.

Builds with CGO use the native PostgreSQL parser. Build with `CGO_ENABLED=0`
to use the portable WebAssembly parser. Both operate offline. The WebAssembly
build takes more time and memory to initialize.

Local checks use an embedded PostgreSQL parser without running SQL or connecting
to a database. They accept regular UTF-8 SQL files up to 8 MiB each. The parser
uses one grammar version. It cannot verify the destination server version,
catalog dependencies, procedural code, psql commands or rollback correctness.

## Preflight risk reports

```sh
kmt risk production public --format json
kmt risk prod-cluster public --from staging --check --format json
```

Use `risk` with a configured target to inspect each member's pending up files.
The plan reads migration state from PostgreSQL. As with `plan`, choose at most
one of `--from` and `--exclude`. For a fully local review of up and down
scripts use `analyze`.

- High severity includes object and column drops, truncation, type changes, unfiltered updates or deletes, and COPY PROGRAM.
- Review findings cover table locks, index builds, integrity changes, procedural SQL and other data changes.
- `--check` exits 1 for high severity, invalid migration pairs, invalid pending SQL, dirty state or missing local versions. Operational errors take precedence and exit 2. Read each plan's status and error even when partial results are available.
- Unclassified statements produce an unknown finding. `--strict` implies `--check` and also blocks review and unknown findings. MCP accepts `strict: true`. The report fails if migration file identity, size, mode or modification time changes during planning and analysis.
- Rules inspect top-level statements, CTEs, EXPLAIN, PREPARE and CREATE TABLE AS. They cannot predict row counts, evaluate predicates, or detect every effect inside functions, CTEs or dynamic SQL. A clean report never authorizes execution. Run checks separately in CI before applying changes.

### Integration references

- Secrets stay in the project's Kmtfile.yml. Only register trusted projects.
- [Claude Code](https://code.claude.com/docs/en/mcp) and [Codex](https://developers.openai.com/codex/mcp/) describe project MCP registration and approval.
- [Gemini CLI skills](https://geminicli.com/docs/cli/skills/) and [Cursor skills](https://cursor.com/docs/context/skills) describe skill discovery. See [Gemini CLI MCP](https://geminicli.com/docs/tools/mcp-server/) and [Cursor MCP](https://cursor.com/docs/context/mcp) for client setup.
- [OpenCode skills](https://opencode.ai/docs/skills/) and [OpenCode MCP servers](https://opencode.ai/docs/mcp-servers/) describe skill discovery and local server configuration.
