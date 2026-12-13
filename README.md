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

- And many more

## Install

Install the v3 release candidate from its tag once it is published.

```sh
go install github.com/ad3n/kmt/v3@v3.0.0-rc.1
kmt help
```

To build the current checkout, run `go build -o kmt .`.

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
| `upgrade` | Upgrade the KMT binary. |
| `about` | Show the installed version. |
| `help [<command>]` | Show command usage. |

Use `--format json` with `validate`, `plan`, `diff`, or `version` for CI.
`generate` accepts `--table`, `--enum`, `--function`, `--view`, `--mview`,
and `--include-data`.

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
