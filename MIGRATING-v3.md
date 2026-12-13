# Migrating from KMT v2 to v3

Update scripts that use the commands below before rolling out v3. Existing
`Kmtfile.yml`, migration pairs, and PostgreSQL migration metadata can be reused.

## Command changes

| v2 | v3 |
| --- | --- |
| `kmt generate staging public` | `kmt generate public --from staging` |
| `kmt generate staging --table orders` | `kmt generate --from staging --table orders` applies the filter to every configured schema. |
| `kmt make public staging production` | `kmt make production public --from staging` |
| `kmt sync staging prod-cluster public` | `kmt sync prod-cluster public --exclude staging`. To apply local migrations to every member, omit `--exclude`. |
| `kmt compare staging production public` | `kmt diff production public --from staging --scope version` |
| `kmt inspect orders public production` | `kmt diff production public --table orders` |
| `kmt inspect orders public staging production` | `kmt diff production public --from staging --table orders` |
| `kmt inspect orders public staging prod-a prod-b` | `kmt diff prod-a public --from staging --table orders --target prod-b` |
| `kmt inspect orders public staging production --dump` | `kmt diff production public --from staging --table orders --format sql` |

`kmt sync prod-cluster public --from staging` reads the migration version on
staging and advances lagging members to that version. Targets already ahead
are left at their current version. The same source bound is used by
`kmt plan prod-cluster public --from staging`. Simulate a local cluster sync
with `kmt plan prod-cluster public`, adding `--exclude` if needed.

The SQL format prints a patch for one target at a time. It handles column
additions, removals, types, defaults, and nullability. Changes outside that
subset produce an error before any SQL is printed. Review the patch for the
target database before executing it.

## CI

These are process exit codes. A successful check exits with 0. Use `$?` in
a shell to read the last command's exit code. JSON reports remain on stdout
when a check returns findings or when only some targets could be checked.

- `kmt validate --format json` exits with code 1 when it finds invalid migration files.
- `kmt diff production public --from staging --check --format json` exits with code 1 when it finds differences.
- `kmt plan production public --check --format json` exits with code 1 when the plan is blocked by migration state. Pending migrations are a valid plan.
- A report exits with code 2 when it cannot finish a requested check. Cluster reports can still contain successful target results.

## Installation and rollback

The upgrade command retains its existing behavior and can cross major
versions, including release candidates visible to the updater. Automation that runs `kmt upgrade` must be ready to use the v3
command forms when v3 becomes available. Check the installed version with
`kmt about`.

Install v2 and the v3 release candidate into separate directories to compare
their behavior. Use each command after the corresponding tag is available.

```sh
GOBIN="$(pwd)/bin/v2" go install github.com/ad3n/kmt/v2@v2.7.3
GOBIN="$(pwd)/bin/v3" go install github.com/ad3n/kmt/v3@v3.0.0-rc.1
```

After the stable tag is published, use `github.com/ad3n/kmt/v3@v3.0.0` for
pinned installations. To roll back the CLI, run the pinned v2 binary and
restore the v2 argument forms in scripts. Changing the executable has no
effect on migrations already applied to the database.

Go callers should update imports from `github.com/ad3n/kmt/v2/…` to
`github.com/ad3n/kmt/v3/…`.
