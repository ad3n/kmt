# KMT v3.5.0 to v3.5.3 benchmarks

Measured on an Apple M3 Pro with Go 1.27.5, darwin/arm64 and CGO enabled.
All fixtures were synthetic. No live database or model was used.

## CLI startup and peak resident memory

Both versions were built with `go build -trimpath -ldflags="-s -w"`.
Each invocation used a new process with `--format json`. After one warm-up pair,
five pairs alternated launch order. Times are median wall time including the
launcher. Peak RSS is the median of the maximum resident set sizes from
`/usr/bin/time -l`, including native allocations. JSON matched byte for byte
across versions for the cases below.

| Command and workload | v3.5.0 ms | v3.5.3 ms | v3.5.0 MiB | v3.5.3 MiB |
|---|---:|---:|---:|---:|
| validate, one table | 11.41 | 11.62 | 19.22 | 18.78 |
| lint, one table | 609.88 | 12.49 | 311.02 | 19.67 |
| lint, 5,000 INSERTs | 663.02 | 74.05 | 315.39 | 29.39 |
| analyze, 5,000 INSERTs | 606.75 | 80.58 | 319.50 | 40.02 |
| analyze, 1,000 column drops | 570.71 | 20.72 | 314.16 | 27.44 |

Each schema contained one pair with a DROP TABLE down file. The up file contained
a single CREATE TABLE, repeated INSERT statements or repeated ALTER TABLE statements.
The startup savings depend on the native parser. Builds with `CGO_ENABLED=0`
retain WebAssembly initialization.

## Repeated calls within one process

Six paired samples alternated version order. Each test binary ran with
`-test.run='^$' -test.cpu=1 -test.bench='^Benchmark(SQLReport|PlanMigrations|DiffMigrations)$' -test.benchtime=200ms -test.benchmem`.
The SQL benchmark warmed the parser once before timing. The v3.5.0 copy used
AnalyzeMigrations for both commands, as its CLI did. Plan and diff used 32 pairs
per schema, simulated migration versions and synthetic catalog objects.
Values are benchstat medians. Go allocation counts exclude native allocations.

| Workload | v3.5.0 ms | v3.5.3 ms | Go bytes/op change | Allocations/op before → after |
|---|---:|---:|---:|---:|
| analyze, 5,000 INSERTs | 62.89 | 68.12 | −5.15% | 90,127 → 90,092 |
| lint, 5,000 INSERTs | 67.08 | 61.66 | −91.72% | 90,127 → 56 |
| plan, 1 schema × 1 target | 0.09194 | 0.06618 | −39.12% | 422 → 231 |
| plan, 12 schemas × 4 targets | 1.131 | 0.849 | −37.30% | 5,056 → 2,764 |
| diff, 1 schema × 1 target | 0.09345 | 0.06844 | −39.37% | 419 → 228 |
| diff, 12 schemas × 4 targets | 1.248 | 1.035 | −37.85% | 5,096 → 2,804 |

With an initialized parser, analyze took 8.31% longer (p=0.004). The timing
changes for lint (p=0.093) and the larger diff case (p=0.065) were inconclusive
at the 5% threshold. Database and MCP transport latency are outside these measurements.
