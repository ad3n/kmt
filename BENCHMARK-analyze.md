# Warm PostgreSQL analysis in KMT v3.5.4

The [v3.5.3 benchmark](BENCHMARK-v3.5.3.md) measured an 8.31% slowdown
for repeated analysis of 5,000 INSERTs compared with v3.5.0. This follow-up
compares v3.5.3 (`b973f42`) with the native INSERT optimization in v3.5.4.

## Profile

Go CPU profiles placed 86.78% of baseline samples in `runtime.cgocall`.
Native sampling identified protobuf-c size calculation and packing as
the busiest parser functions. In the allocation profile, `reflect.unsafe_New`
accounted for 85.14% of sampled Go bytes during tree decoding.
With v3.5.3 held constant, six warmed samples of the parser and Protobuf
serialization alone took 61.38 ms with CGO and 57.34 ms with WebAssembly
(+7.04%, p=0.002). This accounts for much of the earlier difference.
The profiles cannot attribute the entire historical regression to one function.

For candidate INSERT files, the native PostgreSQL parser validates the complete
input and returns statement boundaries. KMT verifies every statement starts
with INSERT before counting them without serializing the tree. The preliminary
semicolon check can only reject candidates. Mixed files, leading WITH clauses,
ambiguous cases and parser errors take the full analysis path. Changes to the
risk rules for direct INSERTs must also update this optimization.

## Results

Apple M3 Pro, macOS arm64, Go 1.27.5, CGO enabled. Eight paired runs alternated
binary order. Each benchmark warmed the parser before the timed loop. Both
binaries used the same benchmark file. Timed runs excluded profiling.

| Workload | Median before | Median after | Go bytes/op before → after | Go allocations/op before → after |
|---|---:|---:|---:|---:|
| 5,000 INSERTs | 67.418 ms | 4.110 ms | 6,200.4 → 495.8 KiB | 90,092 → 87 |
| 4,999 INSERTs and a final DELETE | 67.43 ms | 67.64 ms | 6.054 → 6.054 MiB | 90,080 → 90,080 |
| Lint 5,000 INSERTs | 60.75 ms | 60.62 ms | 540.3 → 540.3 KiB | 56 → 56 |

The INSERT batch took 93.90% less time (p<0.001). Mixed analysis (p=0.721)
and lint (p=1.000) showed no significant timing change. Median peak RSS for
five fresh CLI processes analyzing the INSERT batch fell from 39.72 to
27.86 MiB, including native memory. The WebAssembly path is unchanged.

## Reproduction

Use the same analysis benchmark file in both checkouts. Run each test binary
with the flags below and compare the saved samples using benchstat.

```sh
go test -c -o /tmp/kmt-analyze.test ./pkg/command
/tmp/kmt-analyze.test -test.run='^$' -test.cpu=1 -test.bench='^Benchmark(SQLReport|AnalyzeMixed)$' -test.benchtime=350ms -test.benchmem
/tmp/kmt-analyze.test -test.run='^$' -test.cpu=1 -test.bench='^BenchmarkSQLReport$/^analyze$' -test.benchtime=4s -test.cpuprofile=/tmp/kmt.cpu -test.memprofile=/tmp/kmt.mem
go tool pprof -top /tmp/kmt-analyze.test /tmp/kmt.cpu
go tool pprof -top -alloc_space /tmp/kmt-analyze.test /tmp/kmt.mem
```
