# radis-edge fuzzing

| Target | External inputs exercised |
| --- | --- |
| `response_headers` | `CDN-Cache-Control`, `Cache-Control`, `Vary`, and repeated group/invalidation response fields |
| `configuration` | CLI/environment parsing and every cross-field configuration check |

RADIS Structured Fields themselves are fuzzed in `radis-http/fuzz`, against
the exact parser this edge calls. `Cache-Status` is emission-only here; an
independent Structured Fields implementation parses every rendered form in
ordinary tests, so there is no hostile-input `Cache-Status` parser to fuzz.

The commands below require the SDK dependencies in this repository’s manifest
to be available. This source projection does not supply a final standalone
fuzz lockfile: resolve and record that graph after those dependencies are
published, alongside the toolchain and corpus. No campaign result is claimed
by the presence of these targets.

```console
cargo +nightly-2026-09-07 install cargo-fuzz --version 0.13.2 --locked
cd /path/to/radis-edge
cargo +nightly-2026-09-07 fuzz run response_headers -- -runs=10000 -max_len=16384
cargo +nightly-2026-09-07 fuzz run configuration -- -runs=10000 -max_len=65536
```

Use `-max_total_time`, `-timeout=10`, and `-print_final_stats=1` for longer
campaigns. A total from multiple targets is published only with each raw log,
corpus commit, nightly toolchain, host, executions, coverage, crashes, OOMs,
and timeouts. Minimize artifacts and turn each into an ordinary regression
test before retaining it in the reviewed corpus.
