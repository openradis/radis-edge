# Local walkthrough capture — 28 September 2026

This is an executed integration-source demonstration, not a public installation
or a capacity comparison. [Full output](walkthrough.txt) and
[exact identity/configuration](identity.json) are retained together.

- Script: monorepo `c6a2da7ef362459a497fccb5d9f541ba487764e3`, `demo/walkthrough.sh`.
- Binaries: release build at `14f50c78df84d9afa584abc29a5d77eb2739795a`.
  Edge, library and stampede sources, manifests and lock are unchanged between
  those revisions; subsequent changes concern documentation and a separate
  PostgreSQL example. Binary hashes identify what actually ran.
- Linux x86_64; Rust/Cargo 1.98.1; CMake and lock hashes in `identity.json`.
- One local edge and origin, one cold cacheable key, 300 ms simulated render
  delay, 2,000 requests / concurrency 2,000; shell descriptor limit 8,192.
  The fixed token is disposable loopback demo configuration.

From the integration checkout root:

```sh
cargo build --locked --offline --release -p radis-edge -p stampede
ulimit -Sn 8192
bash demo/walkthrough.sh
```

The offline build used previously downloaded dependencies. A fresh source
checkout first needs those public build dependencies; the standalone edge’s
final registry lock is a separate release check. No private-path build is
presented here as registry installation evidence.

Observed: all 2,000 burst requests succeeded with one origin render. The direct
origin edit left the old cached text visible. Scoped authenticated invalidation
returned `204`; the next read fetched and displayed the changed text. With the
origin stopped, the still-fresh entry remained a hit; after another `204`, a
new read returned `502` with `detail="invalidated"`. The script exited zero
and stopped its own processes. The changed text was inspected in the capture
in addition to the script’s burst/status assertions.

The edge’s `cache_hits` counter includes collapsed waiters; do not add those
counters as disjoint populations. This is not the historical 10,000-request
run. Timings in the raw output describe this shared workstation and do not
establish comparative speed, sustained capacity or another binary’s behavior.

This script’s outage occurs within freshness, not after expiry. The website’s
manual wait or the behavioral suite exercises ordinary expiry. The capture
also does not exercise a front TLS proxy, multiple representations, a `304`,
an in-flight acknowledgment race, a vendor account or complete profile evidence.
Invalidation governs subsequent cache reuse; it is not authorization and does
not retract already-started origin responses.
