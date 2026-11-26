# demo

Everything here talks to real binaries over real HTTP — nothing in this
directory is a mock.

| What | Where |
| --- | --- |
| The narrated walkthrough | [`walkthrough.sh`](walkthrough.sh) |
| Walkthrough assertions and negative control | [`test_walkthrough.py`](test_walkthrough.py) |
| The stampede harness (`origin` + `blast`) | [`stampede/`](stampede/) |
| The CI collapse-invariant script | [`stampede/ci-collapse.sh`](stampede/ci-collapse.sh) |
| The CI admission-invariant script | [`stampede/ci-admission.sh`](stampede/ci-admission.sh) |

## `walkthrough.sh`

Ten acts using the demo origin and `radis-edge`: send 2,000 requests for
one cold article and check that they produce one origin render, take
a cache hit, edit the article *directly at the origin* (invisible to the
edge until an invalidation says otherwise), invalidate out of band, watch
the edge re-fetch — then kill the origin.

The last three acts are the point. With the origin dead, the cached article
is still served: the application declared a shared TTL, so within it the
edge answers on the origin's behalf. Then an invalidation is accepted (it
only touches the edge's own index, so a dead origin is irrelevant to it) and
the *same* request now fails closed with `502` and
`Cache-Status: radis-edge; fwd=stale; detail="invalidated"`. That is the
correct answer: later reads cannot reuse the invalidated representation
until the origin validates or replaces it, including during an outage.
An origin response already in flight at acknowledgment may finish; this
script checks subsequent reads, not cancellation of ongoing delivery.
The automatic path does not wait for ordinary expiry. Use the
[manual outage steps](https://openradis.org/operate.html#outage) for that contrast.

Prerequisites: a Linux source checkout, Rust/Cargo 1.98.1 (the recorded
edge/demo build toolchain, not a claimed minimum), a C/C++ toolchain,
make, CMake, Bash and curl. A release build can take several minutes.
This first run needs only the origin and edge; the checker, sync and
PostgreSQL example are separate follow-up paths. The origin and edge bind
to loopback; do not expose either directly to the public internet. See the
[edge deployment envelope](https://github.com/openradis/radis-edge/blob/main/DEPLOYMENT.md).

```sh
cargo build --release --locked -p radis-edge -p stampede
ulimit -n 8192  # if permitted by the shell hard limit
./demo/walkthrough.sh
```

The script refuses occupied ports 3000/8080 and an insufficient descriptor
limit before starting. It checks each HTTP status and the old/new article
bodies, as well as one origin render and zero burst errors. A `204` aimed
at an unrelated group must not pass the next-read assertion. Startup errors
show the child logs; exit and interruption stop the script's own processes.
If you built with `CARGO_TARGET_DIR`, keep that variable set for the script.

Run `python3 demo/test_walkthrough.py` after the same release build to test
the normal path, a deliberately misdirected first invalidation, occupied
ports, missing binaries, a low descriptor limit and failed origin startup.
These are walkthrough regressions, not a full Consumer Profile claim. They
run in the existing collapse CI job against the real origin/edge binaries.

## `stampede/`

The two instruments behind the project's headline number
(*"10,000 concurrent requests, 1 origin call"*): a counting **origin** and
**blast**, a load generator that reports exactly how many of its requests
the origin actually had to serve. See [`stampede/README.md`](stampede/README.md)
for the full three-terminal walkthrough, the invalidation flows, and file
descriptor limits at high concurrency.

## `stampede/ci-collapse.sh`

The collapse invariant as CI enforces it: start a slow origin, put
`radis-edge` in front of it, blast 500 concurrent cold requests at one
article, and fail if more than one reached the origin. This is exactly
what the `collapse-invariant` job in
[`.github/workflows/ci.yml`](../.github/workflows/ci.yml) runs — invoke it
yourself to reproduce a CI failure locally:

```sh
cargo build --release -p radis-edge -p stampede
./demo/stampede/ci-collapse.sh
```

The collapse script defaults to 500 requests for shared, often 2-core CI
runners. Set `RADIS_COLLAPSE_CONCURRENCY=10000` to repeat the historical
workload with that script; the narrated walkthrough uses 2,000. Record the
revision, build, configuration and actual output for any new measurement.

## `stampede/ci-admission.sh`

The origin-admission invariant as CI enforces it — a different shape of
load than the collapse invariant above: collapsing bounds a stampede on
*one* key, this bounds concurrency across *many distinct, uncollapsible*
keys, which collapsing cannot help with at all. Starts a `radis-edge` with
`--origin-max-inflight 4` and a generous queue in front of an origin with
an observable render delay, blasts 200 concurrent requests spread across
200 distinct cache keys (`blast --key-space 200`), and fails the job if the
origin's own concurrency gauge ever exceeded 4, or if any request failed.
This is exactly what the `admission-invariant` job in
[`.github/workflows/ci.yml`](../.github/workflows/ci.yml) runs — invoke it
yourself to reproduce a CI failure locally:

```sh
cargo build --release -p radis-edge -p stampede
./demo/stampede/ci-admission.sh
```

See [`stampede/README.md`](stampede/README.md), "Two protection modes",
for why the demo needs two separate invariant scripts rather than one.
