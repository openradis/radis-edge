# stampede

## Walkthrough

Run the commands below from the checkout root (Rust toolchain and `curl` required).
Use loopback only: these instruments include unauthenticated mutation/counter
endpoints and are not for direct public exposure. See the
[deployment constraints](https://github.com/openradis/radis-edge/blob/main/DEPLOYMENT.md).

In a hurry? `./demo/walkthrough.sh` runs the whole RADIS story end to end in
about 10 narrated acts and well under 90 seconds: a stampede collapsing to
one origin render, a cache hit, an edit that bypasses the edge (and is
therefore invisible to it), an out-of-band invalidation that fixes that, an
origin outage the edge simply keeps serving through — and then, one
invalidation later, the same request failing closed with a `502`, because an
invalidated response is never served again until it has been revalidated.
Build the release binaries first, then:

```sh
cargo build --release -p radis-edge -p stampede
ulimit -n 8192  # if permitted by the shell hard limit
./demo/walkthrough.sh
```

See [`demo/README.md`](../README.md) for how this fits together with the
CI collapse-invariant script below.

The RADIS project's headline claim — *"10,000 concurrent requests, 1 origin
call"* — needs two instruments to demonstrate: a counting **origin** that
proves exactly how many requests reach it, and **blast**, a load generator
that fires a stampede at a URL and reports what happened.

Both bins live here and share one library (`src/origin.rs`, `src/blast.rs`)
so the two are tested together in-process — see `tests/stampede.rs`.

```sh
cargo build -p stampede
```

produces `target/debug/origin` and `target/debug/blast`.

## Two protection modes: collapse vs. admission

This demo exercises two different shapes of concurrent load, and `radis-edge`
protects the origin from them with two different mechanisms:

| Shape | Unprotected outcome | `radis-edge` mechanism | Proven by |
| --- | --- | --- | --- |
| **Same-key pressure** — N clients ask for the *same* uncached article at once | N origin requests for the one thing that changed | Request collapsing (always on) | `blast --url .../article/1` (default `--key-space 1`) |
| **Different-key pressure** — N clients ask for N *different* uncached articles at once | N simultaneous origin requests — collapsing cannot help, because there is nothing to collapse onto | Origin admission (opt-in, experimental: `--origin-max-inflight`) | `blast --url .../article/1 --key-space N` |

Collapsing bounds *repetition*: one hot key, unbounded concurrent demand,
one origin fetch. Admission bounds *breadth*: unbounded distinct cold keys,
a configured concurrency budget. A stampede for one key and a stampede for
many keys look identical from the client's side — a burst of concurrent
requests — but only the first is collapsible; the second is N legitimate,
uncollapsible cold misses, which is exactly the gap origin admission
(the `radis-edge` README's "Origin admission (experimental)" section)
exists to close.

```sh
# same-key pressure: proves collapsing (no --origin-max-inflight needed)
RADIS_EDGE_AUTH_TOKEN=demo-secret cargo run --release -p radis-edge -- \
  --listen 127.0.0.1:8080 --origin 127.0.0.1:3000 \
  --invalidate-origin http://127.0.0.1:8080
cargo run --release -p stampede --bin blast -- \
  --url http://127.0.0.1:8080/article/1 --concurrency 2000

# different-key pressure: proves admission (needs --origin-max-inflight)
RADIS_EDGE_AUTH_TOKEN=demo-secret cargo run --release -p radis-edge -- \
  --listen 127.0.0.1:8080 --origin 127.0.0.1:3000 \
  --invalidate-origin http://127.0.0.1:8080 \
  --origin-max-inflight 4 --origin-max-queued 400 --origin-queue-wait-ms 60000
cargo run --release -p stampede --bin blast -- \
  --url http://127.0.0.1:8080/article/1 --key-space 200 --concurrency 200 --requests 200
```

## The three-terminal walkthrough

Before a 10,000-client run, use `ulimit -n 32768` in each terminal if its
hard limit permits. See the resource notes below; do not run a burst with
an insufficient descriptor limit.

### Terminal 1 — the origin

```sh
cargo run --release -p stampede --bin origin -- --listen 127.0.0.1:3000 --delay-ms 200
```

`--delay-ms` is the simulated render cost of `GET /article/{id}` — the work
a cache exists to avoid repeating. Routes:

| Route                       | Behavior                                                            |
| ---------------------------- | --------------------------------------------------------------------- |
| `GET /article/{id}`          | Renders after `--delay-ms`. `public`, browser 10s / shared 60s / SWR 300s, groups `article:{id}` and `articles:index`. |
| `POST /article/{id}/edit`    | Mutates the in-memory article. `no_store`, invalidates `article:{id}` and `articles:index`. |
| `GET /counters`               | `{"requests_total": u64, "requests_by_path": {...}, "current_inflight": u64, "max_inflight": u64}`. `no_store`. Never counts itself. |
| `POST /counters/reset`        | Zeroes the counters (`max_inflight` included — see below). No auth — it's a demo tool. |

`current_inflight`/`max_inflight` are **test/demo instrumentation for the
key-space blast mode below — not RADIS profile surface.** They are tracked
by the same middleware that counts `requests_total`, via an in-handler
guard: every counted request increments `current_inflight` and races it
against `max_inflight` (a high-water mark) on entry, and decrements
`current_inflight` on a `Drop` guard when it finishes — including on panic,
so nothing can leak a slot. `current_inflight` is a live gauge and is
**not** reset by `POST /counters/reset` (zeroing it while requests are
genuinely in flight would make a later decrement underflow); `max_inflight`
is a high-water mark and is reset, restarting its measurement window.

The origin dogfoods the real crates: every `Delivery<T>` + `RadisLayer` you
see in `src/origin.rs` is the same mechanism described in the project
README, just applied to a fake app instead of a real one.

### Terminal 2 — the edge

Start a fresh edge before measuring the cold key:

```sh
RADIS_EDGE_AUTH_TOKEN=demo-secret cargo run --release -p radis-edge -- \
  --listen 127.0.0.1:8080 --origin 127.0.0.1:3000 \
  --external-scheme http --invalidate-origin http://127.0.0.1:8080
```

The token is for this isolated local example only. The invalidation scope is
the public URL origin seen by clients, not the upstream address on port 3000.
The origin and load generator also work without an edge, but that only tests
the instruments; it does not establish caching or request collapse.

### Terminal 3 — the stampede

```sh
cargo run --release -p stampede --bin blast -- \
  --url http://127.0.0.1:8080/article/1 \
  --concurrency 10000 --requests 10000 \
  --origin-counters http://127.0.0.1:3000/counters \
  --edge-status http://127.0.0.1:8080/.well-known/radis/status \
  --assert-max-origin 1
```

(`--requests` defaults to `--concurrency`, i.e. one shot per in-flight
slot.) `blast` fetches `/counters` from the origin — and
`/.well-known/radis/status` from the edge, if reachable — before and after
firing the load. Require zero errors and an origin delta of exactly one on
this cold-key workload: the upper-bound assertion alone also permits zero.
Unavailable counters cannot establish the result.

When using `blast` with a different local cache, configure `--edge-status`
explicitly. Its default RADIS status path may be forwarded to the origin by
another cache, adding instrument traffic to the origin count. Use that
cache's own local status endpoint, or a confirmed unused loopback port when
no compatible endpoint exists, and collect its counters separately. An
unreachable status endpoint supplies no cache-side evidence.

The following is a historical report excerpt, with latency placeholders.
It records a local single-key run with a 200 ms origin delay; the capture
below does not identify its source SHA, CPU or build mode. The commands above
use release mode explicitly; they are not evidence that a new run occurred:

```
stampede blast report — target: http://127.0.0.1:8080/article/1
------------------------------------------------------------
client requests : 10000
  ok            : 10000
  errors        : 0
origin requests : 0 -> 1 (served during run: 1)
edge status     : cache_hits=6809 collapsed=3190 stale_served=0 entries=1 invalidations=0
latency         : p50=... p90=... p99=... max=...
throughput      : ... req/s over ...
------------------------------------------------------------
>>> 10000 client requests -> 1 origin request(s) <<<
```

This workload exercises one property: 10,000 clients
asked for the same article at once, and exactly one origin request
happened. Some requests wait behind the origin fetch; later arrivals can
hit the completed entry. The headline is **10,000 client requests produced
exactly one origin request**, not a count of collapsed waiters.

**Current counter semantics:** `cache_hits` includes `collapsed`; these are
not disjoint populations. In an isolated successful cold-key burst, use
counter deltas: later hits = `cache_hits` − `collapsed`. In other workloads,
store reuse after validation can also increment `origin_requests`, so the
fields are not a general partition of client requests. The unidentified
historical excerpt above uses a different-looking breakdown; it must not
be used to interpret current counters. The
[identified September 28 capture](../recordings/2026-09-28/README.md)
retains the actual current output and its build/configuration.

### CI regression: `--assert-max-origin`

```sh
cargo run --release -p stampede --bin blast -- --url http://127.0.0.1:8080/article/1 \
  --concurrency 10000 --assert-max-origin 5
```

Exits nonzero if the origin served more than 5 requests during the run (or
if origin counters were unreachable, so the check can't be verified at
all) — turning this demo into a regression test that fails if collapsing
ever quietly breaks.

CI runs exactly this shape of check via the committed
[`ci-collapse.sh`](ci-collapse.sh) (500 concurrency, `--assert-max-origin
1`, deliberately smaller than the 10,000 headline number so it stays
deterministic on shared CI runners — see the script's comments). Run it
yourself to reproduce a CI failure locally:

```sh
cargo build --release -p radis-edge -p stampede
./ci-collapse.sh
```

### Key-space: a different-key burst (`--key-space`)

```sh
cargo run --release -p stampede --bin blast -- \
  --url http://127.0.0.1:8080/article/1 \
  --key-space 200 --concurrency 200 --requests 200
```

`--key-space N` (default `1`) spreads the `--requests` requests across `N`
distinct cache keys, by appending a distinct `?k=<i>` query component to
`--url` per key. `--key-space 1`, the default, sends exactly the same
request every prior version of `blast` has always sent — no query
component is appended at all — which is what keeps the default report
byte-for-byte identical to before `--key-space` existed; existing scripts
that parse it (`ci-collapse.sh`, `walkthrough.sh`) do not need to change
and do not need to know this flag exists.

With `N` distinct keys nothing can collapse — each is its own,
uncollapsible cold miss — so this is the shape of load that exercises
*origin admission* (`--origin-max-inflight` on the edge), not request
collapsing. Above `--key-space 1` the report's headline switches from the
collapse number to the concurrency number, and the body gains a
`distinct keys` line and an `origin max_inflight` line read from the
origin's own concurrency gauge (test/demo instrumentation, not RADIS
profile surface — see "Terminal 1" above). Captured from a real
`ci-admission.sh` run:

```
stampede blast report — target: http://127.0.0.1:39381/article/900
------------------------------------------------------------
client requests : 200
  ok            : 200
  errors        : 0
distinct keys   : 200
origin requests : 0 -> 200 (served during run: 200)
origin max_inflight (peak concurrency): 0 -> 4
edge status     : cache_hits=0 collapsed=0 stale_served=0 entries=200 invalidations=0
latency         : p50=7.843141104s p90=13.574273342s p99=15.079661896s max=15.079790929s
throughput      : 13.3 req/s over 15.080608081s
------------------------------------------------------------
>>> 200 keys, peak origin concurrency 4 (budget 4) <<<
```

`collapsed=0`: distinct keys are, by construction, never collapsible — this
run's protection came entirely from the edge's `--origin-max-inflight 4`.
For distinct-key latency comparisons, also inspect the demo origin's listen
queue and connection limits. A burst of new upstream connections can exceed
that queue and introduce TCP retransmission delays; that is part of the
test setup, not evidence of cache-processing time. Retain origin counts,
errors, admission settings and connection observations with any such result.
The `(budget 4)` parenthetical in the headline only appears when
`--assert-max-origin-concurrency` was given (next section); without it,
the line reads `peak origin concurrency 4` alone.

`origin max_inflight`'s *before* value tells you whether the peak is clean:
if it is already nonzero, some of the reported peak may predate this run,
and the line says so. `blast` never resets the origin's counters itself
(same design choice as `requests_total` — see "Design notes" below), so
reset it yourself first (`curl -X POST http://127.0.0.1:3000/counters/reset`)
if you want an exact number.

### CI regression: `--assert-max-origin-concurrency`

```sh
cargo run --release -p stampede --bin blast -- --url http://127.0.0.1:8080/article/1 \
  --key-space 200 --concurrency 200 --requests 200 --assert-max-origin-concurrency 4
```

Exits nonzero if peak origin concurrency exceeded 4, if origin counters
were unreachable (consistent with `--assert-max-origin`'s treatment of an
unreachable origin), **or if any request failed.** That last condition has
no equivalent under `--assert-max-origin`: this flag is the one
`ci-admission.sh` uses, and that script deliberately configures a generous
queue so that nothing should ever be shed — a failed request under that
configuration is itself a bug, not merely a number worth reporting. See
`BlastReport::concurrency_exit_code` in `src/blast.rs`.

CI runs exactly this shape of check via the committed
[`ci-admission.sh`](ci-admission.sh) (200 keys / 200 concurrency against a
budget of 4 — deliberately small numbers, for the same reason
`ci-collapse.sh` uses 500 instead of the README's headline 10,000; see the
script's comments). Run it yourself to reproduce a CI failure locally:

```sh
cargo build --release -p radis-edge -p stampede
./ci-admission.sh
```

### Invalidation, end to end

With the edge running (terminal 2) and warm from the stampede above:

```sh
curl -i http://127.0.0.1:8080/article/1                     # cache hit — served by the edge
curl -i -X POST --data 'now edited' \
  http://127.0.0.1:8080/article/1/edit                       # no_store + Cache-Group-Invalidation: "article:1", "articles:index"
curl -i http://127.0.0.1:8080/article/1                     # miss — edge re-fetches, sees the new content
```

The edit response's `Cache-Group-Invalidation` header is what tells the
edge to drop every cached response in the `article:1` and `articles:index`
groups; the next `GET` is a genuine miss that reaches the origin and picks
up the edited text. You can watch this at the origin layer too — its
`/counters` total ticks up by exactly one for that miss.

## Verifying just the instruments (no edge needed)

```sh
cargo run --release -p stampede --bin origin -- --delay-ms 100 &
cargo run --release -p stampede --bin blast -- \
  --url http://127.0.0.1:3000/article/1 --concurrency 200 --requests 200
```

Hitting the origin directly, every request is a cache miss by definition —
there's no edge to collapse anything — so this proves the instruments
themselves: `client requests: 200` and `origin requests during run: 200`
should match exactly. Captured output from an actual run:

```
=== blast run: 200 concurrency, 200 requests, direct to origin ===
stampede blast report — target: http://127.0.0.1:3900/article/1
------------------------------------------------------------
client requests : 200
  ok            : 200
  errors        : 0
origin requests : 0 -> 200 (served during run: 200)
edge status     : not present
latency         : p50=116.309998ms p90=124.993274ms p99=125.868906ms max=126.038114ms
throughput      : 1575.9 req/s over 126.915018ms
------------------------------------------------------------
>>> 200 client requests -> 200 origin request(s) <<<

=== origin /counters after ===
{"current_inflight":0,"max_inflight":200,"requests_by_path":{"/article/1":200},"requests_total":200}
```

(`max_inflight` reaching the full `200` here is expected and unrelated to
collapsing: with no edge, every request is its own independent connection
racing the same 100ms render delay, so all 200 genuinely overlap at the
origin. It is the same instrumentation the key-space section above reads
through the edge; direct-to-origin it just has nothing shaping it.)

The collapse number (`origin requests` << `client requests`) only shows up
once an edge sits in front — that's the whole point of milestone M6.

## `cargo test -p stampede`

`tests/stampede.rs` spawns the real origin router in-process on an
ephemeral port (no edge), runs `blast` against it at a small scale
(concurrency 50), and asserts the origin's own counters show exactly 50 —
proving nothing is double-counted or dropped — plus a second test that
edits an article through the real `POST /article/{id}/edit` route and
confirms the next `GET` reflects it.

## File descriptor limits at scale

At `--concurrency 10000`, `blast` can have up to 10,000 sockets open at
once (HTTP/1.1 doesn't multiplex, so one in-flight request needs one
connection). Most shells default to a soft limit of 1024:

```sh
ulimit -n        # check the current soft limit
ulimit -n 20000   # raise it for this shell session — do this before running blast
```

Raise it on the origin's (and edge's) shell too if you're pushing very high
concurrency, since they accept a matching number of inbound connections.
`blast` prints a reminder to stderr whenever `--concurrency` is above 1000.

## Design notes

- **Counting is in a middleware, not per-handler**, so nothing added later
  can accidentally bypass it — see `count_requests` in `src/origin.rs`. It
  excludes only paths under `/counters` (both `GET /counters` and
  `POST /counters/reset`), since those are instrumentation, not the
  application traffic the demo measures. Everything else — including a
  hypothetical 404 — counts, matching "count every request the origin
  actually served."
- **`blast` never resets the origin's counters itself** — it only reads
  `/counters` before and after and reports the delta. Reset between runs
  yourself (`curl -X POST http://127.0.0.1:3000/counters/reset`) if you
  want each run's report to start from zero instead of accumulating.
- **The base exit code is always 0** regardless of request errors; only an
  explicit assert flag can make `blast` exit nonzero, matching its role as
  an opt-in CI gate rather than a general pass/fail harness. Request
  failures are always visible in the printed report's `errors` count
  either way. `--assert-max-origin` (the collapse-invariant flag) never
  looks at `errors` — it predates key-space and its documented contract is
  unchanged, so `ci-collapse.sh` doesn't change behavior underneath it.
  `--assert-max-origin-concurrency` (the admission-invariant flag) *does*
  fail on any request error, because `ci-admission.sh` deliberately
  configures a queue generous enough that nothing should ever fail — see
  "CI regression: `--assert-max-origin-concurrency`" above.
- **`--key-space 1` (the default) is a deliberately unmodified code path**
  for everything a request touches — same URL string, same report shape —
  not merely "key 0 of 1" under new code that happens to produce identical
  output. This is what lets `--key-space` exist without putting
  `ci-collapse.sh`, `walkthrough.sh`, or `tests/stampede.rs`'s pre-existing
  assertions at risk.
- **hyper + hyper-util (legacy client)**, not `reqwest`: this keeps the new
  dependency surface small and gives explicit control over the connection
  pool, which matters at 10,000 concurrent in-flight requests.

## Cleanup

Stop the foreground origin and edge with Ctrl-C in their terminals after the
load generator finishes. If you used the background origin example, stop that
specific process using its saved PID; do not kill unrelated listeners. The
narrated `demo/walkthrough.sh` manages its own child-process cleanup.
