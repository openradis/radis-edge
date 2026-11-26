# Deploying `radis-edge`

This is the production envelope for the reference edge: the bounds you are
expected to enforce, the ones the process enforces itself, and measurements
that inform sizing. The observations below describe their stated workloads;
repeat [`soak.sh`](soak.sh) on the deployment's kernel and configuration before
using them to select process and cache budgets.

---

## The front layer is deliberate

**`radis-edge` terminates no TLS.** v0 speaks plain HTTP downstream and
plain HTTP to the origin. It has no application-level connection limit, no
request-rate limit, no slow-client deadline, and it inherits Pingora's
HTTP/1 parser defaults (roughly 1 MiB of request headers across up to 256
fields) rather than defining its own. It deliberately relies on a front
layer — HAProxy, NGINX, Envoy, a hardware load balancer — for connection,
header-size, slow-client and rate bounds.

The front layer must parse and reframe requests into origin-form HTTP/1.1,
preserve the intended authority, and enforce the limits below. TCP passthrough
is insufficient. Pingora's parser accepts some request-line and chunk-size
forms more leniently than the RFC grammar, and its oversized-target response
is not a reliable 414. Do not assume that putting an arbitrary proxy in front
establishes these properties: validate its effective configuration and reject
ambiguous framing at that boundary. The examples below are starting points;
they do not certify every parser behavior or deployed version.

What follows from it is simple and non-negotiable: **do not expose
`radis-edge` directly to the public internet.** The bounds in the next
section are required, not advisory.

The front layer is also part of URI-origin correctness. It **must preserve
the effective `Host`/authority**, and each edge process must be started with
the one public scheme it represents (`--external-scheme https` below).
`radis-edge` deliberately ignores `X-Forwarded-Proto`: trusting an arbitrary
client-controlled forwarding header would turn origin scoping into a cache
poisoning and cross-origin invalidation boundary. If one process would need
to represent both public HTTP and HTTPS, run two processes instead.

**Check `--external-scheme` against your `--invalidate-origin` allowlist,
because getting this pair wrong fails silently and looks like success.**
Every stored origin is reconstructed with the one public scheme, so an
allowlist entry in the *other* scheme can never match a stored response. An
invalidation naming it is authorized, fences a namespace holding nothing,
and returns `204` — which is conformant, since §5.3.1's promise is
vacuously satisfied when nothing is stored, and therefore
indistinguishable from a real invalidation as far as the producer can see.
The practical result is content that silently never gets invalidated.

The classic way in: TLS terminates at the front layer, so the public origin
is `https://shop.example`, but the edge is left at the default
`--external-scheme http`. Responses are stored under `http://shop.example`
while the producer's outbox faithfully names `https://shop.example` forever.

`radis-edge` logs a warning at startup for every allowlist entry whose
scheme cannot match. It is a warning rather than a fatal error on purpose:
the canonical conformance scenario `bhv-24` requires a consumer to answer
`204` to an authorized call naming a non-matching origin, precisely so a
`204` proves "did not match" rather than "was forbidden". Refusing to start
would make a conformant edge unable to pass the suite. Treat the warning as
an error in your own deployment tooling instead — in production there is no
legitimate reason for an unmatchable allowlist entry.

---

## 1. Required front-layer bounds

| Bound | Why | Suggested starting point |
| --- | --- | --- |
| Max concurrent client connections | The collapser parks one task per waiting client. 10,000 concurrent waiters on one cold key raised VmHWM to about 330 MiB and retained roughly 316 MiB immediately afterwards. Correct, and expensive. | 2,000–10,000, sized against your memory limit |
| Max request header block | Pingora's HTTP/1 defaults permit roughly 1 MiB of headers over up to 256 fields. That is transport-generous, not deployment-appropriate. | 16–32 KiB total |
| Max request line / URL length | The URL is part of the cache key and is owned per stored variant. | 4–8 KiB |
| Header-read (slow-loris) timeout | The edge has no application-level deadline before the request is complete. | 5–15 s |
| Idle / keep-alive timeout | Bounds how long a finished connection holds resources. | 30–75 s |
| Write / send timeout | Pingora's downstream write timeout is unset by default, so a client that stops reading can hold a response indefinitely. | 30–60 s |
| Request rate per client | The invalidation endpoint is authenticated but not rate-limited, and a broad group invalidation legitimately touches every member (10,000-member group: 8.0 ms). | Per-IP rate + burst; a stricter limit on `/.well-known/radis/invalidate` |
| Max request body size | Only `POST`/`PUT`/`PATCH` reach the origin through the edge; the edge does not buffer request bodies, but the origin may. | Whatever your origin accepts |

### NGINX

```nginx
# ── the bounds radis-edge does not enforce itself ────────────────────────
worker_rlimit_nofile 65535;
events { worker_connections 4096; }        # ceiling on parked collapse waiters

http {
    # Header and URL size: well below Pingora's ~1 MiB / 256-field default.
    large_client_header_buffers 4 8k;      # 4 × 8 KiB header buffers
    client_header_buffer_size   4k;
    client_max_body_size        1m;

    # Slow-client deadlines.
    client_header_timeout 10s;
    client_body_timeout   10s;
    send_timeout          30s;             # the write timeout Pingora leaves unset
    keepalive_timeout     60s;

    # Request rate. Two zones: ordinary traffic, and the invalidation
    # endpoint, which is authenticated but not rate-limited by the edge.
    limit_req_zone  $binary_remote_addr zone=radis_general:10m rate=100r/s;
    limit_req_zone  $binary_remote_addr zone=radis_invalidate:1m rate=5r/s;
    limit_conn_zone $binary_remote_addr zone=radis_conn:10m;

    upstream radis_edge {
        server 127.0.0.1:8080;
        keepalive 64;
    }

    server {
        listen 443 ssl;                    # TLS terminates HERE, never in the edge
        http2 on;
        ssl_certificate     /etc/ssl/example.pem;
        ssl_certificate_key /etc/ssl/example.key;

        limit_conn radis_conn 100;

        location / {
            limit_req zone=radis_general burst=200 nodelay;
            proxy_pass http://radis_edge;
            proxy_http_version 1.1;
            # NGINX otherwise defaults proxied Host to $proxy_host, which
            # collapses every public authority into the upstream name.
            proxy_set_header Host $http_host;
            proxy_set_header Connection "";
        }

        # The out-of-band invalidation endpoint: stricter rate, and
        # optionally restricted to the network your producers live on.
        location = /.well-known/radis/invalidate {
            limit_req zone=radis_invalidate burst=10 nodelay;
            # allow 10.0.0.0/8; deny all;
            proxy_pass http://radis_edge;
            proxy_http_version 1.1;
            proxy_set_header Host $http_host;
            proxy_set_header Connection "";
        }
    }
}
```

### HAProxy

```haproxy
global
    maxconn 10000                      # ceiling on parked collapse waiters
    tune.bufsize 16384                 # 16 KiB request/response buffer
    tune.http.maxhdr 64                # far below Pingora's 256-field default

defaults
    mode http
    timeout http-request 10s           # slow-loris: full request headers within 10s
    timeout client       60s           # idle client
    timeout server       60s
    timeout connect      5s
    timeout http-keep-alive 60s
    timeout client-fin   10s

frontend radis_in
    bind :443 ssl crt /etc/ssl/example.pem   # TLS terminates HERE
    maxconn 10000

    # Per-source connection and request-rate bounds.
    stick-table type ip size 1m expire 60s store conn_cur,http_req_rate(10s)
    http-request track-sc0 src
    http-request deny deny_status 429 if { sc_conn_cur(0) gt 100 }
    http-request deny deny_status 429 if { sc_http_req_rate(0) gt 1000 }

    # A stricter bound on the authenticated invalidation endpoint.
    acl is_invalidate path /.well-known/radis/invalidate
    http-request deny deny_status 429 if is_invalidate { sc_http_req_rate(0) gt 50 }

    # Request-line and URL length.
    http-request return status 414 content-type text/plain string "URI too long" if { url_len gt 8192 }

    # This bounded example accepts length-delimited bodies up to 1 MiB.
    # Buffering a prefix does not enforce a limit on chunked uploads.
    http-request return status 411 content-type text/plain string "Content-Length required" if { req.hdr(transfer-encoding) -m found }
    http-request return status 413 content-type text/plain string "Request body too large" if { req.body_size gt 1048576 }

    default_backend radis_edge

backend radis_edge
    # HAProxy preserves Host by default. Do not add a set-header Host rule
    # here unless it reproduces the original request authority exactly.
    server edge1 127.0.0.1:8080 check maxconn 2000
```

This HAProxy example rejects transfer-encoded requests with `411`; clients
uploading a body must provide `Content-Length`. It rejects lengths above
1 MiB before forwarding. Applications needing chunked uploads can use the
NGINX body limit above or a separately verified front-layer body limiter.
`option http-buffer-request` alone is not a total body-size bound.

Start the edge behind either TLS listener with the matching authoritative
scheme and allowed invalidation origins. Inject `RADIS_EDGE_AUTH_TOKEN`
through the service's protected environment or secret store first. The edge
reads it directly; expanding it into `--auth-token` would expose its value
in process arguments. The environment is still accessible to the process
owner and privileged administrators.

```console
radis-edge \
  --listen 127.0.0.1:8080 \
  --origin 127.0.0.1:3000 \
  --external-scheme https \
  --invalidate-origin https://shop.example
```

The integration test
`tls_terminator_envelope_preserves_effective_https_origins_end_to_end`
checks the edge's origin reconstruction over the plain-HTTP hop with two
preserved authorities, an explicit default port and a non-default port, and
both out-of-band and piggyback invalidation. It does not start a TLS proxy.

For the actual TLS path, `verify-deployment.py` extracts the HAProxy recipe
above and changes only its listener, backend address and certificate path
for local execution. It uses the existing demo origin, disposable credentials
and a locally trusted test certificate. Prerequisites: Python 3, OpenSSL,
HAProxy (tested with Ubuntu's 2.8.16 package), and built edge/demo binaries.
From the edge checkout root:

```sh
cargo build --release --locked -p radis-edge -p stampede --bin radis-edge --bin origin
python3 verify-deployment.py \
  --edge-bin target/release/radis-edge --origin-bin target/release/origin \
  --output-dir /tmp/radis-deployment-check
```

In the monorepo, use `python3 edge/radis-edge/verify-deployment.py` instead.
Choose a new output directory each time; it retains configuration, binary
hashes, logs and results. The script starts only loopback listeners and stops
its child processes. It checks the next response and origin counters after
mutation/invalidation, origin isolation, missing/wrong authentication,
header/URL/body bounds and the incomplete-header timeout. Its wrong-scheme control
must return `204` **and still fail the content-change check**. This demonstrates
why acknowledgment alone cannot verify deployment configuration.

These are bounded functional checks. They do not measure TLS capacity, verify
every proxy setting, or replace sizing and resource checks on the intended host.

Envoy, Traefik and hardware load balancers all express the same eight
bounds; the names differ, the requirements do not.

### One more bound, and it is an authorization bound

`radis-edge` structurally scopes cache keys, group-index entries and
invalidation fences by normalized request URI origin (scheme, host and
port). An invalidation naming `article:1` under `http://b.example` cannot
mark or fence entries stored under `http://a.example`, even when the one
configured upstream socket answers both authorities. This includes fills
already in flight.

The process accepts one invalidation token. Its holder can invalidate every
origin in the `--invalidate-origin` allowlist. Each event names its content
origin explicitly in `RADIS-Invalidation-Origin`; the management request's
`Host` is not that scope. Mutually distrusting tenants therefore
require one of these authorization shapes:

- **run one `radis-edge` process and token per tenant**; or
- **enforce per-origin credentials at the front layer**, validate the event's
  explicit content-origin field against that caller's allowed origins, and
  expose the edge endpoint only behind that enforcement.

URI-origin scoping prevents index collision after an event is accepted.
Authority validation, authorization delegation, and invalidation rate limiting
remain front-layer responsibilities; none can substitute for another.

---

## 2. Process memory limit, restart and alert policy

### What was measured, honestly

The churn measurement held a **constant** live set of 1,000 × 64 KiB cached
bodies (62.5 MiB logical) and ran five complete replacement rounds. Every
status sample reported `entries=1000`, so the logical cache was bounded the
whole time:

| State | RSS | VmHWM |
| --- | ---: | ---: |
| startup | 8.5 MiB | 8.5 MiB |
| after the first 62.5 MiB live set | **95.8 MiB** | 95.8 MiB |
| after replacement round 2 | 160.5 MiB | 160.5 MiB |
| round 3 | 186.4 MiB | 188.3 MiB |
| round 4 | 197.3 MiB | 197.3 MiB |
| round 5 | **212.7 MiB** | 212.7 MiB |
| after 5 s idle | 212.7 MiB | 212.7 MiB |

Separately, ten bursts of 10,000 simultaneous connections with one new cold
key per round grew RSS from about 8.6 MiB to **1.44 GiB** and it stayed
there after ten idle seconds. There were no established sockets and only
baseline file descriptors after each burst; `/proc/<pid>/smaps` attributed
about 1.40 GiB to anonymous private dirty memory. A bypass-through-edge
control also retained far more than a direct Axum control.

**This is allocator and Pingora request-churn behaviour, not a leak.** No
live cache entry and no live socket was retained. The operational effect is
nevertheless real: memory does not come back on its own.

Allocator substitution was investigated and explicitly rejected as a first
fix: `MALLOC_ARENA_MAX=2` still reached about 909 MiB after five
high-concurrency bursts, tcmalloc plateaued around 926 MiB but paid roughly
902 MiB on the very first burst, and a single-worker edge still reached
about 822 MiB after three bursts.

### Slow readers and proxied fills

The edge buffers storable foreground validation replacements before replay.
Cold/discovery fills and Vary misses stream through the proxy. A stored variant
can use an edge-owned exchange even without validators: for an eligible
stale-if-error refresh, or when an otherwise eligible request carries
`Cache-Control: no-cache` and selects that variant. A storable, within-limit
replacement is buffered before replay; other validator-less fills stream
through the proxy. On the proxied streaming paths, even a
storable response below `--max-body-bytes` can
retain its collapse flight and origin permit when the downstream stops reading.
With one origin permit, that can produce a follower `504 collapse-timeout` and
an unrelated `503 origin-admission-timeout`; it does not permit overlapping
origin fetches for the collapsed key. Nonstorable and over-limit responses also
stream.

Exercise slow readers with the largest supported objects and realistic
concurrency through the deployed front proxy. Configure and test response
buffering (including its size and spill limits) if followers must finish
independently of their leader's client. Client write deadlines bound retained
work but do not guarantee successful followers; comparing timeout numbers
alone does not establish that property. Include cold and no-validator fills in
this deployment check, not only conditional validation.

### In-flight history bounds

The response-byte budget excludes in-flight coherence history. Each active
URI origin retains at most 4,096 detailed fence records and 1 MiB of accounted
fence payload. At either limit, records compact to one conservative generation
fence for older work in that origin. Unrelated stored entries and other origins
are unchanged, but older fills may need another validation. The final fetch's
completion removes that origin's history; schema history lasts only while a
fetch for its key remains live. A known uncacheable or over-limit stream stops
holding a fetch token as soon as storage becomes impossible.

These are logical bounds, not an RSS ceiling. Origin admission and the front
proxy still need to bound active work and connections. The older workload
measurements above do not measure this revision's history changes.

### What follows for your deployment

1. **Set a hard process memory limit.** Size it at **8–10× your
   `--max-cache-bytes`**, and never below 512 MiB. That multiple is not
   arbitrary. Two five-minute `soak.sh --quick` runs at a 48 MiB byte
   budget — 1,709,000 and 1,750,000 requests, ~1,700 complete replacement
   rounds each, zero failures, `entries` pinned at 756 throughout — reached
   **287.1 MiB** and **340.9 MiB peak RSS**: **6–7×** the logical budget,
   still creeping slowly upward at the end rather than flat, and the higher
   figure came from the run that shared the host with other work. The burst
   workload is worse still. With the default 256 MiB budget, plan for a
   **2 GiB** limit; if you only have 1 GiB, set `--max-cache-bytes 134217728`
   (128 MiB; the flag takes a plain byte count) and mean it.

   **The full 60-minute validation of exactly that recommendation** (run on
   2026-08-12; release build, AMD Ryzen 7 3700X / 62 GiB / Linux 7.0, default
   256 MiB `--max-cache-bytes`, `--max-entries 10000`, 5,000 × 64 KiB cold keys per round so the
   byte budget was binding the entire hour): **24,275,000 requests, 4,855
   complete replacement rounds, 0 failures, entries pinned at 4,032**
   (4,032 × ~65 KiB ≈ the 256 MiB budget), **peak RSS 1,413.9 MiB against
   the 2,048 MiB threshold — PASS**. The shape matters as much as the peak:
   RSS climbed for roughly the first 40 minutes, then **plateaued** — the
   final 20 minutes oscillated in a flat 1,332–1,396 MiB band with the
   high-water mark frozen at 1,415.6 MiB. That is a bounded steady state at
   ~5.5× the logical budget, not a monotonic march. The 256 MiB-inside-2 GiB
   recommendation was validated for that build and host. Later revisions,
   including the 1 October retained-history changes, were not re-soaked: run
   `soak.sh` on the revision you deploy.

   ```ini
   # systemd
   [Service]
   MemoryMax=2G
   MemoryHigh=1750M          # reclaim pressure before the kill
   Restart=always
   RestartSec=2s
   ```

   ```yaml
   # Kubernetes
   resources:
     requests: { memory: "1Gi" }
     limits:   { memory: "2Gi" }
   ```

2. **Make restart cheap, and expect it.** The cache is in-memory and
   process-local by design: a restart costs hit rate, not correctness. No
   invalidation is lost, because `radis-edge` holds no durable invalidation
   state — the producer's outbox does. A cold edge is a slow edge for a few
   minutes, which is why `--origin-max-inflight` matters (§3).

3. **Alert on the trend, not the ceiling.** An OOM kill is the failure, not
   the signal.

   | Signal | Threshold | Meaning |
   | --- | --- | --- |
   | RSS | > 70% of the memory limit for 10 min | approaching the ceiling; schedule a rolling restart |
   | RSS | > 90% of the memory limit | page; a kill is imminent |
   | RSS growth | monotonic increase over 24 h with a flat `entries` gauge | churn retention, not cache growth — the M1 shape |
   | `entries` (status endpoint) | pinned at `--max-entries` while RSS climbs | the entry cap is binding and the byte cap is not; lower `--max-cache-bytes` |
   | origin `5xx` rate | any sustained rise after a restart | cold-cache stampede; see §3 |

4. **Run the soak before you trust a host.** [`soak.sh`](soak.sh)
   reproduces the M1 shape with an acceptance threshold and exits non-zero
   when it is exceeded:

   ```console
   cargo build --release -p radis-edge
   bash soak.sh --quick                  # 5 minutes
   bash soak.sh                          # 30 minutes
   bash soak.sh --duration-secs 3600 \
     --max-cache-bytes 268435456 --rss-threshold-mib 2048
   ```

   Run it with **your** `--max-cache-bytes` and **your** intended memory
   limit as the threshold, on the kernel you will deploy on. It is
   deliberately not wired into CI: the number it produces is a property of
   the host, and gating a shared runner on it would make the runner the
   thing under test.

---

## 3. Origin admission is opt-in, and you probably want it on

`--origin-max-inflight` is unset by default. That is a deliberate choice —
a concurrency budget guessed wrong is an outage — but it means the default
deployment has no bound on concurrent origin work for *distinct* keys.
Request collapsing bounds work per key, not across keys.

The comparison measured both shapes with 200 cold distinct keys at concurrency
200 against a 300 ms origin:

| Configuration | Origin concurrency observed | Throughput | p50 | p95 |
| --- | ---: | ---: | ---: | ---: |
| C2: admission off | **peak 184** | 141.8 req/s | 348 ms | 1.379 s |
| A1: `--origin-max-inflight 4` | **exactly 4** | 13.3 req/s | 7.836 s | 14.475 s |

Both served all 200 requests successfully. The trade is explicit: the hard
budget is a hard budget, and the queue is where the latency goes.

**Enable it when your origin has a known concurrency ceiling** — a
connection-pool limit, a database, a rate-limited upstream API. Size it:

```console
# --origin-max-inflight: at or below what the origin can actually serve
# --origin-max-queued:    default is 10 × inflight
# --origin-queue-wait-ms: default; keep it below --collapse-wait-ms
radis-edge \
  --origin-max-inflight 32 \
  --origin-max-queued 320 \
  --origin-queue-wait-ms 2000
```

- `--origin-max-inflight`: the origin's real concurrency ceiling, not your
  traffic. If the origin's connection pool is 32, this is 32.
- `--origin-max-queued`: how much burst you will absorb before shedding
  locally with `503` + `Cache-Status: detail="origin-admission-full"`.
  Shedding here is *better* than shedding at the origin: no origin capacity
  is consumed.
- `--origin-queue-wait-ms`: must stay **shorter** than
  `--collapse-wait-ms`, or a flight leader can still be queued when the
  requests collapsed behind it give up. The binary warns at startup if you
  get this wrong.

Background `stale-while-revalidate` refreshes use a non-waiting
`try_acquire` and never occupy foreground queue capacity.

**Leave it off** when the origin scales elastically and you would rather
pay origin cost than queue latency. If you leave it off, the C2 row is your
shape: expect origin concurrency to track client concurrency for distinct
keys, and bound client concurrency at the front layer (§1).

---

## 4. Cache sizing, in bytes

`--max-entries` is **not** a memory envelope, and sizing on it is the
mistake this section exists to prevent. With the defaults, 10,000 entries ×
8 MiB per body is 80 GiB of entirely legal response bodies before headers,
keys, selectors and indexes are counted.

`--max-cache-bytes` is the logical cache budget you size against the process
memory limit (§2). It defaults to **256 MiB** and bounds
the sum of, per stored variant:

- the stored body;
- the owned response header block (name + value bytes, plus per-field
  structure);
- the primary key;
- the selector values that identify the `Vary` variant;
- the group names it declares, charged for all three copies the store owns
  (the response's own list, its family's claim set, and the global group
  index);
- a fixed per-variant structural charge.

Every term over-counts on purpose: shared allocations are charged to each
variant that could be holding them, so the real footprint is always at or
below the enforced number. What it does **not** cover: allocator slack and
retained pages (that is §2's problem), the global index tables' spare
capacity, and anything outside the cache — connection buffers, bodies still
being read, parked collapse waiters. See the `cache` module docs for the
exact accounting.

### Sizing procedure

1. **Start from your memory limit, not your traffic.**
   `--max-cache-bytes ≈ memory_limit / 8`. A 2 GiB limit → 256 MiB. A
   1 GiB limit → 128 MiB. A 512 MiB limit → 64 MiB.
2. **Sanity-check the entry count it implies.** Divide by your mean
   response size *plus about 1 KiB* of accounted overhead. 256 MiB of
   64 KiB responses is roughly 4,000 variants; 256 MiB of 4 KiB responses
   is roughly 50,000.
3. **Set `--max-entries` above that.** It is a second, independent safety
   net against pathological small-response cardinality, not the primary
   bound. If `entries` sits pinned at `--max-entries` while RSS climbs,
   your byte budget is not the binding constraint and should be lowered.
4. **Keep `--max-body-bytes` below `--max-cache-bytes`.** A response
   charged more than the *whole* budget is served to its client and never
   stored — truthfully, with `Cache-Status: … detail="too-large"` — but a
   configuration where that happens routinely is a cache that mostly
   misses. The binary warns at startup if `--max-cache-bytes` is below
   `--max-body-bytes`.
5. **Bound one resource's representations.**
   `--max-variants-per-key` (default 8) stops a response that varies on a
   high-cardinality field from evicting every other resource before its
   own.
6. **Verify with the soak**, at your budget and your threshold (§2).

### What the budget actually bought

The same churn workload, re-run on the same host with and without a byte
budget. Both runs: `--max-entries 1000`, 64 KiB bodies, 1,000 *new* keys per
round, concurrency 64, five complete replacement rounds, zero request
failures.

| Round | Entry count only (`--max-cache-bytes` effectively absent) | `--max-cache-bytes 16777216` (16 MiB) |
| --- | ---: | ---: |
| startup | 8.2 MiB | 8.3 MiB |
| 1 | 90.2 MiB · 1,000 entries | 49.2 MiB · 252 entries |
| 2 | 120.7 MiB · 1,000 | 55.5 MiB · 252 |
| 3 | 137.7 MiB · 1,000 | 58.6 MiB · 252 |
| 4 | 164.9 MiB · 1,000 | 63.5 MiB · 252 |
| 5 | **183.6 MiB** · 1,000 | **69.6 MiB** · 252 |
| after 5 s idle | 183.6 MiB | 69.6 MiB |

The logical footprint is what moved, and it moved to exactly where it was
told: 252 variants × (64 KiB body + ~1 KiB of accounted headers, key and
structure) is 16 MiB, the configured budget, to within one entry. RSS
followed it down by 62%.

Note what did *not* change: the resident set is still several times the
logical footprint and still does not fall when the churn stops. That is
RES-02, it is unresolved, and it is why §2 exists. The byte budget makes the
multiplier apply to a number you chose instead of to a number an origin
chose for you.

### Worked examples

| Deployment | Memory limit | `--max-cache-bytes` | `--max-entries` | Notes |
| --- | --- | --- | --- | --- |
| Small VPS, one origin | 512 MiB | `64m` | 10000 | `--max-body-bytes 2m` |
| Default single instance | 2 GiB | `256m` (default) | 10000 (default) | the shipped defaults |
| Large single instance | 8 GiB | `1g` | 100000 | soak at `--rss-threshold-mib 8192` first |
| Many small API responses | 2 GiB | `256m` | 200000 | overhead dominates; measure the real per-entry charge |

All three byte-facing flags accept plain byte counts
(`--max-cache-bytes 268435456`); the table's `256m` shorthand is for
readability here, not a parsed suffix.

---

## 5. Pre-flight checklist

- [ ] TLS terminates at the front layer; the edge listens on loopback or a
      private interface only.
- [ ] All eight front-layer bounds from §1 are configured and tested.
- [ ] `RADIS_EDGE_AUTH_TOKEN` is injected from a secret store, or the invalidation
      endpoint is intentionally absent (it answers `404` without a token,
      per delivery profile §5.4 — an endpoint that cannot authenticate must
      not exist).
- [ ] The invalidation endpoint is additionally rate-limited, and ideally
      network-restricted to your producers.
- [ ] If several mutually distrusting tenants share a process, the front
      layer binds invalidation credentials to the explicitly named content origin;
      otherwise each tenant has a dedicated process and token (§1).
- [ ] `--max-cache-bytes` is set from the memory limit, not from hope.
- [ ] A hard process memory limit and an automatic restart policy exist.
- [ ] The RSS trend alerts from §2 are wired to something that pages.
- [ ] `soak.sh` has been run to completion on the deployment kernel with
      the deployment's own budget and threshold.
- [ ] `--origin-max-inflight` is set, or you have consciously chosen the C2
      shape and bounded client concurrency instead.
- [ ] Origin `5xx` and edge `504`/`503` rates are monitored — they are how
      collapse timeouts and admission shedding become visible.

---

## 6. Known limits of this envelope

Stated plainly so nobody discovers them at 3 a.m.:

- **No TLS, no HTTP/2, no HTTP/3 downstream.** The front layer provides
  them.
- **Single instance, no clustering.** No shared cache, no peer
  invalidation fan-out inside the edge. Fan-out to a fleet is
  `radis-sync`'s job, and each edge holds its own store.
- **One out-of-band token per process.** Group identity is URI-origin
  scoped, but authorization delegation is not. Shared, mutually distrusting
  tenants need front-layer per-origin authorization or separate processes.
  See §1.
- **No persistence.** A restart is a cold cache.
- **No application-level connection or rate limiting.** §1 is not optional.
- **Memory is not predictably returned under churn.** §2 is not optional
  either. This remains an upstream limitation; the
  byte budget bounds the *logical* footprint, and only a memory limit
  bounds the process.
- **Dependency advisory status must be checked on the exact locked build.**
  `deny.toml` records the time-bounded exception for Pingora's compile-time
  `derivative` dependency; an exception is not a repair. The pinned 0.9.1
  graph no longer includes `daemonize` or `protobuf`. Its local `pingora-core`
  patch removes YAML configuration and the `serde_yaml`/`unsafe-libyaml`
  dependency chain; the provenance and maintenance procedure are recorded in
  `third-party/pingora-core/PATCH-NOTES.txt` at the repository root. Re-run the
  advisory and patched-dependency checks after dependency changes before
  making a clean-build claim.

## Invalidation event budgets and multiple origins

Size the producer, relay and front layer together. A sync limit of 64 KiB does
not override the NGINX recipe's 8 KiB per-field buffer. HAProxy's request-header
budget is `tune.bufsize - tune.maxrewrite`; reserve room for every other field
and framing. A combined `Cache-Group-Invalidation` must fit the smallest deployed
budget even when the producer originally used repeated field lines. Validate
large serialized events before committing their application mutation. Preserve
existing pending intent after a size refusal; repair the deployment or use a
worker with durable per-chunk acknowledgments, rather than treating a remote
400/431/503 as a locally malformed row.

URI origins include scheme, host and port. If several public hostnames serve the
same cached content, each is a separate invalidation scope. Redirect to one
canonical origin before caching or send independently recorded invalidations for
every served origin. A 204 for one namespace does not fence its aliases.

The fence applies to the receiving cache. It does not revoke a still-fresh
browser copy or invalidate another cache that did not receive the event.
Choose the browser freshness lifetime for the application's acceptable delay;
an independent shared TTL can keep content at the edge for longer. If a browser
must check before reuse, express that in its ordinary `Cache-Control` policy
rather than relying on an edge invalidation to contact it.
