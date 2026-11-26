# radis-edge

> The self-hostable reference edge for the [RADIS delivery
> profile](https://github.com/openradis/radis-spec/blob/main/spec/delivery-profile.md).

`radis-edge` is a single-instance HTTP reverse proxy and standards-aware
shared cache. Where `radis-core`/`radis-http`/`radis-tower` are the
**producer** side of the profile — an application declaring delivery intent —
this binary is the reference **consumer**: it reads those headers off the
wire and does what they say.

```
client ──▶ radis-edge ──▶ your origin
             │  cache · stale serving · group invalidation · request collapsing
             │  conditional validation · origin admission (opt-in, experimental)
             ├─ GET  /.well-known/radis/status      counters, no auth
             └─ POST /.well-known/radis/invalidate  out-of-band invalidation, Bearer auth
```

It honors:

| Concept | Standard | Where |
| --- | --- | --- |
| Freshness | `Cache-Control` (RFC 9111) | [`policy`](src/policy.rs) |
| Edge-targeted policy | `CDN-Cache-Control` (RFC 9213) | [`policy`](src/policy.rs) |
| Response grouping | `Cache-Groups` (RFC 9875) | [`cache`](src/cache.rs) |
| Group invalidation | `Cache-Group-Invalidation` (RFC 9875) | [`proxy`](src/proxy.rs), [`wellknown`](src/wellknown.rs) |
| Stale windows | `stale-while-revalidate`, `stale-if-error` (RFC 5861) | [`cache`](src/cache.rs), [`revalidate`](src/revalidate.rs) |
| Conditional validation | `If-None-Match`/`If-Modified-Since`, `304` (RFC 9110/9111) | [`validation`](src/validation.rs) |
| Alternative representations | `Vary` (RFC 9110 §12.5.5, RFC 9111 §4.1) | [`vary`](src/vary.rs), [`cache`](src/cache.rs) |
| Observability | `Cache-Status` (RFC 9211) | [`cache_status`](src/cache_status.rs) |

> **Running this in production?** Read
> **[DEPLOYMENT.md](DEPLOYMENT.md)** first. `radis-edge` terminates no TLS
> and deliberately relies on a front layer for connection, header-size,
> slow-client and rate bounds; that document specifies the required
> envelope, the measured memory behaviour under churn, and how to size
> `--max-cache-bytes` against a process memory limit. [`soak.sh`](soak.sh)
> is the churn soak that checks the result on your own kernel.

Group parsing goes through `radis_http::parse_cache_groups` and
`radis_http::parse_cache_group_invalidation`. The edge does not carry a
second Structured Fields parser: the codec crate is the one the conformance
vectors test, and an edge that disagreed with it would be a bug in the
project rather than a feature of the edge.

## Chassis: Pingora

The proxy chassis is [Pingora](https://github.com/cloudflare/pingora)
(`pingora-proxy` pinned to 0.9.1). The cache, the group index, the single-flight
collapser and the `Cache-Status` reporting are `radis-edge`'s own, wired
into pingora's request phases; `pingora-cache` is **not** used. That was a
deliberate choice, not a fallback:

- An invalidated response is not deleted, and it is not servable either: it
  becomes a revalidation candidate with an invalidation *generation*
  attached, so that a fetch which began before the invalidation cannot
  later install itself as fresh. `pingora-cache`'s purge API removes
  entries, and its `Cache-Status` is its own; reproducing these semantics on
  top would have meant fighting it in exactly the places this crate exists
  to get right.
- RFC 9213's "the targeted field governs the whole policy" rule, the group
  index, and the counter contract with the demo tooling all want direct
  control over the storage decision.

Pingora still earns its place: connection handling, HTTP/1.1 framing,
upstream connection pooling, graceful shutdown, and the phase model the
cache logic slots into. This edge speaks plain HTTP on both sides and
terminates no TLS. Inspect the exact release binary's linked libraries when
preparing its runtime image; they depend on the build toolchain and features.

The build uses a narrowly patched `pingora-core` 0.9.1 in
`third-party/pingora-core` at the repository root. The edge constructs its
configuration in Rust; YAML configuration is unsupported and its loading APIs
fail explicitly. Neither `serde_yaml` nor `unsafe-libyaml` is part of the
resolved edge graph. The vendored directory retains upstream licenses, source
hashes and the complete two-file patch; `PATCH-NOTES.txt` describes maintenance
and verification. This removes the unused YAML parser, not Pingora's other
unsafe code or the need to maintain the pinned dependency.

## Toolchain

The edge and its demo track stable Rust; the SDK/checker's Rust 1.85 MSRV
promise does not cover the edge or its Pingora dependency graph. A historical
integration build on 25 September 2026 used Rust/Cargo 1.98.1 on Linux x86_64.
That observation is not a minimum version or verification of a later build.

For a reproducible build, record `rustc --version`, `cargo --version`, the
source revision, the resolved lockfile and the effective build configuration.
Use the standalone repository's build instructions and CI for its own graph.

## Building before the crates are published

`radis-core`, `radis-http`, and the demo's `radis-tower` dependency are
ordinary crates.io version dependencies in this standalone mirror. Until
those v0.1 crates are published, point Cargo at a sibling `radis` checkout
without changing the committed manifests:

```sh
cargo build --workspace \
  --config 'patch.crates-io.radis-core.path="/path/to/radis/crates/radis-core"' \
  --config 'patch.crates-io.radis-http.path="/path/to/radis/crates/radis-http"' \
  --config 'patch.crates-io.radis-tower.path="/path/to/radis/crates/radis-tower"'
```

Phase C replaces this development override with the published graph,
commits the final `Cargo.lock`, and enables the locked CI jobs.

## Running it

```sh
# terminal 1 — the counting origin included with this repository
cargo run -p stampede --bin origin    # http://127.0.0.1:3000

# terminal 2 — the edge in front of it
cargo run -p radis-edge -- \
  --listen 127.0.0.1:8080 \
  --origin 127.0.0.1:3000 \
  --auth-token demo-secret \
  --invalidate-origin http://127.0.0.1:8080
```

Then talk to `127.0.0.1:8080` instead of `127.0.0.1:3000`.

This standalone workspace contains `radis-edge` and the `stampede` demo.
Name the package explicitly (`-p radis-edge`) when you only want the edge.

## CLI reference

Every option has an environment-variable equivalent, so the same binary is
comfortable in a shell and in a container.

| Flag | Environment | Default | Meaning |
| --- | --- | --- | --- |
| `--listen <addr>` | `RADIS_EDGE_LISTEN` | `127.0.0.1:8080` | Address to accept client traffic on. |
| `--origin <host:port>` | `RADIS_EDGE_ORIGIN` | `127.0.0.1:3000` | Origin to forward to. Plain HTTP; resolved once at startup. |
| `--external-scheme <http\|https>` | `RADIS_EDGE_EXTERNAL_SCHEME` | `http` | Authoritative public scheme for origin-form requests. Set `https` behind a trusted TLS terminator; arbitrary forwarding headers are not trusted. One public scheme per process. |
| `--auth-token <token>` | `RADIS_EDGE_AUTH_TOKEN` | *(unset)* | Bearer token for the out-of-band invalidation endpoint. **Unset means the endpoint is not exposed at all** (spec §5.4) — it answers `404`. |
| `--invalidate-origin <origin>` | `RADIS_EDGE_INVALIDATE_ORIGIN` (comma-separated) | *(unset)* | A URI origin (`scheme://host[:port]`) the authenticated principal may invalidate for. Repeatable. **Required whenever `--auth-token` is set** — an empty allowlist with the endpoint exposed is a startup error, not a permissive default (spec §5.2.2). A request naming an origin outside this list gets `403`. |
| `--max-entries <n>` | `RADIS_EDGE_MAX_ENTRIES` | `10000` | Cache capacity, in **stored responses**. One URI with five `Vary` variants is five entries. LRU eviction past this. |
| `--max-variants-per-key <n>` | `RADIS_EDGE_MAX_VARIANTS_PER_KEY` | `8` | Cap on stored representations of any one URI, applied before the global one. See [Representations](#representations-vary). |
| `--max-body-bytes <n>` | `RADIS_EDGE_MAX_BODY_BYTES` | `8388608` (8 MiB) | Largest body stored. Bigger responses stream through uncached. |
| `--max-cache-bytes <n>` | `RADIS_EDGE_MAX_CACHE_BYTES` | `268435456` (256 MiB) | **The logical cache budget** (not a process memory limit). Total accounted bytes across the whole store: stored bodies plus the response headers, keys, selector values and group names held alongside them. LRU eviction past this, through the same operation `--max-entries` uses. A response charged more than the whole budget is served and not stored. See [Bounds](#bounds) and [DEPLOYMENT.md](DEPLOYMENT.md). |
| `--collapse-wait-ms <ms>` | `RADIS_EDGE_COLLAPSE_WAIT_MS` | `10000` | Upper bound on how long a collapsed request waits, in total, across every fetch it is handed to — one deadline, not one per collapse round. Past it the request is answered `504` locally — it never forwards, because the fetch it joined is still running (see [Origin admission](#origin-admission-experimental)). |
| `--origin-io-timeout-ms <ms>` | `RADIS_EDGE_ORIGIN_IO_TIMEOUT_MS` | `30000` | Longest an origin connect, read or write may make no progress. Applies to proxied requests, foreground validation, schema refetches and background refreshes. |
| `--origin-max-inflight <n>` | `RADIS_EDGE_ORIGIN_MAX_INFLIGHT` | *(unset)* | **Experimental.** Maximum concurrent origin requests. Unset means origin admission is disabled entirely. |
| `--origin-max-queued <n>` | `RADIS_EDGE_ORIGIN_MAX_QUEUED` | `10 ×` inflight | **Experimental.** Requests that may wait for capacity. Requires `--origin-max-inflight`. |
| `--origin-queue-wait-ms <ms>` | `RADIS_EDGE_ORIGIN_QUEUE_WAIT_MS` | `2000` | **Experimental.** How long a request may wait for capacity before being shed. Requires `--origin-max-inflight`. |
| `--threads <n>` | `RADIS_EDGE_THREADS` | available parallelism | Worker threads for the proxy service. |

`--help` prints the same thing. Logging is `env_logger`: `RUST_LOG=debug
cargo run -p radis-edge -- …`. The configured invalidation token is
replaced with `[REDACTED]` in every log record, at every level. Other
credentials are not: at `debug` and `trace` the proxy chassis logs the
request headers it forwards, including a client's own `Authorization`, so
keep those levels off where clients send credentials through the edge.

## What the profile says, and what this edge does

For ordinary `Cache-Control`, repeated freshness/stale-window directives use
the first occurrence, including across field lines; an invalid first argument
does not become valid because a later duplicate parses. Targeted Structured
Fields dictionaries retain their separate last-member-wins rule. Malformed
`public=…` or `must-revalidate=…` flags do not grant permission to share a
response to an authenticated request. In a targeted field, a known
restriction written with a value type RFC 9213 §2.1 does not infer for it
(`no-store=1`, `must-revalidate="yes"`, `private=1`) is not read as
permission either: see the §3.2 row.

| Spec | Requirement | Status |
| --- | --- | --- |
| §3.1 `Cache-Control` | Honor `no-store`, `private`, `max-age`, `must-revalidate`, `stale-while-revalidate`, `stale-if-error` | **Honored** — whenever `Cache-Control` is the *governing* field, i.e. whenever there is no valid `CDN-Cache-Control` (see §3.2). `s-maxage` implies `proxy-revalidate`: once stale, that response must be successfully validated, so this edge does not use its `stale-while-revalidate` or `stale-if-error` permissions (RFC 9111 §5.2.2.10). The RADIS codec uses `max-age` inside `CDN-Cache-Control` for its shared policy. Also `s-maxage`, `proxy-revalidate`, and `no-cache` (stored, and validated before every reuse — see [Conditional validation](#conditional-validation)). `immutable` is ignored: it only strengthens freshness, which changes nothing for a shared cache that already has an explicit TTL. |
| §3.2 `CDN-Cache-Control` | RFC 9213: the field a CDN cache uses in place of `Cache-Control` | **Honored strictly.** A valid, non-empty `CDN-Cache-Control` supplies the *entire* caching policy — storability, freshness, both stale windows, the revalidation flags — and `Cache-Control` and `Expires` are then ignored completely, `Cache-Control: no-store` included (RFC 9213 §2.2, and its own §3.1 example). Parsed as an RFC 8941 Dictionary, exactly as RFC 9213 defines it; RFC 9651-only Date or Display String values make the field invalid under RFC 9651 §2.4. An unparseable value is ignored in full and `Cache-Control` takes over. Includes the "private with shared split" case: `Cache-Control: private` + `CDN-Cache-Control: max-age=N` **is** stored. **Defensive policy, not a profile rule:** when one of the five restrictive directives (`no-store`, `no-cache`, `private`, `must-revalidate`, `proxy-revalidate`) carries a value of the wrong type — anything but a Boolean, or for `no-cache`/`private` a String field list — the directive is not active, and the edge also does not store or reuse under that policy, reporting `detail="mistyped-<directive>"`. The targeted field still governs, so `Cache-Control` is not consulted instead. `no-store=?0` (`bhv-15`'s last-wins case), the String forms of `private` and `no-cache`, and unknown extensions are not affected. |
| §3.3.1 `Cache-Groups` parsing | Full RFC 9651 List-of-String parsing, reject malformed *in full*, tolerate `OWS`, reject empty and trailing comma | **Honored**, by delegating to `radis_http::parse_cache_groups` — the crate the conformance vectors (`parsing-groups.json`) run against. |
| §3.3.2 `Cache-Group-Invalidation`, piggybacked | Ignore it on safe-method responses; apply it on unsafe-method responses regardless of status | **Honored** for `POST`/`PUT`/`PATCH`/`DELETE` responses, including `4xx` and `5xx`; ignored on `GET`, `HEAD`, `OPTIONS`, and `TRACE`. |
| §3.3.3 Groups are opaque | Match group names as byte strings, never parse their structure | **Honored.** The index is a `HashMap` keyed by the raw name. |
| §3.3.4 Compliance floor | ≥ 32 groups per field, ≥ 32 octets per name | **Honored** (no limits of our own; `radis_core::Group::MAX_LEN` is 256). Tested at the floor. |
| §3.3.5 Vendor compatibility | Emission-only, producer-side | **Not applicable.** This is a consumer. Vendor headers on a response pass through untouched and are not interpreted. |
| §3.3.6 Invalidation marks stale | An invalidated response MUST NOT be served without revalidation | **Honored strictly.** An invalidated entry is unusable by every route — not fresh, not `stale-while-revalidate`, not `stale-if-error` — until a successful revalidation clears it. The bytes are kept; the entry is a revalidation candidate, and rules 3–4 are now *used*: the next request for it sends a conditional request, and a `304` makes it servable again with no body transferred. Invalidated plus an unreachable origin is still a `502`. See the judgment calls below. |
| §3.3.6 / §7.1 In-flight coherence | An accepted invalidation covers "all currently stored responses" | **Honored, and extended to work already in flight.** A fetch that began before an accepted invalidation can never install itself as fresh afterwards — see "The invalidation fence" below. |
| §3.4 `Cache-Status` | A conformant consumer MUST emit RFC 9211 `Cache-Status` on every response it serves from or through its cache, and it MUST be truthful: never `hit` when satisfying the request required a foreground origin exchange, validation included; a `stale-while-revalidate` answer served from store without waiting MAY be a `hit`, and stale service SHOULD be distinguishable from fresh; the richer RFC 9211 grammar beyond presence and truthfulness is a SHOULD | **Honored.** Emitted on every response through the cache, including bypasses and errors, and checked against an origin request counter by `bhv-14`. A `stale-while-revalidate` answer is `hit` with a negative `ttl` and `detail="stale-while-revalidate"`; the background refresh it schedules is not this request's forward. Locally synthesized errors claim no `fwd` and no `collapsed`. The full cache-name/parameter vocabulary is below. |
| §5.1 Well-known path | `POST /.well-known/radis/invalidate` | **Honored**, and never proxied to the origin. |
| §5.2 Request shape | Intent carried by the `Cache-Group-Invalidation` request header; body ignored and not required | **Honored.** The answer is written from the header block alone, without waiting for a body, and no `100 Continue` ever invites one. A request with an unread body gets `Connection: close`; after the answer the connection discards what the client is still sending, so a client still writing is not reset before it reads the answer (RFC 9112 §9.6). That graceful close has a budget, and it is this edge's connection cleanup, not part of the profile: **at most two seconds** from the answer (one absolute deadline, never extended by a received byte), **at most 1 MiB** of discarded body (the documented front-layer recipes reject larger invalidation bodies outright), and **at most 64 connections** at once — past any of them the connection closes, possibly resetting a client still sending. Nothing is held meanwhile: no cache lock, flight or origin permit. No byte after the body is ever parsed as a request. |
| §5.2.1 `RADIS-Invalidation-Origin` | Required; names the URI origin the groups belong to, normalized (lowercase scheme/host, default port omitted) and compared after the same normalization; no fallback to the request's own origin | **Honored.** Missing, malformed, repeated, or larger than the 1,024-byte operational field limit is `400`, with no fallback — see [URI-origin-scoped groups](#groups-are-uri-origin-scoped). |
| §5.2.2 Authorization is per named origin | `403` on an otherwise well-formed request naming an origin the authenticated principal is not authorized for; nothing applied | **Honored** via `--invalidate-origin`'s allowlist, checked after authentication and after both fields parse, never assumed from how the caller connected. |
| §5.3 Responses | `204` on success, `400` on malformed, `401`/`403` on auth failure, never `204` on failure | **Honored.** `401` for both a missing and an invalid Bearer token, with the RFC 6750 `WWW-Authenticate` challenge distinguishing them. `405` (`Allow: POST`) for other methods. `403` for a well-formed request naming an origin outside the allowlist. |
| §5.3 Authentication precedes parsing | An unauthenticated caller learns nothing about either field's validity | **Honored.** Order is: authenticate → parse `Cache-Group-Invalidation` → parse `RADIS-Invalidation-Origin` → authorize the named origin → apply. |
| §5.4 / §7.4 Authentication is a MUST | No default-open mode; an endpoint that cannot authenticate MUST NOT be exposed | **Honored.** Without `--auth-token` the path answers `404` and logs a warning at startup. Tokens are compared in constant time. |
| §7.1 Invalidation amplification | Prefer graceful revalidation (mark stale, refetch on next access, with request collapsing) over synchronous mass eviction | **Honored.** Invalidation marks entries rather than evicting them; the refetch is collapsed, so invalidating a hot group produces one origin request per *selected representation*, not one per client (§7.1's 2026-08-11 secondary-key clarification). Invalidation is per variant too: extinguishing `article:fr` does not force the English translation to be revalidated. Rate limiting of invalidation traffic itself is **not** implemented — see limitations. |
| §7.2 Origin scoping is a MUST | A group name must never reach another URI origin's stored responses | **Honored structurally.** Cache keys, group-index entries, invalidation fences and fetch tokens carry a normalized URI origin (scheme, authority and normalized default port). The piggybacked binding uses the invalidation request's own URI origin; the out-of-band binding uses the URI origin `RADIS-Invalidation-Origin` names (§5.2.1), never the well-known endpoint request's own origin. Either way an identical group string under another origin is untouched. See [URI-origin-scoped groups](#groups-are-uri-origin-scoped). |
| §7.1 Request eligibility (2026-10-02 amendment) | A consumer may forward `Range`, `If-Range` and credential-bearing requests separately when it cannot establish eligibility for shared reuse; waiting on a fetch does not establish permission to reuse it | **Honored, conservatively.** A request with `Range` or `Authorization` never starts a shared fill. It may wait on one that is already running, as an optimization only, and is then answered after a fresh lookup against what that fill stored — never from the leader's decision. With no fill to wait on it goes alone, so a burst of `N` ranged requests is `N` origin requests in this version. "Credential-bearing" here means carrying `Authorization` — see [the design notes](#design-notes) for `Cookie` and `Proxy-Authorization`. |
| §7.1 Failure recovery (2026-10-02 amendment) | No duplicate acquisition while one is active; after a failed attempt, further attempts only under a bounded recovery policy; a waiter's timeout never creates a concurrent duplicate | **Honored.** One live origin attempt per flight key at a time. A failed attempt (a `5xx`, a transport failure, a truncated body, a failed validation) hands the flight to exactly one waiter. Each request passes through at most three collapse rounds and waits at most `--collapse-wait-ms` in total; a waiter whose rounds are spent gets `stale-if-error` if the origin allowed it, else a local `503`, and one whose wait expires while the attempt is still live gets a local `504` — both `no-store`, neither claiming `collapsed`. The request that received an upstream error is given that error. Three is per request, not per key: during an outage new arrivals keep being given single, serialized attempts. |
| §6 Origin admission (non-normative) | Serve-stale under load, request collapsing, queuing, shedding | **Collapsing implemented** (and normative per §7.1). **Queuing and shedding implemented, opt-in and experimental** — see [Origin admission](#origin-admission-experimental); this is a `radis-edge` capability, not a profile requirement. Serve-stale is still the RFC 5861 windows only, never an overload response. |

## Conditional validation

**A stored representation that needs proof of freshness can be made usable
again by proving it unchanged — without retransmitting its body, and
without weakening any other guarantee.**

Holding bytes that may not be served is only worth it if something can
redeem them. That something is a conditional request: the edge asks the
origin "is this still what you would send me?", and a `304 Not Modified`
answers it for the price of two header blocks.

### The four things that trigger it

| # | Situation | What the edge does |
| --- | --- | --- |
| 1 | **Expired** past every stale window (or `must-revalidate` past `max-age`) | Validate. If the origin fails and a `stale-if-error` window is open, the stored copy is still served. |
| 2 | **Invalidated** (RFC 9875 group invalidation, or RFC 9111 §4.4) | Validate. A `304` that is not outranked by a newer invalidation makes the entry servable again. If validation fails, the bytes are **never** served — see [the failure pair](#failure-side-by-side). |
| 3 | Request `Cache-Control: no-cache`, with a matching stored response — **even a fresh one** | Validate. The client forbade reuse *without successful validation*, which is an instruction to validate, not to refetch. |
| 4 | Response `Cache-Control: no-cache` | Stored, and validated before **every** reuse. |

Validators come from **exactly the selected variant**, and a `304` refreshes
exactly that variant — checked by selector *and* by `Arc` identity, so a
`304` for the French translation cannot stamp its freshness onto the English
one. See [Representations](#representations-vary).

In all four, no validator means no conditional request: an ordinary
unconditional fetch, because the only honest precondition is one built from
bytes this cache actually holds.

### Which validators go out

RFC 9111 §4.3.1, and nothing beyond it:

- stored `ETag` → `If-None-Match` with that entity-tag;
- stored `Last-Modified` → `If-Modified-Since` with that timestamp;
- **both, when both exist.** RFC 9110 §13.1.3 has a recipient ignore
  `If-Modified-Since` in the presence of `If-None-Match`, so the pair costs
  nothing against an origin that understands entity-tags and still gives
  one that only understands timestamps something to work with;
- neither ⇒ an ordinary unconditional fetch. Validators are never
  fabricated.

No `Range`, no `If-Range`, no `206` — see the v0 limitations.

The background `stale-while-revalidate` refresh and the foreground path
share one implementation of all of this ([`src/validation.rs`](src/validation.rs)).
What differs is only orchestration, and deliberately so:

| | background refresh | foreground validation |
| --- | --- | --- |
| Who waits | nobody — the client already has a stale copy | the client, which has nothing else |
| Single flight | `try_lead`: if a flight exists, stand down | leads a flight; the rest of the burst collapses onto it |
| Origin capacity | `try_acquire`: never takes a queue position | `acquire`: queues like any other origin work |
| On failure | keep the stale entry, change nothing | answer the client (stale-if-error, the origin's error, or a `502`) |

### The `304` path, in order

1. The received validators must identify the stored response before any
   metadata is merged ([RFC 9111 §4.3.4](https://www.rfc-editor.org/rfc/rfc9111.html#section-4.3.4)).
   Strong ETags require a strong match; weak ETags allow weak comparison.
   `Last-Modified` is conservatively treated as weak: the edge has no extra
   assurance that it shares a clock with `Date`. Missing, malformed or
   mismatching validators cannot renew a validator-bearing entry. The
   foreground path takes one unconditional full response on a mismatch;
   another `304` then fails with `502`, without looping. A background mismatch
   leaves freshness unchanged. Cache mutation also checks the exact stored
   response identity, so late validation cannot update a replacement.
2. Permitted metadata is merged (RFC 9111 §4.3.4): the `304`'s fields win,
   the stored block keeps the rest, and hop-by-hop fields, `Age` and
   `Content-Length` are dropped from the incoming block. An incoming
   `Cache-Status` replaces its stored value; the edge appends its own
   handling information on replay.
3. The **merged** headers go through the ordinary storage policy —
   `Cache-Groups` re-read and failed closed on, `Vary` re-read, RFC 9213
   precedence applied. A resource that has become unstorable is dropped
   rather than refreshed; a `Vary` that has *changed* is a different case
   with its own answer, see
   [A `304` that changes the schema](#a-304-that-changes-the-schema).
4. The invalidation fence runs. See below.
5. The stored entry is refreshed: new metadata, same body, invalidated flag
   cleared. Received Age plus elapsed origin-exchange time is retained; a 304
   does not grant a fresh lifetime starting from zero. Full replacements also
   count the time spent receiving and buffering the body.
6. The retained body goes downstream as an ordinary `200`. The client never
   sees the `304`; it did not ask a conditional question.
7. `Cache-Status` says what happened, forward and all.

### The fence outranks the `304`

```
t0  a validation for R begins          (fetch token captures generation g)
t2  an invalidation naming R's group is accepted   (generation → g+1)
t3  the origin's 304 arrives
```

That `304` answers a question asked **before** the invalidation, so it MUST
NOT make anything servable — spec §3.3.6 rule 6, in as many words. The
store refuses it, exactly as it refuses one from a background refresh, and
the request falls through to an ordinary unconditional fetch begun *after*
the invalidation. That fetch may legitimately be fresh; the outranked `304`
never was.

### A `200` is a new selected representation

A replacement uses the same storage policy as the proxied path:
`Cache-Groups` parsing and its fail-closed rule, RFC 9213 precedence,
`--max-body-bytes`, the invalidation fence and truthful `Cache-Status`.

Storable foreground validation replacements are buffered up to `--max-body-bytes`,
committed under the invalidation fence, and their flight and origin permit are
released before downstream replay. This increases time to first byte for those
replacements, while preventing a slow validation client from pinning completed
origin work. Cold/discovery fills and Vary misses use the proxied streaming
path, even when their response is storable and below the body limit. A stored
variant can use the edge-owned exchange even without validators: for an eligible
stale-if-error refresh, or when an otherwise eligible request carries
`Cache-Control: no-cache` and selects that variant. The owned exchange buffers
a storable, within-limit replacement before replay; other validator-less fills
use the proxied streaming path.
Nonstorable and over-limit responses also
stream. A slow client can retain a flight and permit on these paths: followers
can reach their collapse deadline and unrelated requests can reach their
admission deadline without any overlapping fetch for the collapsed key.
Test front-layer response buffering and client deadlines against your object
sizes and concurrency; a deadline bounds exposure but does not guarantee a
successful follower response. See DEPLOYMENT.md. Downstream errors,
local cancellation, admission deferral and schema reselection do not establish an
origin failure for stale-if-error. Cross-kind flight wakeups reselect rather than
inherit another representation's failure or uncacheability.

### Failure, side by side

The two cases below differ by one thing and have opposite required answers.
Confusing them would be a serious regression, so the tests that pin them
sit next to each other in
[`tests/validation.rs`](tests/validation.rs) (`ordinary_staleness_and_invalidation_fail_in_opposite_directions`).

| Stored entry | Validation fails | Result |
| --- | --- | --- |
| Merely expired, inside `stale-if-error` | origin `5xx` or unreachable | the stored copy **is** served, `detail="stale-if-error"` |
| Invalidated | origin `5xx` or unreachable | the stored copy is **never** served: the origin's error is forwarded, or a `502` with `detail="invalidated"` |

### Client-supplied conditionals

**The boundary this edge chose: a request carrying its own precondition is
forwarded as-is, and is not answered from store.**

If a request arrives with `If-None-Match`, `If-Modified-Since`, `If-Match`,
`If-Unmodified-Since` or `If-Range`, the edge adds no validators of its own
and serves nothing from its store. The request goes to the origin
unchanged, and whatever the origin says — including a `304` — is what the
client gets (`fwd=request`).

This is the smallest safe scope rather than full RFC 9111 §4.3.2 handling,
and the reasoning is that the two failure modes on the other side of the
line are both bad: overwriting the client's validators with the cache's own
answers a different question than the one asked, and answering a
client-expected `304` with a stored `200` is a worse one — a client that
already holds the representation gets the whole body back. Evaluating the
client's preconditions against the stored entry *properly* is real work
(entity-tag comparison, weak/strong rules, `If-Range` interaction with
`Range` this edge does not implement), and doing it half-way is worse than
forwarding. Full §4.3.2 handling is future work.

### `no-cache` is not `no-store`, and not `must-revalidate`

Three directives that are easy to blur, kept distinct in the code
([`policy::StorePlan`](src/policy.rs), [`cache::classify`](src/cache.rs))
and worth being explicit about:

| Directive | May the cache store it? | May it be reused? |
| --- | --- | --- |
| `no-store` | **No.** Nothing is held. | n/a |
| `no-cache` | Yes. | **Never without a successful validation first** — including while it is still within its freshness lifetime, and with no stale window to fall back on. |
| `must-revalidate` | Yes. | Freely until `max-age` elapses; after that, only after successful validation (no `stale-while-revalidate`, no `stale-if-error`). |

`no-cache` used to be a storage bypass here (`detail="no-cache"`), which
was the honest reaction when nothing could validate. Now that something
can, the response is stored: RFC 9111 §5.2.2.4 restricts *reuse*, and
storing is what turns each subsequent request into a `304` instead of a
full transfer. A `no-cache` response with no freshness lifetime at all is
still stored, because a lifetime would have nothing to license.

## Representations: `Vary`

**One resource, several representations; the right one selected by standard
HTTP semantics, and never the wrong one — under concurrency, invalidation,
validation, eviction, or a change to what a representation even is.**

The cache key has two halves, and it is worth being precise about which
does what:

| | What it is | What it identifies |
| --- | --- | --- |
| **Primary key** | method + normalized URI origin + path-and-query ([`key`](src/key.rs)) | a **resource** |
| **Secondary selection** | the normalized `Vary` field-name set, plus the request's recorded values for those fields ([`vary`](src/vary.rs)) | a **representation** of it |

So the store is `primary key -> family`, and a family is one `Vary` schema
plus the variants stored under it.

### One schema per family

All variants of one resource share one normalized `Vary` set.
Heterogeneous per-variant schemas are forbidden, and not for tidiness: with
variant A declaring `Vary: Accept-Language` and variant B declaring
`Vary: Accept-Encoding`, an arriving request has no single well-defined
selector, so there is no coherent identity to collapse concurrent fetches
on *before* the origin has answered. One schema per family is what makes
"the flight for this representation" a thing that exists.

A full response whose normalized `Vary` field-name set differs from its
family's is therefore a **schema transition**: the old variants are
removed, the new schema installed, and the response stored as the first
variant under it. Absence of `Vary` is a real schema, not a missing one, so
`None -> Accept-Language` and `Accept-Language -> None` are ordinary
transitions and go through exactly the same code — there is no special case
around the fence for them.

Field-name **order** does not create a schema: `Vary: Accept, Accept-Language`
and `Vary: Accept-Language, Accept` are the same thing, normalized to a
lowercased, deduplicated, sorted set. Repeated `Vary` lines are combined
first (RFC 9110 §5.3).

### The two fences, and why they are two

```
content changes    →  invalidation generation  →  no older fetch can become fresh
identity changes   →  family schema epoch      →  no older fetch can redefine a representation
```

They are deliberately separate counters. The invalidation generation
protects **content authority**; the schema epoch protects
**representation-identity authority**. Reusing one for both would conflate
two independent claims: an invalidation would silently license a schema
revert, and a schema transition would silently license stale content.

The race the epoch exists for:

```
t0  fetch A begins under schema S1   (captures epoch e)
t1  fetch B begins under schema S1   (captures epoch e)
t2  A returns declaring S2           — the family transitions, epoch → e'
t3  B returns declaring S1           — B must NOT revert the family
```

B is not wrong about anything except *when it looked*. Its client is still
served its response; what B may not do is redefine the resource's
representations on the strength of an observation A has already superseded.
Every fetch captures the epoch it began under, and the store refuses a
schema change from a fetch whose epoch has moved on — under the same lock
that would have performed the transition, so there is no window between the
check and the mutation. `tests/vary.rs`'s
`an_older_fetch_cannot_revert_a_schema_a_later_one_installed` stages exactly
that sequence with a gated origin, and it fails if the check is removed.

The invalidation fence generalizes to variants rather than families. An
incoming variant is fenced when, after its fetch began, **one of its
declared groups** was invalidated, **or its primary key** was, **or the
matching existing variant it replaces** was — that last one, per variant, is
what catches a response whose `Cache-Groups` set changed entirely. Broad
family-wide fencing would have been simpler and wrong: it would turn "the
French translation changed" into "revalidate every language". The one place
it *is* family-wide is a schema transition, where every variant of the
outgoing family is being replaced at once and any of their marks counts —
the conservative direction, so a transition cannot launder an invalidation.

### Selectors are opaque, and generic

The cache does not understand the fields it selects on. It records and
compares:

- **absent ≠ present-but-empty.** A request with no `Accept-Language` and one
  with `Accept-Language:` select different representations. An origin is
  entitled to treat them differently, so a cache that folded them together
  would serve one of them the other's bytes.
- **repeated request lines are preserved, in order.** Two `X-Thing` lines are
  not one folded line, and the reverse order is a different selector.
- **byte comparison**, after one consistent OWS trim. No q-value parsing, no
  case folding, no reordering: `gzip, br` and `br, gzip` are different
  selectors even though almost any origin would answer them identically.

The trade is one-directional and deliberate: a conservative **false miss**
costs an origin request; a **false hit** serves one client the
representation negotiated for another. Only the second is a bug. Any field
works — `Origin`, `User-Agent`, `Sec-CH-UA`, `X-Site-Version`, whatever an
application invents; `tests/vary.rs` proves it with `X-Radis-Test-Variant`,
a field this cache could not possibly have semantics for.

### The sensitive-selector denylist

A **denylist**, not an allowlist. A denied selector means the response
reaches the client and **nothing is stored** — the field is never quietly
dropped from the schema, because a schema that omits a field the origin
varies on is precisely how one user is served another's representation, and
it would be silent.

| Refused | Why |
| --- | --- |
| `Cookie` | Privacy and cardinality. A cookie jar is per user; keying on it turns a shared cache into a per-user store that never hits, and one mistake in the comparison leaks a session's representation. |
| `Authorization` | Security. RFC 9111 §3.5 already restricts what a shared cache may store for an authorized request; making the credential part of the cache key invites storing per-credential representations. |
| `Proxy-Authorization` | Same, and hop-by-hop besides. |
| every hop-by-hop field | They describe *this connection*, not the representation (RFC 9110 §7.6.1). A selector built from them is meaningless across hops and unstable within one. |

`Vary: *` is never stored either (RFC 9110 §12.5.5: the response is not
reusable for any other request), and a `Vary` naming something that is not a
valid field name is refused rather than partially recovered. All four cases
pass the response through to the client untouched — including the `Vary`
field itself, so a downstream cache that *can* honour it still sees it — and
say which rule declined:
`detail="vary-asterisk"`, `detail="vary-denied"`, `detail="vary-malformed"`.

### Bounds

Three of them, applied in this order.

`--max-variants-per-key` (default 8) bounds one family, and is applied
first: a resource that varies on a high-cardinality field would otherwise
evict every *other* resource's representations before it evicted any of its
own. When a family is full the least recently used variant inside it is
evicted, deterministically; the arriving response is served either way, and
so is every request whose representation the cap has evicted — it just costs
an origin fetch.

`--max-entries` counts **stored responses**, not resources. One URI with
five variants is five entries, in `Cache::len()` and in the status
endpoint's `entries` gauge alike. A cache that counted families would report
`2` while holding six responses inside a bound the operator believed was
being enforced;
`tests/vary.rs::max_entries_counts_stored_responses_not_resources` fails
against exactly that implementation.

`--max-cache-bytes` (default 256 MiB) bounds the store in **bytes**, and it
is there because an entry count is not a memory envelope. With the other
two defaults, 10,000 entries × 8 MiB per body is 80 GiB of entirely legal
response bodies before headers, keys, selectors and indexes are counted: an
origin can fill process memory without ever breaking a rule. This is the
bound to size against your process memory limit —
[DEPLOYMENT.md §4](DEPLOYMENT.md#4-cache-sizing-in-bytes) has the
procedure.

#### What a variant is charged

| Charged | How |
| --- | --- |
| the stored body | exact length (zero for a `HEAD` entry) |
| the owned response header block | name + value bytes per field, plus 128 B of per-field structure |
| the primary key | its length, charged to *every* variant of the family |
| the selector values | value bytes plus per-field and per-value structure |
| group names | 3× the name plus 96 B — a group name is owned by the stored response, by its family's claim set, and by the global index |
| fixed structure | 512 B for the `StoredResponse`, its `Arc`, the variant, the LRU index node and the map slots |

Every term over-counts on purpose. An `Arc<str>` key is one allocation
shared by a whole family and is charged per variant; a group claimed by four
variants is charged four times; a standard `HeaderName` allocates nothing at
all and is still charged its text. Sharing therefore always makes the real
footprint *smaller* than the number being enforced, never larger.

It does **not** cover allocator slack and resident pages retained after an
eviction (that is a process memory limit's job — see
[DEPLOYMENT.md §2](DEPLOYMENT.md#2-process-memory-limit-restart-and-alert-policy)),
the spare capacity of the global index tables, or anything outside the
store: connection buffers, bodies still being read, parked collapse
waiters. The `cache` module docs state the same list; a budget that implies
more than it delivers is worse than none.

A response charged more than the **entire** budget is served to its client
and never stored, reported with the same `detail="too-large"` the
`--max-body-bytes` cap uses. It evicts nothing on its way to not fitting:
emptying the cache for one response that would immediately fill it is not a
trade to make silently.

#### One eviction operation

Eviction is still true LRU and still exact, but over **variants** rather
than resources: the `BTreeMap<tick, …>` ordering index spans every family,
and all three bounds pop from it or from the family's own least-recently-used
entry. Byte-driven eviction is emphatically *not* a second bookkeeping path
— it is the same `Inner::trim` loop over the same `evict_global_lru`, in the
same critical section as the store that triggered it, under the same mutex
that makes the fences atomic.

Whichever bound fires, the surgery is one function, and it has to leave six
things true — family membership, the global count, the **accounted byte
total**, the LRU ordering, the group index (a group stays claimed while
*any* variant still declares it), and family emptiness (the last variant
leaving removes the family outright, so no empty shell and no dangling group
reference survive). Those six are asserted by `Cache::check_invariants`,
which every store, eviction and removal unit test calls; the byte assertion
is the strong form — each variant's recorded charge must equal what
recomputing its contents costs, and the sum must equal the tracked total.

Because eviction and the fences share one lock, byte pressure cannot launder
either of them, and that is tested rather than argued:
`byte_eviction_cannot_launder_a_fenced_fetch_into_a_fresh_one`,
`byte_eviction_cannot_launder_a_key_fence_either` and
`byte_eviction_does_not_rewind_the_schema_epoch`.

### Groups are URI-origin scoped

Cache keys use method + normalized URI origin + path-and-query. The group
index and invalidation fences use `(URI origin, group name)`, where URI
origin is scheme, host, and normalized port (RFC 9110 §4.3.1). Thus
`http://a.example/x` and `http://b.example/x` may both declare `article:1`
without sharing membership or fence state. A piggybacked event is scoped by
the unsafe request's URI origin, exactly as before. An out-of-band event is
scoped by the `RADIS-Invalidation-Origin` request field the caller sends,
**not** by the well-known endpoint request's own URI origin (spec §5.2.1) —
that field is the only thing the event trusts for its own scope, because a
fan-out relay between the producer and this edge addresses this edge at its
*own* authority, never the application's. `RADIS-Invalidation-Origin` is
missing or malformed → `400`, with no fallback to the request's own origin;
guessing one is exactly how the failure this field exists to fix becomes
silent again. The same-origin members are marked; every other origin remains
untouched, including in-flight fills.

Naming the origin removes an accident the old, request-origin-scoped rule
used to rely on: a caller could previously only ever affect the origin it
had managed to address, so authentication alone was enough. Now that the
caller names its own scope, `--invalidate-origin` is the authorization
boundary that accident used to provide implicitly (spec §5.2.2) — the
allowlist is **required** whenever `--auth-token` is set, and a request
naming an origin outside it gets `403` with nothing applied. This is a
per-process allowlist, not per-tenant: the v0 command line exposes one
`--auth-token` and one `--invalidate-origin` list for the whole process, so
any caller holding the token can invalidate for any origin on that list.
Mutually distrusting tenants still need a dedicated edge process/token per
tenant, or a narrower allowlist per credential at the front layer — origin
scoping plus the allowlist together bound what an accepted event can touch
to the origins the operator explicitly named; they do not add per-tenant
identity beyond that.

### `fwd=vary-miss`

RFC 9211 has a token for "the cache holds this resource but not this
representation", and it is not `miss`:

| | |
| --- | --- |
| `fwd=miss` | nothing is stored for this primary key at all |
| `fwd=vary-miss` | a family exists, and no stored variant matches this request's selecting fields |

The distinction is operationally load-bearing. A wall of `vary-miss` means
the schema is too fine — an origin varying on something high-cardinality —
which is a completely different problem from a wall of `miss`, and the two
have opposite fixes.

### Collapsing: cold discovery, then warm variants

A flight is a promise about one **origin computation**, so it is keyed by
whatever identifies that computation — which is two different things
depending on what the cache knows:

- **cold discovery.** Nothing is stored, so the schema is unknown and no
  request can compute a selector yet. A hundred simultaneous arrivals
  collapse on the **primary key**: one discovery fetch, whose full response
  reveals the schema. Waiters then re-run selection: those the discovered
  representation answers are served, and the rest enter variant-specific
  flights (still within the same three collapse rounds and the same total
  `--collapse-wait-ms` per request).
- **warm variants.** The schema is known, so every request has a selector and
  the flight is per selected representation. A hundred requests for one
  selector are one origin request; two selectors are two legitimate origin
  computations and may run concurrently, subject to the origin gate.

The flight key is a typed value, never a base key joined to header bytes
with a delimiter. Header values can contain almost anything, and a
delimiter-joined key is one crafted request away from two representations
sharing a flight — a wrong-body bug, not a performance one. None of this is
wire protocol; it is an internal key type.

### `stale-while-revalidate` and `stale-if-error`, per representation

Both are per selected representation, and structurally so rather than by
convention.

A background refresh's job carries the variant's own selector: it leads
*that* variant's flight, the only entry it can refresh or replace is the one
that selector names, and the conditional request it sends **rebuilds the
selecting fields from the selector** so the origin is asked about the
representation the cache actually holds. (Sending an unadorned request
instead would ask for whichever representation the origin defaults to, and
then store the answer as this one — the exact bug the selector exists to
prevent.) A stale English copy therefore refreshes English; there is no code
path by which its success or its failure reaches French.

`stale-if-error` is the same, from the other end: the stale candidate is
whatever the *selector-matched* lookup returned, so a failing refresh of one
representation cannot be answered with a sibling's bytes — a request whose
selector matches nothing has no stale candidate at all, however many
siblings sit next to it, and gets the origin's error.

### A `304` that changes the schema

The awkward case, and the one with no obvious answer: the origin certifies
the stored bytes **and**, in the same answer, declares a different `Vary`.
The merge cannot be applied — there is no body to store under the new
schema, and keeping the old schema would leave the cache selecting on fields
the origin no longer varies on.

The cache atomically retires the exact observed obsolete family and records
its new schema authority while older fetches can still finish. Subsequent
reads cannot select the old family, including while a full fetch is pending.
A late `304` cannot retire a newer replacement.

In the foreground, this signal is settled by **one** bounded unconditional
full fetch — never a loop. In the background, the refresh stops after retiring
the family; the next read fetches a new representation. Four things about the
foreground second exchange are deliberate:

| | |
| --- | --- |
| **Flight leadership is kept** | the followers collapsed behind this request stay collapsed; releasing them to discover the new schema themselves would turn one transition into a burst of them |
| **The admission permit is kept** | same logical request, still doing origin work it was already admitted for; it does not queue behind itself |
| **A new invalidation `Fetch` token is taken** | immediately before the second request leaves. This is new work with later authority, and an invalidation accepted during the conditional exchange must fence it; reusing the first token would date the response to before a change it actually happened after |
| **Both exchanges are counted** | `origin_requests` says two, because two happened |

The second exchange's `200` establishes the new family, through the ordinary
epoch check. The response reports `detail="vary-schema-change"` and the
`fwd-status` of the exchange that produced the body, so one request costing
two origin exchanges is visible rather than mysterious.

A **`200`** that changes the schema is the simpler half: under the cache
lock, if the epoch has not been superseded the old variants are flushed, the
new spec installed, and the response stored as the first variant under it;
if it has been superseded, this older fetch does not get to flip it back —
its client is served, and nothing is stored.

## `Cache-Status` vocabulary

RFC 9211, appended (this cache is closest to the user agent, so its member
goes last). Everything below is set from an observed fact:

| Value | Means |
| --- | --- |
| `radis-edge; hit; ttl=599` | Served from store, 599 s of freshness left. |
| `radis-edge; hit; ttl=-12; detail="stale-while-revalidate"` | Served stale; a background refresh was triggered. |
| `radis-edge; fwd=miss; fwd-status=200` | Forwarded. Streamed headers do not predict whether later storage succeeds. |
| `radis-edge; fwd=miss; fwd-status=200; stored` | Storage already completed before this header, as on an admitted proxied HEAD response. |
| `radis-edge; fwd=miss; fwd-status=200; detail="no-store"` | Forwarded and deliberately not stored. The `detail` is the reason: `no-store`, `private`, `set-cookie`, `authorization`, `no-freshness`, `status`, `too-large`, `malformed-cache-groups`, `request-no-store`, or `mistyped-no-store` / `mistyped-no-cache` / `mistyped-private` / `mistyped-must-revalidate` / `mistyped-proxy-revalidate` for a targeted restriction this edge could not read (the §3.2 row). `too-large` covers both size bounds: over `--max-body-bytes`, or charged more than `--max-cache-bytes` allows the whole store. |
| `radis-edge; fwd=vary-miss; fwd-status=200` | This resource *is* held — just not this representation. See [`fwd=vary-miss`](#fwdvary-miss). |
| `radis-edge; fwd=miss; fwd-status=200; detail="vary-denied"` | The response's `Vary` nominates a field this cache will not select on, so nothing was stored. `vary-asterisk` (`Vary: *`) and `vary-malformed` (not a field name) are the other two. The field is passed through to the client untouched in all three. |
| `radis-edge; fwd=stale; fwd-status=200; detail="vary-schema-change"` | A `304` certified the stored bytes *and* declared a different `Vary`. One unconditional fetch settled the new schema; both origin exchanges are counted. |
| `radis-edge; fwd=miss; collapsed; ttl=59` | This request did not go to the origin: it was collapsed onto another request's fetch and served the result. |
| `radis-edge; fwd=stale; fwd-status=304; ttl=60` | The stored copy could not be used as it stood, the origin certified it unchanged, and its **body** was served from store with its **freshness** from the origin. Never `hit`: an origin request happened. |
| `radis-edge; fwd=request; fwd-status=304` | The same, for an entry that was perfectly fresh until the request's own `no-cache` refused to reuse it unvalidated. `fwd=request`, not `fwd=stale`: the entry was never stale, and saying so would be a lie about it. |
| `radis-edge; fwd=stale; fwd-status=200` | The validation came back with a new representation. Later storage remains subject to admission and the fences. |
| `radis-edge; fwd=stale; fwd-status=503; ttl=-40; detail="stale-if-error"` | Forwarded because the copy was stale, the origin failed, the stored copy was served instead. |
| `radis-edge; fwd=stale; detail="invalidated"` | On a `502`: the edge holds bytes for this key, they are invalidated, and the origin could not be reached to revalidate them. Failing closed, and saying so. |
| `radis-edge; fwd=method` | Not a `GET`/`HEAD`: never served from store. |
| `radis-edge; fwd=request` | The request said `no-cache`/`no-store`. |
| `radis-edge; detail="collapse-timeout"` | On a `504`: this request's total `--collapse-wait-ms` ran out while the fetch it joined was *still running*. It did not forward — doing so would be a second concurrent origin request for one key — so it names no `fwd`, and no `collapsed`, which RFC 9211 §2.6 reserves for a response that was successfully reused. `no-store`. |
| `radis-edge; detail="collapse-recovery-exhausted"` | On a `503`: every attempt this request waited on failed and its three rounds are spent, with nothing the origin allowed the edge to serve instead. A local recovery-policy answer, `no-store`, distinguishable from an upstream `503` (which carries `fwd` and `fwd-status`). |
| `radis-edge; ttl=-40; detail="stale-if-error"` | The same situation, but the origin allowed `stale-if-error`: the stored copy, served without this request going forward and without being the result of the attempts it waited on — so neither `fwd` nor `collapsed`. |
| `radis-edge; detail="origin-admission-full"` | On a `503`: origin admission is enabled, the queue was full, and this request was answered locally. No `fwd`, because nothing was forwarded. |
| `radis-edge; detail="origin-admission-timeout"` | On a `503`: the same, after waiting out `--origin-queue-wait-ms`. |

The diagnostic has these limits:

- `stored` appears only after storage has completed. A known Content-Length
  and an affordable body do not rule out a later schema change or interrupted
  transfer. Streamed GET responses omit the optional parameter; a subsequent
  cache hit or the status endpoint can establish what was retained.
- A request that waited on another fetch and then had to forward anyway
  reports a plain `fwd=miss`, not `collapsed`: it did make a new request.
- `ttl` is rounded **down**, so a copy that expired 0.6 s ago reports `-1`,
  never `0`. Values outside the Structured Fields integer range are omitted.
- A successful validation is never reported as `hit`, however much of the
  response came out of the store. RFC 9211 has `hit` mean the response was
  obtained from cache *without a forward*, and one happened. There is also
  no `stored` on a `304`: RFC 9211 defines `stored` as "the response was
  stored by this cache", and refreshing an entry's metadata is not that.
  Omitting it says less than the truth; claiming it would say something
  else entirely.

## Status endpoint

```sh
curl -s http://127.0.0.1:8080/.well-known/radis/status
```

```json
{"origin_requests":10,"cache_hits":205,"collapsed":4,"stale_served":0,"entries":4,"invalidations":3}
```

The shape is a fixed contract with the demo tooling — field names, order,
and the absence of whitespace are asserted byte-for-byte by the test suite.

| Field | Counts |
| --- | --- |
| `origin_requests` | Requests actually written to the origin, including background revalidations and connection retries. |
| `cache_hits` | Responses answered from store: fresh, stale, collapsed, or a body reused after a successful validation. (The last kind also increments `origin_requests` — one exchange happened, and it was a cheap one.) |
| `collapsed` | Requests that waited on another request's origin fetch instead of making their own. A subset of `cache_hits`. |
| `stale_served` | Responses served past their freshness lifetime, under `stale-while-revalidate` or `stale-if-error`. |
| `entries` | Stored responses right now (a gauge, including invalidated ones). |
| `invalidations` | (event, group) pairs applied: one invalidation naming three groups increments this by **three**. |

## Invalidation, both ways

**Piggybacked** (RFC 9875): the mutating request goes through the edge, and
the origin's response names the groups.

```sh
curl -i -X POST --data 'new text' http://127.0.0.1:8080/article/1/edit
# origin responds with:
#   Cache-Control: no-store
#   Cache-Group-Invalidation: "article:1", "articles:index"
# -> every stored response in either group must now be revalidated before
#    it can be served again
```

**Out of band** (delivery profile §5): the mutation never touched the edge —
a cron job, an admin tool talking straight to the origin, a webhook. Every
request MUST also carry `RADIS-Invalidation-Origin`, naming the URI origin
the groups belong to (§5.2.1) — started here with
`--invalidate-origin http://127.0.0.1:8080` alongside `--auth-token`:

```sh
curl -i -X POST \
  -H 'Authorization: Bearer demo-secret' \
  -H 'Cache-Group-Invalidation: "article:2", "articles:index"' \
  -H 'RADIS-Invalidation-Origin: "http://127.0.0.1:8080"' \
  http://127.0.0.1:8080/.well-known/radis/invalidate
# HTTP/1.1 204 No Content
```

Failure modes, per §5.3:

```sh
# no credential
curl -i -X POST -H 'Cache-Group-Invalidation: "a"' …/invalidate
# HTTP/1.1 401 Unauthorized
# www-authenticate: Bearer

# wrong credential
curl -i -X POST -H 'Authorization: Bearer wrong' -H 'Cache-Group-Invalidation: "a"' …/invalidate
# HTTP/1.1 401 Unauthorized
# www-authenticate: Bearer error="invalid_token"

# malformed field (bare token is not an sf-string)
curl -i -X POST -H 'Authorization: Bearer demo-secret' -H 'Cache-Group-Invalidation: article:2' \
  -H 'RADIS-Invalidation-Origin: "http://127.0.0.1:8080"' …/invalidate
# HTTP/1.1 400 Bad Request

# missing RADIS-Invalidation-Origin — no fallback to the request's own origin (§5.2.1)
curl -i -X POST -H 'Authorization: Bearer demo-secret' -H 'Cache-Group-Invalidation: "a"' …/invalidate
# HTTP/1.1 400 Bad Request

# an origin outside --invalidate-origin's allowlist (§5.2.2)
curl -i -X POST -H 'Authorization: Bearer demo-secret' -H 'Cache-Group-Invalidation: "a"' \
  -H 'RADIS-Invalidation-Origin: "https://not-allowed.example"' …/invalidate
# HTTP/1.1 403 Forbidden
```

Authentication is checked **before** either field is parsed, so an
unauthenticated caller learns nothing about whether its payload would have
been accepted. Authorizing the named origin necessarily comes after both
fields parse — there is nothing to authorize before then — so the full
order is: authenticate → parse `Cache-Group-Invalidation` → parse
`RADIS-Invalidation-Origin` → authorize the named origin → apply.

## Origin admission (experimental)

> **Not part of the RADIS Consumer Profile 0.1.** This is a `radis-edge`
> capability, off by default, with no header syntax, no conformance vectors
> and no interoperability claim. The canonical behavioral suite neither
> requires nor exercises it, and the reference edge that
> self-test runs is started **without** these flags. Spec §6 keeps queuing
> and shedding explicitly non-normative; only single-flight collapsing was
> promoted (§7.1). Nothing here changes that.

**The invariant: arbitrary cold-key demand cannot exceed the origin's
configured concurrency budget.**

Request collapsing bounds a stampede on *one* key to one origin request —
10 000 requests for one key, one fetch. It says nothing about 10 000
requests for 10 000 *different* keys: each is a legitimate, distinct,
uncollapsible cold miss, and an edge with no budget hands all 10 000 to the
origin at once. Collapsing protects the origin from repetition; admission
protects it from breadth.

Enable it with `--origin-max-inflight`. Absent that flag the gate is never
consulted and the edge behaves exactly as it did before the feature
existed.

```sh
cargo run -p radis-edge -- \
  --origin 127.0.0.1:3000 \
  --origin-max-inflight 32 \
  --origin-max-queued 320 \
  --origin-queue-wait-ms 2000
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `--origin-max-inflight <n>` | *unset ⇒ disabled* | Requests that may be performing origin I/O at once. |
| `--origin-max-queued <n>` | `10 × max-inflight` | Waiting positions in front of the gate. One order of magnitude more waiters than workers: enough to absorb an ordinary burst, small enough that the tail of the queue still has a realistic chance of being served before the deadline. |
| `--origin-queue-wait-ms <ms>` | `2000` | How long a request may wait for capacity. Two seconds of standing in a local queue is already a poor experience; past that, saying so is more honest than stalling further. |

Zero is not a usable value for any of the three and fails validation at
startup. The two queue options **without** `--origin-max-inflight` are a
startup error, not a warning: silently ignoring a queue size an operator
deliberately set would mean their edge is not doing the thing they
configured, and finding that out under load is the worst possible moment.
A startup error costs one restart.

### The decision ladder

```
cache lookup (primary key, then Vary selection)
  → stale decision → per-representation collapse → origin admission → origin
```

The order is load-bearing in both directions.

- **Admission is entered after collapsing, never before.** 10 000
  simultaneous arrivals for one cold key cost **one** admission contender
  and 9 999 collapsed waiters — not 10 000 queue positions. An edge that
  admitted first would shed a burst it was perfectly capable of serving
  with a single origin request. (`tests/origin_admission.rs` sends 100
  requests for one key into a saturated edge whose queue holds 8; all 100
  succeed, and the origin sees one request.)
- **Admission is entered before every request that actually performs origin
  work**: cold `GET`/`HEAD` flight leaders, expired and foreground
  revalidation fetches, `no-cache`/`no-store` request forwards, and
  `POST`/`PUT`/`PATCH`/`DELETE` and every other forwarded method. Cache
  hits and the two `/.well-known/radis/*` endpoints never touch the gate:
  they perform no origin work, and a saturated budget must not stop the
  edge answering out of its own store.
- **The flight leader keeps its leadership while it queues.** Its followers
  stay collapsed behind it rather than being released onto the origin, and
  the collapse-timeout fix below makes sure they cannot escape it either.

### Permit lifetime

A permit bounds admitted origin work. It remains held until the edge observes
completion or abandons the exchange. In the proxied streaming path, downstream
backpressure can delay that observation after the origin has finished sending.

| Phase | What happens to the permit |
| --- | --- |
| `request_filter`, after the collapse decision | Acquired. One per *logical* request. |
| `upstream_peer` / `upstream_request_filter` | Nothing — including on a pingora connection retry, which reuses the permit already in the request context rather than stacking a second. |
| `upstream_response_filter` (headers) | **Not** released. The body is still coming, and the origin is still working. |
| `response_body_filter`, `end_of_stream` | Released when the proxy processes the final body event. A stalled downstream can delay this event and retain the permit. |
| `logging` | Backstop release, so a `HEAD`, an upstream reset or a client that hung up mid-body cannot leak capacity. |
| drop of the request context | RAII backstop behind the backstop. |

Holding a permit slightly too long costs throughput. Releasing it early
costs the invariant — budget+1 requests actually at the origin — so every
choice above errs the same way.

### When the budget is spent

Both outcomes are **local**: the origin is not contacted, so no `fwd` value
is claimed for either. Inventing one would be a lie about a request the
origin never saw.

| Situation | Response |
| --- | --- |
| Queue full | `503`, `Cache-Control: no-store`, `Retry-After: 1`, `Cache-Status: radis-edge; detail="origin-admission-full"` |
| Queue wait exceeded | `503`, `Cache-Control: no-store`, `Retry-After: 1`, `Cache-Status: radis-edge; detail="origin-admission-timeout"` |

Those two tokens are the entire admission vocabulary. There is no overload
page, no token bucket, no fairness class, no priority, no per-route budget
and nothing distributed.

**Shedding does not broaden stale serving.** An admission rejection is an
edge decision, not an origin error: it does not arm `stale-if-error`, it
does not make an invalidated entry servable, and there is no
serve-stale-under-overload mode. `stale-while-revalidate` and
`stale-if-error` remain exactly the RFC 5861 windows the origin declared.

### Background refresh

A `stale-while-revalidate` refresh runs on its own connector, so it must
consume the same budget — it is a real origin request. But it **try-acquires
only, and never takes a queue position**: those belong to clients that have
nothing to be served, and the refresh already has a perfectly good stale
representation. When no capacity is free the refresh is abandoned before it
starts, the stale entry is left exactly as it was, and its single-flight
guard is released so a later stale hit can try again. Foreground
revalidation of an entry that cannot be served (an invalidated one, say) is
foreground work and queues like anything else.

### The collapse-timeout fix

`--collapse-wait-ms` used to end in a forward: a waiter that ran out of
patience went to the origin on its own behalf. That was a bug in a
normative guarantee. The fetch it joined is *still running* when the wait
expires — `wait` returns only when the leader's guard drops — so forwarding
produced **two concurrent origin requests for one key**, which delivery
profile §7.1 makes a MUST not to do. A slow origin was all it took.

A collapsed waiter that times out is now answered locally:

```
HTTP/1.1 504 Gateway Timeout
cache-control: no-store
cache-status: radis-edge; detail="collapse-timeout"
```

`504` rather than `503` because an upstream request genuinely is in
progress and did not answer in time. The diagnostic claims neither a
forward this request never made nor `collapsed`: RFC 9211 §2.6 ties
`collapsed` to a response that was successfully reused, and this request
received none (an earlier version reported `fwd=miss; collapsed` here; the
owner's 2 October 2026 decision withdrew it). The deadline is one total
across every round the request waits through. Making the wait
infinite instead would also have preserved at-most-one-origin, but it would
have moved the bound on a client's wait out of the operator's hands and
into whatever the leader's own I/O happens to do — a worse trade for a
reference implementation whose timeouts should be legible. Nothing stale is
served here either: the origin has not failed, it is merely slow, and
`stale-if-error` is not a synonym for "we gave up".

If `--origin-queue-wait-ms` is not shorter than `--collapse-wait-ms`, the
edge warns at startup: a leader can then still be queued for capacity when
the requests collapsed behind it run out of patience, and those get the
`504` above.

### Counters

`admitted`, `queued`, `shed-full`, `shed-timeout` and `refresh-deferred`
are tracked internally for logs and tests. They are deliberately **not** in
`/.well-known/radis/status`: that document's shape is a fixed contract with
existing tooling and an experimental, opt-in capability does not get to
change it.

## Design notes

**Eviction is true LRU, over representations.** A `HashMap` of variant
families plus a `BTreeMap<tick, variant id>` ordering index that spans every
family: every lookup and store stamps a fresh monotonic tick and moves the
variant, so eviction is `pop_first` — `O(log n)`, no unsafe intrusive list.
Random eviction would have been cheaper, but a reference edge should be
predictable under a demo: the thing you just asked for is the thing you are
least likely to lose. `--max-variants-per-key` bounds one family,
`--max-entries` bounds the total number of stored responses, and
`--max-cache-bytes` bounds what the store actually owns in bytes — all three
through the same eviction operation; see [Bounds](#bounds).

**Invalidation marks; it does not delete — and it does not permit serving
either.** The marker lives in the slot rather than in the shared, immutable
stored response, and the bytes survive. What does not survive is the entry's
usability: an invalidated entry is not fresh, not `stale-while-revalidate`,
and not `stale-if-error`. It is a revalidation candidate and nothing else.
RFC 9111 §4.4 asks for validation before subsequent use, and a cache cannot
tell "merely old" from "known wrong" — an invalidation may mean a corrected
price, a revoked permission, or removed content.

**The invalidation fence.** Marking what is *already stored* is not enough,
because the dangerous copy is often the one still on the wire:

```
t0  GET /article/1        cold miss, origin fetch begins
t1  the article changes
t2  invalidation of "article:1" accepted — nothing stored yet to mark
t3  the t0 fetch completes … and stores the pre-t1 body, as fresh
```

So the store keeps a monotonically increasing **invalidation generation**.
Every fetch — foreground fill and background revalidation alike — captures
the current generation immediately before it goes to the origin, and hands
that token back at storage time. Every accepted invalidation advances the
generation and stamps it onto each group name, each key, and each stored
slot it touched. If any of the three says "invalidated after this fetch
began", the response is installed *already-invalidated* instead of fresh,
and a `304` that would have certified the entry is discarded outright. That
last case is why the slot carries a generation and not a boolean: a refill
whose `Cache-Groups` set has changed entirely is still fenced, because the
slot it replaces was marked. That selector's invalidation history survives
row eviction or replacement for as long as older work could need it.

The invariant, which is why both halves happen under one mutex: **once an
invalidation is accepted, work that began before that invalidation can never
later become fresh.** Waiters collapsed onto a fenced fetch inherit it for
free — they re-read the store, find an unusable entry, and forward on their
own behalf, one at a time, because they re-enter the collapser to do it.

Fence history is limited separately from stored response bytes. Each origin
with active fetches retains at most **4,096 detailed records and 1 MiB of
accounted payload**. If either limit is reached, its detailed history is
compacted to one generation that conservatively fences older in-flight work
in that origin. This can cost a refetch for otherwise unrelated old work;
it does not invalidate unrelated stored entries or affect another origin.
Records are pruned as the oldest live fetch advances, and the last token's
drop removes that origin's history immediately. Responses known to be
uncacheable or too large release their tokens before finishing a streamed
body. The limits count logical payload, not allocator capacity or process RSS.

Schema history retains one record per key with live fetches, even after the
family's complete eviction. It disappears with the last token for that key.
Use origin admission and front-proxy connection bounds to limit concurrent
work; neither history limit replaces those deployment controls.

**And its twin, the schema epoch.** The fence above is about *content*: an
invalidation says these bytes are superseded, and the generation stops an
older fetch resurrecting them. There is a second thing a response can be
superseded in — its **identity**, i.e. which of a resource's representations
it is — and a second counter for it. The symmetry is exact:

| Counter | Protects | Advanced by | Question it answers |
| --- | --- | --- | --- |
| invalidation generation | content authority | every accepted invalidation | may this response be **fresh**? |
| family schema epoch | representation-identity authority | every installed `Vary` schema | may this response **redefine what a representation is**? |

They stay distinct in the code because merging them would merge two
independent authorities: an invalidation would silently license a schema
revert, and a schema transition would silently license stale content. See
[Representations](#representations-vary) for the race the epoch closes.

**Request collapsing is a per-key semaphore, not a lock.** Each in-flight
origin fetch owns a `tokio::sync::Semaphore` created with zero permits.
Waiters `acquire()` it and park; the leader `close()`s it when it is done,
waking everyone at once and making every *later* `acquire()` return
immediately. Closing is level-triggered, which is the point: a waiter that
arrives after the leader has already finished cannot miss the wakeup, so
there is no pre-registration dance, no polling, and no timer per waiter. Ten
thousand waiters on one key cost ten thousand parked tasks and nothing else
(there is a unit test that does exactly this).

The leader publishes an outcome before waking anyone:

- **stored** — waiters loop, find the entry, serve it;
- **uncacheable** — nothing to collapse onto, so waiters forward themselves.
  This is published as soon as the response *headers* arrive, so waiters pay
  one header round trip, not a whole body;
- **failed** — the fetch failed, or the origin answered `5xx` and nothing
  was stored: waiters loop and race for leadership; exactly one wins and
  retries, the rest park again. That is "pick one waiter to retry", and it
  is enforced by the registry mutex rather than by convention. Each request
  goes through at most three rounds and waits at most `--collapse-wait-ms`
  in total; when its rounds are spent it is answered from what the edge
  already has (`stale-if-error`), else with a local `503`
  (`detail="collapse-recovery-exhausted"`, `no-store`), rather than being
  released onto an origin that keeps failing. The request that went forward
  and received the upstream's error is given that error.

  Three is a **per-request** bound. It is not a budget for the key and not
  an outage rate limiter: a burst that is already parked costs the failing
  origin at most three serialized attempts, but a request arriving later
  starts with its own rounds, so during an outage the origin keeps seeing
  one attempt at a time for as long as requests keep arriving. What holds
  throughout is that no two attempts for one flight key are ever live at
  once.

**A ranged or credentialed request never leads a flight.** A request with
`Range` or `Authorization` asks the origin a different question than an
ordinary `GET` for the same key, so §7.1 does not make it equivalent to
one, and its own answer (a `206`, or a response RFC 9111 §3.5 keeps out of
a shared cache) says nothing about what ordinary requests would get. It
waits on an ordinary flight that is already running, purely as an
optimization; when there is none, it goes to the origin alone, outside the
registry, so ordinary requests arriving meanwhile still collapse onto one
flight of their own. A burst of `N` ranged requests with no ordinary flight
is therefore `N` origin requests in this version — a documented scope
limit, not evidence that ordinary collapsing is broken.

**Waiting never grants reuse.** No waiter is ever handed the leader's
in-flight bytes or its decision. Every waiter, whatever its kind, wakes and
runs the whole lookup again — selection, freshness, invalidation state, and
the stored response's own sharing rules — so a fill that was invalidated
while it ran, or whose response turned out to be `private`, `no-store`,
carrying `Set-Cookie`, or partial, satisfies nobody it should not.

**What "credential-bearing" means here.** A request carrying
`Authorization`: the request field RFC 9111 §3.5 makes a condition on
shared storage. `Proxy-Authorization` is addressed to a proxy rather than
to the origin and is not treated as one. `Cookie` is not either: RFC 9111
places no request-side restriction on shared reuse for it, and a cookie on
nearly every browser request would otherwise disable collapsing for most
real traffic. Personalization by cookie is the origin's to declare on the
response — `private` or `no-store` (not stored), `Vary: Cookie` (refused:
see the sensitive-selector denylist) — and this edge additionally refuses
to store any response carrying `Set-Cookie`. Those response-side rules are
what the fresh lookup above applies. A cookie-bearing request can lead a
flight; if its response cannot be stored, its waiters are released to fetch
for themselves.

Leadership is released by a `Drop` guard, so a panic, an early return or a
dropped connection cannot strand waiters. `--collapse-wait-ms` bounds how
long a waiter will park, and a waiter that reaches it is answered `504`
locally rather than forwarding: the flight it joined is still running, and
a second concurrent origin request for one key is exactly what §7.1
forbids. See [the collapse-timeout fix](#the-collapse-timeout-fix).

**Validation is one implementation with two orchestrations.** A
stale-but-servable hit answers the client immediately and triggers **one**
background refresh, which takes the same single-flight lock a foreground
miss would (so a burst of stale hits produces one refresh, and a cold
request arriving mid-refresh waits for it rather than racing it). A stored
copy that cannot be served at all is validated in the foreground instead,
by the request that is waiting for it. The two differ in who waits, whether
they queue for origin capacity, and what a failure costs — and in nothing
else: validators, the `304` merge and the `200` replacement are
[`src/validation.rs`](src/validation.rs), called by both. See
[Conditional validation](#conditional-validation).

**A validation is conducted by the edge, not proxied.** Both halves of the
exchange are ours, and they have to be: an upstream `304` carries no body,
so there is no downstream body task for a proxy filter to substitute the
stored bytes into. pingora's own `revalidate_or_stale` does this inside
`pingora-cache`, which this crate deliberately does not use. So a
validation runs on the same client connector the background refresh uses,
and the request that triggered it writes the response itself — exactly as
it already did for a fresh hit, a stale hit, and every locally-decided
error. The storage *decision* still goes through `evaluate_storage` and the
store still goes through the fence; what is written by hand is the
plumbing, not the policy.

## Judgment calls

These are places where the standards left room, and the choice is worth
disagreeing with out loud rather than discovering in the source.

1. **A valid `CDN-Cache-Control` governs the entire policy, and
   `Cache-Control` is then not read at all.** Not "outranks for `max-age`" —
   *replaces*. RFC 9213 §2.2 says a cache using a targeted field "MUST
   ignore the `Cache-Control` and `Expires` header fields in that response",
   and §3.1 gives the case that makes the point unmissable:
   `Cache-Control: no-store` beside `CDN-Cache-Control: max-age=600` means
   the CDN may store it for ten minutes and nobody else may store it at all.
   So this edge **stores** that response, and it reads `max-age`,
   `stale-while-revalidate`, `stale-if-error` and the revalidation flags out
   of the targeted field only — no directive is ever inherited across the
   two fields, in either direction. The corollary is a real obligation on
   producers, and the RADIS profile takes it on: a `CDN-Cache-Control` must
   be self-contained (`max-age` *plus* its stale windows), because anything
   left on `Cache-Control` is invisible to a cache that is obeying RFC 9213.

2. **The targeted field is parsed as an RFC 8941 Dictionary, not with the
   `Cache-Control` parser.** RFC 9213 §2.1 defines it as an RFC 8941
   Dictionary, and RFC 9651 §2.4 preserves that grammar even for
   implementations using a newer Structured Fields library: Date and
   Display String values remain invalid for this field. RFC 9213
   warns that reusing a `Cache-Control` parser "can introduce
   interoperability issues", so this edge does not: keys must be lowercase,
   `max-age` must be an Integer, and a syntax error is not partially
   recovered. An empty or unparseable value is ignored *in full* and
   `Cache-Control` governs instead (§2.1's stated error handling), which is
   the only fallback path that exists. `max-age=abc` is a different case: the
   field parses, so it governs — it simply declares no freshness lifetime,
   and the response is not stored (`detail="no-freshness"`).

3. **An invalidated entry is not served at all — not even under
   `stale-if-error`.** An earlier version of this edge allowed it, reasoning
   that the edge *had* attempted revalidation and `stale-if-error` is an
   explicit opt-in by the same origin. That reading is wrong, and the
   argument against it is RFC 9111 §4.4: invalidation requires validation
   before subsequent use, full stop. `stale-if-error` is a promise about
   *staleness* — "this content is old but still broadly right, and old beats
   nothing". An invalidation is a different statement: it says the origin
   knows this representation is superseded. It may mean a corrected price, a
   revoked permission, or content that was taken down, and a cache has no
   way to tell those apart from "merely old". So an invalidated entry is
   unusable by every route until a revalidation clears it, and invalidated
   plus an unreachable origin is a `502` (`fwd=stale; detail="invalidated"`)
   rather than a resurrection. The bytes are still retained — invalidation
   marks, it does not destroy — so the entry remains a revalidation
   candidate rather than a cache miss.

4. **A `no-cache` response is stored, and a request carrying its own
   preconditions is not answered from store.** Two judgment calls that came
   with conditional validation, both in the same direction: hold what can be
   redeemed, and do not answer a question that was not asked.
   `Cache-Control: no-cache` restricts reuse, not storage (RFC 9111
   §5.2.2.4), so the response is kept and every reuse costs one conditional
   request and no body — where before it was bypassed entirely, which was
   the honest reaction when nothing could validate it. And a request
   carrying `If-None-Match` and friends is forwarded untouched rather than
   being served a stored `200`: see
   [Client-supplied conditionals](#client-supplied-conditionals) for why the
   narrow scope, and what full RFC 9111 §4.3.2 handling would add.

5. **A response with a malformed `Cache-Groups` is not stored at all.** The
   profile says a malformed value must be rejected in full (§3.3.1 rule 1).
   Storing it anyway with no group membership would leave a response that
   could never be invalidated correctly; declining is the honest reaction.

6. **No heuristic freshness or Expires-only storage.** Expires is an explicit
   freshness source, but this implementation does not support it. Storage
   requires max-age/s-maxage (`detail="no-freshness"` otherwise), except for
   no-cache responses that must validate on every reuse. These are separate
   limitations; Expires is not a heuristic.

7. **`Vary` is honored generically, but a refused selector stops storage
   outright — and `Set-Cookie` is still never stored.** Earlier versions of
   this edge declined to store anything carrying `Vary` at all
   (`detail="vary"`), which was correct-but-useless: a cache key that
   ignores the varying request headers cannot hold two representations
   safely. It now holds them properly, with the primary key naming the
   resource and a recorded selector naming the representation. The judgment
   call that remains is what to do with a `Vary` this cache will not select
   on — `Cookie`, `Authorization`, `Proxy-Authorization`, hop-by-hop fields,
   `*`, or something that is not a field name. The tempting answer is to
   drop the offending field from the schema and store under what is left;
   that is a representation-confusion bug waiting to happen, and a silent
   one, so this edge refuses to store instead and says which rule refused.
   `Set-Cookie` is unchanged: a shared cache replaying another user's
   session cookie is a security bug, not a hit-rate opportunity.

8. **`invalidations` counts (event, group) pairs**, not events. One request
   naming three groups increments it by three. This is the more informative
   of the two readings, and it is documented rather than inferred.

## v0 limitations

- **In-memory only.** Nothing is persisted; a restart is a cold cache.
- **Single instance.** No coordination between edges — deliberately, and in
  line with the spec's "Out of scope" section. An invalidation reaches the
  edge it was sent to.
- **One configured upstream address.** One `--origin` socket per process;
  it may answer for several request URI origins, whose cache keys, group
  indexes and invalidation fences remain isolated. The single out-of-band
  token is process-wide, however; multi-tenant deployments still need
  per-origin authorization or separate processes — see
  [URI-origin-scoped groups](#groups-are-uri-origin-scoped).
- **No TLS**, on either side. Plain HTTP in and out, and this is
  deliberate: `radis-edge` relies on a front layer (HAProxy, NGINX, Envoy,
  a hardware LB) for TLS termination and for the connection, header-size,
  slow-client and rate bounds it does not enforce itself. Sovereignty means
  no particular vendor is mandatory — not that every function must live
  inside one binary. See [DEPLOYMENT.md](DEPLOYMENT.md), whose §1 bounds are
  required rather than advisory.
- **Memory is not predictably returned under churn.** `--max-cache-bytes`
  bounds what the cache *logically* owns; the process's resident set runs
  several times that under sustained churn and does not fall back when the
  churn stops. This is allocator/Pingora request-churn behaviour rather than
  a leak — no live entry and no live socket is retained — but the
  operational consequence is real, and the answer is a process memory limit
  plus a restart/alert policy. The numbers, and [`soak.sh`](soak.sh) to
  reproduce them on your own kernel, are in
  [DEPLOYMENT.md §2](DEPLOYMENT.md#2-process-memory-limit-restart-and-alert-policy).
- **No heuristic freshness, and no `Set-Cookie`** (see judgment calls 6–7).
- **`Vary` is byte-exact, not semantic.** Selectors are compared as bytes
  after one OWS trim: no q-value parsing, no case folding, no reordering. So
  `Accept-Encoding: gzip, br` and `Accept-Encoding: br, gzip` are two
  representations, and an origin that would answer both identically pays for
  two fetches. Conservative misses are the deliberate side of the trade; a
  false hit would be the bug.
- **A `Vary` this cache will not select on means no storage at all**, rather
  than a narrower cache key. In practice an origin that sends
  `Vary: Cookie` will not be cached — see judgment call 7 for why declining
  beats stripping.
- **Client-supplied conditionals are forwarded, not evaluated.** A request
  carrying `If-None-Match`/`If-Modified-Since`/`If-Match`/
  `If-Unmodified-Since`/`If-Range` goes to the origin as it stands and is
  not answered from store. Full RFC 9111 §4.3.2 handling — comparing the
  client's preconditions against a stored entry and generating the `304`
  locally — is future work; see
  [Client-supplied conditionals](#client-supplied-conditionals) for why the
  narrow scope was chosen over a partial implementation.
- **No client-driven proactive negotiation.** The edge never picks a
  representation on a client's behalf: it selects an exact recorded match or
  forwards. RFC 9110 §12.5.5 permits nothing else for a cache, and the
  "closest acceptable variant" logic a *server* may do is not a cache's job.
- **Origin admission is process-local.** The budget is one process's view
  of the origin. Two `radis-edge` instances with `--origin-max-inflight 32`
  are 64 concurrent requests at the origin; there is no coordination
  between them and none is planned here. It is also a single global budget
  — no per-route, per-group or per-tenant carve-outs.
- **No invalidation rate limiting.** Spec §7.1 says a consumer SHOULD
  rate-limit how often a group can force revalidation. `radis-edge` relies
  on collapsing to bound the resulting origin load (one request per key, not
  per client) but does not throttle invalidation traffic itself.
- **No partial content.** A `Range` request that hits the store is answered
  with the full representation and `200` — permitted, since `Range` is
  advisory (RFC 9110 §14.2) — and a `206` from the origin is never stored.
  The edge never constructs a `206` out of a stored body. A ranged request
  never starts a shared fill, so a cold burst of ranged requests with no
  ordinary fill to wait on costs one origin request each.
- **Collapse recovery is per request.** Three rounds and one total
  `--collapse-wait-ms` bound each request; they do not rate-limit an origin
  outage. Attempts for one key never overlap.
- **No `Warning` header** (obsoleted by RFC 9111). Pingora rewrites the
  downstream `Date`, including on cache replay. The cache retains origin age
  internally and emits `Age`; do not treat the downstream Date as the origin's
  original timestamp.
- **Restricted HTTP/1 gateway.** The current transport rejects absolute-form
  request targets, and does not provide a general forward-proxy interface or
  CONNECT tunneling. Use origin-form HTTP/1.1 from a trusted front layer.
  HTTP/1.0 framing is not a validated deployment path. The edge does not append
  Via or implement Max-Forwards processing. The direct-listener loop guard
  catches a local address mistake, not a multi-hop routing loop.
- **Unsupported transfer codings are rejected.** Chunked framing is decoded;
  other request transfer codings receive 501 and other origin transfer codings
  receive 502. This does not reject a representation's Content-Encoding.
- **A non-200/non-304 refresh does not necessarily evict old metadata.**
  A foreground 404 is returned to that request; an older stored entry remains
  a candidate for later validation. A background refresh that cannot replace
  the entry leaves it subject to its existing freshness and stale permissions.
  Applications that need to revoke a representation must invalidate it; do not
  use a temporary origin 404 as a substitute for invalidation.
- **A cold burst on an uncacheable resource** pays one origin
  header-round-trip of extra latency for all but the first request, before
  the collapser tells the waiters to go it alone.

## Tests

```sh
cargo test -p radis-edge
cargo clippy -p radis-edge --all-targets -- -D warnings
RUSTDOCFLAGS='-D warnings' cargo doc -p radis-edge --no-deps
```

There is also a churn soak with an RSS acceptance threshold, deliberately
*not* wired into CI because the number it produces is a property of the host
it runs on:

```sh
cargo build --release -p radis-edge
bash soak.sh --quick   # 5 minutes
bash soak.sh           # 30 minutes
```

See [DEPLOYMENT.md §2](DEPLOYMENT.md#2-process-memory-limit-restart-and-alert-policy).

Unit tests cover the pure halves — targeted-field precedence and Dictionary
parsing, freshness classification, the group index and eviction, the total
byte budget (what each term of the accounting charges, byte-driven eviction
picking the least recently used victim and as many of them as the arrival
needs, an over-budget response being refused without evicting anything or
disturbing the variant it would have replaced, byte pressure laundering
neither the generation fence nor a key fence nor the schema epoch, and all
three bounds binding independently), the invalidation fence (including its
pruning watermark), the `Cache-Status` grammar, the invalidation endpoint's decision table, the collapser
(including 10 000 concurrent waiters resolving to exactly one leader, and a
failing leader handing off to exactly one retrying waiter per round), and
the admission gate (200 callers against a budget of 4 peaking at exactly
4, a full waiting room shedding without consuming a position, and a
deadline that returns its position when it expires).

`tests/edge.rs` runs the real binary as a child process in front of a real
counting origin and asserts on the wire: miss→hit, `CDN-Cache-Control`
governing the whole policy (including RFC 9213 §3.1's `no-store` example),
`private`/`no-store` never stored, piggybacked and out-of-band invalidation
(including wrong-token, malformed and unconfigured cases),
`stale-while-revalidate` serving stale then refreshing exactly once,
`stale-if-error` for both a 5xx and an unreachable origin, invalidated
entries refusing to be served at all (`502` when the origin is gone), and
150 concurrent cold requests for one key producing exactly one origin fetch.

`tests/validation.rs` is the conditional half, and it rests on one rule:
**the test origin answers `304` only when the request carried a validator
that matches.** An origin that answered `304` regardless would let every
assertion in that file pass against an edge that never sent a precondition
— the counters would look identical and the file would be measuring
nothing. On top of that anti-vacuity law it pins: the validators that
actually arrive at the origin (`If-None-Match` *and* `If-Modified-Since`,
read back out of the origin's own record of the request); a `304` reusing
the stored body with no body transferred, and the entry becoming a clean
hit afterwards; a `200` replacing the representation; an invalidated entry
made servable again by a `304`; an invalidation accepted *mid-validation*
outranking the `304` that arrives after it; 60 clients on one invalidated
key producing exactly one conditional request; the request-`no-cache` and
response-`no-cache` cases; a client-supplied conditional passing through
untouched; an entry with no validators being refetched in full; and the
`stale-if-error`-versus-invalidated failure pair, deliberately adjacent.
Two further tests guard the background path against drift — it still
validates conditionally, still refreshes exactly once, and still stands
down rather than queueing when the origin budget is spent.

The invalidation-fence races are tested end to end, and deterministically:
the test origin holds a request *inside* its handler, after counting it, on
a named gate the test opens by hand. "The origin's hit counter reached N"
therefore means "the fetch has provably begun and provably cannot have
finished", which is exactly the window an invalidation has to land in. Three
races are covered that way — a cold foreground fill, a background
`stale-while-revalidate` refresh, a background conditional refresh
answering `304`, and a *foreground* validation answering `304` — with no
sleeps and no timing assumptions.

`tests/vary.rs` is the representations half, and rests on its own
anti-vacuity law: **the test origin answers differently per selector, and
says which selector it saw.** Every body is `"{resource}:{selector}:{serial}"`,
so "the client got the right representation" is a byte comparison rather
than an inference, and `<absent>` and `<empty>` are different strings on
purpose. An origin that ignored the selecting field would let a cache that
stored one representation and served it to everybody pass the whole file. On
top of that it pins: selection by an arbitrary application field
(`X-Radis-Test-Variant`, which the cache cannot possibly have semantics
for); absent versus present-but-empty; `fwd=vary-miss`; every refused `Vary`
serving the response and storing nothing, with the field intact downstream;
per-variant group invalidation next to a URI invalidation that reaches every
variant; `--max-entries` counting responses across two resources with three
representations each; the per-key cap evicting deterministically inside one
family and leaving another alone; a cold burst of 100 costing one discovery
fetch and then one per missing representation; 100 requests for one known
representation costing one; two representations fetched concurrently; a
`200` and a `304` that each change the schema; an invalidation landing
mid-validation that the `304` may not undo, with a sibling proven
undisturbed; a background refresh that refreshes what triggered it and
reproduces the negotiation on the wire; and `stale-if-error` that never
answers one representation with another's bytes. The schema-epoch race is
staged by hand with two gated fetches under one schema, released in order,
and it fails if the epoch check is removed.

`tests/origin_admission.rs` covers the opt-in budget, against an origin
that counts how many requests are inside its own handler at once — the
invariant is measured at the origin, by the origin, so nothing the edge
believes about itself can talk it out of a violation. 200 concurrent
requests for 200 distinct keys against `--origin-max-inflight 4` peak at
exactly 4; **the same harness with admission disabled peaks far above it**
(170 on the machine this was written on), which is what makes the first
number mean something rather than mean nothing. Also covered: the
bounded queue (2 admitted, 3 queued, the rest `503`
`detail="origin-admission-full"` with the origin untouched), the queue
deadline, unsafe methods and `no-cache` forwards paying for capacity while
hits do not, 100 requests for one key arriving into a saturated edge still
producing one origin request, a background refresh standing down instead of
queueing, and the collapse-timeout regression — which fails on the
pre-fix implementation both by count (the origin sees two requests for one
key) and by symptom (the waiter parks behind the origin instead of being
answered).

Set `RADIS_EDGE_TEST_LOG=debug` to see the child edge's logs during a test
run.

### Testing with an outside HTTP cache corpus

[HTTP Caching Tests](https://github.com/http-tests/cache-tests) supplies an
independently authored HTTP corpus. Its results are observations for
interoperability discussion, not certification or a replacement for the RADIS
parsing and behavioral artifacts. An OpenRADIS maintainer running it is not an
independent organizational audit.

The following setup was exercised with upstream revision
`3942fbfe1f6d23406e55b4120cde61da98080539` and Node 24.21.0. Use a disposable
local test environment: the upstream origin may listen on all interfaces.
Begin with an already built, identified `radis-edge` binary; record its source
commit, binary hash and build lockfile. No vendor account or invalidation token
is needed for these ordinary HTTP cache cases.

```sh
git clone https://github.com/http-tests/cache-tests.git
cd cache-tests
git checkout --detach 3942fbfe1f6d23406e55b4120cde61da98080539
npm install --ignore-scripts --no-audit --no-fund
```

This upstream revision does not ship a dependency lock. Retain the generated
`package-lock.json` and Node/npm versions with your results; use `npm ci
--ignore-scripts` with that lock for repeat runs.

In one terminal, from the corpus directory, start its origin:

```sh
npm_config_protocol=http npm_config_port=18000 npm run --silent server
```

In a second terminal, start the identified edge:

```sh
"$RADIS_EDGE_BIN" --listen 127.0.0.1:18080 --origin 127.0.0.1:18000
```

In a third terminal, from the corpus directory, run the smoke selection:

```sh
for case in freshness-none freshness-max-age freshness-max-age-stale \
            cc-resp-private-shared cc-resp-no-store; do
  npm_config_base=http://127.0.0.1:18080 npm_config_id="$case" \
    npm run --silent cli > "$case.log" 2>&1
done
```

**Omit the trailing slash in `npm_config_base` for this revision.** Its client
appends `/config` and `/test`; a doubled slash breaks origin setup. Inspect each
result, not only the command's exit code: the CLI can exit zero on a failed
assertion or setup failure. The five cases above produced one affirmative
behavior observation and four passes on 26 November 2026. This is a smoke
selection only; the full corpus was not run.

To collect the complete corpus with this setup, leave `npm_config_id` empty:

```sh
npm_config_base=http://127.0.0.1:18080 npm_config_id= \
  npm run --silent cli > results.json 2> runner.log
```

Retain raw results/traces, configuration and exact revisions. Separate required
failures, optional caching choices, behavior observations, setup errors and
dependency skips using the upstream interpretation guide. Review traces before
sharing them. Stop both processes when finished. A failing case needs diagnosis
against its RFC requirement and the tested topology; do not turn a pass count
into a general HTTP-conformance or performance claim.

## A worked session

**Historical capture, retained for context.** This session predates the
mandatory `RADIS-Invalidation-Origin` request field. Its successful
out-of-band request below is not a runnable example of the current binding.
Use the current scoped request under
[Invalidation, both ways](#invalidation-both-ways), or run
[`demo/walkthrough.sh`](https://github.com/openradis/radis-edge/blob/main/demo/walkthrough.sh) for the current exchange.

The capture used the [`axum-site`](https://github.com/openradis/radis/tree/main/examples/axum-site) producer on `127.0.0.1:3000`, with the
edge on `127.0.0.1:8080` and `--auth-token demo-secret`. The original output
below is unchanged; its exact recording revision was not retained here.

```console
$ curl -sSi http://127.0.0.1:8080/article/1
HTTP/1.1 200 OK
content-type: text/html; charset=utf-8
cache-control: public, max-age=30
cdn-cache-control: max-age=600
cache-groups: "article:1", "articles:index"
xkey: article:1 articles:index
content-length: 73
cache-status: radis-edge; fwd=miss; fwd-status=200; stored

<h1>Article 1</h1><p>RADIS lets applications declare delivery intent.</p>

$ curl -sSi http://127.0.0.1:8080/article/1
HTTP/1.1 200 OK
...
Age: 0
Content-Length: 73
cache-status: radis-edge; hit; ttl=599      # 599, not 29: CDN-Cache-Control won

$ curl -sSi http://127.0.0.1:8080/account   # CachePolicy::no_store()
HTTP/1.1 200 OK
cache-control: no-store
cache-status: radis-edge; fwd=miss; fwd-status=200; detail="no-store"

$ curl -sSi -X POST --data 'edited through the edge!' \
       http://127.0.0.1:8080/article/1/edit
HTTP/1.1 200 OK
cache-control: no-store
cache-group-invalidation: "article:1", "articles:index"
cache-status: radis-edge; fwd=method; fwd-status=200

updated

$ curl -sSi http://127.0.0.1:8080/article/1
HTTP/1.1 200 OK
cache-status: radis-edge; fwd=miss; fwd-status=200; stored
<h1>Article 1</h1><p>edited through the edge!</p>
```

Now the out-of-band case — the edit goes **straight to the origin**, so the
edge cannot possibly know about it:

```console
$ curl -sS http://127.0.0.1:8080/article/2 > /dev/null   # warm
$ curl -sS -X POST --data 'edited directly at the origin, bypassing the edge' \
       http://127.0.0.1:3000/article/2/edit
updated

$ curl -sS http://127.0.0.1:8080/article/2 | tail -1
<h1>Article 2</h1><p>Cache-Groups make invalidation precise.</p>   # correctly stale

$ curl -sSi -X POST -H 'Authorization: Bearer wrong' \
       -H 'Cache-Group-Invalidation: "article:2"' \
       http://127.0.0.1:8080/.well-known/radis/invalidate
HTTP/1.1 401 Unauthorized
www-authenticate: Bearer error="invalid_token"

$ curl -sSi -X POST -H 'Authorization: Bearer demo-secret' \
       -H 'Cache-Group-Invalidation: "article:2"' \
       http://127.0.0.1:8080/.well-known/radis/invalidate
HTTP/1.1 204 No Content

$ curl -sS http://127.0.0.1:8080/article/2 | tail -1
<h1>Article 2</h1><p>edited directly at the origin, bypassing the edge</p>
```

And the stampede, which is the whole point of the collapser — 200 parallel
cold requests for one key:

```console
$ curl -sS http://127.0.0.1:8080/.well-known/radis/status
{"origin_requests":9,"cache_hits":6,"collapsed":0,"stale_served":0,"entries":3,"invalidations":3}

$ seq 1 200 | xargs -P 200 -I{} curl -sSo /dev/null -w '%{http_code}\n' \
      'http://127.0.0.1:8080/article/1?stampede=1' | sort | uniq -c
    200 200

$ curl -sS http://127.0.0.1:8080/.well-known/radis/status
{"origin_requests":10,"cache_hits":205,"collapsed":4,"stale_served":0,"entries":4,"invalidations":3}
```

Two hundred clients, **one** origin request. (Only four report `collapsed`
here because `axum-site` answers in well under a millisecond, so most of the
burst arrived after the entry was already stored and got a plain hit. Put a
slow origin behind it — as `tests/edge.rs` does — and the collapsed count is
the whole burst minus one.)

## License

MIT OR Apache-2.0, at your option.
