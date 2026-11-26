//! The pingora `ProxyHttp` implementation: where the cache, the collapser
//! and the profile meet an actual request.
//!
//! # Phase map
//!
//! | pingora phase | what `radis-edge` does |
//! | --- | --- |
//! | `request_filter` | answer the two `/.well-known/radis/*` endpoints; look the key up; serve fresh or stale; join or lead a flight; acquire origin capacity; validate a stored representation, or decide to forward |
//! | `upstream_peer` | hand back the one configured origin |
//! | `upstream_request_filter` | remove peer-specific fields, count the origin request, and open the invalidation fence |
//! | `upstream_response_filter` | apply piggybacked `Cache-Group-Invalidation`; decide storability; release the flight early when the response is uncacheable |
//! | `response_filter` | remove peer-specific fields and append `Cache-Status` |
//! | `response_body_filter` | accumulate the body, store it, release the flight and the origin permit |
//! | `fail_to_proxy` | serve `stale-if-error` when the origin cannot be reached at all, or fail closed with a `502` that names an invalidated entry we are refusing to serve |
//! | `logging` | release anything still held, so no waiter is ever stranded and no budget is ever leaked |
//!
//! The single-flight guard is released at the earliest point at which its
//! answer is knowable — after the response *headers* when the response
//! turns out to be uncacheable, after the body when it is stored — and
//! unconditionally in `logging` as a backstop.
//!
//! # The decision ladder
//!
//! ```text
//! cache lookup → stale decision → same-key collapse → origin admission
//!              → validators added → fence opened → origin
//! ```
//!
//! Order is load-bearing in both directions. Admission comes *after*
//! collapsing, so ten thousand arrivals for one key cost one admission
//! contender and 9 999 collapsed waiters rather than ten thousand queue
//! positions; and it comes *before* every actual origin request, so a
//! forwarded `POST`, a `no-cache` bypass and a cold `GET` all pay for the
//! capacity they are about to use. Cache hits and the well-known endpoints
//! never enter the gate at all — they perform no origin work.
//!
//! Admission is disabled unless `--origin-max-inflight` is set, and when it
//! is disabled the gate is not consulted, so nothing about the paths above
//! changes. See [`origin_admission`](crate::origin_admission).
//!
//! # Conditional validation
//!
//! A stored representation that cannot be served as it stands — expired,
//! invalidated, or held under `no-cache` — but that carries an `ETag` or a
//! `Last-Modified` is not a miss. It is a question for the origin, and a
//! `304` answers it without the body coming back. That exchange is
//! conducted here rather than through pingora's proxy path, for one
//! structural reason: an upstream `304` carries no body, so the proxy path
//! has no body task to substitute the stored bytes into. The edge therefore
//! owns both halves of a validation, exactly as the background
//! `stale-while-revalidate` refresh does — and shares every rule about
//! *meaning* with it, in [`validation`]. See `RadisEdge::validate`.
//! A stale-if-error candidate also uses this owned exchange without validators:
//! on failure the upstream is discarded before the stored response is written.
//! Error-body framing never controls completion of that local response.
//!
//! Everything the proxied path guarantees still applies, because it is the
//! same code: `evaluate_storage` decides storability, the fence opens
//! immediately before the request leaves, and the single-flight guard is
//! released at the earliest point its answer is knowable.
//!
//! # Truthfulness of `Cache-Status`
//!
//! A response served without this request making its own forward, having
//! waited on somebody else's, reports `fwd=miss; collapsed` rather than
//! `hit`: RFC 9211 defines `collapsed` as a qualifier on a forward, and
//! saying `hit` would hide the fact that an origin fetch was involved. A
//! request that waited but then had to forward anyway reports a plain
//! `fwd=miss` — it did make a new request, so it was not collapsed onto
//! anything.
//!
//! A validated response says so too. `fwd=stale; fwd-status=304` is a
//! response whose bytes came from the store and whose freshness came from
//! the origin, and it is never `hit`: an origin request happened.
//! `fwd=request` replaces `fwd=stale` when the stored copy was perfectly
//! good and it was the *request* that refused to reuse it unvalidated —
//! saying `stale` there would be a lie about the entry.
//!
//! # The invalidation fence
//!
//! `upstream_request_filter` is the exact moment a *proxied* request
//! becomes an origin fetch, so that is where it takes a
//! [`Fetch`] token from the store; a validation takes
//! its own immediately before writing its conditional request, which is the
//! same moment. The token rides in the [`Ctx`] until
//! `finish_storage` hands it back: a response whose fetch began before an
//! invalidation naming one of its groups is installed already-invalidated
//! rather than fresh. Waiters collapsed onto such a fetch are not spared
//! either — they re-read the store, find an invalidated (and therefore
//! unservable) entry, and forward on their own behalf, one at a time,
//! because they re-enter the collapser to do it.

use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use http::HeaderMap;
use http::header::{AUTHORIZATION, CONTENT_LENGTH, RANGE};
use log::{debug, info, warn};
use pingora::http::ResponseHeader;
use pingora::proxy::{FailToProxy, ProxyHttp, Session};
use pingora::upstreams::peer::HttpPeer;
use pingora::{Error, ErrorSource, ErrorType, Result};

use crate::cache::{self, Admission, Fetch, Lookup, StoredResponse, Usability};
use crate::cache_status::{CacheStatus, Fwd};
use crate::collapse::{FlightGuard, FlightKey, Join, Outcome};
use crate::config::ExternalScheme;
use crate::headers::{
    self, CACHE_GROUP_INVALIDATION, CACHE_STATUS, Groups, prepare_for_storage,
    read_cache_group_invalidation, read_cache_groups,
};
use crate::key;
use crate::metrics::Metrics;
use crate::origin_admission::{Permit, Rejected};
use crate::policy::{self, Decision, Directives, RequestFacts, StorePlan};
use crate::revalidate;
use crate::state::EdgeState;
use crate::validation::{self, NotModified, Replacement, Validators};
use crate::vary::{self, Selector, VarySpec};
use crate::wellknown::{self, Invalidate, WellKnown};

/// How many times **one request** may pass through the lookup-and-collapse
/// loop before it stops trying.
///
/// This is a per-request reference policy, not a budget for the key and
/// not part of the profile. While the origin keeps failing, each round
/// hands the flight to exactly one waiter, so a burst that is already
/// parked costs the origin at most one live request at a time and at most
/// this many in total; a waiter whose rounds are spent is answered from
/// what the edge already has (`stale-if-error`), else with a local `503`.
/// A request arriving later starts with a fresh count, so during an outage
/// the origin keeps seeing a request whenever a new flight is led — never
/// two at once for one key — which makes this neither an outage rate
/// limiter nor a three-request bound on the key. `--collapse-wait-ms` is
/// the total time one request may spend waiting across all of its rounds.
const MAX_COLLAPSE_ROUNDS: usize = 3;

/// The graceful-close budget of an out-of-band invalidation whose request
/// carries a body the endpoint ignores (§5.2). After the answer has been
/// written, the connection discards what the client is still sending — so
/// closing it does not reset a client before it reads the answer (RFC 9112
/// §9.6) — until the body ends or one of these bounds is reached, whichever
/// comes first:
///
/// - one absolute deadline, never restarted by a received byte, so a client
///   trickling its body cannot hold the connection;
const INVALIDATE_BODY_LINGER: Duration = Duration::from_secs(2);
/// - a byte bound, because a deadline alone bounds neither bandwidth nor the
///   bytes a fast sender can make the edge read (the documented front-layer
///   recipes reject larger invalidation bodies outright);
const INVALIDATE_BODY_DISCARD_BYTES: usize = 1 << 20;
/// - a bound on connections doing this at once; past it a connection is
///   answered and closed immediately.
///
/// None of these is part of the profile: they are this edge's connection
/// cleanup. The answer never waits for the body, nothing is applied or
/// withheld because of it, and a connection with an unread body is never
/// reused.
pub(crate) const INVALIDATE_CONCURRENT_DRAINS: usize = 64;

/// The upstream side of an exchange the edge conducts itself, rather than
/// through the proxy path.
type ClientSession = pingora::protocols::http::client::HttpSession;

/// A stored representation requiring an origin exchange. Without validators
/// the request is unconditional; the retained entry may still be an allowed
/// stale-if-error fallback.
struct Candidate {
    entry: Arc<StoredResponse>,
    /// The representation this is, so that the `304` refreshes it and not a
    /// sibling. Validators come from exactly this variant.
    selector: Selector,
    validators: Validators,
    /// Why this request is forwarding, for `Cache-Status`: `stale` when the
    /// stored response is the thing that is not usable, `request` when the
    /// stored response is perfectly good and the *request* refused it.
    fwd: Fwd,
}

impl Candidate {
    fn new(entry: &Arc<StoredResponse>, selector: &Selector, fwd: Fwd) -> Self {
        Self {
            entry: Arc::clone(entry),
            selector: selector.clone(),
            validators: Validators::from_stored(entry),
            fwd,
        }
    }
}

/// A stored response is a validation candidate exactly when it can support
/// a conditional request. With no `ETag` and no `Last-Modified` there is no
/// honest question to ask, and inventing one is not an option — so the
/// caller falls back to an ordinary unconditional fetch.
fn candidate(entry: &Arc<StoredResponse>, selector: &Selector, fwd: Fwd) -> Option<Candidate> {
    let candidate = Candidate::new(entry, selector, fwd);
    (!candidate.validators.is_empty()).then_some(candidate)
}

/// The reference edge.
pub struct RadisEdge {
    state: Arc<EdgeState>,
}

impl RadisEdge {
    /// Wrap shared state into a proxy service.
    #[must_use]
    pub fn new(state: Arc<EdgeState>) -> RadisEdge {
        RadisEdge { state }
    }
}

fn effective_request_origin(
    uri: &http::Uri,
    headers: &HeaderMap,
    external_scheme: ExternalScheme,
) -> Option<(String, String)> {
    let hosts: Vec<&str> = headers
        .get_all(http::header::HOST)
        .iter()
        .map(|value| value.to_str().ok())
        .collect::<Option<_>>()?;
    if hosts.len() > 1 {
        return None;
    }
    let header_authority = hosts.first().copied();
    let target_authority = uri.authority().map(http::uri::Authority::as_str);
    let scheme = match uri.scheme_str() {
        Some(scheme) if scheme.eq_ignore_ascii_case(external_scheme.as_str()) => scheme,
        Some(_) => return None,
        None => external_scheme.as_str(),
    };
    let authority = target_authority.or(header_authority)?;
    let origin = radis_http::UriOrigin::from_scheme_authority(scheme, authority).ok()?;

    // An absolute-form target and Host are two spellings of one authority,
    // not two competing routing inputs. Accept normalized aliases such as
    // an explicit default port, but reject a genuine mismatch.
    if let (Some(target), Some(header)) = (target_authority, header_authority) {
        let target = radis_http::UriOrigin::from_scheme_authority(scheme, target).ok()?;
        let header = radis_http::UriOrigin::from_scheme_authority(scheme, header).ok()?;
        if target != header {
            return None;
        }
    }
    // The forwarded authority must describe the same origin as the cache key.
    let canonical_authority = origin.as_str().split_once("://")?.1.to_owned();
    Some((canonical_authority, origin.to_string()))
}

/// Per-request state.
///
/// pingora builds one of these per request — not per connection — so
/// nothing here needs resetting between keepalive requests.
#[derive(Default)]
pub struct Ctx {
    key: Option<String>,
    /// Normalized scheme + authority of this request. Group membership and
    /// the piggybacked `Cache-Group-Invalidation` binding use this as their
    /// §7.2 namespace. An out-of-band invalidation (§5) does **not** use
    /// this field: it is scoped by the `RADIS-Invalidation-Origin` value
    /// the request names (§5.2.1), never by the well-known endpoint
    /// request's own origin — see `wellknown::decide_invalidate`.
    origin: String,
    host: String,
    path_and_query: String,
    /// The client's own header block, kept because variant selection needs
    /// it at every step: to select on the way in, to record the selector on
    /// the way out, and to reproduce the negotiation on a second exchange.
    request_headers: HeaderMap,
    /// The schema in force for this key when it was last looked up, and the
    /// selector this request computed under it. `None` until a family is
    /// known — a cold request has no selector, which is exactly why its
    /// flight is a discovery flight.
    vary: Option<VarySpec>,
    selector: Option<Selector>,
    /// Why the last lookup did not answer from store: `miss` (nothing held
    /// for this key) or `vary-miss` (this resource is held, this
    /// representation is not).
    miss_reason: Option<Fwd>,
    is_head: bool,
    /// This request used an unsafe method, so a `Cache-Group-Invalidation`
    /// on its response is a piggybacked invalidation event (RFC 9875).
    unsafe_method: bool,
    /// Keys this request invalidates by virtue of RFC 9111 §4.4.
    uri_invalidation: Option<[String; 2]>,
    /// Single-flight leadership, if this request is the one going upstream.
    guard: Option<FlightGuard>,
    /// Origin capacity, held for exactly as long as this request is
    /// performing origin I/O. Acquired once in `request_filter` — so a
    /// pingora connection retry reuses it rather than stacking a second —
    /// and released at the end of the upstream body, with `logging` and
    /// this struct's own drop as backstops.
    permit: Option<Permit>,
    /// Invalidation generation this request's origin fetch began at. Taken
    /// in `upstream_request_filter` and handed back at storage time, so an
    /// invalidation accepted mid-fetch cannot be undone by the fetch.
    fetch: Option<Fetch>,
    /// This request parked on someone else's fetch at least once.
    waited: bool,
    /// This request asks the origin a different question than an ordinary
    /// `GET` for its key (a byte range, or a credential): §7.1 does not make
    /// it equivalent to one. It may wait on an ordinary flight, but never
    /// leads one, so its own unshareable answer (a `206`, or a response RFC
    /// 9111 §3.5 keeps out of a shared cache) can never end a flight that
    /// equivalent ordinary requests are parked on.
    never_leads: bool,
    /// True once this request has forwarded (or committed to forwarding) on
    /// its own behalf, which makes `collapsed` false however long it waited.
    forwarded: bool,
    facts: RequestFacts,
    /// Set once the origin response headers say the response is storable.
    plan: Option<StorePlan>,
    store_headers: Option<HeaderMap>,
    store_groups: Vec<String>,
    /// The schema the origin response declares. Compared against the
    /// family's at storage time, under the cache lock.
    store_vary: VarySpec,
    /// `Age` the origin response already carried.
    initial_age: Duration,
    body: BytesMut,
    body_too_large: bool,
    /// This key holds an invalidated entry, which is why nothing was
    /// served from store. Kept so that a failing origin produces a `502`
    /// that says *why* rather than a bare one.
    saw_invalidated: bool,
    /// A stale entry that may be served if the origin fails.
    stale_candidate: Option<Arc<StoredResponse>>,
    stale_ttl: i64,
    /// At least one joined flight actually failed; admission shedding does not count.
    origin_failure_seen: bool,
    /// The stored representation this request is about to validate, if it
    /// found one it could ask the origin about.
    validation: Option<Candidate>,
    /// What to report in `Cache-Status`.
    status: CacheStatus,
}

impl Ctx {
    fn release(&mut self, outcome: Outcome) {
        if let Some(mut guard) = self.guard.take() {
            guard.set_outcome(outcome);
        }
    }

    /// Why a forward from this request would be happening, as far as the
    /// last lookup could tell.
    fn fwd_reason(&self) -> Fwd {
        self.miss_reason.unwrap_or(Fwd::Miss)
    }

    /// `Cache-Status` for a response answered out of the store without this
    /// request forwarding anything itself.
    fn served_status(&self, ttl: i64, detail: Option<&'static str>) -> CacheStatus {
        let mut status = if self.waited {
            CacheStatus::forwarded(self.fwd_reason()).collapsed()
        } else {
            CacheStatus {
                hit: true,
                ..CacheStatus::default()
            }
        };
        status.ttl = Some(ttl);
        if let Some(detail) = detail {
            status.detail = Some(detail.into());
        }
        status
    }
}

/// Where the lookup-and-collapse loop decided to go.
enum Route {
    /// Response already written; stop.
    Served,
    /// Forward to the origin.
    Forward,
    /// Ask the origin whether the stored representation in `Ctx::validation`
    /// is still current, rather than asking for it again.
    Validate,
    /// Every collapse round was used up and the origin still has nothing
    /// usable for us.
    Exhausted,
    /// This request's total `--collapse-wait-ms` ran out while the flight
    /// it joined is *still running*. It may not forward: that would be a
    /// second concurrent origin request for one key, which §7.1 forbids.
    CollapseTimeout,
}

/// Cache state observed before choosing a flight. Another leader can finish
/// between that observation and `Collapser::join`, so a new leader compares
/// this snapshot with the current cache before it contacts the origin.
enum CollapseObservation {
    Miss,
    VaryMiss(VarySpec, Selector),
    Hit(Arc<StoredResponse>),
}

impl CollapseObservation {
    fn still_matches(&self, current: &Lookup) -> bool {
        match (self, current) {
            (Self::Miss, Lookup::Miss) => true,
            (
                Self::VaryMiss(expected_vary, expected_selector),
                Lookup::VaryMiss { vary, selector },
            ) => vary == expected_vary && selector == expected_selector,
            (Self::Hit(expected), Lookup::Hit(hit)) => Arc::ptr_eq(expected, &hit.entry),
            _ => false,
        }
    }
}

#[async_trait]
impl ProxyHttp for RadisEdge {
    type CTX = Ctx;

    fn new_ctx(&self) -> Ctx {
        Ctx::default()
    }

    async fn request_filter(&self, session: &mut Session, ctx: &mut Ctx) -> Result<bool> {
        if let Err(code) = headers::validate_framing(&session.req_header().headers) {
            session.set_keepalive(None);
            session.respond_error(code).await?;
            return Ok(true);
        }
        let (
            method,
            path,
            path_and_query,
            effective_origin,
            request_headers,
            req_cc,
            has_auth,
            has_range,
            client_conditional,
        ) = {
            let req = session.req_header();
            let path = req.uri.path().to_string();
            let path_and_query = req
                .uri
                .path_and_query()
                .map_or_else(|| path.clone(), |pq| pq.as_str().to_string());
            let effective_origin =
                effective_request_origin(&req.uri, &req.headers, self.state.cfg.external_scheme);
            (
                req.method.clone(),
                path,
                path_and_query,
                effective_origin,
                // Vary selection uses the end-to-end request that can reach
                // the origin, including on a synthesized validation exchange.
                headers::without_hop_by_hop(&req.headers),
                Directives::parse(&req.headers, policy::CACHE_CONTROL),
                req.headers.contains_key(AUTHORIZATION),
                req.headers.contains_key(RANGE),
                validation::has_client_conditional(&req.headers),
            )
        };

        // One process represents one public scheme. Origin-form requests
        // inherit that trusted deployment setting; absolute-form requests
        // must agree with it. Missing or malformed authority fails closed,
        // before cache lookup or invalidation can touch state.
        let (host, origin) = match effective_origin {
            Some(effective) => effective,
            None => {
                session.respond_error(400).await?;
                return Ok(true);
            }
        };

        // The edge answers these itself and never proxies them.
        if let Some(which) = wellknown::route(&path) {
            match which {
                WellKnown::Status => self.serve_status(session).await?,
                WellKnown::Invalidate => self.serve_invalidate(session).await?,
            }
            return Ok(true);
        }

        ctx.origin = origin;
        ctx.host = host;
        ctx.path_and_query = path_and_query;
        ctx.request_headers = request_headers;
        ctx.facts = RequestFacts {
            has_authorization: has_auth,
            no_store: req_cc.no_store,
        };

        if method != http::Method::GET && method != http::Method::HEAD {
            ctx.unsafe_method = !matches!(
                method.as_str(),
                "GET"
                    | "HEAD"
                    | "OPTIONS"
                    | "TRACE"
                    | "PRI"
                    | "PROPFIND"
                    | "QUERY"
                    | "REPORT"
                    | "SEARCH"
            );
            if ctx.unsafe_method {
                ctx.uri_invalidation = Some(key::sibling_keys(&ctx.origin, &ctx.path_and_query));
            }
            ctx.forwarded = true;
            ctx.status = CacheStatus::forwarded(Fwd::Method);
            // Every forwarded method is origin work and pays for capacity.
            return self.admit_to_origin(session, ctx).await;
        }

        ctx.is_head = method == http::Method::HEAD;
        ctx.never_leads = has_auth || has_range;
        let key = key::cache_key_for_origin(method.as_str(), &ctx.origin, &ctx.path_and_query);
        ctx.key = Some(key.clone());

        // A request that forbids storing anything must reach the origin,
        // and must not be served somebody else's collapsed response. So
        // must one carrying its own preconditions: the answer to
        // `If-None-Match` belongs to the client that asked, and this cache
        // does not get to substitute a representation it happens to hold
        // for the `304` the client was expecting. See the README,
        // "Client-supplied conditionals".
        if ctx.facts.no_store || client_conditional {
            ctx.forwarded = true;
            ctx.status = CacheStatus::forwarded(Fwd::Request);
            return self.admit_to_origin(session, ctx).await;
        }

        // `Cache-Control: no-cache` on the request forbids reuse *without
        // successful validation* — which is an instruction to validate, not
        // an instruction to refetch, whenever the edge holds validators
        // (RFC 9111 §5.2.1.4).
        if req_cc.no_cache {
            return self.no_cache_request(session, ctx, &key).await;
        }

        match self.lookup_or_collapse(session, ctx, &key).await? {
            Route::Served => Ok(true),
            // The flight leader (or a waiter told there is nothing to
            // collapse onto) is about to go upstream. It keeps its
            // leadership while it waits for capacity, so its followers stay
            // collapsed instead of stampeding past it.
            Route::Forward => self.admit_to_origin(session, ctx).await,
            Route::Validate => {
                // Same ladder as a plain forward — the flight is already
                // led, and capacity comes next — but what goes upstream is
                // conditional when the stored response has validators.
                if self.admit_to_origin(session, ctx).await? {
                    return Ok(true);
                }
                let candidate = match ctx.validation.take() {
                    Some(candidate) => candidate,
                    None => return Ok(false),
                };
                self.validate(session, ctx, &candidate).await
            }
            Route::CollapseTimeout => {
                // The fetch we joined is still running. Forwarding now
                // would put a second concurrent request for this key on the
                // origin — precisely the amplification §7.1 makes a MUST
                // not to cause — so this request ends here instead, with a
                // local deadline error. Its Cache-Status names neither a
                // forward nor `collapsed`: this request never went to the
                // origin, and RFC 9211 §2.6 reserves `collapsed` for a
                // response that was successfully reused.
                warn!(
                    "collapse wait expired for {} while the flight was still running; \
                     answering 504 rather than duplicating the origin request",
                    ctx.path_and_query
                );
                let status = CacheStatus::default().with_detail("collapse-timeout");
                self.write_local(session, 504, &status.to_string(), None)
                    .await?;
                Ok(true)
            }
            Route::Exhausted => {
                // Every round is spent and the origin still has nothing for
                // us. Forwarding the whole queue now would be exactly the
                // stampede this module exists to prevent, so answer from
                // what the edge already holds.
                if ctx.origin_failure_seen
                    && let Some(stale) = self.stale_fallback(ctx)
                {
                    // Served from store without this request going forward,
                    // and not the result of the flights it waited on (they
                    // failed): no `fwd`, no `collapsed`, and no `hit` claim
                    // that §3.4 rule 1 would have to weigh. The negative
                    // `ttl` and the detail say what it is.
                    let status = CacheStatus {
                        ttl: Some(ctx.stale_ttl),
                        ..CacheStatus::default()
                    }
                    .with_detail("stale-if-error");
                    Metrics::bump(&self.state.metrics.stale_served);
                    self.count_served(ctx);
                    self.write_stored(session, &stale, status).await?;
                } else {
                    // A local recovery-policy outcome, not an upstream
                    // answer: `503`, temporary, `no-store`, and labelled so
                    // nobody mistakes it for a status the origin sent.
                    let status = CacheStatus::default().with_detail("collapse-recovery-exhausted");
                    self.write_local(session, 503, &status.to_string(), None)
                        .await?;
                }
                Ok(true)
            }
        }
    }

    async fn upstream_peer(&self, _session: &mut Session, _ctx: &mut Ctx) -> Result<Box<HttpPeer>> {
        Ok(self.state.origin_peer())
    }

    async fn upstream_request_filter(
        &self,
        _session: &mut Session,
        upstream_request: &mut pingora::http::RequestHeader,
        ctx: &mut Ctx,
    ) -> Result<()> {
        upstream_request.set_version(http::Version::HTTP_11);
        for name in headers::fields_to_remove_on_forward(&upstream_request.headers) {
            upstream_request.remove_header(&name);
        }
        // Host is the validated routing authority, not a client-selected
        // hop option. Pingora has already prepared this exchange's framing.
        upstream_request.insert_header("Host", &ctx.host)?;
        ctx.request_headers = upstream_request.headers.clone();
        Metrics::bump(&self.state.metrics.origin_requests);
        // The fetch starts here, and only the *first* attempt counts: a
        // connection retry must not re-date work that began earlier.
        if ctx.fetch.is_none()
            && let Some(key) = &ctx.key
        {
            ctx.fetch = Some(self.state.cache.begin_fetch(key));
        }
        Ok(())
    }

    async fn upstream_response_filter(
        &self,
        _session: &mut Session,
        upstream_response: &mut ResponseHeader,
        ctx: &mut Ctx,
    ) -> Result<()> {
        headers::normalize_response(upstream_response)?;
        // RFC 9110 §15.2: an interim response (e.g. `103 Early Hints`) is
        // relayed, but it is not the response. Storage, the fence token, the
        // flight outcome and piggybacked invalidation belong to the final one.
        if upstream_response.status.is_informational() && upstream_response.status != 101 {
            return Ok(());
        }
        if let Some(fetch) = ctx.fetch.as_ref() {
            fetch.record_response(&upstream_response.headers);
        }
        let status = upstream_response.status.as_u16();
        ctx.status.fwd_status = Some(status);

        // Piggybacked invalidation (RFC 9875 §3): a response to an unsafe
        // request that traversed this cache names groups regardless of the
        // response status. A failed mutation may still have changed state;
        // conditioning this on 2xx/3xx would retain bytes the origin has
        // explicitly extinguished.
        if ctx.unsafe_method {
            self.apply_group_invalidation(&upstream_response.headers, ctx);
            if (200..400).contains(&status) {
                self.apply_uri_invalidation(ctx);
            }
        }

        if ctx.key.is_none() {
            ctx.fetch = None;
            ctx.release(Outcome::Uncacheable);
            return Ok(());
        }

        match evaluate_storage(ctx, status, &upstream_response.headers) {
            Ok(plan) => {
                let (clean, initial_age) =
                    prepare_for_storage(&upstream_response.headers, ctx.is_head);
                let declared_len = upstream_response
                    .headers
                    .get(CONTENT_LENGTH)
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.parse::<usize>().ok());

                // What this response would actually be charged, when the
                // origin declared enough for that to be knowable now.
                let stored_body_len = if ctx.is_head { Some(0) } else { declared_len };

                // Two ways to be too big to hold, and one word for both,
                // because from the client's side they are the same fact:
                // over `--max-body-bytes`, or charged more than
                // `--max-cache-bytes` allows the entire store. Answering
                // the second here rather than at storage time means the
                // body is never accumulated for a store that cannot happen,
                // and the `detail` is on the header the client actually
                // reads.
                if declared_len.is_some_and(|n| n > self.state.cfg.max_body_bytes)
                    || stored_body_len.is_some_and(|n| !self.budget_admits(ctx, &clean, Some(n)))
                {
                    ctx.status.detail = Some("too-large".into());
                    ctx.fetch = None;
                    ctx.release(Outcome::Uncacheable);
                    return Ok(());
                }

                // Streaming headers precede body completion and the actual
                // admission decision. Even a known length and unchanged Vary
                // cannot promise storage across a later schema transition.
                ctx.status.stored = false;
                ctx.initial_age = initial_age;
                ctx.store_headers = Some(clean);
                ctx.plan = Some(plan);

                if ctx.is_head {
                    // A `HEAD` response has no body, so `response_body_filter`
                    // is not a reliable place to commit it. Everything needed
                    // is already here.
                    self.finish_storage(ctx);
                }
            }
            Err(reason) => {
                ctx.status.detail = Some(reason.into());
                ctx.fetch = None;
                // Nothing to collapse onto: wake the waiters now, before
                // the body, so they pay for one header round trip and no
                // more. A failing origin gets one retrying waiter, not the
                // whole burst.
                ctx.release(unstored_outcome(status));
            }
        }
        Ok(())
    }

    async fn response_filter(
        &self,
        _session: &mut Session,
        upstream_response: &mut ResponseHeader,
        ctx: &mut Ctx,
    ) -> Result<()> {
        for name in headers::fields_to_remove_on_forward(&upstream_response.headers) {
            upstream_response.remove_header(&name);
        }
        if ctx.status.fwd.is_none() && !ctx.status.hit {
            ctx.status.fwd = Some(Fwd::Miss);
        }
        if let Some(value) = headers::header_value(&ctx.status.to_string()) {
            upstream_response.append_header(CACHE_STATUS, value)?;
        }
        Ok(())
    }

    fn response_body_filter(
        &self,
        _session: &mut Session,
        body: &mut Option<Bytes>,
        end_of_stream: bool,
        ctx: &mut Ctx,
    ) -> Result<Option<Duration>> {
        if end_of_stream {
            // The upstream body is complete, so this request has provably
            // stopped consuming origin capacity: give the budget back here
            // rather than at logging time. Everything after this point —
            // storing the body, writing to the client — is local work.
            ctx.permit = None;
        }

        if ctx.plan.is_some()
            && !ctx.body_too_large
            && let Some(chunk) = body.as_ref()
        {
            if ctx.body.len() + chunk.len() > self.state.cfg.max_body_bytes {
                ctx.body_too_large = true;
                ctx.body = BytesMut::new();
                ctx.fetch = None;
            } else {
                ctx.body.extend_from_slice(chunk);
            }
        }

        if end_of_stream {
            self.finish_storage(ctx);
        }
        Ok(None)
    }

    fn error_while_proxy(
        &self,
        peer: &HttpPeer,
        session: &mut Session,
        error: Box<Error>,
        _ctx: &mut Ctx,
        client_reused: bool,
    ) -> Box<Error> {
        let mut error = error.more_context(format!("Peer: {peer}"));
        // Once a connection exists, a write/read failure does not prove the
        // origin did not commit the request. Never replay an unsafe mutation.
        if session.req_header().method.is_idempotent() {
            error
                .retry
                .decide_reuse(client_reused && !session.as_ref().retry_buffer_truncated());
        } else {
            error.set_retry(false);
        }
        error
    }

    async fn fail_to_proxy(&self, session: &mut Session, e: &Error, ctx: &mut Ctx) -> FailToProxy {
        if let Some(stale) = self.stale_fallback(ctx)
            && session.response_written().is_none()
        {
            info!(
                "origin unreachable for {} ({e}); serving stale-if-error",
                ctx.path_and_query
            );
            let mut status = CacheStatus::forwarded(Fwd::Stale).with_detail("stale-if-error");
            status.ttl = Some(ctx.stale_ttl);
            // pingora tears the downstream connection down after a proxy
            // failure regardless of what we return here, so say so in the
            // response: a `Connection: keep-alive` we cannot honour leaves
            // the client with a dead pooled connection and a spurious error
            // on its *next* request.
            session.set_keepalive(None);
            if self.write_stored(session, &stale, status).await.is_ok() {
                Metrics::bump(&self.state.metrics.stale_served);
                Metrics::bump(&self.state.metrics.cache_hits);
                return FailToProxy {
                    error_code: stale.status,
                    can_reuse_downstream: false,
                };
            }
        }

        if ctx.saw_invalidated && session.response_written().is_none() {
            // We hold bytes for this key and are refusing to serve them,
            // which is a decision worth naming: an invalidated response
            // must be revalidated before reuse, and the origin that would
            // do the revalidating is unreachable. Fail closed, out loud.
            info!(
                "origin unreachable for {} ({e}); the stored copy is invalidated, so it is not served",
                ctx.path_and_query
            );
            let status = CacheStatus::forwarded(Fwd::Stale).with_detail("invalidated");
            session.set_keepalive(None);
            if self
                .write_error(session, 502, &status.to_string())
                .await
                .is_ok()
            {
                return FailToProxy {
                    error_code: 502,
                    can_reuse_downstream: false,
                };
            }
        }

        // The same mapping pingora's default uses, repeated rather than
        // delegated because the trait offers no way to call it.
        let code = match e.etype() {
            ErrorType::HTTPStatus(code) => *code,
            _ => match e.esource() {
                ErrorSource::Upstream => 502,
                ErrorSource::Downstream => match e.etype() {
                    ErrorType::WriteError | ErrorType::ReadError | ErrorType::ConnectionClosed => 0,
                    _ => 400,
                },
                ErrorSource::Internal | ErrorSource::Unset => 500,
            },
        };
        if code > 0 {
            // Pingora's own error page, plus this request's Cache-Status
            // (§3.4 rule 1 covers errors too): whatever forward it reached.
            let mut resp = pingora::protocols::http::ServerSession::generate_error(code);
            if let Some(value) = headers::header_value(&ctx.status.to_string()) {
                let _ = resp.append_header(CACHE_STATUS, value);
            }
            let _ = session.write_error_response(resp, Bytes::new()).await;
        }
        FailToProxy {
            error_code: code,
            can_reuse_downstream: false,
        }
    }

    async fn logging(&self, _session: &mut Session, e: Option<&Error>, ctx: &mut Ctx) {
        // Backstop: whatever happened, no waiter stays parked on us.
        if ctx.guard.is_some() {
            ctx.release(backstop_outcome(e));
        }
        // Backstop for the origin budget: a `HEAD`, an upstream reset, a
        // client that hung up mid-body — every path reaches this phase, and
        // capacity nobody is using is capacity somebody else needs. (`Ctx`
        // is dropped just after, which would do it anyway; being explicit
        // here makes the lifetime a stated rule rather than an accident of
        // where a struct happens to be freed.)
        ctx.permit = None;
        ctx.fetch = None;
    }
}

impl RadisEdge {
    /// Take a share of the origin concurrency budget for a request that is
    /// about to perform origin work.
    ///
    /// Returns the value `request_filter` should return: `false` to
    /// continue upstream, `true` when the request was shed locally and its
    /// response is already written.
    ///
    /// Called on every path that reaches the origin and on no path that
    /// does not. When admission is disabled the gate is not consulted at
    /// all, so the request keeps its previous shape exactly.
    async fn admit_to_origin(&self, session: &mut Session, ctx: &mut Ctx) -> Result<bool> {
        if !self.state.origin_gate.is_enabled() {
            return Ok(false);
        }
        match self.state.origin_gate.acquire().await {
            Ok(permit) => {
                Metrics::bump(&self.state.metrics.origin_admitted);
                if permit.was_queued() {
                    Metrics::bump(&self.state.metrics.origin_queued);
                }
                // Held in the context, so a pingora connection retry for
                // this same logical request reuses it instead of stacking a
                // second permit on top.
                ctx.permit = Some(permit);
                Ok(false)
            }
            Err(rejected) => {
                match rejected {
                    Rejected::Full => Metrics::bump(&self.state.metrics.origin_shed_full),
                    Rejected::Timeout => Metrics::bump(&self.state.metrics.origin_shed_timeout),
                }
                // Wake waiters without claiming an origin failure: being
                // shed locally must not arm stale-if-error.
                ctx.release(Outcome::NotFetched);
                info!(
                    "shedding {} locally ({}); the origin was not contacted",
                    ctx.path_and_query,
                    rejected.detail()
                );
                // No `fwd`: no forward happened. Claiming one would be a
                // lie about a request the origin never saw.
                let status = CacheStatus::default().with_detail(rejected.detail());
                self.write_local(session, 503, &status.to_string(), Some("1"))
                    .await?;
                Ok(true)
            }
        }
    }

    /// Look up, serve, or arrange to forward — collapsing along the way.
    async fn lookup_or_collapse(
        &self,
        session: &mut Session,
        ctx: &mut Ctx,
        key: &str,
    ) -> Result<Route> {
        // One deadline for every round this request waits through, not a
        // fresh `--collapse-wait-ms` per round: a request that is handed
        // from one failing flight to the next must still be answered within
        // the bound the operator configured.
        let wait_deadline = tokio::time::Instant::now() + self.state.cfg.collapse_wait;
        let mut rounds = 0;
        while rounds < MAX_COLLAPSE_ROUNDS {
            if tokio::time::Instant::now() >= wait_deadline {
                return Ok(Route::CollapseTimeout);
            }
            rounds += 1;
            // Whatever the previous round saw is stale news: the store may
            // have been refilled while this request waited — and, with a
            // discovery flight, the *schema* may have been learned since,
            // so selection is re-run from scratch every round rather than
            // carried over.
            ctx.validation = None;
            ctx.stale_candidate = None;
            ctx.stale_ttl = 0;
            let (flight, observation) = match self.state.cache.lookup(key, &ctx.request_headers) {
                Lookup::Miss => {
                    // Nothing is stored, so the schema is unknown and no
                    // selector exists yet. One fetch discovers it for the
                    // whole burst.
                    ctx.vary = None;
                    ctx.selector = None;
                    ctx.miss_reason = Some(Fwd::Miss);
                    (
                        FlightKey::Discovery(key.to_string()),
                        CollapseObservation::Miss,
                    )
                }
                Lookup::VaryMiss { vary, selector } => {
                    // The resource is held; this representation is not. A
                    // distinct thing to say, and RFC 9211 has a token for
                    // it.
                    debug!("{key}: no stored variant for {}", selector.describe(&vary));
                    ctx.vary = Some(vary.clone());
                    ctx.miss_reason = Some(Fwd::VaryMiss);
                    ctx.selector = Some(selector.clone());
                    (
                        FlightKey::Variant(key.to_string(), vary.clone(), selector.clone()),
                        CollapseObservation::VaryMiss(vary, selector),
                    )
                }
                Lookup::Hit(hit) => {
                    ctx.saw_invalidated |= hit.invalidated;
                    ctx.vary = Some(hit.vary.clone());
                    ctx.selector = Some(hit.selector.clone());
                    match hit.usability {
                        Usability::Fresh => {
                            let status = ctx.served_status(hit.ttl_remaining, None);
                            self.count_served(ctx);
                            self.write_stored(session, &hit.entry, status).await?;
                            return Ok(Route::Served);
                        }
                        Usability::StaleWhileRevalidate => {
                            // The job leads this selector's flight. A changed
                            // Vary schema can also retire the resource's old
                            // representation family.
                            revalidate::spawn(
                                Arc::clone(&self.state),
                                revalidate::Job {
                                    key: key.to_string(),
                                    vary: hit.vary.clone(),
                                    selector: hit.selector.clone(),
                                    host: ctx.host.clone(),
                                    path_and_query: ctx.path_and_query.clone(),
                                    is_head: ctx.is_head,
                                    stale: Arc::clone(&hit.entry),
                                },
                            );
                            let status = ctx
                                .served_status(hit.ttl_remaining, Some("stale-while-revalidate"));
                            Metrics::bump(&self.state.metrics.stale_served);
                            self.count_served(ctx);
                            self.write_stored(session, &hit.entry, status).await?;
                            return Ok(Route::Served);
                        }
                        Usability::StaleIfErrorOnly => {
                            // Not servable yet — but if the origin lets us
                            // down, this is the answer. It is *this*
                            // representation and can be no other: it came
                            // out of a lookup that matched this request's
                            // own selector, so there is no path by which a
                            // sibling's bytes could stand in for it.
                            ctx.stale_candidate = Some(Arc::clone(&hit.entry));
                            ctx.stale_ttl = hit.ttl_remaining;
                            // Own this exchange even without validators. A
                            // failing response must be discarded before we
                            // write the complete stale body; its framing or
                            // completion cannot control local fallback.
                            ctx.validation =
                                Some(Candidate::new(&hit.entry, &hit.selector, Fwd::Stale));
                        }
                        Usability::Unusable => {
                            // Expired past every window, invalidated, or
                            // held under `no-cache`: all three are the same
                            // question for the origin, and the retained
                            // bytes are the reason to ask it cheaply.
                            ctx.validation = candidate(&hit.entry, &hit.selector, Fwd::Stale);
                        }
                    }
                    (
                        FlightKey::Variant(key.to_string(), hit.vary.clone(), hit.selector.clone()),
                        CollapseObservation::Hit(Arc::clone(&hit.entry)),
                    )
                }
            };

            let joined = if ctx.never_leads {
                // Not equivalent to the ordinary requests for this key
                // (§7.1): wait on their flight if one is running, otherwise
                // go alone, outside the registry, so that ordinary requests
                // arriving meanwhile still collapse onto one of their own.
                match self.state.collapser.existing(&flight) {
                    Some(flight) => Join::Wait(flight),
                    None => return Ok(forward_alone(ctx)),
                }
            } else {
                self.state.collapser.join(&flight)
            };
            match joined {
                Join::Lead(mut guard) => {
                    // A previous leader can change the cache and remove its
                    // flight between our lookup and join. Acquiring the next
                    // flight then does not prove that the old miss still
                    // exists. Recheck while holding leadership: only the two
                    // matching observation below still needs this flight.
                    let current = self.state.cache.lookup(key, &ctx.request_headers);
                    if !observation.still_matches(&current) {
                        guard.set_outcome(if matches!(current, Lookup::Hit(_)) {
                            Outcome::Stored
                        } else {
                            Outcome::NotFetched
                        });
                        drop(guard);
                        continue;
                    }
                    ctx.guard = Some(guard);
                    ctx.forwarded = true;
                    if ctx.validation.is_some() {
                        ctx.status = CacheStatus::forwarded(Fwd::Stale);
                        return Ok(Route::Validate);
                    }
                    ctx.status = CacheStatus::forwarded(ctx.fwd_reason());
                    return Ok(Route::Forward);
                }
                Join::Wait(joined_flight) => {
                    let equivalent = joined_flight.matches(&flight);
                    debug!("waiting for origin flight equivalent={equivalent}");
                    ctx.waited = true;
                    match tokio::time::timeout_at(wait_deadline, joined_flight.wait()).await {
                        Ok(_) if !equivalent => {
                            // A different representation cannot establish this one's
                            // failure or uncacheability. Reselect under the same deadline.
                            rounds -= 1;
                        }
                        Ok(Outcome::Failed) => {
                            ctx.origin_failure_seen = true;
                        }
                        Ok(Outcome::Stored | Outcome::NotFetched | Outcome::Pending) => {
                            // Loop: either the entry is there now, or
                            // exactly one of us becomes the next leader.
                        }
                        Ok(Outcome::Uncacheable) => {
                            // There is nothing to collapse onto, and no
                            // flight to lead: go alone, unconditionally.
                            return Ok(forward_alone(ctx));
                        }
                        Err(_elapsed) => {
                            // Deliberately *not* a forward. The flight is
                            // still live — `wait` only returns when the
                            // leader's guard drops — so going upstream here
                            // would mean two concurrent origin requests for
                            // one key. See `Route::CollapseTimeout`.
                            return Ok(Route::CollapseTimeout);
                        }
                    }
                }
            }
        }
        Ok(Route::Exhausted)
    }

    /// `Cache-Control: no-cache` on the request: forward, conditionally if
    /// this cache holds validators for the key.
    ///
    /// Unlike every other validation this request does **not** join the
    /// single-flight registry. A `no-cache` request may not be satisfied by
    /// a stored response "without successful validation on the origin", and
    /// consuming somebody else's in-flight answer is precisely that. It
    /// forwards on its own behalf, exactly as it did before this cache
    /// could validate anything — the only change is that the forward now
    /// carries preconditions when there are any to carry, so the origin can
    /// answer `304` and spare the body.
    async fn no_cache_request(
        &self,
        session: &mut Session,
        ctx: &mut Ctx,
        key: &str,
    ) -> Result<bool> {
        let found = match self.state.cache.lookup(key, &ctx.request_headers) {
            Lookup::Hit(hit) => {
                ctx.saw_invalidated |= hit.invalidated;
                ctx.vary = Some(hit.vary.clone());
                ctx.selector = Some(hit.selector.clone());
                Some(Candidate::new(&hit.entry, &hit.selector, Fwd::Request))
            }
            Lookup::VaryMiss { vary, selector } => {
                ctx.vary = Some(vary);
                ctx.selector = Some(selector);
                None
            }
            Lookup::Miss => None,
        };

        ctx.forwarded = true;
        ctx.status = CacheStatus::forwarded(Fwd::Request);
        if self.admit_to_origin(session, ctx).await? {
            return Ok(true);
        }
        match found {
            Some(candidate) => self.validate(session, ctx, &candidate).await,
            None => Ok(false),
        }
    }

    /// Ask the origin whether a stored representation is still current, and
    /// answer the client from whatever comes back.
    ///
    /// Returns `true` when the client's response has been written here, and
    /// `false` when the request should carry on up the ordinary proxy path
    /// — which is what happens whenever the conditional answer turns out
    /// not to be usable (an outranked `304`, most importantly).
    async fn validate(
        &self,
        session: &mut Session,
        ctx: &mut Ctx,
        candidate: &Candidate,
    ) -> Result<bool> {
        match self.conditional_exchange(session, ctx, candidate).await {
            Ok(done) => Ok(done),
            Err(e) => {
                // The origin could not be reached, or the exchange broke.
                // The rules are the ones an unconditional forward would
                // have met, and they are not the same for the two kinds of
                // unusable entry — see `fail_to_proxy`.
                if *e.esource() == ErrorSource::Downstream || session.response_written().is_some() {
                    // Downstream failure is not evidence for SIE. Already committed to a response; nothing to salvage.
                    return Err(e);
                }
                if let Some(stale) = self.stale_fallback(ctx) {
                    info!(
                        "validation of {} failed ({e}); serving stale-if-error",
                        ctx.path_and_query
                    );
                    let mut status =
                        CacheStatus::forwarded(candidate.fwd).with_detail("stale-if-error");
                    status.ttl = Some(ctx.stale_ttl);
                    ctx.release(Outcome::Failed);
                    ctx.permit = None;
                    Metrics::bump(&self.state.metrics.stale_served);
                    Metrics::bump(&self.state.metrics.cache_hits);
                    self.write_stored(session, &stale, status).await?;
                    return Ok(true);
                }
                warn!(
                    "validation of {} failed ({e}); the stored copy may not be served",
                    ctx.path_and_query
                );
                let mut status = CacheStatus::forwarded(candidate.fwd);
                if ctx.saw_invalidated {
                    status = status.with_detail("invalidated");
                }
                ctx.release(Outcome::Failed);
                ctx.permit = None;
                self.write_error(session, 502, &status.to_string()).await?;
                Ok(true)
            }
        }
    }

    /// The exchange itself: build the conditional request, send it, and
    /// dispatch on what the origin said.
    ///
    /// Ordering is the same as the proxy path's, for the same reason: the
    /// validators go on immediately before the request leaves, and the
    /// invalidation fence opens at that moment and not a step earlier.
    async fn conditional_exchange(
        &self,
        session: &mut Session,
        ctx: &mut Ctx,
        candidate: &Candidate,
    ) -> Result<bool> {
        let method = if ctx.is_head { "HEAD" } else { "GET" };
        let req = validation::conditional_request(
            method,
            &ctx.path_and_query,
            &ctx.host,
            Some(&ctx.request_headers),
            &candidate.validators,
        )?;

        let peer = self.state.origin_peer();
        let (mut upstream, _reused) = self.state.connect_origin(&peer).await?;
        Metrics::bump(&self.state.metrics.origin_requests);

        // From here on, an accepted invalidation naming this entry outranks
        // whatever the origin is about to say.
        let fetch = self
            .state
            .cache
            .begin_fetch(ctx.key.as_deref().unwrap_or_default());
        let sent_headers = req.headers.clone();
        upstream.write_request_header(req).await?;
        upstream.finish_request_body().await?;
        validation::read_final_response_header(&mut upstream).await?;

        let Some(mut resp) = upstream.response_header().cloned() else {
            return Err(Error::explain(
                ErrorType::InvalidHTTPHeader,
                "the origin closed the connection without answering the validation",
            ));
        };
        headers::normalize_response(&mut resp)?;
        fetch.record_response(&resp.headers);
        let status = resp.status.as_u16();
        ctx.status.fwd_status = Some(status);

        if status == 304 {
            if candidate.validators.is_empty() {
                return Err(Error::explain(
                    ErrorType::InvalidHTTPHeader,
                    "the origin returned 304 to an unconditional request",
                ));
            }
            // A `304` has no body by definition; drain anyway so the
            // connection can go back in the pool.
            while upstream.read_response_body().await?.is_some() {}
            self.state
                .connector
                .release_http_session(upstream, &*peer, Some(Duration::from_secs(30)))
                .await;
            // The permit is deliberately *not* released here. A `304` whose
            // merged metadata changes the `Vary` schema turns this into a
            // two-exchange sequence, and the second exchange is the same
            // logical request performing the same origin work: it keeps the
            // capacity it was already admitted with rather than queueing
            // again behind itself.
            let done = self
                .apply_not_modified(session, ctx, candidate, &resp.headers, fetch)
                .await;
            ctx.permit = None;
            if done? {
                return Ok(true);
            }

            // A fenced, superseded, or no-longer-storable `304` cannot
            // answer the client. The unconditional fallback is a new
            // origin exchange, so after releasing the conditional
            // exchange's permit it must enter through the normal gate just
            // like every other foreground fetch. In particular, returning
            // `false` directly here would let that fallback reach Pingora's
            // ordinary proxy path while the gate believed the capacity was
            // free for somebody else.
            return self.admit_to_origin(session, ctx).await;
        }

        // A failing origin cannot make an *ordinarily* stale copy servable
        // by itself; the window the origin declared in advance does that
        // (RFC 5861 §4). The fallback recheck also catches invalidation or
        // window expiry that occurred while the conditional exchange waited.
        if status >= 500
            && let Some(stale) = self.stale_fallback(ctx)
        {
            info!(
                "the origin returned {status} to a validation of {}; serving stale-if-error",
                ctx.path_and_query
            );
            let mut status = CacheStatus::forwarded(candidate.fwd).with_detail("stale-if-error");
            status.fwd_status = ctx.status.fwd_status;
            status.ttl = Some(ctx.stale_ttl);
            // The error body is not reused. Close the physical upstream
            // before returning its capacity and writing to a slow client.
            drop(upstream);
            ctx.release(Outcome::Failed);
            ctx.permit = None;
            Metrics::bump(&self.state.metrics.stale_served);
            Metrics::bump(&self.state.metrics.cache_hits);
            self.write_stored(session, &stale, status).await?;
            return Ok(true);
        }

        self.relay_upstream(
            session,
            ctx,
            upstream,
            &peer,
            &resp,
            &sent_headers,
            fetch,
            candidate,
        )
        .await
    }

    /// A `304`: the stored bytes are the answer, if nothing outranks them.
    async fn apply_not_modified(
        &self,
        session: &mut Session,
        ctx: &mut Ctx,
        candidate: &Candidate,
        fresh: &HeaderMap,
        fetch: Fetch,
    ) -> Result<bool> {
        let key = ctx.key.clone().unwrap_or_default();
        let outcome = validation::apply_not_modified(
            &self.state,
            &key,
            &candidate.selector,
            &candidate.entry,
            fresh,
            ctx.is_head,
            &fetch,
        );
        drop(fetch);
        match outcome {
            NotModified::Refreshed { ttl, entry } => {
                let mut status = CacheStatus::forwarded(candidate.fwd);
                status.fwd_status = Some(304);
                status.ttl = Some(ttl);
                // The origin session is already back in the pool. Local
                // replay, however slow, consumes no origin capacity.
                ctx.permit = None;
                ctx.release(Outcome::Stored);
                self.count_served(ctx);
                self.write_stored(session, &entry, status).await?;
                Ok(true)
            }
            NotModified::Fenced => {
                // The coherence law: the `304` answers a question asked
                // before the invalidation was accepted, so it may not make
                // anything servable. The client still needs an answer, and
                // the only honest one now is a full fetch begun *after* the
                // invalidation — which is exactly what continuing up the
                // proxy path produces.
                info!(
                    "{key}: an invalidation landed while this validation was in flight; \
                     the 304 is discarded and the representation refetched"
                );
                Ok(false)
            }
            NotModified::Superseded => {
                debug!("{key}: the entry changed under this validation; refetching");
                Ok(false)
            }
            NotModified::UnmatchedValidator => {
                ctx.status.detail = Some("validation-mismatch".into());
                self.unconditional_refetch(session, ctx, candidate).await
            }
            NotModified::SchemaChanged => {
                // The origin certified these bytes *and* changed what a
                // representation of this resource is, in one answer. The
                // certification cannot be applied — there would be nothing
                // to apply it to under the new schema — so the honest next
                // step is one unconditional full response, which is the
                // only thing that can install a representation under it.
                info!(
                    "{key}: the origin's 304 declares a different Vary; taking one \
                     unconditional response to settle the new schema"
                );
                ctx.status.detail = Some("vary-schema-change".into());
                self.unconditional_refetch(session, ctx, candidate).await
            }
            NotModified::Dropped(reason) => {
                debug!("{key} is no longer storable ({reason}); refetching");
                ctx.status.detail = Some(reason.into());
                Ok(false)
            }
        }
    }

    /// The second half of a `304`-changed-`Vary` sequence: **one**
    /// unconditional full fetch, never a loop.
    ///
    /// Four things are deliberate here.
    ///
    /// - **The flight leadership is kept.** The followers collapsed behind
    ///   this request stay collapsed; releasing them so they could discover
    ///   the new schema for themselves would turn one schema transition
    ///   into a burst of them.
    /// - **The admission permit is kept.** This is the same logical
    ///   request, still doing origin work it was already admitted for. It
    ///   does not go back through the gate to queue behind itself.
    /// - **A new [`Fetch`] token is taken, immediately before the request
    ///   leaves.** This is new work with later authority, and an
    ///   invalidation accepted before this new exchange begins does not
    ///   fence it. Reusing the first exchange's token would date this
    ///   response to before a change it actually happened after.
    /// - **Both exchanges are counted.** Two origin requests happened, and
    ///   `origin_requests` says two.
    ///
    /// It is bounded by construction: this function issues exactly one
    /// unconditional request and never calls itself.
    async fn unconditional_refetch(
        &self,
        session: &mut Session,
        ctx: &mut Ctx,
        candidate: &Candidate,
    ) -> Result<bool> {
        let key = ctx.key.clone().unwrap_or_default();
        let method = if ctx.is_head { "HEAD" } else { "GET" };
        // No validators: an unconditional request is the point. The client's
        // own fields go up unchanged, so whatever the new schema selects on
        // is present to select with.
        let req = validation::conditional_request(
            method,
            &ctx.path_and_query,
            &ctx.host,
            Some(&ctx.request_headers),
            &Validators::default(),
        )?;

        let peer = self.state.origin_peer();
        let (mut upstream, _reused) = self.state.connect_origin(&peer).await?;
        Metrics::bump(&self.state.metrics.origin_requests);

        let fetch = self.state.cache.begin_fetch(&key);
        let sent_headers = req.headers.clone();
        upstream.write_request_header(req).await?;
        upstream.finish_request_body().await?;
        validation::read_final_response_header(&mut upstream).await?;

        let Some(mut resp) = upstream.response_header().cloned() else {
            return Err(Error::explain(
                ErrorType::InvalidHTTPHeader,
                "the origin closed the connection without answering the schema refetch",
            ));
        };
        headers::normalize_response(&mut resp)?;
        fetch.record_response(&resp.headers);
        ctx.status.fwd_status = Some(resp.status.as_u16());
        if resp.status.as_u16() == 304 {
            return Err(Error::explain(
                ErrorType::InvalidHTTPHeader,
                "the origin returned 304 to an unconditional refetch",
            ));
        }
        self.relay_upstream(
            session,
            ctx,
            upstream,
            &peer,
            &resp,
            &sent_headers,
            fetch,
            candidate,
        )
        .await
    }

    /// Complete a bounded storable validation response before replaying it.
    /// Nonstorable or over-limit responses retain streaming behavior.
    ///
    /// The storage decision is `evaluate_storage`'s and the storage itself
    /// is [`validation::store_replacement`]'s — the same two pieces of code
    /// the proxied path uses. What is written here is the plumbing pingora
    /// would otherwise have done: framing, chunks, and a bounded body buffer.
    /// Slow downstream replay cannot retain completed storable origin work.
    #[allow(clippy::too_many_arguments)]
    async fn relay_upstream(
        &self,
        session: &mut Session,
        ctx: &mut Ctx,
        mut upstream: ClientSession,
        peer: &HttpPeer,
        resp: &ResponseHeader,
        sent_headers: &HeaderMap,
        fetch: Fetch,
        validated: &Candidate,
    ) -> Result<bool> {
        let mut fetch = Some(fetch);
        let key = ctx.key.clone().unwrap_or_default();
        let status = resp.status.as_u16();
        let storable = match evaluate_storage(ctx, status, &resp.headers) {
            Ok(_plan) => true,
            Err(reason) => {
                ctx.status.detail = Some(reason.into());
                // A `200` the policy refuses is the origin saying this
                // resource is no longer storable, so the copy we were
                // validating stops being a revalidation candidate too —
                // unless the reason was about *this request* rather than
                // the response, in which case the entry is still perfectly
                // good for every other client.
                //
                // Any other status is not that statement. An origin that is
                // merely failing, or that answered `404` to a conditional
                // request, must not cost us bytes we are holding precisely
                // so that a later validation can be cheap (§3.3.6 rule 3).
                if status == 200 && !policy::is_request_scoped(reason) {
                    // The whole family, not one variant: "this resource is
                    // no longer storable" is a statement about the
                    // resource, and leaving siblings behind under a schema
                    // the origin has stopped honouring would be worse than
                    // losing the hits.
                    self.state
                        .cache
                        .remove_if_same(&key, &validated.selector, &validated.entry);
                }
                // Nothing to collapse onto: let the waiters go now, at the
                // header, rather than after a body they cannot use. A
                // failing origin gets one retrying waiter, not the burst.
                ctx.release(unstored_outcome(status));
                false
            }
        };

        let declared_len = resp
            .headers
            .get(CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<usize>().ok());
        let stored_body_len = if ctx.is_head { Some(0) } else { declared_len };
        // Same two ways of being too big to hold as the proxied path, under
        // the same word. The budget question is only meaningful once
        // `evaluate_storage` has filled in the groups and schema this
        // response would be stored under, hence `storable &&`.
        let mut over_cap = declared_len.is_some_and(|n| n > self.state.cfg.max_body_bytes)
            || (storable
                && stored_body_len.is_some_and(|n| {
                    !self.budget_admits(
                        ctx,
                        // The exact header block `store_replacement` will
                        // hand the store, so this asks the budget about the
                        // same bytes.
                        &prepare_for_storage(&resp.headers, ctx.is_head).0,
                        Some(n),
                    )
                }));
        if over_cap {
            ctx.status.detail = Some("too-large".into());
        }
        if !storable || over_cap {
            fetch = None;
        }
        // Admission follows this streamed header; it is not an observed
        // result yet, so omit the optional `stored` parameter.
        ctx.status.stored = false;

        // Whether a body can follow at all (RFC 9110 §6.4.1): a `HEAD`
        // response, an informational one and a `204` never have one, and
        // must not be given framing that says otherwise.
        let may_have_body =
            !ctx.is_head && status != 204 && status != 304 && !(100..200).contains(&status);

        let mut out = ResponseHeader::build(status, Some(resp.headers.len() + 2))?;
        for (name, value) in &headers::without_hop_by_hop(&resp.headers) {
            out.append_header(name.clone(), value.clone())?;
        }
        if may_have_body && declared_len.is_none() {
            // The upstream framing was hop-by-hop and has been stripped;
            // this connection needs its own.
            out.insert_header(http::header::TRANSFER_ENCODING, "chunked")?;
        }
        if let Some(value) = headers::header_value(&ctx.status.to_string()) {
            out.append_header(CACHE_STATUS, value)?;
        }
        // Finish a bounded, storable replacement before any downstream write.
        // A slow or disconnected leader must not own the completed origin work
        // or prevent another reader from using the replacement.
        let mut body = BytesMut::new();
        let mut overflow = None;
        if storable && !over_cap && may_have_body {
            while let Some(chunk) = upstream
                .read_response_body()
                .await
                .map_err(Error::into_up)?
            {
                if chunk.len() > self.state.cfg.max_body_bytes.saturating_sub(body.len()) {
                    over_cap = true;
                    fetch = None;
                    overflow = Some(chunk);
                    break;
                }
                body.extend_from_slice(&chunk);
            }
        }
        if !storable || over_cap {
            ctx.release(unstored_outcome(status));
            session
                .write_response_header(Box::new(out), ctx.is_head)
                .await
                .map_err(Error::into_down)?;
            if may_have_body {
                if !body.is_empty() {
                    session
                        .write_response_body(Some(body.freeze()), false)
                        .await
                        .map_err(Error::into_down)?;
                }
                if let Some(chunk) = overflow {
                    session
                        .write_response_body(Some(chunk), false)
                        .await
                        .map_err(Error::into_down)?;
                }
                while let Some(chunk) = upstream
                    .read_response_body()
                    .await
                    .map_err(Error::into_up)?
                {
                    session
                        .write_response_body(Some(chunk), false)
                        .await
                        .map_err(Error::into_down)?;
                }
                session
                    .write_response_body(None, true)
                    .await
                    .map_err(Error::into_down)?;
            }
            self.state
                .connector
                .release_http_session(upstream, peer, Some(Duration::from_secs(30)))
                .await;
            ctx.permit = None;
            return Ok(true);
        }
        self.state
            .connector
            .release_http_session(upstream, peer, Some(Duration::from_secs(30)))
            .await;
        ctx.permit = None;
        let body = body.freeze();

        match validation::store_replacement(
            &self.state,
            &key,
            sent_headers,
            ctx.facts,
            ctx.is_head,
            &resp.headers,
            body.clone(),
            fetch
                .as_ref()
                .expect("storable response retains its fetch token"),
        ) {
            Replacement::Stored => ctx.release(Outcome::Stored),
            Replacement::SchemaSuperseded => {
                info!(
                    "{key}: another fetch redefined this resource's representations while \
                     this one was in flight; it is served but not stored"
                );
                ctx.release(Outcome::Uncacheable);
            }
            Replacement::Fenced => {
                info!(
                    "{key}: an invalidation landed while this validation was in flight; \
                     the replacement is stored as invalidated, not fresh"
                );
                ctx.release(Outcome::Stored);
            }
            Replacement::NotStorable(reason) => {
                debug!("{key} was not stored ({reason})");
                ctx.release(Outcome::Uncacheable);
            }
        }
        session
            .write_response_header(Box::new(out), ctx.is_head)
            .await
            .map_err(Error::into_down)?;
        if may_have_body {
            session
                .write_response_body(Some(body), true)
                .await
                .map_err(Error::into_down)?;
        }
        Ok(true)
    }

    /// Count a response answered out of the store.
    fn count_served(&self, ctx: &Ctx) {
        Metrics::bump(&self.state.metrics.cache_hits);
        if ctx.waited && !ctx.forwarded {
            Metrics::bump(&self.state.metrics.collapsed);
        }
    }

    /// Apply RFC 9111 §4.4's invalidation of the request URI itself.
    fn apply_uri_invalidation(&self, ctx: &Ctx) {
        if let Some(keys) = &ctx.uri_invalidation {
            for k in keys {
                self.state.cache.invalidate_key(k);
            }
        }
    }

    /// Apply a piggybacked `Cache-Group-Invalidation` within the requesting
    /// URI origin's namespace.
    fn apply_group_invalidation(&self, response_headers: &HeaderMap, ctx: &Ctx) {
        match read_cache_group_invalidation(response_headers) {
            Groups::None => {}
            Groups::Declared(groups) => {
                let marked = self.state.cache.invalidate_groups(&ctx.origin, &groups);
                Metrics::add(&self.state.metrics.invalidations, groups.len() as u64);
                info!(
                    "piggybacked invalidation of {groups:?} in {} invalidated {marked} stored responses",
                    ctx.origin
                );
            }
            Groups::Malformed(why) => {
                warn!("ignoring a malformed {CACHE_GROUP_INVALIDATION} on a response: {why}");
            }
        }
    }

    /// Commit the accumulated body, then let the waiters go.
    fn finish_storage(&self, ctx: &mut Ctx) {
        let fetch = ctx.fetch.take();
        let (Some(plan), Some(headers), Some(key)) =
            (ctx.plan.take(), ctx.store_headers.take(), ctx.key.clone())
        else {
            ctx.release(Outcome::Uncacheable);
            return;
        };
        if ctx.body_too_large {
            debug!("{key} exceeded --max-body-bytes; not stored");
            ctx.release(Outcome::Uncacheable);
            return;
        }
        let Some(fetch) = fetch.as_ref() else {
            // Unreachable in practice: a response can only exist because
            // `upstream_request_filter` ran. Storing without a fence would
            // be exactly the bug the fence exists to prevent, so decline.
            warn!("{key} produced a response with no fetch token; not stored");
            ctx.release(Outcome::Uncacheable);
            return;
        };

        let body = if ctx.is_head {
            Bytes::new()
        } else {
            std::mem::take(&mut ctx.body).freeze()
        };
        let stored_at = Instant::now();
        let admission = self.state.cache.store(
            &key,
            &ctx.request_headers,
            &ctx.store_vary,
            StoredResponse {
                status: 200,
                headers,
                body,
                is_head: ctx.is_head,
                authorization_used: ctx.facts.has_authorization,
                stored_at,
                initial_age: fetch.initial_age_at(ctx.initial_age, stored_at),
                ttl: plan.ttl,
                swr: plan.swr,
                sie: plan.sie,
                must_revalidate: plan.must_revalidate,
                requires_validation: plan.requires_validation,
                groups: std::mem::take(&mut ctx.store_groups),
            },
            fetch,
        );
        match admission {
            Admission::Admitted => {}
            Admission::Fenced => info!(
                "{key}: an invalidation landed while this fetch was in flight; \
                 stored as invalidated, not fresh"
            ),
            Admission::SchemaSuperseded => {
                info!(
                    "{key}: another fetch redefined this resource's representations while \
                     this one was in flight; it is served but not stored"
                );
                ctx.release(Outcome::Uncacheable);
                return;
            }
            Admission::TooLarge => {
                info!(
                    "{key}: this response alone is charged more than --max-cache-bytes; \
                     it is served but not stored"
                );
                ctx.release(Outcome::Uncacheable);
                return;
            }
        }
        ctx.status.stored = true;
        ctx.release(Outcome::Stored);
    }

    /// Will the byte budget accept a response of this shape at all?
    ///
    /// Asked at response-header time, with the same function
    /// [`Cache::store`] will use under the lock, to avoid buffering a body
    /// that cannot fit. Passing this check does not guarantee later admission.
    fn budget_admits(&self, ctx: &Ctx, headers: &HeaderMap, body_len: Option<usize>) -> bool {
        let (Some(key), Some(body_len)) = (ctx.key.as_deref(), body_len) else {
            return false;
        };
        let selector = Selector::for_request(&ctx.store_vary, &ctx.request_headers);
        self.state.cache.admits_bytes(cache::accounted_bytes(
            key,
            &selector,
            headers,
            body_len,
            &ctx.store_groups,
        ))
    }

    /// Check a remembered error fallback against current cache state.
    fn stale_fallback(&self, ctx: &mut Ctx) -> Option<Arc<StoredResponse>> {
        let key = ctx.key.as_deref()?;
        let expected = ctx.stale_candidate.as_ref()?;
        match self
            .state
            .cache
            .stale_if_error(key, &ctx.request_headers, expected)
        {
            Some((entry, ttl)) => {
                ctx.stale_ttl = ttl;
                Some(entry)
            }
            None => {
                ctx.saw_invalidated |= matches!(
                    self.state.cache.lookup(key, &ctx.request_headers),
                    Lookup::Hit(hit) if hit.invalidated
                );
                ctx.stale_candidate = None;
                None
            }
        }
    }

    /// Build the downstream header block for a stored response.
    fn stored_header(&self, entry: &StoredResponse, status: CacheStatus) -> Result<ResponseHeader> {
        let mut resp = ResponseHeader::build(entry.status, Some(entry.headers.len() + 3))?;
        for (name, value) in &entry.headers {
            resp.append_header(name.clone(), value.clone())?;
        }
        // RFC 9111 §5.1: a cache must tell the client how old this is.
        let age = entry.age_at(Instant::now()).as_secs();
        resp.insert_header("Age", age.to_string())?;
        if !entry.is_head {
            resp.insert_header(CONTENT_LENGTH, entry.body.len().to_string())?;
        }
        if let Some(value) = headers::header_value(&status.to_string()) {
            resp.append_header(CACHE_STATUS, value)?;
        }
        Ok(resp)
    }

    /// Write a stored response downstream.
    async fn write_stored(
        &self,
        session: &mut Session,
        entry: &StoredResponse,
        status: CacheStatus,
    ) -> Result<()> {
        let resp = self.stored_header(entry, status)?;
        session
            .write_response_header(Box::new(resp), entry.is_head)
            .await?;
        if !entry.is_head {
            session
                .write_response_body(Some(entry.body.clone()), true)
                .await?;
        }
        Ok(())
    }

    /// `GET /.well-known/radis/status`: the counters, unauthenticated.
    async fn serve_status(&self, session: &mut Session) -> Result<()> {
        if !matches!(
            session.req_header().method,
            http::Method::GET | http::Method::HEAD
        ) {
            let mut resp = ResponseHeader::build(405, Some(3))?;
            resp.insert_header(http::header::ALLOW, "GET, HEAD")?;
            resp.insert_header(CONTENT_LENGTH, "0")?;
            resp.insert_header(http::header::CACHE_CONTROL, "no-store")?;
            session.write_response_header(Box::new(resp), true).await?;
            return Ok(());
        }
        let body = self
            .state
            .metrics
            .snapshot_json(self.state.cache.len() as u64);
        let mut resp = ResponseHeader::build(200, Some(3))?;
        resp.insert_header(http::header::CONTENT_TYPE, "application/json")?;
        resp.insert_header(CONTENT_LENGTH, body.len().to_string())?;
        resp.insert_header(http::header::CACHE_CONTROL, "no-store")?;
        let head = session.req_header().method == http::Method::HEAD;
        session.write_response_header(Box::new(resp), head).await?;
        if head {
            return Ok(());
        }
        session
            .write_response_body(Some(Bytes::from(body)), true)
            .await?;
        Ok(())
    }

    /// `POST /.well-known/radis/invalidate`: the profile's out-of-band
    /// binding (§5).
    async fn serve_invalidate(&self, session: &mut Session) -> Result<()> {
        let (method, authorization, groups_header, origin_header) = {
            let req = session.req_header();
            (
                req.method.as_str().to_string(),
                // `Authorization` is not list-valued: unlike
                // `Cache-Group-Invalidation` below, more than one field
                // line is never combined — see `headers::single_field`'s
                // docs for why treating it as unauthenticated instead
                // matters.
                headers::single_field(&req.headers, "authorization").map(str::to_owned),
                headers::combined_field(&req.headers, CACHE_GROUP_INVALIDATION),
                // `RADIS-Invalidation-Origin` is an sf-string Item, not a
                // List — the same non-combining discipline as
                // `Authorization` applies (headers::RADIS_INVALIDATION_ORIGIN
                // docs).
                headers::single_field(&req.headers, headers::RADIS_INVALIDATION_ORIGIN)
                    .map(str::to_owned),
            )
        };

        let decision = wellknown::decide_invalidate(
            self.state.cfg.auth_token.as_deref(),
            &self.state.cfg.invalidate_origins,
            &method,
            authorization.as_deref(),
            groups_header.as_deref(),
            origin_header.as_deref(),
        );

        // The body has no meaning for this endpoint. Close HTTP/1 connections
        // with unread bodies so neither acceptance nor rejection waits for
        // them, and so no byte after the body is ever parsed as a request.
        // Nothing here sends `100 Continue`: a body is never invited.
        let unread_body = !session.is_body_empty();
        if unread_body {
            session.set_keepalive(None);
        }

        let answered = self.answer_invalidate(session, decision).await;
        if unread_body && answered.is_ok() {
            // The answer is already written and nothing waited for the body.
            // Closing with request bytes still unread makes the kernel reset
            // the connection (RFC 9112 §9.6), and a client still writing its
            // request then sees a broken pipe instead of the answer. Discard
            // what it sends within the graceful-close budget before the
            // close. This path never took a cache lock, a flight or an
            // origin permit, so the budget holds none of them.
            match self.state.invalidate_drains.try_acquire() {
                Ok(_slot) => {
                    let _ = tokio::time::timeout(
                        INVALIDATE_BODY_LINGER,
                        discard_request_body(session, INVALIDATE_BODY_DISCARD_BYTES),
                    )
                    .await;
                }
                Err(_) => debug!(
                    "{INVALIDATE_CONCURRENT_DRAINS} invalidation connections are already \
                     discarding bodies; closing this one at once"
                ),
            }
        }
        answered
    }

    /// Apply an accepted out-of-band invalidation and write the answer
    /// `decide_invalidate` chose.
    async fn answer_invalidate(&self, session: &mut Session, decision: Invalidate) -> Result<()> {
        match decision {
            Invalidate::Accepted(origin, groups) => {
                let names = headers::group_names(&groups);
                let marked = self.state.cache.invalidate_groups(&origin, &names);
                Metrics::add(&self.state.metrics.invalidations, names.len() as u64);
                info!(
                    "out-of-band invalidation of {names:?} in {origin} invalidated {marked} stored responses"
                );
                // §5.3: success is 204, and says nothing about how many
                // caches held anything.
                let resp = ResponseHeader::build(204, Some(0))?;
                session.write_response_header(Box::new(resp), true).await?;
                Ok(())
            }
            Invalidate::NotExposed => {
                // §5.4: with no credential to check, there is no endpoint.
                self.write_error(session, 404, "radis-edge").await
            }
            Invalidate::MethodNotAllowed => {
                let mut resp = ResponseHeader::build(405, Some(3))?;
                resp.insert_header(http::header::ALLOW, "POST")?;
                resp.insert_header(CONTENT_LENGTH, "0")?;
                resp.insert_header(http::header::CACHE_CONTROL, "no-store")?;
                session.write_response_header(Box::new(resp), true).await?;
                Ok(())
            }
            Invalidate::Unauthorized(challenge) => {
                warn!("rejected an unauthenticated invalidation request");
                let mut resp = ResponseHeader::build(401, Some(3))?;
                resp.insert_header(http::header::WWW_AUTHENTICATE, challenge)?;
                resp.insert_header(CONTENT_LENGTH, "0")?;
                resp.insert_header(http::header::CACHE_CONTROL, "no-store")?;
                session.write_response_header(Box::new(resp), true).await?;
                Ok(())
            }
            Invalidate::BadRequest(why) => {
                let body = Bytes::from(format!("{why}\n"));
                let mut resp = ResponseHeader::build(400, Some(3))?;
                resp.insert_header(http::header::CONTENT_TYPE, "text/plain; charset=utf-8")?;
                resp.insert_header(CONTENT_LENGTH, body.len().to_string())?;
                resp.insert_header(http::header::CACHE_CONTROL, "no-store")?;
                session.write_response_header(Box::new(resp), false).await?;
                session.write_response_body(Some(body), true).await?;
                Ok(())
            }
            Invalidate::Forbidden => {
                // §5.2.2: authenticated and well-formed, but the named
                // origin is not one this principal may invalidate for.
                // Nothing is applied.
                warn!("rejected an invalidation naming an origin outside the configured allowlist");
                let mut resp = ResponseHeader::build(403, Some(2))?;
                resp.insert_header(CONTENT_LENGTH, "0")?;
                resp.insert_header(http::header::CACHE_CONTROL, "no-store")?;
                session.write_response_header(Box::new(resp), true).await?;
                Ok(())
            }
        }
    }

    /// Write a response this edge decided on by itself, without the origin
    /// being involved at all.
    ///
    /// Always `no-store`: it describes a moment, not the resource, and a
    /// downstream cache that stored it would keep answering with an
    /// overload that has since passed.
    async fn write_local(
        &self,
        session: &mut Session,
        code: u16,
        cache_status: &str,
        retry_after: Option<&str>,
    ) -> Result<()> {
        let mut resp = ResponseHeader::build(code, Some(4))?;
        resp.insert_header(CONTENT_LENGTH, "0")?;
        resp.insert_header(http::header::CACHE_CONTROL, "no-store")?;
        if let Some(seconds) = retry_after {
            resp.insert_header(http::header::RETRY_AFTER, seconds)?;
        }
        if let Some(value) = headers::header_value(cache_status) {
            resp.append_header(CACHE_STATUS, value)?;
        }
        session.write_response_header(Box::new(resp), true).await?;
        Ok(())
    }

    /// Write an error this edge synthesized about a request it handled.
    ///
    /// `no-store` for the same reason as [`Self::write_local`]: the status
    /// describes this exchange, not the resource, and no cache downstream
    /// may keep answering with it.
    async fn write_error(
        &self,
        session: &mut Session,
        code: u16,
        cache_status: &str,
    ) -> Result<()> {
        let mut resp = ResponseHeader::build(code, Some(3))?;
        resp.insert_header(CONTENT_LENGTH, "0")?;
        resp.insert_header(http::header::CACHE_CONTROL, "no-store")?;
        if let Some(value) = headers::header_value(cache_status) {
            resp.append_header(CACHE_STATUS, value)?;
        }
        session.write_response_header(Box::new(resp), true).await?;
        Ok(())
    }
}

/// Read and discard the rest of a request body, stopping once more than
/// `limit` bytes have been discarded. Returns whether the body ended within
/// the limit; a read error or a client that hangs up ends it too.
async fn discard_request_body(session: &mut Session, limit: usize) -> bool {
    let mut discarded = 0usize;
    loop {
        match session.read_request_body().await {
            Ok(Some(chunk)) => {
                discarded = discarded.saturating_add(chunk.len());
                if discarded > limit {
                    return false;
                }
            }
            Ok(None) => return true,
            Err(_) => return false,
        }
    }
}

/// Go to the origin on this request's own behalf, outside any flight, and
/// unconditionally.
fn forward_alone(ctx: &mut Ctx) -> Route {
    ctx.forwarded = true;
    ctx.status = CacheStatus::forwarded(ctx.fwd_reason());
    if ctx.stale_candidate.is_some()
        && let Some(candidate) = ctx.validation.as_mut()
    {
        // A retained SIE entry still needs an owned exchange so a broken
        // error body cannot become the framing of our stored response.
        candidate.validators = Validators::default();
        return Route::Validate;
    }
    ctx.validation = None;
    Route::Forward
}

/// What a final response that will not be stored tells its flight's waiters.
///
/// `Uncacheable` releases every waiter onto the origin at once, which is
/// only right when the *resource* is not storable. A `5xx` reports a failing
/// origin, not an unstorable resource: like a transport failure, it hands
/// the flight to exactly one waiter (§7.1), rather than releasing the whole
/// burst onto an origin that is already failing.
fn unstored_outcome(status: u16) -> Outcome {
    if status >= 500 {
        Outcome::Failed
    } else {
        Outcome::Uncacheable
    }
}

/// Decide storability and, as a side effect, collect the response's group
/// memberships into `ctx`.
fn evaluate_storage(
    ctx: &mut Ctx,
    status: u16,
    response_headers: &HeaderMap,
) -> std::result::Result<StorePlan, &'static str> {
    match read_cache_groups(response_headers) {
        Groups::None => ctx.store_groups = Vec::new(),
        Groups::Declared(groups) => ctx.store_groups = groups,
        Groups::Malformed(why) => {
            // A cache that cannot read a response's invalidation lifecycle
            // must not hold it: it could never be invalidated correctly.
            warn!("refusing to store a response with a malformed Cache-Groups: {why}");
            return Err("malformed-cache-groups");
        }
    }
    // Identity before freshness. A `Vary` this cache will not select on
    // means these bytes may not be held *at all*: the alternative — drop the
    // field from the schema and store anyway — is how one client is served
    // the representation negotiated for another, and it would be silent.
    match vary::evaluate(response_headers) {
        Ok(spec) => ctx.store_vary = spec,
        Err(problem) => {
            warn!(
                "refusing to store a response whose Vary this cache will not select on ({})",
                problem.detail()
            );
            return Err(problem.detail());
        }
    }
    match policy::evaluate(ctx.facts, status, response_headers) {
        Decision::Store(plan) => Ok(plan),
        Decision::Bypass(reason) => {
            if reason.starts_with("mistyped-") {
                warn!(
                    "not storing {}: its CDN-Cache-Control carries a restriction with the wrong \
                     value type ({reason}); it is neither read as permission nor replaced by \
                     Cache-Control",
                    ctx.path_and_query
                );
            }
            Err(reason)
        }
    }
}

// Only an upstream failure establishes the prerequisite for stale-if-error.
// This backstop also handles local/downstream termination of proxied fills.
fn backstop_outcome(error: Option<&Error>) -> Outcome {
    match error {
        Some(error) if *error.esource() == ErrorSource::Upstream => Outcome::Failed,
        Some(_) => Outcome::NotFetched,
        None => Outcome::Uncacheable,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backstop_distinguishes_origin_failure_from_local_termination() {
        let downstream = Error::new(ErrorType::WriteError).into_down();
        let upstream = Error::new(ErrorType::ReadError).into_up();
        let unset = Error::new(ErrorType::InternalError);
        assert!(matches!(backstop_outcome(None), Outcome::Uncacheable));
        assert!(matches!(
            backstop_outcome(Some(&downstream)),
            Outcome::NotFetched
        ));
        assert!(matches!(backstop_outcome(Some(&upstream)), Outcome::Failed));
        assert!(matches!(
            backstop_outcome(Some(&unset)),
            Outcome::NotFetched
        ));
    }

    fn test_edge() -> RadisEdge {
        RadisEdge::new(EdgeState::new(crate::config::Config {
            listen: "127.0.0.1:0".to_string(),
            origin_addr: "127.0.0.1:80".parse().unwrap(),
            origin_raw: "127.0.0.1:80".to_string(),
            external_scheme: crate::config::ExternalScheme::Http,
            auth_token: None,
            invalidate_origins: Vec::new(),
            max_entries: 10,
            max_variants_per_key: 8,
            max_body_bytes: 1024,
            max_cache_bytes: 1024 * 1024,
            collapse_wait: Duration::from_secs(1),
            origin_io_timeout: crate::config::DEFAULT_ORIGIN_IO_TIMEOUT,
            origin_admission: None,
            threads: 1,
        }))
    }

    fn headers(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut h = HeaderMap::new();
        for (k, v) in pairs {
            h.append(
                crate::headers::header_name(k).unwrap(),
                crate::headers::header_value(v).unwrap(),
            );
        }
        h
    }

    #[test]
    fn completing_or_abandoning_storage_retires_the_fetch_token() {
        for storable in [false, true] {
            let edge = test_edge();
            let key = crate::key::cache_key("GET", "app.example", "/resource");
            let mut ctx = Ctx {
                key: Some(key.clone()),
                fetch: Some(edge.state.cache.begin_fetch(&key)),
                ..Ctx::default()
            };
            edge.state
                .cache
                .invalidate_groups("http://app.example", &["g".into()]);
            assert!(edge.state.cache.fence_records() > 0);
            if storable {
                let response = headers(&[
                    ("cache-control", "public, max-age=60"),
                    ("cache-groups", "\"g\""),
                ]);
                ctx.plan = Some(evaluate_storage(&mut ctx, 200, &response).unwrap());
                ctx.store_headers = Some(response);
                ctx.body = BytesMut::from(&b"response"[..]);
            }
            edge.finish_storage(&mut ctx);
            assert!(ctx.fetch.is_none());
            assert_eq!(edge.state.cache.fence_records(), 0);
            if storable {
                let Lookup::Hit(hit) = edge.state.cache.lookup(&key, &HeaderMap::new()) else {
                    panic!("stored response missing")
                };
                assert!(
                    hit.invalidated,
                    "retiring history must not clear the stored mark"
                );
            }
        }
    }

    #[test]
    fn effective_origin_reconstruction_fails_closed_on_authority_ambiguity() {
        let origin_form: http::Uri = "/resource".parse().unwrap();
        let valid = headers(&[("host", "Example.COM:443")]);
        assert_eq!(
            effective_request_origin(&origin_form, &valid, ExternalScheme::Https),
            Some(("example.com".to_string(), "https://example.com".to_string()))
        );
        assert!(
            effective_request_origin(&origin_form, &HeaderMap::new(), ExternalScheme::Https)
                .is_none()
        );
        assert!(
            effective_request_origin(
                &origin_form,
                &headers(&[("host", "bad/host")]),
                ExternalScheme::Https
            )
            .is_none()
        );

        let mut repeated = HeaderMap::new();
        repeated.append(http::header::HOST, "a.example".parse().unwrap());
        repeated.append(http::header::HOST, "b.example".parse().unwrap());
        assert!(effective_request_origin(&origin_form, &repeated, ExternalScheme::Https).is_none());

        let absolute: http::Uri = "https://a.example/resource".parse().unwrap();
        assert!(
            effective_request_origin(
                &absolute,
                &headers(&[("host", "b.example")]),
                ExternalScheme::Https
            )
            .is_none()
        );
        assert!(
            effective_request_origin(
                &absolute,
                &headers(&[("host", "a.example:443")]),
                ExternalScheme::Https
            )
            .is_some()
        );
        let wrong_scheme: http::Uri = "http://a.example/resource".parse().unwrap();
        assert!(
            effective_request_origin(
                &wrong_scheme,
                &headers(&[("host", "a.example")]),
                ExternalScheme::Https
            )
            .is_none()
        );
    }

    #[test]
    fn a_plain_hit_says_hit() {
        let ctx = Ctx::default();
        assert_eq!(
            ctx.served_status(30, None).to_string(),
            "radis-edge; hit; ttl=30"
        );
    }

    #[test]
    fn a_maximum_origin_age_is_safely_rendered_on_replay() {
        let stored_at = Instant::now()
            .checked_sub(Duration::from_secs(1))
            .expect("the monotonic clock has one second of range behind now");
        let entry = StoredResponse {
            status: 200,
            headers: HeaderMap::new(),
            body: Bytes::from_static(b"body"),
            is_head: false,
            authorization_used: false,
            stored_at,
            initial_age: Duration::from_secs(u64::MAX),
            ttl: Duration::ZERO,
            swr: None,
            sie: None,
            must_revalidate: false,
            requires_validation: false,
            groups: Vec::new(),
        };

        let response = test_edge()
            .stored_header(&entry, CacheStatus::default())
            .expect("the saturated Age is a valid response header");
        assert_eq!(
            response.headers.get(http::header::AGE).unwrap(),
            &u64::MAX.to_string()
        );
    }

    #[test]
    fn a_hit_after_waiting_is_reported_as_a_collapsed_forward() {
        let ctx = Ctx {
            waited: true,
            ..Ctx::default()
        };
        assert_eq!(
            ctx.served_status(30, None).to_string(),
            "radis-edge; fwd=miss; collapsed; ttl=30"
        );
    }

    #[test]
    fn a_stale_serve_names_the_window_that_allowed_it() {
        let ctx = Ctx::default();
        assert_eq!(
            ctx.served_status(-12, Some("stale-while-revalidate"))
                .to_string(),
            "radis-edge; hit; ttl=-12; detail=\"stale-while-revalidate\""
        );
    }

    #[test]
    fn storable_responses_carry_their_groups_into_the_context() {
        let mut ctx = Ctx::default();
        let plan = evaluate_storage(
            &mut ctx,
            200,
            &headers(&[
                ("cache-control", "public, max-age=30"),
                ("cache-groups", "\"article:1\", \"articles:index\""),
            ]),
        )
        .expect("storable");
        assert_eq!(plan.ttl, Duration::from_secs(30));
        assert_eq!(ctx.store_groups, ["article:1", "articles:index"]);
    }

    #[test]
    fn a_malformed_group_header_makes_the_response_unstorable() {
        let mut ctx = Ctx::default();
        assert_eq!(
            evaluate_storage(
                &mut ctx,
                200,
                &headers(&[
                    ("cache-control", "public, max-age=30"),
                    ("cache-groups", "article:1"),
                ]),
            ),
            Err("malformed-cache-groups")
        );
    }

    #[test]
    fn the_bypass_reason_is_carried_through_for_cache_status() {
        let mut ctx = Ctx::default();
        assert_eq!(
            evaluate_storage(&mut ctx, 200, &headers(&[("cache-control", "no-store")])),
            Err("no-store")
        );
        assert_eq!(
            evaluate_storage(
                &mut ctx,
                200,
                &headers(&[("cache-control", "private, max-age=1")])
            ),
            Err("private")
        );
    }
}
