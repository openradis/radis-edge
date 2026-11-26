//! Test scaffolding: a counting origin server and a supervised `radis-edge`
//! child process.
//!
//! The edge runs as a real process rather than in-process because pingora's
//! `Server::run_forever` owns the process (signals, its own runtimes); a
//! spawned binary is both closer to how the thing is actually operated and
//! far less likely to interfere with the test runtime.

// This module is shared by more than one integration-test binary, and each
// of them uses a different slice of it.
#![allow(dead_code)]

use std::collections::HashMap;
use std::io::Read;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::Router;
use axum::extract::Path;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get, post};

/// One request's header block, lowercased, in arrival order.
type Fields = Vec<(String, String)>;

/// Shared origin bookkeeping the tests assert against.
#[derive(Clone, Default)]
pub struct OriginState {
    /// How many requests the origin actually served, per path.
    hits: Arc<Mutex<HashMap<String, u64>>>,
    /// Per-article version, bumped by an edit.
    versions: Arc<Mutex<HashMap<u64, u64>>>,
    /// Monotonic counter used to make every origin fetch distinguishable.
    serial: Arc<AtomicU64>,
    /// When set, the failing routes answer 503.
    failing: Arc<AtomicBool>,
    /// Per-name version, bumped by `POST /bump/{name}` (which tests send
    /// straight to the origin, so the edge cannot learn about it).
    named_versions: Arc<Mutex<HashMap<String, u64>>>,
    /// The request headers the origin last saw for a route. This is how a
    /// test proves the *edge* sent a conditional request, rather than
    /// inferring it from the edge's own account of itself.
    seen: Arc<Mutex<HashMap<String, Fields>>>,
    /// Named gates the `/gated*` routes block on. See [`OriginState::close_gate`].
    gates: Arc<Mutex<HashMap<String, tokio::sync::watch::Sender<bool>>>>,
    /// Response fragments a test installs before a request arrives — the
    /// `Vary` a route will declare, most importantly. This is what lets a
    /// scenario stage a schema transition at an exact moment instead of
    /// needing one route per schema.
    programmed: Arc<Mutex<HashMap<String, String>>>,
    /// Requests currently inside a concurrency-tracked handler.
    inflight: Arc<AtomicU64>,
    /// High-water mark of [`OriginState::inflight`] over this origin's life.
    max_inflight: Arc<AtomicU64>,
}

/// Decrements the origin's in-flight counter however the handler ends,
/// including a client that disconnected and had its future dropped.
pub struct InflightGuard(Arc<AtomicU64>);

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl OriginState {
    /// Requests served for `path`.
    pub fn hits(&self, path: &str) -> u64 {
        *self.hits.lock().unwrap().get(path).unwrap_or(&0)
    }

    /// Make the failure-mode routes start answering 503.
    pub fn start_failing(&self) {
        self.failing.store(true, Ordering::SeqCst);
    }

    /// Hold every subsequent request to a `/gated*` route named `gate`
    /// inside the handler — after it has been counted — until
    /// [`OriginState::open_gate`] releases it.
    ///
    /// This is how the race tests get their ordering without sleeping: the
    /// hit counter says "the origin has this request and cannot have
    /// answered it yet", which is precisely the window in which a fill is
    /// in flight and nothing is stored.
    pub fn close_gate(&self, gate: &str) {
        self.gate(gate).send_replace(false);
    }

    /// Release everything waiting on `gate`, and let later requests
    /// through.
    pub fn open_gate(&self, gate: &str) {
        self.gate(gate).send_replace(true);
    }

    fn gate(&self, gate: &str) -> tokio::sync::watch::Sender<bool> {
        self.gates
            .lock()
            .unwrap()
            .entry(gate.to_string())
            .or_insert_with(|| tokio::sync::watch::channel(true).0)
            .clone()
    }

    async fn wait_for_gate(&self, gate: &str) {
        let mut rx = self.gate(gate).subscribe();
        // `wait_for` checks the current value first, so an open gate costs
        // nothing and a close/open that happens between the two lines
        // cannot be missed.
        let _ = rx.wait_for(|open| *open).await;
    }

    /// Install `value` in `slot`, for a route that reads it.
    pub fn program(&self, slot: &str, value: &str) {
        self.programmed
            .lock()
            .unwrap()
            .insert(slot.to_string(), value.to_string());
    }

    fn programmed_or(&self, slot: &str, default: &str) -> String {
        self.programmed
            .lock()
            .unwrap()
            .get(slot)
            .cloned()
            .unwrap_or_else(|| default.to_string())
    }

    /// How many requests are inside a concurrency-tracked handler right
    /// now.
    pub fn inflight(&self) -> u64 {
        self.inflight.load(Ordering::SeqCst)
    }

    /// The most requests this origin has ever had inside a
    /// concurrency-tracked handler at once.
    ///
    /// This is the number the origin-admission invariant is about: it is
    /// measured *at the origin*, by the origin, so it cannot be talked out
    /// of by anything the edge believes about itself.
    pub fn max_inflight(&self) -> u64 {
        self.max_inflight.load(Ordering::SeqCst)
    }

    fn enter(&self) -> InflightGuard {
        let now = self.inflight.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_inflight.fetch_max(now, Ordering::SeqCst);
        InflightGuard(Arc::clone(&self.inflight))
    }

    fn count(&self, path: &str) -> u64 {
        let mut hits = self.hits.lock().unwrap();
        let n = hits.entry(path.to_string()).or_insert(0);
        *n += 1;
        *n
    }

    fn next_serial(&self) -> u64 {
        self.serial.fetch_add(1, Ordering::SeqCst) + 1
    }

    fn version(&self, id: u64) -> u64 {
        *self.versions.lock().unwrap().get(&id).unwrap_or(&1)
    }

    fn bump(&self, id: u64) -> u64 {
        let mut v = self.versions.lock().unwrap();
        let n = v.entry(id).or_insert(1);
        *n += 1;
        *n
    }

    /// The current version of a named conditional resource.
    pub fn named_version(&self, name: &str) -> u64 {
        *self.named_versions.lock().unwrap().get(name).unwrap_or(&1)
    }

    fn bump_named(&self, name: &str) -> u64 {
        let mut v = self.named_versions.lock().unwrap();
        let n = v.entry(name.to_string()).or_insert(1);
        *n += 1;
        *n
    }

    /// A request header the origin saw on its most recent request for
    /// `route`, or `None` if it saw none.
    ///
    /// Repeated field lines are joined with `", "` (RFC 9110 §5.3).
    pub fn seen_header(&self, route: &str, name: &str) -> Option<String> {
        let seen = self.seen.lock().unwrap();
        let fields = seen.get(route)?;
        let joined: Vec<&str> = fields
            .iter()
            .filter(|(n, _)| n == name)
            .map(|(_, v)| v.as_str())
            .collect();
        if joined.is_empty() {
            return None;
        }
        Some(joined.join(", "))
    }

    fn record(&self, route: &str, headers: &HeaderMap) {
        let fields = headers
            .iter()
            .map(|(n, v)| {
                (
                    n.as_str().to_ascii_lowercase(),
                    v.to_str().unwrap_or_default().to_string(),
                )
            })
            .collect();
        self.seen.lock().unwrap().insert(route.to_string(), fields);
    }
}

/// How one conditional route answers.
#[derive(Clone, Copy)]
struct Conditional {
    /// `Cache-Control` on the full representation.
    fresh: &'static str,
    /// `Cache-Control` the `304` carries, which is what a successful
    /// validation installs.
    revalidated: &'static str,
    /// `Age` carried by the `304`, if this route is exercising an
    /// intermediary-aged validation response.
    revalidated_age: Option<u64>,
    /// Emit `ETag` (and match `If-None-Match` against it).
    etag: bool,
    /// Emit `Last-Modified` (and, with no `ETag`, honour a bare
    /// `If-Modified-Since`).
    last_modified: bool,
}

const LAST_MODIFIED_AT: &str = "Wed, 21 Oct 2015 07:28:00 GMT";

/// The conditional origin, and the anti-vacuity rule the whole conditional
/// half of this suite rests on.
///
/// **A `304` is returned only when the request actually carried a validator
/// that matches.** An origin that answered `304` to an unconditional
/// request would make every test below pass without the edge ever having
/// sent a precondition, which is precisely the bug they exist to catch.
fn conditional(
    state: &OriginState,
    route: &str,
    name: &str,
    request: &HeaderMap,
    spec: Conditional,
) -> Response {
    state.record(route, request);
    state.count(route);
    let version = state.named_version(name);
    let etag = format!("\"{name}-v{version}\"");

    let matched = if spec.etag {
        request
            .get("if-none-match")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v == etag)
    } else if spec.last_modified {
        // No entity tag to match, so the timestamp is the whole question:
        // this representation has not changed since it was written, so any
        // `If-Modified-Since` at all is satisfied — while its absence still
        // means a full response.
        request.contains_key("if-modified-since")
    } else {
        false
    };

    let mut map = HeaderMap::new();
    let mut put = |name: &str, value: &str| {
        map.append(
            axum::http::HeaderName::from_bytes(name.as_bytes()).unwrap(),
            HeaderValue::from_str(value).unwrap(),
        );
    };
    put("cache-groups", &format!("\"g:{name}\""));
    if spec.etag {
        put("etag", &etag);
    }
    if spec.last_modified {
        put("last-modified", LAST_MODIFIED_AT);
    }

    if matched {
        state.count(&format!("{route}#304"));
        put("cache-control", spec.revalidated);
        if let Some(age) = spec.revalidated_age {
            put("age", &age.to_string());
        }
        return (StatusCode::NOT_MODIFIED, map).into_response();
    }
    put("cache-control", spec.fresh);
    (StatusCode::OK, map, format!("{name}-v{version}")).into_response()
}

/// A request's selecting value for one field, rendered so that a test can
/// tell the three cases apart on the wire.
///
/// **`<absent>` and `<empty>` are different strings on purpose.** A cache
/// that folded "no `X-V` at all" into "`X-V:` with nothing after it" would
/// serve one of them the other's representation, and the only way a test
/// can catch that is if the origin answers them differently.
fn selector_of(headers: &HeaderMap, name: &str) -> String {
    let values: Vec<&str> = headers
        .get_all(name)
        .iter()
        .map(|v| v.to_str().unwrap_or("?"))
        .collect();
    if values.is_empty() {
        return "<absent>".to_string();
    }
    let joined = values.join("+");
    if joined.is_empty() {
        "<empty>".to_string()
    } else {
        joined
    }
}

fn respond(body: String, headers: &[(&str, &str)]) -> Response {
    let mut map = HeaderMap::new();
    for (name, value) in headers {
        map.append(
            axum::http::HeaderName::from_bytes(name.as_bytes()).unwrap(),
            HeaderValue::from_str(value).unwrap(),
        );
    }
    (StatusCode::OK, map, body).into_response()
}

/// A running origin.
pub struct Origin {
    /// Where it listens.
    pub addr: SocketAddr,
    /// Its bookkeeping.
    pub state: OriginState,
    stop: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
    task: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl Origin {
    /// Stop accepting and close every connection, so the next request from
    /// the edge is refused at the TCP level.
    pub async fn shutdown(&self) {
        if let Some(tx) = self.stop.lock().unwrap().take() {
            let _ = tx.send(());
        }
        let handle = self.task.lock().unwrap().take();
        if let Some(handle) = handle {
            let _ = tokio::time::timeout(Duration::from_secs(5), handle).await;
        }
    }
}

/// Start the counting origin on an ephemeral port.
pub async fn spawn_origin() -> Origin {
    let state = OriginState::default();
    let app = Router::new()
        // Focused policy/race regressions share the existing counting origin.
        // Independent header/body gates let tests order invalidation and age
        // accounting without changing production clocks or cache internals.
        .route(
            "/audit/{name}",
            get({
                let s = state.clone();
                move |Path(name): Path<String>, headers: HeaderMap| {
                    let s = s.clone();
                    async move {
                        let route = format!("/audit/{name}");
                        s.record(&route, &headers);
                        s.count(&route);
                        let cc = s.programmed_or(
                            &format!("audit-cc:{name}"),
                            "max-age=0, stale-if-error=60",
                        );
                        let vary = s.programmed_or(&format!("audit-vary:{name}"), "");
                        let configured_status =
                            s.programmed_or(&format!("audit-status:{name}"), "200");
                        let code = if configured_status == "conditional" {
                            if headers
                                .get("if-none-match")
                                .is_some_and(|v| v == "\"audit-v1\"")
                            {
                                304
                            } else {
                                200
                            }
                        } else if configured_status == "range" {
                            // Honor a byte range the way a ranged origin does.
                            if headers.contains_key("range") {
                                206
                            } else {
                                200
                            }
                        } else {
                            configured_status.parse::<u16>().unwrap()
                        };
                        if headers.contains_key("if-none-match") {
                            s.count(&format!("{route}#conditional-request"));
                            s.wait_for_gate(&format!("audit-conditional-request:{name}"))
                                .await;
                        }
                        if code == 304 {
                            s.count(&format!("{route}#conditional-ready"));
                            s.wait_for_gate(&format!("audit-conditional:{name}")).await;
                        } else {
                            s.wait_for_gate(&format!("audit-full:{name}")).await;
                        }
                        s.wait_for_gate(&format!("audit:{name}")).await;
                        let view = if vary.to_ascii_lowercase().contains("x-view") {
                            selector_of(&headers, "x-view")
                        } else {
                            "<unused>".to_string()
                        };
                        let mut response = Response::builder()
                            .status(code)
                            .header("cache-control", cc)
                            .header("vary", vary)
                            .header("cache-groups", format!("\"audit:{name}\""));
                        let targeted = s.programmed_or(&format!("audit-cdn:{name}"), "");
                        if !targeted.is_empty() {
                            response = response.header("cdn-cache-control", targeted);
                        }
                        let cookie = s.programmed_or(&format!("audit-set-cookie:{name}"), "");
                        if !cookie.is_empty() {
                            response = response.header("set-cookie", cookie);
                        }
                        let age = s.programmed_or(&format!("audit-age:{name}"), "");
                        if !age.is_empty() {
                            response = response.header("age", age);
                        }
                        // Seconds before now; hyper only adds Date when absent.
                        let date_ago = s.programmed_or(&format!("audit-date-ago:{name}"), "");
                        if let Ok(ago) = date_ago.parse::<u64>() {
                            let date = std::time::SystemTime::now() - Duration::from_secs(ago);
                            response = response.header("date", httpdate::fmt_http_date(date));
                        }
                        if s.programmed_or(&format!("audit-etag:{name}"), "off") == "on" {
                            let etag = s.programmed_or(
                                &format!("audit-response-etag:{name}"),
                                "\"audit-v1\"",
                            );
                            response = response.header("etag", etag);
                        }
                        if code == 304 {
                            s.count(&format!("{route}#304"));
                            return response.body(axum::body::Body::empty()).unwrap();
                        }
                        let mut body = format!(
                            "{name}:status={code}:ua={}:view={}",
                            selector_of(&headers, "user-agent"),
                            view
                        );
                        body = s.programmed_or(&format!("audit-body-value:{name}"), &body);
                        // Personalization a test can see: the named request
                        // fields, echoed into the body, so a response handed
                        // to the wrong client is visible as the wrong text.
                        let echo = s.programmed_or(&format!("audit-echo:{name}"), "");
                        for field in echo.split(',').filter(|f| !f.is_empty()) {
                            body.push_str(&format!(":{field}={}", selector_of(&headers, field)));
                        }
                        if code == 206 {
                            response = response
                                .header("content-range", format!("bytes 0-3/{}", body.len()));
                            body.truncate(4);
                        }
                        response = response.header("content-length", body.len());
                        if s.programmed_or(&format!("audit-truncate:{name}"), "no") == "yes" {
                            body.truncate(3);
                        }
                        let stream = futures_util::stream::once(async move {
                            s.wait_for_gate(&format!("audit-body:{name}")).await;
                            Ok::<_, std::convert::Infallible>(bytes::Bytes::from(body))
                        });
                        response
                            .body(axum::body::Body::from_stream(stream))
                            .unwrap()
                    }
                }
            }),
        )
        // Piggybacked invalidation of one audit group, on a different URI so
        // RFC 9111 §4.4 URI invalidation does not also apply.
        .route(
            "/audit-invalidate/{name}",
            post({
                let s = state.clone();
                move |Path(name): Path<String>| {
                    let s = s.clone();
                    async move {
                        s.count(&format!("/audit-invalidate/{name}"));
                        respond(
                            "invalidated".to_string(),
                            &[
                                ("cache-control", "no-store"),
                                ("cache-group-invalidation", &format!("\"audit:{name}\"")),
                            ],
                        )
                    }
                }
            }),
        )
        // A plainly cacheable resource whose body changes on every origin
        // fetch, so a hit is distinguishable from a silent refetch.
        .route(
            "/hit",
            get({
                let s = state.clone();
                move || {
                    let s = s.clone();
                    async move {
                        s.count("/hit");
                        respond(
                            format!("hit-{}", s.next_serial()),
                            &[
                                ("cache-control", "public, max-age=60"),
                                ("cache-groups", "\"g:hit\""),
                            ],
                        )
                    }
                }
            }),
        )
        // Browser TTL of 1s, edge TTL of 60s: a cache that prefers
        // CDN-Cache-Control still hits after two seconds.
        .route(
            "/cdn",
            get({
                let s = state.clone();
                move || {
                    let s = s.clone();
                    async move {
                        s.count("/cdn");
                        respond(
                            format!("cdn-{}", s.next_serial()),
                            &[
                                ("cache-control", "public, max-age=1"),
                                ("cdn-cache-control", "max-age=60"),
                            ],
                        )
                    }
                }
            }),
        )
        // The control for the case above: same browser TTL, no edge TTL.
        .route(
            "/short",
            get({
                let s = state.clone();
                move || {
                    let s = s.clone();
                    async move {
                        s.count("/short");
                        respond(
                            format!("short-{}", s.next_serial()),
                            &[("cache-control", "public, max-age=1")],
                        )
                    }
                }
            }),
        )
        .route(
            "/private",
            get({
                let s = state.clone();
                move || {
                    let s = s.clone();
                    async move {
                        s.count("/private");
                        respond(
                            format!("private-{}", s.next_serial()),
                            &[("cache-control", "private, max-age=60")],
                        )
                    }
                }
            }),
        )
        // `proxy-revalidate` controls stale reuse but is not one of RFC
        // 9111 §3.5's permissions to reuse an authenticated response in a
        // shared cache. The body changes on every origin request so the
        // negative storage decision is observable at the wire.
        .route(
            "/authorized-proxy-revalidate",
            get({
                let s = state.clone();
                move || {
                    let s = s.clone();
                    async move {
                        s.count("/authorized-proxy-revalidate");
                        respond(
                            format!("authorized-{}", s.next_serial()),
                            &[("cache-control", "max-age=60, proxy-revalidate")],
                        )
                    }
                }
            }),
        )
        .route(
            "/nostore",
            get({
                let s = state.clone();
                move || {
                    let s = s.clone();
                    async move {
                        s.count("/nostore");
                        respond(
                            format!("nostore-{}", s.next_serial()),
                            &[("cache-control", "no-store")],
                        )
                    }
                }
            }),
        )
        // Group membership, edited through `/edit/{id}`.
        .route(
            "/grouped/{id}",
            get({
                let s = state.clone();
                move |Path(id): Path<u64>| {
                    let s = s.clone();
                    async move {
                        s.count("/grouped");
                        respond(
                            format!("article-{id}-v{}", s.version(id)),
                            &[
                                ("cache-control", "public, max-age=300"),
                                (
                                    "cache-groups",
                                    &format!("\"article:{id}\", \"articles:index\""),
                                ),
                            ],
                        )
                    }
                }
            }),
        )
        // The piggyback binding: an unsafe method whose response names the
        // groups it just extinguished.
        .route(
            "/edit/{id}",
            post({
                let s = state.clone();
                move |Path(id): Path<u64>| {
                    let s = s.clone();
                    async move {
                        s.count("/edit");
                        let v = s.bump(id);
                        respond(
                            format!("edited-{id}-v{v}"),
                            &[
                                ("cache-control", "no-store"),
                                (
                                    "cache-group-invalidation",
                                    &format!("\"article:{id}\", \"articles:index\""),
                                ),
                            ],
                        )
                    }
                }
            }),
        )
        // Method/status seam for RFC 9875 piggyback versus RFC 9111 URI
        // invalidation. Any method reaches the handler; the query chooses
        // whether the response is successful, while the same group header
        // is always emitted.
        .route(
            "/method-invalidation/{status}",
            any({
                let s = state.clone();
                move |method: axum::http::Method, Path(status): Path<u16>| {
                    let s = s.clone();
                    async move {
                        s.count("/method-invalidation");
                        let mut map = HeaderMap::new();
                        if method == axum::http::Method::GET {
                            map.append(
                                axum::http::header::CACHE_CONTROL,
                                HeaderValue::from_static("public, max-age=300"),
                            );
                            map.append(
                                axum::http::HeaderName::from_static("cache-groups"),
                                HeaderValue::from_static("\"method-target\""),
                            );
                            return (StatusCode::OK, map, "method-target").into_response();
                        }
                        map.append(
                            axum::http::header::CACHE_CONTROL,
                            HeaderValue::from_static("no-store"),
                        );
                        map.append(
                            axum::http::HeaderName::from_static("cache-group-invalidation"),
                            HeaderValue::from_static("\"article:1\""),
                        );
                        (
                            StatusCode::from_u16(status).unwrap(),
                            map,
                            format!("method-invalidation-{status}"),
                        )
                            .into_response()
                    }
                }
            }),
        )
        .route(
            "/swr",
            get({
                let s = state.clone();
                move || {
                    let s = s.clone();
                    async move {
                        s.count("/swr");
                        s.wait_for_gate("swr").await;
                        respond(
                            format!("swr-{}", s.next_serial()),
                            &[(
                                "cache-control",
                                &s.programmed_or(
                                    "swr-cache-control",
                                    "public, max-age=1, stale-while-revalidate=300",
                                ),
                            )],
                        )
                    }
                }
            }),
        )
        .route(
            "/sie",
            get({
                let s = state.clone();
                move || {
                    let s = s.clone();
                    async move {
                        s.count("/sie");
                        if s.failing.load(Ordering::SeqCst) {
                            return (StatusCode::SERVICE_UNAVAILABLE, "origin down")
                                .into_response();
                        }
                        respond(
                            format!("sie-{}", s.next_serial()),
                            &[
                                ("cache-control", "public, max-age=1, stale-if-error=300"),
                                ("cache-groups", "\"g:sie\""),
                            ],
                        )
                    }
                }
            }),
        )
        // RFC 9213 §3.1's worked example on the wire: no cache but a CDN
        // may store this, and the whole policy comes from the targeted
        // field — including the stale windows `Cache-Control` never had.
        .route(
            "/targeted",
            get({
                let s = state.clone();
                move || {
                    let s = s.clone();
                    async move {
                        s.count("/targeted");
                        respond(
                            format!("targeted-{}", s.next_serial()),
                            &[
                                ("cache-control", "no-store"),
                                (
                                    "cdn-cache-control",
                                    "max-age=60, stale-while-revalidate=300, stale-if-error=300",
                                ),
                            ],
                        )
                    }
                }
            }),
        )
        // A fill that can be held open inside the handler, so a test can
        // act while it is provably in flight. Counted *before* blocking.
        .route(
            "/gated/{name}",
            get({
                let s = state.clone();
                move |Path(name): Path<String>| {
                    let s = s.clone();
                    async move {
                        s.count(&format!("/gated/{name}"));
                        let serial = s.next_serial();
                        s.wait_for_gate(&name).await;
                        respond(
                            format!("{name}-{serial}"),
                            &[
                                ("cache-control", "public, max-age=300"),
                                ("cache-groups", &format!("\"g:{name}\"")),
                            ],
                        )
                    }
                }
            }),
        )
        // The same, but immediately stale with a wide `stale-while-revalidate`
        // window, so the *second* request serves from store and triggers a
        // background refresh that the gate can hold.
        .route(
            "/gated-swr/{name}",
            get({
                let s = state.clone();
                move |Path(name): Path<String>| {
                    let s = s.clone();
                    async move {
                        s.count(&format!("/gated-swr/{name}"));
                        let serial = s.next_serial();
                        s.wait_for_gate(&name).await;
                        respond(
                            format!("{name}-{serial}"),
                            &[
                                (
                                    "cache-control",
                                    "public, max-age=0, stale-while-revalidate=300",
                                ),
                                ("cache-groups", &format!("\"g:{name}\"")),
                            ],
                        )
                    }
                }
            }),
        )
        // The same again, but with a validator, so the background refresh
        // is conditional and the origin answers `304 Not Modified`.
        .route(
            "/gated-304/{name}",
            get({
                let s = state.clone();
                move |Path(name): Path<String>, headers: HeaderMap| {
                    let s = s.clone();
                    async move {
                        s.record(&format!("/gated-304/{name}"), &headers);
                        s.count(&format!("/gated-304/{name}"));
                        s.wait_for_gate(&name).await;
                        if headers.get("if-none-match").is_some() {
                            // A conspicuously *longer* freshness lifetime
                            // than the `200` carries, so that a `304` which
                            // was wrongly applied is visible from outside:
                            // the entry would go fresh for ten minutes.
                            let mut map = HeaderMap::new();
                            for (name, value) in [
                                ("cache-control", "public, max-age=600"),
                                ("etag", "\"v1\""),
                                ("cache-groups", "\"g:cond\""),
                            ] {
                                map.append(
                                    axum::http::HeaderName::from_bytes(name.as_bytes()).unwrap(),
                                    HeaderValue::from_str(value).unwrap(),
                                );
                            }
                            return (StatusCode::NOT_MODIFIED, map).into_response();
                        }
                        respond(
                            "conditional-body".to_string(),
                            &[
                                (
                                    "cache-control",
                                    "public, max-age=0, stale-while-revalidate=300",
                                ),
                                ("etag", "\"v1\""),
                                ("cache-groups", "\"g:cond\""),
                            ],
                        )
                    }
                }
            }),
        )
        // A foreground-validation race for the origin-admission tests. The
        // first unconditional request fills immediately. A conditional
        // request and the unconditional fallback forced by a fenced `304`
        // have separate gates, so the test can observe each exchange while
        // it is inside the origin handler.
        .route(
            "/admission-fenced-304/{name}",
            get({
                let s = state.clone();
                move |Path(name): Path<String>, headers: HeaderMap| {
                    let s = s.clone();
                    async move {
                        let route = format!("/admission-fenced-304/{name}");
                        s.record(&route, &headers);
                        let ordinal = s.count(&route);
                        let _guard = s.enter();

                        if headers.get("if-none-match").is_some() {
                            s.count(&format!("{route}#304"));
                            s.wait_for_gate(&format!("admission:{name}:conditional"))
                                .await;
                            let mut map = HeaderMap::new();
                            for (header_name, value) in [
                                ("cache-control", "public, max-age=600"),
                                ("etag", "\"v1\""),
                                ("cache-groups", &format!("\"g:admission:{name}\"")),
                            ] {
                                map.append(
                                    axum::http::HeaderName::from_bytes(header_name.as_bytes())
                                        .unwrap(),
                                    HeaderValue::from_str(value).unwrap(),
                                );
                            }
                            return (StatusCode::NOT_MODIFIED, map).into_response();
                        }

                        // Only the post-304 full refetch is held. The first
                        // unconditional request is the warm-up fill.
                        if ordinal > 1 {
                            s.wait_for_gate(&format!("admission:{name}:full")).await;
                        }
                        respond(
                            format!("{name}-v1"),
                            &[
                                ("cache-control", "public, max-age=300"),
                                ("etag", "\"v1\""),
                                ("cache-groups", &format!("\"g:admission:{name}\"")),
                            ],
                        )
                    }
                }
            }),
        )
        // Initially cacheable and immediately stale. Every later response
        // has a test-selected non-200 status and a body larger than the
        // edge's configured object limit. The named gate lets the test hold
        // that background response at an exact point.
        .route(
            "/swr-large-failure/{code}",
            get({
                let s = state.clone();
                move |Path(code): Path<u16>| {
                    let s = s.clone();
                    async move {
                        let route = format!("/swr-large-failure/{code}");
                        let ordinal = s.count(&route);
                        if ordinal == 1 {
                            return respond(
                                format!("retained-{code}"),
                                &[(
                                    "cache-control",
                                    "public, max-age=0, stale-while-revalidate=300",
                                )],
                            );
                        }

                        s.wait_for_gate(&format!("swr-large-failure:{code}")).await;
                        (StatusCode::from_u16(code).unwrap(), vec![b'x'; 2 * 1024]).into_response()
                    }
                }
            }),
        )
        // The origin-admission workhorse: one distinct cache key per `id`,
        // a shared `gate` so a whole burst can be held at once, and a
        // handler that measures how many requests are inside it
        // simultaneously. Every request is held for a beat so that a burst
        // genuinely overlaps — an origin that answers instantly would let
        // any budget look respected.
        .route(
            "/budget/{gate}/{id}",
            get({
                let s = state.clone();
                move |Path((gate, id)): Path<(String, String)>| {
                    let s = s.clone();
                    async move {
                        s.count("/budget");
                        s.count(&format!("/budget/{id}"));
                        let serial = s.next_serial();
                        let _guard = s.enter();
                        tokio::time::sleep(Duration::from_millis(25)).await;
                        s.wait_for_gate(&gate).await;
                        respond(
                            format!("budget-{id}-{serial}"),
                            &[
                                ("cache-control", "public, max-age=300"),
                                ("cache-groups", &format!("\"g:budget:{id}\"")),
                            ],
                        )
                    }
                }
            }),
        )
        // Slow enough that a burst of concurrent requests is guaranteed to
        // overlap the first one's origin fetch.
        .route(
            "/slow",
            get({
                let s = state.clone();
                move || {
                    let s = s.clone();
                    async move {
                        s.count("/slow");
                        let serial = s.next_serial();
                        tokio::time::sleep(Duration::from_millis(400)).await;
                        respond(
                            format!("slow-{serial}"),
                            &[("cache-control", "public, max-age=60")],
                        )
                    }
                }
            }),
        )
        .route(
            "/big",
            get({
                let s = state.clone();
                move || {
                    let s = s.clone();
                    async move {
                        s.count("/big");
                        respond(
                            "x".repeat(64 * 1024),
                            &[("cache-control", "public, max-age=60")],
                        )
                    }
                }
            }),
        )
        // ── conditional routes ───────────────────────────────────────────
        // Immediately stale with validators: the second request for one of
        // these is a validation candidate with no sleeping involved. A
        // successful validation installs the `304`'s longer lifetime, so
        // "the entry became usable again" is visible from outside.
        .route(
            "/cond/{name}",
            get({
                let s = state.clone();
                move |Path(name): Path<String>, headers: HeaderMap| {
                    let s = s.clone();
                    async move {
                        conditional(
                            &s,
                            &format!("/cond/{name}"),
                            &name,
                            &headers,
                            Conditional {
                                fresh: "public, max-age=0",
                                revalidated: "public, max-age=60",
                                revalidated_age: Some(30),
                                etag: true,
                                last_modified: true,
                            },
                        )
                    }
                }
            }),
        )
        // Stored *fresh*, so the only things that can force a validation
        // are an invalidation or the request's own `no-cache`.
        .route(
            "/cond-fresh/{name}",
            get({
                let s = state.clone();
                move |Path(name): Path<String>, headers: HeaderMap| {
                    let s = s.clone();
                    async move {
                        conditional(
                            &s,
                            &format!("/cond-fresh/{name}"),
                            &name,
                            &headers,
                            Conditional {
                                fresh: "public, max-age=300",
                                revalidated: "public, max-age=300",
                                revalidated_age: None,
                                etag: true,
                                last_modified: true,
                            },
                        )
                    }
                }
            }),
        )
        // `Last-Modified` and nothing else: the `If-Modified-Since` half of
        // validator selection, on its own.
        .route(
            "/cond-lm/{name}",
            get({
                let s = state.clone();
                move |Path(name): Path<String>, headers: HeaderMap| {
                    let s = s.clone();
                    async move {
                        conditional(
                            &s,
                            &format!("/cond-lm/{name}"),
                            &name,
                            &headers,
                            Conditional {
                                fresh: "public, max-age=0",
                                revalidated: "public, max-age=60",
                                revalidated_age: None,
                                etag: false,
                                last_modified: true,
                            },
                        )
                    }
                }
            }),
        )
        // Immediately stale with *no* validators: the control that keeps
        // every conditional assertion honest. A cache with nothing to ask
        // with must refetch, and must not invent a precondition.
        .route(
            "/cond-none/{name}",
            get({
                let s = state.clone();
                move |Path(name): Path<String>, headers: HeaderMap| {
                    let s = s.clone();
                    async move {
                        conditional(
                            &s,
                            &format!("/cond-none/{name}"),
                            &name,
                            &headers,
                            Conditional {
                                fresh: "public, max-age=0",
                                revalidated: "public, max-age=60",
                                revalidated_age: None,
                                etag: false,
                                last_modified: false,
                            },
                        )
                    }
                }
            }),
        )
        // Immediately stale, with a wide `stale-if-error` window: the
        // ordinary half of the failure pair.
        .route(
            "/cond-sie/{name}",
            get({
                let s = state.clone();
                move |Path(name): Path<String>, headers: HeaderMap| {
                    let s = s.clone();
                    async move {
                        let route = format!("/cond-sie/{name}");
                        if s.failing.load(Ordering::SeqCst) {
                            s.record(&route, &headers);
                            s.count(&route);
                            return (StatusCode::SERVICE_UNAVAILABLE, "origin down")
                                .into_response();
                        }
                        conditional(
                            &s,
                            &route,
                            &name,
                            &headers,
                            Conditional {
                                fresh: "public, max-age=0, stale-if-error=300",
                                revalidated: "public, max-age=0, stale-if-error=300",
                                revalidated_age: None,
                                etag: true,
                                last_modified: false,
                            },
                        )
                    }
                }
            }),
        )
        // `no-cache` on the *response*: storable, and never reusable
        // without a successful validation first.
        .route(
            "/cond-no-cache/{name}",
            get({
                let s = state.clone();
                move |Path(name): Path<String>, headers: HeaderMap| {
                    let s = s.clone();
                    async move {
                        conditional(
                            &s,
                            &format!("/cond-no-cache/{name}"),
                            &name,
                            &headers,
                            Conditional {
                                fresh: "public, max-age=300, no-cache",
                                revalidated: "public, max-age=300, no-cache",
                                revalidated_age: None,
                                etag: true,
                                last_modified: false,
                            },
                        )
                    }
                }
            }),
        )
        // The same, held on a gate so a test can act while the conditional
        // request is provably in flight. Its `304` carries a conspicuously
        // longer lifetime than the `200`, so a `304` that was applied when
        // it should not have been is visible from outside.
        .route(
            "/cond-gated/{name}",
            get({
                let s = state.clone();
                move |Path(name): Path<String>, headers: HeaderMap| {
                    let s = s.clone();
                    async move {
                        let route = format!("/cond-gated/{name}");
                        s.record(&route, &headers);
                        s.count(&route);
                        s.wait_for_gate(&name).await;
                        let version = s.named_version(&name);
                        let etag = format!("\"{name}-v{version}\"");
                        let matched = headers
                            .get("if-none-match")
                            .and_then(|v| v.to_str().ok())
                            .is_some_and(|v| v == etag);
                        let mut map = HeaderMap::new();
                        let mut put = |name: &str, value: &str| {
                            map.append(
                                axum::http::HeaderName::from_bytes(name.as_bytes()).unwrap(),
                                HeaderValue::from_str(value).unwrap(),
                            );
                        };
                        put("cache-groups", &format!("\"g:{name}\""));
                        put("etag", &etag);
                        if matched {
                            s.count(&format!("{route}#304"));
                            put("cache-control", "public, max-age=600");
                            return (StatusCode::NOT_MODIFIED, map).into_response();
                        }
                        put("cache-control", "public, max-age=300");
                        (StatusCode::OK, map, format!("{name}-v{version}")).into_response()
                    }
                }
            }),
        )
        // A conditional resource the origin answers *without* a
        // `Content-Length`: the response is streamed, so its framing is
        // chunked and the edge has to supply framing of its own when it
        // relays the body on. Everything else about it is `/cond`.
        .route(
            "/cond-chunked/{name}",
            get({
                let s = state.clone();
                move |Path(name): Path<String>, headers: HeaderMap| {
                    let s = s.clone();
                    async move {
                        let route = format!("/cond-chunked/{name}");
                        s.record(&route, &headers);
                        s.count(&route);
                        let version = s.named_version(&name);
                        let etag = format!("\"{name}-v{version}\"");
                        let matched = headers
                            .get("if-none-match")
                            .and_then(|v| v.to_str().ok())
                            .is_some_and(|v| v == etag);

                        let mut map = HeaderMap::new();
                        let mut put = |name: &str, value: &str| {
                            map.append(
                                axum::http::HeaderName::from_bytes(name.as_bytes()).unwrap(),
                                HeaderValue::from_str(value).unwrap(),
                            );
                        };
                        put("cache-groups", &format!("\"g:{name}\""));
                        put("etag", &etag);
                        put("cache-control", "public, max-age=0");
                        if matched {
                            s.count(&format!("{route}#304"));
                            return (StatusCode::NOT_MODIFIED, map).into_response();
                        }
                        // Three chunks, no declared length.
                        let chunks: Vec<Result<axum::body::Bytes, std::io::Error>> = (1..=3)
                            .map(|i| {
                                Ok(axum::body::Bytes::from(format!(
                                    "{name}-v{version}-part{i};"
                                )))
                            })
                            .collect();
                        let body =
                            axum::body::Body::from_stream(futures_util::stream::iter(chunks));
                        (StatusCode::OK, map, body).into_response()
                    }
                }
            }),
        )
        // Change a conditional resource at the origin. Tests call this
        // *directly*, never through the edge, so no invalidation is implied.
        .route(
            "/bump/{name}",
            post({
                let s = state.clone();
                move |Path(name): Path<String>| {
                    let s = s.clone();
                    async move { format!("{name}-v{}", s.bump_named(&name)) }
                }
            }),
        )
        // ── Vary routes ──────────────────────────────────────────────────
        // One resource, one representation per language, each in its own
        // group so that invalidation can be shown to be per *variant*
        // rather than per resource. `POST` on the same path is RFC 9111
        // §4.4's URI invalidation, which is per *resource* and must reach
        // every variant.
        .route(
            "/vary-lang/{name}",
            get({
                let s = state.clone();
                move |Path(name): Path<String>, headers: HeaderMap| {
                    let s = s.clone();
                    async move {
                        let lang = selector_of(&headers, "accept-language");
                        s.record(&format!("/vary-lang/{name}"), &headers);
                        s.count(&format!("/vary-lang/{name}"));
                        s.count(&format!("/vary-lang/{name}#{lang}"));
                        respond(
                            format!("{name}:{lang}:{}", s.next_serial()),
                            &[
                                ("cache-control", "public, max-age=300"),
                                ("vary", "Accept-Language"),
                                ("cache-groups", &format!("\"article:{lang}\", \"site\"")),
                            ],
                        )
                    }
                }
            })
            .post({
                let s = state.clone();
                move |Path(name): Path<String>| {
                    let s = s.clone();
                    async move {
                        s.count(&format!("/vary-lang/{name}#post"));
                        // Deliberately *no* `Cache-Group-Invalidation`: the
                        // only thing under test is §4.4's own rule that an
                        // unsafe method invalidates its target URI.
                        respond("edited".to_string(), &[("cache-control", "no-store")])
                    }
                }
            }),
        )
        // An application-defined selector the cache cannot possibly have
        // semantics for. If variant selection is generic, this works; if it
        // is an `Accept-*` allowlist, it does not.
        .route(
            "/vary-custom/{name}",
            get({
                let s = state.clone();
                move |Path(name): Path<String>, headers: HeaderMap| {
                    let s = s.clone();
                    async move {
                        s.record(&format!("/vary-custom/{name}"), &headers);
                        let v = selector_of(&headers, "x-radis-test-variant");
                        s.count(&format!("/vary-custom/{name}"));
                        s.count(&format!("/vary-custom/{name}#{v}"));
                        respond(
                            format!("{name}:{v}:{}", s.next_serial()),
                            &[
                                ("cache-control", "public, max-age=300"),
                                ("vary", "X-Radis-Test-Variant"),
                            ],
                        )
                    }
                }
            }),
        )
        // `Vary` values a cache must refuse to store under. Programmable so
        // one route covers the wildcard, the denylist and the malformed
        // case.
        .route(
            "/vary-refused/{kind}",
            get({
                let s = state.clone();
                move |Path(kind): Path<String>| {
                    let s = s.clone();
                    async move {
                        s.count(&format!("/vary-refused/{kind}"));
                        let vary = match kind.as_str() {
                            "star" => "*",
                            "star-in-list" => "Accept-Language, *",
                            "cookie" => "Cookie",
                            "authorization" => "Accept-Language, Authorization",
                            "hop" => "Connection",
                            _ => "accept language",
                        };
                        respond(
                            format!("refused-{}", s.next_serial()),
                            &[("cache-control", "public, max-age=300"), ("vary", vary)],
                        )
                    }
                }
            }),
        )
        // The schema-epoch race, staged by hand: the `Vary` each language
        // declares is programmed in advance, and each language has its own
        // gate, so two fetches can be held open under one schema and
        // released in a chosen order.
        .route(
            "/vary-epoch/{name}",
            get({
                let s = state.clone();
                move |Path(name): Path<String>, headers: HeaderMap| {
                    let s = s.clone();
                    async move {
                        let lang = selector_of(&headers, "accept-language");
                        s.count(&format!("/vary-epoch/{name}"));
                        s.count(&format!("/vary-epoch/{name}#{lang}"));
                        let serial = s.next_serial();
                        let vary =
                            s.programmed_or(&format!("vary-epoch:{lang}"), "Accept-Language");
                        s.wait_for_gate(&format!("epoch:{lang}")).await;
                        let mut body = format!("{name}:{lang}:{serial}");
                        if s.programmed_or(&format!("epoch-pad:{lang}"), "off") == "on" {
                            body.push_str(&"x".repeat(64 * 1024));
                        }
                        let length = body.len();
                        let body = bytes::Bytes::from(body);
                        // The race uses a prefix larger than the proxy's
                        // small-response buffer, then holds the final byte.
                        let first =
                            futures_util::stream::iter([Ok::<_, std::convert::Infallible>(
                                body.slice(..length - 1),
                            )]);
                        let rest = futures_util::stream::once(async move {
                            s.wait_for_gate(&format!("epoch-body:{lang}")).await;
                            Ok::<_, std::convert::Infallible>(body.slice(length - 1..))
                        });
                        let stream = futures_util::StreamExt::chain(first, rest);
                        Response::builder()
                            .status(200)
                            .header("cache-control", "public, max-age=300")
                            .header("vary", vary)
                            .header("content-length", length)
                            .body(axum::body::Body::from_stream(stream))
                            .unwrap()
                    }
                }
            }),
        )
        // `Vary: X-Radis-Test-Variant` with a gate per selector value, so a
        // burst can be held open per representation.
        .route(
            "/vary-gated/{name}",
            get({
                let s = state.clone();
                move |Path(name): Path<String>, headers: HeaderMap| {
                    let s = s.clone();
                    async move {
                        let v = selector_of(&headers, "x-radis-test-variant");
                        s.count(&format!("/vary-gated/{name}"));
                        s.count(&format!("/vary-gated/{name}#{v}"));
                        let serial = s.next_serial();
                        s.wait_for_gate(&format!("gated:{name}:{v}")).await;
                        respond(
                            format!("{name}:{v}:{serial}"),
                            &[
                                ("cache-control", "public, max-age=300"),
                                ("vary", "X-Radis-Test-Variant"),
                                ("cache-groups", &format!("\"g:{name}\", \"g:{name}:{v}\"")),
                            ],
                        )
                    }
                }
            }),
        )
        // A conditional resource with variants. The `Vary` its `304`
        // carries is programmable, which is how the "the origin certifies
        // the bytes *and* changes the schema" case is staged.
        .route(
            "/vary-cond/{name}",
            get({
                let s = state.clone();
                move |Path(name): Path<String>, headers: HeaderMap| {
                    let s = s.clone();
                    async move {
                        let route = format!("/vary-cond/{name}");
                        let v = selector_of(&headers, "x-radis-test-variant");
                        s.record(&route, &headers);
                        s.count(&route);
                        s.count(&format!("{route}#{v}"));
                        s.wait_for_gate(&format!("cond:{name}")).await;
                        let etag = format!("\"{name}-{v}-v{}\"", s.named_version(&name));
                        let matched = headers
                            .get("if-none-match")
                            .and_then(|h| h.to_str().ok())
                            .is_some_and(|h| h == etag);
                        if matched {
                            s.count(&format!("{route}#304"));
                            let vary = s.programmed_or(
                                &format!("vary-cond-304:{name}"),
                                "X-Radis-Test-Variant",
                            );
                            let groups = format!("\"g:{name}\", \"g:{name}:{v}\"");
                            let mut map = HeaderMap::new();
                            for (n, value) in [
                                ("cache-control", "public, max-age=600"),
                                ("etag", &etag),
                                ("vary", &vary),
                                ("cache-groups", &groups),
                            ] {
                                map.append(
                                    axum::http::HeaderName::from_bytes(n.as_bytes()).unwrap(),
                                    HeaderValue::from_str(value).unwrap(),
                                );
                            }
                            return (StatusCode::NOT_MODIFIED, map).into_response();
                        }
                        let vary =
                            s.programmed_or(&format!("vary-cond:{name}"), "X-Radis-Test-Variant");
                        let cc =
                            s.programmed_or(&format!("vary-cond-cc:{name}"), "public, max-age=0");
                        respond(
                            format!("{name}:{v}:v{}", s.named_version(&name)),
                            &[
                                ("cache-control", &cc),
                                ("etag", &etag),
                                ("vary", &vary),
                                ("cache-groups", &format!("\"g:{name}\", \"g:{name}:{v}\"")),
                            ],
                        )
                    }
                }
            }),
        )
        // Immediately stale with a wide `stale-while-revalidate` window,
        // per representation, held on a per-representation gate.
        .route(
            "/vary-swr/{name}",
            get({
                let s = state.clone();
                move |Path(name): Path<String>, headers: HeaderMap| {
                    let s = s.clone();
                    async move {
                        let v = selector_of(&headers, "x-radis-test-variant");
                        s.record(&format!("/vary-swr/{name}#{v}"), &headers);
                        s.count(&format!("/vary-swr/{name}"));
                        s.count(&format!("/vary-swr/{name}#{v}"));
                        let serial = s.next_serial();
                        s.wait_for_gate(&format!("swr:{name}:{v}")).await;
                        respond(
                            format!("{name}:{v}:{serial}"),
                            &[
                                (
                                    "cache-control",
                                    "public, max-age=0, stale-while-revalidate=300",
                                ),
                                ("vary", "X-Radis-Test-Variant"),
                            ],
                        )
                    }
                }
            }),
        )
        // Immediately stale with a wide `stale-if-error` window, per
        // representation, and able to start failing on command.
        .route(
            "/vary-sie/{name}",
            get({
                let s = state.clone();
                move |Path(name): Path<String>, headers: HeaderMap| {
                    let s = s.clone();
                    async move {
                        let v = selector_of(&headers, "x-radis-test-variant");
                        s.count(&format!("/vary-sie/{name}"));
                        s.count(&format!("/vary-sie/{name}#{v}"));
                        if s.failing.load(Ordering::SeqCst) {
                            return (StatusCode::SERVICE_UNAVAILABLE, "origin down")
                                .into_response();
                        }
                        respond(
                            format!("{name}:{v}:{}", s.next_serial()),
                            &[
                                ("cache-control", "public, max-age=0, stale-if-error=300"),
                                ("vary", "X-Radis-Test-Variant"),
                            ],
                        )
                    }
                }
            }),
        )
        // A path shaped like the edge's own endpoints, to prove the edge
        // answers them itself and never forwards them.
        .route(
            "/.well-known/radis/status",
            get({
                let s = state.clone();
                move || {
                    let s = s.clone();
                    async move {
                        s.count("/.well-known/radis/status");
                        "origin should never see this"
                    }
                }
            }),
        )
        .route(
            "/.well-known/radis/invalidate",
            post({
                let s = state.clone();
                move || {
                    let s = s.clone();
                    async move {
                        s.count("/.well-known/radis/invalidate");
                        "origin should never see this"
                    }
                }
            }),
        );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, rx) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = rx.await;
            })
            .await;
    });
    Origin {
        addr,
        state,
        stop: Mutex::new(Some(stop)),
        task: Mutex::new(Some(task)),
    }
}

/// A supervised `radis-edge` child process.
pub struct Edge {
    child: Child,
    stderr_path: Option<PathBuf>,
    /// Base URL, e.g. `http://127.0.0.1:41234`.
    pub base: String,
    /// The bearer token this edge was started with, if any.
    pub token: Option<String>,
}

impl Edge {
    /// This edge's own URI origin, in the exact normalized form
    /// `RADIS-Invalidation-Origin` and `--invalidate-origin` both use:
    /// `http://127.0.0.1:<port>`. Requests made against `self.base` with no
    /// `Host` override land in exactly this origin, so most tests can pass
    /// this straight through as the out-of-band invalidation's named scope.
    #[must_use]
    pub fn origin(&self) -> String {
        self.base.clone()
    }

    fn startup_stderr(&self) -> String {
        let Some(path) = &self.stderr_path else {
            return "stderr inherited through RADIS_EDGE_TEST_LOG".to_string();
        };
        let mut bytes = Vec::new();
        match std::fs::File::open(path)
            .and_then(|file| file.take(64 * 1024).read_to_end(&mut bytes))
        {
            Ok(_) => String::from_utf8_lossy(&bytes).into_owned(),
            Err(error) => format!("cannot read {}: {error}", path.display()),
        }
    }
}

impl Drop for Edge {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        if let Some(path) = &self.stderr_path {
            let _ = std::fs::remove_file(path);
        }
    }
}

/// Options for starting an edge.
///
/// The origin-admission fields are all `None` by default, which is how the
/// rest of the suite proves that the feature is genuinely opt-in: those
/// tests pass no admission flags at all and must keep their old behaviour.
pub struct EdgeOptions {
    /// `--auth-token`; `None` leaves the invalidation endpoint unexposed.
    pub auth_token: Option<String>,
    /// `--invalidate-origin` (repeatable). When empty *and* `auth_token` is
    /// `Some`, `spawn_edge` fills in a singleton allowlist containing this
    /// edge's own base origin (`http://127.0.0.1:<port>`, only known once
    /// the port is picked) — the origin nearly every test in this suite
    /// addresses the edge under directly, with no `Host` override. Tests
    /// exercising cross-origin authorization set this explicitly instead.
    pub invalidate_origins: Vec<String>,
    /// `--external-scheme`; `None` leaves the binary default (`http`).
    pub external_scheme: Option<String>,
    /// `--max-entries`.
    pub max_entries: usize,
    /// `--max-variants-per-key`; `None` leaves the binary's own default.
    pub max_variants_per_key: Option<usize>,
    /// `--max-body-bytes`.
    pub max_body_bytes: usize,
    /// `--max-cache-bytes`; `None` leaves the binary's own default, which
    /// is far above anything this suite stores.
    pub max_cache_bytes: Option<usize>,
    /// `--collapse-wait-ms`; `None` leaves the binary's own default.
    pub collapse_wait_ms: Option<u64>,
    /// `--origin-io-timeout-ms`; `None` leaves the binary's own default.
    pub origin_io_timeout_ms: Option<u64>,
    /// `--origin-max-inflight`; `None` disables origin admission entirely.
    pub origin_max_inflight: Option<usize>,
    /// `--origin-max-queued`.
    pub origin_max_queued: Option<usize>,
    /// `--origin-queue-wait-ms`.
    pub origin_queue_wait_ms: Option<u64>,
}

impl Default for EdgeOptions {
    fn default() -> Self {
        EdgeOptions {
            auth_token: Some("test-token".to_string()),
            invalidate_origins: Vec::new(),
            external_scheme: None,
            max_entries: 1000,
            max_variants_per_key: None,
            max_body_bytes: 8 * 1024 * 1024,
            max_cache_bytes: None,
            collapse_wait_ms: None,
            origin_io_timeout_ms: None,
            origin_max_inflight: None,
            origin_max_queued: None,
            origin_queue_wait_ms: None,
        }
    }
}

/// Hand out a listen port for a child edge.
///
/// Tests run in parallel in one process, so ports come from a
/// process-global monotonic counter, without reuse until its range wraps.
/// Exclude the OS ephemeral range so an origin's `:0` bind or an outbound
/// connection cannot automatically take a released candidate. Bind-testing
/// still only narrows races with other explicit listeners: this is not an
/// atomic port reservation across child startup.
fn free_port() -> u16 {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let (ephemeral_start, ephemeral_end) =
        std::fs::read_to_string("/proc/sys/net/ipv4/ip_local_port_range")
            .ok()
            .and_then(|text| {
                let mut fields = text.split_whitespace();
                let start = fields.next()?.parse::<u16>().ok()?;
                let end = fields.next()?.parse::<u16>().ok()?;
                (start <= end && fields.next().is_none()).then_some((start, end))
            })
            // Covers the usual Linux and IANA dynamic ranges when the OS
            // does not expose its configured range through procfs.
            .unwrap_or((32_768, u16::MAX));
    // Spread different `cargo test` processes apart as well.
    let base = u64::from(std::process::id() % 20_000);
    for _ in 0..64_512 {
        let candidate = (base + NEXT.fetch_add(1, Ordering::SeqCst)) % 64_512 + 1_024;
        let port = candidate as u16;
        if !(ephemeral_start..=ephemeral_end).contains(&port)
            && std::net::TcpListener::bind(("127.0.0.1", port)).is_ok()
        {
            return port;
        }
    }
    panic!("no free port found for a test edge");
}

/// Start an edge in front of `origin` and wait until it answers.
pub async fn spawn_edge(origin: &Origin, opts: EdgeOptions) -> Edge {
    spawn_edge_at(origin.addr, opts).await
}

/// Use the same edge supervision for a controlled socket-level origin.
pub async fn spawn_edge_at(origin_addr: SocketAddr, opts: EdgeOptions) -> Edge {
    let port = free_port();
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_radis-edge"));
    cmd.arg("--listen")
        .arg(format!("127.0.0.1:{port}"))
        .arg("--origin")
        .arg(origin_addr.to_string())
        .arg("--max-entries")
        .arg(opts.max_entries.to_string())
        .arg("--max-body-bytes")
        .arg(opts.max_body_bytes.to_string())
        .env(
            "RUST_LOG",
            std::env::var("RADIS_EDGE_TEST_LOG")
                .as_deref()
                // Pingora retries an occupied listener for 30 seconds;
                // its warnings explain a still-running readiness failure.
                .unwrap_or("error,pingora_core::listeners::l4=warn"),
        )
        .stdout(Stdio::null());
    let stderr_path = if std::env::var("RADIS_EDGE_TEST_LOG").is_err() {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "radis-edge-test-{}-{port}-{nonce}.stderr",
            std::process::id()
        ));
        // A file cannot deadlock a noisy child as an undrained pipe can.
        let file = std::fs::File::create_new(&path).expect("create edge stderr log");
        cmd.stderr(Stdio::from(file));
        Some(path)
    } else {
        None
    };
    if let Some(token) = &opts.auth_token {
        cmd.arg("--auth-token").arg(token);
        // §5.2.2: the allowlist is required whenever the endpoint is
        // exposed. When the caller left it empty, default to this edge's
        // own base origin — the scope nearly every test in this suite
        // addresses it under directly (see `Edge::origin`'s docs) — rather
        // than making every existing out-of-band-invalidation test spell
        // out an allowlist it does not care about.
        let origins: Vec<String> = if opts.invalidate_origins.is_empty() {
            vec![format!("http://127.0.0.1:{port}")]
        } else {
            opts.invalidate_origins.clone()
        };
        for origin in &origins {
            cmd.arg("--invalidate-origin").arg(origin);
        }
    }
    if let Some(scheme) = &opts.external_scheme {
        cmd.arg("--external-scheme").arg(scheme);
    }
    if let Some(n) = opts.max_variants_per_key {
        cmd.arg("--max-variants-per-key").arg(n.to_string());
    }
    if let Some(n) = opts.max_cache_bytes {
        cmd.arg("--max-cache-bytes").arg(n.to_string());
    }
    if let Some(ms) = opts.collapse_wait_ms {
        cmd.arg("--collapse-wait-ms").arg(ms.to_string());
    }
    if let Some(ms) = opts.origin_io_timeout_ms {
        cmd.arg("--origin-io-timeout-ms").arg(ms.to_string());
    }
    if let Some(n) = opts.origin_max_inflight {
        cmd.arg("--origin-max-inflight").arg(n.to_string());
    }
    if let Some(n) = opts.origin_max_queued {
        cmd.arg("--origin-max-queued").arg(n.to_string());
    }
    if let Some(ms) = opts.origin_queue_wait_ms {
        cmd.arg("--origin-queue-wait-ms").arg(ms.to_string());
    }
    let child = cmd.spawn().expect("failed to start radis-edge");

    let edge = Edge {
        child,
        stderr_path,
        base: format!("http://127.0.0.1:{port}"),
        token: opts.auth_token,
    };

    let mut edge = edge;
    let client = reqwest::Client::new();
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut last_probe = "no request completed".to_string();
    loop {
        match edge.child.try_wait() {
            Ok(None) => {}
            state => panic!(
                "radis-edge startup state {state:?} on {}; last probe: {last_probe}; stderr:\n{}",
                edge.base,
                edge.startup_stderr()
            ),
        }
        if Instant::now() > deadline {
            panic!(
                "radis-edge still running but not ready on {}; last probe: {last_probe}; stderr:\n{}",
                edge.base,
                edge.startup_stderr()
            );
        }
        match client
            .get(format!("{}/.well-known/radis/status", edge.base))
            .timeout(Duration::from_millis(500))
            .send()
            .await
        {
            Ok(r)
                if r.status() == 200
                    && r.headers()
                        .get("content-type")
                        .and_then(|v| v.to_str().ok())
                        == Some("application/json") =>
            {
                match r.text().await {
                    Ok(body)
                        if body.starts_with("{\"origin_requests\":")
                            && body.contains("\"invalidations\":") =>
                    {
                        break;
                    }
                    Ok(body) => last_probe = format!("unexpected status body: {body}"),
                    Err(error) => last_probe = format!("status body: {error}"),
                }
            }
            Ok(r) => last_probe = format!("status {}, headers {:?}", r.status(), r.headers()),
            Err(error) => last_probe = error.to_string(),
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    edge
}

/// Start an origin and an edge in front of it with default options.
pub async fn spawn_pair() -> (Origin, Edge) {
    let origin = spawn_origin().await;
    let edge = spawn_edge(&origin, EdgeOptions::default()).await;
    (origin, edge)
}

/// The `Cache-Status` value the edge added, or `""`.
pub fn cache_status(resp: &reqwest::Response) -> String {
    resp.headers()
        .get("cache-status")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_string()
}

/// One counter out of the status document, without pulling in a JSON
/// dependency — the shape is a fixed contract, so a fixed reader is fair.
pub fn counter(json: &str, name: &str) -> u64 {
    let needle = format!("\"{name}\":");
    let start = json
        .find(&needle)
        .unwrap_or_else(|| panic!("{name} missing from {json}"))
        + needle.len();
    let rest = &json[start..];
    let end = rest
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(rest.len());
    rest[..end]
        .parse()
        .unwrap_or_else(|_| panic!("{name} is not a number in {json}"))
}

/// Fetch the edge's status document.
pub async fn status(client: &reqwest::Client, edge: &Edge) -> String {
    client
        .get(format!("{}/.well-known/radis/status", edge.base))
        .send()
        .await
        .expect("status request")
        .text()
        .await
        .expect("status body")
}

/// Poll until `check` passes or the deadline expires.
///
/// Used instead of a bare sleep wherever the edge does something
/// asynchronously (a background revalidation, say), so the tests are slow
/// only when something is actually wrong.
pub async fn eventually<F, Fut>(what: &str, timeout: Duration, mut check: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = Instant::now() + timeout;
    loop {
        if check().await {
            return;
        }
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
