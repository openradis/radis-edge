//! The simulated origin: an article site that dogfoods `radis-tower` for
//! its caching policy, and counts every request it serves so the stampede
//! demo can prove how few of them actually arrive here.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::extract::{Path, Request, State};
use axum::middleware::{self, Next};
use axum::response::{Html, Json, Response};
use axum::routing::{get, post};
use radis_core::{CachePolicy, Group, GroupError, IntoGroup, seconds};
use radis_tower::{Delivery, RadisLayer};
use serde_json::json;

/// A typed article identifier, matching the `examples/axum-site` pattern:
/// `article:{id}` group names live in exactly one place.
struct ArticleId(u64);

impl IntoGroup for ArticleId {
    fn into_group(self) -> Group {
        Group::new(format!("article:{}", self.0)).expect("well-formed group")
    }
}

fn index_group() -> Result<Group, GroupError> {
    Group::new("articles:index")
}

/// Request counters, exposed read-only at `GET /counters`.
///
/// Incremented from a middleware that wraps the whole router, so every
/// request that reaches the origin is counted exactly once — including 404s
/// — except requests under `/counters` itself, which are instrumentation,
/// not application traffic.
///
/// `current_inflight`/`max_inflight` are test/demo instrumentation for the
/// key-space (origin admission) blast mode, not part of the RADIS profile
/// surface — see `demo/stampede/README.md`. They participate in exactly the
/// same requests `total`/`by_path` do, via the same middleware guard.
#[derive(Default)]
struct Counters {
    total: AtomicU64,
    by_path: Mutex<HashMap<String, u64>>,
    /// Requests currently inside the counted middleware span (i.e. between
    /// `enter()` and the guard's drop).
    current_inflight: AtomicU64,
    /// High-water mark of `current_inflight` since start or the last
    /// `/counters/reset`.
    max_inflight: AtomicU64,
}

impl Counters {
    fn record(&self, path: &str) {
        self.total.fetch_add(1, Ordering::Relaxed);
        let mut by_path = self.by_path.lock().unwrap();
        *by_path.entry(path.to_owned()).or_insert(0) += 1;
    }

    /// Marks one counted request as beginning, bumping `current_inflight`
    /// and racing it against `max_inflight` in the same step so no update
    /// can be observed between the two. Returns a guard that decrements
    /// `current_inflight` on drop — including on panic or early return, so
    /// no counted request can leak an inflight slot.
    fn enter(counters: Arc<Counters>) -> InflightGuard {
        let current = counters.current_inflight.fetch_add(1, Ordering::Relaxed) + 1;
        counters.max_inflight.fetch_max(current, Ordering::Relaxed);
        InflightGuard { counters }
    }

    fn reset(&self) {
        self.total.store(0, Ordering::Relaxed);
        self.by_path.lock().unwrap().clear();
        // current_inflight is a live gauge, not a counter: zeroing it while
        // requests are actually in flight would make a later decrement
        // underflow. Only the high-water mark restarts its window.
        self.max_inflight.store(0, Ordering::Relaxed);
    }

    fn snapshot(&self) -> (u64, HashMap<String, u64>, u64, u64) {
        (
            self.total.load(Ordering::Relaxed),
            self.by_path.lock().unwrap().clone(),
            self.current_inflight.load(Ordering::Relaxed),
            self.max_inflight.load(Ordering::Relaxed),
        )
    }
}

/// RAII guard returned by [`Counters::enter`]; decrements `current_inflight`
/// when the counted request finishes, however it finishes.
struct InflightGuard {
    counters: Arc<Counters>,
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.counters
            .current_inflight
            .fetch_sub(1, Ordering::Relaxed);
    }
}

#[derive(Clone)]
struct AppState {
    articles: Arc<Mutex<HashMap<u64, String>>>,
    counters: Arc<Counters>,
    delay: Duration,
}

async fn count_requests(State(state): State<AppState>, req: Request, next: Next) -> Response {
    if !req.uri().path().starts_with("/counters") {
        state.counters.record(req.uri().path());
        let _inflight = Counters::enter(state.counters.clone());
        return next.run(req).await;
    }
    next.run(req).await
}

async fn get_article(State(state): State<AppState>, Path(id): Path<u64>) -> Delivery<Html<String>> {
    // The simulated render cost: this is the work the origin would rather
    // not repeat 10,000 times for the same article.
    tokio::time::sleep(state.delay).await;

    let text = state
        .articles
        .lock()
        .unwrap()
        .get(&id)
        .cloned()
        .unwrap_or_else(|| format!("Article {id} has not been edited yet."));
    let body = Html(format!("<h1>Article {id}</h1><p>{text}</p>"));

    Delivery::new(body)
        .cache(
            CachePolicy::public()
                .browser_ttl(seconds(10))
                .shared_ttl(seconds(60))
                .stale_while_revalidate(seconds(300))
                // Ordinary staleness (expired, never invalidated) may be
                // served while the origin is down for up to an hour.
                // Invalidation is stricter: an invalidated entry is never
                // served — stale-if-error included — until revalidated,
                // which is exactly what `demo/walkthrough.sh`'s finale
                // demonstrates.
                .stale_if_error(seconds(3600)),
        )
        .group(ArticleId(id))
        .group(index_group().expect("well-formed group"))
}

async fn edit_article(
    State(state): State<AppState>,
    Path(id): Path<u64>,
    new_text: String,
) -> Delivery<&'static str> {
    state.articles.lock().unwrap().insert(id, new_text);

    // Never cached itself, but announces which groups just went stale.
    Delivery::new("updated")
        .cache(CachePolicy::no_store())
        .invalidates(ArticleId(id))
        .invalidates(index_group().expect("well-formed group"))
}

async fn get_counters(State(state): State<AppState>) -> Delivery<Json<serde_json::Value>> {
    let (total, by_path, current_inflight, max_inflight) = state.counters.snapshot();
    Delivery::new(Json(json!({
        "requests_total": total,
        "requests_by_path": by_path,
        "current_inflight": current_inflight,
        "max_inflight": max_inflight,
    })))
    .cache(CachePolicy::no_store())
}

async fn reset_counters(State(state): State<AppState>) -> &'static str {
    state.counters.reset();
    "reset\n"
}

/// Build the origin's Axum router, with a fresh in-memory article store and
/// request counters, and `delay` applied to every `GET /article/{id}`.
pub fn build_router(delay: Duration) -> Router {
    let state = AppState {
        articles: Arc::new(Mutex::new(HashMap::new())),
        counters: Arc::new(Counters::default()),
        delay,
    };

    Router::new()
        .route("/article/{id}", get(get_article))
        .route("/article/{id}/edit", post(edit_article))
        .route("/counters", get(get_counters))
        .route("/counters/reset", post(reset_counters))
        .with_state(state.clone())
        .layer(middleware::from_fn_with_state(state, count_requests))
        .layer(RadisLayer::new())
}
