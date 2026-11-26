//! The load generator: fire many concurrent requests at one URL, then
//! report latency, throughput, and — the number the whole demo is about —
//! how many of those requests the origin actually had to serve.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Request, Uri};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use serde::Deserialize;
use tokio::sync::Semaphore;

type HttpClient = Client<HttpConnector, Full<Bytes>>;

/// One blast run's configuration.
pub struct BlastConfig {
    /// The URL to hammer, e.g. `http://127.0.0.1:8080/article/1`.
    pub url: String,
    /// When set, each complete response body must equal these bytes.
    pub expected_body: Option<String>,
    /// Maximum number of requests in flight at once.
    pub concurrency: usize,
    /// Total number of requests to fire.
    pub requests: usize,
    /// The origin's `/counters` endpoint, fetched before and after the run.
    pub origin_counters_url: String,
    /// An edge's `/.well-known/radis/status` endpoint, if any. Unreachable
    /// is treated as "no edge present", not an error.
    pub edge_status_url: String,
    /// Number of distinct cache keys to spread `requests` across, by
    /// appending a distinct `?k=<i>` query component to `url` per key.
    /// `1` (the default) sends every request at `url` completely unchanged
    /// — this is what keeps `--key-space 1` byte-compatible with the
    /// pre-key-space report shape. Values above `1` exercise origin
    /// admission rather than request collapsing: distinct keys can never
    /// be collapsed onto one another, so they are the shape of load that
    /// proves (or disproves) a concurrency *budget* rather than a
    /// same-key stampede. See `demo/stampede/README.md`, "Two protection
    /// modes".
    pub key_space: usize,
    /// Optional peak-origin-concurrency budget. When set,
    /// [`BlastReport::concurrency_exit_code`] makes the run fail if the
    /// origin's own `max_inflight` gauge (see `OriginCounters`) ever
    /// exceeded it, if origin counters were unreachable, or if any client
    /// request failed.
    pub assert_max_origin_concurrency: Option<u64>,
}

/// A snapshot of the origin's `GET /counters` response.
#[derive(Debug, Clone, Deserialize)]
pub struct OriginCounters {
    /// Total requests the origin has served (excluding `/counters` itself).
    pub requests_total: u64,
    #[serde(default)]
    #[allow(dead_code)] // kept for completeness / future reporting
    requests_by_path: HashMap<String, u64>,
    /// Requests currently inside the origin's counted middleware span.
    /// Test/demo instrumentation, not RADIS profile surface — see
    /// `demo/stampede/README.md`.
    #[serde(default)]
    #[allow(dead_code)] // a point-in-time snapshot; the peak below is what reports use
    pub current_inflight: u64,
    /// High-water mark of `current_inflight` since the origin started, or
    /// since its last `/counters/reset`. Test/demo instrumentation, not
    /// RADIS profile surface — see `demo/stampede/README.md`.
    #[serde(default)]
    pub max_inflight: u64,
}

/// A snapshot of an edge's `GET /.well-known/radis/status` response.
#[derive(Debug, Clone, Deserialize)]
pub struct EdgeStatus {
    /// Requests the edge itself forwarded to the origin.
    pub origin_requests: u64,
    /// Requests served straight from cache.
    pub cache_hits: u64,
    /// Concurrent requests collapsed into a single origin fetch.
    pub collapsed: u64,
    /// Requests served stale while revalidating.
    pub stale_served: u64,
    /// Entries currently held in the edge's cache.
    pub entries: u64,
    /// Group invalidations processed.
    pub invalidations: u64,
}

/// The outcome of a completed blast run.
pub struct BlastReport {
    /// The target URL that was blasted.
    pub target: String,
    /// Number of requests fired.
    pub client_requests: usize,
    /// Number of complete 2xx responses matching the optional expected body.
    pub ok: usize,
    /// Requests with transport/body errors, non-2xx status, or a body mismatch.
    pub errors: usize,
    /// 50th percentile latency.
    pub p50: Duration,
    /// 90th percentile latency.
    pub p90: Duration,
    /// 95th percentile latency.
    pub p95: Duration,
    /// 99th percentile latency.
    pub p99: Duration,
    /// 99.9th percentile latency.
    pub p99_9: Duration,
    /// Maximum observed latency.
    pub max: Duration,
    /// Wall-clock time for the whole run.
    pub total_wall: Duration,
    /// Origin counters fetched before the run started.
    pub origin_before: Option<OriginCounters>,
    /// Origin counters fetched after the run finished.
    pub origin_after: Option<OriginCounters>,
    /// Edge status fetched before the run started, if an edge is present.
    pub edge_before: Option<EdgeStatus>,
    /// Edge status fetched after the run finished, if an edge is present.
    pub edge_after: Option<EdgeStatus>,
    /// Echoed from [`BlastConfig::key_space`]. `1` means every request hit
    /// the same key — this is also what keeps [`Display`](std::fmt::Display)
    /// byte-compatible with the pre-key-space report shape.
    pub key_space: usize,
    /// Echoed from [`BlastConfig::assert_max_origin_concurrency`].
    pub assert_max_origin_concurrency: Option<u64>,
}

impl BlastReport {
    /// How many requests the origin served *during this run*, if origin
    /// counters were reachable both before and after.
    #[must_use]
    pub fn origin_delta(&self) -> Option<u64> {
        match (&self.origin_before, &self.origin_after) {
            (Some(before), Some(after)) => after.requests_total.checked_sub(before.requests_total),
            _ => None,
        }
    }

    /// The peak concurrent-origin-request count observed during this run,
    /// read from the origin's own `max_inflight` gauge (`OriginCounters`)
    /// *after* the run. `None` if origin counters were unreachable after
    /// the run.
    ///
    /// This is the after-snapshot alone, not a during-run delta: unlike
    /// `requests_total`, `max_inflight` is a high-water mark, not a
    /// monotonically-increasing count, so there is no meaningful
    /// "before -> after" subtraction for it. If `origin_before`'s
    /// `max_inflight` was already nonzero, some of that peak may predate
    /// this run — `Display` below calls that out and recommends
    /// `POST /counters/reset` before blasting for a clean number.
    #[must_use]
    pub fn peak_origin_concurrency(&self) -> Option<u64> {
        self.origin_after.as_ref().map(|c| c.max_inflight)
    }

    /// Client-observed throughput, in requests per second.
    #[must_use]
    pub fn requests_per_sec(&self) -> f64 {
        self.client_requests as f64 / self.total_wall.as_secs_f64()
    }

    /// The process exit code this report implies: nonzero only when
    /// `assert_max_origin` was given and the origin served more requests
    /// than that, any client failed, no requests ran, or counters were unverifiable.
    #[must_use]
    pub fn exit_code(&self, assert_max_origin: Option<u64>) -> i32 {
        match assert_max_origin {
            None => 0,
            Some(max) => match self.origin_delta() {
                Some(delta)
                    if delta <= max
                        && self.client_requests > 0
                        && self.ok == self.client_requests
                        && self.errors == 0 =>
                {
                    0
                }
                _ => 1,
            },
        }
    }

    /// The process exit code contribution from
    /// `assert_max_origin_concurrency` (`BlastConfig`/`Display`'s "budget").
    /// Nonzero when: peak origin concurrency exceeded the budget; origin
    /// counters could not be verified at all (consistent with `exit_code`'s
    /// treatment of `--assert-max-origin`); or any client request failed.
    ///
    /// Both assertion modes require complete successful client responses.
    #[must_use]
    pub fn concurrency_exit_code(&self) -> i32 {
        match self.assert_max_origin_concurrency {
            None => 0,
            Some(max) => {
                let peak_within_budget =
                    matches!(self.peak_origin_concurrency(), Some(peak) if peak <= max);
                if peak_within_budget
                    && self.client_requests > 0
                    && self.ok == self.client_requests
                    && self.errors == 0
                    && self.origin_delta().is_some()
                {
                    0
                } else {
                    1
                }
            }
        }
    }
}

impl std::fmt::Display for BlastReport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writeln!(f, "stampede blast report — target: {}", self.target)?;
        writeln!(
            f,
            "------------------------------------------------------------"
        )?;
        writeln!(f, "client requests : {}", self.client_requests)?;
        writeln!(f, "  ok            : {}", self.ok)?;
        writeln!(f, "  errors        : {}", self.errors)?;
        // Everything in this block is new, and gated on key_space > 1 so
        // that --key-space 1 (the default) prints byte-for-byte what this
        // report always printed — existing tests/scripts must not notice
        // key-space's addition.
        if self.key_space > 1 {
            writeln!(f, "distinct keys   : {}", self.key_space)?;
        }
        match (&self.origin_before, &self.origin_after) {
            (Some(before), Some(after)) => {
                writeln!(
                    f,
                    "origin requests : {} -> {} (served during run: {})",
                    before.requests_total,
                    after.requests_total,
                    self.origin_delta().unwrap_or_default()
                )?;
                if self.key_space > 1 {
                    let note = if before.max_inflight > 0 {
                        "  (nonzero before the run — POST /counters/reset first for a clean peak)"
                    } else {
                        ""
                    };
                    writeln!(
                        f,
                        "origin max_inflight (peak concurrency): {} -> {}{note}",
                        before.max_inflight, after.max_inflight
                    )?;
                }
            }
            _ => writeln!(
                f,
                "origin requests : unavailable (origin-counters endpoint unreachable)"
            )?,
        }
        match &self.edge_after {
            Some(status) => writeln!(
                f,
                "edge status     : cache_hits={} collapsed={} stale_served={} entries={} invalidations={}",
                status.cache_hits,
                status.collapsed,
                status.stale_served,
                status.entries,
                status.invalidations
            )?,
            None => writeln!(f, "edge status     : not present")?,
        }
        writeln!(
            f,
            "latency         : p50={:?} p90={:?} p95={:?} p99={:?} p99.9={:?} max={:?}",
            self.p50, self.p90, self.p95, self.p99, self.p99_9, self.max
        )?;
        writeln!(
            f,
            "throughput      : {:.1} req/s over {:?}",
            self.requests_per_sec(),
            self.total_wall
        )?;
        writeln!(
            f,
            "------------------------------------------------------------"
        )?;
        if self.key_space > 1 {
            match (
                self.peak_origin_concurrency(),
                self.assert_max_origin_concurrency,
            ) {
                (Some(peak), Some(budget)) => writeln!(
                    f,
                    ">>> {} keys, peak origin concurrency {peak} (budget {budget}) <<<",
                    self.key_space
                )?,
                (Some(peak), None) => writeln!(
                    f,
                    ">>> {} keys, peak origin concurrency {peak} <<<",
                    self.key_space
                )?,
                (None, _) => writeln!(
                    f,
                    ">>> {} keys, peak origin concurrency unavailable (origin counters unreachable) <<<",
                    self.key_space
                )?,
            }
        } else if let Some(delta) = self.origin_delta() {
            writeln!(
                f,
                ">>> {} client requests -> {delta} origin request(s) <<<",
                self.client_requests
            )?;
        }
        Ok(())
    }
}

fn build_client() -> HttpClient {
    Client::builder(TokioExecutor::new()).build(HttpConnector::new())
}

async fn send_one(client: &HttpClient, uri: Uri, expected_body: Option<&str>) -> (Duration, bool) {
    let start = Instant::now();
    let req = Request::get(uri)
        .body(Full::new(Bytes::new()))
        .expect("well-formed request");
    let success = match client.request(req).await {
        Ok(resp) => {
            let ok = resp.status().is_success();
            // Drain the body so hyper can return the connection to the pool.
            match resp.into_body().collect().await {
                Ok(body) => {
                    ok && expected_body
                        .is_none_or(|expected| body.to_bytes().as_ref() == expected.as_bytes())
                }
                Err(_) => false,
            }
        }
        Err(_) => false,
    };
    (start.elapsed(), success)
}

async fn fetch_json<T: for<'de> Deserialize<'de>>(client: &HttpClient, url: &str) -> Option<T> {
    let uri: Uri = url.parse().ok()?;
    let req = Request::get(uri).body(Full::new(Bytes::new())).ok()?;
    let resp = tokio::time::timeout(Duration::from_secs(3), client.request(req))
        .await
        .ok()?
        .ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let body = resp.into_body().collect().await.ok()?.to_bytes();
    serde_json::from_slice(&body).ok()
}

fn percentile(sorted: &[Duration], p: f64) -> Duration {
    if sorted.is_empty() {
        return Duration::ZERO;
    }
    let rank = (((sorted.len() - 1) as f64) * p).round() as usize;
    sorted[rank]
}

/// Builds the URL for the `i`-th of `key_space` distinct cache keys derived
/// from `base`. `key_space <= 1` returns `base` completely unchanged — the
/// load-bearing case for `--key-space 1`'s byte-compatibility with the
/// pre-key-space behavior, since it means the single request every blast
/// run has always sent is untouched, not merely "key 0 of 1" under a new
/// code path that happens to look the same.
///
/// A query component (`?k=<i>` / `&k=<i>`), not a path segment, because it
/// works for any `base` a caller supplies — a `/counters`-style URL with no
/// numeric path segment to vary included — while still changing the string
/// the edge's cache key is derived from (method, host, path *and* query;
/// see `edge/radis-edge/README.md`'s decision ladder). The origin itself
/// ignores unrecognized query parameters, so the same handler still answers
/// every key.
fn keyed_url(base: &str, key_space: usize, i: usize) -> String {
    if key_space <= 1 {
        return base.to_string();
    }
    let sep = if base.contains('?') { '&' } else { '?' };
    format!("{base}{sep}k={i}")
}

/// Run a blast: fetch before/after origin and edge snapshots, fire
/// `config.requests` requests — spread across `config.key_space` distinct
/// cache keys, `1` by default — with at most `config.concurrency` in
/// flight, and report the results.
pub async fn run(config: &BlastConfig) -> BlastReport {
    let client = Arc::new(build_client());
    let key_space = config.key_space.max(1);
    let uris: Arc<Vec<Uri>> = Arc::new(
        (0..key_space)
            .map(|i| {
                keyed_url(&config.url, key_space, i)
                    .parse()
                    .expect("--url must be a valid URL")
            })
            .collect(),
    );

    if config.concurrency > 1000 {
        eprintln!(
            "note: --concurrency {} needs a raised file-descriptor limit \
             (ulimit -n) above that value; see demo/stampede/README.md",
            config.concurrency
        );
    }

    let origin_before = fetch_json::<OriginCounters>(&client, &config.origin_counters_url).await;
    let edge_before = fetch_json::<EdgeStatus>(&client, &config.edge_status_url).await;

    let semaphore = Arc::new(Semaphore::new(config.concurrency.max(1)));
    let start = Instant::now();
    let mut handles = Vec::with_capacity(config.requests);
    for i in 0..config.requests {
        let client = client.clone();
        let uri = uris[i % key_space].clone();
        let semaphore = semaphore.clone();
        let expected_body = config.expected_body.clone();
        handles.push(tokio::spawn(async move {
            let _permit = semaphore
                .acquire_owned()
                .await
                .expect("semaphore not closed");
            send_one(&client, uri, expected_body.as_deref()).await
        }));
    }

    let mut latencies = Vec::with_capacity(config.requests);
    let mut ok = 0usize;
    let mut errors = 0usize;
    for handle in handles {
        let (elapsed, success) = handle.await.expect("request task panicked");
        latencies.push(elapsed);
        if success {
            ok += 1;
        } else {
            errors += 1;
        }
    }
    let total_wall = start.elapsed();
    latencies.sort_unstable();

    let origin_after = fetch_json::<OriginCounters>(&client, &config.origin_counters_url).await;
    let edge_after = fetch_json::<EdgeStatus>(&client, &config.edge_status_url).await;

    BlastReport {
        target: config.url.clone(),
        client_requests: config.requests,
        ok,
        errors,
        p50: percentile(&latencies, 0.50),
        p90: percentile(&latencies, 0.90),
        p95: percentile(&latencies, 0.95),
        p99: percentile(&latencies, 0.99),
        p99_9: percentile(&latencies, 0.999),
        max: latencies.last().copied().unwrap_or_default(),
        total_wall,
        origin_before,
        origin_after,
        edge_before,
        edge_after,
        key_space,
        assert_max_origin_concurrency: config.assert_max_origin_concurrency,
    }
}

#[cfg(test)]
mod tests {
    use super::keyed_url;

    #[test]
    fn key_space_one_leaves_the_url_untouched() {
        // The load-bearing byte-compatibility case: --key-space 1 (the
        // default) must not append anything, for any `i`.
        assert_eq!(
            keyed_url("http://127.0.0.1:8080/article/7", 1, 0),
            "http://127.0.0.1:8080/article/7"
        );
        assert_eq!(
            keyed_url("http://127.0.0.1:8080/article/7", 0, 0),
            "http://127.0.0.1:8080/article/7",
            "key_space of 0 is clamped to 1, same as key_space of 1"
        );
    }

    #[test]
    fn key_space_above_one_produces_genuinely_distinct_urls() {
        let n = 200;
        let urls: std::collections::HashSet<String> = (0..n)
            .map(|i| keyed_url("http://127.0.0.1:8080/article/7", n, i))
            .collect();
        assert_eq!(
            urls.len(),
            n,
            "each of the {n} keys must produce a distinct URL, and therefore a distinct edge cache key"
        );
        for url in &urls {
            assert!(
                url.starts_with("http://127.0.0.1:8080/article/7?k="),
                "unexpected shape: {url}"
            );
        }
    }

    #[test]
    fn key_space_appends_after_an_existing_query_string() {
        assert_eq!(
            keyed_url("http://127.0.0.1:8080/article/7?stampede=1", 2, 0),
            "http://127.0.0.1:8080/article/7?stampede=1&k=0"
        );
    }
}
