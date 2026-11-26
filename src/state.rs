//! Everything the proxy shares across requests.

use std::sync::Arc;

use pingora::protocols::http::client::HttpSession;
use pingora::upstreams::peer::HttpPeer;

use crate::cache::Cache;
use crate::collapse::Collapser;
use crate::config::Config;
use crate::metrics::Metrics;
use crate::origin_admission::OriginGate;

/// Shared, immutable-after-startup state: configuration, the store, the
/// in-flight registry, the counters, and the client connector used for
/// background revalidation.
pub struct EdgeState {
    /// Validated configuration.
    pub cfg: Config,
    /// The response store.
    pub cache: Cache,
    /// Single-flight registry.
    pub collapser: Arc<Collapser>,
    /// Process-wide origin concurrency budget. Disabled unless the operator
    /// set `--origin-max-inflight`.
    pub origin_gate: OriginGate,
    /// Counters behind the status endpoint.
    pub metrics: Metrics,
    /// Slots for out-of-band invalidation connections discarding an
    /// ignored request body before they close (the graceful-close budget's
    /// concurrency bound; see `proxy::INVALIDATE_CONCURRENT_DRAINS`).
    pub invalidate_drains: tokio::sync::Semaphore,
    /// Prebuilt origin peer, cloned per request. Built once so a request
    /// never pays for name resolution.
    peer: HttpPeer,
    /// Client used by background `stale-while-revalidate` refreshes. The
    /// foreground path uses pingora's own proxy connector instead.
    pub connector: pingora::connectors::http::Connector,
}

impl EdgeState {
    /// Build the shared state from a validated configuration.
    #[must_use]
    pub fn new(cfg: Config) -> Arc<EdgeState> {
        let cache = Cache::new(
            cfg.max_entries,
            cfg.max_variants_per_key,
            cfg.max_cache_bytes,
        );
        let mut peer = HttpPeer::new(cfg.origin_addr, false, String::new());
        // Pingora's proxy path copies these peer options onto its upstream
        // session. The manual paths go through `connect_origin` below,
        // which applies the same read/write values explicitly.
        peer.options.connection_timeout = Some(cfg.origin_io_timeout);
        peer.options.total_connection_timeout = Some(cfg.origin_io_timeout);
        peer.options.read_timeout = Some(cfg.origin_io_timeout);
        peer.options.write_timeout = Some(cfg.origin_io_timeout);
        let origin_gate = match cfg.origin_admission {
            None => OriginGate::disabled(),
            Some(a) => OriginGate::new(a.max_inflight, a.max_queued, a.queue_wait),
        };
        Arc::new(EdgeState {
            cache,
            collapser: Collapser::new(),
            origin_gate,
            metrics: Metrics::default(),
            invalidate_drains: tokio::sync::Semaphore::new(
                crate::proxy::INVALIDATE_CONCURRENT_DRAINS,
            ),
            peer,
            connector: pingora::connectors::http::Connector::new(None),
            cfg,
        })
    }

    /// A fresh peer pointing at the configured origin.
    #[must_use]
    pub fn origin_peer(&self) -> Box<HttpPeer> {
        Box::new(self.peer.clone())
    }

    /// Open an origin session for a manually-owned exchange.
    ///
    /// Pingora applies peer I/O deadlines itself on the ordinary proxy
    /// path, but its low-level connector intentionally does not copy the
    /// read/write options onto an HTTP/1 session. Centralizing that step
    /// here keeps conditional validation, schema refetch, and background
    /// refreshes under the exact same no-progress bound.
    pub async fn connect_origin(&self, peer: &HttpPeer) -> pingora::Result<(HttpSession, bool)> {
        let (mut session, reused) = self.connector.get_http_session(peer).await?;
        let timeout = Some(self.cfg.origin_io_timeout);
        session.set_read_timeout(timeout);
        session.set_write_timeout(timeout);
        Ok((session, reused))
    }
}
