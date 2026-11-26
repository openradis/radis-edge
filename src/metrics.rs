//! Atomic counters behind `GET /.well-known/radis/status`.
//!
//! The JSON shape is a contract with the demo tooling and is asserted
//! byte-for-byte by `tests/edge.rs`; the field order below is part of it.

use std::sync::atomic::{AtomicU64, Ordering};

/// Process-lifetime counters for the running edge.
///
/// All counters are monotonic except `entries`, which is a gauge read from
/// the cache at snapshot time and therefore not stored here.
#[derive(Debug, Default)]
pub struct Metrics {
    /// Requests actually written to the origin, including background
    /// revalidations and connection retries.
    pub origin_requests: AtomicU64,
    /// Responses served out of the store (fresh, stale, or collapsed).
    pub cache_hits: AtomicU64,
    /// Requests that waited on another request's origin fetch instead of
    /// making their own.
    pub collapsed: AtomicU64,
    /// Responses served past their freshness lifetime, under
    /// `stale-while-revalidate` or `stale-if-error`.
    pub stale_served: AtomicU64,
    /// (event, group) pairs applied: one invalidation naming three groups
    /// increments this by three.
    pub invalidations: AtomicU64,

    // The counters below are internal: logs, diagnostics and tests only.
    // They are deliberately **not** in `snapshot_json` — the status
    // document's shape is a contract with existing tooling, and origin
    // admission is an experimental, opt-in capability that must not change
    // it.
    /// Requests granted origin capacity by the admission gate.
    pub origin_admitted: AtomicU64,
    /// Admitted requests that had to wait in the bounded queue first. A
    /// subset of `origin_admitted`.
    pub origin_queued: AtomicU64,
    /// Requests shed because the admission queue was full.
    pub origin_shed_full: AtomicU64,
    /// Requests shed because they waited out the admission deadline.
    pub origin_shed_timeout: AtomicU64,
    /// Background `stale-while-revalidate` refreshes abandoned because no
    /// origin capacity was free. The stale entry is left in place.
    pub refresh_deferred: AtomicU64,
}

impl Metrics {
    /// Add one to a counter.
    pub fn bump(counter: &AtomicU64) {
        counter.fetch_add(1, Ordering::Relaxed);
    }

    /// Add `n` to a counter.
    pub fn add(counter: &AtomicU64, n: u64) {
        counter.fetch_add(n, Ordering::Relaxed);
    }

    /// Render the status document.
    ///
    /// `entries` is passed in rather than tracked here because it is a
    /// gauge owned by the cache.
    ///
    /// # Examples
    ///
    /// ```
    /// use radis_edge::metrics::Metrics;
    ///
    /// let m = Metrics::default();
    /// assert_eq!(
    ///     m.snapshot_json(0),
    ///     r#"{"origin_requests":0,"cache_hits":0,"collapsed":0,"stale_served":0,"entries":0,"invalidations":0}"#
    /// );
    /// ```
    #[must_use]
    pub fn snapshot_json(&self, entries: u64) -> String {
        let get = |c: &AtomicU64| c.load(Ordering::Relaxed);
        format!(
            concat!(
                "{{\"origin_requests\":{},\"cache_hits\":{},\"collapsed\":{},",
                "\"stale_served\":{},\"entries\":{},\"invalidations\":{}}}"
            ),
            get(&self.origin_requests),
            get(&self.cache_hits),
            get(&self.collapsed),
            get(&self.stale_served),
            entries,
            get(&self.invalidations),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_snapshot_has_the_exact_contracted_shape() {
        let m = Metrics::default();
        assert_eq!(
            m.snapshot_json(0),
            "{\"origin_requests\":0,\"cache_hits\":0,\"collapsed\":0,\
             \"stale_served\":0,\"entries\":0,\"invalidations\":0}"
        );
    }

    #[test]
    fn the_admission_counters_stay_out_of_the_contracted_document() {
        let m = Metrics::default();
        Metrics::add(&m.origin_admitted, 5);
        Metrics::add(&m.origin_queued, 4);
        Metrics::add(&m.origin_shed_full, 3);
        Metrics::add(&m.origin_shed_timeout, 2);
        Metrics::add(&m.refresh_deferred, 1);
        assert_eq!(
            m.snapshot_json(0),
            "{\"origin_requests\":0,\"cache_hits\":0,\"collapsed\":0,\
             \"stale_served\":0,\"entries\":0,\"invalidations\":0}",
            "origin admission must not widen the status contract"
        );
    }

    #[test]
    fn counters_are_reflected_in_order() {
        let m = Metrics::default();
        Metrics::add(&m.origin_requests, 3);
        Metrics::bump(&m.cache_hits);
        Metrics::add(&m.collapsed, 99);
        Metrics::bump(&m.stale_served);
        Metrics::add(&m.invalidations, 2);
        assert_eq!(
            m.snapshot_json(7),
            "{\"origin_requests\":3,\"cache_hits\":1,\"collapsed\":99,\
             \"stale_served\":1,\"entries\":7,\"invalidations\":2}"
        );
    }
}
