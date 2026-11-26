//! Background `stale-while-revalidate` refreshes.
//!
//! When a stale-but-servable entry is handed to a client, the client's own
//! request is already finished — the refresh has to happen out of band. It
//! runs against pingora's client connector rather than the proxy path,
//! which is what lets it send a *conditional* request and act on a `304 Not
//! Modified`: it owns both halves of the exchange.
//!
//! What it does **not** own is the meaning of any of that. Validators, the
//! `304` merge, and the `200` replacement all come from
//! [`validation`], which the foreground path calls too;
//! this module is the background *orchestration* and nothing else:
//!
//! - "Trigger ONE background revalidation" is enforced by
//!   [`Collapser::try_lead`](crate::collapse::Collapser::try_lead): the
//!   refresh takes the same single-flight lock a foreground miss would,
//!   then rechecks the selected entry. A delayed stale hit cannot start a
//!   second refresh after the first one has replaced its observation. A
//!   cold request arriving mid-refresh waits for it instead of racing it.
//! - The refresh is **per selected representation**, and structurally so:
//!   a [`Job`] carries the variant's own selector, it leads that variant's
//!   flight and no other, and the only entry it can refresh or replace is
//!   the one that selector names. A stale English copy therefore refreshes
//!   English while the Vary schema is unchanged. A schema transition can
//!   retire the whole observed family, including other languages. The conditional request it sends carries the
//!   selecting fields back to the origin, so the representation it asks
//!   about is the representation it holds.
//! - Origin capacity is *try-acquired* and never queued for: a waiting
//!   position belongs to a client with nothing to be served, and this
//!   refresh already has a perfectly good stale representation.
//! - The client is not waiting, so a failure changes nothing: the stale
//!   entry stays exactly as it was.

use std::sync::Arc;
use std::time::Duration;

use bytes::BytesMut;
use log::{debug, warn};

use crate::cache::{Lookup, StoredResponse, Usability};
use crate::collapse::{FlightKey, Outcome};
use crate::metrics::Metrics;
use crate::state::EdgeState;
use crate::validation::{self, NotModified, Replacement, Validators};
use crate::vary::{Selector, VarySpec};

/// What a background refresh needs to know to repeat the original request.
#[derive(Debug, Clone)]
pub struct Job {
    /// Primary cache key being refreshed.
    pub key: String,
    /// The schema this resource's representations are stored under.
    pub vary: VarySpec,
    /// The selected representation. Refreshes apply only to this selector
    /// under the same Vary schema; a schema transition can retire the
    /// observed family before a later request fetches its replacement.
    pub selector: Selector,
    /// `Host` to send.
    pub host: String,
    /// Request target.
    pub path_and_query: String,
    /// Whether the stored entry came from a `HEAD`.
    pub is_head: bool,
    /// The stale entry, for conditional request headers and for the body to
    /// keep on a `304`.
    pub stale: Arc<StoredResponse>,
}

impl Job {
    /// The flight this job leads: one representation, not one resource.
    fn flight(&self) -> FlightKey {
        FlightKey::Variant(self.key.clone(), self.vary.clone(), self.selector.clone())
    }
}

/// Start a background refresh for `job`, unless one is already in flight
/// for that key — or unless there is no spare origin capacity for it.
///
/// A refresh is a real origin request and consumes the same budget as
/// anything else, but it takes capacity only when capacity is *free*: it
/// never occupies one of the bounded queue positions in front of the gate.
/// Those belong to clients that have nothing to be served; this refresh
/// already has a perfectly good stale representation to fall back on, and
/// it is not worth shedding a cold miss to keep it up to date. When there
/// is nothing free, the refresh is abandoned, the stale entry is left
/// exactly as it was, and the single-flight guard is released so that a
/// later stale hit can try again.
pub fn spawn(state: Arc<EdgeState>, job: Job) {
    let Some(mut guard) = state.collapser.try_lead(&job.flight()) else {
        debug!(
            "revalidation for {} [{}] already in flight",
            job.key,
            job.selector.describe(&job.vary)
        );
        return;
    };
    // Another refresh may have finished between the client's stale lookup
    // and this leadership acquisition. Recheck under the flight guard,
    // before taking origin capacity: the job still needs the same stored
    // representation, schema, and permission to refresh in the background.
    let selecting = job.selector.to_headers(&job.vary).unwrap_or_default();
    let current = state.cache.lookup(&job.key, &selecting);
    let still_stale = matches!(&current, Lookup::Hit(hit)
        if hit.vary == job.vary
            && hit.selector == job.selector
            && Arc::ptr_eq(&hit.entry, &job.stale)
            && hit.usability == Usability::StaleWhileRevalidate);
    if !still_stale {
        guard.set_outcome(if matches!(current, Lookup::Hit(_)) {
            Outcome::Stored
        } else {
            Outcome::NotFetched
        });
        return;
    }
    let Some(permit) = state.origin_gate.try_acquire() else {
        Metrics::bump(&state.metrics.refresh_deferred);
        debug!(
            "no spare origin capacity for a background refresh of {}; \
             keeping the stale entry and deferring",
            job.key
        );
        // No origin failure occurred; waiters may retry but not arm SIE.
        guard.set_outcome(Outcome::NotFetched);
        return;
    };
    tokio::spawn(async move {
        // Held for the whole exchange, released when this task ends.
        let _permit = permit;
        let outcome = run(&state, &job).await;
        let mut guard = guard;
        guard.set_outcome(outcome);
    });
}

async fn run(state: &Arc<EdgeState>, job: &Job) -> Outcome {
    match fetch(state, job).await {
        Ok(outcome) => outcome,
        Err(e) => {
            warn!("background revalidation of {} failed: {e}", job.key);
            Outcome::Failed
        }
    }
}

async fn fetch(state: &Arc<EdgeState>, job: &Job) -> pingora::Result<Outcome> {
    let method = if job.is_head { "HEAD" } else { "GET" };
    // There is no client request to synthesize from, so the selecting
    // fields are rebuilt from the variant's own recorded selector. Sending
    // an unadorned request instead would ask the origin about whichever
    // representation it defaults to, and then store the answer as *this*
    // one — the exact wrong-representation bug the whole selector exists to
    // prevent.
    let selecting = job.selector.to_headers(&job.vary);
    let req = validation::conditional_request(
        method,
        &job.path_and_query,
        &job.host,
        selecting.as_ref(),
        &Validators::from_stored(&job.stale),
    )?;
    // Absence is a selecting value too. Do not add defaults to this request.
    // Keep the actual sent fields for a replacement that changes Vary.
    let request_headers = req.headers.clone();

    let peer = state.origin_peer();
    let (mut session, _reused) = state.connect_origin(&peer).await?;
    Metrics::bump(&state.metrics.origin_requests);

    // The fence opens here, immediately before the request leaves: from now
    // on, any accepted invalidation naming this entry outranks whatever the
    // origin is about to say. See `cache`'s module docs.
    let fetch = state.cache.begin_fetch(&job.key);
    session.write_request_header(req).await?;
    session.finish_request_body().await?;
    validation::read_final_response_header(&mut session).await?;

    let Some(mut resp) = session.response_header().cloned() else {
        return Ok(Outcome::Failed);
    };
    crate::headers::normalize_response(&mut resp)?;
    fetch.record_response(&resp.headers);
    let status = resp.status.as_u16();

    if status == 304 && Validators::from_stored(&job.stale).is_empty() {
        return Ok(Outcome::Failed);
    }
    // There is no downstream reader for a background refresh. Once its
    // headers rule out storage, close it and retire the token immediately;
    // a progressing no-store/error stream must not pin fence history.
    if status != 200 && status != 304 {
        return Ok(if matches!(status, 500 | 502 | 503 | 504) {
            Outcome::Failed
        } else {
            Outcome::NotFetched
        });
    }
    if status == 200
        && (matches!(
            crate::policy::evaluate(
                crate::policy::RequestFacts::default(),
                status,
                &resp.headers
            ),
            crate::policy::Decision::Bypass(_)
        ) || crate::vary::evaluate(&resp.headers).is_err()
            || matches!(
                crate::headers::read_cache_groups(&resp.headers),
                crate::headers::Groups::Malformed(_)
            )
            || resp
                .headers
                .get(http::header::CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.parse::<usize>().ok())
                .is_some_and(|n| n > state.cfg.max_body_bytes))
    {
        return Ok(discard_refreshed_entry(state, job));
    }

    let mut body = BytesMut::new();
    let mut too_large = false;
    while let Some(chunk) = session.read_response_body().await? {
        if body.len() + chunk.len() > state.cfg.max_body_bytes {
            too_large = true;
            break;
        }
        body.extend_from_slice(&chunk);
    }
    if !too_large {
        state
            .connector
            .release_http_session(session, &*peer, Some(Duration::from_secs(30)))
            .await;
    }

    if too_large && status == 200 {
        return Ok(discard_refreshed_entry(state, job));
    }
    if too_large {
        // The object limit governs admission of a successful replacement.
        // An oversized error is still just a failed refresh, and a failed
        // background refresh must leave the stale representation alone.
        debug!(
            "revalidation of {} returned an oversized {status}; keeping the stale entry",
            job.key
        );
        return Ok(Outcome::Failed);
    }

    match status {
        304 => Ok(not_modified(state, job, &resp.headers, &fetch)),
        200 => Ok(replacement(
            state,
            job,
            &request_headers,
            &resp.headers,
            body.freeze(),
            &fetch,
        )),
        _ => {
            // The origin is unhappy but reachable. Keep the stale copy: it
            // may still be usable under `stale-if-error`.
            debug!(
                "revalidation of {} returned {status}; keeping the stale entry",
                job.key
            );
            Ok(Outcome::Failed)
        }
    }
}

/// RFC 9111 §4.3.4, via [`validation::apply_not_modified`], turned into the
/// answer the waiters collapsed onto this refresh need.
fn not_modified(
    state: &Arc<EdgeState>,
    job: &Job,
    fresh: &http::HeaderMap,
    fetch: &crate::cache::Fetch,
) -> Outcome {
    match validation::apply_not_modified(
        state,
        &job.key,
        &job.selector,
        &job.stale,
        fresh,
        job.is_head,
        fetch,
    ) {
        NotModified::Refreshed { .. } => Outcome::Stored,
        NotModified::Fenced => {
            debug!(
                "{}: an invalidation landed during revalidation; the 304 is discarded",
                job.key
            );
            // `Stored`, as before: the entry is still there and still
            // unusable, and a waiter told to look in the store will find
            // that out and re-enter the collapser one at a time — which is
            // exactly what `Failed` would produce, without pretending the
            // exchange itself failed.
            Outcome::Stored
        }
        NotModified::Superseded => {
            debug!(
                "{}: the entry changed while it was being revalidated; the 304 is discarded",
                job.key
            );
            Outcome::Stored
        }
        NotModified::SchemaChanged => {
            // The obsolete family has been retired atomically. The next
            // request must fetch a body under the new selection scheme.
            debug!(
                "{}: a background 304 declared a different Vary; retired the old family",
                job.key
            );
            Outcome::NotFetched
        }
        NotModified::UnmatchedValidator => Outcome::NotFetched,
        NotModified::Dropped(reason) => {
            debug!("{} is no longer cacheable ({reason}); dropped", job.key);
            Outcome::Uncacheable
        }
    }
}

fn replacement(
    state: &Arc<EdgeState>,
    job: &Job,
    request: &http::HeaderMap,
    fresh: &http::HeaderMap,
    body: bytes::Bytes,
    fetch: &crate::cache::Fetch,
) -> Outcome {
    // `RequestFacts::default()`: there is no client request behind this
    // fetch, so nothing about one may narrow what may be stored.
    // The selecting fields, as the origin saw them: the response that comes
    // back is the representation those fields select, so that is what it
    // must be stored as.
    match validation::store_replacement(
        state,
        &job.key,
        request,
        crate::policy::RequestFacts::default(),
        job.is_head,
        fresh,
        body,
        fetch,
    ) {
        Replacement::Stored => Outcome::Stored,
        Replacement::Fenced => {
            debug!(
                "{}: an invalidation landed during revalidation; \
                 the refreshed body is stored as invalidated",
                job.key
            );
            Outcome::Stored
        }
        Replacement::SchemaSuperseded => {
            debug!(
                "{}: a foreground fetch redefined this resource's representations while \
                 the background refresh was in flight; the refresh is discarded",
                job.key
            );
            Outcome::NotFetched
        }
        Replacement::NotStorable(reason) => {
            debug!("{} refresh is not cacheable ({reason})", job.key);
            discard_refreshed_entry(state, job)
        }
    }
}

// Rejected refreshes may remove their original entry, never a concurrent
// replacement. As with a superseded 304, wake waiters to recheck the store.
fn discard_refreshed_entry(state: &EdgeState, job: &Job) -> Outcome {
    if state
        .cache
        .remove_variant_if_same(&job.key, &job.selector, &job.stale)
    {
        Outcome::Uncacheable
    } else {
        Outcome::Stored
    }
}
