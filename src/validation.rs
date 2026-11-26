//! Conditional validation: one implementation, two orchestrations.
//!
//! A stored representation that may not be reused as-is — expired,
//! invalidated, or held under `Cache-Control: no-cache` — is not
//! necessarily a wasted transfer. Its validators are the cheap question
//! "is this still what you would send me?", and a `304 Not Modified`
//! answers it without the body coming back over the wire.
//!
//! Two very different paths ask that question:
//!
//! | path | who runs it | admission | single flight |
//! | --- | --- | --- | --- |
//! | background `stale-while-revalidate` ([`revalidate`](crate::revalidate)) | a spawned task, after the client is already answered | `try_acquire`, never queues | `try_lead`, never waits |
//! | foreground ([`proxy`](crate::proxy)) | the client's own request, which is waiting for the answer | `acquire`, queues like any origin work | leads a flight, collapsing the rest of the burst |
//!
//! What must **not** differ between them is the meaning of any of it: which
//! validators a stored response yields, what a `304` is allowed to change,
//! and what a `200` replaces. Those live here, and both paths call the same
//! functions. The orchestration above is all that is written twice.
//!
//! Nothing in this module belongs in `radis-core`/`radis-http`: those crates
//! are the *producer* vocabulary — delivery intent as header syntax — and
//! this is consumer behavior, which the profile delegates wholesale to
//! RFC 9110/9111.
//!
//! # What is not sent
//!
//! No `Range`, no `If-Range`, and therefore no `206` to reason about. And
//! never a fabricated validator: a stored response with neither `ETag` nor
//! `Last-Modified` produces an ordinary unconditional fetch, because the
//! only honest conditional request is one whose preconditions came from
//! bytes this cache actually holds.
//!
//! # One representation at a time
//!
//! Everything here names a **variant**, never a primary key alone. The
//! validators come from exactly the selected variant; a `304` refreshes
//! exactly that variant, checked by selector *and* by `Arc` identity, so a
//! `304` for the French translation cannot stamp its freshness onto the
//! English one; and a `200` replaces exactly that variant unless it
//! declares a different schema, in which case it is a schema transition and
//! the store decides.
//!
//! The one case with no obvious answer is a **`304` whose merged metadata
//! yields a different `Vary` schema from the family's**. The origin has
//! said "your copy is still current" and, in the same breath, "…and by the
//! way, which representation that *is* is now decided differently". The
//! merge cannot be applied: there is no body to store under the new schema,
//! and keeping the old schema would leave the cache selecting on fields the
//! origin no longer varies on. So it is treated as a schema-transition
//! *signal* ([`NotModified::SchemaChanged`]): the observed family is retired
//! atomically. A waiting foreground caller obtains one bounded unconditional
//! full response; after background validation, the next read fetches it.

use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use http::HeaderMap;
use http::header::{ETAG, IF_MODIFIED_SINCE, IF_NONE_MATCH, LAST_MODIFIED};
use http::{HeaderName, HeaderValue};
use log::warn;
use pingora::http::RequestHeader;

use crate::cache::{Admission, Fetch, Refreshed, StoredResponse};
use crate::headers::{Groups, prepare_for_storage, read_cache_groups};
use crate::policy::{Decision, RequestFacts, evaluate};
use crate::state::EdgeState;
use crate::vary::{self, Selector};

/// Request header fields that carry the *client's* own preconditions.
///
/// A request bearing any of these is asking a question in its own right,
/// and the answer belongs to the client rather than to this cache — see the
/// crate README, "Client-supplied conditionals".
pub const CLIENT_CONDITIONALS: &[&str] = &[
    "if-none-match",
    "if-modified-since",
    "if-match",
    "if-unmodified-since",
    "if-range",
];

/// Does this request carry a precondition of its own?
#[must_use]
pub fn has_client_conditional(headers: &HeaderMap) -> bool {
    CLIENT_CONDITIONALS
        .iter()
        .any(|name| headers.contains_key(*name))
}

/// The preconditions a stored response can justify.
///
/// Built only from fields the cache actually holds (RFC 9111 §4.3.1), so
/// an empty set is a fact about the stored response and not a failure.
#[derive(Debug, Clone, Default)]
pub struct Validators {
    etag: Option<HeaderValue>,
    last_modified: Option<HeaderValue>,
}

impl Validators {
    /// Read whatever validators `entry` carries.
    #[must_use]
    pub fn from_stored(entry: &StoredResponse) -> Validators {
        Validators {
            etag: entry.headers.get(ETAG).cloned(),
            last_modified: entry.headers.get(LAST_MODIFIED).cloned(),
        }
    }

    /// True when the stored response can support no conditional request at
    /// all, so the caller must fetch unconditionally.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.etag.is_none() && self.last_modified.is_none()
    }

    /// Add the preconditions to a request that is about to be sent.
    ///
    /// Both are sent when both exist: RFC 9110 §13.1.3 makes a recipient
    /// ignore `If-Modified-Since` whenever `If-None-Match` is present, so
    /// the pair costs nothing against an origin that understands entity
    /// tags and still gives one that only understands timestamps something
    /// to work with.
    ///
    /// # Errors
    ///
    /// Only if the stored value cannot be written into a request header,
    /// which cannot happen for a value that arrived in one.
    pub fn apply(&self, req: &mut RequestHeader) -> pingora::Result<()> {
        if let Some(etag) = &self.etag {
            req.insert_header(IF_NONE_MATCH, etag.clone())?;
        }
        if let Some(last_modified) = &self.last_modified {
            req.insert_header(IF_MODIFIED_SINCE, last_modified.clone())?;
        }
        Ok(())
    }
}

// RFC 9111 §4.3.4 selects an update target BEFORE merging its metadata.
// There is only one stored response for the selected key/schema/selector.
// Last-Modified is conservatively weak: this edge has no extra knowledge
// that the origin's Date and modification timestamps share a clock
// (RFC 9110 §8.8.2.2).
fn identifies_stored_response(stored: &HeaderMap, fresh: &HeaderMap) -> bool {
    fn singleton(headers: &HeaderMap, name: HeaderName) -> Result<Option<&[u8]>, ()> {
        let mut values = headers.get_all(name).iter();
        let value = values.next().map(|v| v.as_bytes().trim_ascii());
        if values.next().is_some() {
            Err(())
        } else {
            Ok(value)
        }
    }
    fn etag(headers: &HeaderMap) -> Result<Option<(bool, &[u8])>, ()> {
        let Some(value) = singleton(headers, ETAG)? else {
            return Ok(None);
        };
        let (weak, tag) = value
            .strip_prefix(b"W/")
            .map_or((false, value), |v| (true, v));
        let Some(opaque) = tag.strip_prefix(b"\"").and_then(|v| v.strip_suffix(b"\"")) else {
            return Err(());
        };
        if !opaque
            .iter()
            .all(|b| *b == 0x21 || (0x23..=0x7e).contains(b) || *b >= 0x80)
        {
            return Err(());
        }
        Ok(Some((weak, opaque)))
    }
    fn modified(headers: &HeaderMap) -> Result<Option<std::time::SystemTime>, ()> {
        singleton(headers, LAST_MODIFIED)?
            .map(|v| {
                let v = std::str::from_utf8(v).map_err(|_| ())?;
                httpdate::parse_http_date(v).map_err(|_| ())
            })
            .transpose()
    }
    let (Ok(old_tag), Ok(new_tag), Ok(old_date), Ok(new_date)) =
        (etag(stored), etag(fresh), modified(stored), modified(fresh))
    else {
        return false;
    };
    // Strong ETags take precedence under RFC 9111 §4.3.4. The 304 may
    // introduce a Last-Modified field absent from the stored response.
    if let Some((false, new)) = new_tag {
        return old_tag.is_some_and(|(weak, old)| !weak && old == new);
    }
    if new_tag.is_some() || new_date.is_some() {
        // In the weak-validator branch, every validator present must agree.
        // A matching weak timestamp must
        // never override a conflicting ETag and certify the wrong body.
        return new_tag.is_none_or(|(weak, new)| {
            old_tag.is_some_and(|(old_weak, old)| new == old && (weak || !old_weak))
        }) && new_date.is_none_or(|new| old_date == Some(new));
    }
    old_tag.is_none() && old_date.is_none()
}

/// RFC 9111 §4.3.4: fold a `304`'s header fields into the stored ones.
///
/// The `304` wins for every field it carries and the stored block keeps the
/// rest. Hop-by-hop fields and `Content-Length` are dropped
/// from the incoming block first, including for a stored `HEAD`.
/// `Age` is removed from the replayable header block but returned separately
/// so the refreshed entry's freshness calculation retains the age received
/// during validation.
#[must_use]
pub fn merge_not_modified(
    stored: &HeaderMap,
    fresh: &HeaderMap,
    _is_head: bool,
) -> (HeaderMap, Duration) {
    let (fresh, initial_age) = prepare_for_storage(fresh, false);
    let mut merged = stored.clone();
    for name in fresh.keys() {
        merged.remove(name);
    }
    for (name, value) in &fresh {
        merged.append(name.clone(), value.clone());
    }
    (merged, initial_age)
}

/// What became of a `304`.
#[derive(Debug, Clone)]
pub enum NotModified {
    /// The stored representation is usable again, with `ttl` seconds of
    /// freshness ahead of it. `entry` is the merged representation to serve
    /// to the client whose validation produced this answer.
    Refreshed {
        /// Remaining freshness after the received age is accounted for.
        ttl: i64,
        /// The response after applying the `304` metadata.
        entry: Arc<StoredResponse>,
    },
    /// An invalidation was accepted after the validating request began. The
    /// `304` answers a question asked before the change, so it may not
    /// certify anything; the entry stays unusable.
    Fenced,
    /// The entry that was validated is no longer the one under this key.
    Superseded,
    /// The received validators do not identify the stored bytes. No
    /// metadata was applied; foreground callers can fetch once in full.
    UnmatchedValidator,
    /// The merged response is not something this cache may keep — the
    /// payload is the reason, in `Cache-Status` `detail` vocabulary. The
    /// variant has been dropped.
    Dropped(&'static str),
    /// The merged metadata declares a different `Vary` schema from the one
    /// this resource's representations were stored under. The obsolete
    /// family was retired; the caller must obtain a full response, which is the
    /// only thing that can install a representation under the new schema.
    SchemaChanged,
}

/// Apply a `304 Not Modified` to the stored entry it certifies.
///
/// The order is the whole point, and it is the same order the foreground
/// and background paths both need: identify the validator match before
/// merging the permitted metadata, re-read
/// the group membership (failing closed on a malformed one, exactly as a
/// `200` would), re-run the storage policy on the *merged* headers, and
/// only then hand the result to the store, which applies the invalidation
/// fence and refuses a `304` that has been outranked.
///
/// The original full response's Authorization restriction survives a
/// metadata update. A `304` may remove the directive that previously
/// permitted shared storage; the retained bytes then cannot remain cached.
/// The current validating caller does not determine that original fact.
pub fn apply_not_modified(
    state: &EdgeState,
    key: &str,
    selector: &Selector,
    validated: &Arc<StoredResponse>,
    fresh: &HeaderMap,
    is_head: bool,
    fetch: &Fetch,
) -> NotModified {
    if !identifies_stored_response(&validated.headers, fresh) {
        return NotModified::UnmatchedValidator;
    }
    fetch.record_response(fresh);
    let (merged, initial_age) = merge_not_modified(&validated.headers, fresh, is_head);

    let groups = match read_cache_groups(&merged) {
        Groups::None => Vec::new(),
        Groups::Declared(g) => g,
        Groups::Malformed(why) => {
            warn!("validation of {key} produced a malformed Cache-Groups ({why}); dropping");
            return discard_validated(state, key, selector, validated, "malformed-cache-groups");
        }
    };

    // The identity question, before the freshness one: a `Vary` this cache
    // will not select on means these bytes may not be held at all, whatever
    // the origin says about their lifetime.
    let vary = match vary::evaluate(&merged) {
        Ok(spec) => spec,
        Err(problem) => {
            warn!(
                "validation of {key} produced an unusable Vary ({}); dropping",
                problem.detail()
            );
            return discard_validated(state, key, selector, validated, problem.detail());
        }
    };

    let facts = RequestFacts {
        has_authorization: validated.authorization_used,
        no_store: false,
    };
    match evaluate(facts, 200, &merged) {
        Decision::Store(plan) => {
            match state.cache.refresh_after_not_modified(
                key,
                selector,
                &vary,
                &plan,
                merged,
                groups,
                fetch,
                validated,
                initial_age,
            ) {
                Refreshed::Applied(entry) => NotModified::Refreshed {
                    ttl: entry.ttl_remaining_at(Instant::now()),
                    entry,
                },
                Refreshed::Fenced => NotModified::Fenced,
                Refreshed::Superseded => NotModified::Superseded,
                Refreshed::SchemaChanged => NotModified::SchemaChanged,
            }
        }
        Decision::Bypass(reason) => discard_validated(state, key, selector, validated, reason),
    }
}

// A rejection applies only to the response whose validators were sent,
// just as a successful refresh does. Lookup and removal must be atomic.
fn discard_validated(
    state: &EdgeState,
    key: &str,
    selector: &Selector,
    validated: &Arc<StoredResponse>,
    reason: &'static str,
) -> NotModified {
    if state.cache.remove_variant_if_same(key, selector, validated) {
        NotModified::Dropped(reason)
    } else {
        NotModified::Superseded
    }
}

/// What became of a `200` that replaced a validated representation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Replacement {
    /// Installed, and usable.
    Stored,
    /// Installed already-invalidated: an invalidation was accepted after
    /// this fetch began.
    Fenced,
    /// Not storable, for this reason in `Cache-Status` `detail` vocabulary.
    /// Nothing was written to the store, and the caller decides what to do
    /// with whatever was there before.
    NotStorable(&'static str),
    /// This response declares a different `Vary` schema, and the family's
    /// schema has already moved on since this fetch began. Nothing was
    /// written: an older fetch does not get to revert a later one's
    /// decision about what a representation of this resource is.
    SchemaSuperseded,
}

/// Store a full response that replaces the representation just validated.
///
/// This is the same decision the proxy path makes for any origin `200` —
/// group membership parsed and failed closed on, RFC 9213 precedence
/// applied by [`policy::evaluate`](crate::policy::evaluate), the
/// invalidation fence consulted at storage time — reached through the same
/// functions, so an exchange the edge conducted itself cannot drift from
/// one it proxied.
#[allow(clippy::too_many_arguments)]
pub fn store_replacement(
    state: &EdgeState,
    key: &str,
    request: &HeaderMap,
    facts: RequestFacts,
    is_head: bool,
    fresh: &HeaderMap,
    body: Bytes,
    fetch: &Fetch,
) -> Replacement {
    fetch.record_response(fresh);
    let groups = match read_cache_groups(fresh) {
        Groups::None => Vec::new(),
        Groups::Declared(g) => g,
        Groups::Malformed(why) => {
            warn!("validation of {key} produced a malformed Cache-Groups ({why})");
            return Replacement::NotStorable("malformed-cache-groups");
        }
    };
    let vary = match vary::evaluate(fresh) {
        Ok(spec) => spec,
        Err(problem) => return Replacement::NotStorable(problem.detail()),
    };

    match evaluate(facts, 200, fresh) {
        Decision::Store(plan) => {
            let (headers, initial_age) = prepare_for_storage(fresh, is_head);
            let stored_at = Instant::now();
            let admission = state.cache.store(
                key,
                request,
                &vary,
                StoredResponse {
                    status: 200,
                    headers,
                    body: if is_head { Bytes::new() } else { body },
                    is_head,
                    authorization_used: facts.has_authorization,
                    stored_at,
                    initial_age: fetch.initial_age_at(initial_age, stored_at),
                    ttl: plan.ttl,
                    swr: plan.swr,
                    sie: plan.sie,
                    must_revalidate: plan.must_revalidate,
                    requires_validation: plan.requires_validation,
                    groups,
                },
                fetch,
            );
            match admission {
                Admission::Admitted => Replacement::Stored,
                Admission::Fenced => Replacement::Fenced,
                Admission::SchemaSuperseded => Replacement::SchemaSuperseded,
                // The same `detail` an over-`--max-body-bytes` response
                // gets, because it is the same fact from the client's point
                // of view: this response was too big for this cache to
                // hold, and it was served anyway.
                Admission::TooLarge => Replacement::NotStorable("too-large"),
            }
        }
        Decision::Bypass(reason) => Replacement::NotStorable(reason),
    }
}

/// Build the conditional request for a validation of `key`.
///
/// The synthesized request is the client's own — same method, same target,
/// same fields — minus everything that describes a single hop, plus the
/// preconditions. RFC 9111 §4.3.1 describes exactly this: a cache
/// validating a stored response either starts from the request it is trying
/// to satisfy, or synthesizes one from the stored response.
///
/// # Errors
///
/// If any of the copied values cannot be written back into a request
/// header, which cannot happen for values that arrived in one.
pub fn conditional_request(
    method: &str,
    path_and_query: &str,
    host: &str,
    client_headers: Option<&HeaderMap>,
    validators: &Validators,
) -> pingora::Result<Box<RequestHeader>> {
    let capacity = client_headers.map_or(4, |h| h.len() + 4);
    let mut req = RequestHeader::build(method, path_and_query.as_bytes(), Some(capacity))?;
    if let Some(client) = client_headers {
        for (name, value) in &crate::headers::without_hop_by_hop(client) {
            if is_request_body_framing(name) {
                continue;
            }
            req.append_header(name.clone(), value.clone())?;
        }
    }
    req.insert_header("Host", host)?;
    validators.apply(&mut req)?;
    Ok(Box::new(req))
}

/// Interim responses accepted before one edge-owned exchange's final answer.
const MAX_INTERIM_RESPONSES: usize = 16;

/// Read the *final* response header of an exchange the edge conducts itself.
///
/// RFC 9110 §15.2: a client must parse any number of 1xx responses before
/// the final one. An interim response is neither a validation answer nor a
/// response whose metadata may be relayed as final, stored or aged.
///
/// # Errors
///
/// The read's own error, an unsupported protocol upgrade, or exceeding
/// the limit of 16 interim responses.
pub async fn read_final_response_header(
    session: &mut pingora::protocols::http::client::HttpSession,
) -> pingora::Result<()> {
    for _ in 0..=MAX_INTERIM_RESPONSES {
        session.read_response_header().await?;
        match session.response_header() {
            Some(h) if h.status == 101 => {
                return Err(pingora::Error::explain(
                    pingora::ErrorType::InvalidHTTPHeader,
                    "protocol upgrades are unsupported during cache validation",
                ));
            }
            Some(h) if h.status.is_informational() => {}
            _ => return Ok(()),
        }
    }
    Err(pingora::Error::explain(
        pingora::ErrorType::InvalidHTTPHeader,
        "too many interim responses before the final response",
    ))
}

/// Framing fields that describe a body this synthesized request will not
/// have. `Transfer-Encoding` is already gone as a hop-by-hop field.
fn is_request_body_framing(name: &HeaderName) -> bool {
    matches!(name.as_str(), "content-length" | "expect")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn manual_exchange_reads_past_early_hints_to_the_final_response() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let origin = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0_u8; 4096];
            let _ = stream.read(&mut request).await.unwrap();
            stream.write_all(b"HTTP/1.1 103 Early Hints\r\nLink: </style.css>; rel=preload\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nfinal").await.unwrap();
        });
        let stream = tokio::net::TcpStream::connect(address).await.unwrap();
        let stream = pingora::protocols::l4::stream::Stream::from(stream);
        let h1 = pingora::protocols::http::v1::client::HttpSession::new(Box::new(stream));
        let mut session = pingora::protocols::http::client::HttpSession::H1(h1);
        let request = conditional_request(
            "GET",
            "/",
            "example.test",
            Some(&HeaderMap::new()),
            &Validators::default(),
        )
        .unwrap();
        session.write_request_header(request).await.unwrap();
        session.finish_request_body().await.unwrap();
        read_final_response_header(&mut session).await.unwrap();
        assert_eq!(session.response_header().unwrap().status, 200);
        let mut body = Vec::new();
        while let Some(chunk) = session.read_response_body().await.unwrap() {
            body.extend_from_slice(&chunk);
        }
        assert_eq!(body, b"final");
        origin.await.unwrap();
    }

    #[tokio::test]
    async fn manual_exchange_rejects_protocol_upgrades() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let origin = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0_u8; 4096];
            let _ = stream.read(&mut request).await.unwrap();
            stream.write_all(b"HTTP/1.1 101 Switching Protocols\r\nConnection: upgrade\r\nUpgrade: websocket\r\n\r\n").await.unwrap();
        });
        let stream = pingora::protocols::l4::stream::Stream::from(
            tokio::net::TcpStream::connect(address).await.unwrap(),
        );
        let h1 = pingora::protocols::http::v1::client::HttpSession::new(Box::new(stream));
        let mut session = pingora::protocols::http::client::HttpSession::H1(h1);
        session
            .write_request_header(
                conditional_request(
                    "GET",
                    "/",
                    "example.test",
                    Some(&HeaderMap::new()),
                    &Validators::default(),
                )
                .unwrap(),
            )
            .await
            .unwrap();
        session.finish_request_body().await.unwrap();
        let error = read_final_response_header(&mut session).await.unwrap_err();
        assert_eq!(error.etype(), &pingora::ErrorType::InvalidHTTPHeader);
        assert!(error.to_string().contains("protocol upgrades"));
        origin.await.unwrap();
    }

    fn header_map(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut h = HeaderMap::new();
        for (k, v) in pairs {
            h.append(
                crate::headers::header_name(k).unwrap(),
                crate::headers::header_value(v).unwrap(),
            );
        }
        h
    }

    fn stored(pairs: &[(&str, &str)]) -> StoredResponse {
        StoredResponse {
            status: 200,
            headers: header_map(pairs),
            body: Bytes::from_static(b"v1"),
            is_head: false,
            authorization_used: false,
            stored_at: Instant::now(),
            initial_age: Duration::ZERO,
            ttl: Duration::from_secs(1),
            swr: None,
            sie: None,
            must_revalidate: false,
            requires_validation: false,
            groups: Vec::new(),
        }
    }

    fn sent(entry: &StoredResponse) -> RequestHeader {
        let validators = Validators::from_stored(entry);
        *conditional_request("GET", "/a", "example.com", None, &validators).expect("request")
    }

    #[test]
    fn not_modified_validators_select_the_bytes_before_metadata_merge() {
        let tag = |value: &str| {
            let mut h = HeaderMap::new();
            h.insert(ETAG, value.parse().unwrap());
            h
        };
        for (old, new, accepted) in [
            ("\"v1\"", "\"v1\"", true),
            ("\"v1\"", "\"v2\"", false),
            ("W/\"v1\"", "\"v1\"", false),
            ("\"v1\"", "W/\"v1\"", true),
            ("W/\"v1\"", "W/\"v1\"", true),
            ("W/\"v1\"", "W/\"v2\"", false),
            ("\"v1\"", "\"v1\", \"v2\"", false),
            ("\"v1\"", "*", false),
            ("broken", "broken", false),
        ] {
            assert_eq!(
                identifies_stored_response(&tag(old), &tag(new)),
                accepted,
                "{old} -> {new}"
            );
        }
        assert!(!identifies_stored_response(
            &tag("\"v1\""),
            &HeaderMap::new()
        ));
        assert!(!identifies_stored_response(
            &HeaderMap::new(),
            &tag("\"v1\"")
        ));
        assert!(identifies_stored_response(
            &HeaderMap::new(),
            &HeaderMap::new()
        ));
        let mut duplicates = tag("\"v1\"");
        duplicates.append(ETAG, HeaderValue::from_static("\"v1\""));
        assert!(!identifies_stored_response(&tag("\"v1\""), &duplicates));
        let mut dated = HeaderMap::new();
        dated.insert(
            LAST_MODIFIED,
            HeaderValue::from_static("Sun, 06 Nov 1994 08:49:37 GMT"),
        );
        let mut equivalent = HeaderMap::new();
        equivalent.insert(
            LAST_MODIFIED,
            HeaderValue::from_static("Sunday, 06-Nov-94 08:49:37 GMT"),
        );
        assert!(identifies_stored_response(&dated, &equivalent));
        equivalent.insert(
            LAST_MODIFIED,
            HeaderValue::from_static("Sun, 06 Nov 1994 08:49:38 GMT"),
        );
        assert!(!identifies_stored_response(&dated, &equivalent));
        assert!(!identifies_stored_response(&dated, &HeaderMap::new()));
        let mut old = dated.clone();
        let mut new = dated;
        old.insert(ETAG, HeaderValue::from_static("\"v1\""));
        new.insert(ETAG, HeaderValue::from_static("\"v2\""));
        assert!(
            !identifies_stored_response(&old, &new),
            "matching weak timestamp cannot override a strong mismatch"
        );
    }

    #[test]
    fn an_etag_and_a_last_modified_are_both_offered() {
        let req = sent(&stored(&[
            ("etag", "\"v1\""),
            ("last-modified", "Wed, 21 Oct 2015 07:28:00 GMT"),
        ]));
        assert_eq!(req.headers.get("if-none-match").unwrap(), "\"v1\"");
        assert_eq!(
            req.headers.get("if-modified-since").unwrap(),
            "Wed, 21 Oct 2015 07:28:00 GMT"
        );
    }

    #[test]
    fn each_validator_stands_on_its_own() {
        let etag_only = sent(&stored(&[("etag", "W/\"v1\"")]));
        assert_eq!(etag_only.headers.get("if-none-match").unwrap(), "W/\"v1\"");
        assert!(etag_only.headers.get("if-modified-since").is_none());

        let lm_only = sent(&stored(&[(
            "last-modified",
            "Wed, 21 Oct 2015 07:28:00 GMT",
        )]));
        assert!(lm_only.headers.get("if-none-match").is_none());
        assert!(lm_only.headers.get("if-modified-since").is_some());
    }

    #[test]
    fn a_response_with_no_validators_produces_no_preconditions() {
        let entry = stored(&[("content-type", "text/html")]);
        assert!(Validators::from_stored(&entry).is_empty());
        let req = sent(&entry);
        assert!(req.headers.get("if-none-match").is_none());
        assert!(req.headers.get("if-modified-since").is_none());
    }

    #[test]
    fn a_synthesized_request_carries_the_clients_fields_but_not_its_hops() {
        let client = header_map(&[
            ("accept", "text/html"),
            ("accept-encoding", "gzip"),
            ("connection", "X-Hop"),
            ("x-hop", "1"),
            ("content-length", "0"),
        ]);
        let validators = Validators::from_stored(&stored(&[("etag", "\"v1\"")]));
        let req = conditional_request("GET", "/a?b=c", "example.com", Some(&client), &validators)
            .unwrap();

        assert_eq!(req.uri.path_and_query().unwrap(), "/a?b=c");
        assert_eq!(req.headers.get("accept").unwrap(), "text/html");
        assert_eq!(req.headers.get("accept-encoding").unwrap(), "gzip");
        assert_eq!(req.headers.get("host").unwrap(), "example.com");
        assert_eq!(req.headers.get("if-none-match").unwrap(), "\"v1\"");
        assert!(req.headers.get("x-hop").is_none());
        assert!(req.headers.get("connection").is_none());
        assert!(req.headers.get("content-length").is_none());
    }

    #[test]
    fn a_client_conditional_is_recognized_whichever_one_it_is() {
        for name in CLIENT_CONDITIONALS {
            assert!(
                has_client_conditional(&header_map(&[(name, "*")])),
                "{name} is the client's own precondition"
            );
        }
        assert!(!has_client_conditional(&header_map(&[("accept", "*/*")])));
    }

    #[test]
    fn a_304_updates_what_it_carries_and_leaves_the_rest_alone() {
        let stored = header_map(&[
            ("content-type", "text/html"),
            ("etag", "\"v1\""),
            ("cache-control", "public, max-age=1"),
        ]);
        let fresh = header_map(&[
            ("cache-control", "public, max-age=600"),
            ("age", "3"),
            ("cache-status", "upstream; hit"),
            ("connection", "keep-alive"),
            ("content-length", "0"),
        ]);
        let (merged, initial_age) = merge_not_modified(&stored, &fresh, false);

        assert_eq!(merged.get("cache-control").unwrap(), "public, max-age=600");
        assert_eq!(merged.get("content-type").unwrap(), "text/html");
        assert_eq!(merged.get("etag").unwrap(), "\"v1\"");
        assert!(
            merged.get("age").is_none(),
            "Age is tracked as freshness metadata rather than replayed verbatim"
        );
        assert_eq!(merged.get("cache-status").unwrap(), "upstream; hit");
        assert!(merged.get("connection").is_none());
        assert!(merged.get("content-length").is_none());
        assert_eq!(initial_age, Duration::from_secs(3));
    }

    #[test]
    fn a_repeated_field_in_a_304_replaces_the_stored_one_wholesale() {
        // Not merged line by line: RFC 9111 §4.3.4 updates the *field*, and
        // a two-line `Cache-Groups` that became one line must not leave the
        // old second line behind to be invalidated by.
        let stored = header_map(&[("cache-groups", "\"a\""), ("cache-groups", "\"b\"")]);
        let fresh = header_map(&[("cache-groups", "\"c\"")]);
        let (merged, initial_age) = merge_not_modified(&stored, &fresh, false);
        assert_eq!(merged.get_all("cache-groups").iter().count(), 1);
        assert_eq!(merged.get("cache-groups").unwrap(), "\"c\"");
        assert_eq!(initial_age, Duration::ZERO);
    }
}
