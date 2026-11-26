//! End-to-end tests for foreground conditional validation.
//!
//! The invariant under test:
//!
//! > A stored representation that needs proof of freshness can be made
//! > usable again by proving it unchanged, without retransmitting its body
//! > and without weakening coherence, collapse, durability, or
//! > origin-capacity guarantees.
//!
//! # The anti-vacuity law
//!
//! The test origin answers `304` **only** when the request carried a
//! validator that matches (`support::conditional`). An origin that answered
//! `304` unconditionally would let every assertion below pass against an
//! edge that never sent a precondition at all — the counters would look
//! identical and the whole file would be measuring nothing. Every scenario
//! here therefore proves two things at once: that the edge asked
//! conditionally, and that it did the right thing with the answer.
//!
//! Nothing here sleeps to create staleness. The conditional routes are
//! stored with `max-age=0`, so the request after the fill is already a
//! validation candidate, and the races are ordered by holding the origin
//! inside its own handler.

mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use support::{
    Edge, EdgeOptions, cache_status, counter, eventually, spawn_edge, spawn_origin, spawn_pair,
    status,
};

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap()
}

async fn get(c: &reqwest::Client, edge: &Edge, path: &str) -> reqwest::Response {
    c.get(format!("{}{path}", edge.base))
        .send()
        .await
        .unwrap_or_else(|e| panic!("GET {path} failed: {e}"))
}

/// A request the client marks `no-cache`: reuse is forbidden without a
/// successful validation first (RFC 9111 §5.2.1.4).
async fn get_no_cache(c: &reqwest::Client, edge: &Edge, path: &str) -> reqwest::Response {
    c.get(format!("{}{path}", edge.base))
        .header("cache-control", "no-cache")
        .send()
        .await
        .unwrap_or_else(|e| panic!("GET {path} (no-cache) failed: {e}"))
}

/// Split a response into the three things every assertion here needs.
async fn observe(resp: reqwest::Response) -> (u16, String, String) {
    let status = resp.status().as_u16();
    let reported = cache_status(&resp);
    let body = resp.text().await.unwrap();
    (status, reported, body)
}

/// Accept an out-of-band invalidation for `group`.
async fn invalidate(c: &reqwest::Client, edge: &Edge, group: &str) {
    let token = edge.token.clone().expect("this edge has a token");
    let resp = c
        .post(format!("{}/.well-known/radis/invalidate", edge.base))
        .header("authorization", format!("Bearer {token}"))
        .header("cache-group-invalidation", format!("\"{group}\""))
        .header(
            "radis-invalidation-origin",
            format!("\"{}\"", edge.origin()),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 204, "the invalidation must be accepted");
}

/// Change a resource at the origin without the edge ever seeing it.
async fn bump_at_origin(c: &reqwest::Client, origin: &support::Origin, name: &str) {
    let resp = c
        .post(format!("http://{}/bump/{name}", origin.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
}

// ---------------------------------------------------------------------------
// Validators: what goes out, and what does not
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_validation_sends_the_stored_validators_and_reuses_the_body() {
    let (origin, edge) = spawn_pair().await;
    let c = client();

    // The fill. It cannot have carried a precondition: there was nothing
    // stored to build one from.
    let (status, reported, body) = observe(get(&c, &edge, "/cond/a").await).await;
    assert_eq!(status, 200);
    assert_eq!(body, "a-v1");
    assert!(reported.contains("fwd=miss"), "got {reported:?}");
    assert_eq!(origin.state.seen_header("/cond/a", "if-none-match"), None);
    assert_eq!(
        origin.state.seen_header("/cond/a", "if-modified-since"),
        None,
        "a cold fill has no validators to send, and must not invent any"
    );

    // Stored with `max-age=0`, so this one has to ask.
    let validated = get(&c, &edge, "/cond/a").await;
    assert_eq!(
        validated
            .headers()
            .get("cache-control")
            .and_then(|v| v.to_str().ok()),
        Some("public, max-age=60"),
        "the validating client must receive metadata merged from the 304, not the old max-age=0"
    );
    let (status, reported, body) = observe(validated).await;
    assert_eq!(status, 200);
    assert_eq!(body, "a-v1", "the client is served the retained body");

    assert_eq!(
        origin
            .state
            .seen_header("/cond/a", "if-none-match")
            .as_deref(),
        Some("\"a-v1\""),
        "the stored entity-tag must reach the origin as If-None-Match"
    );
    assert_eq!(
        origin
            .state
            .seen_header("/cond/a", "if-modified-since")
            .as_deref(),
        Some("Wed, 21 Oct 2015 07:28:00 GMT"),
        "and the stored Last-Modified as If-Modified-Since"
    );

    assert_eq!(origin.state.hits("/cond/a"), 2, "one fill, one validation");
    assert_eq!(
        origin.state.hits("/cond/a#304"),
        1,
        "the origin answered without a body: nothing was retransmitted"
    );
    assert!(
        reported.contains("fwd=stale") && reported.contains("fwd-status=304"),
        "a validated stale entry reports the forward it made; got {reported:?}"
    );
    assert!(
        !reported.contains("hit"),
        "an origin request happened, so this is not a hit: {reported:?}"
    );
    assert!(
        reported.contains("ttl=30") || reported.contains("ttl=29"),
        "the 304 carried Age: 30, so max-age=60 must not grant 60 fresh seconds; got {reported:?}"
    );

    // Usable again, and now genuinely without the origin.
    let (status, reported, body) = observe(get(&c, &edge, "/cond/a").await).await;
    assert_eq!(status, 200);
    assert_eq!(body, "a-v1");
    assert!(
        reported.starts_with("radis-edge; hit"),
        "the 304 restored the entry to servability; got {reported:?}"
    );
    assert_eq!(origin.state.hits("/cond/a"), 2, "and asked nobody");
}

#[tokio::test]
async fn a_last_modified_only_entry_validates_with_if_modified_since() {
    let (origin, edge) = spawn_pair().await;
    let c = client();

    assert_eq!(observe(get(&c, &edge, "/cond-lm/b").await).await.2, "b-v1");
    let (_, reported, body) = observe(get(&c, &edge, "/cond-lm/b").await).await;

    assert_eq!(body, "b-v1");
    assert_eq!(
        origin.state.seen_header("/cond-lm/b", "if-none-match"),
        None
    );
    assert_eq!(
        origin
            .state
            .seen_header("/cond-lm/b", "if-modified-since")
            .as_deref(),
        Some("Wed, 21 Oct 2015 07:28:00 GMT")
    );
    assert_eq!(origin.state.hits("/cond-lm/b#304"), 1);
    assert!(reported.contains("fwd-status=304"), "got {reported:?}");
}

#[tokio::test]
async fn an_entry_with_no_validators_is_refetched_unconditionally() {
    // The negative control for every test in this file: no `ETag`, no
    // `Last-Modified`, so there is no honest question to ask and the edge
    // must not fabricate one.
    let (origin, edge) = spawn_pair().await;
    let c = client();

    assert_eq!(
        observe(get(&c, &edge, "/cond-none/c").await).await.2,
        "c-v1"
    );
    let (_, reported, body) = observe(get(&c, &edge, "/cond-none/c").await).await;

    assert_eq!(
        body, "c-v1",
        "same content, but it came over the wire again"
    );
    assert_eq!(
        origin.state.seen_header("/cond-none/c", "if-none-match"),
        None,
        "a fabricated validator would be a lie about what this cache holds"
    );
    assert_eq!(
        origin
            .state
            .seen_header("/cond-none/c", "if-modified-since"),
        None
    );
    assert_eq!(origin.state.hits("/cond-none/c"), 2);
    assert_eq!(
        origin.state.hits("/cond-none/c#304"),
        0,
        "and the origin, being honest, sent a full response"
    );
    assert!(reported.contains("fwd=miss"), "got {reported:?}");
}

// ---------------------------------------------------------------------------
// 200: a new selected representation
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_200_replaces_the_validated_representation_and_is_then_served_from_store() {
    let (origin, edge) = spawn_pair().await;
    let c = client();

    assert_eq!(observe(get(&c, &edge, "/cond/d").await).await.2, "d-v1");
    // The resource changes at the origin, so the stored entity-tag no
    // longer matches and the validation must come back with a body.
    bump_at_origin(&c, &origin, "d").await;

    let (code, reported, body) = observe(get(&c, &edge, "/cond/d").await).await;
    assert_eq!(code, 200);
    assert_eq!(body, "d-v2", "the new representation, not the stored one");
    assert!(
        reported.contains("fwd=stale") && reported.contains("fwd-status=200"),
        "got {reported:?}"
    );
    assert!(
        !reported.contains("stored"),
        "streamed headers cannot promise admission: {reported:?}"
    );
    assert_eq!(
        origin.state.hits("/cond/d#304"),
        0,
        "nothing was certified: the representation changed"
    );

    // The replacement went through the ordinary storage path, so it is a
    // normal stored response with normal group membership.
    let (_, reported, body) = observe(get(&c, &edge, "/cond/d").await).await;
    assert_eq!(body, "d-v2");
    assert!(
        reported.contains("fwd=stale") && reported.contains("fwd-status=304"),
        "its own `max-age=0` means it validates again — and now it can; got {reported:?}"
    );
    invalidate(&c, &edge, "g:d").await;
    assert_eq!(
        counter(&status(&c, &edge).await, "invalidations"),
        1,
        "the replacement's Cache-Groups were indexed like any other response's"
    );
}

#[tokio::test]
async fn a_200_replacement_of_a_fresh_entry_is_served_from_store_afterwards() {
    let (origin, edge) = spawn_pair().await;
    let c = client();

    assert_eq!(
        observe(get(&c, &edge, "/cond-fresh/e").await).await.2,
        "e-v1"
    );
    bump_at_origin(&c, &origin, "e").await;

    // A `no-cache` request is what forces a fresh entry to be validated.
    let (status, reported, body) = observe(get_no_cache(&c, &edge, "/cond-fresh/e").await).await;
    assert_eq!(status, 200);
    assert_eq!(body, "e-v2");
    assert!(
        reported.contains("fwd=request") && reported.contains("fwd-status=200"),
        "the *request* forced this forward, not staleness; got {reported:?}"
    );
    assert!(
        !reported.contains("stored"),
        "streamed headers cannot promise admission: {reported:?}"
    );

    let (_, reported, body) = observe(get(&c, &edge, "/cond-fresh/e").await).await;
    assert_eq!(body, "e-v2", "v2 replaced v1 in the store");
    assert!(reported.starts_with("radis-edge; hit"), "got {reported:?}");
    assert_eq!(origin.state.hits("/cond-fresh/e"), 2);
}

#[tokio::test]
async fn a_replacement_with_no_declared_length_is_reframed_and_still_stored() {
    // The origin streams this one, so its framing is hop-by-hop and cannot
    // be relayed. The edge has to supply framing of its own for the body it
    // is passing on — and must not claim `stored` at header time, because
    // with no declared length it cannot yet know the body will fit.
    let (origin, edge) = spawn_pair().await;
    let c = client();

    let (_, _, body) = observe(get(&c, &edge, "/cond-chunked/o").await).await;
    assert_eq!(body, "o-v1-part1;o-v1-part2;o-v1-part3;");
    bump_at_origin(&c, &origin, "o").await;

    let (code, reported, body) = observe(get(&c, &edge, "/cond-chunked/o").await).await;
    assert_eq!(code, 200);
    assert_eq!(
        body, "o-v2-part1;o-v2-part2;o-v2-part3;",
        "every chunk arrived, in order, intact"
    );
    assert!(reported.contains("fwd-status=200"), "got {reported:?}");
    assert!(
        !reported.contains("stored"),
        "storage is not certain at header time without a declared length: {reported:?}"
    );
    assert_eq!(
        counter(&status(&c, &edge).await, "entries"),
        1,
        "…but it was stored all the same"
    );

    // And the stored copy is the one the third request validates.
    let (_, reported, body) = observe(get(&c, &edge, "/cond-chunked/o").await).await;
    assert_eq!(body, "o-v2-part1;o-v2-part2;o-v2-part3;");
    assert!(reported.contains("fwd-status=304"), "got {reported:?}");
    assert_eq!(
        origin
            .state
            .seen_header("/cond-chunked/o", "if-none-match")
            .as_deref(),
        Some("\"o-v2\""),
        "the replacement's own validator, not the one it replaced"
    );
}

#[tokio::test]
async fn a_stored_head_is_validated_and_reused_without_a_body() {
    let (origin, edge) = spawn_pair().await;
    let c = client();

    let first = c
        .head(format!("{}/cond/p", edge.base))
        .send()
        .await
        .unwrap();
    assert_eq!(first.status(), 200);
    assert!(first.text().await.unwrap().is_empty());

    let second = c
        .head(format!("{}/cond/p", edge.base))
        .send()
        .await
        .unwrap();
    let reported = cache_status(&second);
    assert_eq!(second.status(), 200);
    assert!(
        second.text().await.unwrap().is_empty(),
        "a HEAD response has no body, validated or not"
    );
    assert!(reported.contains("fwd-status=304"), "got {reported:?}");
    assert_eq!(origin.state.hits("/cond/p#304"), 1);

    // The refreshed HEAD entry is servable, and still only satisfies HEAD.
    let third = c
        .head(format!("{}/cond/p", edge.base))
        .send()
        .await
        .unwrap();
    assert!(
        cache_status(&third).starts_with("radis-edge; hit"),
        "got {:?}",
        cache_status(&third)
    );
    assert_eq!(origin.state.hits("/cond/p"), 2);
    assert_eq!(
        observe(get(&c, &edge, "/cond/p").await).await.2,
        "p-v1",
        "a GET is a different key and gets a real body"
    );
}

// ---------------------------------------------------------------------------
// Request `Cache-Control: no-cache`
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_no_cache_request_validates_a_fresh_entry_rather_than_refetching_it() {
    let (origin, edge) = spawn_pair().await;
    let c = client();

    assert_eq!(
        observe(get(&c, &edge, "/cond-fresh/f").await).await.2,
        "f-v1"
    );
    assert!(
        cache_status(&get(&c, &edge, "/cond-fresh/f").await).starts_with("radis-edge; hit"),
        "the entry is fresh, so a plain request must not reach the origin"
    );
    assert_eq!(origin.state.hits("/cond-fresh/f"), 1);

    let (status, reported, body) = observe(get_no_cache(&c, &edge, "/cond-fresh/f").await).await;
    assert_eq!(status, 200);
    assert_eq!(body, "f-v1", "the body came from the store, not the wire");
    assert_eq!(
        origin.state.hits("/cond-fresh/f#304"),
        1,
        "the origin certified the stored copy instead of resending it"
    );
    assert_eq!(
        origin
            .state
            .seen_header("/cond-fresh/f", "if-none-match")
            .as_deref(),
        Some("\"f-v1\"")
    );
    assert!(
        reported.contains("fwd=request"),
        "the reason is the request's own semantics, not a pretend staleness; got {reported:?}"
    );
    assert!(reported.contains("fwd-status=304"), "got {reported:?}");
    assert!(!reported.contains("hit"), "got {reported:?}");
    assert!(
        !reported.contains("fwd=stale"),
        "the entry was never stale; got {reported:?}"
    );

    // The entry was fresh before and is fresh after.
    assert!(
        cache_status(&get(&c, &edge, "/cond-fresh/f").await).starts_with("radis-edge; hit"),
        "a no-cache request must not disturb what everyone else is being served"
    );
    assert_eq!(origin.state.hits("/cond-fresh/f"), 2);
}

#[tokio::test]
async fn a_no_cache_request_without_validators_is_still_a_plain_forward() {
    let (origin, edge) = spawn_pair().await;
    let c = client();

    let first = observe(get(&c, &edge, "/hit").await).await.2;
    let (status, reported, body) = observe(get_no_cache(&c, &edge, "/hit").await).await;

    assert_eq!(status, 200);
    assert_ne!(body, first, "no validators, so this is a real refetch");
    assert!(reported.contains("fwd=request"), "got {reported:?}");
    assert_eq!(origin.state.hits("/hit"), 2);
}

// ---------------------------------------------------------------------------
// Response `Cache-Control: no-cache`
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_no_cache_response_is_stored_and_validated_before_every_reuse() {
    // `no-cache` is neither `no-store` (which would keep nothing) nor
    // `must-revalidate` (which would allow reuse until `max-age` elapsed).
    // The bytes are held, and every single reuse costs one conditional
    // request and no body.
    let (origin, edge) = spawn_pair().await;
    let c = client();

    let (_, reported, body) = observe(get(&c, &edge, "/cond-no-cache/g").await).await;
    assert_eq!(body, "g-v1");
    assert!(
        !reported.contains("stored"),
        "headers precede storage; the entry count and later validation below establish storage: {reported:?}"
    );
    assert_eq!(counter(&status(&c, &edge).await, "entries"), 1);

    for round in 2..=3u64 {
        let (status_code, reported, body) = observe(get(&c, &edge, "/cond-no-cache/g").await).await;
        assert_eq!(status_code, 200);
        assert_eq!(body, "g-v1", "round {round}: the stored body is reused");
        assert!(
            !reported.contains("hit"),
            "round {round}: nominally fresh is not reusable here; got {reported:?}"
        );
        assert!(
            reported.contains("fwd-status=304"),
            "round {round}: got {reported:?}"
        );
        assert_eq!(origin.state.hits("/cond-no-cache/g"), round);
        assert_eq!(origin.state.hits("/cond-no-cache/g#304"), round - 1);
    }
}

// ---------------------------------------------------------------------------
// Invalidation
// ---------------------------------------------------------------------------

#[tokio::test]
async fn an_invalidated_entry_is_made_usable_again_by_a_304() {
    // §3.3.6 rules 3–4: the retained bytes exist for exactly this, and a
    // successful revalidation restores full servability.
    let (origin, edge) = spawn_pair().await;
    let c = client();

    assert_eq!(
        observe(get(&c, &edge, "/cond-fresh/h").await).await.2,
        "h-v1"
    );
    invalidate(&c, &edge, "g:h").await;

    let (status, reported, body) = observe(get(&c, &edge, "/cond-fresh/h").await).await;
    assert_eq!(status, 200);
    assert_eq!(body, "h-v1", "the retained body, certified by the origin");
    assert!(
        !reported.contains("hit"),
        "an origin request happened; claiming a hit would hide it: {reported:?}"
    );
    assert!(
        reported.contains("fwd=stale") && reported.contains("fwd-status=304"),
        "got {reported:?}"
    );
    assert_eq!(origin.state.hits("/cond-fresh/h"), 2);
    assert_eq!(
        origin.state.hits("/cond-fresh/h#304"),
        1,
        "the body was never retransmitted"
    );

    let (_, reported, body) = observe(get(&c, &edge, "/cond-fresh/h").await).await;
    assert_eq!(body, "h-v1");
    assert!(
        reported.starts_with("radis-edge; hit"),
        "restored to full servability; got {reported:?}"
    );
    assert_eq!(origin.state.hits("/cond-fresh/h"), 2);
}

#[tokio::test]
async fn an_invalidation_mid_validation_outranks_the_304() {
    // The coherence law. t0 the validation begins; t2 an invalidation is
    // accepted; t3 the `304` arrives — answering a question asked before
    // the change, so it may not certify anything.
    let (origin, edge) = spawn_pair().await;
    let c = client();

    assert_eq!(
        observe(get(&c, &edge, "/cond-gated/i").await).await.2,
        "i-v1"
    );
    invalidate(&c, &edge, "g:i").await;

    // From here the origin holds every request inside its handler, after
    // counting it: "the counter says 2" means the conditional request has
    // provably begun and provably cannot have finished.
    origin.state.close_gate("i");
    let validating = tokio::spawn({
        let c = c.clone();
        let url = format!("{}/cond-gated/i", edge.base);
        async move {
            let resp = c.get(url).send().await.unwrap();
            let reported = cache_status(&resp);
            (resp.status().as_u16(), reported, resp.text().await.unwrap())
        }
    });

    let origin_state = origin.state.clone();
    eventually(
        "the conditional request to reach the origin",
        Duration::from_secs(10),
        || {
            let origin_state = origin_state.clone();
            async move { origin_state.hits("/cond-gated/i") == 2 }
        },
    )
    .await;
    assert_eq!(
        origin
            .state
            .seen_header("/cond-gated/i", "if-none-match")
            .as_deref(),
        Some("\"i-v1\""),
        "and it is a conditional one"
    );

    // t2: a second invalidation, while the answer is still in flight.
    invalidate(&c, &edge, "g:i").await;
    origin.state.open_gate("i");

    let (status, reported, body) = validating.await.unwrap();
    assert_eq!(status, 200);
    assert_eq!(body, "i-v1");
    assert_eq!(
        origin.state.hits("/cond-gated/i#304"),
        1,
        "the origin did answer 304 — the edge is what refused it"
    );
    assert!(
        reported.contains("fwd-status=200"),
        "the outranked 304 was discarded and the representation refetched; got {reported:?}"
    );
    assert_eq!(
        origin.state.hits("/cond-gated/i"),
        3,
        "one fill, one fenced validation, one honest refetch"
    );

    // Had the `304` been applied it would have installed its own
    // `max-age=600`, and this would be a hit on ten-minute-fresh content
    // certified before an invalidation the edge had already accepted.
    // Instead the entry is whatever the post-invalidation refetch stored.
    let (_, reported, body) = observe(get(&c, &edge, "/cond-gated/i").await).await;
    assert_eq!(body, "i-v1");
    assert!(
        reported.starts_with("radis-edge; hit"),
        "the refetch began after the invalidation, so *it* may be fresh; got {reported:?}"
    );
    assert_eq!(origin.state.hits("/cond-gated/i"), 3);
}

// ---------------------------------------------------------------------------
// Failure semantics, side by side
// ---------------------------------------------------------------------------

#[tokio::test]
async fn ordinary_staleness_and_invalidation_fail_in_opposite_directions() {
    // Read these two halves together. Same route, same failing origin, same
    // wide `stale-if-error` window; one difference, and the opposite
    // required answer. Confusing them would be a serious regression.
    let (origin, edge) = spawn_pair().await;
    let c = client();

    // ── merely expired: the stored copy MAY be served ────────────────────
    assert_eq!(observe(get(&c, &edge, "/cond-sie/j").await).await.2, "j-v1");
    // ── invalidated: it MUST NOT be, ever ────────────────────────────────
    assert_eq!(observe(get(&c, &edge, "/cond-sie/k").await).await.2, "k-v1");
    invalidate(&c, &edge, "g:k").await;

    origin.state.start_failing();

    let (code, reported, body) = observe(get(&c, &edge, "/cond-sie/j").await).await;
    assert_eq!(code, 200, "the client must not see the origin's 503");
    assert_eq!(body, "j-v1", "ordinary expiry keeps stale-if-error");
    assert!(
        reported.contains("detail=\"stale-if-error\""),
        "got {reported:?}"
    );
    assert!(reported.contains("fwd-status=503"), "got {reported:?}");

    let (code, _reported, body) = observe(get(&c, &edge, "/cond-sie/k").await).await;
    assert_eq!(
        code, 503,
        "an invalidated entry plus a failed validation is a failure, not a fallback"
    );
    assert_ne!(body, "k-v1", "the invalidated bytes are never served");

    // And again, to be sure the first failure did not quietly make it
    // servable.
    let (code, _, body) = observe(get(&c, &edge, "/cond-sie/k").await).await;
    assert_eq!(code, 503);
    assert_ne!(body, "k-v1");

    assert_eq!(
        counter(&status(&c, &edge).await, "stale_served"),
        1,
        "exactly one stale serve: the ordinary one"
    );
}

#[tokio::test]
async fn an_invalidated_entry_and_an_unreachable_origin_still_fail_closed() {
    let (origin, edge) = spawn_pair().await;
    let c = client();

    assert_eq!(
        observe(get(&c, &edge, "/cond-fresh/l").await).await.2,
        "l-v1"
    );
    invalidate(&c, &edge, "g:l").await;
    origin.shutdown().await;

    let (code, reported, body) = observe(get(&c, &edge, "/cond-fresh/l").await).await;
    assert_eq!(
        code, 502,
        "no origin to validate against, and bytes that may not be served without one"
    );
    assert!(!body.contains("l-v1"));
    assert!(
        reported.contains("detail=\"invalidated\""),
        "the 502 should say why the bytes it holds were not served; got {reported:?}"
    );
    assert_eq!(counter(&status(&c, &edge).await, "stale_served"), 0);
}

// ---------------------------------------------------------------------------
// Collapsing
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_burst_needing_validation_produces_exactly_one_conditional_request() {
    const CLIENTS: usize = 60;

    let (origin, edge) = spawn_pair().await;
    let c = client();

    assert_eq!(
        observe(get(&c, &edge, "/cond-gated/m").await).await.2,
        "m-v1"
    );
    invalidate(&c, &edge, "g:m").await;

    // Hold the validation at the origin so the whole burst is provably
    // in flight at once.
    origin.state.close_gate("m");

    let sent = Arc::new(AtomicU64::new(0));
    let barrier = Arc::new(tokio::sync::Barrier::new(CLIENTS));
    let mut tasks = Vec::with_capacity(CLIENTS);
    for _ in 0..CLIENTS {
        let c = c.clone();
        let url = format!("{}/cond-gated/m", edge.base);
        let barrier = Arc::clone(&barrier);
        let sent = Arc::clone(&sent);
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            sent.fetch_add(1, Ordering::SeqCst);
            let resp = c.get(url).send().await.unwrap();
            let reported = cache_status(&resp);
            (resp.status().as_u16(), reported, resp.text().await.unwrap())
        }));
    }

    let counter_handle = Arc::clone(&sent);
    eventually("the burst to be issued", Duration::from_secs(10), || {
        let counter_handle = Arc::clone(&counter_handle);
        async move { counter_handle.load(Ordering::SeqCst) == CLIENTS as u64 }
    })
    .await;
    let origin_state = origin.state.clone();
    eventually(
        "the one validation to reach the origin",
        Duration::from_secs(10),
        || {
            let origin_state = origin_state.clone();
            async move { origin_state.hits("/cond-gated/m") == 2 }
        },
    )
    .await;
    assert_eq!(
        origin.state.hits("/cond-gated/m"),
        2,
        "60 clients, one conditional request"
    );

    origin.state.open_gate("m");
    let mut collapsed = 0u64;
    for t in tasks {
        let (status, reported, body) = t.await.unwrap();
        assert_eq!(status, 200);
        assert_eq!(body, "m-v1", "every waiter got the retained body");
        if reported.contains("collapsed") {
            collapsed += 1;
        }
    }

    assert_eq!(
        origin.state.hits("/cond-gated/m"),
        2,
        "and nothing arrived afterwards either"
    );
    assert_eq!(origin.state.hits("/cond-gated/m#304"), 1);
    assert!(
        collapsed >= 1,
        "the point is that they were collapsed onto one validation, saw {collapsed}"
    );
}

// ---------------------------------------------------------------------------
// Client-supplied conditionals
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_client_conditional_is_forwarded_untouched_and_answered_by_the_origin() {
    // The boundary this edge chose: a request carrying its own precondition
    // is the client's question, and the cache neither answers it from store
    // nor bends it into a different one by adding validators of its own.
    let (origin, edge) = spawn_pair().await;
    let c = client();

    assert_eq!(
        observe(get(&c, &edge, "/cond-fresh/n").await).await.2,
        "n-v1"
    );

    let resp = c
        .get(format!("{}/cond-fresh/n", edge.base))
        .header("if-none-match", "\"n-v1\"")
        .send()
        .await
        .unwrap();
    let reported = cache_status(&resp);
    assert_eq!(
        resp.status(),
        304,
        "the client asked a conditional question and gets its own answer"
    );
    assert!(reported.contains("fwd=request"), "got {reported:?}");
    assert_eq!(
        origin
            .state
            .seen_header("/cond-fresh/n", "if-none-match")
            .as_deref(),
        Some("\"n-v1\""),
        "exactly what the client sent, not a second cache-generated one"
    );

    // A client conditional that does *not* match still gets the origin's
    // answer rather than the cache's copy.
    let resp = c
        .get(format!("{}/cond-fresh/n", edge.base))
        .header("if-none-match", "\"something-else\"")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(resp.text().await.unwrap(), "n-v1");

    // …and the stored entry is untouched throughout.
    let (_, reported, body) = observe(get(&c, &edge, "/cond-fresh/n").await).await;
    assert_eq!(body, "n-v1");
    assert!(reported.starts_with("radis-edge; hit"), "got {reported:?}");
    assert_eq!(origin.state.hits("/cond-fresh/n"), 3);
}

// ---------------------------------------------------------------------------
// Guards: the background path must not drift
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_background_refresh_still_validates_conditionally_and_only_once() {
    // Foreground validation shares its validator and `304` semantics with
    // the background refresh. This is the guard that the sharing did not
    // change what the background path does.
    let (origin, edge) = spawn_pair().await;
    let c = client();

    let first = observe(get(&c, &edge, "/gated-304/bg").await).await.2;
    assert_eq!(first, "conditional-body");

    // Stale-but-servable: the client is answered from store immediately and
    // the refresh happens behind it.
    let (status, reported, body) = observe(get(&c, &edge, "/gated-304/bg").await).await;
    assert_eq!(status, 200);
    assert_eq!(body, first);
    assert!(
        reported.contains("detail=\"stale-while-revalidate\""),
        "the client was served from store, not made to wait; got {reported:?}"
    );

    let origin_state = origin.state.clone();
    eventually(
        "the background refresh to complete",
        Duration::from_secs(10),
        || {
            let origin_state = origin_state.clone();
            async move { origin_state.hits("/gated-304/bg") == 2 }
        },
    )
    .await;
    assert_eq!(
        origin_state
            .seen_header("/gated-304/bg", "if-none-match")
            .as_deref(),
        Some("\"v1\""),
        "the background refresh is still a conditional request"
    );

    // The `304` carries `max-age=600`, so a refresh that landed makes the
    // next request a plain hit.
    eventually(
        "the refreshed entry to be servable",
        Duration::from_secs(10),
        || {
            let c = c.clone();
            let base = edge.base.clone();
            async move {
                let resp = c.get(format!("{base}/gated-304/bg")).send().await.unwrap();
                cache_status(&resp).starts_with("radis-edge; hit")
            }
        },
    )
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        origin.state.hits("/gated-304/bg"),
        2,
        "exactly one background refresh, not one per stale hit"
    );
}

#[tokio::test]
async fn a_background_refresh_still_stands_down_when_the_budget_is_spent() {
    // The other half of the background contract: it try-acquires origin
    // capacity and never queues for it. Foreground validation, by contrast,
    // queues like any other origin work — that asymmetry is deliberate and
    // this test is what keeps it.
    let origin = spawn_origin().await;
    let edge = spawn_edge(
        &origin,
        EdgeOptions {
            origin_max_inflight: Some(1),
            origin_max_queued: Some(8),
            origin_queue_wait_ms: Some(30_000),
            ..EdgeOptions::default()
        },
    )
    .await;
    let c = client();

    assert_eq!(
        observe(get(&c, &edge, "/gated-304/defer").await).await.2,
        "conditional-body"
    );

    // Spend the whole budget on an unrelated key, held at the origin.
    origin.state.close_gate("sat");
    let saturator = tokio::spawn({
        let c = c.clone();
        let url = format!("{}/budget/sat/0", edge.base);
        async move { c.get(url).send().await.unwrap().status().as_u16() }
    });
    let origin_state = origin.state.clone();
    eventually("the budget to be spent", Duration::from_secs(10), || {
        let origin_state = origin_state.clone();
        async move { origin_state.inflight() == 1 }
    })
    .await;

    // A stale hit: served from store, and its refresh finds no capacity.
    let (status, reported, _) = observe(get(&c, &edge, "/gated-304/defer").await).await;
    assert_eq!(status, 200);
    assert!(
        reported.contains("stale-while-revalidate"),
        "got {reported:?}"
    );
    assert_eq!(
        origin.state.hits("/gated-304/defer"),
        1,
        "a refresh must not take a queue position a cold client could have used"
    );

    origin.state.open_gate("sat");
    assert_eq!(saturator.await.unwrap(), 200);
}

/// Start one GET in the background and report `(Cache-Status, body)`.
fn spawn_observed(c: &reqwest::Client, url: &str) -> tokio::task::JoinHandle<(String, String)> {
    let c = c.clone();
    let url = url.to_string();
    tokio::spawn(async move {
        let r = c.get(url).send().await.unwrap();
        assert_eq!(r.status(), 200);
        let reported = cache_status(&r);
        (reported, r.text().await.unwrap())
    })
}

#[tokio::test]
async fn a_request_received_after_the_204_does_not_reuse_a_pre_invalidation_validation() {
    // §5.3.1 / §3.3.6 rule 6 for the two validating flights: a foreground
    // conditional exchange (`background = false`) and a background SWR
    // refresh (`background = true`), each holding its `304` at the origin
    // while an invalidation is acknowledged and a new request arrives.
    for background in [false, true] {
        for invalidated in [false, true] {
            let (origin, edge) = spawn_pair().await;
            let c = client();
            let name = format!("late-{background}-{invalidated}");
            let path = format!("/audit/{name}");
            let url = format!("{}{path}", edge.base);
            let set = |slot: &str, value: &str| {
                origin.state.program(&format!("{slot}:{name}"), value);
            };
            set("audit-etag", "on");
            set("audit-body-value", "OLD");
            set(
                "audit-cc",
                if background {
                    "public, max-age=0, stale-while-revalidate=60"
                } else {
                    "public, max-age=0"
                },
            );
            assert_eq!(
                c.get(&url).send().await.unwrap().text().await.unwrap(),
                "OLD"
            );

            set("audit-status", "conditional");
            set("audit-cc", "public, max-age=60");
            origin
                .state
                .close_gate(&format!("audit-conditional:{name}"));
            let first = spawn_observed(&c, &url);
            let origin_state = origin.state.clone();
            let ready = format!("{path}#conditional-ready");
            eventually(
                "the validating 304 to be held",
                Duration::from_secs(10),
                || {
                    let origin_state = origin_state.clone();
                    let ready = ready.clone();
                    async move { origin_state.hits(&ready) == 1 }
                },
            )
            .await;
            // Every later exchange is a full 200 with new bytes.
            set("audit-status", "200");
            set("audit-body-value", "NEW");
            if invalidated {
                invalidate(&c, &edge, &format!("audit:{name}")).await;
            }
            let late = spawn_observed(&c, &url);
            // Timing: give `late` time to park on the validating flight.
            tokio::time::sleep(Duration::from_millis(300)).await;
            assert_eq!(origin.state.hits(&path), 2, "fill + held validation only");
            origin.state.open_gate(&format!("audit-conditional:{name}"));

            let (first_status, first_body) = first.await.unwrap();
            let (late_status, late_body) = late.await.unwrap();
            println!(
                "background={background} invalidated={invalidated}: first={first_body:?} ({first_status}) late={late_body:?} ({late_status}) origin={}",
                origin.state.hits(&path)
            );
            match (background, invalidated) {
                (false, false) => {
                    // Positive control: the late request collapses onto the
                    // successful validation.
                    assert_eq!(first_body, "OLD");
                    assert_eq!(late_body, "OLD");
                    assert!(late_status.contains("collapsed"), "{late_status}");
                    assert_eq!(origin.state.hits(&path), 2);
                }
                (true, false) => {
                    // Positive control: the stale entry is still servable.
                    assert_eq!(first_body, "OLD");
                    assert_eq!(late_body, "OLD");
                    assert!(
                        late_status.contains("stale-while-revalidate"),
                        "{late_status}"
                    );
                }
                (_, true) => {
                    assert_eq!(
                        late_body, "NEW",
                        "the late request needs post-invalidation work ({late_status})"
                    );
                    assert_eq!(origin.state.hits(&path), 3);
                }
            }
        }
    }
}
