//! End-to-end tests for `Vary`: several representations of one resource,
//! selected by request header fields the cache does not understand.
//!
//! The invariant under test:
//!
//! > The edge can hold multiple representations of one resource, select the
//! > right one using standard HTTP semantics, and no concurrent fetch,
//! > invalidation, validation, eviction or schema transition can cause the
//! > wrong representation — or an obsolete representation identity — to
//! > become authoritative.
//!
//! # The anti-vacuity law
//!
//! **The test origin answers differently per selector, and says which
//! selector it saw.** Every body here is `"{resource}:{selector}:{serial}"`,
//! so "the client got the right representation" is a byte comparison rather
//! than an inference, and `<absent>` and `<empty>` are different strings on
//! purpose. An origin that ignored the selecting field would make every
//! assertion below pass against a cache that stored one representation and
//! served it to everybody — which is precisely the bug this file exists to
//! catch.
//!
//! The races are ordered by holding the origin *inside* its handler, after
//! counting the request, on a gate the test opens by hand. "The counter
//! reached N" therefore means "N fetches have provably begun and provably
//! cannot have finished". Nothing here sleeps to create a race.

mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use support::{
    Edge, EdgeOptions, Origin, cache_status, counter, eventually, spawn_edge, spawn_origin,
    spawn_pair, status,
};

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap()
}

/// A `GET` presenting `headers`, which is how a representation is chosen.
async fn get(
    c: &reqwest::Client,
    edge: &Edge,
    path: &str,
    headers: &[(&str, &str)],
) -> reqwest::Response {
    let mut req = c.get(format!("{}{path}", edge.base));
    for (name, value) in headers {
        req = req.header(*name, *value);
    }
    req.send()
        .await
        .unwrap_or_else(|e| panic!("GET {path} {headers:?} failed: {e}"))
}

/// Status code, `Cache-Status`, body.
async fn observe(resp: reqwest::Response) -> (u16, String, String) {
    let status = resp.status().as_u16();
    let reported = cache_status(&resp);
    let body = resp.text().await.unwrap();
    (status, reported, body)
}

/// One request for one representation, fully observed.
async fn fetch(
    c: &reqwest::Client,
    edge: &Edge,
    path: &str,
    headers: &[(&str, &str)],
) -> (u16, String, String) {
    observe(get(c, edge, path, headers).await).await
}

/// Select on `X-Radis-Test-Variant` — a field no cache can have semantics
/// for, which is the point.
fn variant(value: &str) -> [(&str, &str); 1] {
    [("x-radis-test-variant", value)]
}

fn lang(value: &str) -> [(&str, &str); 1] {
    [("accept-language", value)]
}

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

async fn entries(c: &reqwest::Client, edge: &Edge) -> u64 {
    counter(&status(c, edge).await, "entries")
}

/// Wait until the origin has been entered `count` times for `route`.
async fn await_hits(origin: &Origin, route: &str, count: u64) {
    let state = origin.state.clone();
    let route = route.to_string();
    eventually(
        &format!("{route} to reach {count} origin hits"),
        Duration::from_secs(10),
        || {
            let state = state.clone();
            let route = route.clone();
            async move { state.hits(&route) >= count }
        },
    )
    .await;
}

// ---------------------------------------------------------------------------
// Selection
// ---------------------------------------------------------------------------

#[tokio::test]
async fn one_resource_holds_one_representation_per_selector() {
    let (origin, edge) = spawn_pair().await;
    let c = client();

    let (code, reported, en) = fetch(&c, &edge, "/vary-lang/a", &lang("en")).await;
    assert_eq!(code, 200);
    assert_eq!(en, "a:en:1");
    assert!(
        reported.contains("fwd=miss") && !reported.contains("stored"),
        "the first request for a cold resource is a plain miss; got {reported:?}"
    );

    let (_, reported, again) = fetch(&c, &edge, "/vary-lang/a", &lang("en")).await;
    assert_eq!(again, en, "the same selector replays the stored bytes");
    assert!(reported.starts_with("radis-edge; hit"), "got {reported:?}");

    // A different selecting value is a different representation, and the
    // cache must not answer it from the one it holds.
    let (_, reported, fr) = fetch(&c, &edge, "/vary-lang/a", &lang("fr")).await;
    assert_eq!(fr, "a:fr:2", "the French representation, fetched for real");
    assert!(
        reported.contains("fwd=vary-miss"),
        "the resource is held, this representation is not — RFC 9211 has a token \
         for exactly that; got {reported:?}"
    );
    assert!(
        !reported.contains("stored"),
        "streamed headers cannot promise admission: {reported:?}"
    );

    // …and now both are hits, independently.
    for (selector, expected) in [("en", &en), ("fr", &fr)] {
        let (_, reported, body) = fetch(&c, &edge, "/vary-lang/a", &lang(selector)).await;
        assert_eq!(&body, expected, "{selector} got another selector's bytes");
        assert!(reported.starts_with("radis-edge; hit"), "got {reported:?}");
    }

    assert_eq!(
        origin.state.hits("/vary-lang/a"),
        2,
        "one fetch per variant"
    );
    assert_eq!(
        entries(&c, &edge).await,
        2,
        "two stored responses under one primary key"
    );
}

#[tokio::test]
async fn an_arbitrary_application_field_is_a_perfectly_good_selector() {
    // Not an `Accept-*` allowlist: the cache records and compares, and has
    // no opinion about what the field means.
    let (origin, edge) = spawn_pair().await;
    let c = client();

    let (_, _, blue) = fetch(&c, &edge, "/vary-custom/x", &variant("blue")).await;
    let (_, reported, green) = fetch(&c, &edge, "/vary-custom/x", &variant("green")).await;
    assert_eq!(blue, "x:blue:1");
    assert_eq!(green, "x:green:2");
    assert!(reported.contains("fwd=vary-miss"), "got {reported:?}");

    for (value, expected) in [("blue", &blue), ("green", &green)] {
        let (_, reported, body) = fetch(&c, &edge, "/vary-custom/x", &variant(value)).await;
        assert_eq!(&body, expected);
        assert!(reported.starts_with("radis-edge; hit"), "got {reported:?}");
    }
    assert_eq!(origin.state.hits("/vary-custom/x"), 2);
    assert_eq!(entries(&c, &edge).await, 2);
}

#[tokio::test]
async fn connection_nominated_fields_are_sanitized_before_forwarding_and_selection() {
    // RFC 9110 §7.6.1 makes a field named by Connection specific to this
    // connection. Pingora must remove both the Connection field and its
    // harmless test nomination before forwarding; the cache must then key
    // the response by the same absent selector the origin actually saw.
    let (origin, edge) = spawn_pair().await;
    let c = client();
    let path = "/vary-custom/sanitized";

    let (_, reported, sanitized) = fetch(
        &c,
        &edge,
        path,
        &[
            ("connection", "X-Radis-Test-Variant"),
            ("x-radis-test-variant", "connection-only"),
        ],
    )
    .await;
    assert_eq!(sanitized, "sanitized:<absent>:1");
    assert!(
        reported.contains("fwd=miss"),
        "the first request should reach the origin; got {reported:?}"
    );
    assert_eq!(origin.state.seen_header(path, "connection"), None);
    assert_eq!(
        origin.state.seen_header(path, "x-radis-test-variant"),
        None,
        "a Connection-nominated field must not reach the origin"
    );

    let (_, reported, absent) = fetch(&c, &edge, path, &[]).await;
    assert_eq!(absent, sanitized);
    assert!(
        reported.starts_with("radis-edge; hit"),
        "storage must use the sanitized absent selector; got {reported:?}"
    );
    assert_eq!(
        origin.state.hits(path),
        1,
        "the absent selector should reuse the sanitized response"
    );

    // The field remains an ordinary end-to-end selector when it is not
    // nominated by Connection, keeping the test non-vacuous.
    let (_, reported, ordinary) = fetch(&c, &edge, path, &variant("ordinary")).await;
    assert_eq!(ordinary, "sanitized:ordinary:2");
    assert!(reported.contains("fwd=vary-miss"), "got {reported:?}");
    assert_eq!(
        origin
            .state
            .seen_header(path, "x-radis-test-variant")
            .as_deref(),
        Some("ordinary")
    );
}

#[tokio::test]
async fn absent_and_present_but_empty_are_different_representations() {
    // The distinction a `Vec` instead of an `Option<Vec>` would lose. An
    // origin is entitled to treat "no field" and "an empty field"
    // differently, and this one does.
    let (origin, edge) = spawn_pair().await;
    let c = client();

    let (_, _, absent) = fetch(&c, &edge, "/vary-custom/e", &[]).await;
    let (_, reported, empty) = fetch(&c, &edge, "/vary-custom/e", &variant("")).await;
    assert_eq!(absent, "e:<absent>:1");
    assert_eq!(empty, "e:<empty>:2", "an empty value is not an absent one");
    assert!(reported.contains("fwd=vary-miss"), "got {reported:?}");

    assert_eq!(fetch(&c, &edge, "/vary-custom/e", &[]).await.2, absent);
    assert_eq!(
        fetch(&c, &edge, "/vary-custom/e", &variant("")).await.2,
        empty
    );
    assert_eq!(origin.state.hits("/vary-custom/e"), 2);
}

// ---------------------------------------------------------------------------
// What the cache refuses to select on
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_vary_the_cache_will_not_select_on_is_served_and_never_stored() {
    // The failure mode this rules out is *silent*: strip the field from the
    // schema and store anyway, and one client is served the representation
    // negotiated for another. Declining is the only honest answer, and the
    // `detail` says which rule declined.
    let (origin, edge) = spawn_pair().await;
    let c = client();

    for (kind, detail) in [
        ("star", "vary-asterisk"),
        ("star-in-list", "vary-asterisk"),
        ("cookie", "vary-denied"),
        ("authorization", "vary-denied"),
        ("hop", "vary-denied"),
        ("malformed", "vary-malformed"),
    ] {
        let path = format!("/vary-refused/{kind}");
        let (code, reported, first) = fetch(&c, &edge, &path, &[]).await;
        assert_eq!(code, 200, "{kind}: the client still gets its response");
        assert!(
            reported.contains(&format!("detail=\"{detail}\"")),
            "{kind}: got {reported:?}"
        );
        assert!(
            !reported.contains("stored"),
            "{kind}: nothing may be stored; got {reported:?}"
        );

        let (_, _, second) = fetch(&c, &edge, &path, &[]).await;
        assert_ne!(first, second, "{kind}: every request is a real fetch");
        assert_eq!(origin.state.hits(&path), 2, "{kind}");
    }

    assert_eq!(
        entries(&c, &edge).await,
        0,
        "not one of them was stored under a schema it did not declare"
    );
}

#[tokio::test]
async fn a_refused_vary_still_reaches_the_client_intact() {
    // The field is not stripped on the way past: a downstream cache that
    // *can* honour `Vary: Cookie` must still see it.
    let (_origin, edge) = spawn_pair().await;
    let c = client();

    let resp = get(&c, &edge, "/vary-refused/cookie", &[]).await;
    assert_eq!(
        resp.headers().get("vary").unwrap().to_str().unwrap(),
        "Cookie"
    );
}

// ---------------------------------------------------------------------------
// Invalidation across variants
// ---------------------------------------------------------------------------

#[tokio::test]
async fn group_invalidation_reaches_one_variant_and_a_uri_invalidation_reaches_all() {
    // `/vary-lang` puts each language in its own group (`article:en`,
    // `article:fr`) and both in a shared one. Invalidating the French
    // translation must not force the English one to be revalidated: that
    // amplification is the whole reason group invalidation exists.
    let (origin, edge) = spawn_pair().await;
    let c = client();

    assert_eq!(
        fetch(&c, &edge, "/vary-lang/g", &lang("en")).await.2,
        "g:en:1"
    );
    assert_eq!(
        fetch(&c, &edge, "/vary-lang/g", &lang("fr")).await.2,
        "g:fr:2"
    );
    assert_eq!(origin.state.hits("/vary-lang/g"), 2);

    invalidate(&c, &edge, "article:fr").await;

    let (_, reported, body) = fetch(&c, &edge, "/vary-lang/g", &lang("en")).await;
    assert_eq!(body, "g:en:1");
    assert!(
        reported.starts_with("radis-edge; hit"),
        "the English translation was not invalidated; got {reported:?}"
    );
    assert_eq!(
        origin.state.hits("/vary-lang/g#en"),
        1,
        "and the origin was not asked about it"
    );

    let (_, reported, refetched) = fetch(&c, &edge, "/vary-lang/g", &lang("fr")).await;
    assert_ne!(refetched, "g:fr:2", "the French one had to be refetched");
    assert!(!reported.contains("hit"), "got {reported:?}");
    assert_eq!(origin.state.hits("/vary-lang/g#fr"), 2);

    // RFC 9111 §4.4: an unsafe method on the URI says nothing about *which*
    // representation changed, so every variant of that key is marked.
    let edited = c
        .post(format!("{}/vary-lang/g", edge.base))
        .send()
        .await
        .unwrap();
    assert_eq!(edited.status(), 200);

    for selector in ["en", "fr"] {
        let (_, reported, _) = fetch(&c, &edge, "/vary-lang/g", &lang(selector)).await;
        assert!(
            !reported.contains("hit"),
            "{selector} survived a URI invalidation; got {reported:?}"
        );
    }
    assert_eq!(origin.state.hits("/vary-lang/g#en"), 2);
    assert_eq!(origin.state.hits("/vary-lang/g#fr"), 3);
}

#[tokio::test]
async fn an_invalidation_mid_validation_outranks_the_304_for_that_variant_alone() {
    // The coherence law, per representation. An invalidation lands while a
    // conditional request for the blue variant is in flight; its `304` may
    // not make pre-invalidation work usable — and the red variant, which
    // none of this was about, must be neither weakened nor rescued by it.
    let (origin, edge) = spawn_pair().await;
    let c = client();
    // Stored *fresh*, so the only thing that can force a validation here is
    // an invalidation.
    origin
        .state
        .program("vary-cond-cc:v", "public, max-age=300");

    assert_eq!(
        fetch(&c, &edge, "/vary-cond/v", &variant("blue")).await.2,
        "v:blue:v1"
    );
    assert_eq!(
        fetch(&c, &edge, "/vary-cond/v", &variant("red")).await.2,
        "v:red:v1"
    );
    assert_eq!(origin.state.hits("/vary-cond/v"), 2);

    invalidate(&c, &edge, "g:v:blue").await;
    origin.state.close_gate("cond:v");

    let validating = tokio::spawn({
        let c = c.clone();
        let base = edge.base.clone();
        async move {
            let resp = c
                .get(format!("{base}/vary-cond/v"))
                .header("x-radis-test-variant", "blue")
                .send()
                .await
                .unwrap();
            observe(resp).await
        }
    });
    await_hits(&origin, "/vary-cond/v", 3).await;
    assert_eq!(
        origin
            .state
            .seen_header("/vary-cond/v", "if-none-match")
            .as_deref(),
        Some("\"v-blue-v1\""),
        "the conditional request carries the *blue* variant's validator"
    );

    // The invalidation the `304` must not survive.
    invalidate(&c, &edge, "g:v:blue").await;
    origin.state.open_gate("cond:v");

    let (code, reported, body) = validating.await.unwrap();
    assert_eq!(code, 200);
    assert_eq!(body, "v:blue:v1");
    assert_eq!(
        origin.state.hits("/vary-cond/v#304"),
        1,
        "the origin did answer 304 — the edge is what refused it"
    );
    assert!(
        reported.contains("fwd-status=200"),
        "the outranked 304 was discarded and the representation refetched; got {reported:?}"
    );
    assert_eq!(
        origin.state.hits("/vary-cond/v"),
        4,
        "two fills, one fenced validation, one honest refetch"
    );

    // The sibling was never part of any of this.
    let (_, reported, red) = fetch(&c, &edge, "/vary-cond/v", &variant("red")).await;
    assert_eq!(red, "v:red:v1");
    assert!(
        reported.starts_with("radis-edge; hit"),
        "invalidating blue must not cost red its freshness; got {reported:?}"
    );
    assert_eq!(origin.state.hits("/vary-cond/v"), 4);

    // And blue is usable again on the strength of the post-invalidation
    // fetch, not the `304`.
    let (_, reported, blue) = fetch(&c, &edge, "/vary-cond/v", &variant("blue")).await;
    assert_eq!(blue, "v:blue:v1");
    assert!(reported.starts_with("radis-edge; hit"), "got {reported:?}");
    assert_eq!(origin.state.hits("/vary-cond/v"), 4);
}

// ---------------------------------------------------------------------------
// Bounds
// ---------------------------------------------------------------------------

#[tokio::test]
async fn max_entries_counts_stored_responses_not_resources() {
    // The bound an operator configures is a bound on *responses*. A cache
    // that counted families would report 2 here while holding 6 responses,
    // and this test would fail — which is the point of it.
    let origin = spawn_origin().await;
    let edge = spawn_edge(
        &origin,
        EdgeOptions {
            max_entries: 3,
            ..EdgeOptions::default()
        },
    )
    .await;
    let c = client();

    for resource in ["a", "b"] {
        for value in ["1", "2", "3"] {
            let path = format!("/vary-custom/{resource}");
            fetch(&c, &edge, &path, &variant(value)).await;
            assert!(
                entries(&c, &edge).await <= 3,
                "the store went over --max-entries after {resource}/{value}"
            );
        }
    }
    assert_eq!(
        entries(&c, &edge).await,
        3,
        "six representations offered, three retained"
    );

    // Retained, not merely reported: the evicted ones are really gone.
    let before = origin.state.hits("/vary-custom/a");
    fetch(&c, &edge, "/vary-custom/a", &variant("1")).await;
    assert!(
        origin.state.hits("/vary-custom/a") > before,
        "an evicted representation must be refetched, not conjured"
    );
}

#[tokio::test]
async fn a_families_variants_are_capped_without_disturbing_other_resources() {
    let origin = spawn_origin().await;
    let edge = spawn_edge(
        &origin,
        EdgeOptions {
            max_variants_per_key: Some(3),
            ..EdgeOptions::default()
        },
    )
    .await;
    let c = client();

    let (_, _, other) = fetch(&c, &edge, "/vary-custom/other", &variant("z")).await;

    for value in ["1", "2", "3", "4", "5"] {
        let (code, _, body) = fetch(&c, &edge, "/vary-custom/cap", &variant(value)).await;
        assert_eq!(code, 200, "a capped family still serves every request");
        assert_eq!(
            body,
            format!("cap:{value}:{}", origin.state.hits("/vary-custom/cap") + 1)
        );
    }
    assert_eq!(origin.state.hits("/vary-custom/cap"), 5);

    // Deterministic LRU *within* the family: the two oldest went, the three
    // most recent stayed.
    let before = origin.state.hits("/vary-custom/cap");
    for value in ["3", "4", "5"] {
        let (_, reported, _) = fetch(&c, &edge, "/vary-custom/cap", &variant(value)).await;
        assert!(
            reported.starts_with("radis-edge; hit"),
            "{value} should have survived the cap; got {reported:?}"
        );
    }
    assert_eq!(origin.state.hits("/vary-custom/cap"), before);

    for value in ["1", "2"] {
        let (_, reported, _) = fetch(&c, &edge, "/vary-custom/cap", &variant(value)).await;
        assert!(
            reported.contains("fwd=vary-miss"),
            "{value} should have been evicted by the cap; got {reported:?}"
        );
    }

    // Another resource's representations are none of the cap's business.
    let (_, reported, again) = fetch(&c, &edge, "/vary-custom/other", &variant("z")).await;
    assert_eq!(again, other);
    assert!(reported.starts_with("radis-edge; hit"), "got {reported:?}");
    assert_eq!(origin.state.hits("/vary-custom/other"), 1);
}

// ---------------------------------------------------------------------------
// Collapsing
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_cold_burst_costs_one_discovery_fetch_and_then_one_per_missing_variant() {
    // 100 clients, two representations, nothing stored. The schema is not
    // known yet, so the burst cannot be split by selector until *somebody*
    // has asked the origin — which is what the discovery flight is for.
    const CLIENTS: usize = 100;

    let (origin, edge) = spawn_pair().await;
    let c = client();
    origin.state.close_gate("gated:burst:blue");
    origin.state.close_gate("gated:burst:green");

    let sent = Arc::new(AtomicU64::new(0));
    let barrier = Arc::new(tokio::sync::Barrier::new(CLIENTS));
    let mut tasks = Vec::with_capacity(CLIENTS);
    for i in 0..CLIENTS {
        let c = c.clone();
        let base = edge.base.clone();
        let barrier = Arc::clone(&barrier);
        let sent = Arc::clone(&sent);
        let selector = if i % 2 == 0 { "blue" } else { "green" };
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            sent.fetch_add(1, Ordering::SeqCst);
            let resp = c
                .get(format!("{base}/vary-gated/burst"))
                .header("x-radis-test-variant", selector)
                .send()
                .await
                .unwrap();
            (selector, observe(resp).await)
        }));
    }

    let issued = Arc::clone(&sent);
    eventually("the burst to be issued", Duration::from_secs(10), || {
        let issued = Arc::clone(&issued);
        async move { issued.load(Ordering::SeqCst) == CLIENTS as u64 }
    })
    .await;
    await_hits(&origin, "/vary-gated/burst", 1).await;
    assert_eq!(
        origin.state.hits("/vary-gated/burst"),
        1,
        "one discovery fetch for a hundred clients, not one per client"
    );

    origin.state.open_gate("gated:burst:blue");
    origin.state.open_gate("gated:burst:green");

    let mut collapsed = 0u64;
    for t in tasks {
        let (selector, (code, reported, body)) = t.await.unwrap();
        assert_eq!(code, 200);
        assert!(
            body.starts_with(&format!("burst:{selector}:")),
            "{selector} was served {body:?} — the wrong representation"
        );
        if reported.contains("collapsed") {
            collapsed += 1;
        }
    }

    assert_eq!(
        origin.state.hits("/vary-gated/burst"),
        2,
        "one discovery fetch, then exactly one for the representation it did not answer"
    );
    assert_eq!(origin.state.hits("/vary-gated/burst#blue"), 1);
    assert_eq!(origin.state.hits("/vary-gated/burst#green"), 1);
    assert!(
        collapsed >= 1,
        "the point is that requests were collapsed, saw {collapsed}"
    );
}

#[tokio::test]
async fn a_hundred_requests_for_one_known_representation_produce_one_origin_request() {
    const CLIENTS: usize = 100;

    let (origin, edge) = spawn_pair().await;
    let c = client();
    // Warm the family, so the schema is known and every client can compute
    // a selector before it joins anything.
    fetch(&c, &edge, "/vary-gated/warm", &variant("seed")).await;
    origin.state.close_gate("gated:warm:blue");

    let sent = Arc::new(AtomicU64::new(0));
    let barrier = Arc::new(tokio::sync::Barrier::new(CLIENTS));
    let mut tasks = Vec::with_capacity(CLIENTS);
    for _ in 0..CLIENTS {
        let c = c.clone();
        let base = edge.base.clone();
        let barrier = Arc::clone(&barrier);
        let sent = Arc::clone(&sent);
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            sent.fetch_add(1, Ordering::SeqCst);
            let resp = c
                .get(format!("{base}/vary-gated/warm"))
                .header("x-radis-test-variant", "blue")
                .send()
                .await
                .unwrap();
            observe(resp).await
        }));
    }

    let issued = Arc::clone(&sent);
    eventually("the burst to be issued", Duration::from_secs(10), || {
        let issued = Arc::clone(&issued);
        async move { issued.load(Ordering::SeqCst) == CLIENTS as u64 }
    })
    .await;
    await_hits(&origin, "/vary-gated/warm", 2).await;
    assert_eq!(origin.state.hits("/vary-gated/warm"), 2);

    origin.state.open_gate("gated:warm:blue");
    for t in tasks {
        let (code, _, body) = t.await.unwrap();
        assert_eq!(code, 200);
        assert!(body.starts_with("warm:blue:"), "got {body:?}");
    }
    assert_eq!(
        origin.state.hits("/vary-gated/warm#blue"),
        1,
        "a hundred requests for one representation, one origin request"
    );
}

#[tokio::test]
async fn two_missing_representations_may_be_fetched_concurrently() {
    // Collapsing is per representation, not per resource: two selectors are
    // two legitimate origin computations, and holding one behind the other
    // would be a latency bug dressed up as a safety property.
    let (origin, edge) = spawn_pair().await;
    let c = client();
    fetch(&c, &edge, "/vary-gated/conc", &variant("seed")).await;
    origin.state.close_gate("gated:conc:blue");
    origin.state.close_gate("gated:conc:green");

    let mut tasks = Vec::new();
    for selector in ["blue", "green"] {
        let c = c.clone();
        let base = edge.base.clone();
        tasks.push(tokio::spawn(async move {
            let resp = c
                .get(format!("{base}/vary-gated/conc"))
                .header("x-radis-test-variant", selector)
                .send()
                .await
                .unwrap();
            (selector, observe(resp).await)
        }));
    }

    // Both inside the origin's handler at the same time: proof they were
    // not serialized behind one flight for the resource.
    await_hits(&origin, "/vary-gated/conc", 3).await;
    assert_eq!(origin.state.hits("/vary-gated/conc#blue"), 1);
    assert_eq!(origin.state.hits("/vary-gated/conc#green"), 1);

    origin.state.open_gate("gated:conc:blue");
    origin.state.open_gate("gated:conc:green");
    for t in tasks {
        let (selector, (code, _, body)) = t.await.unwrap();
        assert_eq!(code, 200);
        assert!(
            body.starts_with(&format!("conc:{selector}:")),
            "got {body:?}"
        );
    }
    assert_eq!(entries(&c, &edge).await, 3);
}

// ---------------------------------------------------------------------------
// Schema transitions
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_200_that_changes_the_schema_replaces_the_whole_family() {
    let (origin, edge) = spawn_pair().await;
    let c = client();

    // Two representations under `Vary: Accept-Language`.
    fetch(&c, &edge, "/vary-epoch/t", &lang("en")).await;
    fetch(&c, &edge, "/vary-epoch/t", &lang("fr")).await;
    assert_eq!(entries(&c, &edge).await, 2);

    // The origin changes its mind about what a representation is.
    origin
        .state
        .program("vary-epoch:de", "X-Radis-Test-Variant");
    let (_, reported, body) = fetch(&c, &edge, "/vary-epoch/t", &lang("de")).await;
    assert_eq!(body, "t:de:3");
    assert!(
        !reported.contains("stored"),
        "a transition may be refused at storage time, so `stored` is not claimed \
         at header time; got {reported:?}"
    );
    assert_eq!(
        entries(&c, &edge).await,
        1,
        "the old schema's representations are gone, and this response is the new family"
    );

    // The family now selects on `X-Radis-Test-Variant`, so a request with a
    // wholly different `Accept-Language` and no `X-Radis-Test-Variant` hits
    // the representation just stored.
    let (_, reported, again) = fetch(&c, &edge, "/vary-epoch/t", &lang("zz")).await;
    assert_eq!(again, body);
    assert!(
        reported.starts_with("radis-edge; hit"),
        "Accept-Language stopped participating in selection; got {reported:?}"
    );
    assert_eq!(origin.state.hits("/vary-epoch/t"), 3);
}

#[tokio::test]
async fn an_older_fetch_cannot_revert_a_schema_a_later_one_installed() {
    // t0 the EN fetch begins under `Vary: Accept-Language`;
    // t1 the FR fetch begins under the same schema;
    // t2 EN returns declaring `Vary: X-Radis-Test-Variant` — the family
    //    transitions, and its identity epoch moves;
    // t3 FR returns declaring the *old* schema, and must not revert it.
    //
    // FR is not wrong about anything except when it looked. Its client is
    // still served; what it may not do is redefine the resource's
    // representations on the strength of an observation EN has superseded.
    let (origin, edge) = spawn_pair().await;
    let c = client();

    // A family under the old schema, keyed on a third language, so that
    // both EN and FR are genuine fetches rather than hits.
    fetch(&c, &edge, "/vary-epoch/race", &lang("de")).await;
    assert_eq!(origin.state.hits("/vary-epoch/race"), 1);

    origin
        .state
        .program("vary-epoch:en", "X-Radis-Test-Variant");
    origin.state.program("vary-epoch:fr", "Accept-Language");
    origin.state.close_gate("epoch:en");
    origin.state.close_gate("epoch:fr");

    let mut running = Vec::new();
    for selector in ["en", "fr"] {
        let c = c.clone();
        let base = edge.base.clone();
        running.push(tokio::spawn(async move {
            let resp = c
                .get(format!("{base}/vary-epoch/race"))
                .header("accept-language", selector)
                .send()
                .await
                .unwrap();
            (selector, observe(resp).await)
        }));
    }
    // Both provably in flight, both under the old schema.
    await_hits(&origin, "/vary-epoch/race", 3).await;

    // t2: EN lands first and takes the family with it.
    origin.state.open_gate("epoch:en");
    let mut results = Vec::new();
    let mut pending = Vec::new();
    for task in running {
        pending.push(task);
    }
    let (en_task, fr_task) = (pending.remove(0), pending.remove(0));
    results.push(en_task.await.unwrap());
    assert_eq!(
        entries(&c, &edge).await,
        1,
        "the transition flushed the old schema's representations"
    );

    // t3: FR's old-schema response arrives afterwards.
    origin.state.open_gate("epoch:fr");
    results.push(fr_task.await.unwrap());

    for (selector, (code, _, body)) in &results {
        assert_eq!(*code, 200, "{selector}");
        assert!(
            body.starts_with(&format!("race:{selector}:")),
            "{selector} was served {body:?}: every client still gets its own \
             representation, superseded schema or not"
        );
    }
    assert_eq!(origin.state.hits("/vary-epoch/race"), 3);
    assert_eq!(
        entries(&c, &edge).await,
        1,
        "FR was served and not stored: it may not reinstate the old schema"
    );

    // The observable proof that the family is still keyed on
    // `X-Radis-Test-Variant`: a request with an `Accept-Language` nobody has
    // ever asked for is a *hit*. Had FR reverted the schema, it would be a
    // vary-miss and the origin would see a fourth request.
    let (_, reported, body) = fetch(&c, &edge, "/vary-epoch/race", &lang("zz")).await;
    assert!(
        reported.starts_with("radis-edge; hit"),
        "the superseded schema came back; got {reported:?}"
    );
    assert_eq!(
        body, results[0].1.2,
        "and it is EN's response that is stored"
    );
    assert_eq!(origin.state.hits("/vary-epoch/race"), 3);
}

#[tokio::test]
async fn streamed_headers_do_not_predict_storage_before_a_schema_race() {
    let (origin, edge) = spawn_pair().await;
    let c = client();
    let path = "/vary-epoch/diagnostic";
    fetch(&c, &edge, path, &lang("de")).await;
    origin
        .state
        .program("vary-epoch:en", "X-Radis-Test-Variant");
    origin.state.close_gate("epoch-body:fr");
    origin.state.program("epoch-pad:fr", "on");

    // The old-schema response has committed its headers, but not its body.
    let delayed = get(&c, &edge, path, &lang("fr")).await;
    let reported = cache_status(&delayed);
    let (_, _, replacement) = fetch(&c, &edge, path, &lang("en")).await;
    let (_, hit, body) = fetch(&c, &edge, path, &lang("zz")).await;
    assert!(hit.starts_with("radis-edge; hit"));
    assert_eq!(
        body, replacement,
        "the new schema committed before the old body finishes"
    );
    origin.state.open_gate("epoch-body:fr");
    assert!(delayed.text().await.unwrap().starts_with("diagnostic:fr:"));
    assert!(
        !reported.contains("stored"),
        "admission was later refused: {reported}"
    );
    let (_, hit, body) = fetch(&c, &edge, path, &lang("yy")).await;
    assert!(hit.starts_with("radis-edge; hit"));
    assert_eq!(body, replacement);
    assert_eq!(origin.state.hits(path), 3);
    assert_eq!(entries(&c, &edge).await, 1);
}

#[tokio::test]
async fn a_304_that_changes_the_schema_is_settled_by_one_full_fetch() {
    // The origin certifies the stored bytes *and* redefines what a
    // representation is, in one answer. The certification cannot be
    // applied — there would be nothing to apply it to under the new schema
    // — so the edge takes exactly one unconditional response, which is the
    // only thing that can install a representation under it.
    let (origin, edge) = spawn_pair().await;
    let c = client();

    assert_eq!(
        fetch(&c, &edge, "/vary-cond/s", &variant("blue")).await.2,
        "s:blue:v1"
    );
    assert_eq!(
        fetch(&c, &edge, "/vary-cond/s", &variant("red")).await.2,
        "s:red:v1"
    );
    assert_eq!(entries(&c, &edge).await, 2);
    assert_eq!(origin.state.hits("/vary-cond/s"), 2);

    // From here the origin's `304` — and its `200` — declare a different
    // schema.
    origin.state.program("vary-cond-304:s", "Accept-Language");
    origin.state.program("vary-cond:s", "Accept-Language");

    let (code, reported, body) = fetch(&c, &edge, "/vary-cond/s", &variant("blue")).await;
    assert_eq!(code, 200);
    assert_eq!(
        body, "s:blue:v1",
        "the client still gets its representation"
    );
    assert_eq!(
        origin.state.hits("/vary-cond/s#304"),
        1,
        "the origin did answer 304 — the schema is what made it unusable"
    );
    assert_eq!(
        origin.state.hits("/vary-cond/s"),
        4,
        "two fills, the 304, and exactly one unconditional response — never a loop"
    );
    assert!(
        reported.contains("detail=\"vary-schema-change\""),
        "an operator should be able to see why one request cost two exchanges; \
         got {reported:?}"
    );
    assert!(
        reported.contains("fwd-status=200"),
        "the exchange that produced the body is the one reported; got {reported:?}"
    );
    assert_eq!(
        counter(&status(&c, &edge).await, "origin_requests"),
        4,
        "both exchanges are counted"
    );
    assert_eq!(
        entries(&c, &edge).await,
        1,
        "the new schema's first representation, and nothing from the old one"
    );

    // The family selects on `Accept-Language` now, and the stored
    // representation is the one that arrived carrying none. A request with
    // a wholly different `X-Radis-Test-Variant` therefore *selects* it —
    // which the stored entity-tag reaching the origin proves — rather than
    // vary-missing past it.
    let (_, reported, _) = fetch(&c, &edge, "/vary-cond/s", &variant("green")).await;
    assert!(
        reported.contains("fwd=stale"),
        "X-Radis-Test-Variant stopped participating in selection, so this request \
         selected the stored (immediately stale) representation; got {reported:?}"
    );
    assert!(!reported.contains("fwd=vary-miss"), "got {reported:?}");
    assert_eq!(
        origin
            .state
            .seen_header("/vary-cond/s", "if-none-match")
            .as_deref(),
        Some("\"s-blue-v1\""),
        "and the representation it selected is the one the transition installed"
    );
}

// ---------------------------------------------------------------------------
// Background refresh and stale-if-error, per representation
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_background_refresh_refreshes_the_representation_that_triggered_it() {
    let (origin, edge) = spawn_pair().await;
    let c = client();

    let (_, _, blue) = fetch(&c, &edge, "/vary-swr/r", &variant("blue")).await;
    let (_, _, red) = fetch(&c, &edge, "/vary-swr/r", &variant("red")).await;
    assert_eq!(blue, "r:blue:1");
    assert_eq!(red, "r:red:2");

    origin.state.close_gate("swr:r:blue");
    let (_, reported, served) = fetch(&c, &edge, "/vary-swr/r", &variant("blue")).await;
    assert_eq!(served, blue, "the stale blue copy, served immediately");
    assert!(
        reported.contains("stale-while-revalidate"),
        "got {reported:?}"
    );

    await_hits(&origin, "/vary-swr/r#blue", 2).await;
    assert_eq!(
        origin.state.hits("/vary-swr/r#red"),
        1,
        "refreshing blue must not fetch red"
    );
    assert_eq!(
        origin
            .state
            .seen_header("/vary-swr/r#blue", "x-radis-test-variant")
            .as_deref(),
        Some("blue"),
        "the refresh reproduces the negotiation, or it would store the wrong \
         representation under blue's selector"
    );

    origin.state.open_gate("swr:r:blue");
    let base = edge.base.clone();
    let blue_body = blue.clone();
    eventually("the refreshed blue copy", Duration::from_secs(10), || {
        let c = c.clone();
        let base = base.clone();
        let blue_body = blue_body.clone();
        async move {
            let resp = c
                .get(format!("{base}/vary-swr/r"))
                .header("x-radis-test-variant", "blue")
                .send()
                .await
                .unwrap();
            resp.text().await.unwrap() != blue_body
        }
    })
    .await;

    // Red was never touched by any of it.
    let (_, _, red_again) = fetch(&c, &edge, "/vary-swr/r", &variant("red")).await;
    assert_eq!(red_again, red, "red still holds exactly what it held");
}

#[tokio::test]
async fn a_failing_representation_is_never_answered_with_a_sibling() {
    // `stale-if-error` serves *the* representation the request selected.
    // There is no code path by which a sibling could stand in for it: the
    // stale candidate is whatever the selector-matched lookup returned, and
    // a selector that matches nothing yields no candidate at all.
    let (origin, edge) = spawn_pair().await;
    let c = client();

    let (_, _, blue) = fetch(&c, &edge, "/vary-sie/f", &variant("blue")).await;
    let (_, _, red) = fetch(&c, &edge, "/vary-sie/f", &variant("red")).await;
    assert_eq!(blue, "f:blue:1");
    assert_eq!(red, "f:red:2");

    origin.state.start_failing();

    let (code, reported, served) = fetch(&c, &edge, "/vary-sie/f", &variant("blue")).await;
    assert_eq!(code, 200);
    assert_eq!(served, blue, "blue's own bytes, not red's");
    assert!(
        reported.contains("detail=\"stale-if-error\""),
        "got {reported:?}"
    );

    let (code, _, served) = fetch(&c, &edge, "/vary-sie/f", &variant("red")).await;
    assert_eq!(code, 200);
    assert_eq!(served, red);

    // A representation nobody holds has nothing to fall back on, however
    // many siblings are sitting next to it.
    let (code, reported, body) = fetch(&c, &edge, "/vary-sie/f", &variant("green")).await;
    assert_eq!(
        code, 503,
        "the origin's failure reaches the client rather than a sibling's bytes"
    );
    assert_ne!(body, blue);
    assert_ne!(body, red);
    assert!(reported.contains("fwd=vary-miss"), "got {reported:?}");
}
