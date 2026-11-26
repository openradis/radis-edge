//! End-to-end tests: a real `radis-edge` process in front of a real
//! counting origin, driven over HTTP.
//!
//! Every assertion here is about observable behaviour at the wire — status
//! codes, bodies, `Cache-Status`, and the counters the status endpoint
//! publishes — because that is the surface the delivery profile actually
//! constrains.

mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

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

async fn get(c: &reqwest::Client, edge: &Edge, path: &str) -> reqwest::Response {
    c.get(format!("{}{path}", edge.base))
        .send()
        .await
        .unwrap_or_else(|e| panic!("GET {path} failed: {e}"))
}

async fn body_of(c: &reqwest::Client, edge: &Edge, path: &str) -> String {
    get(c, edge, path).await.text().await.unwrap()
}

async fn get_as(
    c: &reqwest::Client,
    edge: &Edge,
    authority: &str,
    path: &str,
) -> reqwest::Response {
    c.get(format!("{}{path}", edge.base))
        .header("host", authority)
        .send()
        .await
        .unwrap_or_else(|e| panic!("GET {path} as {authority} failed: {e}"))
}

async fn body_as(c: &reqwest::Client, edge: &Edge, authority: &str, path: &str) -> String {
    get_as(c, edge, authority, path).await.text().await.unwrap()
}

/// Owned-argument variant, for use inside `eventually` closures.
async fn body_at(c: reqwest::Client, url: String) -> String {
    c.get(url).send().await.unwrap().text().await.unwrap()
}

#[tokio::test]
async fn miss_then_hit() {
    let (origin, edge) = spawn_pair().await;
    let c = client();

    let first = get(&c, &edge, "/hit").await;
    assert_eq!(first.status(), 200);
    let status_1 = cache_status(&first);
    let body_1 = first.text().await.unwrap();
    assert!(
        status_1.contains("fwd=miss") && !status_1.contains("stored"),
        "streamed miss must not predict later storage, got {status_1:?}"
    );

    let second = get(&c, &edge, "/hit").await;
    let status_2 = cache_status(&second);
    let body_2 = second.text().await.unwrap();

    assert!(
        status_2.starts_with("radis-edge; hit"),
        "second response should be a hit, got {status_2:?}"
    );
    assert!(
        status_2.contains("ttl="),
        "a hit must report its remaining ttl"
    );
    assert_eq!(body_1, body_2, "the hit must replay the stored body");
    assert_eq!(origin.state.hits("/hit"), 1, "only one origin fetch");

    let snapshot = status(&c, &edge).await;
    assert_eq!(counter(&snapshot, "origin_requests"), 1);
    assert_eq!(counter(&snapshot, "cache_hits"), 1);
    assert_eq!(counter(&snapshot, "entries"), 1);
}

#[tokio::test]
async fn a_cached_response_carries_an_age_header() {
    let (_origin, edge) = spawn_pair().await;
    let c = client();

    get(&c, &edge, "/hit").await;
    let hit = get(&c, &edge, "/hit").await;
    assert!(
        hit.headers().contains_key("age"),
        "RFC 9111 §5.1 requires Age on a response served from store"
    );
}

#[tokio::test]
async fn proxy_revalidate_does_not_authorize_shared_reuse() {
    let (origin, edge) = spawn_pair().await;
    let c = client();
    let url = format!("{}/authorized-proxy-revalidate", edge.base);

    let first = c
        .get(&url)
        .header("authorization", "Bearer account-a")
        .send()
        .await
        .unwrap();
    let first_status = cache_status(&first);
    let first_body = first.text().await.unwrap();
    let second = c
        .get(&url)
        .header("authorization", "Bearer account-a")
        .send()
        .await
        .unwrap();
    let second_status = cache_status(&second);
    let second_body = second.text().await.unwrap();

    assert_ne!(
        first_body, second_body,
        "both requests must reach the origin"
    );
    assert_eq!(origin.state.hits("/authorized-proxy-revalidate"), 2);
    assert!(first_status.contains("fwd=miss"), "got {first_status:?}");
    assert!(second_status.contains("fwd=miss"), "got {second_status:?}");
    assert!(
        !first_status.contains("stored") && !second_status.contains("stored"),
        "proxy-revalidate must not opt an authenticated response into shared storage"
    );
}

#[tokio::test]
async fn cdn_cache_control_outranks_cache_control() {
    let (origin, edge) = spawn_pair().await;
    let c = client();

    // `/short` has only Cache-Control: max-age=1.
    let short_1 = body_of(&c, &edge, "/short").await;
    // `/cdn` has Cache-Control: max-age=1 *and* CDN-Cache-Control: max-age=60.
    let cdn_1 = body_of(&c, &edge, "/cdn").await;

    tokio::time::sleep(Duration::from_millis(1600)).await;

    let short_2 = body_of(&c, &edge, "/short").await;
    let cdn_response = get(&c, &edge, "/cdn").await;
    let cdn_status = cache_status(&cdn_response);
    let cdn_2 = cdn_response.text().await.unwrap();

    assert_ne!(
        short_1, short_2,
        "Cache-Control: max-age=1 must have expired"
    );
    assert_eq!(origin.state.hits("/short"), 2);

    assert_eq!(
        cdn_1, cdn_2,
        "CDN-Cache-Control: max-age=60 must still be fresh at the edge"
    );
    assert!(
        cdn_status.starts_with("radis-edge; hit"),
        "got {cdn_status:?}"
    );
    assert_eq!(origin.state.hits("/cdn"), 1);
}

#[tokio::test]
async fn private_and_no_store_are_never_stored() {
    let (origin, edge) = spawn_pair().await;
    let c = client();

    for path in ["/private", "/nostore"] {
        let first = body_of(&c, &edge, path).await;
        let second_resp = get(&c, &edge, path).await;
        let reported = cache_status(&second_resp);
        let second = second_resp.text().await.unwrap();
        assert_ne!(first, second, "{path} must be refetched every time");
        assert!(
            reported.contains("fwd=miss"),
            "{path} should report a forward, got {reported:?}"
        );
    }
    assert!(
        cache_status(&get(&c, &edge, "/private").await).contains("detail=\"private\""),
        "the edge should say why it declined to store"
    );
    assert!(cache_status(&get(&c, &edge, "/nostore").await).contains("detail=\"no-store\""));

    assert_eq!(origin.state.hits("/private"), 3);
    assert_eq!(origin.state.hits("/nostore"), 3);
    assert_eq!(counter(&status(&c, &edge).await, "entries"), 0);
}

#[tokio::test]
async fn piggybacked_group_invalidation_marks_members_stale() {
    let (origin, edge) = spawn_pair().await;
    let c = client();

    let before = body_of(&c, &edge, "/grouped/1").await;
    assert_eq!(before, "article-1-v1");
    assert!(
        cache_status(&get(&c, &edge, "/grouped/1").await).starts_with("radis-edge; hit"),
        "the article should be cached before the edit"
    );
    assert_eq!(origin.state.hits("/grouped"), 1);

    // The edit traverses the edge, so RFC 9875's piggyback binding applies.
    let edit = c
        .post(format!("{}/edit/1", edge.base))
        .send()
        .await
        .unwrap();
    assert_eq!(edit.status(), 200);

    let after = body_of(&c, &edge, "/grouped/1").await;
    assert_eq!(after, "article-1-v2", "the invalidated entry was refetched");
    assert_eq!(origin.state.hits("/grouped"), 2);

    let snapshot = status(&c, &edge).await;
    assert_eq!(
        counter(&snapshot, "invalidations"),
        2,
        "the response named two groups"
    );
}

#[tokio::test]
async fn piggybacked_invalidation_reaches_every_member_of_the_group() {
    let (origin, edge) = spawn_pair().await;
    let c = client();

    // Two articles, both members of "articles:index".
    assert_eq!(body_of(&c, &edge, "/grouped/1").await, "article-1-v1");
    assert_eq!(body_of(&c, &edge, "/grouped/2").await, "article-2-v1");
    assert_eq!(origin.state.hits("/grouped"), 2);

    // Editing article 1 invalidates "article:1" *and* "articles:index",
    // which article 2 also belongs to.
    c.post(format!("{}/edit/1", edge.base))
        .send()
        .await
        .unwrap();

    assert_eq!(body_of(&c, &edge, "/grouped/1").await, "article-1-v2");
    assert_eq!(
        body_of(&c, &edge, "/grouped/2").await,
        "article-2-v1",
        "article 2's content did not change, but it had to be refetched"
    );
    assert_eq!(
        origin.state.hits("/grouped"),
        4,
        "both group members were invalidated"
    );
}

#[tokio::test]
async fn piggybacked_group_invalidation_is_scoped_to_the_request_uri_origin() {
    let (origin, edge) = spawn_pair().await;
    let c = client();
    let first = "first.scope.example";
    let second = "second.scope.example";

    assert_eq!(
        body_as(&c, &edge, first, "/grouped/1").await,
        "article-1-v1"
    );
    assert_eq!(
        body_as(&c, &edge, second, "/grouped/1").await,
        "article-1-v1"
    );
    assert!(cache_status(&get_as(&c, &edge, first, "/grouped/1").await).contains("hit"));
    assert!(cache_status(&get_as(&c, &edge, second, "/grouped/1").await).contains("hit"));
    assert_eq!(origin.state.hits("/grouped"), 2);

    let edited = c
        .post(format!("{}/edit/1", edge.base))
        .header("host", second)
        .send()
        .await
        .unwrap();
    assert_eq!(edited.status(), 200);

    assert_eq!(
        body_as(&c, &edge, second, "/grouped/1").await,
        "article-1-v2",
        "the same authority's member must be invalidated"
    );
    assert_eq!(origin.state.hits("/grouped"), 3);
    assert_eq!(
        body_as(&c, &edge, first, "/grouped/1").await,
        "article-1-v1",
        "the same group string in another URI origin must remain a hit"
    );
    assert_eq!(origin.state.hits("/grouped"), 3);
}

#[tokio::test]
async fn out_of_band_group_invalidation_is_scoped_to_the_named_radis_invalidation_origin_not_the_endpoint_request()
 {
    // This is the two-origin discrimination law spec §5.2.1 exists for.
    // Two URI origins each store "article:2" independently; an out-of-band
    // invalidation names one of them via `RADIS-Invalidation-Origin`, and
    // only that origin's copy may be affected. Before the fix this was
    // scoped by the *endpoint request's own* URI origin instead — which a
    // fan-out relay cannot supply the application's origin through at all
    // (spec §5.2.1's motivating defect) — so this test pins the field-based
    // law, not the request-address-based one it replaced.
    let (origin, edge) = spawn_edge_with_two_oob_origins().await;
    let c = client();
    let first = "first.oob.example";
    let second = "second.oob.example";

    assert_eq!(
        body_as(&c, &edge, first, "/grouped/2").await,
        "article-2-v1"
    );
    assert_eq!(
        body_as(&c, &edge, second, "/grouped/2").await,
        "article-2-v1"
    );
    c.post(format!("http://{}/edit/2", origin.addr))
        .send()
        .await
        .unwrap();

    // The endpoint request itself is addressed with a *third*, unrelated
    // `Host` — the well-known endpoint's own URI origin must play no part
    // in scoping. Only the named field does.
    let accepted = c
        .post(format!("{}/.well-known/radis/invalidate", edge.base))
        .header("host", "the-relay-itself.example")
        .header(
            "authorization",
            format!("Bearer {}", edge.token.clone().unwrap()),
        )
        .header("cache-group-invalidation", "\"article:2\"")
        .header("radis-invalidation-origin", format!("\"http://{second}\""))
        .send()
        .await
        .unwrap();
    assert_eq!(accepted.status(), 204);

    assert_eq!(
        body_as(&c, &edge, second, "/grouped/2").await,
        "article-2-v2",
        "the named origin was invalidated"
    );
    assert_eq!(origin.state.hits("/grouped"), 3);
    assert_eq!(
        body_as(&c, &edge, first, "/grouped/2").await,
        "article-2-v1",
        "the other origin, sharing the same group string, must remain untouched"
    );
    assert_eq!(origin.state.hits("/grouped"), 3);
}

#[tokio::test]
async fn tls_terminator_envelope_preserves_effective_https_origins_end_to_end() {
    // The client-to-front hop is publicly HTTPS; the front-to-edge hop is
    // deliberately plain HTTP and origin-form, with the public authority
    // preserved in Host. `--external-scheme=https` is the trusted bit of
    // deployment state that must survive the TLS termination boundary.
    let origin = spawn_origin().await;
    let first = "a.tls.example";
    let first_explicit_default = "a.tls.example:443";
    let second = "b.tls.example:8443";
    let edge = spawn_edge(
        &origin,
        EdgeOptions {
            external_scheme: Some("https".to_string()),
            invalidate_origins: vec![format!("https://{first}"), format!("https://{second}")],
            ..EdgeOptions::default()
        },
    )
    .await;
    let c = client();

    assert_eq!(
        body_as(&c, &edge, first_explicit_default, "/grouped/7").await,
        "article-7-v1"
    );
    assert_eq!(
        body_as(&c, &edge, second, "/grouped/7").await,
        "article-7-v1"
    );
    assert!(cache_status(&get_as(&c, &edge, first, "/grouped/7").await).contains("hit"));
    assert!(cache_status(&get_as(&c, &edge, second, "/grouped/7").await).contains("hit"));
    assert_eq!(origin.state.hits("/grouped"), 2);

    c.post(format!("http://{}/edit/7", origin.addr))
        .send()
        .await
        .unwrap();
    let accepted = c
        .post(format!("{}/.well-known/radis/invalidate", edge.base))
        .header("host", "relay.control.example")
        .header(
            "authorization",
            format!("Bearer {}", edge.token.as_deref().unwrap()),
        )
        .header("cache-group-invalidation", "\"article:7\"")
        .header("radis-invalidation-origin", format!("\"https://{first}\""))
        .send()
        .await
        .unwrap();
    assert_eq!(accepted.status(), 204);
    assert_eq!(
        body_as(&c, &edge, first, "/grouped/7").await,
        "article-7-v2"
    );
    assert_eq!(
        body_as(&c, &edge, second, "/grouped/7").await,
        "article-7-v1"
    );
    assert_eq!(origin.state.hits("/grouped"), 3);

    // The same origin reconstruction governs RFC 9875 piggyback events.
    let edited = c
        .post(format!("{}/edit/7", edge.base))
        .header("host", second)
        .send()
        .await
        .unwrap();
    assert_eq!(edited.status(), 200);
    assert_eq!(
        body_as(&c, &edge, second, "/grouped/7").await,
        "article-7-v3"
    );
    assert_eq!(
        body_as(&c, &edge, first, "/grouped/7").await,
        "article-7-v2"
    );
    assert_eq!(origin.state.hits("/grouped"), 4);
}

#[tokio::test]
async fn opaque_group_names_do_not_match_a_longer_colon_delimited_prefix() {
    let (origin, edge) = spawn_pair().await;
    let c = client();
    assert_eq!(body_of(&c, &edge, "/grouped/1").await, "article-1-v1");
    assert_eq!(body_of(&c, &edge, "/grouped/10").await, "article-10-v1");
    assert!(cache_status(&get(&c, &edge, "/grouped/10").await).contains("hit"));

    c.post(format!("http://{}/edit/1", origin.addr))
        .send()
        .await
        .unwrap();
    let response = c
        .post(format!("{}/.well-known/radis/invalidate", edge.base))
        .header(
            "authorization",
            format!("Bearer {}", edge.token.as_deref().unwrap()),
        )
        .header("cache-group-invalidation", "\"article:1\"")
        .header(
            "radis-invalidation-origin",
            format!("\"{}\"", edge.origin()),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 204);
    assert_eq!(body_of(&c, &edge, "/grouped/1").await, "article-1-v2");
    assert_eq!(body_of(&c, &edge, "/grouped/10").await, "article-10-v1");
    assert_eq!(origin.state.hits("/grouped"), 3);
}

/// An edge whose `--invalidate-origin` allowlist covers both
/// `first.oob.example` and `second.oob.example`, for the two-origin
/// out-of-band discrimination tests.
async fn spawn_edge_with_two_oob_origins() -> (Origin, Edge) {
    let origin = spawn_origin().await;
    let edge = spawn_edge(
        &origin,
        EdgeOptions {
            invalidate_origins: vec![
                "http://first.oob.example".to_string(),
                "http://second.oob.example".to_string(),
            ],
            ..EdgeOptions::default()
        },
    )
    .await;
    (origin, edge)
}

#[tokio::test]
async fn piggyback_and_uri_invalidation_have_independent_method_and_status_rules() {
    let (origin, edge) = spawn_pair().await;
    let c = client();
    let target = "/method-invalidation/500";

    assert_eq!(body_of(&c, &edge, "/grouped/1").await, "article-1-v1");
    assert_eq!(body_of(&c, &edge, target).await, "method-target");
    assert!(cache_status(&get(&c, &edge, target).await).contains("hit"));
    assert_eq!(origin.state.hits("/method-invalidation"), 1);

    // OPTIONS is safe (RFC 9110 §9.2.1). Even though the test origin emits
    // the header, it is not a piggybacked event.
    let options = c
        .request(reqwest::Method::OPTIONS, format!("{}{target}", edge.base))
        .send()
        .await
        .unwrap();
    assert_eq!(options.status(), 500);
    assert!(cache_status(&get(&c, &edge, "/grouped/1").await).contains("hit"));
    assert_eq!(origin.state.hits("/grouped"), 1);

    // An extension method is unsafe by default, and RFC 9875's group event
    // is meaningful even when the response reports failure.
    let extension = reqwest::Method::from_bytes(b"RADIS-MUTATE").unwrap();
    let failed = c
        .request(extension.clone(), format!("{}{target}", edge.base))
        .send()
        .await
        .unwrap();
    assert_eq!(failed.status(), 500);
    let grouped = get(&c, &edge, "/grouped/1").await;
    assert!(!cache_status(&grouped).contains("hit"));
    assert_eq!(origin.state.hits("/grouped"), 2);

    // RFC 9111's target-URI invalidation is success-gated, separately: the
    // failed extension-method response must not have evicted this GET.
    assert!(cache_status(&get(&c, &edge, target).await).contains("hit"));
    assert_eq!(origin.state.hits("/method-invalidation"), 3);

    let successful_target = "/method-invalidation/200";
    assert_eq!(body_of(&c, &edge, successful_target).await, "method-target");
    let successful = c
        .request(extension, format!("{}{successful_target}", edge.base))
        .send()
        .await
        .unwrap();
    assert_eq!(successful.status(), 200);
    assert!(!cache_status(&get(&c, &edge, successful_target).await).contains("hit"));
}

#[tokio::test]
async fn out_of_band_invalidation_requires_the_right_token() {
    let (origin, edge) = spawn_pair().await;
    let c = client();
    let url = format!("{}/.well-known/radis/invalidate", edge.base);

    assert_eq!(body_of(&c, &edge, "/grouped/7").await, "article-7-v1");

    // The mutation never traverses the edge — this is exactly the case
    // RFC 9875's piggyback binding cannot cover (delivery profile §5).
    c.post(format!("http://{}/edit/7", origin.addr))
        .send()
        .await
        .unwrap();
    assert_eq!(
        body_of(&c, &edge, "/grouped/7").await,
        "article-7-v1",
        "the edge cannot know about an edit it never saw"
    );

    let no_credential = c
        .post(&url)
        .header("cache-group-invalidation", "\"article:7\"")
        .send()
        .await
        .unwrap();
    assert_eq!(no_credential.status(), 401);
    assert!(no_credential.headers().contains_key("www-authenticate"));

    let wrong = c
        .post(&url)
        .header("authorization", "Bearer nope")
        .header("cache-group-invalidation", "\"article:7\"")
        .send()
        .await
        .unwrap();
    assert_eq!(wrong.status(), 401);
    assert_eq!(
        body_of(&c, &edge, "/grouped/7").await,
        "article-7-v1",
        "a rejected invalidation must not take effect"
    );

    let token = edge.token.clone().unwrap();
    let accepted = c
        .post(&url)
        .header("authorization", format!("Bearer {token}"))
        .header("cache-group-invalidation", "\"article:7\"")
        .header(
            "radis-invalidation-origin",
            format!("\"{}\"", edge.origin()),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(accepted.status(), 204, "delivery profile §5.3");

    assert_eq!(
        body_of(&c, &edge, "/grouped/7").await,
        "article-7-v2",
        "the invalidated entry was revalidated against the origin"
    );
    assert_eq!(counter(&status(&c, &edge).await, "invalidations"), 1);
}

#[tokio::test]
async fn two_authorization_field_lines_are_unauthorized_even_when_both_are_correct() {
    // `Authorization` is not list-valued (unlike `Cache-Group-Invalidation`,
    // which repeated field lines are legitimately combined for), so more
    // than one field line is never combined — it is treated as
    // unauthenticated, even when every line carries the identical,
    // otherwise-correct credential: a front proxy that forwarded a
    // different line than the one it authenticated would otherwise create
    // a credential-confusion boundary. Mirrors `radis-sync`'s and
    // `radis-receipt`'s identical
    // `two_identical_authorization_lines_are_unauthorized...` tests.
    let (origin, edge) = spawn_pair().await;
    let c = client();
    let url = format!("{}/.well-known/radis/invalidate", edge.base);
    let token = edge.token.clone().unwrap();

    assert_eq!(body_of(&c, &edge, "/grouped/7").await, "article-7-v1");
    c.post(format!("http://{}/edit/7", origin.addr))
        .send()
        .await
        .unwrap();

    let resp = c
        .post(&url)
        .header("authorization", format!("Bearer {token}"))
        .header("authorization", format!("Bearer {token}"))
        .header("cache-group-invalidation", "\"article:7\"")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 401);
    assert!(resp.headers().contains_key("www-authenticate"));

    assert_eq!(
        body_of(&c, &edge, "/grouped/7").await,
        "article-7-v1",
        "a rejected invalidation must not take effect"
    );
    assert_eq!(origin.state.hits("/.well-known/radis/invalidate"), 0);
    assert_eq!(counter(&status(&c, &edge).await, "invalidations"), 0);
}

// This is the sharper version of the test above: it does not merely combine
// two *correct* lines (which happens to still fail authentication, since
// `"Bearer tok, Bearer tok"` does not equal the configured token either
// way). It proves the specific bug a generic "join repeated lines with
// `", "`" reader has: joining only inserts the separator once the
// accumulator is already non-empty, so an *empty* leading `Authorization`
// line combined with the correct second line reproduces the correct
// credential byte-for-byte, with no separator ever appearing. A combining
// reader would authenticate this request; the single-line discipline must
// not.
#[tokio::test]
async fn an_empty_authorization_line_followed_by_the_correct_one_is_still_unauthorized() {
    let (origin, edge) = spawn_pair().await;
    let c = client();
    let url = format!("{}/.well-known/radis/invalidate", edge.base);
    let token = edge.token.clone().unwrap();

    assert_eq!(body_of(&c, &edge, "/grouped/7").await, "article-7-v1");
    c.post(format!("http://{}/edit/7", origin.addr))
        .send()
        .await
        .unwrap();

    let resp = c
        .post(&url)
        .header("authorization", "")
        .header("authorization", format!("Bearer {token}"))
        .header("cache-group-invalidation", "\"article:7\"")
        .send()
        .await
        .unwrap();
    assert_eq!(
        resp.status(),
        401,
        "two Authorization field lines must never authenticate, even when a naive combination \
         of them would spell exactly the correct credential"
    );
    assert!(resp.headers().contains_key("www-authenticate"));

    assert_eq!(
        body_of(&c, &edge, "/grouped/7").await,
        "article-7-v1",
        "a rejected invalidation must not take effect"
    );
    assert_eq!(origin.state.hits("/.well-known/radis/invalidate"), 0);
    assert_eq!(counter(&status(&c, &edge).await, "invalidations"), 0);
}

#[tokio::test]
async fn out_of_band_endpoint_rejects_malformed_and_misdirected_requests() {
    let (_origin, edge) = spawn_pair().await;
    let c = client();
    let url = format!("{}/.well-known/radis/invalidate", edge.base);
    let token = edge.token.clone().unwrap();

    let missing_header = c
        .post(&url)
        .header("authorization", format!("Bearer {token}"))
        .send()
        .await
        .unwrap();
    assert_eq!(missing_header.status(), 400);

    for malformed in ["article:7", "\"a\",", "", "\"unterminated"] {
        let resp = c
            .post(&url)
            .header("authorization", format!("Bearer {token}"))
            .header("cache-group-invalidation", malformed)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 400, "{malformed:?} must be a 400");
    }

    let wrong_method = c.get(&url).send().await.unwrap();
    assert_eq!(wrong_method.status(), 405);
    assert_eq!(
        wrong_method
            .headers()
            .get("allow")
            .unwrap()
            .to_str()
            .unwrap(),
        "POST"
    );

    // A body is permitted and must be ignored (§5.2).
    let with_body = c
        .post(&url)
        .header("authorization", format!("Bearer {token}"))
        .header("cache-group-invalidation", "\"whatever\"")
        .header(
            "radis-invalidation-origin",
            format!("\"{}\"", edge.origin()),
        )
        .body("this body means nothing")
        .send()
        .await
        .unwrap();
    assert_eq!(with_body.status(), 204);
}

#[tokio::test]
async fn a_missing_radis_invalidation_origin_header_is_a_bad_request_that_touches_nothing() {
    // §5.2.1/§5.3: absent, not a fallback to the request's own origin.
    let (origin, edge) = spawn_pair().await;
    let c = client();
    let url = format!("{}/.well-known/radis/invalidate", edge.base);
    let token = edge.token.clone().unwrap();

    let before = body_of(&c, &edge, "/grouped/9").await;
    assert!(cache_status(&get(&c, &edge, "/grouped/9").await).contains("hit"));

    let resp = c
        .post(&url)
        .header("authorization", format!("Bearer {token}"))
        .header("cache-group-invalidation", "\"article:9\"")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 400);

    assert!(
        cache_status(&get(&c, &edge, "/grouped/9").await).contains("hit"),
        "a rejected invalidation must not take effect"
    );
    assert_eq!(body_of(&c, &edge, "/grouped/9").await, before);
    assert_eq!(origin.state.hits("/.well-known/radis/invalidate"), 0);
    assert_eq!(counter(&status(&c, &edge).await, "invalidations"), 0);
}

#[tokio::test]
async fn a_malformed_radis_invalidation_origin_header_is_a_bad_request_that_touches_nothing() {
    let (origin, edge) = spawn_pair().await;
    let c = client();
    let url = format!("{}/.well-known/radis/invalidate", edge.base);
    let token = edge.token.clone().unwrap();

    let before = body_of(&c, &edge, "/grouped/9").await;
    assert!(cache_status(&get(&c, &edge, "/grouped/9").await).contains("hit"));

    for malformed in [
        "not-a-quoted-string",
        "\"no-scheme-or-authority\"",
        "\"https://has.a/path\"",
        "\"https://a\", \"https://b\"",
    ] {
        let resp = c
            .post(&url)
            .header("authorization", format!("Bearer {token}"))
            .header("cache-group-invalidation", "\"article:9\"")
            .header("radis-invalidation-origin", malformed)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 400, "{malformed:?} must be a 400");
    }

    assert!(
        cache_status(&get(&c, &edge, "/grouped/9").await).contains("hit"),
        "a rejected invalidation must not take effect"
    );
    assert_eq!(body_of(&c, &edge, "/grouped/9").await, before);
    assert_eq!(origin.state.hits("/.well-known/radis/invalidate"), 0);
    assert_eq!(counter(&status(&c, &edge).await, "invalidations"), 0);
}

#[tokio::test]
async fn an_origin_outside_the_allowlist_is_forbidden_and_touches_nothing() {
    // §5.2.2: the caller now names its own scope, so authentication alone
    // is not sufficient — the named origin must also be on the configured
    // allowlist, or nothing may be applied, however well-formed the rest
    // of the request is.
    let (origin, edge) = spawn_pair().await;
    let c = client();
    let url = format!("{}/.well-known/radis/invalidate", edge.base);
    let token = edge.token.clone().unwrap();

    let before = body_of(&c, &edge, "/grouped/9").await;
    assert!(cache_status(&get(&c, &edge, "/grouped/9").await).contains("hit"));

    let resp = c
        .post(&url)
        .header("authorization", format!("Bearer {token}"))
        .header("cache-group-invalidation", "\"article:9\"")
        .header(
            "radis-invalidation-origin",
            "\"https://not-on-the-allowlist.example\"",
        )
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 403);

    assert!(
        cache_status(&get(&c, &edge, "/grouped/9").await).contains("hit"),
        "a forbidden invalidation must not take effect"
    );
    assert_eq!(body_of(&c, &edge, "/grouped/9").await, before);
    assert_eq!(origin.state.hits("/.well-known/radis/invalidate"), 0);
    assert_eq!(counter(&status(&c, &edge).await, "invalidations"), 0);
}

#[tokio::test]
async fn radis_invalidation_origin_is_normalized_before_being_matched() {
    // §5.2.1: "https://Shop.Example:443" and "https://shop.example" name
    // the same origin; "http://shop.example", "https://shop.example:8443"
    // and "https://other.example" do not.
    let origin = spawn_origin().await;
    let edge = spawn_edge(
        &origin,
        EdgeOptions {
            invalidate_origins: vec![
                "https://shop.example".to_string(),
                "https://shop.example:8443".to_string(),
                "https://other.example".to_string(),
            ],
            ..EdgeOptions::default()
        },
    )
    .await;
    let c = client();
    let token = edge.token.clone().unwrap();
    let url = format!("{}/.well-known/radis/invalidate", edge.base);

    // An unnormalized but equivalent spelling of an allowlisted origin is
    // accepted: normalization happens before the allowlist comparison.
    let accepted = c
        .post(&url)
        .header("authorization", format!("Bearer {token}"))
        .header("cache-group-invalidation", "\"g\"")
        .header("radis-invalidation-origin", "\"https://Shop.Example:443\"")
        .send()
        .await
        .unwrap();
    assert_eq!(
        accepted.status(),
        204,
        "https://Shop.Example:443 normalizes to the allowlisted https://shop.example"
    );

    // Distinct scheme, distinct (non-default) port: neither is the
    // allowlisted origin, and neither collapses into it.
    for not_equivalent in ["\"http://shop.example\"", "\"https://shop.example:9443\""] {
        let resp = c
            .post(&url)
            .header("authorization", format!("Bearer {token}"))
            .header("cache-group-invalidation", "\"g\"")
            .header("radis-invalidation-origin", not_equivalent)
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            403,
            "{not_equivalent:?} must not match an allowlist entry it merely resembles"
        );
    }
}

#[tokio::test]
async fn the_invalidation_endpoint_is_absent_without_a_configured_token() {
    // delivery profile §5.4: "an endpoint that cannot yet enforce
    // authentication MUST NOT be exposed at all."
    let origin = spawn_origin().await;
    let edge = spawn_edge(
        &origin,
        EdgeOptions {
            auth_token: None,
            ..EdgeOptions::default()
        },
    )
    .await;
    let c = client();

    let resp = c
        .post(format!("{}/.well-known/radis/invalidate", edge.base))
        .header("authorization", "Bearer anything")
        .header("cache-group-invalidation", "\"g\"")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 404);
    assert_eq!(
        origin.state.hits("/.well-known/radis/invalidate"),
        0,
        "an unexposed endpoint must not fall through to the origin either"
    );
}

#[tokio::test]
async fn the_well_known_paths_are_answered_by_the_edge_not_the_origin() {
    let (origin, edge) = spawn_pair().await;
    let c = client();

    let snapshot = status(&c, &edge).await;
    assert!(snapshot.starts_with("{\"origin_requests\":"));
    for name in [
        "origin_requests",
        "cache_hits",
        "collapsed",
        "stale_served",
        "entries",
        "invalidations",
    ] {
        assert!(snapshot.contains(&format!("\"{name}\":")), "{name} missing");
    }
    assert_eq!(
        snapshot,
        "{\"origin_requests\":0,\"cache_hits\":0,\"collapsed\":0,\
         \"stale_served\":0,\"entries\":0,\"invalidations\":0}",
        "the status document shape is a contract with the demo tooling"
    );

    c.post(format!("{}/.well-known/radis/invalidate", edge.base))
        .header(
            "authorization",
            format!("Bearer {}", edge.token.clone().unwrap()),
        )
        .header("cache-group-invalidation", "\"g\"")
        .send()
        .await
        .unwrap();

    assert_eq!(origin.state.hits("/.well-known/radis/status"), 0);
    assert_eq!(origin.state.hits("/.well-known/radis/invalidate"), 0);
    assert_eq!(counter(&status(&c, &edge).await, "origin_requests"), 0);
}

#[tokio::test]
async fn stale_while_revalidate_serves_stale_then_refreshes() {
    let (origin, edge) = spawn_pair().await;
    let c = client();

    let fresh = body_of(&c, &edge, "/swr").await;
    tokio::time::sleep(Duration::from_millis(1600)).await;

    // The replacement must remain fresh while we observe it. A one-second
    // lifetime can be exhausted by Date truncation plus response delay.
    origin.state.program(
        "swr-cache-control",
        "public, max-age=300, stale-while-revalidate=300",
    );

    // Still inside the stale-while-revalidate window: the client is served
    // immediately from store, and the refresh happens behind it.
    let stale_resp = get(&c, &edge, "/swr").await;
    let reported = cache_status(&stale_resp);
    let stale = stale_resp.text().await.unwrap();
    assert_eq!(stale, fresh, "the stale copy is served as-is");
    assert!(
        reported.contains("detail=\"stale-while-revalidate\""),
        "got {reported:?}"
    );
    assert!(
        reported.contains("ttl=-"),
        "a stale hit reports a negative ttl"
    );

    let url = format!("{}/swr", edge.base);
    eventually(
        "the background refresh to land",
        Duration::from_secs(10),
        || {
            let c = c.clone();
            let url = url.clone();
            let stale = stale.clone();
            async move { body_at(c, url).await != stale }
        },
    )
    .await;

    assert_eq!(
        origin.state.hits("/swr"),
        2,
        "exactly one background refresh, not one per request"
    );
    // At least one stale serve; polling for the refresh may legitimately be
    // answered from the stale copy more than once before it lands.
    assert!(counter(&status(&c, &edge).await, "stale_served") >= 1);
}

#[tokio::test]
async fn only_one_background_revalidation_is_triggered_for_a_burst() {
    let (origin, edge) = spawn_pair().await;
    let c = client();

    origin.state.program(
        "swr-cache-control",
        "public, max-age=0, stale-while-revalidate=300",
    );
    let first = body_of(&c, &edge, "/swr").await;
    origin.state.close_gate("swr");
    // Hold the refresh until every stale response has arrived. Its result
    // then stays fresh throughout this test, even on a slow CI host.
    origin
        .state
        .program("swr-cache-control", "public, max-age=600");

    // Twenty simultaneous stale hits must produce one refresh.
    let mut tasks = Vec::new();
    for _ in 0..20 {
        let c = c.clone();
        let base = edge.base.clone();
        tasks.push(tokio::spawn(async move {
            let response = c.get(format!("{base}/swr")).send().await.unwrap();
            assert_eq!(response.status(), 200);
            response.text().await.unwrap()
        }));
    }
    for t in tasks {
        assert_eq!(t.await.unwrap(), first);
    }

    let origin_state = origin.state.clone();
    eventually(
        "the refresh to reach the gate",
        Duration::from_secs(10),
        || {
            let origin_state = origin_state.clone();
            async move { origin_state.hits("/swr") >= 2 }
        },
    )
    .await;
    assert_eq!(origin.state.hits("/swr"), 2);
    origin.state.open_gate("swr");
    eventually("the refresh to be stored", Duration::from_secs(10), || {
        let c = c.clone();
        let url = format!("{}/swr", edge.base);
        let first = first.clone();
        async move { body_at(c, url).await != first }
    })
    .await;
    assert_eq!(
        origin.state.hits("/swr"),
        2,
        "one initial fetch plus exactly one refresh"
    );
}

/// A response-size limit is an admission rule for a successful replacement,
/// not grounds for deleting the stale representation when a background
/// origin request fails. Exercise both a server error and an ordinary
/// non-success response: neither is allowed to turn a stale hit into a miss.
#[tokio::test]
async fn oversized_non_200_background_refreshes_leave_stale_unchanged() {
    let origin = spawn_origin().await;
    let edge = spawn_edge(
        &origin,
        EdgeOptions {
            max_body_bytes: 1024,
            ..EdgeOptions::default()
        },
    )
    .await;
    let c = client();

    for code in [503, 404] {
        let path = format!("/swr-large-failure/{code}");
        let retained = format!("retained-{code}");
        assert_eq!(body_of(&c, &edge, &path).await, retained);

        origin
            .state
            .close_gate(&format!("swr-large-failure:{code}"));
        let stale = get(&c, &edge, &path).await;
        assert_eq!(stale.status(), 200);
        assert!(cache_status(&stale).contains("stale-while-revalidate"));
        assert_eq!(stale.text().await.unwrap(), retained);

        let route = path.clone();
        let origin_state = origin.state.clone();
        eventually(
            "the oversized failing refresh to reach the origin",
            Duration::from_secs(10),
            || {
                let origin_state = origin_state.clone();
                let route = route.clone();
                async move { origin_state.hits(&route) == 2 }
            },
        )
        .await;
        origin.state.open_gate(&format!("swr-large-failure:{code}"));

        // Once that flight finishes, another stale request can create a new
        // refresh. Seeing request #3 therefore proves the oversized response
        // was fully classified before the final assertion below.
        let route = path.clone();
        let origin_state = origin.state.clone();
        let c_for_poll = c.clone();
        let edge_base = edge.base.clone();
        eventually(
            "the completed refresh to release its single-flight slot",
            Duration::from_secs(10),
            || {
                let origin_state = origin_state.clone();
                let route = route.clone();
                let c = c_for_poll.clone();
                let url = format!("{edge_base}{path}");
                async move {
                    let _ = c.get(url).send().await.unwrap().bytes().await.unwrap();
                    origin_state.hits(&route) >= 3
                }
            },
        )
        .await;

        let still_stale = get(&c, &edge, &path).await;
        assert_eq!(
            still_stale.status(),
            200,
            "an oversized {code} refresh must not evict the stored response"
        );
        assert!(cache_status(&still_stale).contains("stale-while-revalidate"));
        assert_eq!(still_stale.text().await.unwrap(), retained);
    }
}

#[tokio::test]
async fn stale_if_error_serves_the_stored_copy_when_the_origin_fails() {
    let (origin, edge) = spawn_pair().await;
    let c = client();

    let stored = body_of(&c, &edge, "/sie").await;
    tokio::time::sleep(Duration::from_millis(1600)).await;
    origin.state.start_failing();

    let resp = get(&c, &edge, "/sie").await;
    let reported = cache_status(&resp);
    assert_eq!(
        resp.status(),
        200,
        "the client must not see the origin's 503"
    );
    assert_eq!(resp.text().await.unwrap(), stored);
    assert!(
        reported.contains("detail=\"stale-if-error\""),
        "got {reported:?}"
    );

    assert_eq!(counter(&status(&c, &edge).await, "stale_served"), 1);
}

#[tokio::test]
async fn stale_if_error_covers_an_unreachable_origin() {
    let (origin, edge) = spawn_pair().await;
    let c = client();

    let stored = body_of(&c, &edge, "/sie").await;
    tokio::time::sleep(Duration::from_millis(1600)).await;

    // Not a 5xx this time: the origin is simply gone, so the edge fails at
    // connect. Both routes end in the same `stale-if-error` decision.
    origin.shutdown().await;

    let resp = get(&c, &edge, "/sie").await;
    let reported = cache_status(&resp);
    assert_eq!(
        resp.status(),
        200,
        "a connect failure must not reach the client"
    );
    assert_eq!(resp.text().await.unwrap(), stored);
    assert!(
        reported.contains("detail=\"stale-if-error\""),
        "got {reported:?}"
    );
    assert_eq!(counter(&status(&c, &edge).await, "stale_served"), 1);
}

/// Accept an out-of-band invalidation for `group`, asserting the `204`.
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

#[tokio::test]
async fn an_invalidation_during_a_cold_fill_is_not_undone_by_the_fill() {
    // The race the fence exists for: nothing is stored yet when the
    // invalidation arrives, so there is nothing for it to mark — and the
    // fetch already in flight is carrying pre-invalidation content.
    let (origin, edge) = spawn_pair().await;
    let c = client();
    origin.state.close_gate("race");

    let url = format!("{}/gated/race", edge.base);
    let filling = tokio::spawn({
        let c = c.clone();
        let url = url.clone();
        async move { c.get(url).send().await.unwrap().text().await.unwrap() }
    });

    // Deterministic ordering, no sleeps: the origin has been entered, so
    // the edge's fetch has provably begun and provably cannot have
    // finished — the handler is parked on the gate.
    let origin_state = origin.state.clone();
    eventually(
        "the cold fill to reach the origin",
        Duration::from_secs(10),
        || {
            let origin_state = origin_state.clone();
            async move { origin_state.hits("/gated/race") == 1 }
        },
    )
    .await;
    assert_eq!(
        counter(&status(&c, &edge).await, "entries"),
        0,
        "the fill cannot have stored anything yet"
    );

    invalidate(&c, &edge, "g:race").await;

    origin.state.open_gate("race");
    let filled = filling.await.unwrap();

    eventually("the fill to be committed", Duration::from_secs(10), || {
        let c = c.clone();
        let edge_base = edge.base.clone();
        async move {
            let json = c
                .get(format!("{edge_base}/.well-known/radis/status"))
                .send()
                .await
                .unwrap()
                .text()
                .await
                .unwrap();
            counter(&json, "entries") == 1
        }
    })
    .await;

    // The invalidation was accepted before that response was stored, so it
    // must not be servable — not as a hit, not at all.
    let next = get(&c, &edge, "/gated/race").await;
    let reported = cache_status(&next);
    let body = next.text().await.unwrap();
    assert!(
        reported.contains("fwd=miss"),
        "the fenced fill must be refetched, not served; got {reported:?}"
    );
    assert!(!reported.contains("hit"), "got {reported:?}");
    assert_ne!(body, filled, "the pre-invalidation body must not come back");
    assert_eq!(origin.state.hits("/gated/race"), 2);
}

#[tokio::test]
async fn another_uri_origins_invalidation_cannot_fence_an_inflight_fill() {
    let first = "first.inflight.example";
    let second = "second.inflight.example";
    let origin = spawn_origin().await;
    let edge = spawn_edge(
        &origin,
        EdgeOptions {
            invalidate_origins: vec![format!("http://{first}"), format!("http://{second}")],
            ..EdgeOptions::default()
        },
    )
    .await;
    let c = client();
    origin.state.close_gate("origin-scope");

    let filling = tokio::spawn({
        let c = c.clone();
        let url = format!("{}/gated/origin-scope", edge.base);
        async move {
            c.get(url)
                .header("host", first)
                .send()
                .await
                .unwrap()
                .text()
                .await
                .unwrap()
        }
    });

    let origin_state = origin.state.clone();
    eventually(
        "the first-origin cold fill to enter the origin",
        Duration::from_secs(10),
        || {
            let origin_state = origin_state.clone();
            async move { origin_state.hits("/gated/origin-scope") == 1 }
        },
    )
    .await;

    let accepted = c
        .post(format!("{}/.well-known/radis/invalidate", edge.base))
        .header(
            "authorization",
            format!("Bearer {}", edge.token.clone().unwrap()),
        )
        .header("cache-group-invalidation", "\"g:origin-scope\"")
        .header("radis-invalidation-origin", format!("\"http://{second}\""))
        .send()
        .await
        .unwrap();
    assert_eq!(accepted.status(), 204);

    origin.state.open_gate("origin-scope");
    let filled = filling.await.unwrap();
    let replay = get_as(&c, &edge, first, "/gated/origin-scope").await;
    assert!(
        cache_status(&replay).starts_with("radis-edge; hit"),
        "an event in the second URI origin must not fence first-origin work"
    );
    assert_eq!(replay.text().await.unwrap(), filled);
    assert_eq!(origin.state.hits("/gated/origin-scope"), 1);
}

#[tokio::test]
async fn an_invalidation_during_a_background_refresh_is_not_undone_by_it() {
    let (origin, edge) = spawn_pair().await;
    let c = client();

    // Stored immediately-stale with a wide `stale-while-revalidate` window.
    let first = body_of(&c, &edge, "/gated-swr/race").await;
    assert_eq!(origin.state.hits("/gated-swr/race"), 1);

    // From here the origin blocks, so the background refresh the next
    // request triggers is held open for as long as this test wants.
    origin.state.close_gate("race");
    let stale = get(&c, &edge, "/gated-swr/race").await;
    assert!(
        cache_status(&stale).contains("stale-while-revalidate"),
        "got {:?}",
        cache_status(&stale)
    );
    assert_eq!(stale.text().await.unwrap(), first);

    let origin_state = origin.state.clone();
    eventually(
        "the background refresh to reach the origin",
        Duration::from_secs(10),
        || {
            let origin_state = origin_state.clone();
            async move { origin_state.hits("/gated-swr/race") == 2 }
        },
    )
    .await;

    invalidate(&c, &edge, "g:race").await;
    origin.state.open_gate("race");

    // The refreshed body was fetched before the invalidation, so it may
    // never be served. The next request that cannot be answered from store
    // refetches — and *that* is what the client eventually sees.
    let url = format!("{}/gated-swr/race", edge.base);
    eventually(
        "the fenced refresh to be replaced by a real refetch",
        Duration::from_secs(10),
        || {
            let c = c.clone();
            let url = url.clone();
            let first = first.clone();
            async move { body_at(c, url).await != first }
        },
    )
    .await;

    assert_eq!(
        origin.state.hits("/gated-swr/race"),
        3,
        "one fill, one fenced background refresh, one honest refetch"
    );
    let served = body_of(&c, &edge, "/gated-swr/race").await;
    assert_eq!(
        served, "race-3",
        "the client is served the refetch, never the fenced refresh (race-2)"
    );
}

#[tokio::test]
async fn an_invalidation_during_a_conditional_refresh_discards_the_304() {
    let (origin, edge) = spawn_pair().await;
    let c = client();

    assert_eq!(
        body_of(&c, &edge, "/gated-304/cond").await,
        "conditional-body"
    );
    origin.state.close_gate("cond");

    // Stale-but-servable, so this triggers the conditional background
    // refresh; the origin will answer `304`, from behind the gate.
    let stale = get(&c, &edge, "/gated-304/cond").await;
    assert!(cache_status(&stale).contains("stale-while-revalidate"));

    let origin_state = origin.state.clone();
    eventually(
        "the conditional refresh to reach the origin",
        Duration::from_secs(10),
        || {
            let origin_state = origin_state.clone();
            async move { origin_state.hits("/gated-304/cond") == 2 }
        },
    )
    .await;

    invalidate(&c, &edge, "g:cond").await;
    origin.state.open_gate("cond");

    // A `304` that was asked for before the invalidation cannot certify the
    // entry, so a request still has to reach the origin. Had the `304` been
    // applied it would have installed its own `max-age=600` and every
    // request from here on would have been answered from store — which is
    // exactly what this loop would then fail to observe: it is the
    // assertion, not the setup.
    let base = edge.base.clone();
    eventually(
        "the discarded 304 to force a real origin exchange",
        Duration::from_secs(10),
        || {
            let c = c.clone();
            let base = base.clone();
            let origin_state = origin_state.clone();
            async move {
                if origin_state.hits("/gated-304/cond") >= 3 {
                    return true;
                }
                let _ = c.get(format!("{base}/gated-304/cond")).send().await;
                origin_state.hits("/gated-304/cond") >= 3
            }
        },
    )
    .await;
    assert_eq!(
        origin.state.hits("/gated-304/cond"),
        3,
        "one fill, one fenced refresh, and one exchange the fence forced"
    );

    // That third exchange is a *foreground* conditional request, and it
    // began after the invalidation — so unlike the fenced one, its `304` is
    // entitled to certify the retained bytes, and the entry is servable
    // again on the terms the origin just gave it.
    let settled = get(&c, &edge, "/gated-304/cond").await;
    let reported = cache_status(&settled);
    assert!(
        reported.starts_with("radis-edge; hit"),
        "a validation begun after the invalidation restores the entry; got {reported:?}"
    );
    assert_eq!(settled.text().await.unwrap(), "conditional-body");
    assert_eq!(
        origin.state.hits("/gated-304/cond"),
        3,
        "and nothing further was asked of the origin"
    );
}

#[tokio::test]
async fn an_invalidated_entry_is_never_served_even_under_stale_if_error() {
    // Strict invalidation (RFC 9111 §4.4): an invalidated stored response
    // must be validated before any subsequent use. `stale-if-error` covers
    // *staleness*, not "the origin told us this is wrong".
    let (origin, edge) = spawn_pair().await;
    let c = client();

    let stored = body_of(&c, &edge, "/sie").await;
    assert!(!stored.is_empty());
    invalidate(&c, &edge, "g:sie").await;
    origin.state.start_failing();

    let resp = get(&c, &edge, "/sie").await;
    assert_eq!(
        resp.status(),
        503,
        "the origin's own error reaches the client; the invalidated copy does not"
    );
    assert_ne!(resp.text().await.unwrap(), stored);
    assert_eq!(
        counter(&status(&c, &edge).await, "stale_served"),
        0,
        "nothing was served stale"
    );
}

#[tokio::test]
async fn an_invalidated_entry_and_an_unreachable_origin_fail_closed_with_502() {
    let (origin, edge) = spawn_pair().await;
    let c = client();

    body_of(&c, &edge, "/sie").await;
    invalidate(&c, &edge, "g:sie").await;
    origin.shutdown().await;

    let resp = get(&c, &edge, "/sie").await;
    let reported = cache_status(&resp);
    assert_eq!(
        resp.status(),
        502,
        "invalidated plus no origin fails closed rather than resurrecting content"
    );
    assert!(
        reported.contains("detail=\"invalidated\""),
        "the 502 should say why the bytes it holds were not served; got {reported:?}"
    );
    assert_eq!(counter(&status(&c, &edge).await, "stale_served"), 0);
}

#[tokio::test]
async fn a_targeted_field_governs_the_whole_policy_on_the_wire() {
    // RFC 9213 §3.1: `Cache-Control: no-store` beside a valid
    // `CDN-Cache-Control` means "this CDN may store it; nobody else may".
    let (origin, edge) = spawn_pair().await;
    let c = client();

    let first = get(&c, &edge, "/targeted").await;
    let reported = cache_status(&first);
    let body = first.text().await.unwrap();
    assert!(
        reported.contains("fwd=miss") && !reported.contains("stored"),
        "storage is established by the next read, not predicted in streamed headers: {reported:?}"
    );

    let second = get(&c, &edge, "/targeted").await;
    assert!(
        cache_status(&second).starts_with("radis-edge; hit"),
        "got {:?}",
        cache_status(&second)
    );
    assert_eq!(second.text().await.unwrap(), body);
    assert_eq!(origin.state.hits("/targeted"), 1);

    // And the downstream `Cache-Control: no-store` is passed through
    // untouched, so every cache that is *not* this one still obeys it.
    let third = get(&c, &edge, "/targeted").await;
    assert_eq!(
        third
            .headers()
            .get("cache-control")
            .unwrap()
            .to_str()
            .unwrap(),
        "no-store"
    );
}

#[tokio::test]
async fn concurrent_cold_requests_collapse_into_one_origin_fetch() {
    let (origin, edge) = spawn_pair().await;
    let c = client();

    const CONCURRENCY: usize = 150;
    let barrier = Arc::new(tokio::sync::Barrier::new(CONCURRENCY));
    let mismatches = Arc::new(AtomicU64::new(0));
    let mut tasks = Vec::with_capacity(CONCURRENCY);

    for _ in 0..CONCURRENCY {
        let c = c.clone();
        let base = edge.base.clone();
        let barrier = Arc::clone(&barrier);
        let mismatches = Arc::clone(&mismatches);
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            let resp = c.get(format!("{base}/slow")).send().await.unwrap();
            let status = resp.status();
            let reported = cache_status(&resp);
            let body = resp.text().await.unwrap();
            if body != "slow-1" {
                mismatches.fetch_add(1, Ordering::Relaxed);
            }
            (status, reported)
        }));
    }

    let mut collapsed = 0u64;
    let mut plain_hits = 0u64;
    let mut leaders = 0u64;
    for t in tasks {
        let (status, reported) = t.await.unwrap();
        assert_eq!(status, 200);
        if reported.contains("collapsed") {
            collapsed += 1;
        } else if reported.contains("hit") {
            plain_hits += 1;
        } else {
            leaders += 1;
        }
    }

    assert_eq!(
        mismatches.load(Ordering::Relaxed),
        0,
        "every client got the same body"
    );
    assert_eq!(
        origin.state.hits("/slow"),
        1,
        "150 concurrent cold requests must produce one origin fetch"
    );
    assert_eq!(
        leaders, 1,
        "exactly one request forwarded on its own behalf"
    );

    let snapshot = status(&c, &edge).await;
    assert_eq!(counter(&snapshot, "origin_requests"), 1);
    assert_eq!(
        counter(&snapshot, "cache_hits"),
        CONCURRENCY as u64 - 1,
        "everyone but the leader was answered from store"
    );
    // A request that happened to arrive after the leader had already stored
    // would be a plain hit rather than a collapsed one; the counter and the
    // headers must agree either way.
    assert_eq!(counter(&snapshot, "collapsed"), collapsed);
    assert_eq!(collapsed + plain_hits, CONCURRENCY as u64 - 1);
    assert!(
        collapsed >= 1,
        "the whole point is that requests were collapsed, saw {collapsed}"
    );
}

#[tokio::test]
async fn a_no_cache_request_racing_an_active_collapse_gets_its_own_origin_exchange() {
    let (origin, edge) = spawn_pair().await;
    let c = client();
    origin.state.close_gate("mixed-collapse");

    let leader = tokio::spawn({
        let c = c.clone();
        let base = edge.base.clone();
        async move {
            c.get(format!("{base}/gated/mixed-collapse"))
                .send()
                .await
                .unwrap()
        }
    });
    let origin_state = origin.state.clone();
    eventually(
        "the ordinary leader to enter the origin",
        Duration::from_secs(10),
        || {
            let origin_state = origin_state.clone();
            async move { origin_state.hits("/gated/mixed-collapse") == 1 }
        },
    )
    .await;

    const WAITERS: usize = 24;
    let mut ordinary = Vec::with_capacity(WAITERS);
    for _ in 0..WAITERS {
        ordinary.push(tokio::spawn({
            let c = c.clone();
            let base = edge.base.clone();
            async move {
                c.get(format!("{base}/gated/mixed-collapse"))
                    .send()
                    .await
                    .unwrap()
            }
        }));
    }
    let excluded = tokio::spawn({
        let c = c.clone();
        let base = edge.base.clone();
        async move {
            c.get(format!("{base}/gated/mixed-collapse"))
                .header("cache-control", "no-cache")
                .send()
                .await
                .unwrap()
        }
    });

    let origin_state = origin.state.clone();
    eventually(
        "the excluded request to enter the origin independently",
        Duration::from_secs(10),
        || {
            let origin_state = origin_state.clone();
            async move { origin_state.hits("/gated/mixed-collapse") == 2 }
        },
    )
    .await;
    assert_eq!(
        origin.state.hits("/gated/mixed-collapse"),
        2,
        "ordinary waiters collapse behind one leader while no-cache forwards independently"
    );

    origin.state.open_gate("mixed-collapse");
    let leader_body = leader.await.unwrap().text().await.unwrap();
    let excluded = excluded.await.unwrap();
    assert!(
        cache_status(&excluded).contains("fwd=request"),
        "the excluded request must report its own forward"
    );
    let excluded_body = excluded.text().await.unwrap();
    assert_ne!(excluded_body, leader_body);

    // Deliberately NOT `== leader_body`. A woken follower re-runs the
    // lookup rather than holding a reference to the leader's bytes -- see
    // the "stale news" comment at the top of `lookup_or_collapse`. This
    // test puts a *second* concurrent forward for the same key on the wire
    // by construction, so whichever of the two origin responses reaches the
    // store last is the one a late follower serves. Both are fresh, valid
    // responses for this key obtained in the same instant, so serving
    // either is correct; pinning this to the leader's body asserts a
    // property the collapser explicitly disclaims and fails ~13% of runs.
    // What must hold is that no follower invents a *third* exchange.
    let mut collapsed = 0;
    for waiter in ordinary {
        let response = waiter.await.unwrap();
        if cache_status(&response).contains("collapsed") {
            collapsed += 1;
        }
        let body = response.text().await.unwrap();
        assert!(
            body == leader_body || body == excluded_body,
            "an ordinary waiter served {body:?}, which came from neither \
             of the two origin exchanges this test permits"
        );
    }
    assert!(
        collapsed > 0,
        "the ordinary side of the race must really collapse"
    );
    assert_eq!(origin.state.hits("/gated/mixed-collapse"), 2);
}

#[tokio::test]
async fn a_response_larger_than_the_cap_streams_through_uncached() {
    let origin = spawn_origin().await;
    let edge = spawn_edge(
        &origin,
        EdgeOptions {
            max_body_bytes: 1024,
            ..EdgeOptions::default()
        },
    )
    .await;
    let c = client();

    let first = get(&c, &edge, "/big").await;
    let reported = cache_status(&first);
    assert_eq!(first.status(), 200);
    assert_eq!(first.text().await.unwrap().len(), 64 * 1024, "body intact");
    assert!(
        reported.contains("detail=\"too-large\""),
        "got {reported:?}"
    );
    assert!(!reported.contains("stored"));

    get(&c, &edge, "/big").await;
    assert_eq!(
        origin.state.hits("/big"),
        2,
        "never stored, always forwarded"
    );
    assert_eq!(counter(&status(&c, &edge).await, "entries"), 0);
}

#[tokio::test]
async fn eviction_bounds_the_store() {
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

    for id in 1..=6u64 {
        body_of(&c, &edge, &format!("/grouped/{id}")).await;
    }
    assert_eq!(
        counter(&status(&c, &edge).await, "entries"),
        3,
        "--max-entries is a hard bound"
    );
}

#[tokio::test]
async fn the_byte_budget_bounds_the_store_below_the_entry_count() {
    // `--max-entries` is not a memory envelope: it would happily hold 100
    // of these. The byte budget is what actually bounds what the process
    // owns, and it evicts through the same LRU operation.
    let origin = spawn_origin().await;
    let edge = spawn_edge(
        &origin,
        EdgeOptions {
            max_entries: 100,
            // Room for a handful of the ~20-byte `/grouped` bodies once
            // each one's headers, key, group names and structure are
            // charged too — but nowhere near 40 of them.
            max_cache_bytes: Some(8 * 1024),
            ..EdgeOptions::default()
        },
    )
    .await;
    let c = client();

    for id in 1..=40u64 {
        body_of(&c, &edge, &format!("/grouped/{id}")).await;
    }
    let entries = counter(&status(&c, &edge).await, "entries");
    assert!(
        entries > 0 && entries < 40,
        "--max-cache-bytes must bind before --max-entries does; entries={entries}"
    );

    // Bounded, and *stably* bounded: another full round of distinct keys
    // does not raise the ceiling.
    for id in 41..=80u64 {
        body_of(&c, &edge, &format!("/grouped/{id}")).await;
    }
    let after = counter(&status(&c, &edge).await, "entries");
    assert!(
        after <= entries + 1,
        "a second churn round moved the bound: {entries} -> {after}"
    );

    // The most recent key is still there: eviction was least-recently-used,
    // not arbitrary.
    let hit = get(&c, &edge, "/grouped/80").await;
    assert!(
        cache_status(&hit).starts_with("radis-edge; hit"),
        "got {:?}",
        cache_status(&hit)
    );
}

#[tokio::test]
async fn a_response_larger_than_the_whole_budget_is_served_but_never_stored() {
    // `--max-body-bytes` would allow this 64 KiB body; the total budget
    // will not, and the honest answer is the same word either way.
    let origin = spawn_origin().await;
    let edge = spawn_edge(
        &origin,
        EdgeOptions {
            max_body_bytes: 1024 * 1024,
            max_cache_bytes: Some(4 * 1024),
            ..EdgeOptions::default()
        },
    )
    .await;
    let c = client();

    let first = get(&c, &edge, "/big").await;
    assert_eq!(first.status(), 200);
    let reported = cache_status(&first);
    assert_eq!(first.text().await.unwrap().len(), 64 * 1024, "body intact");
    assert!(
        reported.contains("detail=\"too-large\""),
        "the client is told why: got {reported:?}"
    );
    assert!(!reported.contains("stored"), "got {reported:?}");

    get(&c, &edge, "/big").await;
    assert_eq!(
        origin.state.hits("/big"),
        2,
        "never stored, always forwarded"
    );
    assert_eq!(counter(&status(&c, &edge).await, "entries"), 0);

    // And it did not empty the cache on its way to not fitting.
    body_of(&c, &edge, "/grouped/1").await;
    get(&c, &edge, "/big").await;
    assert_eq!(
        counter(&status(&c, &edge).await, "entries"),
        1,
        "an over-budget response evicts nothing"
    );
}

#[tokio::test]
async fn a_request_that_forbids_reuse_is_always_forwarded() {
    let (origin, edge) = spawn_pair().await;
    let c = client();

    body_of(&c, &edge, "/hit").await;

    let bypass = c
        .get(format!("{}/hit", edge.base))
        .header("cache-control", "no-cache")
        .send()
        .await
        .unwrap();
    let reported = cache_status(&bypass);
    assert!(reported.contains("fwd=request"), "got {reported:?}");
    assert_eq!(origin.state.hits("/hit"), 2);
}

#[tokio::test]
async fn a_head_request_is_served_from_its_own_stored_entry() {
    let (origin, edge) = spawn_pair().await;
    let c = client();

    let first = c.head(format!("{}/hit", edge.base)).send().await.unwrap();
    assert_eq!(first.status(), 200);
    assert!(first.text().await.unwrap().is_empty());

    let second = c.head(format!("{}/hit", edge.base)).send().await.unwrap();
    assert!(
        cache_status(&second).starts_with("radis-edge; hit"),
        "got {:?}",
        cache_status(&second)
    );
    assert_eq!(origin.state.hits("/hit"), 1);

    // A stored HEAD must never satisfy a GET.
    let get_resp = get(&c, &edge, "/hit").await;
    assert!(!get_resp.text().await.unwrap().is_empty());
    assert_eq!(origin.state.hits("/hit"), 2);
}

#[tokio::test]
async fn an_unauthenticated_invalidation_is_rejected_before_its_body_arrives() {
    // Authentication is decidable from the header block. Waiting for an
    // untrusted request body before answering would let a client occupy an
    // edge connection indefinitely by advertising a body and never sending
    // it. A rejected request closes its connection, so the unread bytes
    // cannot be mistaken for another request on a persistent connection.
    let (_origin, edge) = spawn_pair().await;
    let authority = edge.base.strip_prefix("http://").unwrap();
    let mut stream = TcpStream::connect(authority).await.unwrap();
    let request = format!(
        "POST /.well-known/radis/invalidate HTTP/1.1\r\n\
         Host: {authority}\r\n\
         Content-Length: 1000000\r\n\
         Cache-Group-Invalidation: \"article:7\"\r\n\
         RADIS-Invalidation-Origin: \"{}\"\r\n\
         \r\n",
        edge.origin()
    );
    stream.write_all(request.as_bytes()).await.unwrap();

    let mut response = [0_u8; 1024];
    let read = tokio::time::timeout(Duration::from_millis(750), stream.read(&mut response))
        .await
        .expect("the edge waited for an unauthenticated request body before rejecting it")
        .unwrap();
    let head = String::from_utf8_lossy(&response[..read]);
    assert!(
        head.starts_with("HTTP/1.1 401"),
        "expected an immediate 401 response, got {head:?}"
    );
    assert!(
        head.to_ascii_lowercase()
            .contains("\r\nconnection: close\r\n"),
        "a connection with an unread request body must not be reused: {head:?}"
    );
}

#[tokio::test]
async fn an_authenticated_invalidation_does_not_wait_for_its_ignored_body() {
    // §5.2 assigns no meaning to a body. Once the authenticated header
    // block is complete, a sender that withholds an advertised body must
    // not be able to delay the invalidation itself. The response closes
    // this connection because its body remains unread.
    let (_origin, edge) = spawn_pair().await;
    let authority = edge.base.strip_prefix("http://").unwrap();
    let token = edge.token.as_deref().unwrap();
    let mut stream = TcpStream::connect(authority).await.unwrap();
    let request = format!(
        "POST /.well-known/radis/invalidate HTTP/1.1\r\n\
         Host: {authority}\r\n\
         Authorization: Bearer {token}\r\n\
         Content-Length: 1000000\r\n\
         Cache-Group-Invalidation: \"article:7\"\r\n\
         RADIS-Invalidation-Origin: \"{}\"\r\n\
         \r\n",
        edge.origin()
    );
    stream.write_all(request.as_bytes()).await.unwrap();

    let mut response = [0_u8; 1024];
    let read = tokio::time::timeout(Duration::from_millis(750), stream.read(&mut response))
        .await
        .expect("the edge waited for a request body the profile says to ignore")
        .unwrap();
    let head = String::from_utf8_lossy(&response[..read]);
    assert!(
        head.starts_with("HTTP/1.1 204"),
        "expected an immediate 204 response, got {head:?}"
    );
    assert!(
        head.to_ascii_lowercase()
            .contains("\r\nconnection: close\r\n"),
        "a connection with an unread request body must not be reused: {head:?}"
    );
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
async fn a_request_received_after_the_204_never_collapses_onto_pre_invalidation_work() {
    // §5.3.1: an in-flight response MAY finish its original request, but
    // "that permission does not extend to reusing it for a request received
    // after the acknowledgment". bhv-12 does not order a second request
    // inside the held first fill; this does. `early` is parked on the
    // flight before the 204 (it MAY receive either body), `late` arrives
    // after it (it MUST NOT receive the pre-invalidation body).
    for invalidated in [false, true] {
        let (origin, edge) = spawn_pair().await;
        let c = client();
        let name = if invalidated {
            "late-fenced"
        } else {
            "late-control"
        };
        let path = format!("/gated/{name}");
        let url = format!("{}{path}", edge.base);
        origin.state.close_gate(name);

        let original = spawn_observed(&c, &url);
        let origin_state = origin.state.clone();
        let p = path.clone();
        eventually(
            "the original fill to reach the origin",
            Duration::from_secs(10),
            || {
                let origin_state = origin_state.clone();
                let p = p.clone();
                async move { origin_state.hits(&p) == 1 }
            },
        )
        .await;
        let early = spawn_observed(&c, &url);
        // Timing (no observable "parked" event exists): let `early` join.
        tokio::time::sleep(Duration::from_millis(300)).await;
        if invalidated {
            invalidate(&c, &edge, &format!("g:{name}")).await;
        }
        let late = spawn_observed(&c, &url);
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(
            origin.state.hits(&path),
            1,
            "nothing may bypass the held flight while it is in progress"
        );
        origin.state.open_gate(name);

        let (_, original_body) = original.await.unwrap();
        let (early_status, early_body) = early.await.unwrap();
        let (late_status, late_body) = late.await.unwrap();
        assert_eq!(
            original_body,
            format!("{name}-1"),
            "the original may finish"
        );
        if invalidated {
            assert_eq!(
                late_body,
                format!("{name}-2"),
                "a request received after the 204 needs post-invalidation work; \
                 got {late_body:?} ({late_status})"
            );
            assert!(
                [format!("{name}-1"), format!("{name}-2")].contains(&early_body),
                "{early_body}"
            );
            assert_eq!(
                origin.state.hits(&path),
                2,
                "one shared post-invalidation fetch"
            );
            println!("early (pre-204 waiter) received {early_body:?} ({early_status})");
            println!("late (post-204) received {late_body:?} ({late_status})");
        } else {
            // Positive control: the same timing really does collapse.
            assert_eq!(late_body, format!("{name}-1"));
            assert_eq!(early_body, format!("{name}-1"));
            assert!(late_status.contains("collapsed"), "{late_status}");
            assert!(early_status.contains("collapsed"), "{early_status}");
            assert_eq!(origin.state.hits(&path), 1);
        }
        let settled = get(&c, &edge, &path).await;
        assert!(cache_status(&settled).starts_with("radis-edge; hit"));
        assert_eq!(
            settled.text().await.unwrap(),
            format!("{name}-{}", if invalidated { 2 } else { 1 })
        );
    }
}

#[tokio::test]
async fn a_request_received_after_a_piggybacked_invalidation_never_collapses_onto_earlier_work() {
    // §3.3.6 rule 6 / §5.3.1 ordering, with the event carried on an unsafe
    // response instead of the out-of-band endpoint. Control: a POST whose
    // response names an unrelated group.
    for named in [false, true] {
        let (origin, edge) = spawn_pair().await;
        let c = client();
        let name = if named { "pb-fenced" } else { "pb-control" };
        let path = format!("/audit/{name}");
        let url = format!("{}{path}", edge.base);
        origin
            .state
            .program(&format!("audit-cc:{name}"), "public, max-age=60");
        origin
            .state
            .program(&format!("audit-body-value:{name}"), "BEFORE");
        origin.state.close_gate(&format!("audit-full:{name}"));
        let original = spawn_observed(&c, &url);
        let origin_state = origin.state.clone();
        let p = path.clone();
        eventually(
            "the original fill to reach the origin",
            Duration::from_secs(10),
            || {
                let origin_state = origin_state.clone();
                let p = p.clone();
                async move { origin_state.hits(&p) == 1 }
            },
        )
        .await;
        // The origin changes the resource and says so on the POST response.
        origin
            .state
            .program(&format!("audit-body-value:{name}"), "AFTER");
        let target = if named { name } else { "unrelated" };
        let post = c
            .post(format!("{}/audit-invalidate/{target}", edge.base))
            .send()
            .await
            .unwrap();
        assert_eq!(post.status(), 200);
        post.text().await.unwrap();
        let late = spawn_observed(&c, &url);
        // Timing: let `late` park on the original fill's flight.
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(origin.state.hits(&path), 1);
        origin.state.open_gate(&format!("audit-full:{name}"));
        let (_, original_body) = original.await.unwrap();
        let (late_status, late_body) = late.await.unwrap();
        println!("named={named}: original={original_body:?} late={late_body:?} ({late_status})");
        // The held fill reads its body value only when released, so bodies
        // match; the evidence is whether `late` reused that earlier *fetch*.
        if named {
            assert!(!late_status.contains("collapsed"), "{late_status}");
            assert_eq!(
                origin.state.hits(&path),
                2,
                "late needs a post-invalidation fetch"
            );
        } else {
            assert!(late_status.contains("collapsed"), "{late_status}");
            assert_eq!(origin.state.hits(&path), 1);
        }
    }
}

/// One out-of-band request head with an explicit framing line, for the raw
/// socket tests below.
fn invalidation_head(edge: &Edge, framing: &str) -> String {
    let authority = edge.base.strip_prefix("http://").unwrap();
    format!(
        "POST /.well-known/radis/invalidate HTTP/1.1\r\n\
         Host: {authority}\r\n\
         Authorization: Bearer {}\r\n\
         Cache-Group-Invalidation: \"article:7\"\r\n\
         RADIS-Invalidation-Origin: \"{}\"\r\n\
         {framing}\
         \r\n",
        edge.token.as_deref().unwrap(),
        edge.origin()
    )
}

/// Write `head` and then `body` in full before reading anything — the
/// ordinary blocking-client shape — and report the write outcome and
/// whatever arrived before EOF.
async fn write_everything_then_read(
    edge: &Edge,
    head: &str,
    body: &[u8],
) -> (std::io::Result<()>, Vec<u8>) {
    let authority = edge.base.strip_prefix("http://").unwrap();
    let mut stream = TcpStream::connect(authority).await.unwrap();
    stream.write_all(head.as_bytes()).await.unwrap();
    let wrote = stream.write_all(body).await;
    let mut response = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(10), stream.read_to_end(&mut response)).await;
    (wrote, response)
}

#[tokio::test]
async fn a_client_still_sending_its_ignored_body_is_not_reset_before_it_can_read_the_204() {
    // §5.2: the endpoint MUST ignore a body and MUST NOT require one —
    // ignoring it must not mean closing the socket with the body unread.
    // Linux answers that close with a TCP reset (RFC 9112 §9.6), so a
    // client that writes its whole request before reading sees a broken
    // pipe instead of the 204, although the invalidation *was* applied: a
    // false negative its outbox retries, deterministically, forever.
    let (origin, edge) = spawn_pair().await;
    let c = client();
    assert_eq!(body_of(&c, &edge, "/grouped/7").await, "article-7-v1");
    c.post(format!("http://{}/edit/7", origin.addr))
        .send()
        .await
        .unwrap();

    // Positive control: the same client shape with a small body. It fits
    // in the socket buffers, so the write completes before the edge's
    // early answer and the 204 is read.
    let small = b"{\"note\":\"ignored\"}";
    let (wrote, response) = write_everything_then_read(
        &edge,
        &invalidation_head(&edge, &format!("Content-Length: {}\r\n", small.len())),
        small,
    )
    .await;
    assert!(wrote.is_ok(), "control: {wrote:?}");
    assert!(
        response.starts_with(b"HTTP/1.1 204"),
        "control: {:?}",
        String::from_utf8_lossy(&response)
    );
    assert_eq!(counter(&status(&c, &edge).await, "invalidations"), 1);
    assert_eq!(body_of(&c, &edge, "/grouped/7").await, "article-7-v2");

    // The case under test: a body larger than loopback socket buffering,
    // at the graceful-close budget's 1 MiB discard bound (owner decision 2,
    // 2 October 2026; a body beyond the bound is covered in
    // tests/invalidation_drain.rs).
    c.post(format!("http://{}/edit/7", origin.addr))
        .send()
        .await
        .unwrap();
    let large = vec![b'x'; 1 << 20];
    let (wrote, response) = write_everything_then_read(
        &edge,
        &invalidation_head(&edge, &format!("Content-Length: {}\r\n", large.len())),
        &large,
    )
    .await;
    // The edge applied the invalidation in both outcomes; only the client's
    // view differs.
    assert_eq!(counter(&status(&c, &edge).await, "invalidations"), 2);
    assert_eq!(body_of(&c, &edge, "/grouped/7").await, "article-7-v3");
    assert!(
        wrote.is_ok(),
        "the edge reset a client that was still sending its ignored body: {wrote:?}"
    );
    assert!(
        response.starts_with(b"HTTP/1.1 204"),
        "{:?}",
        String::from_utf8_lossy(&response)
    );
}

#[tokio::test]
async fn invalidation_body_bytes_are_never_parsed_as_a_request_and_empty_bodies_keep_the_connection()
 {
    // Framing matrix for the early answer. Body bytes — including a complete
    // HTTP request hidden inside or after the advertised body — must never
    // be parsed as a request on that connection; an empty body must leave
    // the connection reusable.
    let (origin, edge) = spawn_pair().await;
    let authority = edge.base.strip_prefix("http://").unwrap();
    let smuggled = format!("GET /grouped/99 HTTP/1.1\r\nHost: {authority}\r\n\r\n");
    let cases = [
        (
            "content-length covers a request",
            format!("Content-Length: {}\r\n", smuggled.len()),
            smuggled.clone(),
        ),
        (
            "request after a content-length body",
            "Content-Length: 3\r\n".to_string(),
            format!("abc{smuggled}"),
        ),
        (
            "request after an empty chunked body",
            "Transfer-Encoding: chunked\r\n".to_string(),
            format!("0\r\n\r\n{smuggled}"),
        ),
        (
            "request inside a chunk",
            "Transfer-Encoding: chunked\r\n".to_string(),
            format!("{:x}\r\n{smuggled}\r\n0\r\n\r\n", smuggled.len()),
        ),
        (
            "both framings",
            "Content-Length: 5\r\nTransfer-Encoding: chunked\r\n".to_string(),
            format!("0\r\n\r\n{smuggled}"),
        ),
    ];
    for (name, framing, body) in cases {
        let mut stream = TcpStream::connect(authority).await.unwrap();
        stream
            .write_all(format!("{}{body}", invalidation_head(&edge, &framing)).as_bytes())
            .await
            .unwrap();
        let mut response = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut response))
            .await
            .unwrap_or_else(|_| panic!("{name}: the connection was left open"))
            .ok();
        let text = String::from_utf8_lossy(&response).to_ascii_lowercase();
        assert!(text.starts_with("http/1.1 204"), "{name}: {text:?}");
        assert!(
            text.contains("\r\nconnection: close\r\n"),
            "{name}: {text:?}"
        );
        assert_eq!(
            text.matches("http/1.1 ").count(),
            1,
            "{name}: a second response: {text:?}"
        );
    }
    assert_eq!(
        origin.state.hits("/grouped"),
        0,
        "a smuggled request reached the origin"
    );

    // Positive control: no body at all, and `Content-Length: 0`, keep the
    // connection, and the next request on it is answered.
    for framing in ["", "Content-Length: 0\r\n"] {
        let mut stream = TcpStream::connect(authority).await.unwrap();
        stream
            .write_all(invalidation_head(&edge, framing).as_bytes())
            .await
            .unwrap();
        let mut first = [0_u8; 512];
        let n = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut first))
            .await
            .unwrap()
            .unwrap();
        let head = String::from_utf8_lossy(&first[..n]).to_ascii_lowercase();
        assert!(head.starts_with("http/1.1 204"), "{framing:?}: {head:?}");
        assert!(
            head.contains("\r\nconnection: keep-alive\r\n"),
            "{framing:?}: {head:?}"
        );
        stream
            .write_all(format!("GET /grouped/7 HTTP/1.1\r\nHost: {authority}\r\n\r\n").as_bytes())
            .await
            .unwrap();
        let mut second = [0_u8; 1024];
        let n = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut second))
            .await
            .unwrap()
            .unwrap();
        let text = String::from_utf8_lossy(&second[..n]);
        assert!(text.starts_with("HTTP/1.1 200"), "{framing:?}: {text:?}");
    }
}

#[tokio::test]
async fn every_error_the_edge_synthesizes_is_no_store() {
    // Owner decision 3 (2 October 2026): an error this edge writes itself
    // describes one exchange, not the resource, so no cache downstream may
    // keep answering with it. (The collapse-recovery `503` and `504` are
    // checked in tests/collapse_recovery.rs, admission's `503` in
    // tests/origin_admission.rs.)
    let (origin, edge) = spawn_pair().await;
    let unexposed = spawn_edge(
        &origin,
        EdgeOptions {
            auth_token: None,
            ..EdgeOptions::default()
        },
    )
    .await;
    let c = client();
    let endpoint = format!("{}/.well-known/radis/invalidate", edge.base);
    let token = format!("Bearer {}", edge.token.as_deref().unwrap());
    let own_origin = format!("\"{}\"", edge.origin());
    let cases = [
        ("wrong method", c.get(&endpoint), 405),
        ("no credential", c.post(&endpoint), 401),
        (
            "malformed field",
            c.post(&endpoint)
                .header("authorization", &token)
                .header("cache-group-invalidation", "bare-token")
                .header("radis-invalidation-origin", &own_origin),
            400,
        ),
        (
            "origin outside the allowlist",
            c.post(&endpoint)
                .header("authorization", &token)
                .header("cache-group-invalidation", "\"g\"")
                .header("radis-invalidation-origin", "\"https://elsewhere.example\""),
            403,
        ),
        (
            "unexposed endpoint",
            c.post(format!("{}/.well-known/radis/invalidate", unexposed.base)),
            404,
        ),
        (
            "status endpoint method",
            c.post(format!("{}/.well-known/radis/status", edge.base)),
            405,
        ),
        (
            "unusable authority",
            c.get(format!("{}/hit", edge.base))
                .header("host", "bad/host"),
            400,
        ),
    ];
    for (name, request, expected) in cases {
        let resp = request.send().await.unwrap();
        assert_eq!(resp.status(), expected, "{name}");
        let cc = resp
            .headers()
            .get("cache-control")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default();
        assert!(cc.contains("no-store"), "{name}: cache-control {cc:?}");
    }

    // A stored entry that is invalidated, then an origin that cannot be
    // reached: the edge refuses to serve the invalidated bytes (502), and
    // the plain unreachable-origin error is Pingora's own `no-store` page.
    assert_eq!(body_of(&c, &edge, "/grouped/7").await, "article-7-v1");
    invalidate(&c, &edge, "article:7").await;
    origin.shutdown().await;
    for path in ["/grouped/7", "/grouped/8"] {
        let resp = get(&c, &edge, path).await;
        assert_eq!(resp.status(), 502, "{path}");
        let cc = resp
            .headers()
            .get("cache-control")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default();
        assert!(cc.contains("no-store"), "{path}: cache-control {cc:?}");
    }
}

#[tokio::test]
async fn an_unreachable_origin_error_still_carries_a_truthful_cache_status() {
    // §3.4 rule 1: Cache-Status on every response served through the cache,
    // "not only on responses that were a hit"; the README promises it on
    // "bypasses and errors". A cold miss whose origin cannot be reached is
    // such a response.
    let (origin, edge) = spawn_pair().await;
    let c = client();
    // Control: the same route through a healthy origin reports itself.
    let healthy = get(&c, &edge, "/grouped/1").await;
    assert!(cache_status(&healthy).starts_with("radis-edge; fwd=miss"));

    origin.shutdown().await;
    for (method, path) in [("GET", "/grouped/2"), ("POST", "/edit/2")] {
        let resp = c
            .request(method.parse().unwrap(), format!("{}{path}", edge.base))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 502, "{method} {path}");
        let reported = cache_status(&resp);
        let members = sfv::Parser::parse_list(reported.as_bytes()).unwrap_or_else(|e| {
            panic!("{method} {path}: {reported:?} is not an RFC 9211 list: {e}")
        });
        assert_eq!(members.len(), 1, "{method} {path}: {reported:?}");
        assert!(!reported.contains("hit"), "{method} {path}: {reported:?}");
    }
}

#[tokio::test]
async fn a_range_or_credentialed_flight_leader_does_not_release_equivalent_waiters_onto_the_origin()
{
    // §7.1: concurrent equivalent requests for an uncached key cost at most
    // one origin request. A leader whose *own request* makes its response
    // unshareable — a byte range answered `206`, or a credential RFC 9111
    // §3.5 does not let a shared cache reuse — must not end the flight with
    // `Uncacheable`, which sends every parked waiter to the origin at once.
    let origin = spawn_origin().await;
    let edge = spawn_edge(&origin, EdgeOptions::default()).await;
    let c = client();
    let leaders: [(&str, Option<(&str, &str)>); 3] = [
        ("plain", None),
        ("ranged", Some(("range", "bytes=0-3"))),
        ("credentialed", Some(("authorization", "Bearer someone"))),
    ];
    for (name, leader_field) in leaders {
        let route = format!("/audit/{name}");
        // Storable for anonymous requests, not for a credentialed one.
        origin
            .state
            .program(&format!("audit-cc:{name}"), "max-age=60");
        origin
            .state
            .program(&format!("audit-status:{name}"), "range");
        origin.state.close_gate(&format!("audit:{name}"));
        let url = format!("{}{route}", edge.base);
        let leader = {
            let (c, url) = (c.clone(), url.clone());
            tokio::spawn(async move {
                let mut request = c.get(&url);
                if let Some((field, value)) = leader_field {
                    request = request.header(field, value);
                }
                request.send().await.unwrap().status()
            })
        };
        let state = origin.state.clone();
        let counted = route.clone();
        eventually(
            "the leader is inside the origin",
            Duration::from_secs(10),
            move || {
                let n = state.hits(&counted);
                async move { n == 1 }
            },
        )
        .await;
        let collapsed_before = counter(&status(&c, &edge).await, "collapsed");
        let waiters: Vec<_> = (0..10)
            .map(|_| {
                let (c, url) = (c.clone(), url.clone());
                tokio::spawn(async move { c.get(&url).send().await.unwrap().status() })
            })
            .collect();
        // Timing, not a barrier: let the burst park behind the held flight.
        tokio::time::sleep(Duration::from_millis(300)).await;
        origin.state.open_gate(&format!("audit:{name}"));
        leader.await.unwrap();
        for waiter in waiters {
            assert_eq!(waiter.await.unwrap(), 200, "{name}");
        }
        let total = origin.state.hits(&route);
        let collapsed = counter(&status(&c, &edge).await, "collapsed") - collapsed_before;
        if name == "plain" {
            // Control: the burst really was parked behind the flight.
            assert_eq!((total, collapsed), (1, 10), "control");
        }
        assert!(
            total <= 2,
            "{name}: {total} origin requests for one leader and ten equivalent waiters"
        );
    }
}

#[tokio::test]
async fn range_and_credentialed_requests_still_wait_on_an_ordinary_flight() {
    // The other half of "never leads": a request that is not equivalent to
    // an ordinary one may still be answered from an ordinary flight's stored
    // result, so a plain leader with ranged or credentialed requests parked
    // behind it is still one origin request. Ranged requests that find no
    // ordinary flight go alone (positive control for that branch).
    let origin = spawn_origin().await;
    let edge = spawn_edge(&origin, EdgeOptions::default()).await;
    let c = client();
    let waiter_fields: [(&str, (&str, &str)); 2] = [
        ("range-waiters", ("range", "bytes=0-3")),
        ("credentialed-waiters", ("authorization", "Bearer someone")),
    ];
    for (name, (field, value)) in waiter_fields {
        let route = format!("/audit/{name}");
        origin
            .state
            .program(&format!("audit-cc:{name}"), "max-age=60");
        origin
            .state
            .program(&format!("audit-status:{name}"), "range");
        origin.state.close_gate(&format!("audit:{name}"));
        let url = format!("{}{route}", edge.base);
        let leader = {
            let (c, url) = (c.clone(), url.clone());
            tokio::spawn(async move { c.get(&url).send().await.unwrap().status() })
        };
        let state = origin.state.clone();
        let counted = route.clone();
        eventually(
            "the plain leader is inside the origin",
            Duration::from_secs(10),
            move || {
                let n = state.hits(&counted);
                async move { n == 1 }
            },
        )
        .await;
        let waiters: Vec<_> = (0..10)
            .map(|_| {
                let (c, url) = (c.clone(), url.clone());
                tokio::spawn(async move {
                    let r = c.get(&url).header(field, value).send().await.unwrap();
                    (r.status().as_u16(), cache_status(&r))
                })
            })
            .collect();
        // Timing, not a barrier: let the burst park behind the held flight.
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(origin.state.hits(&route), 1, "{name}: nothing bypassed");
        origin.state.open_gate(&format!("audit:{name}"));
        assert_eq!(leader.await.unwrap(), 200);
        for waiter in waiters {
            let (code, reported) = waiter.await.unwrap();
            assert_eq!(code, 200, "{name}: {reported}");
            assert!(reported.contains("collapsed"), "{name}: {reported}");
        }
        assert_eq!(origin.state.hits(&route), 1, "{name}");
    }

    // With no ordinary flight to wait on, ranged requests go alone.
    let route = "/audit/range-alone";
    origin.state.program("audit-cc:range-alone", "max-age=60");
    origin.state.program("audit-status:range-alone", "range");
    let url = format!("{}{route}", edge.base);
    let burst: Vec<_> = (0..4)
        .map(|_| {
            let (c, url) = (c.clone(), url.clone());
            tokio::spawn(async move {
                c.get(&url)
                    .header("range", "bytes=0-3")
                    .send()
                    .await
                    .unwrap()
                    .status()
            })
        })
        .collect();
    for request in burst {
        assert_eq!(request.await.unwrap(), 206);
    }
    assert_eq!(origin.state.hits(route), 4);
}

#[tokio::test]
async fn registered_safe_extension_methods_do_not_piggyback_invalidate() {
    let (origin, edge) = spawn_pair().await;
    let c = client();
    body_of(&c, &edge, "/grouped/1").await;
    for method in ["PROPFIND", "QUERY", "REPORT", "SEARCH"] {
        let response = c
            .request(
                reqwest::Method::from_bytes(method.as_bytes()).unwrap(),
                format!("{}/method-invalidation/200", edge.base),
            )
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        response.bytes().await.unwrap();
        let response = get(&c, &edge, "/grouped/1").await;
        assert!(
            cache_status(&response).contains("hit"),
            "safe method {method} invalidated group"
        );
        response.bytes().await.unwrap();
    }
    assert_eq!(origin.state.hits("/grouped"), 1);
}
