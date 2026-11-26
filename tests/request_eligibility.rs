//! Which requests may lead or join a shared fill (spec §7.1, request
//! eligibility amendment of 2 October 2026).
//!
//! The reference edge's scope: a `Range` request and a credential-bearing
//! request (one carrying `Authorization`) never start a shared fill. They
//! may wait for a fill that is already running, purely as an optimization,
//! and a waiter is answered only after a fresh lookup against what that
//! fill left in the store — the leader's decision is never inherited. A
//! partial or personalized response never satisfies an unrelated ordinary
//! `GET`. `Cookie` is not credential-bearing in this sense: personalization
//! by cookie is signalled on the response (`private`, `no-store`,
//! `Set-Cookie`, `Vary`), and the fresh lookup applies those rules.
//!
//! `tests/edge.rs` already covers an ordinary flight with ranged and
//! credentialed waiters (one origin request), and ranged or credentialed
//! requests that would otherwise have led (they never release equivalent
//! waiters). These tests cover the rest of the decision's list.

mod support;

use std::collections::BTreeSet;
use std::time::Duration;

use support::{
    EdgeOptions, Origin, cache_status, counter, eventually, spawn_edge, spawn_origin, status,
};

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap()
}

/// GET `url` with `fields`, returning status, `Cache-Status` and body.
async fn fetch(c: &reqwest::Client, url: &str, fields: &[(&str, &str)]) -> (u16, String, String) {
    let mut request = c.get(url);
    for (name, value) in fields {
        request = request.header(*name, *value);
    }
    let r = request.send().await.unwrap();
    let code = r.status().as_u16();
    let reported = cache_status(&r);
    (code, reported, r.text().await.unwrap())
}

async fn await_hits(origin: &Origin, route: &str, n: u64) {
    let state = origin.state.clone();
    let route = route.to_string();
    eventually(
        &format!("{n} origin requests for {route}"),
        Duration::from_secs(10),
        move || {
            let hits = state.hits(&route);
            async move { hits == n }
        },
    )
    .await;
}

#[tokio::test]
async fn a_range_only_burst_costs_one_origin_request_each_and_stores_nothing() {
    // Documented v0 scope: with no ordinary fill to wait for, every ranged
    // request is forwarded on its own — N ranged requests, N origin
    // requests — and none of their `206`s is stored, so the first ordinary
    // `GET` afterwards is an ordinary miss for the whole representation.
    let origin = spawn_origin().await;
    let edge = spawn_edge(&origin, EdgeOptions::default()).await;
    let c = client();
    let name = "range-burst";
    let route = format!("/audit/{name}");
    origin
        .state
        .program(&format!("audit-cc:{name}"), "public, max-age=60");
    origin
        .state
        .program(&format!("audit-status:{name}"), "range");
    let url = format!("{}{route}", edge.base);

    let burst: Vec<_> = (0..6)
        .map(|_| {
            let (c, url) = (c.clone(), url.clone());
            tokio::spawn(async move { fetch(&c, &url, &[("range", "bytes=0-3")]).await })
        })
        .collect();
    for request in burst {
        let (code, reported, body) = request.await.unwrap();
        assert_eq!(code, 206, "{reported}");
        assert_eq!(body.len(), 4, "a partial body: {body:?}");
        assert!(!reported.contains("stored"), "{reported}");
    }
    assert_eq!(
        origin.state.hits(&route),
        6,
        "one origin request per ranged request"
    );
    assert_eq!(counter(&status(&c, &edge).await, "entries"), 0);

    // A partial result never satisfies an ordinary GET.
    let (code, reported, body) = fetch(&c, &url, &[]).await;
    assert_eq!(code, 200, "{reported}");
    assert!(reported.contains("fwd=miss"), "{reported}");
    assert!(body.len() > 4, "the complete representation: {body:?}");
    assert_eq!(origin.state.hits(&route), 7);
    // …and that ordinary fill is the one later requests reuse.
    let (_, reported, again) = fetch(&c, &url, &[]).await;
    assert!(reported.starts_with("radis-edge; hit"), "{reported}");
    assert_eq!(again, body);
}

#[tokio::test]
async fn distinct_credentials_never_receive_each_others_responses() {
    // Credential-bearing requests do not start a shared fill, and a
    // response to one is stored only if it says shared reuse is allowed
    // (RFC 9111 §3.5). Here it does not: every request is forwarded and
    // answered with its own personalized body, and an ordinary GET later
    // is not answered from any of them.
    let origin = spawn_origin().await;
    let edge = spawn_edge(&origin, EdgeOptions::default()).await;
    let c = client();
    let name = "credentials";
    let route = format!("/audit/{name}");
    origin
        .state
        .program(&format!("audit-cc:{name}"), "max-age=60");
    origin
        .state
        .program(&format!("audit-echo:{name}"), "authorization");
    let url = format!("{}{route}", edge.base);

    let requests: Vec<_> = ["Bearer alice", "Bearer bob"]
        .iter()
        .cycle()
        .take(6)
        .map(|credential| {
            let (c, url, credential) = (c.clone(), url.clone(), (*credential).to_string());
            tokio::spawn(async move {
                let (code, reported, body) =
                    fetch(&c, &url, &[("authorization", &credential)]).await;
                (credential, code, reported, body)
            })
        })
        .collect();
    for request in requests {
        let (credential, code, reported, body) = request.await.unwrap();
        assert_eq!(code, 200, "{reported}");
        assert!(
            body.ends_with(&format!(":authorization={credential}")),
            "{credential} received {body:?}"
        );
        assert!(reported.contains("detail=\"authorization\""), "{reported}");
    }
    assert_eq!(origin.state.hits(&route), 6);
    assert_eq!(counter(&status(&c, &edge).await, "entries"), 0);

    let (_, reported, body) = fetch(&c, &url, &[]).await;
    assert!(reported.contains("fwd=miss"), "{reported}");
    assert!(body.ends_with(":authorization=<absent>"), "{body:?}");
}

#[tokio::test]
async fn a_response_that_permits_shared_reuse_is_shared_after_re_evaluation() {
    // Positive control for the test above: `public` is one of the
    // permissions RFC 9111 §3.5 names. The credential-bearing request still
    // does not lead — it forwards on its own — but what it receives may be
    // stored, and later requests, credentialed or not, are answered from it.
    let origin = spawn_origin().await;
    let edge = spawn_edge(&origin, EdgeOptions::default()).await;
    let c = client();
    let name = "public-sharing";
    let route = format!("/audit/{name}");
    origin
        .state
        .program(&format!("audit-cc:{name}"), "public, max-age=60");
    origin
        .state
        .program(&format!("audit-echo:{name}"), "authorization");
    let url = format!("{}{route}", edge.base);

    let (_, reported, first) = fetch(&c, &url, &[("authorization", "Bearer alice")]).await;
    assert!(reported.contains("fwd=miss"), "{reported}");
    assert!(first.ends_with(":authorization=Bearer alice"), "{first:?}");
    await_hits(&origin, &route, 1).await;
    eventually(
        "the shared response to be stored",
        Duration::from_secs(10),
        || {
            let (c, edge_base) = (c.clone(), edge.base.clone());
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
        },
    )
    .await;
    for fields in [vec![("authorization", "Bearer bob")], vec![]] {
        let (_, reported, body) = fetch(&c, &url, &fields).await;
        assert!(
            reported.starts_with("radis-edge; hit"),
            "{fields:?}: {reported}"
        );
        assert_eq!(body, first, "the response the origin said may be shared");
    }
    assert_eq!(origin.state.hits(&route), 1);
}

#[tokio::test]
async fn private_no_store_and_set_cookie_answers_never_satisfy_parked_waiters() {
    // Waiting does not establish permission to reuse. When the ordinary
    // leader's response is personalized or forbidden to store, the parked
    // burst — ordinary, ranged and credentialed alike — finds nothing it
    // may reuse and is forwarded request by request, each receiving its own
    // answer and never the leader's.
    let origin = spawn_origin().await;
    let edge = spawn_edge(&origin, EdgeOptions::default()).await;
    let c = client();
    for (name, cc, cookie) in [
        ("negative-private", "private, max-age=60", ""),
        ("negative-no-store", "no-store", ""),
        (
            "negative-set-cookie",
            "public, max-age=60",
            "session=leader",
        ),
    ] {
        let route = format!("/audit/{name}");
        origin.state.program(&format!("audit-cc:{name}"), cc);
        origin
            .state
            .program(&format!("audit-set-cookie:{name}"), cookie);
        origin
            .state
            .program(&format!("audit-echo:{name}"), "x-request-id");
        origin.state.close_gate(&format!("audit:{name}"));
        let url = format!("{}{route}", edge.base);
        let leader = {
            let (c, url) = (c.clone(), url.clone());
            tokio::spawn(async move { fetch(&c, &url, &[("x-request-id", "leader")]).await })
        };
        await_hits(&origin, &route, 1).await;
        let waiter_fields: [(&str, &str); 3] = [
            ("x-ordinary", "1"),
            ("range", "bytes=0-3"),
            ("authorization", "Bearer someone"),
        ];
        let waiters: Vec<_> = (0..6)
            .map(|i| {
                let (c, url) = (c.clone(), url.clone());
                let (field, value) = waiter_fields[i % 3];
                tokio::spawn(async move {
                    let id = format!("waiter-{i}");
                    fetch(&c, &url, &[("x-request-id", id.as_str()), (field, value)]).await
                })
            })
            .collect();
        // Timing, not a barrier: let the burst park behind the held fill.
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(origin.state.hits(&route), 1, "{name}: nothing bypassed");
        origin.state.open_gate(&format!("audit:{name}"));
        let (code, _, leader_body) = leader.await.unwrap();
        assert_eq!(code, 200);
        assert!(
            leader_body.ends_with(":x-request-id=leader"),
            "{leader_body:?}"
        );
        let mut bodies = BTreeSet::new();
        for (i, waiter) in waiters.into_iter().enumerate() {
            let (code, reported, body) = waiter.await.unwrap();
            assert_eq!(code, 200, "{name}: {reported}");
            assert!(
                body.ends_with(&format!(":x-request-id=waiter-{i}")),
                "{name}: waiter {i} was given another request's answer: {body:?}"
            );
            assert!(!reported.contains("collapsed"), "{name}: {reported}");
            bodies.insert(body);
        }
        assert_eq!(bodies.len(), 6, "{name}");
        assert_eq!(origin.state.hits(&route), 7, "{name}: one per request");
    }
}

#[tokio::test]
async fn an_invalidation_while_waiters_are_parked_is_rechecked_before_they_are_answered() {
    // The waiters were parked before the invalidation was acknowledged. The
    // held fill finishes its own request with what it fetched (§5.3.1), but
    // it is installed already invalidated, and every waiter re-evaluates the
    // store before being answered: none receives the pre-invalidation body,
    // and the refetch they need is itself one collapsed origin request.
    let origin = spawn_origin().await;
    let edge = spawn_edge(&origin, EdgeOptions::default()).await;
    let c = client();
    origin.state.close_gate("parked");
    let url = format!("{}/gated/parked", edge.base);
    let leader = {
        let (c, url) = (c.clone(), url.clone());
        tokio::spawn(async move { fetch(&c, &url, &[]).await })
    };
    await_hits(&origin, "/gated/parked", 1).await;
    let waiters: Vec<_> = (0..6)
        .map(|_| {
            let (c, url) = (c.clone(), url.clone());
            tokio::spawn(async move { fetch(&c, &url, &[]).await })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(origin.state.hits("/gated/parked"), 1);

    let invalidated = c
        .post(format!("{}/.well-known/radis/invalidate", edge.base))
        .header(
            "authorization",
            format!("Bearer {}", edge.token.as_deref().unwrap()),
        )
        .header("cache-group-invalidation", "\"g:parked\"")
        .header(
            "radis-invalidation-origin",
            format!("\"{}\"", edge.origin()),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(invalidated.status(), 204);

    origin.state.open_gate("parked");
    let (_, _, held_fill) = leader.await.unwrap();
    let mut bodies = BTreeSet::new();
    for waiter in waiters {
        let (code, reported, body) = waiter.await.unwrap();
        assert_eq!(code, 200, "{reported}");
        assert_ne!(
            body, held_fill,
            "a parked waiter was served the invalidated fill"
        );
        bodies.insert(body);
    }
    assert_eq!(
        bodies.len(),
        1,
        "one refetch answered every waiter: {bodies:?}"
    );
    assert_eq!(origin.state.hits("/gated/parked"), 2);
}
