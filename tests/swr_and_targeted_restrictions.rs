//! Owner decision 5 (2 October 2026), through a real edge.
//!
//! A. §3.4 rule 1: a response served directly from an eligible stored
//!    representation under `stale-while-revalidate`, without waiting for an
//!    origin exchange, may report `hit`. The background refresh it schedules
//!    is not this request's forward, so an origin counter that moves during
//!    the request does not by itself make the `hit` untrue.
//! B. A known restrictive directive written with the wrong value type in a
//!    targeted field is not read as permission: the reference edge declines
//!    to store under that policy and says which directive it could not
//!    read. This is defensive edge policy, not a profile requirement, and it
//!    does not fall back to `Cache-Control`.

mod support;

use std::time::{Duration, Instant};

use support::{EdgeOptions, Origin, cache_status, eventually, spawn_edge, spawn_origin};

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap()
}

/// The parameters of this edge's own `Cache-Status` member.
fn member(reported: &str) -> sfv::Parameters {
    let list = sfv::Parser::parse_list(reported.as_bytes())
        .unwrap_or_else(|e| panic!("{reported:?} is not an RFC 9211 list: {e}"));
    assert_eq!(list.len(), 1, "{reported:?}");
    match &list[0] {
        sfv::ListEntry::Item(item) => item.params.clone(),
        sfv::ListEntry::InnerList(_) => panic!("{reported:?}"),
    }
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
async fn a_stale_while_revalidate_answer_is_a_hit_served_before_its_held_refresh_completes() {
    let origin = spawn_origin().await;
    let edge = spawn_edge(&origin, EdgeOptions::default()).await;
    let c = client();
    let name = "swr-hit";
    let route = format!("/audit/{name}");
    let url = format!("{}{route}", edge.base);
    origin.state.program(
        &format!("audit-cc:{name}"),
        "public, max-age=1, stale-while-revalidate=60",
    );
    origin
        .state
        .program(&format!("audit-body-value:{name}"), "version-1");
    assert_eq!(
        c.get(&url).send().await.unwrap().text().await.unwrap(),
        "version-1"
    );
    tokio::time::sleep(Duration::from_millis(1300)).await;

    // Every origin exchange from here on is held until the test releases
    // it, and would carry a new body.
    // Give the refreshed copy time to stay fresh through the final read.
    origin.state.program(
        &format!("audit-cc:{name}"),
        "public, max-age=300, stale-while-revalidate=60",
    );
    origin
        .state
        .program(&format!("audit-body-value:{name}"), "version-2");
    origin.state.close_gate(&format!("audit:{name}"));

    let started = Instant::now();
    let stale = c.get(&url).send().await.unwrap();
    let reported = cache_status(&stale);
    assert_eq!(stale.status(), 200);
    assert_eq!(
        stale.text().await.unwrap(),
        "version-1",
        "the permitted stale body, while the refresh is still held"
    );
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "the client did not wait for the origin"
    );
    let params = member(&reported);
    assert_eq!(
        params.get("hit").and_then(sfv::BareItem::as_bool),
        Some(true),
        "{reported}"
    );
    assert!(params.get("fwd").is_none(), "{reported}");
    assert!(
        params
            .get("ttl")
            .and_then(sfv::BareItem::as_int)
            .is_some_and(|ttl| ttl < 0),
        "stale service is distinguishable from fresh: {reported}"
    );
    assert_eq!(
        params.get("detail").and_then(sfv::BareItem::as_str),
        Some("stale-while-revalidate"),
        "{reported}"
    );

    // Separately: exactly one background refresh, provably still held.
    await_hits(&origin, &route, 2).await;
    let during = c.get(&url).send().await.unwrap();
    assert!(
        cache_status(&during).starts_with("radis-edge; hit"),
        "{}",
        cache_status(&during)
    );
    assert_eq!(during.text().await.unwrap(), "version-1");
    assert_eq!(
        origin.state.hits(&route),
        2,
        "the refresh is not duplicated"
    );

    origin.state.open_gate(&format!("audit:{name}"));
    let state = origin.state.clone();
    let (poll, poll_url) = (c.clone(), url.clone());
    eventually(
        "the refresh to be installed",
        Duration::from_secs(10),
        move || {
            let (poll, poll_url) = (poll.clone(), poll_url.clone());
            async move {
                poll.get(&poll_url)
                    .send()
                    .await
                    .unwrap()
                    .text()
                    .await
                    .unwrap()
                    == "version-2"
            }
        },
    )
    .await;
    let fresh = c.get(&url).send().await.unwrap();
    let fresh_status = cache_status(&fresh);
    let params = member(&fresh_status);
    assert_eq!(
        params.get("hit").and_then(sfv::BareItem::as_bool),
        Some(true)
    );
    assert!(
        params
            .get("ttl")
            .and_then(sfv::BareItem::as_int)
            .is_some_and(|ttl| ttl >= 0),
        "{fresh_status}"
    );
    assert_eq!(state.hits(&route), 2);
}

#[tokio::test]
async fn a_mistyped_targeted_restriction_is_neither_stored_nor_read_as_permission() {
    // Cache-Control says `no-store`; the targeted field governs alone
    // (RFC 9213 §2.2), so this cache would store under `no-store=?0` — the
    // control — and declines to under `no-store=1`, without falling back.
    let origin = spawn_origin().await;
    let edge = spawn_edge(&origin, EdgeOptions::default()).await;
    let c = client();
    for (name, targeted, stored) in [
        ("explicit-false", "max-age=60, no-store=?0", true),
        ("mistyped-no-store", "max-age=60, no-store=1", false),
        ("mistyped-private", "max-age=60, private=1", false),
    ] {
        let route = format!("/audit/{name}");
        origin
            .state
            .program(&format!("audit-cc:{name}"), "no-store");
        origin.state.program(&format!("audit-cdn:{name}"), targeted);
        let url = format!("{}{route}", edge.base);
        let first = c.get(&url).send().await.unwrap();
        let first_status = cache_status(&first);
        first.text().await.unwrap();
        let second = c.get(&url).send().await.unwrap();
        let second_status = cache_status(&second);
        second.text().await.unwrap();
        if stored {
            assert!(
                second_status.starts_with("radis-edge; hit"),
                "{name}: {second_status}"
            );
            assert_eq!(origin.state.hits(&route), 1, "{name}");
        } else {
            assert_eq!(origin.state.hits(&route), 2, "{name}: stored anyway");
            for reported in [first_status, second_status] {
                assert_eq!(
                    member(&reported)
                        .get("detail")
                        .and_then(sfv::BareItem::as_str),
                    Some(name),
                    "{reported}"
                );
            }
        }
    }
}

#[tokio::test]
async fn a_mistyped_must_revalidate_does_not_license_stale_service_on_origin_failure() {
    // The case the policy exists for: `must-revalidate="yes"` read as
    // absent would let `stale-if-error` serve an expired copy when the
    // origin fails — the opposite of what the origin tried to say. Declining
    // storage means there is no stale copy to serve; the control with a
    // well-typed `must-revalidate=?0` shows the same edge does serve stale.
    let origin = spawn_origin().await;
    let edge = spawn_edge(&origin, EdgeOptions::default()).await;
    let c = client();
    for (name, targeted, serves_stale) in [
        (
            "sie-control",
            "max-age=1, stale-if-error=60, must-revalidate=?0",
            true,
        ),
        (
            "sie-mistyped",
            "max-age=1, stale-if-error=60, must-revalidate=\"yes\"",
            false,
        ),
    ] {
        let route = format!("/audit/{name}");
        origin
            .state
            .program(&format!("audit-cc:{name}"), "no-store");
        origin.state.program(&format!("audit-cdn:{name}"), targeted);
        origin
            .state
            .program(&format!("audit-body-value:{name}"), "stored-copy");
        let url = format!("{}{route}", edge.base);
        assert_eq!(
            c.get(&url).send().await.unwrap().text().await.unwrap(),
            "stored-copy"
        );
        tokio::time::sleep(Duration::from_millis(1300)).await;
        origin.state.program(&format!("audit-status:{name}"), "503");
        origin
            .state
            .program(&format!("audit-body-value:{name}"), "origin-error");
        let failing = c.get(&url).send().await.unwrap();
        let code = failing.status().as_u16();
        let body = failing.text().await.unwrap();
        if serves_stale {
            assert_eq!((code, body.as_str()), (200, "stored-copy"), "{name}");
        } else {
            assert_eq!((code, body.as_str()), (503, "origin-error"), "{name}");
        }
    }
}
