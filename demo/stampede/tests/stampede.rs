//! Proves the two instruments work together, without depending on the edge
//! (which may not exist yet): spawn the real origin router in-process on an
//! ephemeral port, blast it directly, and check that every client request
//! shows up in the origin's own counters — exactly once each, none dropped,
//! `/counters` itself never counted.

use std::time::Duration;

use stampede::blast::{BlastConfig, run};
use stampede::origin::build_router;

#[tokio::test(flavor = "multi_thread")]
async fn direct_blast_is_counted_exactly_by_the_origin() {
    let router = build_router(Duration::from_millis(10));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port");
    let addr = listener.local_addr().expect("local addr");
    tokio::spawn(async move {
        axum::serve(listener, router).await.expect("origin serve");
    });

    // A genuinely unreachable address for "no edge present": bind an
    // ephemeral port and immediately drop the listener, so the port is free
    // but nothing answers on it. Pointing this at the *origin* itself would
    // be wrong — the origin counts every request it receives, including
    // unmatched routes, so a bogus probe would inflate `requests_total` and
    // this test would be measuring its own probe instead of the blast.
    let dead_addr = {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind throwaway port");
        l.local_addr().expect("local addr")
    };

    let config = BlastConfig {
        expected_body: None,
        url: format!("http://{addr}/article/1"),
        concurrency: 50,
        requests: 50,
        origin_counters_url: format!("http://{addr}/counters"),
        // No edge is running in this test; its absence must be handled
        // gracefully, not treated as an error.
        edge_status_url: format!("http://{dead_addr}/.well-known/radis/status"),
        key_space: 1,
        assert_max_origin_concurrency: None,
    };

    let report = run(&config).await;

    assert_eq!(report.client_requests, 50);
    assert_eq!(report.ok, 50, "all 50 requests should succeed");
    assert_eq!(report.errors, 0);
    assert_eq!(
        report.origin_delta(),
        Some(50),
        "the origin must have served exactly the 50 requests blast fired, no more, no less"
    );
    assert!(
        report.edge_after.is_none(),
        "an absent edge status endpoint must be treated as 'not present', not an error"
    );
    assert_eq!(
        report.exit_code(None),
        0,
        "no assertion given: always succeeds"
    );
    assert_eq!(
        report.exit_code(Some(50)),
        0,
        "origin served exactly 50, at or under the asserted max: should pass"
    );
    assert_eq!(
        report.exit_code(Some(49)),
        1,
        "origin served one more than the asserted max: should fail"
    );

    // The report itself must be non-empty and mention the headline delta.
    let rendered = report.to_string();
    assert!(rendered.contains("50"));
    assert!(rendered.contains("origin request"));
}

#[tokio::test(flavor = "multi_thread")]
async fn edit_invalidation_updates_subsequent_render() {
    // Not the stampede path, but cheap to verify here: the origin really
    // does dogfood radis-tower's invalidation groups, and edits are
    // reflected on the next GET.
    let router = build_router(Duration::from_millis(1));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port");
    let addr = listener.local_addr().expect("local addr");
    tokio::spawn(async move {
        axum::serve(listener, router).await.expect("origin serve");
    });

    let client = reqwest_like_get(&format!("http://{addr}/article/7")).await;
    assert!(client.contains("has not been edited yet"));

    post(
        &format!("http://{addr}/article/7/edit"),
        "hello from the test",
    )
    .await;

    let after = reqwest_like_get(&format!("http://{addr}/article/7")).await;
    assert!(after.contains("hello from the test"));
}

#[tokio::test(flavor = "multi_thread")]
async fn key_space_fan_out_reaches_the_origin_once_per_request_direct() {
    // No edge in front (nothing here could collapse a request even if the
    // keys collided), so this proves the key-space plumbing itself: 50
    // requests spread across 50 distinct keys must still show up as 50
    // origin requests, none dropped, none accidentally merged by the
    // client-side URL construction. Genuine distinctness of the generated
    // URLs is covered separately by the unit tests in `src/blast.rs`
    // (`key_space_above_one_produces_genuinely_distinct_urls`); this test
    // covers the other half — that fanned-out requests really do travel
    // over the wire and land at the origin.
    let router = build_router(Duration::from_millis(5));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port");
    let addr = listener.local_addr().expect("local addr");
    tokio::spawn(async move {
        axum::serve(listener, router).await.expect("origin serve");
    });

    let dead_addr = {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind throwaway port");
        l.local_addr().expect("local addr")
    };

    let config = BlastConfig {
        expected_body: None,
        url: format!("http://{addr}/article/1"),
        concurrency: 50,
        requests: 50,
        origin_counters_url: format!("http://{addr}/counters"),
        edge_status_url: format!("http://{dead_addr}/.well-known/radis/status"),
        key_space: 50,
        assert_max_origin_concurrency: None,
    };

    let report = run(&config).await;

    assert_eq!(report.ok, 50, "all 50 distinct-key requests should succeed");
    assert_eq!(report.errors, 0);
    assert_eq!(
        report.origin_delta(),
        Some(50),
        "50 distinct keys, no edge to collapse anything: the origin must see exactly 50 requests"
    );

    let rendered = report.to_string();
    assert!(
        rendered.contains("distinct keys   : 50"),
        "key_space > 1 must switch the report into its key-space shape:\n{rendered}"
    );
    assert!(
        rendered.contains("peak origin concurrency"),
        "key_space > 1 must report peak origin concurrency, not the plain collapse headline:\n{rendered}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrency_fields_count_a_real_concurrent_burst() {
    // Deterministic without a sleep lottery: the origin's render delay
    // (150ms) is vastly larger than the time it takes 40 localhost
    // connections to be dispatched, so a 40-in-flight burst against it is,
    // in practice, exactly the kind of overlap `tests/origin_admission.rs`
    // gets from a real barrier — just measured with the origin's own
    // atomic gauges instead of a client-visible synchronization point. The
    // assertion below only requires max_inflight to have *reached* the
    // full burst size, not stayed there, so it does not depend on exact
    // scheduling order.
    let router = build_router(Duration::from_millis(150));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port");
    let addr = listener.local_addr().expect("local addr");
    tokio::spawn(async move {
        axum::serve(listener, router).await.expect("origin serve");
    });

    let dead_addr = {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind throwaway port");
        l.local_addr().expect("local addr")
    };

    let config = BlastConfig {
        expected_body: None,
        url: format!("http://{addr}/article/1"),
        concurrency: 40,
        requests: 40,
        origin_counters_url: format!("http://{addr}/counters"),
        edge_status_url: format!("http://{dead_addr}/.well-known/radis/status"),
        key_space: 1,
        assert_max_origin_concurrency: None,
    };

    let report = run(&config).await;

    assert_eq!(report.ok, 40);
    assert_eq!(report.errors, 0);

    let after = report
        .origin_after
        .expect("origin counters must be reachable after the run");
    assert_eq!(
        after.max_inflight, 40,
        "a 40-wide concurrent burst against a 150ms-delay origin must peak at exactly 40 inflight"
    );
    assert_eq!(
        after.current_inflight, 0,
        "the burst has fully drained by the time /counters is fetched after the run"
    );
}

// Minimal hyper-based GET/POST helpers for the second test — deliberately
// not reusing `stampede::blast`'s client, to keep that module's surface
// focused on the load-generation use case.
async fn reqwest_like_get(url: &str) -> String {
    use bytes::Bytes;
    use http_body_util::{BodyExt, Full};
    use hyper::Request;
    use hyper_util::client::legacy::Client;
    use hyper_util::client::legacy::connect::HttpConnector;
    use hyper_util::rt::TokioExecutor;

    let client = Client::builder(TokioExecutor::new()).build(HttpConnector::new());
    let req = Request::get(url.parse::<hyper::Uri>().unwrap())
        .body(Full::<Bytes>::new(Bytes::new()))
        .unwrap();
    let resp = client.request(req).await.unwrap();
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    String::from_utf8(body.to_vec()).unwrap()
}

async fn post(url: &str, body: &str) {
    use bytes::Bytes;
    use http_body_util::Full;
    use hyper::Request;
    use hyper_util::client::legacy::Client;
    use hyper_util::client::legacy::connect::HttpConnector;
    use hyper_util::rt::TokioExecutor;

    let client = Client::builder(TokioExecutor::new()).build(HttpConnector::new());
    let req = Request::post(url.parse::<hyper::Uri>().unwrap())
        .body(Full::<Bytes>::new(Bytes::copy_from_slice(body.as_bytes())))
        .unwrap();
    client.request(req).await.unwrap();
}

#[tokio::test]
async fn collapse_assertion_rejects_errors_empty_runs_and_wrong_bodies() {
    use axum::{Router, http::StatusCode, routing::get};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = Router::new()
        .route("/error", get(|| async { StatusCode::SERVICE_UNAVAILABLE }))
        .route("/wrong", get(|| async { "wrong" }))
        .route("/good", get(|| async { "expected" }))
        .route(
            "/counters",
            get(|| async { axum::Json(serde_json::json!({"requests_total":0})) }),
        );
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    for (path, requests, expected_code) in [
        ("error", 20, 1),
        ("wrong", 20, 1),
        ("good", 20, 0),
        ("good", 0, 1),
    ] {
        let report = run(&BlastConfig {
            url: format!("http://{addr}/{path}"),
            expected_body: Some("expected".into()),
            concurrency: 10,
            requests,
            origin_counters_url: format!("http://{addr}/counters"),
            edge_status_url: format!("http://{addr}/missing"),
            key_space: 1,
            assert_max_origin_concurrency: Some(4),
        })
        .await;
        assert_eq!(
            report.concurrency_exit_code(),
            expected_code,
            "admission {path}/{requests}"
        );
        assert_eq!(
            report.exit_code(Some(1)),
            expected_code,
            "case {path}/{requests}"
        );
    }
    server.abort();
}
