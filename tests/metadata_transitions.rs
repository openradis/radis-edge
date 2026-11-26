//! Regression controls for the 1 October eviction/metadata audit.
mod support;

use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use clap::Parser;
use http::{HeaderMap, HeaderValue};
use radis_edge::cache::{Admission, Lookup, StoredResponse, Usability};
use radis_edge::collapse::{FlightKey, Join, Outcome};
use radis_edge::config::{Cli, Config};
use radis_edge::revalidate::{self, Job};
use radis_edge::state::EdgeState;
use radis_edge::vary::VarySpec;
use support::{cache_status, spawn_origin, spawn_pair};

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .build()
        .unwrap()
}

#[tokio::test]
async fn received_304_validators_control_refresh_or_one_full_refetch() {
    let (origin, edge) = spawn_pair().await;
    let c = client();
    for (name, returned_tag, refresh) in [
        ("strong-match", Some("\"audit-v1\""), true),
        ("weak-match", Some("W/\"audit-v1\""), true),
        ("strong-mismatch", Some("\"different\""), false),
        ("weak-mismatch", Some("W/\"different\""), false),
        ("absent-validator", None, false),
    ] {
        let path = format!("/audit/{name}");
        let url = format!("{}{path}", edge.base);
        origin.state.program(&format!("audit-etag:{name}"), "on");
        origin
            .state
            .program(&format!("audit-cc:{name}"), "public, max-age=0");
        origin
            .state
            .program(&format!("audit-body-value:{name}"), "OLD");
        assert_eq!(
            c.get(&url).send().await.unwrap().text().await.unwrap(),
            "OLD"
        );
        origin
            .state
            .program(&format!("audit-status:{name}"), "conditional");
        origin
            .state
            .program(&format!("audit-cc:{name}"), "public, max-age=60");
        if let Some(tag) = returned_tag {
            origin
                .state
                .program(&format!("audit-response-etag:{name}"), tag);
        } else {
            origin.state.program(&format!("audit-etag:{name}"), "off");
        }
        origin.state.program(
            &format!("audit-body-value:{name}"),
            if refresh { "OLD" } else { "NEW" },
        );
        let response = c.get(&url).send().await.unwrap();
        assert_eq!(response.status(), 200);
        assert!(cache_status(&response).contains(if refresh {
            "fwd-status=304"
        } else {
            "fwd-status=200"
        }));
        let expected = if refresh { "OLD" } else { "NEW" };
        assert_eq!(response.text().await.unwrap(), expected);
        assert_eq!(origin.state.hits(&format!("{path}#conditional-request")), 1);
        assert_eq!(origin.state.hits(&path), if refresh { 2 } else { 3 });
        let hit = c.get(&url).send().await.unwrap();
        assert!(cache_status(&hit).contains("hit"));
        assert_eq!(hit.text().await.unwrap(), expected);
        assert_eq!(origin.state.hits(&path), if refresh { 2 } else { 3 });
    }
}

#[tokio::test]
async fn an_unusable_304_followed_by_another_304_stops_without_a_retry_loop() {
    let (origin, edge) = spawn_pair().await;
    let c = client();
    let name = "always-304";
    let url = format!("{}/audit/{name}", edge.base);
    origin.state.program("audit-etag:always-304", "on");
    origin
        .state
        .program("audit-cc:always-304", "public, max-age=0");
    c.get(&url).send().await.unwrap().bytes().await.unwrap();
    origin.state.program("audit-status:always-304", "304");
    origin
        .state
        .program("audit-response-etag:always-304", "\"unrelated\"");
    assert_eq!(c.get(&url).send().await.unwrap().status(), 502);
    assert_eq!(origin.state.hits("/audit/always-304"), 3);
}

#[tokio::test]
async fn forced_refresh_retires_no_store_responses_with_or_without_validators() {
    let (origin, edge) = spawn_pair().await;
    let c = client();
    for name in ["with-validator", "without-validator"] {
        let path = format!("/audit/{name}");
        let url = format!("{}{path}", edge.base);
        origin.state.program(
            &format!("audit-etag:{name}"),
            if name == "with-validator" {
                "on"
            } else {
                "off"
            },
        );
        origin
            .state
            .program(&format!("audit-cc:{name}"), "public, max-age=60");
        origin
            .state
            .program(&format!("audit-body-value:{name}"), "OLD");
        assert_eq!(
            c.get(&url).send().await.unwrap().text().await.unwrap(),
            "OLD"
        );
        origin
            .state
            .program(&format!("audit-cc:{name}"), "no-store");
        origin
            .state
            .program(&format!("audit-body-value:{name}"), "NEW");
        assert_eq!(
            c.get(&url)
                .header("cache-control", "no-cache")
                .send()
                .await
                .unwrap()
                .text()
                .await
                .unwrap(),
            "NEW"
        );
        let following = c.get(&url).send().await.unwrap();
        assert!(!cache_status(&following).contains("; hit"));
        assert_eq!(following.text().await.unwrap(), "NEW");
        assert_eq!(origin.state.hits(&path), 3);
    }
}

// Exercise the real background HTTP exchange and wait for its flight's
// completion. An origin counter alone does not prove cache processing ended.
#[tokio::test]
async fn completed_background_schema_change_retires_obsolete_selection() {
    for (new_vary, remains) in [("", true), ("x-account", false), ("cookie", false)] {
        let origin = spawn_origin().await;
        origin.state.program("audit-status:schema", "conditional");
        origin.state.program("audit-etag:schema", "on");
        origin.state.program("audit-vary:schema", new_vary);
        origin
            .state
            .program("audit-cc:schema", "public, max-age=60");
        let cli =
            Cli::try_parse_from(["radis-edge", "--origin", &origin.addr.to_string()]).unwrap();
        let state = EdgeState::new(Config::from_cli(cli).unwrap());
        let key = radis_edge::key::cache_key("GET", "app.example", "/audit/schema");
        let mut headers = HeaderMap::new();
        headers.insert("etag", HeaderValue::from_static("\"audit-v1\""));
        headers.insert(
            "cache-control",
            HeaderValue::from_static("public, max-age=0, stale-while-revalidate=60"),
        );
        let entry = StoredResponse {
            status: 200,
            headers,
            body: Bytes::from_static(b"SHARED"),
            is_head: false,
            authorization_used: false,
            stored_at: Instant::now(),
            initial_age: Duration::ZERO,
            ttl: Duration::ZERO,
            swr: Some(Duration::from_secs(60)),
            sie: None,
            must_revalidate: false,
            requires_validation: false,
            groups: vec![],
        };
        let fetch = state.cache.begin_fetch(&key);
        assert_eq!(
            state
                .cache
                .store(&key, &HeaderMap::new(), &VarySpec::None, entry, &fetch),
            Admission::Admitted
        );
        drop(fetch);
        let Lookup::Hit(hit) = state.cache.lookup(&key, &HeaderMap::new()) else {
            panic!("missing initial response")
        };
        let flight_key = FlightKey::Variant(key.clone(), hit.vary.clone(), hit.selector.clone());
        revalidate::spawn(
            Arc::clone(&state),
            Job {
                key: key.clone(),
                vary: hit.vary,
                selector: hit.selector,
                host: "app.example".into(),
                path_and_query: "/audit/schema".into(),
                is_head: false,
                stale: hit.entry,
            },
        );
        let Join::Wait(flight) = state.collapser.join(&flight_key) else {
            panic!("background flight not started")
        };
        let outcome = tokio::time::timeout(Duration::from_secs(10), flight.wait())
            .await
            .unwrap();
        assert_eq!(origin.state.hits("/audit/schema#304"), 1);
        let mut bob = HeaderMap::new();
        bob.insert("x-account", HeaderValue::from_static("bob"));
        match state.cache.lookup(&key, &bob) {
            Lookup::Hit(hit) if remains => {
                assert_eq!(outcome, Outcome::Stored);
                assert_eq!(hit.usability, Usability::Fresh);
            }
            Lookup::Miss if !remains => {}
            other => panic!("unexpected selection after Vary {new_vary:?}: {other:?}"),
        }
    }
}
