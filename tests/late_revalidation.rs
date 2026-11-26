//! A rejected late validation may discard only the representation it validated.
//! An explicit no-cache request can refill a key while an older validation runs.
mod support;

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use clap::Parser;
use http::{HeaderMap, HeaderName, HeaderValue};
use radis_edge::cache::{Lookup, StoredResponse, Usability};
use radis_edge::collapse::{FlightKey, Join, Outcome};
use radis_edge::config::{Cli, Config};
use radis_edge::policy::RequestFacts;
use radis_edge::revalidate::{self, Job};
use radis_edge::state::EdgeState;
use radis_edge::validation::{self, NotModified, Replacement};
use support::{EdgeOptions, cache_status, eventually, spawn_edge, spawn_origin};

fn headers(fields: &[(&str, &str)]) -> HeaderMap {
    fields
        .iter()
        .fold(HeaderMap::new(), |mut out, (name, value)| {
            out.insert(
                HeaderName::from_bytes(name.as_bytes()).unwrap(),
                HeaderValue::from_str(value).unwrap(),
            );
            out
        })
}

fn store(state: &EdgeState, key: &str, body: &'static [u8], stale: bool) -> Arc<StoredResponse> {
    store_with_vary(state, key, body, stale, None)
}

fn store_with_vary(
    state: &EdgeState,
    key: &str,
    body: &'static [u8],
    stale: bool,
    vary: Option<&str>,
) -> Arc<StoredResponse> {
    let cc = if stale {
        "public, max-age=0, stale-while-revalidate=60"
    } else {
        "public, max-age=60"
    };
    let mut fresh = headers(&[("cache-control", cc), ("etag", "\"audit-v1\"")]);
    if let Some(vary) = vary {
        fresh.insert("vary", HeaderValue::from_str(vary).unwrap());
    }
    let fetch = state.cache.begin_fetch(key);
    assert_eq!(
        validation::store_replacement(
            state,
            key,
            &HeaderMap::new(),
            RequestFacts::default(),
            false,
            &fresh,
            Bytes::from_static(body),
            &fetch,
        ),
        Replacement::Stored
    );
    let Lookup::Hit(hit) = state.cache.lookup(key, &HeaderMap::new()) else {
        panic!("stored response must be selectable");
    };
    hit.entry
}

fn setup(origin: &str) -> Arc<EdgeState> {
    let cli =
        Cli::try_parse_from(["radis-edge", "--origin", origin, "--max-entries", "1"]).unwrap();
    EdgeState::new(Config::from_cli(cli).unwrap())
}

fn rejected_validation(fields: &[(&str, &str)], replaced: bool) {
    let state = setup("127.0.0.1:9");
    let key = "GET http://app.example/a";
    let old = store(&state, key, b"old", true);
    let Lookup::Hit(hit) = state.cache.lookup(key, &HeaderMap::new()) else {
        panic!("initial entry missing");
    };
    let validating = state.cache.begin_fetch(key);
    let newer = if replaced {
        store(&state, "GET http://app.example/other", b"other", false);
        assert!(matches!(
            state.cache.lookup(key, &HeaderMap::new()),
            Lookup::Miss
        ));
        Some(store(&state, key, b"new", false))
    } else {
        None
    };
    let result = validation::apply_not_modified(
        &state,
        key,
        &hit.selector,
        &old,
        &{
            let mut fresh = headers(fields);
            fresh.insert("etag", HeaderValue::from_static("\"audit-v1\""));
            fresh
        },
        false,
        &validating,
    );
    if let Some(newer) = newer {
        let Lookup::Hit(current) = state.cache.lookup(key, &HeaderMap::new()) else {
            panic!("the late rejected 304 evicted its replacement");
        };
        assert!(Arc::ptr_eq(&current.entry, &newer));
        assert_eq!(current.usability, Usability::Fresh);
        assert_eq!(current.entry.body, "new");
        assert!(matches!(result, NotModified::Superseded), "got {result:?}");
    } else {
        assert!(matches!(result, NotModified::Dropped(_)));
        assert!(matches!(
            state.cache.lookup(key, &HeaderMap::new()),
            Lookup::Miss
        ));
    }
}

#[test]
fn late_no_store_304_does_not_remove_a_newer_representation() {
    rejected_validation(&[("cache-control", "no-store")], true);
}

#[test]
fn late_unusable_vary_304_does_not_remove_a_newer_representation() {
    rejected_validation(&[("vary", "*")], true);
}

#[test]
fn late_malformed_groups_304_does_not_remove_a_newer_representation() {
    rejected_validation(&[("cache-groups", "\"unterminated")], true);
}

#[test]
fn a_late_rejection_cannot_remove_an_equal_selector_under_a_new_vary_schema() {
    let state = setup("127.0.0.1:9");
    let key = "GET http://app.example/a";
    let old = store_with_vary(&state, key, b"old", true, Some("x-old"));
    let Lookup::Hit(selected) = state.cache.lookup(key, &HeaderMap::new()) else {
        panic!("initial entry missing");
    };
    let fetch = state.cache.begin_fetch(key);
    let newer = store_with_vary(&state, key, b"new", false, Some("x-new"));
    let Lookup::Hit(replacement) = state.cache.lookup(key, &HeaderMap::new()) else {
        panic!("replacement missing");
    };
    assert_eq!(
        selected.selector, replacement.selector,
        "both record one absent value"
    );
    assert_ne!(selected.vary, replacement.vary);
    assert!(matches!(
        validation::apply_not_modified(
            &state,
            key,
            &selected.selector,
            &old,
            &headers(&[("cache-control", "no-store"), ("etag", "\"audit-v1\"")]),
            false,
            &fetch,
        ),
        NotModified::Superseded
    ));
    let Lookup::Hit(current) = state.cache.lookup(key, &HeaderMap::new()) else {
        panic!("late rejection removed the new schema's entry");
    };
    assert!(Arc::ptr_eq(&current.entry, &newer));
}

#[test]
fn a_rejected_304_still_removes_the_representation_it_validated() {
    for fields in [
        [("cache-control", "no-store")],
        [("vary", "*")],
        [("cache-groups", "\"unterminated")],
    ] {
        rejected_validation(&fields, false);
    }
}

#[tokio::test]
async fn background_late_rejection_preserves_an_evicted_then_refilled_key() {
    background_rejection(true, false, true).await;
}

#[tokio::test]
async fn background_uncacheable_200_preserves_a_newer_representation() {
    background_rejection(false, false, true).await;
}

#[tokio::test]
async fn background_oversized_200_preserves_a_newer_representation() {
    background_rejection(false, true, true).await;
}

#[tokio::test]
async fn background_rejected_200_still_removes_its_current_representation() {
    background_rejection(false, false, false).await;
    background_rejection(false, true, false).await;
}

async fn background_rejection(conditional: bool, oversized: bool, replaced: bool) {
    let origin = spawn_origin().await;
    let cli = Cli::try_parse_from([
        "radis-edge",
        "--origin",
        &origin.addr.to_string(),
        "--max-entries",
        "1",
        "--max-body-bytes",
        if oversized { "32" } else { "1024" },
    ])
    .unwrap();
    let state = EdgeState::new(Config::from_cli(cli).unwrap());
    let path = "/audit/late-background";
    origin.state.program("audit-etag:late-background", "on");
    let key = radis_edge::key::cache_key("GET", "app.example", path);
    store(&state, &key, b"old", true);
    let Lookup::Hit(hit) = state.cache.lookup(&key, &HeaderMap::new()) else {
        panic!("initial entry missing");
    };
    origin.state.program(
        "audit-status:late-background",
        if conditional { "conditional" } else { "200" },
    );
    origin.state.program(
        "audit-cc:late-background",
        if oversized {
            "public, max-age=60"
        } else {
            "no-store"
        },
    );
    let gate = if conditional {
        "audit-conditional:late-background"
    } else {
        "audit-full:late-background"
    };
    origin.state.close_gate(gate);
    let flight_key = FlightKey::Variant(key.clone(), hit.vary.clone(), hit.selector.clone());
    revalidate::spawn(
        Arc::clone(&state),
        Job {
            key: key.clone(),
            vary: hit.vary,
            selector: hit.selector,
            host: "app.example".into(),
            path_and_query: path.into(),
            is_head: false,
            stale: hit.entry,
        },
    );
    let Join::Wait(flight) = state.collapser.join(&flight_key) else {
        panic!("background refresh must own its variant flight");
    };
    eventually(
        "old refresh response is gated",
        Duration::from_secs(5),
        || async { origin.state.hits(path) == 1 },
    )
    .await;
    let newer = if replaced {
        store(&state, "GET http://app.example/other", b"other", false);
        Some(store(&state, &key, b"new", false))
    } else {
        None
    };
    origin.state.open_gate(gate);
    let outcome = tokio::time::timeout(Duration::from_secs(5), flight.wait())
        .await
        .unwrap();
    assert_eq!(
        origin.state.hits(&format!("{path}#304")),
        u64::from(conditional)
    );
    if let Some(newer) = newer {
        let Lookup::Hit(current) = state.cache.lookup(&key, &HeaderMap::new()) else {
            panic!("late background rejection evicted the newer response");
        };
        assert!(Arc::ptr_eq(&current.entry, &newer));
        assert_eq!(current.entry.body, "new");
        assert_eq!(outcome, Outcome::Stored);
    } else {
        assert!(matches!(
            state.cache.lookup(&key, &HeaderMap::new()),
            Lookup::Miss
        ));
        assert_eq!(outcome, Outcome::Uncacheable);
    }
}

#[tokio::test]
async fn foreground_late_rejection_preserves_a_live_refilled_response() {
    foreground_rejection(true).await;
}

#[tokio::test]
async fn foreground_late_no_store_200_preserves_a_live_refilled_response() {
    foreground_rejection(false).await;
}

#[tokio::test]
async fn a_schema_refetch_rejecting_storage_still_removes_its_current_family() {
    let origin = spawn_origin().await;
    let edge = spawn_edge(&origin, EdgeOptions::default()).await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let url = format!("{}/audit/schema-no-store", edge.base);
    origin
        .state
        .program("audit-status:schema-no-store", "conditional");
    origin.state.program("audit-etag:schema-no-store", "on");
    origin
        .state
        .program("audit-cc:schema-no-store", "public, max-age=60");
    client
        .get(&url)
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    origin.state.program("audit-vary:schema-no-store", "x-view");
    origin.state.close_gate("audit-conditional:schema-no-store");
    let validating = tokio::spawn({
        let client = client.clone();
        let url = url.clone();
        async move {
            client
                .get(url)
                .header("cache-control", "no-cache")
                .send()
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
        }
    });
    eventually(
        "304 captured its changed schema",
        Duration::from_secs(5),
        || async {
            origin
                .state
                .hits("/audit/schema-no-store#conditional-ready")
                == 1
        },
    )
    .await;
    // The 304 remains storable, but the immediate unconditional fetch says
    // this resource may no longer be stored. The previously fresh entry
    // must not survive just because the second exchange lacks validators.
    origin.state.program("audit-cc:schema-no-store", "no-store");
    origin.state.open_gate("audit-conditional:schema-no-store");
    validating.await.unwrap();
    assert_eq!(origin.state.hits("/audit/schema-no-store"), 3);
    let response = client.get(&url).send().await.unwrap();
    assert!(!cache_status(&response).contains("hit"));
    response.bytes().await.unwrap();
    assert_eq!(origin.state.hits("/audit/schema-no-store"), 4);
}

async fn foreground_rejection(conditional: bool) {
    let origin = spawn_origin().await;
    let edge = spawn_edge(
        &origin,
        EdgeOptions {
            max_entries: 1,
            ..EdgeOptions::default()
        },
    )
    .await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let path = "/audit/late-foreground";
    let url = format!("{}{path}", edge.base);
    origin.state.program(
        "audit-status:late-foreground",
        if conditional { "conditional" } else { "200" },
    );
    origin.state.program("audit-etag:late-foreground", "on");
    origin
        .state
        .program("audit-cc:late-foreground", "public, max-age=0");
    client
        .get(&url)
        .header("user-agent", "old")
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    origin.state.program("audit-cc:late-foreground", "no-store");
    origin
        .state
        .close_gate("audit-conditional-request:late-foreground");
    let waiting = tokio::spawn({
        let client = client.clone();
        let url = url.clone();
        async move { client.get(url).send().await.unwrap().bytes().await.unwrap() }
    });
    eventually(
        "old conditional response is gated",
        Duration::from_secs(5),
        || async { origin.state.hits(&format!("{path}#conditional-request")) == 1 },
    )
    .await;
    client
        .get(format!("{}/hit", edge.base))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    origin
        .state
        .program("audit-cc:late-foreground", "public, max-age=60");
    // An ordinary cold request now joins the held validation. An explicit
    // no-cache request independently requires origin validation and can refill.
    let replacement = client
        .get(&url)
        .header("cache-control", "no-cache")
        .header("user-agent", "new")
        .send()
        .await
        .unwrap();
    assert_eq!(replacement.status(), 200);
    assert!(cache_status(&replacement).contains("fwd=request"));
    assert_eq!(
        origin.state.seen_header(path, "cache-control").as_deref(),
        Some("no-cache")
    );
    assert_eq!(
        origin.state.hits(path),
        3,
        "an explicit no-cache request can refill while validation is held"
    );
    let replacement_body = replacement.bytes().await.unwrap();
    assert!(
        std::str::from_utf8(&replacement_body)
            .unwrap()
            .contains("ua=new")
    );
    if !conditional {
        origin
            .state
            .open_gate("audit-conditional-request:late-foreground");
        waiting.await.unwrap();
        let response = client.get(&url).send().await.unwrap();
        assert!(cache_status(&response).contains("hit"));
        assert_eq!(response.bytes().await.unwrap(), replacement_body);
        assert_eq!(origin.state.hits(path), 3);
        return;
    }
    origin.state.close_gate("audit-full:late-foreground");
    origin
        .state
        .open_gate("audit-conditional-request:late-foreground");
    eventually(
        "old request begins its bounded full refetch",
        Duration::from_secs(5),
        || async { origin.state.hits(path) == 4 },
    )
    .await;
    // The full refetch is held, so only the already-installed replacement
    // can satisfy this read. Before the fix it was deleted by the late 304.
    let observed = client
        .get(&url)
        .timeout(Duration::from_secs(1))
        .send()
        .await;
    origin.state.open_gate("audit-full:late-foreground");
    waiting.await.unwrap();
    let response = observed.expect("the newer cached response must remain available");
    assert!(cache_status(&response).contains("hit"));
    assert_eq!(response.bytes().await.unwrap(), replacement_body);
}
