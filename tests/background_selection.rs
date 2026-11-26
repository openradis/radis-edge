//! Order the lookup/leadership race explicitly, using the existing HTTP origin.
//! A delayed stale-hit job must not repeat a completed refresh or resurrect an
//! entry that was removed while it waited to acquire leadership.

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

fn setup(origin: &support::Origin, path: &str) -> (Arc<EdgeState>, Job) {
    let cli = Cli::try_parse_from(["radis-edge", "--origin", &origin.addr.to_string()]).unwrap();
    let state = EdgeState::new(Config::from_cli(cli).unwrap());
    let key = radis_edge::key::cache_key("GET", "app.example", path);
    let mut headers = HeaderMap::new();
    headers.insert(
        "cache-control",
        HeaderValue::from_static("public, max-age=0, stale-while-revalidate=300"),
    );
    headers.insert("etag", HeaderValue::from_static("\"selection-v1\""));
    let entry = StoredResponse {
        status: 200,
        headers,
        body: Bytes::from_static(b"selection-v1"),
        is_head: false,
        authorization_used: false,
        stored_at: Instant::now(),
        initial_age: Duration::ZERO,
        ttl: Duration::ZERO,
        swr: Some(Duration::from_secs(300)),
        sie: None,
        must_revalidate: false,
        requires_validation: false,
        groups: vec!["g:selection".into()],
    };
    let fetch = state.cache.begin_fetch(&key);
    assert_eq!(
        state
            .cache
            .store(&key, &HeaderMap::new(), &VarySpec::None, entry, &fetch),
        Admission::Admitted
    );
    let Lookup::Hit(hit) = state.cache.lookup(&key, &HeaderMap::new()) else {
        panic!("the initial response must be stored");
    };
    assert_eq!(hit.usability, Usability::StaleWhileRevalidate);
    let job = Job {
        key,
        vary: hit.vary,
        selector: hit.selector,
        host: "app.example".into(),
        path_and_query: path.into(),
        is_head: false,
        stale: hit.entry,
    };
    (state, job)
}

async fn refresh_and_wait(state: &Arc<EdgeState>, job: &Job) -> Option<Outcome> {
    let flight = FlightKey::Variant(job.key.clone(), job.vary.clone(), job.selector.clone());
    revalidate::spawn(Arc::clone(state), job.clone());
    // These tests use a current-thread runtime. No spawned refresh can run
    // between spawn and join, so this observes whether work was scheduled.
    match state.collapser.join(&flight) {
        Join::Wait(flight) => Some(
            tokio::time::timeout(Duration::from_secs(10), flight.wait())
                .await
                .expect("the local refresh must complete"),
        ),
        Join::Lead(guard) => {
            drop(guard);
            None
        }
    }
}

async fn delayed_job_after_refresh(path: &str, conditional: bool) {
    let origin = support::spawn_origin().await;
    let (state, delayed) = setup(&origin, path);

    // Two clients selected the same stale entry. One refresh finishes
    // before the second client gets to spawn its already-selected job.
    assert_eq!(
        refresh_and_wait(&state, &delayed).await,
        Some(Outcome::Stored)
    );
    assert_eq!(origin.state.hits(path), 1);
    if conditional {
        assert_eq!(origin.state.hits(&format!("{path}#304")), 1);
        assert_eq!(
            origin.state.seen_header(path, "if-none-match").as_deref(),
            Some("\"selection-v1\"")
        );
    }
    let Lookup::Hit(refreshed) = state.cache.lookup(&delayed.key, &HeaderMap::new()) else {
        panic!("the refresh must store its result");
    };
    assert_eq!(refreshed.usability, Usability::Fresh);

    let outcome = refresh_and_wait(&state, &delayed).await;
    assert_eq!(
        origin.state.hits(path),
        1,
        "a job selected before the completed refresh must not contact the origin again"
    );
    assert_eq!(outcome, None);
    let Lookup::Hit(current) = state.cache.lookup(&delayed.key, &HeaderMap::new()) else {
        panic!("the refreshed representation must remain stored");
    };
    assert!(Arc::ptr_eq(&current.entry, &refreshed.entry));
}

#[tokio::test]
async fn a_delayed_stale_hit_does_not_repeat_a_completed_200_refresh() {
    delayed_job_after_refresh("/hit", false).await;
}

#[tokio::test]
async fn a_delayed_stale_hit_does_not_repeat_a_completed_304_refresh() {
    delayed_job_after_refresh("/cond/selection", true).await;
}

#[tokio::test]
async fn a_delayed_stale_hit_does_not_refresh_an_invalidated_or_removed_entry() {
    for remove in [false, true] {
        let origin = support::spawn_origin().await;
        let (state, delayed) = setup(&origin, "/hit");
        if remove {
            assert!(state.cache.remove(&delayed.key));
        } else {
            assert!(state.cache.invalidate_key(&delayed.key));
        }
        let outcome = refresh_and_wait(&state, &delayed).await;
        assert_eq!(origin.state.hits("/hit"), 0);
        assert_eq!(outcome, None);
        match state.cache.lookup(&delayed.key, &HeaderMap::new()) {
            Lookup::Miss => assert!(remove),
            Lookup::Hit(hit) => {
                assert!(!remove);
                assert!(hit.invalidated);
            }
            Lookup::VaryMiss { .. } => panic!("this response has no variants"),
        }
    }
}

#[tokio::test]
async fn a_failed_refresh_can_be_retried_for_the_same_stale_entry() {
    let origin = support::spawn_origin().await;
    let (state, job) = setup(&origin, "/sie");
    origin.state.start_failing();
    for expected in 1..=2 {
        assert_eq!(refresh_and_wait(&state, &job).await, Some(Outcome::Failed));
        assert_eq!(origin.state.hits("/sie"), expected);
    }
    // Rejecting superseded jobs must not latch out a later real attempt.
    let Lookup::Hit(hit) = state.cache.lookup(&job.key, &HeaderMap::new()) else {
        panic!("failed refreshes must keep the stale response");
    };
    assert!(Arc::ptr_eq(&hit.entry, &job.stale));
    assert_eq!(hit.usability, Usability::StaleWhileRevalidate);
}

#[tokio::test]
async fn a_new_stale_representation_needs_a_new_observation() {
    let origin = support::spawn_origin().await;
    let path = "/gated-swr/selection";
    let (state, delayed) = setup(&origin, path);
    assert_eq!(
        refresh_and_wait(&state, &delayed).await,
        Some(Outcome::Stored)
    );
    let Lookup::Hit(hit) = state.cache.lookup(&delayed.key, &HeaderMap::new()) else {
        panic!("the replacement must be stored");
    };
    assert_eq!(hit.usability, Usability::StaleWhileRevalidate);
    assert!(!Arc::ptr_eq(&hit.entry, &delayed.stale));
    assert_eq!(refresh_and_wait(&state, &delayed).await, None);
    assert_eq!(origin.state.hits(path), 1);

    // max-age=0 legitimately permits the next request to trigger a refresh.
    // It must select the new entry, with that entry's validators and body.
    let next = Job {
        stale: hit.entry,
        ..delayed
    };
    assert_eq!(refresh_and_wait(&state, &next).await, Some(Outcome::Stored));
    assert_eq!(origin.state.hits(path), 2);
}
