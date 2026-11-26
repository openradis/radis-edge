//! Evicting a stored family cannot split its equivalent live origin flight.
//! A held origin and the edge's collapse deadline give the negative oracle:
//! the follower must time out locally while the original exchange stays held.
mod support;

use std::time::Duration;

use support::{
    Edge, EdgeOptions, cache_status, counter, eventually, spawn_edge, spawn_origin, status,
};

async fn invalidate(client: &reqwest::Client, edge: &Edge, name: &str) {
    let response = client
        .post(format!("{}/.well-known/radis/invalidate", edge.base))
        .bearer_auth(edge.token.as_ref().unwrap())
        .header("cache-group-invalidation", format!("\"audit:{name}\""))
        .header(
            "radis-invalidation-origin",
            format!("\"{}\"", edge.origin()),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 204);
}

async fn held_variant(vary: &str, max_entries: usize, background: bool) {
    let origin = spawn_origin().await;
    let name = "eviction-collapse";
    let path = format!("/audit/{name}");
    let gate = format!("audit-conditional-request:{name}");
    let (old_body, new_body) = if vary.is_empty() {
        ("old", "new")
    } else {
        ("old:x-view=red", "new:x-view=red")
    };
    origin.state.program(&format!("audit-vary:{name}"), vary);
    origin.state.program(&format!("audit-etag:{name}"), "on");
    origin.state.program(&format!("audit-echo:{name}"), vary);
    origin
        .state
        .program(&format!("audit-body-value:{name}"), "old");
    origin.state.program(
        &format!("audit-cc:{name}"),
        if background {
            "public, max-age=0, stale-while-revalidate=60"
        } else {
            "public, max-age=60"
        },
    );
    let edge = spawn_edge(
        &origin,
        EdgeOptions {
            max_entries,
            collapse_wait_ms: Some(250),
            origin_io_timeout_ms: Some(5000),
            ..EdgeOptions::default()
        },
    )
    .await;
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let url = format!("{}{path}", edge.base);
    let warm = client
        .get(&url)
        .header("x-view", "red")
        .send()
        .await
        .unwrap();
    assert_eq!(warm.status(), 200);
    assert_eq!(warm.text().await.unwrap(), old_body);
    assert_eq!(origin.state.hits(&path), 1);

    origin
        .state
        .program(&format!("audit-body-value:{name}"), "new");
    origin
        .state
        .program(&format!("audit-cc:{name}"), "public, max-age=60");
    origin.state.close_gate(&gate);
    let leader = if background {
        let stale = client
            .get(&url)
            .header("x-view", "red")
            .send()
            .await
            .unwrap();
        assert_eq!(stale.status(), 200);
        assert!(cache_status(&stale).contains("stale-while-revalidate"));
        assert_eq!(stale.text().await.unwrap(), old_body);
        None
    } else {
        invalidate(&client, &edge, name).await;
        Some(tokio::spawn({
            let client = client.clone();
            let url = url.clone();
            async move {
                client
                    .get(url)
                    .header("x-view", "red")
                    .send()
                    .await
                    .unwrap()
            }
        }))
    };
    eventually(
        "the variant validation is held at origin",
        Duration::from_secs(5),
        || async { origin.state.hits(&format!("{path}#conditional-request")) == 1 },
    )
    .await;

    // The held variant is the only existing entry. Storing this unrelated
    // resource necessarily evicts it at capacity one. Capacity two runs
    // the same schedule as a no-eviction control.
    let unrelated = client
        .get(format!("{}/hit", edge.base))
        .send()
        .await
        .unwrap();
    assert_eq!(unrelated.status(), 200);
    let unrelated_body = unrelated.text().await.unwrap();
    assert_eq!(
        counter(&status(&client, &edge).await, "entries"),
        max_entries as u64
    );

    let follower = client
        .get(&url)
        .header("x-view", "red")
        .send()
        .await
        .unwrap();
    let reported = cache_status(&follower);
    assert_eq!(
        follower.status(),
        504,
        "a still-held equivalent flight must bound the wait without forwarding: {reported}"
    );
    assert!(reported.contains("collapse-timeout"), "{reported}");
    assert!(
        !reported.contains("collapsed"),
        "a timeout reused no response"
    );
    follower.bytes().await.unwrap();
    assert_eq!(
        origin.state.hits(&path),
        2,
        "only the warm fill and the held validation may have reached this origin path"
    );

    origin.state.open_gate(&gate);
    if let Some(leader) = leader {
        let response = leader.await.unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(response.text().await.unwrap(), new_body);
    }
    // A background refresh may still be storing when this request arrives;
    // it can finish the shared wait, then subsequent requests must hit.
    let recovered = client
        .get(&url)
        .header("x-view", "red")
        .send()
        .await
        .unwrap();
    assert_eq!(recovered.status(), 200);
    assert_eq!(recovered.text().await.unwrap(), new_body);
    let cached = client
        .get(&url)
        .header("x-view", "red")
        .send()
        .await
        .unwrap();
    assert_eq!(cached.status(), 200);
    assert!(cache_status(&cached).contains("hit"));
    assert_eq!(cached.text().await.unwrap(), new_body);
    assert_eq!(origin.state.hits(&path), 2, "recovery must not refetch");

    if max_entries == 2 {
        let unrelated = client
            .get(format!("{}/hit", edge.base))
            .send()
            .await
            .unwrap();
        assert!(cache_status(&unrelated).contains("hit"));
        assert_eq!(unrelated.text().await.unwrap(), unrelated_body);
        assert_eq!(origin.state.hits("/hit"), 1);
    }
}

#[tokio::test]
async fn eviction_keeps_foreground_validation_single_flight() {
    for vary in ["", "x-view"] {
        held_variant(vary, 1, false).await;
    }
}

#[tokio::test]
async fn a_retained_family_is_the_no_eviction_control() {
    for vary in ["", "x-view"] {
        held_variant(vary, 2, false).await;
    }
}

#[tokio::test]
async fn eviction_keeps_background_validation_single_flight() {
    for vary in ["", "x-view"] {
        held_variant(vary, 1, true).await;
    }
}
