//! An active validation outlives its cached family; eviction must not split it.
mod support;
use std::time::Duration;
use support::{EdgeOptions, eventually, spawn_edge, spawn_origin};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn eviction_during_validation_keeps_one_origin_acquisition() {
    for evict in [false, true] {
        let origin = spawn_origin().await;
        let edge = spawn_edge(
            &origin,
            EdgeOptions {
                max_entries: 1,
                collapse_wait_ms: Some(250),
                ..Default::default()
            },
        )
        .await;
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap();
        let url = format!("{}/cond-gated/a", edge.base);
        assert_eq!(
            client.get(&url).send().await.unwrap().text().await.unwrap(),
            "a-v1"
        );
        client
            .post(format!("http://{}/bump/a", origin.addr))
            .send()
            .await
            .unwrap();
        let invalidated = client
            .post(format!("{}/.well-known/radis/invalidate", edge.base))
            .bearer_auth(edge.token.as_ref().unwrap())
            .header("radis-invalidation-origin", format!("\"{}\"", edge.base))
            .header("cache-group-invalidation", "\"g:a\"")
            .send()
            .await
            .unwrap();
        assert_eq!(invalidated.status(), 204);
        origin.state.close_gate("a");
        let leader = tokio::spawn({
            let c = client.clone();
            let u = url.clone();
            async move { c.get(u).send().await.unwrap().text().await.unwrap() }
        });
        eventually(
            "validation reaches held origin",
            Duration::from_secs(5),
            || async { origin.state.hits("/cond-gated/a") == 2 },
        )
        .await;
        if evict {
            let other = client
                .get(format!("{}/cond-gated/b", edge.base))
                .send()
                .await
                .unwrap();
            assert_eq!(other.text().await.unwrap(), "b-v1");
        }
        // A second client must finish by its collapse deadline without ever
        // reaching the held origin, or wait until release and reuse the fill.
        let follower = tokio::spawn({
            let c = client.clone();
            let u = url.clone();
            async move { c.get(u).send().await.unwrap() }
        });
        // A collapse-timeout response proves the follower reached a live
        // flight. Sleeping or counting leaders alone cannot establish that.
        let response = tokio::time::timeout(Duration::from_secs(3), follower)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response.status(), 504);
        assert!(support::cache_status(&response).contains("collapse-timeout"));
        let held_hits = origin.state.hits("/cond-gated/a");
        origin.state.open_gate("a");
        assert_eq!(leader.await.unwrap(), "a-v2");
        assert_eq!(
            client.get(&url).send().await.unwrap().text().await.unwrap(),
            "a-v2"
        );
        assert_eq!(
            held_hits, 2,
            "evict={evict}: duplicate exchange while validation held"
        );
        assert_eq!(origin.state.hits("/cond-gated/a"), 2);
    }
}
