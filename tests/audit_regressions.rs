//! Regressions for the September 30 source review and local reproductions.
//! All traffic stays within the existing owned loopback test fixture.
mod support;

use radis_core::{CachePolicy, DeliveryPolicy, seconds};
use std::time::Duration;
use support::{cache_status, eventually, spawn_pair};

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap()
}

async fn await_hits(origin: &support::Origin, path: &str, n: u64) {
    eventually("held origin request", Duration::from_secs(5), || async {
        origin.state.hits(path) >= n
    })
    .await;
}

async fn invalidate(c: &reqwest::Client, edge: &support::Edge, name: &str) {
    let response = c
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

fn program_producer_policy(origin: &support::Origin, name: &str, policy: CachePolicy) {
    let mut headers = http::HeaderMap::new();
    radis_http::emit(&DeliveryPolicy::new(policy), &[], &mut headers);
    origin.state.program(
        &format!("audit-cc:{name}"),
        headers["cache-control"].to_str().unwrap(),
    );
    if let Some(targeted) = headers.get("cdn-cache-control") {
        origin
            .state
            .program(&format!("audit-cdn:{name}"), targeted.to_str().unwrap());
    }
}

#[tokio::test]
async fn a_304_cannot_erase_authenticated_storage_restrictions() {
    for (authenticated_fill, targeted, refreshed_policy, expected_hits) in [
        (true, false, "max-age=60", 3),
        (true, false, "public, max-age=60", 2),
        (true, false, "must-revalidate, max-age=60", 2),
        (true, false, "s-maxage=60", 2),
        (false, false, "max-age=60", 2),
        (true, true, "max-age=60", 3),
        (true, true, "public, max-age=60", 2),
        (false, true, "max-age=60", 2),
    ] {
        let (origin, edge) = spawn_pair().await;
        let c = client();
        let name = "auth-refresh";
        let path = format!("/audit/{name}");
        let url = format!("{}{path}", edge.base);
        let policy_slot = if targeted { "audit-cdn" } else { "audit-cc" };
        if targeted {
            origin
                .state
                .program(&format!("audit-cc:{name}"), "private, max-age=120");
        }
        origin
            .state
            .program(&format!("{policy_slot}:{name}"), "public, max-age=0");
        origin.state.program(&format!("audit-etag:{name}"), "on");
        origin
            .state
            .program(&format!("audit-status:{name}"), "conditional");
        let mut fill = c.get(&url);
        if authenticated_fill {
            fill = fill.bearer_auth("owned-test-credential");
        }
        let response = fill.send().await.unwrap();
        assert_eq!(response.status(), 200);
        response.bytes().await.unwrap();
        origin
            .state
            .program(&format!("{policy_slot}:{name}"), refreshed_policy);
        // Validation carries no Authorization: the restriction belongs to
        // the stored response's original request, not only today's caller.
        let response = c.get(&url).send().await.unwrap();
        assert_eq!(response.status(), 200);
        response.bytes().await.unwrap();
        assert_eq!(
            origin.state.hits(&format!("{path}#304")),
            1,
            "the origin must have received a matching conditional request"
        );
        let response = c.get(&url).send().await.unwrap();
        assert_eq!(response.status(), 200);
        response.bytes().await.unwrap();
        assert_eq!(
            origin.state.hits(&path),
            expected_hits,
            "authenticated fill={authenticated_fill}, targeted={targeted}, refreshed policy={refreshed_policy}"
        );
    }
}

#[tokio::test]
async fn background_304_retains_the_original_authorization_restriction() {
    let (origin, edge) = spawn_pair().await;
    let c = client();
    let name = "auth-background";
    let path = format!("/audit/{name}");
    let url = format!("{}{path}", edge.base);
    origin.state.program(
        &format!("audit-cc:{name}"),
        "public, max-age=0, stale-while-revalidate=60",
    );
    origin.state.program(&format!("audit-etag:{name}"), "on");
    origin
        .state
        .program(&format!("audit-status:{name}"), "conditional");
    c.get(&url)
        .bearer_auth("owned-test-credential")
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    origin
        .state
        .program(&format!("audit-cc:{name}"), "max-age=60");
    let response = c.get(&url).send().await.unwrap();
    assert!(cache_status(&response).contains("stale-while-revalidate"));
    response.bytes().await.unwrap();
    await_hits(&origin, &format!("{path}#304"), 1).await;
    eventually(
        "background update dropped restricted bytes",
        Duration::from_secs(5),
        || async {
            c.get(&url).send().await.unwrap().bytes().await.unwrap();
            origin.state.hits(&path) == 3
        },
    )
    .await;
    assert_eq!(origin.state.hits(&format!("{path}#304")), 1);
}

#[tokio::test]
async fn oversized_age_cannot_make_full_or_conditional_responses_fresh() {
    for conditional in [false, true] {
        let (origin, edge) = spawn_pair().await;
        let c = client();
        let name = "large-age";
        let path = format!("/audit/{name}");
        let url = format!("{}{path}", edge.base);
        if conditional {
            origin.state.program(&format!("audit-etag:{name}"), "on");
            origin
                .state
                .program(&format!("audit-status:{name}"), "conditional");
            origin
                .state
                .program(&format!("audit-cc:{name}"), "public, max-age=0");
            c.get(&url).send().await.unwrap().bytes().await.unwrap();
        }
        origin
            .state
            .program(&format!("audit-cc:{name}"), "public, max-age=60");
        origin
            .state
            .program(&format!("audit-age:{name}"), "18446744073709551616");
        for _ in 0..2 {
            let response = c.get(&url).send().await.unwrap();
            assert_eq!(response.status(), 200);
            response.bytes().await.unwrap();
        }
        assert_eq!(origin.state.hits(&path), if conditional { 3 } else { 2 });
        assert_eq!(
            origin.state.hits(&format!("{path}#304")),
            if conditional { 2 } else { 0 }
        );
    }
}

#[tokio::test]
async fn producer_targeted_revalidation_restriction_survives_an_origin_failure() {
    for restricted in [false, true] {
        let (origin, edge) = spawn_pair().await;
        let c = client();
        let name = "producer-revalidation";
        let mut policy = CachePolicy::public()
            .browser_ttl(seconds(30))
            .shared_ttl(seconds(0))
            .stale_if_error(seconds(60));
        if restricted {
            policy = policy.must_revalidate();
        }
        program_producer_policy(&origin, name, policy);
        let path = format!("/audit/{name}");
        let url = format!("{}{path}", edge.base);
        let first = c.get(&url).send().await.unwrap();
        assert_eq!(first.status(), 200);
        let original = first.text().await.unwrap();
        origin.state.program(&format!("audit-status:{name}"), "503");
        let second = c.get(&url).send().await.unwrap();
        let diagnostic = cache_status(&second);
        assert_eq!(second.status(), if restricted { 503 } else { 200 });
        let body = second.text().await.unwrap();
        if restricted {
            assert_ne!(
                body, original,
                "must-revalidate cannot fall back to old bytes"
            );
        } else {
            assert_eq!(body, original, "the ordinary SIE permission still works");
            assert!(diagnostic.contains("stale-if-error"));
        }
        assert_eq!(origin.state.hits(&path), 2);
    }
}

#[tokio::test]
async fn producer_equal_ttls_preserve_storage_permission_and_private_controls() {
    let private = CachePolicy::private().browser_ttl(seconds(30));
    for (policy, expected_hits) in [
        (private.shared_ttl(seconds(30)), 1),
        (private, 2),
        (private.shared_ttl(seconds(30)).fresh_for(seconds(30)), 2),
        (
            CachePolicy::public()
                .browser_ttl(seconds(30))
                .shared_ttl(seconds(30)),
            1,
        ),
    ] {
        let (origin, edge) = spawn_pair().await;
        let c = client();
        program_producer_policy(&origin, "producer-private", policy);
        let path = "/audit/producer-private";
        let url = format!("{}{path}", edge.base);
        for _ in 0..2 {
            let response = c.get(&url).send().await.unwrap();
            assert_eq!(response.status(), 200);
            response.text().await.unwrap();
        }
        assert_eq!(origin.state.hits(path), expected_hits, "{policy:?}");
    }
}

#[tokio::test]
async fn stale_fallback_is_rechecked_after_origin_failure() {
    for validators in [false, true] {
        for invalidated in [false, true] {
            let (origin, edge) = spawn_pair().await;
            let c = client();
            let name = "fallback";
            let path = "/audit/fallback";
            if validators {
                origin.state.program("audit-etag:fallback", "on");
            }
            let url = format!("{}{path}", edge.base);
            let old = c.get(&url).send().await.unwrap().text().await.unwrap();
            origin.state.program("audit-status:fallback", "503");
            origin.state.close_gate("audit:fallback");
            let pending = tokio::spawn({
                let c = c.clone();
                let url = url.clone();
                async move {
                    let r = c.get(url).send().await.unwrap();
                    (r.status(), cache_status(&r), r.text().await.unwrap())
                }
            });
            await_hits(&origin, path, 2).await;
            assert_eq!(
                origin.state.seen_header(path, "if-none-match").is_some(),
                validators
            );
            if invalidated {
                invalidate(&c, &edge, name).await;
            }
            origin.state.open_gate("audit:fallback");
            let (code, diagnostic, body) = pending.await.unwrap();
            if invalidated {
                assert_eq!(code, 503, "{diagnostic}");
                assert_ne!(body, old);
            } else {
                assert_eq!(code, 200, "the uninvalidated control keeps SIE");
                assert_eq!(body, old);
                assert!(diagnostic.contains("stale-if-error"));
            }
        }
    }
}

#[tokio::test]
async fn error_waiting_does_not_extend_the_stale_window() {
    let (origin, edge) = spawn_pair().await;
    let c = client();
    origin
        .state
        .program("audit-cc:window", "max-age=0, stale-if-error=1");
    let url = format!("{}/audit/window", edge.base);
    c.get(&url).send().await.unwrap().text().await.unwrap();
    origin.state.program("audit-status:window", "503");
    origin.state.close_gate("audit:window");
    let pending = tokio::spawn({
        let c = c.clone();
        async move { c.get(url).send().await.unwrap().status() }
    });
    await_hits(&origin, "/audit/window", 2).await;
    tokio::time::sleep(Duration::from_millis(1100)).await;
    origin.state.open_gate("audit:window");
    assert_eq!(pending.await.unwrap(), 503);
}

#[tokio::test]
async fn exchange_and_body_time_count_for_full_and_conditional_responses() {
    for kind in ["headers", "body", "304"] {
        let (origin, edge) = spawn_pair().await;
        let c = client();
        let url = format!("{}/audit/age", edge.base);
        let mut expected = 1;
        if kind == "304" {
            origin.state.program("audit-etag:age", "on");
            c.get(&url).send().await.unwrap().text().await.unwrap();
            origin.state.program("audit-status:age", "conditional");
            expected = 2;
        }
        origin.state.program("audit-cc:age", "max-age=1");
        let gate = if kind == "body" {
            "audit-body:age"
        } else {
            "audit:age"
        };
        origin.state.close_gate(gate);
        let pending = tokio::spawn({
            let c = c.clone();
            let url = url.clone();
            async move {
                let r = c.get(url).send().await.unwrap();
                let diagnostic = cache_status(&r);
                r.text().await.unwrap();
                diagnostic
            }
        });
        await_hits(&origin, "/audit/age", expected).await;
        tokio::time::sleep(Duration::from_millis(1100)).await;
        origin.state.open_gate(gate);
        let diagnostic = pending.await.unwrap();
        if kind == "304" {
            assert!(diagnostic.contains("fwd-status=304"));
        }
        let next = c.get(url).send().await.unwrap();
        assert!(
            !cache_status(&next).starts_with("radis-edge; hit"),
            "{kind}: {:?}",
            next.headers()
        );
        next.text().await.unwrap();
        assert_eq!(origin.state.hits("/audit/age"), expected + 1, "{kind}");
    }
}

#[tokio::test]
async fn background_refresh_preserves_absent_and_mixed_user_agent_selectors() {
    for other in [false, true] {
        for conditional in [false, true] {
            let (origin, edge) = spawn_pair().await;
            let c = client();
            let vary = if other {
                "User-Agent, X-View"
            } else {
                "User-Agent"
            };
            origin.state.program("audit-vary:variant", vary);
            origin.state.program("audit-etag:variant", "on");
            origin
                .state
                .program("audit-cc:variant", "max-age=0, stale-while-revalidate=60");
            let url = format!("{}/audit/variant", edge.base);
            let get = || c.get(&url).header("x-view", "detail");
            let original = get().send().await.unwrap().text().await.unwrap();
            origin.state.program("audit-cc:variant", "max-age=60");
            if conditional {
                origin.state.program("audit-status:variant", "conditional");
            }
            get().send().await.unwrap().text().await.unwrap();
            eventually(
                "background refresh committed",
                Duration::from_secs(5),
                || async {
                    let r = get().send().await.unwrap();
                    let done = cache_status(&r).starts_with("radis-edge; hit")
                        && !cache_status(&r).contains("stale-while-revalidate");
                    let body = r.text().await.unwrap();
                    if done {
                        assert!(body.contains("ua=<absent>"), "{body}");
                        assert_eq!(body, original);
                    }
                    done
                },
            )
            .await;
            assert_eq!(
                origin.state.seen_header("/audit/variant", "user-agent"),
                None
            );
            if other {
                assert_eq!(
                    origin
                        .state
                        .seen_header("/audit/variant", "x-view")
                        .as_deref(),
                    Some("detail")
                );
            }
            assert_eq!(origin.state.hits("/audit/variant"), 2);
        }
    }
}

/// Served `Age` and `Cache-Status` ttl of the next stored replay.
async fn replay_age(c: &reqwest::Client, url: &str) -> (u64, String) {
    let r = c.get(url).send().await.unwrap();
    let reported = cache_status(&r);
    assert!(reported.starts_with("radis-edge; hit"), "{reported}");
    let age = r.headers()["age"].to_str().unwrap().parse().unwrap();
    let date = r
        .headers()
        .get("date")
        .map(|d| d.to_str().unwrap().to_string());
    r.text().await.unwrap();
    (age, format!("{reported}; replayed Date={date:?}"))
}

#[tokio::test]
async fn a_full_refetch_after_a_mismatched_304_is_aged_from_its_own_response() {
    // RFC 9111 §4.2.3: the stored 200 is aged from *its* Age/Date and
    // receipt time. A first `304` (mismatched validator) on the same
    // logical request must not donate its Age/Date/receipt time to the
    // one unconditional 200 that follows it, in either direction.
    // (first-exchange metadata, replacement metadata, expected age range)
    let cases: [(&str, &str, &str, &str, std::ops::Range<u64>); 7] = [
        // control: one 200 with Age 500 (no 304 first)
        ("control-age", "", "500", "", 500..510),
        // matched 304 fenced by an invalidation, then the proxied full fetch
        ("fenced-age", "", "500", "", 500..510),
        // matched 304 that changes Vary, then the one schema refetch
        ("schema-age", "", "500", "", 500..510),
        // 304 Age absent / Date now, then 200 Age 500: understatement check
        ("mismatch-age", "", "500", "", 500..510),
        // 304 Age 500, then 200 with no Age: overstatement check
        ("mismatch-reverse", "500", "", "", 0..10),
        // 304 Date now, then 200 with Date 500 s in the past
        ("mismatch-date", "", "", "500", 500..510),
        // control for Date: one 200 with Date 500 s in the past
        ("control-date", "", "", "500", 500..510),
    ];
    for (name, first_age, second_age, second_date_ago, expected) in cases {
        let (origin, edge) = spawn_pair().await;
        let c = client();
        let path = format!("/audit/{name}");
        let url = format!("{}{path}", edge.base);
        let set = |slot: &str, value: &str| origin.state.program(&format!("{slot}:{name}"), value);
        set("audit-etag", "on");
        set("audit-cc", "public, max-age=0");
        set("audit-body-value", "OLD");
        assert_eq!(
            c.get(&url).send().await.unwrap().text().await.unwrap(),
            "OLD"
        );

        set("audit-cc", "public, max-age=600");
        set("audit-body-value", "NEW");
        let mismatch = !name.starts_with("control");
        if mismatch {
            // The conditional request is answered 304; for "mismatch" with a
            // different strong validator. One full fetch follows.
            set("audit-status", "conditional");
            if name.starts_with("mismatch") {
                set("audit-response-etag", "\"audit-v2\"");
            }
            if name.starts_with("schema") {
                set("audit-vary", "X-View");
            }
            if name.starts_with("fenced") {
                origin
                    .state
                    .close_gate(&format!("audit-conditional:{name}"));
            }
            set("audit-age", first_age);
            origin.state.close_gate(&format!("audit-full:{name}"));
        } else {
            set("audit-age", second_age);
            set("audit-date-ago", second_date_ago);
        }
        let pending = tokio::spawn({
            let c = c.clone();
            let url = url.clone();
            async move {
                let r = c.get(url).send().await.unwrap();
                let reported = cache_status(&r);
                (reported, r.text().await.unwrap())
            }
        });
        if name.starts_with("fenced") {
            await_hits(&origin, &format!("{path}#conditional-ready"), 1).await;
            invalidate(&c, &edge, name).await;
            origin.state.open_gate(&format!("audit-conditional:{name}"));
        }
        if mismatch {
            await_hits(&origin, &path, 3).await;
            assert_eq!(origin.state.hits(&format!("{path}#304")), 1);
            set("audit-age", second_age);
            set("audit-date-ago", second_date_ago);
            origin.state.open_gate(&format!("audit-full:{name}"));
        }
        let (first_status, body) = pending.await.unwrap();
        assert_eq!(body, "NEW", "{name}: {first_status}");
        let (age, reported) = replay_age(&c, &url).await;
        println!("{name}: replay Age={age} ({reported}); refetch said {first_status}");
        assert!(
            expected.contains(&age),
            "{name}: replayed Age {age} outside {expected:?} ({reported})"
        );
    }
}

/// RFC 9110 §15.2 / RFC 8297: an origin may send one or more interim `103
/// Early Hints` before the final response. A raw loopback origin is used
/// because the counting fixture cannot emit interim responses.
mod early_hints {
    use super::{cache_status, client, eventually};
    use std::collections::HashMap;
    use std::net::SocketAddr;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use support::{EdgeOptions, spawn_edge_at};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::watch;

    use super::support;

    #[derive(Clone, Copy, PartialEq)]
    pub enum Hints {
        Never,
        /// Before every final response.
        Always,
        /// Only from the second request for a path on (edge-owned exchanges).
        AfterFirst,
    }

    pub struct HintingOrigin {
        pub addr: SocketAddr,
        hits: Arc<Mutex<HashMap<String, u64>>>,
        pub release: watch::Sender<bool>,
        /// One permit per `/fail*` 503 response.
        pub failures: Arc<tokio::sync::Semaphore>,
        task: tokio::task::JoinHandle<()>,
    }

    impl Drop for HintingOrigin {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    impl HintingOrigin {
        pub fn hits(&self, path: &str) -> u64 {
            *self.hits.lock().unwrap().get(path).unwrap_or(&0)
        }
    }

    async fn head(socket: &mut TcpStream) -> std::io::Result<String> {
        let mut bytes = Vec::new();
        while !bytes.ends_with(b"\r\n\r\n") {
            let mut byte = [0];
            if socket.read(&mut byte).await? == 0 {
                return Err(std::io::ErrorKind::UnexpectedEof.into());
            }
            bytes.push(byte[0]);
        }
        Ok(String::from_utf8(bytes).unwrap())
    }

    /// `/fresh*`: cacheable 200. `/stale*`: first a stale 200 with an ETag,
    /// then 304 to a matching If-None-Match. `/sie*`: first a stale 200
    /// with stale-if-error and no validator, then a fresh 200. `/swr*`:
    /// first a stale 200 with stale-while-revalidate and an ETag, then 304.
    pub async fn spawn(hints: Hints) -> HintingOrigin {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hits: Arc<Mutex<HashMap<String, u64>>> = Arc::default();
        let (release, released) = watch::channel(true);
        let failures = Arc::new(tokio::sync::Semaphore::new(0));
        let task = tokio::spawn({
            let hits = Arc::clone(&hits);
            let failures = Arc::clone(&failures);
            async move {
                loop {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    let hits = Arc::clone(&hits);
                    let failures = Arc::clone(&failures);
                    let mut released = released.clone();
                    tokio::spawn(async move {
                        while let Ok(request) = head(&mut socket).await {
                            let target = request.split_whitespace().nth(1).unwrap().to_string();
                            let n = {
                                let mut hits = hits.lock().unwrap();
                                let n = hits.entry(target.clone()).or_insert(0);
                                *n += 1;
                                *n
                            };
                            let conditional = request
                                .to_ascii_lowercase()
                                .contains("if-none-match: \"e1\"");
                            if hints == Hints::Always || (hints == Hints::AfterFirst && n > 1) {
                                let interim = b"HTTP/1.1 103 Early Hints\r\nLink: </hint.css>; rel=preload\r\n\r\n";
                                if socket.write_all(interim).await.is_err() {
                                    return;
                                }
                            }
                            if target.starts_with("/fail") {
                                failures.acquire().await.unwrap().forget();
                                let failed = b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 4\r\n\r\ndown";
                                if socket.write_all(failed).await.is_err() {
                                    return;
                                }
                                continue;
                            }
                            let _ = released.wait_for(|open| *open).await;
                            let body = format!("{target}-{n}");
                            let response = if conditional {
                                "HTTP/1.1 304 Not Modified\r\nCache-Control: public, max-age=60\r\nETag: \"e1\"\r\n\r\n".to_string()
                            } else {
                                let cc = match (target.split('/').nth(1), n) {
                                    (Some(t), 1) if t.starts_with("stale") => {
                                        "public, max-age=0\r\nETag: \"e1\""
                                    }
                                    (Some(t), 1) if t.starts_with("sie") => {
                                        "public, max-age=0, stale-if-error=60"
                                    }
                                    (Some(t), 1) if t.starts_with("swr") => {
                                        "public, max-age=0, stale-while-revalidate=60\r\nETag: \"e1\""
                                    }
                                    _ => "public, max-age=60\r\nETag: \"e1\"",
                                };
                                format!(
                                    "HTTP/1.1 200 OK\r\nCache-Control: {cc}\r\nContent-Length: {}\r\n\r\n{body}",
                                    body.len()
                                )
                            };
                            if socket.write_all(response.as_bytes()).await.is_err() {
                                return;
                            }
                        }
                    });
                }
            }
        });
        HintingOrigin {
            addr,
            hits,
            release,
            failures,
            task,
        }
    }

    /// Exactly what the edge writes to one downstream request, read until
    /// EOF or a 3 s quiet period.
    pub async fn raw_get(base: &str, path: &str) -> String {
        let authority = base.strip_prefix("http://").unwrap();
        let mut stream = TcpStream::connect(authority).await.unwrap();
        stream
            .write_all(
                format!("GET {path} HTTP/1.1\r\nHost: {authority}\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .unwrap();
        let mut out = Vec::new();
        let mut buf = [0u8; 4096];
        loop {
            match tokio::time::timeout(Duration::from_secs(3), stream.read(&mut buf)).await {
                Ok(Ok(0)) | Ok(Err(_)) => break,
                Ok(Ok(n)) => out.extend_from_slice(&buf[..n]),
                Err(_) => {
                    out.extend_from_slice(b"<no further bytes for 3s>");
                    break;
                }
            }
        }
        String::from_utf8_lossy(&out).into_owned()
    }

    #[tokio::test]
    async fn early_hints_do_not_cancel_storage_or_collapsing() {
        for hints in [Hints::Never, Hints::Always] {
            let origin = spawn(hints).await;
            let edge = spawn_edge_at(origin.addr, EdgeOptions::default()).await;
            let c = client();
            let url = format!("{}/fresh", edge.base);
            origin.release.send_replace(false);
            let burst: Vec<_> = (0..4)
                .map(|_| {
                    let c = c.clone();
                    let url = url.clone();
                    tokio::spawn(async move {
                        let r = c.get(url).send().await.unwrap();
                        (
                            r.status().as_u16(),
                            cache_status(&r),
                            r.text().await.unwrap(),
                        )
                    })
                })
                .collect();
            eventually(
                "the leader to reach the origin",
                Duration::from_secs(5),
                || async { origin.hits("/fresh") >= 1 },
            )
            .await;
            // Timing: let the burst park (or, if released, reach the origin).
            tokio::time::sleep(Duration::from_millis(500)).await;
            let while_held = origin.hits("/fresh");
            origin.release.send_replace(true);
            let mut statuses = Vec::new();
            for task in burst {
                let (code, reported, _) = task.await.unwrap();
                assert_eq!(code, 200);
                statuses.push(reported);
            }
            let after = c.get(&url).send().await.unwrap();
            let after_status = cache_status(&after);
            after.text().await.unwrap();
            println!(
                "hints={}: origin requests while held={while_held}, total={}, burst={statuses:?}, next={after_status:?}",
                hints == Hints::Always,
                origin.hits("/fresh")
            );
            assert_eq!(
                while_held, 1,
                "four equivalent cold requests, one origin request"
            );
            assert!(
                after_status.starts_with("radis-edge; hit"),
                "{after_status}"
            );
            assert_eq!(origin.hits("/fresh"), 1);
        }
    }

    #[tokio::test]
    async fn early_hints_before_an_edge_owned_exchange_are_not_its_final_response() {
        for hints in [Hints::Never, Hints::AfterFirst] {
            for path in ["/stale", "/sie"] {
                let origin = spawn(hints).await;
                let edge = spawn_edge_at(origin.addr, EdgeOptions::default()).await;
                let c = client();
                let fill = c.get(format!("{}{path}", edge.base)).send().await.unwrap();
                assert_eq!(fill.text().await.unwrap(), format!("{path}-1"));
                // The stored copy is stale: `/stale` validates with
                // If-None-Match, `/sie` refetches through the owned SIE exchange.
                let wire = raw_get(&edge.base, path).await;
                let expected_body = if path == "/stale" {
                    "/stale-1"
                } else {
                    "/sie-2"
                };
                println!(
                    "hints={} {path}: {:?}",
                    hints == Hints::AfterFirst,
                    wire.replace("\r\n", " | ")
                );
                let final_head = wire
                    .split("\r\n\r\n")
                    .find(|part| part.starts_with("HTTP/1.1 ") && !part.starts_with("HTTP/1.1 1"))
                    .unwrap_or("<no final response>")
                    .to_string();
                assert!(
                    final_head.starts_with("HTTP/1.1 200"),
                    "{path}: the client never received a final response: {wire:?}"
                );
                assert!(wire.ends_with(expected_body), "{path}: {wire:?}");
                assert_eq!(origin.hits(path), 2);
            }
        }
    }

    #[tokio::test]
    async fn early_hints_before_a_background_304_still_refresh_the_entry() {
        for hints in [Hints::Never, Hints::AfterFirst] {
            let origin = spawn(hints).await;
            let edge = spawn_edge_at(origin.addr, EdgeOptions::default()).await;
            let c = client();
            let url = format!("{}/swr", edge.base);
            assert_eq!(
                c.get(&url).send().await.unwrap().text().await.unwrap(),
                "/swr-1"
            );
            let stale = c.get(&url).send().await.unwrap();
            assert!(cache_status(&stale).contains("stale-while-revalidate"));
            stale.text().await.unwrap();
            let mut refreshed = false;
            for _ in 0..50 {
                let r = c.get(&url).send().await.unwrap();
                let reported = cache_status(&r);
                r.text().await.unwrap();
                if reported.starts_with("radis-edge; hit") && !reported.contains("stale") {
                    refreshed = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            println!(
                "hints={}: refreshed={refreshed}, origin requests={}",
                hints == Hints::AfterFirst,
                origin.hits("/swr")
            );
            assert!(refreshed, "the background 304 never refreshed the entry");
        }
    }

    #[tokio::test]
    async fn a_5xx_from_the_leader_hands_the_flight_to_one_waiter() {
        // proxy.rs MAX_COLLAPSE_ROUNDS and README "failed": when the origin
        // keeps failing, each round lets exactly one waiter retry. The origin
        // here fails with `503` responses, released one at a time, so the
        // number of waiters that reach it after the first failure is exact.
        let origin = spawn(Hints::Never).await;
        let edge = spawn_edge_at(origin.addr, EdgeOptions::default()).await;
        let c = client();
        let url = format!("{}/fail", edge.base);
        let burst: Vec<_> = (0..6)
            .map(|_| {
                let c = c.clone();
                let url = url.clone();
                tokio::spawn(async move {
                    let r = c.get(url).send().await.unwrap();
                    (r.status().as_u16(), cache_status(&r))
                })
            })
            .collect();
        eventually(
            "the leader to reach the origin",
            Duration::from_secs(5),
            || async { origin.hits("/fail") >= 1 },
        )
        .await;
        // Timing: let the burst park, then fail the leader only.
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(origin.hits("/fail"), 1);
        origin.failures.add_permits(1);
        tokio::time::sleep(Duration::from_millis(300)).await;
        let retried_at_once = origin.hits("/fail") - 1;
        origin.failures.add_permits(64);
        let mut outcomes = Vec::new();
        for task in burst {
            outcomes.push(task.await.unwrap());
        }
        println!(
            "after one 503: {retried_at_once} waiters at the origin at once; total={} outcomes={outcomes:?}",
            origin.hits("/fail")
        );
        assert_eq!(retried_at_once, 1, "one waiter retries per round");
    }
}
