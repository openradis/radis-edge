//! Raw TCP origin regressions: exercise bytes a normal HTTP server will not emit.
mod support;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

type Requests = Arc<Mutex<Vec<Vec<u8>>>>;
struct RawOrigin {
    addr: std::net::SocketAddr,
    requests: Requests,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for RawOrigin {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn origin(responses: Vec<Vec<u8>>) -> RawOrigin {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let requests: Requests = Arc::default();
    let seen = requests.clone();
    let task = tokio::spawn(async move {
        let responses = Arc::new(responses);
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let responses = responses.clone();
            let seen = seen.clone();
            tokio::spawn(async move {
                loop {
                    let mut request = Vec::new();
                    let mut byte = [0];
                    while !request.ends_with(b"\r\n\r\n") {
                        if stream.read_exact(&mut byte).await.is_err() {
                            return;
                        }
                        request.push(byte[0]);
                        assert!(request.len() < 65536);
                    }
                    let n = {
                        let mut seen = seen.lock().unwrap();
                        let n = seen.len();
                        seen.push(request);
                        n
                    };
                    let response = &responses[n.min(responses.len() - 1)];
                    // An empty response simulates a connection dying after the
                    // origin received the request: mutation success is unknown.
                    if response.is_empty() {
                        return;
                    }
                    if stream.write_all(response).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    RawOrigin {
        addr,
        requests,
        task,
    }
}
fn response(headers: &[u8], body: &str) -> Vec<u8> {
    let mut out = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n", body.len()).into_bytes();
    out.extend_from_slice(headers);
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(body.as_bytes());
    out
}
async fn edge(origin: &RawOrigin) -> support::Edge {
    support::spawn_edge_at(origin.addr, support::EdgeOptions::default()).await
}
fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap()
}
async fn raw(edge: &support::Edge, request: &[u8]) -> Vec<u8> {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut stream = TcpStream::connect(edge.base.trim_start_matches("http://"))
            .await
            .unwrap();
        stream.write_all(request).await.unwrap();
        let mut bytes = Vec::new();
        stream.read_to_end(&mut bytes).await.unwrap();
        bytes
    })
    .await
    .unwrap()
}
#[tokio::test]
async fn obs_text_does_not_hide_private_or_connection_options() {
    let origin=origin(vec![response(b"Cache-Control: private, max-age=300, ext=\xff\r\nConnection: X-Secret, \xff\r\nX-Secret: hidden\r\n", "personal")]).await;
    let edge = edge(&origin).await;
    let c = client();
    for _ in 0..2 {
        let r = c.get(format!("{}/r", edge.base)).send().await.unwrap();
        assert!(!r.headers().contains_key("x-secret"));
        assert_eq!(r.text().await.unwrap(), "personal");
    }
    assert_eq!(origin.requests.lock().unwrap().len(), 2);
}
#[tokio::test]
async fn folded_fields_are_unfolded_before_forwarding_and_policy_parsing() {
    let origin = origin(vec![response(
        b"Cache-Control: max-age=300,\r\n\tprivate\r\nX-Folded: one\r\n two\r\n",
        "personal",
    )])
    .await;
    let edge = edge(&origin).await;
    for _ in 0..2 {
        let bytes = raw(
            &edge,
            b"GET /r HTTP/1.1\r\nHost: example.org\r\nConnection: close\r\n\r\n",
        )
        .await;
        let text = String::from_utf8_lossy(&bytes).to_lowercase();
        assert!(text.starts_with("http/1.1 200"), "{text}");
        assert!(
            text.lines()
                .any(|line| line.split_whitespace().collect::<Vec<_>>()
                    == ["x-folded:", "one", "two"]),
            "{text}"
        );
        assert!(!text.contains("\r\n\t"));
    }
    assert_eq!(origin.requests.lock().unwrap().len(), 2);
}
#[tokio::test]
async fn edge_owned_validation_also_normalizes_folds() {
    let origin = origin(vec![
        response(b"Cache-Control: max-age=0\r\nETag: \"a\"\r\n", "old"),
        response(
            b"Cache-Control: max-age=300,\r\n private\r\nX-Folded: one\r\n two\r\n",
            "new",
        ),
    ])
    .await;
    let edge = edge(&origin).await;
    let c = client();
    c.get(format!("{}/r", edge.base))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    let r = c.get(format!("{}/r", edge.base)).send().await.unwrap();
    assert_eq!(
        r.headers()["x-folded"]
            .to_str()
            .unwrap()
            .split_whitespace()
            .collect::<Vec<_>>(),
        ["one", "two"]
    );
    assert_eq!(r.text().await.unwrap(), "new");
    c.get(format!("{}/r", edge.base))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(origin.requests.lock().unwrap().len(), 3);
}
#[tokio::test]
async fn transfer_codings_are_never_replayed_as_content() {
    for (coding, status) in [("gzip, chunked", 502), ("chunked", 200)] {
        let origin=origin(vec![format!("HTTP/1.1 200 OK\r\nTransfer-Encoding: {coding}\r\nCache-Control: max-age=300\r\n\r\n5\r\nhello\r\n0\r\n\r\n").into_bytes()]).await;
        let edge = edge(&origin).await;
        let c = client();
        for _ in 0..2 {
            let r = c.get(format!("{}/r", edge.base)).send().await.unwrap();
            assert_eq!(r.status(), status);
            let body = r.text().await.unwrap();
            if status == 200 {
                assert_eq!(body, "hello");
            }
        }
        assert_eq!(
            origin.requests.lock().unwrap().len(),
            if status == 200 { 1 } else { 2 }
        );
    }
}
#[tokio::test]
async fn a_weak_etag_mismatch_cannot_be_overridden_by_matching_last_modified() {
    let origin=origin(vec![
        response(b"Cache-Control: max-age=0\r\nETag: W/\"old\"\r\nLast-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\n","old"),
        b"HTTP/1.1 304 Not Modified\r\nETag: W/\"new\"\r\nLast-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\nCache-Control: max-age=300\r\n\r\n".to_vec(),
        response(b"Cache-Control: max-age=300\r\nETag: W/\"new\"\r\n","new")]).await;
    let edge = edge(&origin).await;
    let c = client();
    let url = format!("{}/r", edge.base);
    assert_eq!(
        c.get(&url).send().await.unwrap().text().await.unwrap(),
        "old"
    );
    assert_eq!(
        c.get(&url).send().await.unwrap().text().await.unwrap(),
        "new"
    );
    assert_eq!(origin.requests.lock().unwrap().len(), 3);
}
#[tokio::test]
async fn a_post_received_on_a_reused_connection_is_not_resent() {
    let origin = origin(vec![
        response(b"Cache-Control: no-store\r\n", "warm"),
        vec![],
        response(b"", "resent"),
    ])
    .await;
    let edge = edge(&origin).await;
    let c = client();
    let url = format!("{}/r", edge.base);
    c.get(&url).send().await.unwrap().bytes().await.unwrap();
    let r = c.post(&url).send().await.unwrap();
    assert_eq!(r.status(), 502);
    assert_eq!(
        origin.requests.lock().unwrap().len(),
        2,
        "POST replayed after receipt"
    );
}
#[tokio::test]
async fn invalid_lengths_and_unsupported_request_codings_are_rejected() {
    for (fields, expected) in [
        ("Content-Length: +3\r\n", 400),
        ("Content-Length: -0\r\n", 400),
        ("Transfer-Encoding: x, chunked\r\n", 501),
        ("Content-Length: 0\r\n", 200),
    ] {
        let origin = origin(vec![response(b"", "ok")]).await;
        let edge = edge(&origin).await;
        let bytes = raw(
            &edge,
            format!(
                "POST /r HTTP/1.1\r\nHost: example.org\r\nConnection: close\r\n{fields}\r\nabc"
            )
            .as_bytes(),
        )
        .await;
        assert!(
            String::from_utf8_lossy(&bytes).starts_with(&format!("HTTP/1.1 {expected}")),
            "{fields}: {:?}",
            String::from_utf8_lossy(&bytes)
        );
        assert_eq!(
            origin.requests.lock().unwrap().len(),
            usize::from(expected == 200)
        );
    }
}
#[tokio::test]
async fn a_signed_origin_content_length_is_a_bad_gateway() {
    let origin = origin(vec![
        b"HTTP/1.1 200 OK\r\nContent-Length: +3\r\n\r\nabc".to_vec(),
    ])
    .await;
    let edge = edge(&origin).await;
    let r = client()
        .get(format!("{}/r", edge.base))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 502);
}
#[tokio::test]
async fn upstream_cache_status_survives_storage() {
    let origin=origin(vec![response(b"Cache-Control: max-age=300\r\nCache-Status: upstream; hit\r\nProxy-Authentication-Info: secret\r\n","ok")]).await;
    let edge = edge(&origin).await;
    let c = client();
    for _ in 0..2 {
        let r = c.get(format!("{}/r", edge.base)).send().await.unwrap();
        let statuses: Vec<_> = r.headers().get_all("cache-status").iter().collect();
        assert!(statuses.iter().any(|v| v.as_bytes() == b"upstream; hit"));
        assert!(!r.headers().contains_key("proxy-authentication-info"));
        r.bytes().await.unwrap();
    }
    assert_eq!(origin.requests.lock().unwrap().len(), 1);
}
#[tokio::test]
async fn upstream_version_is_the_edges_version() {
    let origin = origin(vec![response(b"", "ok")]).await;
    let edge = edge(&origin).await;
    raw(
        &edge,
        b"GET /r HTTP/1.0\r\nHost: example.org\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(origin.requests.lock().unwrap()[0].starts_with(b"GET /r HTTP/1.1\r\n"));
}
#[tokio::test]
async fn non_utf8_targets_are_rejected_before_lossy_cache_key_conversion() {
    let origin = origin(vec![response(b"", "unexpected")]).await;
    let edge = edge(&origin).await;
    let bytes = raw(
        &edge,
        b"GET /\xff HTTP/1.1\r\nHost: example.org\r\nConnection: close\r\n\r\n",
    )
    .await;
    assert!(bytes.starts_with(b"HTTP/1.1 400"));
    assert!(origin.requests.lock().unwrap().is_empty());
}
#[tokio::test]
async fn status_head_has_get_metadata_without_a_body() {
    let origin = origin(vec![response(b"", "unexpected")]).await;
    let edge = edge(&origin).await;
    let r = client()
        .head(format!("{}/.well-known/radis/status", edge.base))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.headers()["content-type"], "application/json");
    assert!(r.bytes().await.unwrap().is_empty());
    assert!(origin.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn unexposed_invalidation_does_not_claim_forwarding() {
    let origin = origin(vec![response(b"", "unexpected")]).await;
    let edge = support::spawn_edge_at(
        origin.addr,
        support::EdgeOptions {
            auth_token: None,
            ..Default::default()
        },
    )
    .await;
    let r = client()
        .post(format!("{}/.well-known/radis/invalidate", edge.base))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 404);
    assert!(!support::cache_status(&r).contains("fwd="));
    assert!(origin.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_private_obs_text_response_cannot_be_shared_between_users() {
    let fields = b"Cache-Control: max-age=300\r\nCache-Control: private, extension=\xff\r\n";
    let origin = origin(vec![
        response(fields, "user-one"),
        response(fields, "user-two"),
    ])
    .await;
    let edge = edge(&origin).await;
    let c = client();
    for user in ["user-one", "user-two"] {
        let r = c
            .get(format!("{}/private", edge.base))
            .header("x-user", user)
            .send()
            .await
            .unwrap();
        assert_eq!(
            r.text().await.unwrap(),
            user,
            "private response crossed requests"
        );
    }
    assert_eq!(origin.requests.lock().unwrap().len(), 2);
}
