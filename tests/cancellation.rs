//! Bounded socket-disconnect and incomplete-body checks against a real edge.
//! Recovery may wait for the configured I/O/queue deadline; immediate
//! cancellation of an origin handler is not an edge guarantee.
mod support;

use std::io::Write;
use std::net::{Shutdown, TcpStream};
use std::time::Duration;

use support::{Edge, EdgeOptions, cache_status, eventually, spawn_edge, spawn_origin};

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap()
}

fn request_socket(edge: &Edge, path: &str) -> TcpStream {
    let address = edge.base.strip_prefix("http://").unwrap();
    let mut socket = TcpStream::connect(address).unwrap();
    write!(socket, "GET {path} HTTP/1.1\r\nHost: {address}\r\n\r\n").unwrap();
    socket
}

fn disconnect(socket: TcpStream) {
    socket.shutdown(Shutdown::Both).unwrap();
    drop(socket);
}

async fn admission_reply(socket: &mut tokio::net::TcpStream) -> String {
    use tokio::io::AsyncReadExt;
    let mut bytes = Vec::new();
    while !bytes.ends_with(b"\r\n\r\n") {
        let mut byte = [0];
        socket.read_exact(&mut byte).await.unwrap();
        bytes.push(byte[0]);
        assert!(bytes.len() < 16 * 1024, "bounded local response header");
    }
    String::from_utf8(bytes).unwrap()
}

fn asynchronous(socket: TcpStream) -> tokio::net::TcpStream {
    socket.set_nonblocking(true).unwrap();
    tokio::net::TcpStream::from_std(socket).unwrap()
}

fn bounded_options() -> EdgeOptions {
    EdgeOptions {
        origin_max_inflight: Some(1),
        origin_max_queued: Some(4),
        origin_queue_wait_ms: Some(2000),
        origin_io_timeout_ms: Some(500),
        ..EdgeOptions::default()
    }
}

#[tokio::test]
async fn disconnected_fill_releases_waiters_and_origin_capacity() {
    let origin = spawn_origin().await;
    origin
        .state
        .program("audit-cc:cancel-fill", "public, max-age=60");
    origin.state.close_gate("audit-full:cancel-fill");
    let edge = spawn_edge(&origin, bounded_options()).await;
    let c = client();
    let leader = request_socket(&edge, "/audit/cancel-fill");
    eventually("leader at origin", Duration::from_secs(5), || async {
        origin.state.hits("/audit/cancel-fill") == 1
    })
    .await;
    let waiter = tokio::spawn({
        let c = c.clone();
        let url = format!("{}/audit/cancel-fill", edge.base);
        async move { c.get(url).send().await.unwrap() }
    });
    disconnect(leader);
    let unrelated = c.get(format!("{}/hit", edge.base)).send().await.unwrap();
    assert_eq!(
        unrelated.status(),
        200,
        "cancelled fill must not strand the sole origin permit"
    );
    origin.state.open_gate("audit-full:cancel-fill");
    let response = tokio::time::timeout(Duration::from_secs(5), waiter)
        .await
        .unwrap()
        .unwrap();
    // The origin was still gated while the unrelated request waited for
    // capacity. The follower may therefore have exhausted its own I/O
    // deadline too. That 502 is a bounded failure, not a stranded waiter.
    assert!(matches!(response.status().as_u16(), 200 | 502));
    response.bytes().await.unwrap();
    let recovered = c
        .get(format!("{}/audit/cancel-fill", edge.base))
        .send()
        .await
        .unwrap();
    assert_eq!(recovered.status(), 200);
    let body = recovered.bytes().await.unwrap();
    assert!(
        std::str::from_utf8(&body)
            .unwrap()
            .contains("cancel-fill:status=200")
    );
    let hits = origin.state.hits("/audit/cancel-fill");
    let cached = c
        .get(format!("{}/audit/cancel-fill", edge.base))
        .send()
        .await
        .unwrap();
    assert!(cache_status(&cached).contains("hit"));
    assert_eq!(cached.bytes().await.unwrap(), body);
    assert_eq!(origin.state.hits("/audit/cancel-fill"), hits);
}

#[tokio::test]
async fn disconnected_validation_releases_origin_capacity() {
    let origin = spawn_origin().await;
    origin
        .state
        .program("audit-status:cancel-validation", "conditional");
    origin.state.program("audit-etag:cancel-validation", "on");
    origin
        .state
        .program("audit-cc:cancel-validation", "public, max-age=0");
    let edge = spawn_edge(&origin, bounded_options()).await;
    let c = client();
    c.get(format!("{}/audit/cancel-validation", edge.base))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    origin
        .state
        .close_gate("audit-conditional:cancel-validation");
    let socket = request_socket(&edge, "/audit/cancel-validation");
    eventually(
        "conditional exchange held",
        Duration::from_secs(5),
        || async {
            origin
                .state
                .hits("/audit/cancel-validation#conditional-ready")
                == 1
        },
    )
    .await;
    disconnect(socket);
    let unrelated = c.get(format!("{}/hit", edge.base)).send().await.unwrap();
    assert_eq!(
        unrelated.status(),
        200,
        "disconnected validation cannot strand the origin permit"
    );
    origin
        .state
        .open_gate("audit-conditional:cancel-validation");
    let next = c
        .get(format!("{}/audit/cancel-validation", edge.base))
        .send()
        .await
        .unwrap();
    assert_eq!(next.status(), 200);
    assert!(
        next.text()
            .await
            .unwrap()
            .contains("cancel-validation:status=200")
    );
}

#[tokio::test]
async fn disconnected_queued_request_expires_without_contacting_origin() {
    let origin = spawn_origin().await;
    origin.state.close_gate("audit-full:queue-leader");
    let edge = spawn_edge(
        &origin,
        EdgeOptions {
            origin_max_queued: Some(1),
            origin_queue_wait_ms: Some(2000),
            origin_io_timeout_ms: Some(10000),
            ..bounded_options()
        },
    )
    .await;
    let c = client();
    let leader = request_socket(&edge, "/audit/queue-leader");
    eventually("leader at origin", Duration::from_secs(5), || async {
        origin.state.hits("/audit/queue-leader") == 1
    })
    .await;
    let contender_started = std::time::Instant::now();
    let mut a = asynchronous(request_socket(&edge, "/audit/queue-cancel-a"));
    let mut b = asynchronous(request_socket(&edge, "/audit/queue-cancel-b"));
    // Sending a request first does not prove the edge schedules it first.
    // Exactly one of these distinct keys can queue; the other must receive
    // Full. Read either response, then disconnect the *other* connection.
    // The longer fixture deadline leaves time to observe that phase on CI;
    // it is not a change to the runtime's deadline or recovery assertion.
    let (a_rejected, reply) = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::select! {
            reply = admission_reply(&mut a) => (true, reply),
            reply = admission_reply(&mut b) => (false, reply),
        }
    })
    .await
    .unwrap();
    assert!(reply.starts_with("HTTP/1.1 503"), "{reply}");
    assert!(reply.contains("origin-admission-full"), "{reply}");
    let queued = if a_rejected {
        drop(a);
        b
    } else {
        drop(b);
        a
    };
    match queued.try_read(&mut [0]) {
        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
        other => panic!("queued connection answered before cancellation: {other:?}"),
    }
    assert!(
        contender_started.elapsed() < Duration::from_secs(2),
        "setup must identify the queued connection before its deadline"
    );
    disconnect(queued.into_std().unwrap());
    eventually(
        "a new request can occupy the released queue position",
        Duration::from_secs(5),
        || {
            let c = c.clone();
            let url = format!("{}/audit/queue-probe", edge.base);
            async move {
                let r = c.get(url).send().await.unwrap();
                // The public status JSON intentionally omits admission
                // counters. This response instead proves that the probe
                // acquired the one queue slot, then exhausted its own
                // deadline while the original leader was still held.
                r.status() == 503 && cache_status(&r).contains("origin-admission-timeout")
            }
        },
    )
    .await;
    assert_eq!(origin.state.hits("/audit/queue-cancel-a"), 0);
    assert_eq!(origin.state.hits("/audit/queue-cancel-b"), 0);
    assert_eq!(origin.state.hits("/audit/queue-probe"), 0);
    origin.state.open_gate("audit-full:queue-leader");
    let response = c.get(format!("{}/hit", edge.base)).send().await.unwrap();
    assert_eq!(response.status(), 200);
    disconnect(leader);
}

#[tokio::test]
async fn truncated_origin_bodies_are_not_cached_and_capacity_recovers() {
    let origin = spawn_origin().await;
    origin
        .state
        .program("audit-cc:truncated", "public, max-age=60");
    origin.state.program("audit-truncate:truncated", "yes");
    let edge = spawn_edge(&origin, bounded_options()).await;
    let c = client();
    for attempt in 1..=2 {
        let before = origin.state.hits("/audit/truncated");
        let result = c.get(format!("{}/audit/truncated", edge.base)).send().await;
        if let Ok(response) = result {
            assert!(
                !cache_status(&response).contains("hit"),
                "an incomplete representation must never be served as a hit"
            );
            if response.status() == 200 {
                assert!(
                    response.bytes().await.is_err(),
                    "truncated representation must not complete successfully"
                );
            } else {
                assert_eq!(response.status(), 502);
            }
        }
        let after = origin.state.hits("/audit/truncated");
        assert!(
            after > before,
            "attempt {attempt} must contact the origin instead of reusing a truncated body"
        );
        // Pingora may retry an upstream connection; the public contract
        // does not promise one origin attempt for each failed client read.
        eprintln!("truncated attempt {attempt}: origin requests {before} -> {after}");
        assert_eq!(
            c.get(format!("{}/hit", edge.base))
                .send()
                .await
                .unwrap()
                .status(),
            200
        );
    }
    origin.state.program("audit-truncate:truncated", "no");
    let before_repair = origin.state.hits("/audit/truncated");
    let recovered = c
        .get(format!("{}/audit/truncated", edge.base))
        .send()
        .await
        .unwrap();
    assert_eq!(recovered.status(), 200);
    assert!(!cache_status(&recovered).contains("hit"));
    let full = recovered.bytes().await.unwrap();
    let after_repair = origin.state.hits("/audit/truncated");
    assert!(after_repair > before_repair);
    assert!(
        std::str::from_utf8(&full)
            .unwrap()
            .contains("truncated:status=200")
    );
    let cached = c
        .get(format!("{}/audit/truncated", edge.base))
        .send()
        .await
        .unwrap();
    assert!(cache_status(&cached).contains("hit"));
    assert_eq!(cached.bytes().await.unwrap(), full);
    assert_eq!(origin.state.hits("/audit/truncated"), after_repair);
}
