//! Origin permits cover the upstream exchange, not slow cached-body replay.
//! All sockets belong to this local fixture. The raw error origin observes
//! actual peer closure, rather than inferring it from a suspended handler.
mod support;

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use support::{Edge, EdgeOptions, cache_status, spawn_edge_at};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::watch;
use tokio::task::{JoinHandle, JoinSet};

const BODY_LEN: usize = 8 * 1024 * 1024;

#[derive(Clone, Copy)]
enum ValidationReply {
    Replacement,
    NotModified,
    UnfinishedError,
    TruncatedErrorWithoutValidators,
    UnsolicitedNotModified,
    UncacheableThenTruncatedError,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PeerObservation {
    NoErrorResponse,
    OpenErrorResponse,
    Eof,
    Reset,
    UnexpectedData,
}

struct RawOrigin {
    addr: SocketAddr,
    validations: Arc<AtomicUsize>,
    unrelated: Arc<AtomicUsize>,
    peer: watch::Receiver<PeerObservation>,
    release_uncacheable: watch::Sender<bool>,
    task: JoinHandle<()>,
}

impl Drop for RawOrigin {
    fn drop(&mut self) {
        self.task.abort();
    }
}

// A one-byte header reader deliberately leaves every response-body byte
// unread for the downstream backpressure test. Header limits stay bounded.
async fn header(socket: &mut TcpStream) -> std::io::Result<String> {
    let mut bytes = Vec::new();
    while !bytes.ends_with(b"\r\n\r\n") {
        let mut byte = [0];
        if socket.read(&mut byte).await? == 0 {
            return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof));
        }
        bytes.push(byte[0]);
        assert!(bytes.len() < 16 * 1024, "fixture header too large");
    }
    Ok(String::from_utf8(bytes).unwrap())
}

async fn raw_origin(reply: ValidationReply) -> RawOrigin {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let validations = Arc::new(AtomicUsize::new(0));
    let full_requests = Arc::new(AtomicUsize::new(0));
    let unrelated = Arc::new(AtomicUsize::new(0));
    let (peer_tx, peer) = watch::channel(PeerObservation::NoErrorResponse);
    let (release_uncacheable, released) = watch::channel(false);
    let task = tokio::spawn({
        let validations = Arc::clone(&validations);
        let unrelated = Arc::clone(&unrelated);
        async move {
            let mut sessions = JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let (mut socket, _) = accepted.unwrap();
                        let validations = Arc::clone(&validations);
                        let full_requests = Arc::clone(&full_requests);
                        let unrelated = Arc::clone(&unrelated);
                        let peer = peer_tx.clone();
                        let mut released = released.clone();
                        sessions.spawn(async move {
                            while let Ok(request) = header(&mut socket).await {
                                let lower = request.to_ascii_lowercase();
                                if request.starts_with("GET /other ") {
                                    unrelated.fetch_add(1, Ordering::SeqCst);
                                    socket.write_all(b"HTTP/1.1 200 OK\r\nCache-Control: no-store\r\nContent-Length: 2\r\n\r\nok").await.unwrap();
                                } else if lower.contains("if-none-match: \"large-v1\"")
                                    || (matches!(reply, ValidationReply::TruncatedErrorWithoutValidators | ValidationReply::UnsolicitedNotModified | ValidationReply::UncacheableThenTruncatedError)
                                        && full_requests.fetch_add(1, Ordering::SeqCst) > 0) {
                                    let attempt = validations.fetch_add(1, Ordering::SeqCst);
                                    match reply {
                                        ValidationReply::Replacement => {
                                            let head = format!("HTTP/1.1 200 OK\r\nCache-Control: public, max-age=300\r\nETag: \"large-v2\"\r\nContent-Length: {BODY_LEN}\r\n\r\n");
                                            socket.write_all(head.as_bytes()).await.unwrap();
                                            socket.write_all(&vec![b'y'; BODY_LEN]).await.unwrap();
                                        }

                                        ValidationReply::NotModified | ValidationReply::UnsolicitedNotModified => {
                                            socket.write_all(b"HTTP/1.1 304 Not Modified\r\nCache-Control: public, max-age=60\r\nETag: \"large-v1\"\r\n\r\n").await.unwrap();
                                        }
                                        ValidationReply::UnfinishedError => {
                                            // The declared body remains unsent. Physical EOF/reset
                                            // from this socket is the evidence of upstream discard.
                                            socket.write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 4096\r\n\r\n").await.unwrap();
                                            peer.send_replace(PeerObservation::OpenErrorResponse);
                                            let mut byte = [0];
                                            let observation = match socket.read(&mut byte).await {
                                                Ok(0) => PeerObservation::Eof,
                                                Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => PeerObservation::Reset,
                                                _ => PeerObservation::UnexpectedData,
                                            };
                                            peer.send_replace(observation);
                                            break;
                                        }
                                        ValidationReply::TruncatedErrorWithoutValidators => {
                                            socket.write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 4096\r\n\r\nbad").await.unwrap();
                                            socket.shutdown().await.unwrap();
                                            break;
                                        }
                                        ValidationReply::UncacheableThenTruncatedError => {
                                            if attempt == 0 {
                                                released.wait_for(|open| *open).await.unwrap();
                                                socket.write_all(b"HTTP/1.1 404 Not Found\r\nCache-Control: no-store\r\nContent-Length: 0\r\n\r\n").await.unwrap();
                                            } else {
                                                socket.write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 4096\r\n\r\nbad").await.unwrap();
                                                socket.shutdown().await.unwrap();
                                                break;
                                            }
                                        }
                                    }
                                } else {
                                    assert!(request.starts_with("GET /large "), "unexpected request: {request}");
                                    let etag = if matches!(reply, ValidationReply::Replacement | ValidationReply::NotModified | ValidationReply::UnfinishedError) { "ETag: \"large-v1\"\r\n" } else { "" };
                                    let response = format!(
                                        "HTTP/1.1 200 OK\r\nCache-Control: public, max-age=0, stale-if-error=60\r\n{etag}Content-Length: {BODY_LEN}\r\n\r\n"
                                    );
                                    socket.write_all(response.as_bytes()).await.unwrap();
                                    socket.write_all(&vec![b'x'; BODY_LEN]).await.unwrap();
                                }
                            }
                        });
                    }
                    Some(result) = sessions.join_next(), if !sessions.is_empty() => {
                        result.unwrap();
                    }
                }
            }
        }
    });
    RawOrigin {
        addr,
        validations,
        unrelated,
        peer,
        release_uncacheable,
        task,
    }
}

fn options() -> EdgeOptions {
    EdgeOptions {
        origin_max_inflight: Some(1),
        origin_max_queued: Some(2),
        origin_queue_wait_ms: Some(300),
        origin_io_timeout_ms: Some(5000),
        ..EdgeOptions::default()
    }
}

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap()
}

#[tokio::test]
async fn stale_if_error_survives_a_truncated_503_without_validators() {
    let origin = raw_origin(ValidationReply::TruncatedErrorWithoutValidators).await;
    let edge = spawn_edge_at(origin.addr, options()).await;
    let client = client();
    warm(&client, &edge).await;
    let response = client
        .get(format!("{}/large", edge.base))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert!(cache_status(&response).contains("stale-if-error"));
    let body = response
        .bytes()
        .await
        .expect("complete stale body despite truncated 503");
    assert_eq!(body.len(), BODY_LEN);
    assert!(body.iter().all(|b| *b == b'x'));
    assert_eq!(origin.validations.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn unsolicited_304_without_validators_does_not_grant_freshness() {
    let origin = raw_origin(ValidationReply::UnsolicitedNotModified).await;
    let edge = spawn_edge_at(origin.addr, options()).await;
    let client = client();
    warm(&client, &edge).await;
    for expected in 1..=2 {
        let response = client
            .get(format!("{}/large", edge.base))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        let detail = cache_status(&response);
        let body = response.bytes().await.unwrap();
        assert_eq!(body.len(), BODY_LEN);
        assert!(body.iter().all(|byte| *byte == b'x'));
        assert_eq!(
            origin.validations.load(Ordering::SeqCst),
            expected,
            "an unsolicited 304 cannot turn max-age=0 bytes fresh: {detail}"
        );
    }
}

#[tokio::test]
async fn waiter_after_uncacheable_preserves_complete_stale_error_fallback() {
    let origin = raw_origin(ValidationReply::UncacheableThenTruncatedError).await;
    let edge = spawn_edge_at(origin.addr, options()).await;
    let client = client();
    warm(&client, &edge).await;
    let leader = tokio::spawn({
        let client = client.clone();
        let url = format!("{}/large", edge.base);
        async move { client.get(url).send().await.unwrap() }
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while origin.validations.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("leader reached the gated origin exchange");

    let address = edge.base.strip_prefix("http://").unwrap();
    let mut follower = TcpStream::connect(address).await.unwrap();
    follower
        .write_all(format!("GET /large HTTP/1.1\r\nHost: {address}\r\n\r\n").as_bytes())
        .await
        .unwrap();
    // The binary has no public joined-flight signal. Give its worker a
    // bounded scheduling window after the complete follower request is
    // written, while the origin still cannot finish the leader's flight.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(origin.validations.load(Ordering::SeqCst), 1);
    origin.release_uncacheable.send_replace(true);
    let response = tokio::time::timeout(Duration::from_secs(5), leader)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(response.status(), 404);
    response.bytes().await.unwrap();

    let headers = tokio::time::timeout(Duration::from_secs(5), header(&mut follower))
        .await
        .unwrap()
        .unwrap();
    assert!(headers.starts_with("HTTP/1.1 200"), "{headers}");
    assert!(headers.contains("stale-if-error"), "{headers}");
    let mut body = vec![0; BODY_LEN];
    tokio::time::timeout(Duration::from_secs(5), follower.read_exact(&mut body))
        .await
        .expect("waiter fallback must complete within the client budget")
        .expect("truncated error framing must not truncate the stored representation");
    assert!(body.iter().all(|byte| *byte == b'x'));
    assert_eq!(origin.validations.load(Ordering::SeqCst), 2);
}

async fn warm(client: &reqwest::Client, edge: &Edge) {
    let response = client
        .get(format!("{}/large", edge.base))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let body = response.bytes().await.unwrap();
    assert_eq!(body.len(), BODY_LEN);
    assert!(body.iter().all(|b| *b == b'x'));
}

async fn slow_replay(edge: &Edge) -> (TcpStream, String) {
    let addr = edge.base.strip_prefix("http://").unwrap();
    let socket = TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(4096).unwrap();
    let mut socket = socket.connect(addr.parse().unwrap()).await.unwrap();
    socket
        .write_all(format!("GET /large HTTP/1.1\r\nHost: {addr}\r\n\r\n").as_bytes())
        .await
        .unwrap();
    let headers = tokio::time::timeout(Duration::from_secs(5), header(&mut socket))
        .await
        .unwrap()
        .unwrap();
    assert!(headers.starts_with("HTTP/1.1 200"), "{headers}");
    assert!(
        headers
            .to_ascii_lowercase()
            .contains(&format!("content-length: {BODY_LEN}")),
        "{headers}"
    );
    (socket, headers)
}

#[tokio::test]
async fn completed_304_releases_origin_capacity_before_slow_cached_replay() {
    let origin = raw_origin(ValidationReply::NotModified).await;
    let edge = spawn_edge_at(origin.addr, options()).await;
    let client = client();
    warm(&client, &edge).await;
    let (slow, headers) = slow_replay(&edge).await;
    assert!(headers.contains("fwd-status=304"), "{headers}");
    assert_eq!(origin.validations.load(Ordering::SeqCst), 1);

    let response = client
        .get(format!("{}/other", edge.base))
        .send()
        .await
        .unwrap();
    let status = response.status();
    let detail = cache_status(&response);
    response.bytes().await.unwrap();
    let reached_before_disconnect = origin.unrelated.load(Ordering::SeqCst);
    // Clean up before the assertion so failure does not leave a paused socket.
    drop(slow);
    let recovered = client
        .get(format!("{}/other", edge.base))
        .send()
        .await
        .unwrap();
    assert_eq!(
        recovered.status(),
        200,
        "disconnect must release the permit"
    );
    recovered.bytes().await.unwrap();
    eprintln!(
        "304: unrelated status={status}, cache-status={detail}, origin requests before disconnect={reached_before_disconnect}"
    );
    assert_eq!(
        status, 200,
        "completed 304 must not reserve capacity for local replay: {detail}"
    );
    assert_eq!(reached_before_disconnect, 1);
}

#[tokio::test]
async fn failed_validation_discards_upstream_before_slow_cached_replay() {
    let mut origin = raw_origin(ValidationReply::UnfinishedError).await;
    let edge = spawn_edge_at(origin.addr, options()).await;
    let client = client();
    warm(&client, &edge).await;
    let (slow, headers) = slow_replay(&edge).await;
    assert!(headers.contains("stale-if-error"), "{headers}");
    assert_eq!(origin.validations.load(Ordering::SeqCst), 1);

    let response = client
        .get(format!("{}/other", edge.base))
        .send()
        .await
        .unwrap();
    assert_eq!(
        response.status(),
        200,
        "local replay must not block unrelated origin work"
    );
    response.bytes().await.unwrap();
    assert_eq!(origin.unrelated.load(Ordering::SeqCst), 1);
    let closed_while_replay_paused = tokio::time::timeout(
        Duration::from_secs(1),
        origin
            .peer
            .wait_for(|v| matches!(v, PeerObservation::Eof | PeerObservation::Reset)),
    )
    .await
    .is_ok();
    let before_disconnect = *origin.peer.borrow();
    // On the unfixed source, this disconnect ends write_stored and only
    // then drops the still-owned upstream session. Check that causal control.
    drop(slow);
    tokio::time::timeout(
        Duration::from_secs(5),
        origin
            .peer
            .wait_for(|v| matches!(v, PeerObservation::Eof | PeerObservation::Reset)),
    )
    .await
    .expect("discard must eventually close the actual origin TCP session")
    .unwrap();
    eprintln!(
        "503: unrelated origin request completed while peer state={before_disconnect:?}; after downstream disconnect={:?}",
        *origin.peer.borrow()
    );
    assert!(
        closed_while_replay_paused,
        "unread 503 upstream was still physically open during local replay and unrelated origin work"
    );
}

#[tokio::test]
async fn completed_replacement_releases_flight_and_capacity_before_slow_replay() {
    let origin = raw_origin(ValidationReply::Replacement).await;
    let edge = spawn_edge_at(origin.addr, options()).await;
    let client = client();
    warm(&client, &edge).await;
    let (slow, _) = slow_replay(&edge).await;
    let follower = client
        .get(format!("{}/large", edge.base))
        .send()
        .await
        .unwrap();
    assert_eq!(
        follower.status(),
        200,
        "completed replacement must be available while leader stalls"
    );
    let body = follower.bytes().await.unwrap();
    assert_eq!(body.len(), BODY_LEN);
    assert!(body.iter().all(|byte| *byte == b'y'));
    let other = client
        .get(format!("{}/other", edge.base))
        .send()
        .await
        .unwrap();
    assert_eq!(
        other.status(),
        200,
        "completed origin work must release its permit"
    );
    assert_eq!(other.text().await.unwrap(), "ok");
    assert_eq!(origin.validations.load(Ordering::SeqCst), 1);
    assert_eq!(origin.unrelated.load(Ordering::SeqCst), 1);
    drop(slow);
}
