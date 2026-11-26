//! The out-of-band endpoint's graceful close (owner decision 2, 2 October
//! 2026).
//!
//! §5.2 says the endpoint ignores a body and never requires one. The edge
//! therefore answers from the header block alone, then — only because
//! closing a socket with unread bytes makes the kernel reset it (RFC 9112
//! §9.6) — discards what the client is still sending, within a bounded
//! graceful-close budget: one absolute two-second deadline, at most 1 MiB of
//! discarded body, at most 64 connections doing so at once. The budget is
//! connection cleanup, not origin work: it holds no cache lock, no flight
//! and no origin permit, and it never invites a body with `100 Continue`.
//! None of these numbers is part of the profile.

mod support;

use std::time::{Duration, Instant};

use support::{Edge, EdgeOptions, counter, spawn_edge, spawn_origin, spawn_pair, status};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// The reference edge's documented graceful-close budget (README, §5.2 row).
const LINGER: Duration = Duration::from_secs(2);
const DISCARD_BYTES: usize = 1 << 20;
const CONCURRENT_DRAINS: usize = 64;

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap()
}

fn authority(edge: &Edge) -> &str {
    edge.base.strip_prefix("http://").unwrap()
}

/// An authenticated, well-formed invalidation request head with `framing`
/// lines added (each ending in CRLF).
fn invalidation_head(edge: &Edge, group: &str, framing: &str) -> String {
    format!(
        "POST /.well-known/radis/invalidate HTTP/1.1\r\n\
         Host: {}\r\n\
         Authorization: Bearer {}\r\n\
         Cache-Group-Invalidation: \"{group}\"\r\n\
         RADIS-Invalidation-Origin: \"{}\"\r\n\
         {framing}\
         \r\n",
        authority(edge),
        edge.token.as_deref().unwrap(),
        edge.origin()
    )
}

/// Read until the end of the first response head.
async fn read_head(stream: &mut TcpStream) -> String {
    let mut head = Vec::new();
    let mut byte = [0_u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        let n = tokio::time::timeout(Duration::from_secs(5), stream.read(&mut byte))
            .await
            .expect("the answer must not wait for the body")
            .expect("read the answer");
        assert_eq!(n, 1, "closed before a complete head: {head:?}");
        head.push(byte[0]);
    }
    String::from_utf8_lossy(&head).to_ascii_lowercase()
}

/// How long until the edge closes `stream` (EOF or reset), polling with
/// short reads so a reset is seen as soon as it arrives.
async fn time_to_close(stream: &mut TcpStream, give_up: Duration) -> Option<Duration> {
    let started = Instant::now();
    let mut buf = [0_u8; 1024];
    while started.elapsed() < give_up {
        match tokio::time::timeout(Duration::from_millis(50), stream.read(&mut buf)).await {
            Ok(Ok(0)) | Ok(Err(_)) => return Some(started.elapsed()),
            Ok(Ok(_)) | Err(_) => {}
        }
    }
    None
}

/// Keep writing one body byte every `every` until the write fails.
fn trickle(
    mut writer: tokio::net::tcp::OwnedWriteHalf,
    every: Duration,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            if writer.write_all(b"x").await.is_err() {
                return;
            }
            tokio::time::sleep(every).await;
        }
    })
}

#[tokio::test]
async fn a_trickling_body_cannot_hold_the_connection_past_one_absolute_deadline() {
    // A deadline that restarted on every received byte would let a client
    // sending one byte every 100 ms hold the connection forever.
    let (_origin, edge) = spawn_pair().await;
    let stream = TcpStream::connect(authority(&edge)).await.unwrap();
    let (mut reader, mut writer) = stream.into_split();
    writer
        .write_all(invalidation_head(&edge, "trickle", "Content-Length: 1000000\r\n").as_bytes())
        .await
        .unwrap();
    writer.write_all(b"x").await.unwrap();
    let mut stream_head = Vec::new();
    let mut byte = [0_u8; 1];
    while !stream_head.ends_with(b"\r\n\r\n") {
        let n = tokio::time::timeout(Duration::from_secs(5), reader.read(&mut byte))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(n, 1);
        stream_head.push(byte[0]);
    }
    let head = String::from_utf8_lossy(&stream_head).to_ascii_lowercase();
    assert!(head.starts_with("http/1.1 204"), "{head:?}");
    assert!(head.contains("\r\nconnection: close\r\n"), "{head:?}");
    let answered = Instant::now();
    let writer = trickle(writer, Duration::from_millis(100));

    let mut buf = [0_u8; 64];
    let closed = loop {
        match tokio::time::timeout(Duration::from_millis(50), reader.read(&mut buf)).await {
            Ok(Ok(0)) | Ok(Err(_)) => break Some(answered.elapsed()),
            Ok(Ok(n)) => panic!("bytes after the answer: {:?}", &buf[..n]),
            Err(_) if answered.elapsed() > LINGER * 3 => break None,
            Err(_) => {}
        }
    };
    writer.abort();
    let closed = closed.expect("a trickling client held the connection open");
    assert!(
        closed <= LINGER + Duration::from_millis(750),
        "closed {closed:?} after the answer; the budget is {LINGER:?}"
    );
    assert!(
        closed >= LINGER - Duration::from_millis(250),
        "closed after {closed:?}: the graceful close did not wait for the sender"
    );
}

#[tokio::test]
async fn a_body_beyond_the_discard_bound_is_not_read_to_its_end() {
    // Time alone bounds neither bandwidth nor the bytes a fast sender can
    // make the edge read: a loopback client can push far more than the
    // budget within two seconds. Past 1 MiB the edge stops discarding.
    let (_origin, edge) = spawn_pair().await;
    let c = client();
    let large = vec![b'x'; 16 << 20];
    let mut stream = TcpStream::connect(authority(&edge)).await.unwrap();
    stream
        .write_all(
            invalidation_head(
                &edge,
                "large",
                &format!("Content-Length: {}\r\n", large.len()),
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let started = Instant::now();
    let wrote = tokio::time::timeout(Duration::from_secs(10), stream.write_all(&large))
        .await
        .expect("the write neither finished nor failed");
    assert!(
        wrote.is_err(),
        "the edge read and discarded a 16 MiB body; its bound is {DISCARD_BYTES} bytes"
    );
    assert!(
        started.elapsed() < LINGER,
        "the bound, not the deadline, ended the discard: {:?}",
        started.elapsed()
    );
    // Cutting the body short does not undo the invalidation.
    assert_eq!(counter(&status(&c, &edge).await, "invalidations"), 1);
}

#[tokio::test]
async fn a_body_at_the_discard_bound_is_read_and_the_answer_survives() {
    // Positive control for the bound above: exactly 1 MiB — the body limit
    // the documented front-layer recipes enforce — is larger than loopback
    // socket buffering, and is discarded in full, so the client's write
    // completes and it reads the whole `204`.
    let (_origin, edge) = spawn_pair().await;
    let body = vec![b'x'; DISCARD_BYTES];
    let mut stream = TcpStream::connect(authority(&edge)).await.unwrap();
    stream
        .write_all(
            invalidation_head(
                &edge,
                "at-bound",
                &format!("Content-Length: {}\r\n", body.len()),
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    stream
        .write_all(&body)
        .await
        .expect("a body within the bound must not be reset");
    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut response))
        .await
        .expect("closed after the body")
        .expect("no reset after a fully discarded body");
    let text = String::from_utf8_lossy(&response).to_ascii_lowercase();
    assert!(text.starts_with("http/1.1 204"), "{text:?}");
    assert_eq!(text.matches("http/1.1 ").count(), 1, "{text:?}");
}

#[tokio::test]
async fn no_100_continue_invites_a_body_the_endpoint_ignores() {
    // RFC 9110 §10.1.1: a server that does not want the content can answer
    // without `100 Continue`. The final answer comes from the header block,
    // the client never sends its body, and the close still respects the
    // deadline.
    let (_origin, edge) = spawn_pair().await;
    let c = client();
    let mut stream = TcpStream::connect(authority(&edge)).await.unwrap();
    stream
        .write_all(
            invalidation_head(
                &edge,
                "expect",
                "Content-Length: 5\r\nExpect: 100-continue\r\n",
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    let head = read_head(&mut stream).await;
    assert!(
        head.starts_with("http/1.1 204"),
        "the first thing written must be the final answer: {head:?}"
    );
    assert!(head.contains("\r\nconnection: close\r\n"), "{head:?}");
    assert_eq!(counter(&status(&c, &edge).await, "invalidations"), 1);
    let closed = time_to_close(&mut stream, LINGER * 3)
        .await
        .expect("the connection must close without the body");
    assert!(closed <= LINGER + Duration::from_millis(750), "{closed:?}");
    let mut rest = Vec::new();
    let _ = stream.read_to_end(&mut rest).await;
    assert!(
        !String::from_utf8_lossy(&rest).contains("100 Continue"),
        "{rest:?}"
    );
}

#[tokio::test]
async fn at_most_sixty_four_connections_share_the_graceful_close_budget() {
    // Each draining connection is bounded in time and bytes; the number of
    // them is bounded too, so a crowd of slow senders cannot hold an
    // unbounded number of sockets open. Past the bound a connection is
    // answered and closed at once.
    let (_origin, edge) = spawn_pair().await;
    let mut lingering = Vec::new();
    for i in 0..CONCURRENT_DRAINS {
        let mut stream = TcpStream::connect(authority(&edge)).await.unwrap();
        stream
            .write_all(
                invalidation_head(&edge, &format!("crowd-{i}"), "Content-Length: 1000\r\n")
                    .as_bytes(),
            )
            .await
            .unwrap();
        stream.write_all(b"x").await.unwrap();
        let head = read_head(&mut stream).await;
        assert!(head.starts_with("http/1.1 204"), "{i}: {head:?}");
        lingering.push(stream);
    }
    let filled = Instant::now();

    let mut extra = TcpStream::connect(authority(&edge)).await.unwrap();
    extra
        .write_all(invalidation_head(&edge, "one-more", "Content-Length: 1000\r\n").as_bytes())
        .await
        .unwrap();
    extra.write_all(b"x").await.unwrap();
    let head = read_head(&mut extra).await;
    assert!(head.starts_with("http/1.1 204"), "{head:?}");
    let closed = time_to_close(&mut extra, LINGER * 3)
        .await
        .expect("the extra connection was never closed");
    assert!(
        closed < Duration::from_millis(500),
        "with {CONCURRENT_DRAINS} connections draining, another one lingered {closed:?}"
    );
    assert!(
        filled.elapsed() < LINGER - Duration::from_millis(500),
        "the crowd took too long to assemble for this check to mean anything"
    );
    // The crowd is still inside its own budget: the extra connection was
    // turned away by the concurrency bound, not by a deadline.
    let still_open = time_to_close(&mut lingering[0], Duration::from_millis(100)).await;
    assert!(still_open.is_none(), "the first drain already ended");
}

#[tokio::test]
async fn draining_holds_no_cache_lock_flight_or_origin_permit() {
    // The graceful close is connection cleanup, not origin work. With an
    // origin budget of one request, a drain in progress must not stand in
    // the way of a cold fetch, a cache hit, or another invalidation.
    let origin = spawn_origin().await;
    let edge = spawn_edge(
        &origin,
        EdgeOptions {
            origin_max_inflight: Some(1),
            origin_max_queued: Some(1),
            origin_queue_wait_ms: Some(100),
            ..EdgeOptions::default()
        },
    )
    .await;
    let c = client();
    assert_eq!(
        c.get(format!("{}/grouped/1", edge.base))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );

    let stream = TcpStream::connect(authority(&edge)).await.unwrap();
    let (mut reader, mut writer) = stream.into_split();
    writer
        .write_all(invalidation_head(&edge, "article:1", "Content-Length: 1000000\r\n").as_bytes())
        .await
        .unwrap();
    writer.write_all(b"x").await.unwrap();
    let mut head = Vec::new();
    let mut byte = [0_u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        reader.read_exact(&mut byte).await.unwrap();
        head.push(byte[0]);
    }
    assert!(head.starts_with(b"HTTP/1.1 204"));
    let writer = trickle(writer, Duration::from_millis(100));
    let drain_started = Instant::now();

    // A cold fetch needs the single origin permit.
    let cold = tokio::time::timeout(
        Duration::from_secs(1),
        c.get(format!("{}/grouped/2", edge.base)).send(),
    )
    .await
    .expect("a cold fetch waited on the drain")
    .unwrap();
    assert_eq!(cold.status(), 200);
    assert!(support::cache_status(&cold).contains("fwd=miss"));
    // A hit needs the store.
    let hit = tokio::time::timeout(
        Duration::from_secs(1),
        c.get(format!("{}/grouped/2", edge.base)).send(),
    )
    .await
    .expect("a cache hit waited on the drain")
    .unwrap();
    assert!(support::cache_status(&hit).starts_with("radis-edge; hit"));
    // Another invalidation needs the cache lock and the endpoint.
    let other = tokio::time::timeout(
        Duration::from_secs(1),
        c.post(format!("{}/.well-known/radis/invalidate", edge.base))
            .header("authorization", "Bearer test-token")
            .header("cache-group-invalidation", "\"article:2\"")
            .header(
                "radis-invalidation-origin",
                format!("\"{}\"", edge.origin()),
            )
            .send(),
    )
    .await
    .expect("an invalidation waited on the drain")
    .unwrap();
    assert_eq!(other.status(), 204);
    assert!(
        drain_started.elapsed() < LINGER - Duration::from_millis(200),
        "the checks above must run while the drain is still in progress"
    );
    writer.abort();
}
