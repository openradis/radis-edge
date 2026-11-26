//! Bounded recovery after a failed flight (spec §7.1, recovery amendment of
//! 2 October 2026).
//!
//! While one attempt is live, waiters never start a second one. When an
//! attempt fails, further attempts happen one at a time, and a request that
//! has used up its rounds or its wait is answered with a **local** error
//! that says what it is: `503` for exhausted recovery, `504` for a wait
//! deadline, both `no-store`, neither claiming `collapsed` (RFC 9211 §2.6
//! reserves that for a response that was successfully reused) nor a forward
//! this request never made. The request that actually received an upstream
//! error is given that error.
//!
//! The origin here is a socket-level script, so every attempt is held until
//! the test releases it: the number of attempts, and which requests were
//! parked behind which attempt, are then exact rather than timing-dependent.

mod support;

use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use support::{EdgeOptions, cache_status, eventually, spawn_edge_at};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// What the scripted origin does with one request.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Answer {
    /// A complete error response with this status.
    Status(u16),
    /// A complete `200` that a shared cache may not store.
    Uncacheable,
    /// A storable `200` with this `max-age` and an `ETag`.
    Storable(u64),
    /// A storable `200` whose body is cut short: `Content-Length` promises
    /// more than is sent before the connection closes.
    Truncated,
    /// Close the connection without answering at all.
    Close,
}

struct Script {
    addr: SocketAddr,
    /// Every request that reached the origin, in arrival order: whether it
    /// carried `If-None-Match`.
    arrivals: Arc<Mutex<Vec<bool>>>,
    /// One permit releases one held arrival.
    release: Arc<tokio::sync::Semaphore>,
    /// Peak number of arrivals the origin was holding or working on at
    /// once. An attempt stops counting when the origin starts answering it.
    max_inflight: Arc<AtomicU64>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Script {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Script {
    fn arrivals(&self) -> usize {
        self.arrivals.lock().unwrap().len()
    }

    fn conditional_arrivals(&self) -> usize {
        self.arrivals.lock().unwrap().iter().filter(|c| **c).count()
    }

    fn max_inflight(&self) -> u64 {
        self.max_inflight.load(Ordering::SeqCst)
    }

    /// Release the arrival currently held (or the next one to arrive).
    fn release_one(&self) {
        self.release.add_permits(1);
    }
}

async fn read_head(socket: &mut TcpStream) -> Option<String> {
    let mut bytes = Vec::new();
    while !bytes.ends_with(b"\r\n\r\n") {
        let mut byte = [0];
        if socket.read(&mut byte).await.ok()? == 0 {
            return None;
        }
        bytes.push(byte[0]);
    }
    String::from_utf8(bytes).ok()
}

/// Start the scripted origin. With `hold`, every arrival waits for one
/// [`Script::release_one`] before it is answered; without it, arrivals are
/// answered after `delay`.
async fn scripted_origin(
    answers: &[Answer],
    fallback: Answer,
    hold: bool,
    delay: Duration,
) -> Script {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let arrivals: Arc<Mutex<Vec<bool>>> = Arc::default();
    let queue = Arc::new(Mutex::new(answers.iter().copied().collect::<VecDeque<_>>()));
    let release = Arc::new(tokio::sync::Semaphore::new(if hold {
        0
    } else {
        tokio::sync::Semaphore::MAX_PERMITS
    }));
    let inflight = Arc::new(AtomicU64::new(0));
    let max_inflight = Arc::new(AtomicU64::new(0));
    let task = tokio::spawn({
        let (arrivals, queue, release) = (arrivals.clone(), queue.clone(), release.clone());
        let (inflight, max_inflight) = (inflight.clone(), max_inflight.clone());
        async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let (arrivals, queue, release) = (arrivals.clone(), queue.clone(), release.clone());
                let (inflight, max_inflight) = (inflight.clone(), max_inflight.clone());
                tokio::spawn(async move {
                    let Some(head) = read_head(&mut socket).await else {
                        return;
                    };
                    let conditional = head.to_ascii_lowercase().contains("\r\nif-none-match:");
                    let n = {
                        let mut arrivals = arrivals.lock().unwrap();
                        arrivals.push(conditional);
                        arrivals.len()
                    };
                    let now = inflight.fetch_add(1, Ordering::SeqCst) + 1;
                    max_inflight.fetch_max(now, Ordering::SeqCst);
                    if hold {
                        release.acquire().await.unwrap().forget();
                    } else {
                        tokio::time::sleep(delay).await;
                    }
                    // The attempt is over once its answer starts: the edge
                    // can only hand the flight on after reading it.
                    inflight.fetch_sub(1, Ordering::SeqCst);
                    let answer = queue.lock().unwrap().pop_front().unwrap_or(fallback);
                    let body = format!("attempt-{n}");
                    let wire = match answer {
                        Answer::Status(code) => format!(
                            "HTTP/1.1 {code} Origin Error\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        ),
                        Answer::Uncacheable => format!(
                            "HTTP/1.1 200 OK\r\nCache-Control: no-store\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        ),
                        Answer::Storable(max_age) => format!(
                            "HTTP/1.1 200 OK\r\nCache-Control: public, max-age={max_age}\r\nETag: \"v1\"\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        ),
                        Answer::Truncated => format!(
                            "HTTP/1.1 200 OK\r\nCache-Control: public, max-age=60\r\nContent-Length: 100\r\nConnection: close\r\n\r\n{body}"
                        ),
                        Answer::Close => String::new(),
                    };
                    let _ = socket.write_all(wire.as_bytes()).await;
                    let _ = socket.shutdown().await;
                });
            }
        }
    });
    Script {
        addr,
        arrivals,
        release,
        max_inflight,
        task,
    }
}

/// What one client observed.
#[derive(Debug, Clone)]
struct Observed {
    status: u16,
    cache_status: String,
    cache_control: String,
    /// `None` when the body could not be read to its end.
    body: Option<String>,
    elapsed: Duration,
}

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap()
}

async fn observe(c: reqwest::Client, url: String) -> Observed {
    let started = Instant::now();
    let r = c.get(&url).send().await.unwrap();
    let status = r.status().as_u16();
    let cache_status = cache_status(&r);
    let cache_control = r
        .headers()
        .get("cache-control")
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_string();
    let body = r.text().await.ok();
    Observed {
        status,
        cache_status,
        cache_control,
        body,
        elapsed: started.elapsed(),
    }
}

/// The parameters of this edge's own `Cache-Status` member.
fn member(reported: &str) -> sfv::Parameters {
    let list = sfv::Parser::parse_list(reported.as_bytes())
        .unwrap_or_else(|e| panic!("{reported:?} is not an RFC 9211 list: {e}"));
    assert_eq!(list.len(), 1, "{reported:?}");
    match &list[0] {
        sfv::ListEntry::Item(item) => item.params.clone(),
        sfv::ListEntry::InnerList(_) => panic!("{reported:?}"),
    }
}

fn detail(reported: &str) -> Option<String> {
    member(reported)
        .get("detail")
        .and_then(|v| v.as_str().map(str::to_string))
}

/// A local recovery-policy error: the given status, `no-store`, and a
/// diagnostic that claims no forward, no hit and no successful collapse.
fn assert_local(observed: &Observed, code: u16, expected_detail: &str) {
    assert_eq!(observed.status, code, "{observed:?}");
    assert!(
        observed.cache_control.contains("no-store"),
        "a synthesized error is no-store: {observed:?}"
    );
    let params = member(&observed.cache_status);
    for absent in ["collapsed", "fwd", "fwd-status", "hit", "stored"] {
        assert!(
            params.get(absent).is_none(),
            "a local {code} must not carry {absent}: {observed:?}"
        );
    }
    assert_eq!(
        detail(&observed.cache_status).as_deref(),
        Some(expected_detail),
        "{observed:?}"
    );
}

/// The upstream's own answer, relayed to the request that received it.
fn is_forwarded(observed: &Observed) -> bool {
    member(&observed.cache_status).get("fwd").is_some()
}

/// Park `waiters` requests behind one held leader, then release one held
/// attempt at a time until every request is answered. Returns the leader's
/// and every waiter's observation.
async fn burst_through_held_attempts(script: &Script, url: &str, waiters: usize) -> Vec<Observed> {
    burst_through_held_attempts_after(script, url, waiters, 0).await
}

#[tokio::test]
async fn a_fixed_burst_on_complete_5xx_answers_gets_bounded_truthful_recovery() {
    // `500` and `503` are complete, well-formed upstream answers. Each
    // request that went forward is given the upstream's own status; the
    // rest of the parked burst gets a local `503` after its rounds, never
    // a `502`, and the two kinds of `503` stay distinguishable.
    for code in [500, 503] {
        let script = scripted_origin(&[], Answer::Status(code), true, Duration::ZERO).await;
        let edge = spawn_edge_at(script.addr, EdgeOptions::default()).await;
        let url = format!("{}/burst-{code}", edge.base);
        let observed = burst_through_held_attempts(&script, &url, 6).await;

        assert_eq!(
            script.arrivals(),
            3,
            "{code}: one attempt per round, three rounds: {observed:#?}"
        );
        assert_eq!(script.max_inflight(), 1, "{code}: never two live attempts");
        let (forwarded, local): (Vec<_>, Vec<_>) = observed.iter().partition(|o| is_forwarded(o));
        assert_eq!(forwarded.len(), 3, "{code}: {observed:#?}");
        for o in &forwarded {
            assert_eq!(
                o.status, code,
                "{code}: the upstream answer is relayed: {o:?}"
            );
            assert_eq!(
                member(&o.cache_status)
                    .get("fwd-status")
                    .and_then(sfv::BareItem::as_int),
                Some(i64::from(code)),
                "{o:?}"
            );
            assert!(
                member(&o.cache_status).get("collapsed").is_none(),
                "it went forward on its own: {o:?}"
            );
        }
        assert_eq!(local.len(), 4, "{code}: {observed:#?}");
        for o in &local {
            assert_local(o, 503, "collapse-recovery-exhausted");
        }
    }
}

#[tokio::test]
async fn transport_failures_get_the_same_bounded_recovery() {
    // A connection closed without an answer, and a storable `200` whose
    // body is cut short, are failures of the attempt rather than statements
    // about the resource: one waiter takes over per round, as for a `5xx`.
    for answer in [Answer::Close, Answer::Truncated] {
        let script = scripted_origin(&[], answer, true, Duration::ZERO).await;
        let edge = spawn_edge_at(script.addr, EdgeOptions::default()).await;
        let url = format!("{}/transport", edge.base);
        let observed = burst_through_held_attempts(&script, &url, 6).await;

        assert_eq!(script.arrivals(), 3, "{answer:?}: {observed:#?}");
        assert_eq!(script.max_inflight(), 1, "{answer:?}");
        let (forwarded, local): (Vec<_>, Vec<_>) = observed.iter().partition(|o| is_forwarded(o));
        assert_eq!(forwarded.len(), 3, "{answer:?}: {observed:#?}");
        for o in &forwarded {
            match answer {
                // The edge's own gateway error for an upstream that never
                // answered: Pingora's error page is `no-store` too.
                Answer::Close => {
                    assert_eq!(o.status, 502, "{o:?}");
                    assert!(o.cache_control.contains("no-store"), "{o:?}");
                }
                // The headers were already relayed; the body never ends.
                _ => assert!(o.status == 200 && o.body.is_none(), "{o:?}"),
            }
        }
        assert_eq!(local.len(), 4, "{answer:?}: {observed:#?}");
        for o in &local {
            assert_local(o, 503, "collapse-recovery-exhausted");
        }
    }
}

#[tokio::test]
async fn failed_validations_get_the_same_bounded_recovery() {
    // A stored representation that must be validated before reuse, and an
    // origin that cannot validate it: an error answer to the conditional
    // request, or no answer at all. Without stale-if-error there is nothing
    // the edge may serve, so the parked burst ends in local `503`s after
    // one validation attempt per round.
    for failure in [Answer::Status(500), Answer::Close] {
        let script = scripted_origin(&[Answer::Storable(1)], failure, true, Duration::ZERO).await;
        let edge = spawn_edge_at(script.addr, EdgeOptions::default()).await;
        let url = format!("{}/validated", edge.base);
        let fill = {
            let task = tokio::spawn(observe(client(), url.clone()));
            script.release_one();
            task.await.unwrap()
        };
        assert_eq!(fill.body.as_deref(), Some("attempt-1"), "{fill:?}");
        tokio::time::sleep(Duration::from_millis(1300)).await;

        let observed = burst_through_held_attempts_after(&script, &url, 6, 1).await;
        assert_eq!(
            script.arrivals(),
            4,
            "{failure:?}: fill + three validations"
        );
        assert_eq!(
            script.conditional_arrivals(),
            3,
            "{failure:?}: every attempt was a validation"
        );
        assert_eq!(script.max_inflight(), 1, "{failure:?}");
        let (forwarded, local): (Vec<_>, Vec<_>) = observed.iter().partition(|o| is_forwarded(o));
        assert_eq!(forwarded.len(), 3, "{failure:?}: {observed:#?}");
        for o in &forwarded {
            let expected = if failure == Answer::Close { 502 } else { 500 };
            assert_eq!(o.status, expected, "{o:?}");
            assert_ne!(o.body.as_deref(), Some("attempt-1"), "never the stale body");
        }
        assert_eq!(local.len(), 4, "{failure:?}: {observed:#?}");
        for o in &local {
            assert_local(o, 503, "collapse-recovery-exhausted");
        }
    }
}

/// [`burst_through_held_attempts`] for an origin that has already seen
/// `previous` arrivals.
///
/// A failed attempt hands the flight to exactly one waiter, whose own
/// attempt is then held while the rest park behind it; attempts are
/// released one at a time until every request is answered.
async fn burst_through_held_attempts_after(
    script: &Script,
    url: &str,
    waiters: usize,
    previous: usize,
) -> Vec<Observed> {
    let c = client();
    let mut tasks = vec![tokio::spawn(observe(c.clone(), url.to_string()))];
    eventually(
        "the leader to reach the origin",
        Duration::from_secs(10),
        || {
            let n = script.arrivals();
            async move { n == previous + 1 }
        },
    )
    .await;
    for _ in 0..waiters {
        tasks.push(tokio::spawn(observe(c.clone(), url.to_string())));
    }
    // Timing, not a barrier: let the burst park behind the held attempt.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        script.arrivals(),
        previous + 1,
        "nothing bypassed the held attempt"
    );
    let mut released = 0;
    while tasks.iter().any(|t| !t.is_finished()) {
        let before = script.arrivals();
        script.release_one();
        released += 1;
        assert!(released <= 1 + waiters, "more attempts than requests");
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if script.arrivals() > before || tasks.iter().all(|t| t.is_finished()) {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "nothing progressed after a release"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    let mut out = Vec::new();
    for task in tasks {
        out.push(task.await.unwrap());
    }
    out
}

#[tokio::test]
async fn a_legitimately_uncacheable_200_is_never_turned_into_a_recovery_error() {
    // `no-store` on a `200` is a statement about the resource: nothing will
    // ever be stored to collapse onto, so the parked burst forwards on its
    // own behalf and every client gets its own `200` — not a `503` from a
    // recovery policy that has nothing to recover from.
    let script = scripted_origin(&[], Answer::Uncacheable, true, Duration::ZERO).await;
    let edge = spawn_edge_at(script.addr, EdgeOptions::default()).await;
    let url = format!("{}/uncacheable", edge.base);
    let c = client();
    let mut tasks = vec![tokio::spawn(observe(c.clone(), url.clone()))];
    eventually(
        "the leader to reach the origin",
        Duration::from_secs(10),
        || {
            let n = script.arrivals();
            async move { n == 1 }
        },
    )
    .await;
    for _ in 0..6 {
        tasks.push(tokio::spawn(observe(c.clone(), url.clone())));
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(script.arrivals(), 1);
    script.release.add_permits(64);
    let mut bodies = std::collections::BTreeSet::new();
    for task in tasks {
        let o = task.await.unwrap();
        assert_eq!(o.status, 200, "{o:?}");
        assert!(is_forwarded(&o), "{o:?}");
        bodies.insert(o.body.clone().expect("complete body"));
    }
    assert_eq!(
        script.arrivals(),
        7,
        "each request fetched its own response"
    );
    assert_eq!(bodies.len(), 7, "and none was handed another's: {bodies:?}");
}

#[tokio::test]
async fn the_wait_deadline_spans_every_round_of_one_request() {
    // `--collapse-wait-ms` is the total a request may spend waiting, not a
    // fresh allowance per round. Two waiters park behind a held leader; the
    // leader fails; one waiter leads a second attempt that is held too. The
    // other must be answered `504` when its *total* wait runs out — not a
    // full `--collapse-wait-ms` after the second round began.
    let script = scripted_origin(&[], Answer::Status(500), true, Duration::ZERO).await;
    let edge = spawn_edge_at(
        script.addr,
        EdgeOptions {
            collapse_wait_ms: Some(1500),
            ..EdgeOptions::default()
        },
    )
    .await;
    let url = format!("{}/deadline", edge.base);
    let c = client();
    let leader = tokio::spawn(observe(c.clone(), url.clone()));
    eventually(
        "the leader to reach the origin",
        Duration::from_secs(10),
        || {
            let n = script.arrivals();
            async move { n == 1 }
        },
    )
    .await;
    let waiters: Vec<_> = (0..2)
        .map(|_| tokio::spawn(observe(c.clone(), url.clone())))
        .collect();
    tokio::time::sleep(Duration::from_millis(900)).await;
    script.release_one();
    eventually(
        "a waiter to lead the second attempt",
        Duration::from_secs(10),
        || {
            let n = script.arrivals();
            async move { n == 2 }
        },
    )
    .await;
    // Hold the second attempt well past the remaining waiter's deadline.
    eventually(
        "the remaining waiter to be answered",
        Duration::from_secs(10),
        || {
            let done = waiters.iter().filter(|w| w.is_finished()).count();
            async move { done == 1 }
        },
    )
    .await;
    script.release_one();
    let leader = leader.await.unwrap();
    assert_eq!(leader.status, 500, "{leader:?}");
    let mut observed = Vec::new();
    for waiter in waiters {
        observed.push(waiter.await.unwrap());
    }
    let (forwarded, local): (Vec<_>, Vec<_>) = observed.iter().partition(|o| is_forwarded(o));
    assert_eq!((forwarded.len(), local.len()), (1, 1), "{observed:#?}");
    assert_eq!(forwarded[0].status, 500, "{observed:#?}");
    let timed_out = local[0];
    assert_local(timed_out, 504, "collapse-timeout");
    assert!(
        timed_out.elapsed < Duration::from_millis(1500 + 400),
        "the deadline restarted for the second round: {timed_out:?}"
    );
    assert!(
        timed_out.elapsed >= Duration::from_millis(1400),
        "answered before its deadline: {timed_out:?}"
    );
    assert_eq!(script.arrivals(), 2, "the timeout duplicated no attempt");
    assert_eq!(script.max_inflight(), 1);
}

#[tokio::test]
async fn staggered_arrivals_during_an_outage_never_overlap_attempts() {
    // New arrivals start with a fresh round count, so three is a bound per
    // request, not per key: an outage that keeps receiving requests keeps
    // seeing attempts. What holds throughout is that attempts for one key
    // never overlap, and every request ends in the upstream's own error or
    // a labelled local one.
    let script = scripted_origin(&[], Answer::Status(503), false, Duration::from_millis(150)).await;
    let edge = spawn_edge_at(script.addr, EdgeOptions::default()).await;
    let url = format!("{}/outage", edge.base);
    let c = client();
    let mut tasks = Vec::new();
    for _ in 0..12 {
        tasks.push(tokio::spawn(observe(c.clone(), url.clone())));
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let mut observed = Vec::new();
    for task in tasks {
        observed.push(task.await.unwrap());
    }
    println!(
        "staggered outage: {} attempts for 12 requests, peak concurrency {}",
        script.arrivals(),
        script.max_inflight()
    );
    assert_eq!(
        script.max_inflight(),
        1,
        "attempts overlapped: {observed:#?}"
    );
    assert!(
        script.arrivals() > 3,
        "staggered arrivals each carry their own rounds: {}",
        script.arrivals()
    );
    assert!(script.arrivals() <= 12);
    for o in &observed {
        if is_forwarded(o) {
            assert_eq!(o.status, 503, "{o:?}");
            assert!(
                detail(&o.cache_status).as_deref() != Some("collapse-recovery-exhausted"),
                "{o:?}"
            );
        } else {
            assert_local(o, 503, "collapse-recovery-exhausted");
        }
    }
    let forwarded = observed.iter().filter(|o| is_forwarded(o)).count();
    assert_eq!(
        forwarded,
        script.arrivals(),
        "exactly the requests that reached the origin were given its answer"
    );
}
