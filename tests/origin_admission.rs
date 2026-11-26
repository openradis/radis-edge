//! End-to-end tests for the second half of the stampede story.
//!
//! Same-key collapsing already proves that 10 000 concurrent requests for
//! **one** key produce one origin request. These tests are about the case
//! collapsing cannot help with: 10 000 concurrent requests for 10 000
//! **different** keys, every one of them a legitimate, uncollapsible cold
//! miss. The invariant under test is
//!
//! > arbitrary cold-key demand cannot exceed the origin's configured
//! > concurrency budget
//!
//! and it is measured where it matters — inside the origin's own handler,
//! by the origin, which counts how many requests are in it at once.
//!
//! Everything here is deterministic. The origin holds requests on named
//! gates the test opens by hand, so "the origin's counter says N" means
//! "N requests are provably inside the handler and provably cannot have
//! finished". No test asserts on a sleep.

mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use support::{
    Edge, EdgeOptions, Origin, cache_status, eventually, spawn_edge, spawn_origin, status,
};

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap()
}

/// An edge with origin admission configured, in front of a fresh origin.
async fn admission_pair(inflight: usize, queued: usize, wait_ms: u64) -> (Origin, Edge) {
    let origin = spawn_origin().await;
    let edge = spawn_edge(
        &origin,
        EdgeOptions {
            origin_max_inflight: Some(inflight),
            origin_max_queued: Some(queued),
            origin_queue_wait_ms: Some(wait_ms),
            ..EdgeOptions::default()
        },
    )
    .await;
    (origin, edge)
}

/// What one client observed.
#[derive(Debug, Clone)]
struct Observed {
    status: u16,
    cache_status: String,
    retry_after: Option<String>,
    cache_control: Option<String>,
    body: String,
}

async fn observe(c: &reqwest::Client, url: String) -> Observed {
    let resp = c.get(url).send().await.expect("request");
    let header = |name: &str| {
        resp.headers()
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
    };
    Observed {
        status: resp.status().as_u16(),
        cache_status: cache_status(&resp),
        retry_after: header("retry-after"),
        cache_control: header("cache-control"),
        body: resp.text().await.expect("body"),
    }
}

async fn invalidate(c: &reqwest::Client, edge: &Edge, group: &str) {
    let response = c
        .post(format!("{}/.well-known/radis/invalidate", edge.base))
        .header(
            "authorization",
            format!("Bearer {}", edge.token.as_deref().unwrap()),
        )
        .header("cache-group-invalidation", format!("\"{group}\""))
        .header(
            "radis-invalidation-origin",
            format!("\"{}\"", edge.origin()),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 204);
}

/// Fire `count` concurrent requests, one distinct key each, released
/// together by a barrier.
async fn unique_key_burst(edge: &Edge, gate: &str, count: usize) -> Vec<Observed> {
    let c = client();
    let barrier = Arc::new(tokio::sync::Barrier::new(count));
    let mut tasks = Vec::with_capacity(count);
    for i in 0..count {
        let c = c.clone();
        let url = format!("{}/budget/{gate}/{i}", edge.base);
        let barrier = Arc::clone(&barrier);
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            observe(&c, url).await
        }));
    }
    let mut out = Vec::with_capacity(count);
    for t in tasks {
        out.push(t.await.expect("client task"));
    }
    out
}

// ---------------------------------------------------------------------------
// P0: the collapse-timeout escape hatch
// ---------------------------------------------------------------------------

/// A collapsed waiter that runs out of patience must **not** forward.
///
/// Before this was fixed, a waiter that exceeded `--collapse-wait-ms` fell
/// through to a plain forward, which meant a slow origin turned one key's
/// single flight into two concurrent origin requests — a direct violation
/// of delivery-profile §7.1's single-flight MUST, and the exact failure
/// mode `radis-check`'s bhv-13 would catch with a slower origin.
///
/// On the pre-fix implementation this test fails twice over: the origin's
/// counter reaches 2, and the waiter's request blocks on the gate instead
/// of being answered locally.
#[tokio::test]
async fn a_collapsed_waiter_that_times_out_never_duplicates_the_origin_request() {
    let origin = spawn_origin().await;
    let edge = spawn_edge(
        &origin,
        EdgeOptions {
            collapse_wait_ms: Some(300),
            ..EdgeOptions::default()
        },
    )
    .await;
    let c = client();

    // The leader's fetch is held inside the origin handler for as long as
    // this test wants, which is longer than any waiter's patience.
    origin.state.close_gate("held");
    let leader = tokio::spawn({
        let c = c.clone();
        let url = format!("{}/gated/held", edge.base);
        async move { observe(&c, url).await }
    });

    let origin_state = origin.state.clone();
    eventually(
        "the leader's fetch to reach the origin",
        Duration::from_secs(10),
        || {
            let origin_state = origin_state.clone();
            async move { origin_state.hits("/gated/held") == 1 }
        },
    )
    .await;

    // This one joins the flight, waits out `--collapse-wait-ms`, and must
    // be answered locally rather than opening a second origin request.
    let waiter = c
        .get(format!("{}/gated/held", edge.base))
        .timeout(Duration::from_secs(10))
        .send()
        .await
        .expect("the waiter must be answered locally, not parked behind the origin");

    let reported = cache_status(&waiter);
    assert_eq!(
        waiter.status(),
        504,
        "a waiter whose flight is still running is a gateway timeout, not a second fetch"
    );
    assert!(
        reported.contains("detail=\"collapse-timeout\""),
        "the response must say why; got {reported:?}"
    );
    // Owner decision 3 (2 October 2026): RFC 9211 §2.6 ties `collapsed` to
    // a response that was successfully reused, and this request received
    // none; nor did it go forward itself, so it names no `fwd` either.
    assert!(
        !reported.contains("collapsed") && !reported.contains("fwd"),
        "a local deadline error claims no reuse and no forward; got {reported:?}"
    );
    assert_eq!(
        waiter
            .headers()
            .get("cache-control")
            .and_then(|v| v.to_str().ok()),
        Some("no-store"),
        "a local timeout describes a moment, not the resource"
    );
    assert_eq!(
        origin.state.hits("/gated/held"),
        1,
        "the still-running flight must remain the only origin request for this key"
    );

    origin.state.open_gate("held");
    let leader = leader.await.unwrap();
    assert_eq!(leader.status, 200);
    assert_eq!(
        origin.state.hits("/gated/held"),
        1,
        "and nothing arrived at the origin afterwards either"
    );
}

// ---------------------------------------------------------------------------
// The invariant, and the proof that the harness can see it broken
// ---------------------------------------------------------------------------

/// 200 concurrent requests for 200 distinct keys against a budget of 4.
#[tokio::test]
async fn unique_key_demand_never_exceeds_the_configured_budget() {
    const CLIENTS: usize = 200;
    const BUDGET: usize = 4;

    let (origin, edge) = admission_pair(BUDGET, CLIENTS * 2, 60_000).await;
    let observed = unique_key_burst(&edge, "open", CLIENTS).await;

    let succeeded = observed.iter().filter(|o| o.status == 200).count();
    let shed = observed.iter().filter(|o| o.status == 503).count();
    eprintln!(
        "unique-key burst: {CLIENTS} clients, {CLIENTS} distinct keys, budget {BUDGET}, \
         peak origin concurrency {}, {succeeded} served, {shed} shed",
        origin.state.max_inflight()
    );
    assert_eq!(
        succeeded, CLIENTS,
        "the queue was sized to hold everyone, so everyone must be served ({shed} were shed)"
    );
    assert_eq!(
        origin.state.hits("/budget"),
        CLIENTS as u64,
        "every distinct key is a real cold miss and must reach the origin exactly once"
    );
    assert_eq!(
        origin.state.max_inflight(),
        BUDGET as u64,
        "the origin must never have seen more than {BUDGET} requests at once"
    );
    assert_eq!(origin.state.inflight(), 0, "nothing left behind");

    // The counters agree with the wire.
    let snapshot = status(&client(), &edge).await;
    assert!(snapshot.starts_with("{\"origin_requests\":"));
}

/// The anti-vacuity control for the test above: the *same* harness with
/// admission switched off must observe a concurrency the budget would have
/// forbidden. Without this, "peak == 4" could just mean the measurement
/// never sees anything.
#[tokio::test]
async fn the_same_burst_without_admission_exceeds_that_budget() {
    const CLIENTS: usize = 200;
    const BUDGET: u64 = 4;

    let origin = spawn_origin().await;
    // No admission flags at all: exactly how every other test runs.
    let edge = spawn_edge(&origin, EdgeOptions::default()).await;
    let observed = unique_key_burst(&edge, "open", CLIENTS).await;

    assert!(
        observed.iter().all(|o| o.status == 200),
        "an unbudgeted edge forwards everything"
    );
    assert_eq!(origin.state.hits("/budget"), CLIENTS as u64);
    eprintln!(
        "anti-vacuity control: {CLIENTS} clients, {CLIENTS} distinct keys, no budget, \
         peak origin concurrency {}",
        origin.state.max_inflight()
    );
    assert!(
        origin.state.max_inflight() > BUDGET,
        "the harness must be able to observe a violation: it saw a peak of {} with no budget \
         enforced, which is not more than {BUDGET}",
        origin.state.max_inflight()
    );
}

// ---------------------------------------------------------------------------
// Bounded queue and local shedding
// ---------------------------------------------------------------------------

/// Two at the origin, three waiting, everyone else answered locally.
#[tokio::test]
async fn a_full_queue_sheds_locally_and_the_origin_is_never_contacted() {
    const CLIENTS: usize = 10;
    const BUDGET: usize = 2;
    const QUEUE: usize = 3;

    let (origin, edge) = admission_pair(BUDGET, QUEUE, 30_000).await;
    origin.state.close_gate("shut");

    let c = client();
    let shed = Arc::new(AtomicU64::new(0));
    let mut tasks = Vec::with_capacity(CLIENTS);
    for i in 0..CLIENTS {
        let c = c.clone();
        let url = format!("{}/budget/shut/{i}", edge.base);
        let shed = Arc::clone(&shed);
        tasks.push(tokio::spawn(async move {
            let observed = observe(&c, url).await;
            if observed.status == 503 {
                shed.fetch_add(1, Ordering::SeqCst);
            }
            observed
        }));
    }

    // Nothing is ever released while the gate is shut, so the split is
    // exact: 2 permits, 3 waiting positions, 5 with nowhere to go.
    let counter = Arc::clone(&shed);
    eventually(
        "the requests with nowhere to queue to be shed",
        Duration::from_secs(10),
        || {
            let counter = Arc::clone(&counter);
            async move { counter.load(Ordering::SeqCst) == (CLIENTS - BUDGET - QUEUE) as u64 }
        },
    )
    .await;

    let origin_state = origin.state.clone();
    eventually(
        "the admitted requests to reach the origin",
        Duration::from_secs(10),
        || {
            let origin_state = origin_state.clone();
            async move { origin_state.inflight() == BUDGET as u64 }
        },
    )
    .await;
    assert_eq!(
        origin.state.hits("/budget"),
        BUDGET as u64,
        "the shed requests must not have touched the origin"
    );

    origin.state.open_gate("shut");
    let mut observed = Vec::with_capacity(CLIENTS);
    for t in tasks {
        observed.push(t.await.unwrap());
    }

    let served: Vec<_> = observed.iter().filter(|o| o.status == 200).collect();
    let refused: Vec<_> = observed.iter().filter(|o| o.status == 503).collect();
    assert_eq!(
        served.len(),
        BUDGET + QUEUE,
        "the two in flight plus the three queued all complete once capacity frees"
    );
    assert_eq!(refused.len(), CLIENTS - BUDGET - QUEUE);
    for o in &refused {
        assert_eq!(
            o.cache_status, "radis-edge; detail=\"origin-admission-full\"",
            "a shed request never forwarded, so it must not claim a fwd value"
        );
        assert_eq!(o.cache_control.as_deref(), Some("no-store"));
        assert_eq!(o.retry_after.as_deref(), Some("1"));
        assert!(o.body.is_empty());
    }
    assert_eq!(
        origin.state.hits("/budget"),
        (BUDGET + QUEUE) as u64,
        "exactly the admitted requests, and not one more"
    );
    assert_eq!(origin.state.max_inflight(), BUDGET as u64);
}

/// A request that waits its turn and does not get it is shed too, with its
/// own reason.
#[tokio::test]
async fn an_expired_queue_wait_sheds_locally_and_the_origin_is_never_contacted() {
    let (origin, edge) = admission_pair(1, 5, 200).await;
    origin.state.close_gate("shut");
    let c = client();

    let held = tokio::spawn({
        let c = c.clone();
        let url = format!("{}/budget/shut/held", edge.base);
        async move { observe(&c, url).await }
    });
    let origin_state = origin.state.clone();
    eventually(
        "the one permitted request to reach the origin",
        Duration::from_secs(10),
        || {
            let origin_state = origin_state.clone();
            async move { origin_state.inflight() == 1 }
        },
    )
    .await;

    for i in 0..3 {
        let observed = observe(&c, format!("{}/budget/shut/{i}", edge.base)).await;
        assert_eq!(observed.status, 503);
        assert_eq!(
            observed.cache_status, "radis-edge; detail=\"origin-admission-timeout\"",
            "a request that waited and gave up did not forward either"
        );
        assert_eq!(observed.cache_control.as_deref(), Some("no-store"));
        assert_eq!(observed.retry_after.as_deref(), Some("1"));
    }
    assert_eq!(
        origin.state.hits("/budget"),
        1,
        "queueing and giving up must leave the origin exactly as it was"
    );

    origin.state.open_gate("shut");
    assert_eq!(held.await.unwrap().status, 200);
    assert_eq!(origin.state.max_inflight(), 1);
}

/// Everything that reaches the origin pays, not just cacheable `GET`s.
#[tokio::test]
async fn forwarded_methods_and_no_cache_requests_pay_for_capacity_too() {
    let (origin, edge) = admission_pair(1, 2, 200).await;
    let c = client();

    // A warm entry, so the `no-cache` request below is provably going to
    // the origin because the client asked, not because of a miss.
    assert_eq!(
        c.get(format!("{}/hit", edge.base))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    assert_eq!(origin.state.hits("/hit"), 1);

    origin.state.close_gate("shut");
    let held = tokio::spawn({
        let c = c.clone();
        let url = format!("{}/budget/shut/held", edge.base);
        async move { observe(&c, url).await }
    });
    let origin_state = origin.state.clone();
    eventually("the budget to be spent", Duration::from_secs(10), || {
        let origin_state = origin_state.clone();
        async move { origin_state.inflight() == 1 }
    })
    .await;

    // With a request body, so the shed happens with bytes still unread on
    // the downstream connection — the client must still get its answer and
    // still be able to make its next request.
    let post = c
        .post(format!("{}/edit/1", edge.base))
        .body("a payload nobody will read")
        .send()
        .await
        .unwrap();
    assert_eq!(
        post.status(),
        503,
        "an unsafe method is origin work as well"
    );
    assert!(
        cache_status(&post).contains("origin-admission-timeout"),
        "got {:?}",
        cache_status(&post)
    );
    assert_eq!(
        origin.state.hits("/edit"),
        0,
        "the mutation never reached the origin"
    );

    let no_cache = c
        .get(format!("{}/hit", edge.base))
        .header("cache-control", "no-cache")
        .send()
        .await
        .unwrap();
    assert_eq!(no_cache.status(), 503);
    assert!(cache_status(&no_cache).contains("origin-admission-timeout"));
    assert_eq!(origin.state.hits("/hit"), 1, "and neither did this one");

    // A plain hit is not origin work, and is served straight through a
    // budget that is entirely spent.
    let hit = c.get(format!("{}/hit", edge.base)).send().await.unwrap();
    assert_eq!(hit.status(), 200);
    assert!(
        cache_status(&hit).starts_with("radis-edge; hit"),
        "got {:?}",
        cache_status(&hit)
    );

    origin.state.open_gate("shut");
    assert_eq!(held.await.unwrap().status, 200);
}

// ---------------------------------------------------------------------------
// Collapsing and admission, together
// ---------------------------------------------------------------------------

/// One hot cold key arriving into a saturated edge: exactly **one**
/// admission contender, 99 collapsed waiters, one origin request.
///
/// The queue is deliberately far smaller than the burst (8 positions for
/// 100 clients). An edge that admitted *before* collapsing would shed most
/// of this burst; an edge that collapses first spends one position.
#[tokio::test]
async fn a_hot_key_under_admission_pressure_still_makes_one_origin_request() {
    const CLIENTS: usize = 100;

    let (origin, edge) = admission_pair(2, 8, 30_000).await;
    let c = client();

    // Spend the whole budget on two unrelated cold keys, held at the
    // origin.
    origin.state.close_gate("sat");
    let mut saturators = Vec::new();
    for i in 0..2 {
        let c = c.clone();
        let url = format!("{}/budget/sat/{i}", edge.base);
        saturators.push(tokio::spawn(async move { observe(&c, url).await }));
    }
    let origin_state = origin.state.clone();
    eventually("the budget to be spent", Duration::from_secs(10), || {
        let origin_state = origin_state.clone();
        async move { origin_state.inflight() == 2 }
    })
    .await;

    // 100 requests for one *additional* cold key.
    let sent = Arc::new(AtomicU64::new(0));
    let barrier = Arc::new(tokio::sync::Barrier::new(CLIENTS));
    let mut tasks = Vec::with_capacity(CLIENTS);
    for _ in 0..CLIENTS {
        let c = c.clone();
        let url = format!("{}/gated/hot", edge.base);
        let barrier = Arc::clone(&barrier);
        let sent = Arc::clone(&sent);
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            sent.fetch_add(1, Ordering::SeqCst);
            observe(&c, url).await
        }));
    }

    let counter = Arc::clone(&sent);
    eventually("the burst to be issued", Duration::from_secs(10), || {
        let counter = Arc::clone(&counter);
        async move { counter.load(Ordering::SeqCst) == CLIENTS as u64 }
    })
    .await;
    assert_eq!(
        origin.state.hits("/gated/hot"),
        0,
        "with the budget fully spent, not one of them may reach the origin"
    );

    origin.state.open_gate("sat");
    for s in saturators {
        assert_eq!(s.await.unwrap().status, 200);
    }

    let mut observed = Vec::with_capacity(CLIENTS);
    for t in tasks {
        observed.push(t.await.unwrap());
    }
    assert!(
        observed.iter().all(|o| o.status == 200),
        "a burst that collapses onto one flight must not be shed: {} were",
        observed.iter().filter(|o| o.status != 200).count()
    );
    let first = &observed[0].body;
    assert!(
        observed.iter().all(|o| &o.body == first),
        "every client must get the leader's representation"
    );
    assert_eq!(
        origin.state.hits("/gated/hot"),
        1,
        "one leader waited for capacity; the other 99 waited for the leader"
    );

    let leaders = observed
        .iter()
        .filter(|o| !o.cache_status.contains("collapsed") && !o.cache_status.contains("hit"))
        .count();
    assert_eq!(
        leaders, 1,
        "exactly one request forwarded on its own behalf"
    );
    assert!(
        observed
            .iter()
            .filter(|o| o.cache_status.contains("collapsed"))
            .count()
            >= 1,
        "and the rest were collapsed behind it"
    );
    assert_eq!(origin.state.max_inflight(), 2, "the budget held throughout");
}

/// The same shape, but the origin work is a *validation* rather than a
/// fill: 100 clients that all need one stored representation proved
/// current must cost one queue position and one conditional request, not
/// one hundred of each.
///
/// Foreground validation is ordinary origin work — it queues like anything
/// else, unlike the background refresh below — so the ladder has to hold in
/// exactly the same order: collapse first, then admission, then the origin.
#[tokio::test]
async fn a_validation_burst_costs_one_queue_position_and_one_conditional_request() {
    const CLIENTS: usize = 100;

    let (origin, edge) = admission_pair(2, 8, 30_000).await;
    let c = client();

    // Warm a conditional entry, then invalidate it: every request from here
    // needs it validated before it may be served.
    let warm = observe(&c, format!("{}/cond-gated/hot", edge.base)).await;
    assert_eq!(warm.status, 200);
    assert_eq!(warm.body, "hot-v1");
    let token = edge.token.clone().unwrap();
    let invalidated = c
        .post(format!("{}/.well-known/radis/invalidate", edge.base))
        .header("authorization", format!("Bearer {token}"))
        .header("cache-group-invalidation", "\"g:hot\"")
        .header(
            "radis-invalidation-origin",
            format!("\"{}\"", edge.origin()),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(invalidated.status(), 204);

    // Spend the whole budget on two unrelated cold keys, held at the origin.
    origin.state.close_gate("sat");
    let mut saturators = Vec::new();
    for i in 0..2 {
        let c = c.clone();
        let url = format!("{}/budget/sat/{i}", edge.base);
        saturators.push(tokio::spawn(async move { observe(&c, url).await }));
    }
    let origin_state = origin.state.clone();
    eventually("the budget to be spent", Duration::from_secs(10), || {
        let origin_state = origin_state.clone();
        async move { origin_state.inflight() == 2 }
    })
    .await;

    let sent = Arc::new(AtomicU64::new(0));
    let barrier = Arc::new(tokio::sync::Barrier::new(CLIENTS));
    let mut tasks = Vec::with_capacity(CLIENTS);
    for _ in 0..CLIENTS {
        let c = c.clone();
        let url = format!("{}/cond-gated/hot", edge.base);
        let barrier = Arc::clone(&barrier);
        let sent = Arc::clone(&sent);
        tasks.push(tokio::spawn(async move {
            barrier.wait().await;
            sent.fetch_add(1, Ordering::SeqCst);
            observe(&c, url).await
        }));
    }

    let counter = Arc::clone(&sent);
    eventually("the burst to be issued", Duration::from_secs(10), || {
        let counter = Arc::clone(&counter);
        async move { counter.load(Ordering::SeqCst) == CLIENTS as u64 }
    })
    .await;
    assert_eq!(
        origin.state.hits("/cond-gated/hot"),
        1,
        "with the budget fully spent, not one of them may reach the origin"
    );

    origin.state.open_gate("sat");
    for s in saturators {
        assert_eq!(s.await.unwrap().status, 200);
    }

    let mut observed = Vec::with_capacity(CLIENTS);
    for t in tasks {
        observed.push(t.await.unwrap());
    }
    assert!(
        observed.iter().all(|o| o.status == 200),
        "a burst that collapses onto one validation must not be shed: {} were",
        observed.iter().filter(|o| o.status != 200).count()
    );
    assert!(
        observed.iter().all(|o| o.body == "hot-v1"),
        "every client got the retained body the origin certified"
    );
    assert_eq!(
        origin.state.hits("/cond-gated/hot"),
        2,
        "one leader queued for capacity; the other 99 waited for the leader"
    );
    assert_eq!(
        origin.state.hits("/cond-gated/hot#304"),
        1,
        "and the one request that was made carried validators, so no body came back"
    );
    assert_eq!(origin.state.max_inflight(), 2, "the budget held throughout");
}

/// A fenced `304` cannot finish the validation, so the request performs a
/// second, unconditional origin exchange. That fallback must enter through
/// the admission gate again after the conditional exchange releases its
/// permit; otherwise an unrelated miss can occupy the apparently-free slot
/// while the fallback is already at the origin.
#[tokio::test]
async fn a_fenced_304_full_refetch_reenters_the_origin_admission_gate() {
    let (origin, edge) = admission_pair(1, 1, 300).await;
    let c = client();
    let path = "/admission-fenced-304/hot";

    let warm = observe(&c, format!("{}{path}", edge.base)).await;
    assert_eq!(warm.status, 200);
    assert_eq!(warm.body, "hot-v1");
    invalidate(&c, &edge, "g:admission:hot").await;

    origin.state.close_gate("admission:hot:conditional");
    origin.state.close_gate("admission:hot:full");
    let validating = tokio::spawn({
        let c = c.clone();
        let url = format!("{}{path}", edge.base);
        async move { observe(&c, url).await }
    });

    let origin_state = origin.state.clone();
    eventually(
        "the conditional validation to reach the origin",
        Duration::from_secs(10),
        || {
            let origin_state = origin_state.clone();
            async move { origin_state.hits(path) == 2 && origin_state.inflight() == 1 }
        },
    )
    .await;

    // This invalidation is newer than the conditional fetch fence, so its
    // otherwise-valid 304 must be discarded and followed by a full refetch.
    invalidate(&c, &edge, "g:admission:hot").await;
    origin.state.open_gate("admission:hot:conditional");

    let origin_state = origin.state.clone();
    eventually(
        "the fenced 304 to turn into a held full refetch",
        Duration::from_secs(10),
        || {
            let origin_state = origin_state.clone();
            async move { origin_state.hits(path) == 3 && origin_state.inflight() == 1 }
        },
    )
    .await;
    assert_eq!(origin.state.hits(&format!("{path}#304")), 1);

    // The fallback now owns the only permit. A distinct miss may queue but
    // must time out locally without ever entering the held origin handler.
    origin.state.close_gate("competitor");
    let mut competitor = tokio::spawn({
        let c = c.clone();
        let url = format!("{}/budget/competitor/cold", edge.base);
        async move { observe(&c, url).await }
    });
    let shed_before_release =
        match tokio::time::timeout(Duration::from_secs(3), &mut competitor).await {
            Ok(joined) => Some(joined.expect("competitor client task")),
            Err(_) => None,
        };

    origin.state.open_gate("admission:hot:full");
    origin.state.open_gate("competitor");
    let validated = validating.await.expect("validation client task");
    let competitor = match shed_before_release {
        Some(observed) => observed,
        None => competitor.await.expect("competitor client task"),
    };

    assert_eq!(validated.status, 200);
    assert_eq!(
        origin.state.max_inflight(),
        1,
        "the conditional-to-full-refetch transition must preserve the exact hard cap"
    );
    assert_eq!(
        competitor.status, 503,
        "the queued miss must be shed locally"
    );
    assert_eq!(
        origin.state.hits("/budget/cold"),
        0,
        "the competing miss may not enter the origin while the fallback holds capacity"
    );
    assert_eq!(origin.state.inflight(), 0, "nothing left behind");
}

// ---------------------------------------------------------------------------
// Background refresh
// ---------------------------------------------------------------------------

/// A `stale-while-revalidate` refresh consumes the budget but never queues
/// for it: under saturation it stands down and leaves the stale copy alone.
#[tokio::test]
async fn a_background_refresh_stands_down_instead_of_queueing() {
    let (origin, edge) = admission_pair(2, 8, 30_000).await;
    let c = client();

    // Stored immediately-stale with a wide stale-while-revalidate window.
    let first = observe(&c, format!("{}/gated-swr/refresh", edge.base)).await;
    assert_eq!(first.status, 200);
    assert_eq!(origin.state.hits("/gated-swr/refresh"), 1);

    // Spend the whole budget on unrelated cold keys, held at the origin.
    origin.state.close_gate("sat");
    let mut saturators = Vec::new();
    for i in 0..2 {
        let c = c.clone();
        let url = format!("{}/budget/sat/{i}", edge.base);
        saturators.push(tokio::spawn(async move { observe(&c, url).await }));
    }
    let origin_state = origin.state.clone();
    eventually("the budget to be spent", Duration::from_secs(10), || {
        let origin_state = origin_state.clone();
        async move { origin_state.inflight() == 2 }
    })
    .await;

    // The stale hit is served immediately: a hit is not origin work, so it
    // does not queue and cannot be shed.
    let stale = observe(&c, format!("{}/gated-swr/refresh", edge.base)).await;
    assert_eq!(stale.status, 200);
    assert_eq!(stale.body, first.body);
    assert!(
        stale
            .cache_status
            .contains("detail=\"stale-while-revalidate\""),
        "got {:?}",
        stale.cache_status
    );
    // The refresh's `try_acquire` happens before the stale response is
    // written, so by now it has provably already failed.
    assert_eq!(
        origin.state.hits("/gated-swr/refresh"),
        1,
        "a refresh must not take a queue position a cold client could have used"
    );

    // Give the capacity back, then ask again.
    origin.state.open_gate("sat");
    for s in saturators {
        assert_eq!(s.await.unwrap().status, 200);
    }

    let again = observe(&c, format!("{}/gated-swr/refresh", edge.base)).await;
    assert_eq!(again.status, 200);
    assert_eq!(
        again.body, first.body,
        "still served stale, as it should be"
    );

    let origin_state = origin.state.clone();
    eventually(
        "the deferred refresh to be retried once capacity is free",
        Duration::from_secs(10),
        || {
            let origin_state = origin_state.clone();
            async move { origin_state.hits("/gated-swr/refresh") == 2 }
        },
    )
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        origin.state.hits("/gated-swr/refresh"),
        2,
        "exactly one refresh, not one per deferred attempt"
    );
    assert!(
        origin.state.max_inflight() <= 2,
        "the refresh consumed the same budget as everything else"
    );
}

/// A silent origin must not let an out-of-band refresh own capacity and
/// the per-representation flight forever. The stale client is already
/// gone, but the origin exchange still has to obey the same I/O deadline as
/// foreground work.
///
/// Before the timeout fix, the held refresh below never releases the only
/// permit. The unrelated cold miss waits out its 800 ms admission deadline
/// and receives a local 503. With the fix, the refresh fails after 100 ms,
/// drops its permit and flight guard, and the queued miss reaches the
/// origin and succeeds while the first origin handler is still gated.
#[tokio::test]
async fn a_silent_background_refresh_times_out_and_releases_origin_capacity() {
    let origin = spawn_origin().await;
    let edge = spawn_edge(
        &origin,
        EdgeOptions {
            origin_io_timeout_ms: Some(100),
            origin_max_inflight: Some(1),
            origin_max_queued: Some(1),
            origin_queue_wait_ms: Some(800),
            ..EdgeOptions::default()
        },
    )
    .await;
    let c = client();

    let warm = observe(&c, format!("{}/gated-swr/silent", edge.base)).await;
    assert_eq!(warm.status, 200);
    assert_eq!(origin.state.hits("/gated-swr/silent"), 1);

    origin.state.close_gate("silent");
    let stale = observe(&c, format!("{}/gated-swr/silent", edge.base)).await;
    assert_eq!(stale.status, 200);
    assert_eq!(stale.body, warm.body);
    assert!(
        stale
            .cache_status
            .contains("detail=\"stale-while-revalidate\"")
    );

    let origin_state = origin.state.clone();
    eventually(
        "the background refresh to become silent at the origin",
        Duration::from_secs(5),
        || {
            let origin_state = origin_state.clone();
            async move { origin_state.hits("/gated-swr/silent") == 2 }
        },
    )
    .await;

    let cold = observe(&c, format!("{}/budget/open/after-timeout", edge.base)).await;
    assert_eq!(
        cold.status, 200,
        "the timed-out refresh must release the sole origin permit; got {:?}",
        cold.cache_status
    );
    assert_eq!(
        origin.state.hits("/budget/after-timeout"),
        1,
        "the unrelated miss must reach the origin, not be shed locally"
    );

    // Let the deliberately orphaned test handler finish cleanly. This does
    // not participate in the assertion: the cold request already succeeded
    // while the gate was closed.
    origin.state.open_gate("silent");
}

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

/// The queue options are meaningless without a budget, and say so at
/// startup rather than being quietly ignored.
#[test]
fn queue_options_without_a_budget_refuse_to_start() {
    for arg in ["--origin-max-queued", "--origin-queue-wait-ms"] {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_radis-edge"))
            .args([arg, "4", "--listen", "127.0.0.1:1"])
            .output()
            .expect("run radis-edge");
        assert!(!out.status.success(), "{arg} alone must not start an edge");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("--origin-max-inflight"),
            "the error should name the flag that would give {arg} meaning; got {stderr:?}"
        );
    }

    for args in [
        vec!["--origin-max-inflight", "0"],
        vec!["--origin-max-inflight", "2", "--origin-max-queued", "0"],
        vec!["--origin-max-inflight", "2", "--origin-queue-wait-ms", "0"],
    ] {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_radis-edge"))
            .args(["--listen", "127.0.0.1:1"])
            .args(&args)
            .output()
            .expect("run radis-edge");
        assert!(
            !out.status.success(),
            "{args:?} is not a usable limit and must be rejected"
        );
    }
}

#[tokio::test]
async fn shed_flights_cannot_arm_stale_if_error_without_an_origin_failure() {
    let (origin, edge) = admission_pair(1, 1, 60).await;
    let c = client();
    origin
        .state
        .program("audit-cc:shed", "public, max-age=0, stale-if-error=300");
    c.get(format!("{}/audit/shed", edge.base))
        .send()
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(origin.state.hits("/audit/shed"), 1);
    origin.state.close_gate("occupied");
    let blocker = tokio::spawn({
        let c = c.clone();
        let url = format!("{}/gated/occupied", edge.base);
        async move { c.get(url).send().await.unwrap().bytes().await.unwrap() }
    });
    eventually(
        "single permit held at origin",
        Duration::from_secs(5),
        || async { origin.state.hits("/gated/occupied") == 1 },
    )
    .await;
    let mut tasks = Vec::new();
    for _ in 0..16 {
        let c = c.clone();
        let url = format!("{}/audit/shed", edge.base);
        tasks.push(tokio::spawn(async move { observe(&c, url).await }));
    }
    for task in tasks {
        let r = task.await.unwrap();
        assert_eq!(r.status, 503, "{r:?}");
        assert!(!r.cache_status.contains("stale-if-error"), "{r:?}");
    }
    assert_eq!(
        origin.state.hits("/audit/shed"),
        1,
        "shed requests must not reach origin"
    );
    origin.state.open_gate("occupied");
    blocker.await.unwrap();
}
