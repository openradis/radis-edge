//! Local origin admission: a hard ceiling on how many requests may be
//! performing origin I/O at once, with a **bounded** waiting room in front
//! of it.
//!
//! # The invariant
//!
//! *Arbitrary cold-key demand cannot exceed the origin's configured
//! concurrency budget.* Same-key collapsing (see [`collapse`]) already
//! bounds a stampede on **one** key to one origin request. It says nothing
//! about ten thousand requests for ten thousand *different* keys: every one
//! of those is a legitimate, distinct, uncollapsible cold miss, and without
//! a budget the edge hands all ten thousand to the origin at once. This
//! module is the second half of that story.
//!
//! [`collapse`]: crate::collapse
//!
//! # What this is not
//!
//! This gate knows nothing about cache keys, `Cache-Groups`, RFC 9875,
//! response bodies, or the store. It is a process-local counting gate and
//! nothing else: no distributed coordination, no waiting room protocol on
//! the wire, no priorities, no fairness classes, no per-route budgets. The
//! layering it belongs to is
//!
//! ```text
//! cache  →  collapser (per key)  →  origin gate (per process)  →  origin I/O
//! ```
//!
//! and the arrows only point one way. In particular the gate is entered
//! *after* single-flight collapsing, never before: ten thousand arrivals
//! for one key must cost **one** admission contender and 9 999 collapsed
//! waiters, not ten thousand queue positions.
//!
//! # Mechanism
//!
//! Two `tokio` semaphores.
//!
//! - `inflight` holds `--origin-max-inflight` permits. Holding one is the
//!   right to be talking to the origin, and it is held for the whole time
//!   that is true — headers *and* body, across connection retries.
//! - `queue` holds `--origin-max-queued` permits. Holding one is the right
//!   to be *waiting* for an `inflight` permit. It is what makes the wait
//!   bounded: parking an unbounded number of tasks on a semaphore is not
//!   admission control, it is the same overload with more memory involved.
//!
//! A request that cannot get a queue slot is rejected immediately
//! ([`Rejected::Full`]); a request that holds one but does not reach the
//! front within `--origin-queue-wait-ms` is rejected too
//! ([`Rejected::Timeout`]). Both rejections are local: the origin is not
//! contacted, so no `Cache-Status` `fwd` value may be claimed for them.
//!
//! `tokio`'s semaphore is FIFO, so a queued request cannot be starved by a
//! later arrival taking the permit it was waiting for.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Why a request was not admitted to the origin.
///
/// Neither variant involves the origin: both are decisions this edge made
/// on its own, before any bytes were written upstream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rejected {
    /// The waiting room was full. Nothing was queued and nothing waited.
    Full,
    /// The request waited its turn and the deadline expired first.
    Timeout,
}

impl Rejected {
    /// The `Cache-Status` `detail` token this rejection reports.
    ///
    /// These two tokens are the entire admission vocabulary; they are
    /// documented in the crate README and nothing else produces them.
    #[must_use]
    pub fn detail(self) -> &'static str {
        match self {
            Rejected::Full => "origin-admission-full",
            Rejected::Timeout => "origin-admission-timeout",
        }
    }
}

/// The right to be performing origin I/O.
///
/// Capacity is released when this value is dropped, which is deliberate:
/// every error path — an upstream reset, a downstream disconnect, a panic
/// unwinding through the request — gives the budget back without anyone
/// having to remember to. Dropping it early is the only real hazard, since
/// that is what would let budget+1 requests be at the origin at once.
#[derive(Debug)]
pub struct Permit {
    /// `None` when admission is disabled, in which case this value is a
    /// zero-cost placeholder that grants everything.
    _inflight: Option<OwnedSemaphorePermit>,
    queued: bool,
}

impl Permit {
    /// True when this permit was not available immediately and the request
    /// spent time in the waiting room. Diagnostics only.
    #[must_use]
    pub fn was_queued(&self) -> bool {
        self.queued
    }
}

#[derive(Debug)]
struct Budget {
    inflight: Arc<Semaphore>,
    queue: Arc<Semaphore>,
    max_inflight: usize,
    max_queued: usize,
    wait: Duration,
}

/// The process-wide origin concurrency gate.
///
/// [`OriginGate::disabled`] is the default and is byte-for-byte
/// transparent: every [`acquire`](OriginGate::acquire) succeeds
/// immediately, no counter is touched, and no task is ever parked. Opting
/// in is the operator's decision, never this crate's.
#[derive(Debug, Default)]
pub struct OriginGate {
    budget: Option<Budget>,
}

impl OriginGate {
    /// A gate that admits everything, unconditionally.
    #[must_use]
    pub fn disabled() -> OriginGate {
        OriginGate { budget: None }
    }

    /// A gate that admits `max_inflight` at a time, with `max_queued`
    /// waiting positions behind it and `wait` as the deadline for reaching
    /// the front.
    ///
    /// Zero is meaningless for either limit and is rejected by
    /// configuration validation long before this point; it is clamped to
    /// one here rather than panicking, because a reference edge should not
    /// have a way to die of arithmetic.
    #[must_use]
    pub fn new(max_inflight: usize, max_queued: usize, wait: Duration) -> OriginGate {
        let max_inflight = max_inflight.max(1);
        let max_queued = max_queued.max(1);
        OriginGate {
            budget: Some(Budget {
                inflight: Arc::new(Semaphore::new(max_inflight)),
                queue: Arc::new(Semaphore::new(max_queued)),
                max_inflight,
                max_queued,
                wait,
            }),
        }
    }

    /// Whether any budget is enforced at all.
    #[must_use]
    pub fn is_enabled(&self) -> bool {
        self.budget.is_some()
    }

    /// The configured concurrency budget, if any.
    #[must_use]
    pub fn max_inflight(&self) -> Option<usize> {
        self.budget.as_ref().map(|b| b.max_inflight)
    }

    /// The configured waiting-room size, if any.
    #[must_use]
    pub fn max_queued(&self) -> Option<usize> {
        self.budget.as_ref().map(|b| b.max_queued)
    }

    /// How much of the budget is unused right now. Diagnostics and tests.
    #[must_use]
    pub fn available(&self) -> Option<usize> {
        self.budget.as_ref().map(|b| b.inflight.available_permits())
    }

    /// Acquire origin capacity, queueing for at most the configured
    /// deadline.
    ///
    /// This is the foreground path: a request that is about to perform
    /// origin work and has nothing better to do than wait for its turn.
    ///
    /// # Errors
    ///
    /// [`Rejected::Full`] when the waiting room has no free position, and
    /// [`Rejected::Timeout`] when the deadline expires while waiting. In
    /// both cases nothing was sent to the origin.
    pub async fn acquire(&self) -> Result<Permit, Rejected> {
        let Some(budget) = &self.budget else {
            return Ok(Permit {
                _inflight: None,
                queued: false,
            });
        };

        // The uncontended case never touches the queue at all.
        if let Ok(permit) = Arc::clone(&budget.inflight).try_acquire_owned() {
            return Ok(Permit {
                _inflight: Some(permit),
                queued: false,
            });
        }

        // Take a waiting position, or be shed. The slot is released by
        // dropping `_slot`, whichever way this ends.
        let Ok(_slot) = Arc::clone(&budget.queue).try_acquire_owned() else {
            return Err(Rejected::Full);
        };

        match tokio::time::timeout(budget.wait, Arc::clone(&budget.inflight).acquire_owned()).await
        {
            Ok(Ok(permit)) => Ok(Permit {
                _inflight: Some(permit),
                queued: true,
            }),
            // The semaphore is never closed; treat the impossible as full
            // rather than inventing capacity.
            Ok(Err(_closed)) => Err(Rejected::Full),
            Err(_elapsed) => Err(Rejected::Timeout),
        }
    }

    /// Take capacity only if it is free right now, never queueing.
    ///
    /// This is the background path. A `stale-while-revalidate` refresh
    /// consumes the same origin budget as anything else — it is an origin
    /// request — but it must never occupy a waiting position that a client
    /// with nothing cached could have used: the client has no answer, and
    /// the refresh already has a perfectly good stale one. So it takes what
    /// is free and otherwise gives up, leaving the stale representation in
    /// place for a later hit to retry behind.
    #[must_use]
    pub fn try_acquire(&self) -> Option<Permit> {
        let Some(budget) = &self.budget else {
            return Some(Permit {
                _inflight: None,
                queued: false,
            });
        };
        Arc::clone(&budget.inflight)
            .try_acquire_owned()
            .ok()
            .map(|permit| Permit {
                _inflight: Some(permit),
                queued: false,
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn a_disabled_gate_admits_everything_without_bookkeeping() {
        let gate = OriginGate::disabled();
        assert!(!gate.is_enabled());
        assert_eq!(gate.max_inflight(), None);
        assert_eq!(gate.available(), None);

        let mut permits = Vec::new();
        for _ in 0..1_000 {
            permits.push(gate.acquire().await.expect("never rejected"));
            assert!(gate.try_acquire().is_some());
        }
        assert!(permits.iter().all(|p| !p.was_queued()));
    }

    #[tokio::test]
    async fn capacity_is_the_hard_limit_and_a_drop_returns_it() {
        let gate = OriginGate::new(2, 4, Duration::from_millis(50));
        let a = gate.acquire().await.expect("first");
        let b = gate.acquire().await.expect("second");
        assert!(!a.was_queued() && !b.was_queued());
        assert_eq!(gate.available(), Some(0));

        assert!(
            gate.try_acquire().is_none(),
            "the budget is spent; try_acquire must not lend against it"
        );

        drop(a);
        assert_eq!(gate.available(), Some(1));
        let c = gate.try_acquire().expect("capacity came back");
        drop((b, c));
        assert_eq!(gate.available(), Some(2));
    }

    #[tokio::test]
    async fn a_full_waiting_room_sheds_immediately() {
        // One at the origin, one waiting position: the third caller has
        // nowhere to stand.
        let gate = OriginGate::new(1, 1, Duration::from_secs(30));
        let _held = gate.acquire().await.expect("first");

        let gate = Arc::new(gate);
        let queued = tokio::spawn({
            let gate = Arc::clone(&gate);
            async move { gate.acquire().await }
        });
        // Wait until the queue slot is provably taken.
        while gate.budget.as_ref().unwrap().queue.available_permits() == 1 {
            tokio::task::yield_now().await;
        }

        assert_eq!(gate.acquire().await.unwrap_err(), Rejected::Full);
        assert_eq!(
            gate.budget.as_ref().unwrap().queue.available_permits(),
            0,
            "a shed request must not consume, or leak, a waiting position"
        );
        queued.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn a_queued_request_gives_up_at_the_deadline_and_frees_its_slot() {
        let gate = OriginGate::new(1, 8, Duration::from_millis(250));
        let _held = gate.acquire().await.expect("first");

        assert_eq!(gate.acquire().await.unwrap_err(), Rejected::Timeout);
        assert_eq!(
            gate.budget.as_ref().unwrap().queue.available_permits(),
            8,
            "the waiting position is returned when the wait is abandoned"
        );
    }

    #[tokio::test]
    async fn a_queued_request_is_admitted_when_capacity_frees() {
        let gate = Arc::new(OriginGate::new(1, 8, Duration::from_secs(30)));
        let held = gate.acquire().await.expect("first");

        let waiter = tokio::spawn({
            let gate = Arc::clone(&gate);
            async move { gate.acquire().await }
        });
        while gate.budget.as_ref().unwrap().queue.available_permits() == 8 {
            tokio::task::yield_now().await;
        }
        drop(held);

        let permit = waiter.await.unwrap().expect("admitted after the release");
        assert!(permit.was_queued(), "it did wait, and should say so");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn arbitrary_demand_never_exceeds_the_budget() {
        const BUDGET: usize = 4;
        const CALLERS: usize = 200;

        let gate = Arc::new(OriginGate::new(BUDGET, CALLERS, Duration::from_secs(30)));
        let live = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let start = Arc::new(tokio::sync::Barrier::new(CALLERS));

        let mut tasks = Vec::with_capacity(CALLERS);
        for _ in 0..CALLERS {
            let gate = Arc::clone(&gate);
            let live = Arc::clone(&live);
            let peak = Arc::clone(&peak);
            let start = Arc::clone(&start);
            tasks.push(tokio::spawn(async move {
                start.wait().await;
                let permit = gate.acquire().await.expect("the queue holds everyone");
                let now = live.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(now, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(2)).await;
                live.fetch_sub(1, Ordering::SeqCst);
                drop(permit);
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }

        assert_eq!(live.load(Ordering::SeqCst), 0);
        assert_eq!(
            peak.load(Ordering::SeqCst),
            BUDGET,
            "200 callers, budget of 4: the peak must be exactly 4, never 5"
        );
        assert_eq!(gate.available(), Some(BUDGET));
    }

    #[test]
    fn the_two_shed_details_are_the_whole_vocabulary() {
        assert_eq!(Rejected::Full.detail(), "origin-admission-full");
        assert_eq!(Rejected::Timeout.detail(), "origin-admission-timeout");
    }
}
