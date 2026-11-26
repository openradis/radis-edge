//! Request collapsing (single flight): concurrent misses for one cache key
//! produce exactly one origin request.
//!
//! # Mechanism
//!
//! Each in-flight origin fetch is represented by a [`Flight`] holding a
//! [`Semaphore`] created with **zero permits**. Waiters `acquire()` it,
//! which parks them; the leader `close()`s it when it is done, which wakes
//! every waiter at once and makes every *future* `acquire()` return
//! immediately with an error.
//!
//! Closing a semaphore is level-triggered, and that is the whole point: a
//! waiter that registers after the leader has already finished is not lost —
//! it observes the closed gate immediately. A `Notify`-style edge-triggered
//! primitive would need careful pre-registration to avoid a missed wakeup;
//! this does not. The notification primitive neither polls nor creates a
//! timer. The proxy wraps each wait in its request deadline, so a burst
//! still costs parked tasks and their deadline timers.
//!
//! # Outcomes and re-herd avoidance
//!
//! The leader publishes an [`Outcome`] before waking anyone:
//!
//! - [`Outcome::Stored`] — waiters loop, find the entry, and serve it.
//! - [`Outcome::Uncacheable`] — there is nothing to collapse onto; waiters
//!   forward to the origin themselves. The leader publishes this as soon as
//!   it has the response *headers*, so waiters pay one header round-trip,
//!   not a whole body.
//! - [`Outcome::Failed`] — the fetch failed. Waiters loop and race to become
//!   the next leader: exactly one wins and retries, the rest park again.
//!   That is the "pick one waiter to retry" rule, and it is enforced by
//!   the registry mutex rather than by convention.
//!
//! The leader's [`FlightGuard`] publishes its outcome and opens the gate on
//! `Drop`, so a panic, an early `?`, or a dropped request cannot strand
//! waiters. A caller that forgets to release still cannot deadlock the
//! edge: waits are bounded by `--collapse-wait-ms`.
//!
//! # What a flight is *for*, once `Vary` exists
//!
//! A single flight is a promise about one **origin computation**, so it has
//! to be keyed by whatever identifies that computation. With variants in
//! play there are two cases, and [`FlightKey`] names both:
//!
//! - **cold discovery** ([`FlightKey::Discovery`]) — nothing is stored for
//!   the primary key, so the schema is unknown and no request can compute a
//!   selector yet. A hundred simultaneous arrivals therefore collapse on
//!   the *base key*: one discovery fetch, whose full response reveals the
//!   `Vary` schema. Waiters then re-run selection; those the discovered
//!   representation answers are served, and the rest fall into the second
//!   case.
//! - **warm variant** ([`FlightKey::Variant`]) — the schema is known, so
//!   every request has a selector, and the flight is per selected
//!   representation. Two selectors are two legitimate origin computations
//!   and may run concurrently (subject to the origin gate); a hundred
//!   requests for *one* selector are still one.
//!
//! Eviction can remove a stored schema while its variant flight is live.
//! Discovery therefore waits for any variant of the same base key, and a
//! variant waits for a live discovery. Waiters reselect from the cache;
//! waiting never grants permission to reuse a different representation.
//!
//! The key is a typed value, not a string built by joining a base key to
//! header bytes with a delimiter. Header values can contain almost
//! anything, and a delimiter-joined key is one crafted request away from
//! two different representations sharing a flight — which is a wrong-body
//! bug, not a performance one. `Selector` hashes structurally, so there is
//! no delimiter to collide on.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::Semaphore;

use crate::vary::{Selector, VarySpec};

/// What a flight is single-flighting.
///
/// See the module docs: this is a typed key precisely so that no encoding
/// of a selector into bytes can make two representations share one flight.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum FlightKey {
    /// Nothing is stored for this primary key, so the `Vary` schema is not
    /// known yet and there is no selector to compute. One fetch discovers
    /// it for everybody.
    Discovery(String),
    /// The schema is known: one flight per selected representation.
    Variant(String, VarySpec, Selector),
}

impl FlightKey {
    fn base(&self) -> &str {
        match self {
            Self::Discovery(base) | Self::Variant(base, _, _) => base,
        }
    }
}

/// What became of the origin fetch a set of waiters was collapsed onto.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Outcome {
    /// Still running (no leader has published a result yet).
    Pending = 0,
    /// The response was stored; look the key up again.
    Stored = 1,
    /// The response cannot be cached; make your own request.
    Uncacheable = 2,
    /// The fetch failed; one waiter should retry.
    Failed = 3,
    /// No origin failure was established; reselect without arming SIE.
    NotFetched = 4,
}

impl Outcome {
    fn from_u8(v: u8) -> Outcome {
        match v {
            1 => Outcome::Stored,
            2 => Outcome::Uncacheable,
            3 => Outcome::Failed,
            4 => Outcome::NotFetched,
            _ => Outcome::Pending,
        }
    }
}

/// One in-flight origin fetch.
#[derive(Debug)]
pub struct Flight {
    key: FlightKey,
    gate: Semaphore,
    outcome: AtomicU8,
}

impl Flight {
    fn new(key: FlightKey) -> Flight {
        Flight {
            key,
            gate: Semaphore::new(0),
            outcome: AtomicU8::new(Outcome::Pending as u8),
        }
    }

    /// Whether this flight describes the same known computation.
    #[must_use]
    pub fn matches(&self, key: &FlightKey) -> bool {
        &self.key == key
    }

    /// Park until the leader finishes, then report what happened.
    ///
    /// Returns as soon as the flight is already finished.
    pub async fn wait(&self) -> Outcome {
        // `acquire` on a zero-permit semaphore only ever returns `Err`,
        // which is exactly the "gate opened" signal we want.
        let _ = self.gate.acquire().await;
        Outcome::from_u8(self.outcome.load(Ordering::Acquire))
    }

    /// The outcome published so far.
    #[must_use]
    pub fn outcome(&self) -> Outcome {
        Outcome::from_u8(self.outcome.load(Ordering::Acquire))
    }
}

/// Registry of in-flight origin fetches, keyed by what they are fetching.
#[derive(Debug, Default)]
pub struct Collapser {
    // Index by primary key so a cold lookup never scans unrelated flights.
    flights: Mutex<HashMap<String, HashMap<FlightKey, Arc<Flight>>>>,
}

/// The result of trying to join a flight for a key.
#[derive(Debug)]
pub enum Join {
    /// You are the leader: go to the origin, then release the guard.
    Lead(FlightGuard),
    /// Someone else is already fetching this key: park on the flight.
    Wait(Arc<Flight>),
}

/// Leadership token. Publishes its outcome and wakes every waiter on drop.
#[derive(Debug)]
pub struct FlightGuard {
    collapser: Arc<Collapser>,
    key: FlightKey,
    flight: Arc<Flight>,
    outcome: Outcome,
}

impl FlightGuard {
    /// Declare what waiters should do once this flight ends. The last value
    /// set before the guard drops is the one they see. Defaults to
    /// [`Outcome::NotFetched`]: cancellation is not evidence of an origin
    /// failure. Actual origin failures must be published explicitly.
    pub fn set_outcome(&mut self, outcome: Outcome) {
        self.outcome = outcome;
    }

    /// What this guard leads a flight for.
    #[must_use]
    pub fn key(&self) -> &FlightKey {
        &self.key
    }
}

impl Drop for FlightGuard {
    fn drop(&mut self) {
        self.flight
            .outcome
            .store(self.outcome as u8, Ordering::Release);
        {
            let mut flights = self
                .collapser
                .flights
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            // Retire only this guard's slot, and remove empty families.
            if let Some(family) = flights.get_mut(self.key.base()) {
                if family
                    .get(&self.key)
                    .is_some_and(|f| Arc::ptr_eq(f, &self.flight))
                {
                    family.remove(&self.key);
                }
                if family.is_empty() {
                    flights.remove(self.key.base());
                }
            }
        }
        // Wake everyone *after* the registry no longer points at us, so a
        // waiter that loops round immediately can become the next leader.
        self.flight.gate.close();
    }
}

impl Collapser {
    /// Create an empty registry.
    #[must_use]
    pub fn new() -> Arc<Collapser> {
        Arc::new(Collapser::default())
    }

    /// Become the leader for `key`, or get the flight to wait on.
    ///
    /// This is the only place leadership is decided, and it is decided
    /// under one mutex, which is what makes "exactly one origin request per
    /// key" true rather than probable.
    pub fn join(self: &Arc<Self>, key: &FlightKey) -> Join {
        let mut families = self.flights.lock().unwrap_or_else(|e| e.into_inner());
        let flights = families.entry(key.base().to_owned()).or_default();
        if let Some(existing) = Self::conflicting(flights, key) {
            return Join::Wait(Arc::clone(existing));
        }
        let flight = Arc::new(Flight::new(key.clone()));
        flights.insert(key.clone(), Arc::clone(&flight));
        Join::Lead(FlightGuard {
            collapser: Arc::clone(self),
            key: key.clone(),
            flight,
            outcome: Outcome::NotFetched,
        })
    }

    /// Become the leader for `key` only if nobody else is fetching it.
    ///
    /// Used by background `stale-while-revalidate` refreshes, which must
    /// never queue behind (or duplicate) an existing fetch — "trigger ONE
    /// background revalidation" is enforced here.
    pub fn try_lead(self: &Arc<Self>, key: &FlightKey) -> Option<FlightGuard> {
        match self.join(key) {
            Join::Lead(guard) => Some(guard),
            Join::Wait(_) => None,
        }
    }

    /// The flight already fetching `key`, if any, without starting one.
    ///
    /// Used by requests that may wait on an equivalent flight but must never
    /// lead one (see `RadisEdge::lookup_or_collapse`).
    #[must_use]
    pub fn existing(&self, key: &FlightKey) -> Option<Arc<Flight>> {
        let families = self.flights.lock().unwrap_or_else(|e| e.into_inner());
        families
            .get(key.base())
            .and_then(|flights| Self::conflicting(flights, key))
            .cloned()
    }

    // A discovery has no trustworthy schema. It must wait for any live
    // variant of the base key, including one whose stored family was evicted.
    // Conversely, a variant observed before a concurrent eviction must join
    // a discovery registered since that observation. Decide under the same
    // mutex as insertion, so neither ordering can split one acquisition.
    fn conflicting<'a>(
        flights: &'a HashMap<FlightKey, Arc<Flight>>,
        key: &FlightKey,
    ) -> Option<&'a Arc<Flight>> {
        if let Some(exact) = flights.get(key) {
            return Some(exact);
        }
        match key {
            FlightKey::Discovery(base) => flights.iter().find_map(|(other, flight)| match other {
                FlightKey::Variant(candidate, _, _) if candidate == base => Some(flight),
                _ => None,
            }),
            FlightKey::Variant(base, _, _) => flights.get(&FlightKey::Discovery(base.clone())),
        }
    }

    /// Number of flights currently in progress. Diagnostics and tests.
    #[must_use]
    pub fn in_flight(&self) -> usize {
        self.flights
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .map(HashMap::len)
            .sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vary::VarySpec;
    use http::HeaderMap;
    use std::sync::atomic::AtomicU64;
    use std::time::Duration;

    /// The discovery flight for a base key.
    fn cold(key: &str) -> FlightKey {
        FlightKey::Discovery(key.to_string())
    }

    /// The flight for one selected representation.
    fn variant(key: &str, vary: &[&str], request: &[(&str, &str)]) -> FlightKey {
        let vary = if vary.is_empty() {
            VarySpec::None
        } else {
            VarySpec::Fields(vary.iter().map(|n| Box::from(*n)).collect())
        };
        let mut headers = HeaderMap::new();
        for (name, value) in request {
            headers.append(
                http::HeaderName::from_bytes(name.as_bytes()).unwrap(),
                http::HeaderValue::from_str(value).unwrap(),
            );
        }
        FlightKey::Variant(
            key.to_string(),
            vary.clone(),
            Selector::for_request(&vary, &headers),
        )
    }

    fn rt() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap()
    }

    #[test]
    fn existing_finds_a_running_flight_without_starting_one() {
        let collapser = Collapser::new();
        let key = FlightKey::Discovery("GET http://a.example/x".into());
        assert!(collapser.existing(&key).is_none());
        assert_eq!(
            collapser.in_flight(),
            0,
            "a lookup never registers a flight"
        );
        let Join::Lead(guard) = collapser.join(&key) else {
            panic!("the first join leads");
        };
        let found = collapser.existing(&key).expect("the running flight");
        assert_eq!(found.outcome(), Outcome::Pending);
        drop(guard);
        assert!(collapser.existing(&key).is_none());
    }
    #[test]
    fn first_caller_leads_and_the_second_waits() {
        let c = Collapser::new();
        let guard = match c.join(&cold("k")) {
            Join::Lead(g) => g,
            Join::Wait(_) => panic!("first caller must lead"),
        };
        assert!(matches!(c.join(&cold("k")), Join::Wait(_)));
        assert!(matches!(c.join(&cold("other")), Join::Lead(_)));
        drop(guard);
        assert!(matches!(c.join(&cold("k")), Join::Lead(_)));
    }

    #[test]
    fn dropping_the_guard_publishes_the_outcome_and_wakes_waiters() {
        rt().block_on(async {
            let c = Collapser::new();
            let mut guard = match c.join(&cold("k")) {
                Join::Lead(g) => g,
                Join::Wait(_) => unreachable!(),
            };
            let flight = match c.join(&cold("k")) {
                Join::Wait(f) => f,
                Join::Lead(_) => unreachable!(),
            };
            let waiter = tokio::spawn(async move { flight.wait().await });

            tokio::time::sleep(Duration::from_millis(20)).await;
            guard.set_outcome(Outcome::Stored);
            drop(guard);

            assert_eq!(waiter.await.unwrap(), Outcome::Stored);
            assert_eq!(c.in_flight(), 0);
        });
    }

    #[test]
    fn waiting_on_an_already_finished_flight_returns_immediately() {
        rt().block_on(async {
            let c = Collapser::new();
            let mut guard = match c.join(&cold("k")) {
                Join::Lead(g) => g,
                Join::Wait(_) => unreachable!(),
            };
            let flight = match c.join(&cold("k")) {
                Join::Wait(f) => f,
                Join::Lead(_) => unreachable!(),
            };
            guard.set_outcome(Outcome::Uncacheable);
            drop(guard);

            // No lost wakeup: the wait is registered after the close.
            let out = tokio::time::timeout(Duration::from_millis(500), flight.wait())
                .await
                .expect("must not block");
            assert_eq!(out, Outcome::Uncacheable);
        });
    }

    #[test]
    fn cancellation_does_not_establish_an_origin_failure() {
        rt().block_on(async {
            let c = Collapser::new();
            let guard = match c.join(&cold("k")) {
                Join::Lead(g) => g,
                Join::Wait(_) => unreachable!(),
            };
            let flight = match c.join(&cold("k")) {
                Join::Wait(f) => f,
                Join::Lead(_) => unreachable!(),
            };
            drop(guard);
            assert_eq!(flight.wait().await, Outcome::NotFetched);
        });
    }

    #[test]
    fn two_selectors_of_one_key_are_two_independent_flights() {
        let c = Collapser::new();
        let en = variant("k", &["accept-language"], &[("accept-language", "en")]);
        let fr = variant("k", &["accept-language"], &[("accept-language", "fr")]);

        let lead_en = match c.join(&en) {
            Join::Lead(g) => g,
            Join::Wait(_) => panic!("first caller for EN must lead"),
        };
        let lead_fr = match c.join(&fr) {
            Join::Lead(g) => g,
            Join::Wait(_) => panic!("a different representation is a different computation"),
        };
        assert!(
            matches!(c.join(&en), Join::Wait(_)),
            "…and the same one is still single-flighted"
        );
        assert_eq!(c.in_flight(), 2);
        drop((lead_en, lead_fr));
        assert_eq!(c.in_flight(), 0);
    }

    #[test]
    fn a_selector_cannot_be_forged_out_of_header_bytes() {
        // The reason `FlightKey` is typed rather than a joined string: a
        // request can put separators, and anything else, inside a header
        // value. None of these may share a flight.
        let c = Collapser::new();
        let keys = [
            variant("k", &["x-a", "x-b"], &[("x-a", "1"), ("x-b", "2")]),
            variant("k", &["x-a", "x-b"], &[("x-a", "1|2")]),
            variant("k", &["x-a", "x-b"], &[("x-a", "1, 2"), ("x-b", "")]),
            variant("k", &["x-a", "x-b"], &[("x-b", "1"), ("x-a", "2")]),
        ];
        let mut held = Vec::new();
        for key in &keys {
            match c.join(key) {
                Join::Lead(g) => held.push(g),
                Join::Wait(_) => panic!("{key:?} collided with an earlier flight"),
            }
        }
        assert_eq!(c.in_flight(), keys.len());
    }

    #[test]
    fn try_lead_yields_at_most_one_background_refresh() {
        let c = Collapser::new();
        let first = c.try_lead(&cold("k"));
        assert!(first.is_some());
        assert!(c.try_lead(&cold("k")).is_none());
        drop(first);
        assert!(c.try_lead(&cold("k")).is_some());
    }

    #[test]
    fn ten_thousand_waiters_produce_exactly_one_leader() {
        rt().block_on(async {
            let c = Collapser::new();
            let leaders = Arc::new(AtomicU64::new(0));
            let served = Arc::new(AtomicU64::new(0));
            // Stands in for the cache the real proxy consults before it
            // joins a flight.
            let stored = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let start = Arc::new(tokio::sync::Barrier::new(10_001));

            let mut tasks = Vec::with_capacity(10_000);
            for _ in 0..10_000u32 {
                let c = Arc::clone(&c);
                let leaders = Arc::clone(&leaders);
                let served = Arc::clone(&served);
                let stored = Arc::clone(&stored);
                let start = Arc::clone(&start);
                tasks.push(tokio::spawn(async move {
                    start.wait().await;
                    // The real proxy loop in miniature.
                    for _ in 0..4 {
                        if stored.load(Ordering::Acquire) {
                            served.fetch_add(1, Ordering::Relaxed);
                            return;
                        }
                        match c.join(&cold("hot")) {
                            Join::Lead(mut g) => {
                                leaders.fetch_add(1, Ordering::Relaxed);
                                tokio::time::sleep(Duration::from_millis(200)).await;
                                stored.store(true, Ordering::Release);
                                g.set_outcome(Outcome::Stored);
                                drop(g);
                                served.fetch_add(1, Ordering::Relaxed);
                                return;
                            }
                            Join::Wait(f) => {
                                if f.wait().await == Outcome::Stored {
                                    served.fetch_add(1, Ordering::Relaxed);
                                    return;
                                }
                            }
                        }
                    }
                }));
            }
            start.wait().await;
            for t in tasks {
                t.await.unwrap();
            }

            assert_eq!(
                leaders.load(Ordering::Relaxed),
                1,
                "exactly one origin fetch"
            );
            assert_eq!(served.load(Ordering::Relaxed), 10_000);
            assert_eq!(c.in_flight(), 0);
        });
    }

    #[test]
    fn a_failed_leader_hands_off_to_exactly_one_retrying_waiter_per_round() {
        rt().block_on(async {
            let c = Collapser::new();
            let attempts = Arc::new(AtomicU64::new(0));
            let stored = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let start = Arc::new(tokio::sync::Barrier::new(201));

            let mut tasks = Vec::new();
            for _ in 0..200u32 {
                let c = Arc::clone(&c);
                let attempts = Arc::clone(&attempts);
                let stored = Arc::clone(&stored);
                let start = Arc::clone(&start);
                tasks.push(tokio::spawn(async move {
                    start.wait().await;
                    for _ in 0..4 {
                        if stored.load(Ordering::Acquire) {
                            return;
                        }
                        match c.join(&cold("hot")) {
                            Join::Lead(mut g) => {
                                let n = attempts.fetch_add(1, Ordering::Relaxed);
                                tokio::time::sleep(Duration::from_millis(50)).await;
                                // The first two origin attempts fail.
                                if n < 2 {
                                    g.set_outcome(Outcome::Failed);
                                } else {
                                    stored.store(true, Ordering::Release);
                                    g.set_outcome(Outcome::Stored);
                                }
                                return;
                            }
                            Join::Wait(f) => {
                                if f.wait().await == Outcome::Stored {
                                    return;
                                }
                            }
                        }
                    }
                }));
            }
            start.wait().await;
            for t in tasks {
                t.await.unwrap();
            }

            // Two failures then one success: three origin attempts total for
            // 200 concurrent requests, never a herd.
            assert_eq!(attempts.load(Ordering::Relaxed), 3);
        });
    }
    #[test]
    fn eviction_cannot_split_discovery_from_a_live_variant_in_either_order() {
        for variant_first in [false, true] {
            let c = Collapser::new();
            let warm = variant("k", &["accept-language"], &[("accept-language", "en")]);
            let discovery = cold("k");
            let (first, second) = if variant_first {
                (&warm, &discovery)
            } else {
                (&discovery, &warm)
            };
            let Join::Lead(guard) = c.join(first) else {
                panic!("initial leader")
            };
            assert!(matches!(c.join(second), Join::Wait(_)));
            assert!(c.existing(second).is_some());
            assert!(
                c.try_lead(second).is_none(),
                "background refresh also joins"
            );
            assert!(matches!(c.join(&cold("other")), Join::Lead(_)));
            assert_eq!(c.in_flight(), 1);
            drop(guard); // cancellation also releases the cross-kind waiter
            assert!(c.existing(second).is_none());
            assert!(matches!(c.join(second), Join::Lead(_)));
        }
    }

    #[test]
    fn discovery_waits_until_all_live_variants_have_finished() {
        let c = Collapser::new();
        let en = variant("k", &["accept-language"], &[("accept-language", "en")]);
        let fr = variant("k", &["accept-language"], &[("accept-language", "fr")]);
        let Join::Lead(a) = c.join(&en) else {
            panic!("en leader")
        };
        let Join::Lead(b) = c.join(&fr) else {
            panic!("distinct variant remains concurrent")
        };
        assert!(matches!(c.join(&cold("k")), Join::Wait(_)));
        drop(a);
        assert!(matches!(c.join(&cold("k")), Join::Wait(_)));
        drop(b);
        assert!(matches!(c.join(&cold("k")), Join::Lead(_)));
    }
}
