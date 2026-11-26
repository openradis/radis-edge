//! The in-memory store: variant families, stored responses, freshness
//! arithmetic, the `Cache-Groups` index, the two fences, and LRU eviction.
//!
//! # One family per primary key, one schema per family
//!
//! A primary key ([`key`]: method + normalized URI origin + path-and-query)
//! names a **resource**. A resource may have several **representations**,
//! chosen by the request header fields the origin nominates with `Vary`.
//! So the store is `base key -> variant family`, and a family holds one
//! normalized [`VarySpec`] plus the variants stored under it.
//!
//! All variants of one family share that one schema. Heterogeneous
//! per-variant `Vary` sets are forbidden, and not for tidiness: with
//! variant A declaring `Vary: Accept-Language` and variant B declaring
//! `Vary: Accept-Encoding`, an arriving request has no single, well-defined
//! selector, so there is no coherent identity to collapse concurrent
//! fetches on before the origin has answered. One schema per family is what
//! makes "the flight for *this* representation" a thing that exists.
//!
//! A full response whose normalized `Vary` field-name set differs from its
//! family's is therefore a **schema transition**: the old variants are
//! removed, the new schema is installed, and the response becomes the first
//! variant under it. `VarySpec::None` is a real schema and takes part in
//! this like any other — `None -> Fields(...)` and `Fields(...) -> None`
//! are ordinary transitions, never special cases.
//!
//! # Two fences, two kinds of authority
//!
//! The store carries two monotonically increasing counters, and keeping
//! them distinct is load-bearing:
//!
//! | Counter | Protects | Advanced by | Question it answers |
//! | --- | --- | --- | --- |
//! | **invalidation generation** | *content* authority | every accepted invalidation | may this response be **fresh**? |
//! | **schema epoch** | *representation-identity* authority | every installed schema | may this response **redefine what a representation is**? |
//!
//! They are symmetric: content changes, so the invalidation generation
//! prevents an older fetch from resurrecting superseded bytes; identity
//! changes, so the schema epoch prevents an older fetch from resurrecting a
//! superseded `Vary` schema. Reusing one counter for both would conflate
//! two independent authorities — an invalidation would silently license a
//! schema revert, and a schema transition would silently license stale
//! content.
//!
//! ## Invalidation is retention without service
//!
//! RFC 9111 §4.4 and RFC 9875 both say the same thing about an invalidated
//! stored response: it must be *validated* before it is used again. They do
//! not say the bytes must be dropped. So the invalidated marker lives in the
//! *variant*, not in the (shared, immutable) [`StoredResponse`], and the
//! bytes survive — but an invalidated variant is not servable by any route:
//! not fresh, not `stale-while-revalidate`, not `stale-if-error`. It is a
//! revalidation candidate and nothing else. An invalidation may mean a
//! revoked permission, a corrected price, or removed content, and a cache
//! cannot tell "merely old" from "known wrong".
//!
//! ## The invalidation fence
//!
//! Marking the entries that are *already stored* is not enough. Consider:
//!
//! ```text
//! t0  GET /article/1        cold miss, origin fetch begins
//! t1  the article changes
//! t2  invalidation of "article:1" accepted — nothing stored yet to mark
//! t3  the t0 fetch completes and stores … the pre-t1 body, as fresh
//! ```
//!
//! The store at t3 would resurrect content the operator has already
//! declared obsolete. The fence closes that window with the **invalidation
//! generation**:
//!
//! - every fetch (foreground fill *and* background revalidation) calls
//!   [`Cache::begin_fetch`] before it goes to the origin, capturing the
//!   generation current at that moment;
//! - every accepted invalidation advances the generation and records it
//!   against each `(URI origin, group name)` identity it touched
//!   ([`Cache::invalidate_groups`]), each key it touched
//!   ([`Cache::invalidate_key`]), and each stored variant it marked;
//! - [`Cache::store`] and [`Cache::refresh_after_not_modified`] take that
//!   [`Fetch`] token back and compare. If any group the response declares,
//!   the key it lands on, or the **variant** it replaces was invalidated
//!   *after* the fetch began, the response is installed already-invalidated
//!   ([`Admission::Fenced`]) and a `304` that would have certified a
//!   variant is discarded outright ([`Refreshed::Fenced`]).
//!
//! The fence is per *variant*, not per family, in both directions: an
//! invalidation naming `article:fr` marks the French variant and leaves
//! its siblings servable, and the variant stamp that catches a response
//! whose group set *changed* follows that selector even after its row is evicted.
//! Broad family-wide invalidation would be simpler and wrong — it would
//! turn "the French translation changed" into "revalidate every language".
//!
//! The invariant this buys, and the reason both halves live under one
//! mutex: **once an invalidation is accepted, work in that URI origin that
//! began before and is named by the invalidation can never later become
//! fresh.** The scoped identity check is just as important in reverse: an
//! event in origin B cannot fence work in origin A merely because both use
//! the same group string.
//!
//! The per-name generation records are pruned rather than accumulated: a
//! record can only ever fence a fetch that started before it, so any record
//! at or below the *oldest live* `Fetch` generation for the same URI origin
//! is discarded when that watermark advances. Dropping the last fetch removes
//! that origin's history immediately. Each active origin retains at most
//! 4,096 records and 1 MiB of accounted fence payload. At either limit the
//! detailed history compacts to one origin-scoped generation: older fetches
//! are conservatively fenced, but existing unrelated entries remain usable.
//! A slow fetch cannot retain another origin's history. Schema authority
//! needs one additional record per key with live work, released with its last
//! token; it survives complete family eviction in the meantime.
//!
//! ## The schema epoch
//!
//! ```text
//! t0  fetch A begins under schema S1   (captures epoch e)
//! t1  fetch B begins under schema S1   (captures epoch e)
//! t2  A returns declaring S2           — the family transitions, epoch -> e'
//! t3  B returns declaring S1           — B must NOT revert the family
//! ```
//!
//! B is not wrong about anything except *when* it looked. Its response is
//! still served to its client; what it may not do is redefine the family's
//! identity on the strength of an observation A has already superseded.
//! [`Cache::begin_fetch`] captures the family's epoch, and [`Cache::store`]
//! refuses a schema change from a fetch whose epoch has moved on
//! ([`Admission::SchemaSuperseded`]) — under the same lock that would have
//! performed the transition, so there is no window between the check and
//! the mutation.
//!
//! # Eviction
//!
//! True least-recently-*used*, over **variants** rather than families: a
//! `HashMap` of families plus a `BTreeMap<tick, variant id>` ordering index
//! that spans every family. Every lookup and every store stamps the variant
//! with a fresh monotonically increasing tick and moves it in the index, so
//! evicting is `pop_first` on the index — `O(log n)` per operation with no
//! unsafe intrusive list. This was chosen over random eviction because a
//! reference edge should be predictable under a demo: the entry you just
//! asked for is the one you are least likely to lose.
//!
//! Three bounds apply, in this order:
//!
//! - `--max-variants-per-key` bounds one family, so a resource that varies
//!   on a high-cardinality field cannot fill the store by itself;
//! - `--max-entries` bounds the whole store, and it counts **stored
//!   responses** — one URI with five variants is five entries, not one;
//! - `--max-cache-bytes` bounds the whole store in *bytes*, because an
//!   entry count is not a memory envelope: 10,000 entries of 8 MiB each is
//!   80 GiB of perfectly legal bodies.
//!
//! Whichever bound evicts, the surgery is the same and is one function:
//! the variant leaves its family, the global count drops, the accounted
//! byte total drops by exactly what that variant was charged, the LRU index
//! loses its tick, the family's group membership is recomputed (a group is
//! only claimed while some variant still declares it), and a family whose
//! last variant left is removed outright rather than lingering as an empty
//! shell with a dangling group-index reference.
//!
//! # The byte budget, and what a variant is charged
//!
//! [`accounted_bytes`] is the whole definition, and it is deliberately a
//! *conservative approximation* rather than a measurement: it is computed
//! from the same values the store is about to own, under the same lock, so
//! it cannot drift from what is actually held. What it charges one variant:
//!
//! | Charged | How |
//! | --- | --- |
//! | the stored body | exact length (zero for a `HEAD` entry) |
//! | the owned response header block | name + value bytes per field, plus [`HEADER_FIELD_OVERHEAD`] for the field's structure |
//! | the primary key | its length, charged to *every* variant of the family |
//! | the selector values | value bytes plus per-field/per-value overhead ([`Selector::accounted_bytes`]) |
//! | group identities | [`GROUP_COPIES`] × the name and [`GROUP_ORIGIN_COPIES`] × the URI origin, plus [`GROUP_OVERHEAD`] — a name is owned by the stored response, by its family's `claimed` set, and by the global index; the latter two are origin-scoped |
//! | fixed structure | [`VARIANT_OVERHEAD_BYTES`] for the `StoredResponse`, its `Arc`, the `Variant`, the LRU index node and the map slots |
//!
//! Every one of those over-counts rather than under-counts: an `Arc<str>`
//! key is one allocation shared by a whole family but is charged per
//! variant; a group claimed by four variants is charged four times; a
//! `Bytes` header value sharing one wire buffer is charged in full; a
//! standard `HeaderName` allocates nothing at all and is still charged its
//! text. Sharing therefore always makes the real footprint *smaller* than
//! the number the budget enforces.
//!
//! What it does **not** cover, stated plainly because a budget that implies
//! more than it delivers is worse than none:
//!
//! - allocator slack, fragmentation, and resident pages the allocator keeps
//!   after an eviction. This budget bounds the cache's *logical* footprint;
//!   bounding the process's resident set is a container memory limit's job
//!   (see `DEPLOYMENT.md`);
//! - the *capacity* of the global `HashMap`, `BTreeMap` and group-index
//!   tables — only each variant's contribution to them;
//! - fence history (separately limited per active origin, as above) and one
//!   schema record per key with a live fetch; bound active origin work with
//!   the admission gate and the front proxy's connection limits;
//! - anything outside the store: connection and request buffers, bodies
//!   still being read, and collapse waiters. Those are the front layer's
//!   and `--collapse-wait-ms`'s business, not the cache's.
//!
//! Enforcement is not a second bookkeeping path. A store that would exceed
//! the budget evicts through the global LRU eviction — the same atomic
//! operation `--max-entries` uses, under the same lock, in the same
//! critical section as the insert that triggered it. A single response
//! whose accounted cost exceeds the *entire* budget is served to its client
//! and not stored at all ([`Admission::TooLarge`], reported with the
//! existing `detail="too-large"` vocabulary): evicting the whole cache to
//! make room for one response that would immediately fill it is not a
//! trade any operator wants made silently.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http::HeaderMap;

use crate::key;
use crate::policy::StorePlan;
use crate::vary::{Selector, VarySpec};

/// Bytes charged for one stored variant's fixed structure, on top of every
/// byte of payload it owns.
///
/// Covers the [`StoredResponse`] struct, its `Arc` allocation, the
/// `Variant`, the variant's entry in the LRU ordering index, and its share
/// of the family/`HashMap` slots. Measured on `x86_64` those come to a few
/// hundred bytes; 512 is chosen to stay comfortably above them rather than
/// to be exact, because the one direction this must never err in is low.
pub const VARIANT_OVERHEAD_BYTES: usize = 512;

/// Bytes charged per stored response header field, on top of its name and
/// value text.
///
/// A `HeaderMap` bucket holds a `HeaderName` (32 bytes), a `HeaderValue`
/// (32 bytes), a hash and link fields, plus the map's own position table —
/// and the table is over-allocated relative to the field count.
pub const HEADER_FIELD_OVERHEAD: usize = 128;

/// How many times one group name is owned per stored variant.
///
/// Three copies of the wire name: the stored response's own `groups`
/// vector, its family's origin-scoped `claimed` set, and the key of the
/// global group index. A family with several variants claiming one group,
/// or several families claiming it, owns fewer copies than this charges —
/// the conservative direction.
pub const GROUP_COPIES: usize = 3;

/// How many times a group's URI-origin scope is owned per stored variant.
///
/// The stored response retains only the wire group name. Its family's
/// `claimed` set and the global index each own the origin discriminator.
pub const GROUP_ORIGIN_COPIES: usize = 2;

/// Bytes charged per group name per variant, on top of the text counted by
/// [`GROUP_COPIES`] and [`GROUP_ORIGIN_COPIES`]: the owned strings and their
/// hash-set slots.
pub const GROUP_OVERHEAD: usize = 160;

/// What one stored variant is charged against `--max-cache-bytes`.
///
/// See the module docs for the full table, and for the explicit list of
/// what this does and does not cover. Every term over-counts on purpose:
/// the number this returns is an upper bound on the bytes the store owns
/// because of this variant, so the budget can never be quietly exceeded by
/// ownership it failed to notice.
///
/// It is a free function, and public, so that the proxy can ask the same
/// question at response-header time that [`Cache::store`] will ask under
/// the lock — which is what keeps a `Cache-Status` `stored` claim truthful
/// for a response the byte budget is about to refuse.
#[must_use]
pub fn accounted_bytes(
    key: &str,
    selector: &Selector,
    headers: &HeaderMap,
    body_len: usize,
    groups: &[String],
) -> usize {
    let header_bytes: usize = headers
        .iter()
        .map(|(name, value)| name.as_str().len() + value.as_bytes().len() + HEADER_FIELD_OVERHEAD)
        .sum();
    let group_bytes: usize = groups
        .iter()
        .map(|g| {
            GROUP_COPIES * g.len()
                + GROUP_ORIGIN_COPIES * key::origin_from_cache_key(key).len()
                + GROUP_OVERHEAD
        })
        .sum();
    VARIANT_OVERHEAD_BYTES
        .saturating_add(body_len)
        .saturating_add(header_bytes)
        .saturating_add(key.len())
        .saturating_add(selector.accounted_bytes())
        .saturating_add(group_bytes)
}

/// What a stored variant costs, from the variant itself.
fn variant_cost(key: &str, selector: &Selector, entry: &StoredResponse) -> usize {
    accounted_bytes(
        key,
        selector,
        &entry.headers,
        entry.body.len(),
        &entry.groups,
    )
}

/// A response held in the store, together with everything needed to decide
/// later whether it may still be used.
#[derive(Debug, Clone)]
pub struct StoredResponse {
    /// Response status. Only `200` is stored in v0.
    pub status: u16,
    /// Origin response headers, with hop-by-hop fields, `Age`,
    /// `Age` and (for non-`HEAD`) `Content-Length` removed.
    pub headers: HeaderMap,
    /// Response body. Always empty for a stored `HEAD`.
    pub body: Bytes,
    /// This entry was produced by a `HEAD` request, so it has no body and
    /// its stored `Content-Length` must be replayed rather than recomputed.
    pub is_head: bool,
    /// The full response was fetched with `Authorization`. A `304` retains
    /// these bytes, so RFC 9111 §3.5's explicit sharing permission must
    /// still hold after its metadata update, even for an anonymous caller.
    pub authorization_used: bool,
    /// When this entry entered (or was last revalidated into) the store.
    pub stored_at: Instant,
    /// The `Age` the response already had when it reached us (RFC 9111 §4.2.3).
    pub initial_age: Duration,
    /// Freshness lifetime for this shared cache.
    pub ttl: Duration,
    /// `stale-while-revalidate` window beyond `ttl`.
    pub swr: Option<Duration>,
    /// `stale-if-error` window beyond `ttl`.
    pub sie: Option<Duration>,
    /// The origin forbade serving a stale copy.
    pub must_revalidate: bool,
    /// The origin forbade *any* reuse without successful validation first
    /// (`Cache-Control: no-cache` on the response). Distinct from
    /// `must_revalidate`, which only constrains reuse once `ttl` has
    /// elapsed: this one applies while the entry is nominally fresh too.
    pub requires_validation: bool,
    /// Groups declared by `Cache-Groups` on this response (RFC 9875).
    pub groups: Vec<String>,
}

impl StoredResponse {
    /// Current age: corrected age at storage (Date, received Age and exchange
    /// time), followed by body buffering and local residence time.
    #[must_use]
    pub fn age_at(&self, now: Instant) -> Duration {
        // `Age` is origin-controlled and parses as the full `u64` range.
        // Saturate rather than letting `u64::MAX` seconds plus time held in
        // this cache panic the process.
        self.initial_age
            .saturating_add(now.saturating_duration_since(self.stored_at))
    }

    /// Remaining freshness in whole seconds, negative once stale. This is
    /// the value reported as the `ttl` parameter of `Cache-Status`
    /// (RFC 9211 §2.4, which explicitly permits negative values).
    ///
    /// Rounded *down*, not truncated toward zero: an entry with 0.4 seconds
    /// of freshness left reports `0`, and one that expired 0.6 seconds ago
    /// reports `-1`. Truncation would let a stale entry advertise `ttl=0`,
    /// which reads as "expires right now" rather than "already expired".
    #[must_use]
    pub fn ttl_remaining_at(&self, now: Instant) -> i64 {
        // Duration's full u64-seconds range, even in nanoseconds, fits i128.
        // Subtract before limiting the result; clamping both operands can
        // otherwise turn two very old but unequal values into ttl=0.
        let ttl = self.ttl.as_nanos() as i128;
        let age = self.age_at(now).as_nanos() as i128;
        let seconds = (ttl - age).div_euclid(1_000_000_000);
        i64::try_from(seconds).unwrap_or(if seconds < 0 { i64::MIN } else { i64::MAX })
    }
}

/// How a stored entry may be used right now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Usability {
    /// Within its freshness lifetime: serve it.
    Fresh,
    /// Stale but inside the `stale-while-revalidate` window: serve it and
    /// refresh in the background.
    StaleWhileRevalidate,
    /// Not servable now, but inside the `stale-if-error` window: usable
    /// only if the origin fails.
    StaleIfErrorOnly,
    /// Not usable at all. Every invalidated entry, and every entry whose
    /// origin said `no-cache`, lands here: both are validation candidates
    /// rather than servable responses.
    Unusable,
}

/// The selected variant of a lookup that found one.
#[derive(Debug, Clone)]
pub struct Hit {
    /// The stored response.
    pub entry: Arc<StoredResponse>,
    /// The family's schema, and the selector this variant is stored under.
    /// Carried out of the lookup so that a flight key, a background
    /// refresh, or a `304` can name *this* representation and no other.
    pub vary: VarySpec,
    /// The selector that selected this variant.
    pub selector: Selector,
    /// Whether this variant has been invalidated (RFC 9875 group
    /// invalidation, or RFC 9111 §4.4 URI invalidation). An invalidated
    /// variant is never servable; it is kept only so that a conditional
    /// revalidation can reuse its body.
    pub invalidated: bool,
    /// What may be done with it right now.
    pub usability: Usability,
    /// Remaining freshness in seconds; negative when stale.
    pub ttl_remaining: i64,
}

/// What a lookup found.
#[derive(Debug, Clone)]
pub enum Lookup {
    /// No stored family: this request needs an origin response. Retained
    /// schema authority may still fence older work. RFC 9211: `fwd=miss`.
    Miss,
    /// A family exists — so the schema *is* known — but no stored variant
    /// matches this request's selector. RFC 9211 calls this
    /// `fwd=vary-miss`, and the distinction is worth reporting: the cache
    /// holds this resource, just not this representation.
    VaryMiss {
        /// The family's schema.
        vary: VarySpec,
        /// This request's selector under it.
        selector: Selector,
    },
    /// A variant matched.
    Hit(Box<Hit>),
}

/// What became of a response handed to [`Cache::store`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Admission {
    /// Installed as a usable variant.
    Admitted,
    /// An invalidation was accepted after this fetch began, so the response
    /// was installed already-invalidated. It will have to be revalidated
    /// before it can be served.
    Fenced,
    /// This response declares a different `Vary` schema from the family's,
    /// but the family's schema has already moved on since this fetch began.
    /// Installing it would revert an identity decision a *later* fetch has
    /// already made, so nothing was stored. The response is still perfectly
    /// good to serve to the client that asked for it.
    SchemaSuperseded,
    /// This one response is charged more bytes than `--max-cache-bytes`
    /// allows the whole store, so nothing was stored and nothing was
    /// evicted to try. Serving it is fine; emptying the cache for something
    /// that would immediately overflow it is not.
    TooLarge,
}

/// What became of a `304 Not Modified` handed to
/// [`Cache::refresh_after_not_modified`].
#[derive(Debug, Clone)]
pub enum Refreshed {
    /// The stored variant was refreshed: new metadata, same body, and any
    /// invalidation cleared. The returned response is the exact merged value
    /// installed by this operation. It remains available to the validating
    /// client even if byte-budget trimming immediately evicts it again.
    Applied(Arc<StoredResponse>),
    /// An invalidation was accepted after the validating request began, so
    /// the `304` was discarded whole rather than being allowed to certify a
    /// representation the origin had already been told was obsolete.
    Fenced,
    /// The variant that was validated is no longer the one under this key
    /// and selector — it was replaced or evicted while the conditional
    /// request was in flight. The `304` answers a question about a
    /// representation this cache no longer holds, so it is discarded.
    Superseded,
    /// The merged metadata yields a different `Vary` schema from the
    /// family's. The exact observed family was retired atomically, and
    /// its new schema authority is retained while older fetches remain.
    /// No body arrived: the caller must obtain a full response instead.
    SchemaChanged,
}

/// One stored representation.
struct Variant {
    selector: Selector,
    entry: Arc<StoredResponse>,
    tick: u64,
    /// The invalidation generation at which this variant was invalidated,
    /// if it has been. `None` means usable.
    invalidated_at: Option<u64>,
    /// What this variant was charged against `--max-cache-bytes`, recorded
    /// at the moment it was charged so that removing it can subtract
    /// *exactly* what adding it added. Recomputing at eviction time would
    /// be one arithmetic drift away from a total that slowly stops meaning
    /// anything; `Cache::check_invariants` asserts the recomputation agrees
    /// with what is recorded here anyway.
    bytes: usize,
}

/// Every representation of one primary key, under one schema.
struct VariantFamily {
    vary: VarySpec,
    /// The schema epoch this family's `vary` was installed at. See the
    /// module docs: this is identity authority, not content authority.
    epoch: u64,
    variants: Vec<Variant>,
    /// The union of every variant's `Cache-Groups`. Kept so the global
    /// group index can be updated by difference rather than rebuilt.
    claimed: HashSet<ScopedGroup>,
}

impl VariantFamily {
    fn position(&self, selector: &Selector) -> Option<usize> {
        self.variants.iter().position(|v| v.selector == *selector)
    }

    /// The index of the least recently used variant. Only `None` for an
    /// empty family, which never exists outside the middle of a mutation.
    fn lru(&self) -> Option<usize> {
        self.variants
            .iter()
            .enumerate()
            .min_by_key(|(_, v)| v.tick)
            .map(|(i, _)| i)
    }

    fn claims(&self, origin: &str) -> HashSet<ScopedGroup> {
        self.variants
            .iter()
            .flat_map(|v| v.entry.groups.iter().map(|g| ScopedGroup::new(origin, g)))
            .collect()
    }
}

/// One opaque group name within the URI origin that owns it.
///
/// RFC 9875 names remain unchanged on the wire. Scoping is an internal
/// cache identity property required by delivery profile §7.2.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ScopedGroup {
    origin: Box<str>,
    name: Box<str>,
}

impl ScopedGroup {
    fn new(origin: &str, name: &str) -> Self {
        Self {
            origin: Box::from(origin),
            name: Box::from(name),
        }
    }
}

// History is separate from stored rows: eviction must not erase the
// authority that a live fetch has already lost. Limit both cardinality and
// accounted payload; a progressing origin stream cannot pin unbounded names.
const MAX_FENCE_RECORDS_PER_ORIGIN: usize = 4096;
const MAX_FENCE_BYTES_PER_ORIGIN: usize = 1024 * 1024;

#[derive(Clone, PartialEq, Eq, Hash)]
enum Fence {
    Group(Box<str>),
    Key(Box<str>),
    Variant {
        key: Box<str>,
        vary: VarySpec,
        selector: Selector,
    },
}

impl Fence {
    fn bytes(&self) -> usize {
        // Conservative logical charge, not allocator/RSS accounting.
        256 + match self {
            Self::Group(name) | Self::Key(name) => name.len(),
            Self::Variant {
                key,
                vary,
                selector,
            } => {
                key.len()
                    + selector.accounted_bytes()
                    + vary.fields().iter().map(|f| f.len() + 64).sum::<usize>()
            }
        }
    }
}

#[derive(Default)]
struct OriginFences {
    live: BTreeMap<u64, usize>,
    records: HashMap<Fence, u64>,
    bytes: usize,
    // On overflow, conservatively fence older work in this origin. This
    // never marks unrelated stored entries, or work in another origin.
    compacted_through: u64,
}

impl OriginFences {
    fn remember(&mut self, fence: Fence, generation: u64) {
        if generation <= self.compacted_through {
            return;
        }
        if let Some(stamp) = self.records.get_mut(&fence) {
            *stamp = (*stamp).max(generation);
            return;
        }
        let bytes = fence.bytes();
        if self.records.len() >= MAX_FENCE_RECORDS_PER_ORIGIN
            || bytes > MAX_FENCE_BYTES_PER_ORIGIN.saturating_sub(self.bytes)
        {
            // A delayed fenced admission can add lineage using an older
            // event's stamp. Compaction must also preserve every newer
            // event already retained, not rewind to that admission's stamp.
            let through = self
                .records
                .values()
                .copied()
                .max()
                .unwrap_or(0)
                .max(generation);
            self.records.clear();
            self.bytes = 0;
            self.compacted_through = through;
            return;
        }
        self.bytes += bytes;
        self.records.insert(fence, generation);
    }

    fn prune(&mut self) {
        let watermark = self.live.keys().next().copied().unwrap_or(u64::MAX);
        self.records.retain(|fence, generation| {
            if *generation <= watermark {
                self.bytes -= fence.bytes();
                false
            } else {
                true
            }
        });
        if self.compacted_through <= watermark {
            self.compacted_through = 0;
        }
    }
}

struct LiveKey {
    fetches: usize,
    // Latest identity, including while the stored family is absent.
    schema: Option<(VarySpec, u64)>,
}

#[derive(Default)]
struct Inner {
    families: HashMap<Arc<str>, VariantFamily>,
    /// Access order over *variants*: tick -> (base key, selector). The
    /// lowest tick is the global LRU victim.
    order: BTreeMap<u64, (Arc<str>, Selector)>,
    /// `Cache-Groups` index: (URI origin, group name) -> base keys with at
    /// least one variant claiming it.
    groups: HashMap<ScopedGroup, HashSet<Arc<str>>>,
    /// Total stored representations. This, not the family count, is what
    /// `--max-entries` bounds and what the status endpoint reports.
    stored: usize,
    /// Sum of every live variant's `bytes`. This is what
    /// `--max-cache-bytes` bounds.
    bytes: usize,
    tick: u64,
    /// The invalidation clock. Advanced by every accepted invalidation,
    /// never by anything else. The clock is intentionally global and
    /// bounded: the identities recorded at each generation are scoped,
    /// which is sufficient to keep one origin from fencing another without
    /// retaining one permanent counter per attacker-controlled authority.
    generation: u64,
    /// The schema clock. Advanced by every installed `Vary` schema, never
    /// by anything else. Deliberately *not* the same counter as
    /// `generation` — see the module docs.
    epoch: u64,
    /// Only origins with live fetches own history. Pruning never scans
    /// another origin, and compaction bounds each origin's fence history.
    fences: HashMap<Box<str>, OriginFences>,
    /// One schema record per key with a live fetch, not per evicted key.
    live_keys: HashMap<Box<str>, LiveKey>,
}

/// A bounded, in-memory, group-indexed store of variant families.
pub struct Cache {
    inner: Arc<Mutex<Inner>>,
    max_entries: usize,
    max_variants_per_key: usize,
    max_bytes: usize,
}

/// Proof that a fetch began at a particular invalidation generation, under
/// a particular representation schema.
///
/// Held for the lifetime of an origin fetch and handed back to
/// [`Cache::store`] / [`Cache::refresh_after_not_modified`], which is what
/// makes it impossible to install a response without saying when the work
/// that produced it started, and what it believed the resource's
/// representations to be. Dropping it retires the fetch's contribution to
/// the fence-pruning watermark.
pub struct Fetch {
    inner: Arc<Mutex<Inner>>,
    /// URI origin this token was minted for. Store operations fail closed
    /// if a token is ever paired with another origin's key.
    origin: Box<str>,
    key: Box<str>,
    started_at: u64,
    schema_epoch: u64,
    request_sent: Instant,
    response_age: std::sync::OnceLock<crate::headers::ResponseAge>,
}

impl Fetch {
    /// Capture transport timing before draining a response body or merging a 304.
    pub(crate) fn record_response(&self, headers: &HeaderMap) {
        self.response_age.get_or_init(|| {
            crate::headers::ResponseAge::new(
                headers,
                self.request_sent,
                Instant::now(),
                std::time::SystemTime::now(),
            )
        });
    }

    /// Correct received Age for all elapsed time up to storage, including
    /// response delay and body buffering, without starting a new lifetime.
    pub(crate) fn initial_age_at(&self, received_age: Duration, now: Instant) -> Duration {
        self.response_age.get().map_or_else(
            || received_age.saturating_add(now.saturating_duration_since(self.request_sent)),
            |age| age.at(now),
        )
    }

    /// The invalidation generation current when this fetch began.
    #[must_use]
    pub fn started_at(&self) -> u64 {
        self.started_at
    }

    /// The latest known schema epoch, including history retained after
    /// eviction, or `0` when no schema authority exists for this key.
    #[must_use]
    pub fn schema_epoch(&self) -> u64 {
        self.schema_epoch
    }
}

impl std::fmt::Debug for Fetch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Fetch")
            .field("origin", &self.origin)
            .field("started_at", &self.started_at)
            .field("schema_epoch", &self.schema_epoch)
            .finish()
    }
}

impl Drop for Fetch {
    fn drop(&mut self) {
        let mut inner = lock(&self.inner);
        if let Some(live) = inner.live_keys.get_mut(self.key.as_ref()) {
            live.fetches -= 1;
            if live.fetches == 0 {
                inner.live_keys.remove(self.key.as_ref());
            }
        }
        if let Some(origin) = inner.fences.get_mut(self.origin.as_ref()) {
            let before = origin.live.keys().next().copied();
            if let std::collections::btree_map::Entry::Occupied(mut e) =
                origin.live.entry(self.started_at)
            {
                *e.get_mut() -= 1;
                if *e.get() == 0 {
                    e.remove();
                }
            }
            if origin.live.is_empty() {
                inner.fences.remove(self.origin.as_ref());
            } else if before != origin.live.keys().next().copied() {
                origin.prune();
            }
        }
    }
}

/// A poisoned cache mutex means a panic happened while holding it. The data
/// structure is still internally consistent (every critical section is
/// panic-free arithmetic and map surgery), so recovering is strictly better
/// for availability than taking the process down.
fn lock(inner: &Arc<Mutex<Inner>>) -> std::sync::MutexGuard<'_, Inner> {
    inner.lock().unwrap_or_else(|e| e.into_inner())
}

impl Cache {
    /// Create an empty cache holding at most `max_entries` stored
    /// responses in total, at most `max_variants_per_key` of them under any
    /// one primary key, and at most `max_bytes` of [`accounted_bytes`]
    /// across the whole store.
    #[must_use]
    pub fn new(max_entries: usize, max_variants_per_key: usize, max_bytes: usize) -> Self {
        Cache {
            inner: Arc::new(Mutex::new(Inner::default())),
            max_entries: max_entries.max(1),
            max_variants_per_key: max_variants_per_key.max(1),
            max_bytes: max_bytes.max(1),
        }
    }

    /// Accounted bytes currently held. Diagnostics and tests.
    ///
    /// The sum of what every live variant was charged — see
    /// [`accounted_bytes`] for exactly what that covers, and for what it
    /// deliberately does not.
    #[must_use]
    pub fn bytes(&self) -> usize {
        self.lock().bytes
    }

    /// The configured total-byte budget.
    #[must_use]
    pub fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    /// Could a variant charged `cost` ever be stored, budget-wise?
    ///
    /// `false` means [`Cache::store`] will answer [`Admission::TooLarge`]
    /// however empty the store is. Needs no lock: the budget is fixed at
    /// startup, and this question is about the response, not about what is
    /// currently held.
    #[must_use]
    pub fn admits_bytes(&self, cost: usize) -> bool {
        cost <= self.max_bytes
    }

    /// Number of stored **responses**, including invalidated ones.
    ///
    /// A resource with five variants counts five. This is what
    /// `--max-entries` bounds and what the status endpoint publishes as
    /// `entries`; counting families instead would let one URI hold an
    /// unbounded number of responses inside a bound that looked respected.
    #[must_use]
    pub fn len(&self) -> usize {
        self.lock().stored
    }

    /// Is the store empty?
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Number of primary keys with at least one stored variant.
    /// Diagnostics and tests.
    #[must_use]
    pub fn families(&self) -> usize {
        self.lock().families.len()
    }

    /// How many variants are stored under one primary key. Diagnostics and
    /// tests.
    #[must_use]
    pub fn variants(&self, key: &str) -> usize {
        self.lock()
            .families
            .get(key)
            .map_or(0, |f| f.variants.len())
    }

    /// The schema currently in force for a primary key, if any.
    #[must_use]
    pub fn vary_spec(&self, key: &str) -> Option<VarySpec> {
        self.lock().families.get(key).map(|f| f.vary.clone())
    }

    /// The schema epoch currently in force for a primary key. Diagnostics
    /// and tests.
    #[must_use]
    pub fn schema_epoch(&self, key: &str) -> Option<u64> {
        self.lock().families.get(key).map(|f| f.epoch)
    }

    /// Register the start of an origin fetch, capturing both the
    /// invalidation generation and the schema epoch it began under.
    ///
    /// Call this immediately *before* the request goes to the origin — for
    /// a foreground fill and for a background revalidation alike — and keep
    /// the token until the result has been handed to [`Cache::store`] or
    /// [`Cache::refresh_after_not_modified`].
    #[must_use]
    pub fn begin_fetch(&self, key: &str) -> Fetch {
        let mut inner = self.lock();
        let origin = key::origin_from_cache_key(key);
        let started_at = inner.generation;
        let schema = inner.families.get(key).map(|f| (f.vary.clone(), f.epoch));
        let live_key = inner
            .live_keys
            .entry(Box::from(key))
            .or_insert(LiveKey { fetches: 0, schema });
        live_key.fetches += 1;
        let schema_epoch = live_key.schema.as_ref().map_or(0, |(_, epoch)| *epoch);
        *inner
            .fences
            .entry(Box::from(origin))
            .or_default()
            .live
            .entry(started_at)
            .or_insert(0) += 1;
        drop(inner);
        Fetch {
            inner: Arc::clone(&self.inner),
            origin: Box::from(origin),
            key: Box::from(key),
            started_at,
            schema_epoch,
            request_sent: Instant::now(),
            response_age: std::sync::OnceLock::new(),
        }
    }

    /// The current invalidation generation. Diagnostics and tests.
    #[must_use]
    pub fn generation(&self) -> u64 {
        self.lock().generation
    }

    /// How many detailed group, key and variant fence records are retained.
    /// Excludes the one compaction watermark per active origin.
    #[must_use]
    pub fn fence_records(&self) -> usize {
        let inner = self.lock();
        inner.fences.values().map(|f| f.records.len()).sum()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        lock(&self.inner)
    }

    /// Select the variant of `key` that answers `request`, and classify
    /// what may be done with it.
    ///
    /// Selection is RFC 9110 §12.5.5: a stored variant is reusable only
    /// when *every* field the family's schema nominates matches what the
    /// request presents, with an absent field matching only a
    /// recorded-absent one.
    ///
    /// A lookup counts as a use for eviction purposes, even when the
    /// variant turns out to be unusable — a representation being asked for
    /// repeatedly is hot regardless of its freshness.
    #[must_use]
    pub fn lookup(&self, key: &str, request: &HeaderMap) -> Lookup {
        let now = Instant::now();
        let mut inner = self.lock();
        let tick = inner.next_tick();

        let Some((arc_key, family)) = inner.families.get_key_value(key) else {
            return Lookup::Miss;
        };
        let arc_key = Arc::clone(arc_key);
        let vary = family.vary.clone();
        let selector = Selector::for_request(&vary, request);
        let Some(index) = family.position(&selector) else {
            return Lookup::VaryMiss { vary, selector };
        };
        let variant = &family.variants[index];
        let entry = Arc::clone(&variant.entry);
        let invalidated = variant.invalidated_at.is_some();
        let old_tick = variant.tick;

        if let Some(family) = inner.families.get_mut(&arc_key) {
            family.variants[index].tick = tick;
        }
        inner.order.remove(&old_tick);
        inner.order.insert(tick, (arc_key, selector.clone()));
        drop(inner);

        let ttl_remaining = entry.ttl_remaining_at(now);
        let age = entry.age_at(now);
        let usability = classify(&entry, age, invalidated);
        Lookup::Hit(Box::new(Hit {
            entry,
            vary,
            selector,
            invalidated,
            usability,
            ttl_remaining,
        }))
    }

    /// Recheck a saved error fallback at the moment it is selected for reuse.
    /// Identity, invalidation and the current window are checked together;
    /// an earlier lookup is not permission to serve after an origin failure.
    #[must_use]
    pub fn stale_if_error(
        &self,
        key: &str,
        request: &HeaderMap,
        expected: &Arc<StoredResponse>,
    ) -> Option<(Arc<StoredResponse>, i64)> {
        let inner = self.lock();
        let family = inner.families.get(key)?;
        let selector = Selector::for_request(&family.vary, request);
        let variant = &family.variants[family.position(&selector)?];
        let now = Instant::now();
        if !Arc::ptr_eq(&variant.entry, expected)
            || classify(
                expected,
                expected.age_at(now),
                variant.invalidated_at.is_some(),
            ) != Usability::StaleIfErrorOnly
        {
            return None;
        }
        Some((Arc::clone(expected), expected.ttl_remaining_at(now)))
    }

    /// Store (or replace) a response under `key`, as the representation
    /// `request` selected.
    ///
    /// `vary` is the response's own normalized schema. If it differs from
    /// the family's, this is a **schema transition**: the family's variants
    /// are dropped and the new schema installed — unless the family's
    /// schema has already moved on since this fetch began, in which case
    /// nothing is stored and [`Admission::SchemaSuperseded`] is returned.
    ///
    /// Replacing a variant clears its previous group memberships: this is a
    /// new representation from the origin. Whether it also clears the
    /// invalidated state is decided by the fence — see [`Fetch`] and the
    /// module docs. A response whose fetch began before an invalidation
    /// that names one of its groups (or its key, or the variant it
    /// replaces) is installed already-invalidated and reported as
    /// [`Admission::Fenced`].
    pub fn store(
        &self,
        key: &str,
        request: &HeaderMap,
        vary: &VarySpec,
        entry: StoredResponse,
        fetch: &Fetch,
    ) -> Admission {
        let mut inner = self.lock();
        let arc_key: Arc<str> = match inner.families.get_key_value(key) {
            Some((k, _)) => Arc::clone(k),
            None => Arc::from(key),
        };

        // Decide the shape of this store *before* touching anything, so the
        // epoch check and the mutation it guards are one critical section.
        let schema = inner
            .families
            .get(&arc_key)
            .map(|f| (&f.vary, f.epoch))
            .or_else(|| {
                inner
                    .live_keys
                    .get(key)?
                    .schema
                    .as_ref()
                    .map(|(v, e)| (v, *e))
            });
        let (transition, existing_epoch) =
            schema.map_or((false, None), |(v, e)| (v != vary, Some(e)));
        if transition && existing_epoch != Some(fetch.schema_epoch) {
            // Identity authority: a later fetch has already redefined what
            // a representation of this resource is. This one may not
            // revert it, however good its bytes are.
            return Admission::SchemaSuperseded;
        }

        let selector = Selector::for_request(vary, request);

        // Capacity, before any mutation. A response charged more than the
        // entire budget is refused outright rather than being allowed to
        // evict the whole store on its way to not fitting anyway — and
        // refusing it *here* means the family keeps its schema, its
        // variants and its marks, exactly as if this response had never
        // arrived.
        let cost = variant_cost(&arc_key, &selector, &entry);
        if cost > self.max_bytes {
            return Admission::TooLarge;
        }

        let invalidated_at =
            inner.fenced_at(&arc_key, vary, &selector, &entry.groups, fetch, transition);
        if let Some(generation) = invalidated_at
            && let Some(fences) = inner.fences.get_mut(key::origin_from_cache_key(key))
        {
            // Cold fills and schema transitions can first acquire their
            // mark here, after the invalidation itself saw no such row.
            // Their new identity must retain that mark after eviction too.
            fences.remember(
                Fence::Variant {
                    key: Box::from(key),
                    vary: vary.clone(),
                    selector: selector.clone(),
                },
                generation,
            );
        }
        let tick = inner.next_tick();

        if !inner.families.contains_key(&arc_key) {
            let epoch = inner.next_epoch();
            inner.remember_schema(key, vary, epoch);
            inner.families.insert(
                Arc::clone(&arc_key),
                VariantFamily {
                    vary: vary.clone(),
                    epoch,
                    variants: Vec::new(),
                    claimed: HashSet::new(),
                },
            );
        } else if transition {
            let epoch = inner.next_epoch();
            inner.remember_schema(key, vary, epoch);
            let flushed: Vec<(u64, usize)> = inner.families[&arc_key]
                .variants
                .iter()
                .map(|v| (v.tick, v.bytes))
                .collect();
            inner.stored -= flushed.len();
            for (tick, bytes) in flushed {
                inner.order.remove(&tick);
                inner.bytes -= bytes;
            }
            let family = inner
                .families
                .get_mut(&arc_key)
                .expect("checked present above");
            family.variants.clear();
            family.vary = vary.clone();
            family.epoch = epoch;
        }

        let new = Variant {
            selector: selector.clone(),
            entry: Arc::new(entry),
            tick,
            invalidated_at,
            bytes: cost,
        };
        match inner.families[&arc_key].position(&selector) {
            Some(index) => {
                let family = inner
                    .families
                    .get_mut(&arc_key)
                    .expect("inserted or present");
                let old = std::mem::replace(&mut family.variants[index], new);
                inner.order.remove(&old.tick);
                inner.bytes -= old.bytes;
            }
            None => {
                inner
                    .families
                    .get_mut(&arc_key)
                    .expect("inserted or present")
                    .variants
                    .push(new);
                inner.stored += 1;
            }
        }
        inner.bytes += cost;
        inner.order.insert(tick, (Arc::clone(&arc_key), selector));
        inner.resync_claims(&arc_key);

        // Per-family bound first: a resource that varies on a
        // high-cardinality field must not be able to evict everybody else's
        // representations before its own.
        while inner.families[&arc_key].variants.len() > self.max_variants_per_key {
            let Some(victim) = inner.families[&arc_key].lru() else {
                break;
            };
            inner.drop_variant(&arc_key, victim);
        }
        // Then the two global bounds, through the one eviction operation.
        // The response just stored carries the newest tick, so it is the
        // last thing the global LRU would reach — and `cost <= max_bytes`
        // was checked before anything moved, so the byte loop always
        // terminates with this response still in the store.
        inner.trim(self.max_entries, self.max_bytes);

        if invalidated_at.is_some() {
            Admission::Fenced
        } else {
            Admission::Admitted
        }
    }

    /// Replace a variant's freshness metadata and headers after a `304 Not
    /// Modified`, keeping the stored body (RFC 9111 §4.3.4).
    ///
    /// Clears the invalidated state: the origin has just confirmed this
    /// representation is current — *unless* an invalidation was accepted
    /// after this revalidation began, in which case the `304` is discarded
    /// whole ([`Refreshed::Fenced`]) rather than being allowed to certify a
    /// representation the origin had already been told was obsolete.
    ///
    /// `validated` is the exact stored response the conditional request's
    /// validators came from. A `304` certifies *that* representation, so if
    /// the slot now holds a different one — replaced by a concurrent fetch,
    /// or evicted and refilled — the refresh is declined
    /// ([`Refreshed::Superseded`]) rather than stamping one
    /// representation's metadata onto another's bytes. The same check is
    /// what stops a `304` for variant A from refreshing variant B: it is
    /// looked up by *this* selector, and then by `Arc` identity.
    ///
    /// `vary` is the schema the merged metadata declares. If it differs
    /// from the family's, the refresh is declined with
    /// [`Refreshed::SchemaChanged`]: the resource's representation identity
    /// moved, and a `304` carries no body to store under the new schema.
    /// The exact observed family is retired in that same critical section.
    #[allow(clippy::too_many_arguments)]
    pub fn refresh_after_not_modified(
        &self,
        key: &str,
        selector: &Selector,
        vary: &VarySpec,
        plan: &StorePlan,
        updated_headers: HeaderMap,
        groups: Vec<String>,
        fetch: &Fetch,
        validated: &Arc<StoredResponse>,
        initial_age: Duration,
    ) -> Refreshed {
        let mut inner = self.lock();
        let Some((arc_key, family)) = inner.families.get_key_value(key) else {
            return Refreshed::Superseded;
        };
        let arc_key = Arc::clone(arc_key);
        let Some(index) = family.position(selector) else {
            return Refreshed::Superseded;
        };
        if !Arc::ptr_eq(&family.variants[index].entry, validated) {
            return Refreshed::Superseded;
        }
        let schema_changed = family.vary != *vary;
        if inner
            .fenced_at(&arc_key, &family.vary, selector, &groups, fetch, false)
            .is_some()
        {
            return Refreshed::Fenced;
        }
        if schema_changed {
            // The exact response was identified above. Retire its obsolete
            // selection scheme atomically, including authority for delayed
            // fills after the family disappears. No body is installed by 304.
            let epoch = inner.next_epoch();
            inner.remember_schema(key, vary, epoch);
            inner.drop_family(&arc_key);
            return Refreshed::SchemaChanged;
        }

        let mut fresh = (*inner.families[&arc_key].variants[index].entry).clone();
        fresh.headers = updated_headers;
        fresh.stored_at = Instant::now();
        fresh.initial_age = fetch.initial_age_at(initial_age, fresh.stored_at);
        fresh.ttl = plan.ttl;
        fresh.swr = plan.swr;
        fresh.sie = plan.sie;
        fresh.must_revalidate = plan.must_revalidate;
        fresh.requires_validation = plan.requires_validation;
        fresh.groups = groups;

        // A `304` replaces the header block and the group set, so it
        // replaces this variant's byte charge too. The body is the same
        // `Bytes` and is charged the same either way.
        let cost = variant_cost(&arc_key, selector, &fresh);
        let fresh = Arc::new(fresh);
        let family = inner
            .families
            .get_mut(&arc_key)
            .expect("checked present above");
        let was = std::mem::replace(&mut family.variants[index].bytes, cost);
        family.variants[index].entry = Arc::clone(&fresh);
        family.variants[index].invalidated_at = None;
        inner.bytes = inner.bytes - was + cost;
        inner.resync_claims(&arc_key);
        // A refreshed representation can be charged more than the one it
        // replaced (a larger header block, more groups). That goes through
        // the same eviction operation as everything else rather than being
        // allowed to sit above the budget until the next store.
        inner.trim(self.max_entries, self.max_bytes);
        Refreshed::Applied(fresh)
    }

    /// Invalidate every **variant** indexed under any of `names` within
    /// `origin` (RFC 9875), and fence every fetch already in flight in that
    /// URI origin against those group names.
    ///
    /// The index maps a group to the *base keys* that claim it, which
    /// bounds the scan; within each candidate family, only the variants
    /// whose own stored response declares one of the named groups are
    /// marked. Invalidating `article:fr` must not force revalidation of the
    /// English, German and Spanish translations, and it does not.
    ///
    /// Returns how many *stored* variants were newly marked. They are kept,
    /// not dropped — see the module docs — but they are not servable again
    /// until they have been revalidated.
    pub fn invalidate_groups(&self, origin: &str, names: &[String]) -> u64 {
        let mut inner = self.lock();
        let generation = inner.advance();
        let names: HashSet<&str> = names.iter().map(String::as_str).collect();
        if let Some(fences) = inner.fences.get_mut(origin) {
            for name in &names {
                fences.remember(Fence::Group(Box::from(*name)), generation);
            }
        }

        let mut keys: HashSet<Arc<str>> = HashSet::new();
        for name in &names {
            if let Some(members) = inner.groups.get(&ScopedGroup::new(origin, name)) {
                keys.extend(members.iter().cloned());
            }
        }
        let mut marked = 0u64;
        for k in keys {
            let keep_lineage = inner.live_keys.contains_key(k.as_ref());
            let Some(family) = inner.families.get_mut(&k) else {
                continue;
            };
            let mut lineage = Vec::new();
            for variant in &mut family.variants {
                if !variant
                    .entry
                    .groups
                    .iter()
                    .any(|g| names.contains(g.as_str()))
                {
                    continue;
                }
                if variant.invalidated_at.is_none() {
                    marked += 1;
                }
                // Re-stamped even when already invalidated: a later
                // invalidation fences later fetches.
                variant.invalidated_at = Some(generation);
                if keep_lineage {
                    lineage.push(Fence::Variant {
                        key: Box::from(k.as_ref()),
                        vary: family.vary.clone(),
                        selector: variant.selector.clone(),
                    });
                }
            }
            if let Some(fences) = inner.fences.get_mut(origin) {
                for fence in lineage {
                    fences.remember(fence, generation);
                }
            }
        }
        marked
    }

    /// Invalidate one key, and fence every fetch already in flight against
    /// it (RFC 9111 §4.4: an unsafe method invalidates the stored responses
    /// for its own target URI).
    ///
    /// "The stored responses", plural and deliberate: an unsafe method on a
    /// URI says nothing about which *representation* changed, so every
    /// variant of that key is marked.
    ///
    /// Returns whether any stored variant was newly marked; the fence is
    /// recorded either way, because the response that will land under this
    /// key may still be in flight.
    pub fn invalidate_key(&self, key: &str) -> bool {
        let mut inner = self.lock();
        let generation = inner.advance();
        if let Some(fences) = inner.fences.get_mut(key::origin_from_cache_key(key)) {
            fences.remember(Fence::Key(Box::from(key)), generation);
        }
        let mut newly_marked = false;
        if let Some(family) = inner.families.get_mut(key) {
            for variant in &mut family.variants {
                newly_marked |= variant.invalidated_at.is_none();
                variant.invalidated_at = Some(generation);
            }
        }
        newly_marked
    }

    /// Drop every variant of a key outright.
    ///
    /// Used only where keeping them would be wrong rather than merely stale
    /// — for instance when a fetch learns that the origin no longer
    /// considers the resource cacheable at all, which is a statement about
    /// the resource and not about one representation of it.
    pub fn remove(&self, key: &str) -> bool {
        let mut inner = self.lock();
        let Some((arc_key, _)) = inner.families.get_key_value(key) else {
            return false;
        };
        let arc_key = Arc::clone(arc_key);
        inner.drop_family(&arc_key);
        true
    }

    /// Remove a family only while its selected response is still current.
    /// A late full response rejecting storage cannot remove a newer family.
    pub fn remove_if_same(
        &self,
        key: &str,
        selector: &Selector,
        validated: &Arc<StoredResponse>,
    ) -> bool {
        let mut inner = self.lock();
        let Some((arc_key, family)) = inner.families.get_key_value(key) else {
            return false;
        };
        let Some(index) = family.position(selector) else {
            return false;
        };
        if !Arc::ptr_eq(&family.variants[index].entry, validated) {
            return false;
        }
        let arc_key = Arc::clone(arc_key);
        inner.drop_family(&arc_key);
        true
    }

    /// Drop one variant, leaving its siblings alone.
    ///
    /// Used where the statement is about a single representation — a `304`
    /// whose merged metadata turned out not to be storable, say.
    pub fn remove_variant(&self, key: &str, selector: &Selector) -> bool {
        let mut inner = self.lock();
        let Some((arc_key, family)) = inner.families.get_key_value(key) else {
            return false;
        };
        let arc_key = Arc::clone(arc_key);
        let Some(index) = family.position(selector) else {
            return false;
        };
        inner.drop_variant(&arc_key, index);
        true
    }

    /// Drop a variant only if it is still the response that was validated.
    ///
    /// An origin exchange can outlive eviction and refill of the same key
    /// and selector. Rejected metadata about the old response must not
    /// remove its replacement. The identity check and removal share one lock.
    pub fn remove_variant_if_same(
        &self,
        key: &str,
        selector: &Selector,
        validated: &Arc<StoredResponse>,
    ) -> bool {
        let mut inner = self.lock();
        let Some((arc_key, family)) = inner.families.get_key_value(key) else {
            return false;
        };
        let Some(index) = family.position(selector) else {
            return false;
        };
        if !Arc::ptr_eq(&family.variants[index].entry, validated) {
            return false;
        }
        let arc_key = Arc::clone(arc_key);
        inner.drop_variant(&arc_key, index);
        true
    }

    /// How many distinct `(URI origin, group name)` identities the index
    /// currently knows about. Exposed for tests and diagnostics.
    #[must_use]
    pub fn indexed_groups(&self) -> usize {
        self.lock().groups.len()
    }

    /// Assert the store's structural invariants. Test-only, and the reason
    /// the eviction surgery can be trusted: every path that removes a
    /// variant has to leave all six of these true.
    #[cfg(test)]
    fn check_invariants(&self) {
        let inner = self.lock();
        let mut counted = 0usize;
        let mut charged = 0usize;
        for (key, family) in &inner.families {
            assert!(
                !family.variants.is_empty(),
                "{key:?}: an empty family must be removed, not kept"
            );
            counted += family.variants.len();
            let origin = key::origin_from_cache_key(key);
            assert_eq!(
                family.claimed,
                family.claims(origin),
                "{key:?}: claimed groups drifted from the variants"
            );
            for variant in &family.variants {
                assert_eq!(
                    inner.order.get(&variant.tick).map(|(k, s)| (k, s)),
                    Some((key, &variant.selector)),
                    "{key:?}: a variant is missing from the LRU index"
                );
                assert_eq!(
                    variant.bytes,
                    variant_cost(key, &variant.selector, &variant.entry),
                    "{key:?}: a variant's recorded byte charge is not what its \
                     contents cost"
                );
                charged += variant.bytes;
            }
            for group in &family.claimed {
                assert!(
                    inner
                        .groups
                        .get(group)
                        .is_some_and(|members| members.contains(key)),
                    "{key:?}: claims {group:?} without being indexed under it"
                );
            }
        }
        assert_eq!(counted, inner.stored, "the global variant count drifted");
        assert_eq!(counted, inner.order.len(), "the LRU index drifted");
        assert_eq!(
            charged, inner.bytes,
            "the accounted byte total drifted from the sum of the variants"
        );
        assert!(
            inner.bytes <= self.max_bytes,
            "the store is over its byte budget: {} > {}",
            inner.bytes,
            self.max_bytes
        );
        assert!(
            inner.stored <= self.max_entries,
            "the store is over its entry budget: {} > {}",
            inner.stored,
            self.max_entries
        );
        for (group, members) in &inner.groups {
            assert!(!members.is_empty(), "{group:?}: an empty group index entry");
            for key in members {
                assert!(
                    inner
                        .families
                        .get(key)
                        .is_some_and(|f| f.claimed.contains(group)),
                    "{group:?}: dangling reference to {key:?}"
                );
            }
        }
    }
}

impl Inner {
    fn next_tick(&mut self) -> u64 {
        self.tick += 1;
        self.tick
    }

    /// Advance the invalidation clock and return the new generation.
    fn advance(&mut self) -> u64 {
        self.generation += 1;
        self.generation
    }

    /// Advance the schema clock and return the new epoch. Epoch `0` is
    /// reserved for "no family was observed".
    fn next_epoch(&mut self) -> u64 {
        self.epoch += 1;
        self.epoch
    }

    /// Was an invalidation touching this representation accepted after the
    /// fetch began?
    ///
    /// Three ways for that to be true, and all three matter:
    ///
    /// - one of the groups the *incoming* response declares was invalidated;
    /// - the key itself was invalidated (RFC 9111 §4.4), whether or not
    ///   anything was stored under it at the time;
    /// - the variant being replaced was invalidated — which is what covers
    ///   a response whose group set *changed*, so that the invalidated
    ///   group is no longer among the ones it declares.
    ///
    /// The third check is per variant, except during a schema transition,
    /// where every variant of the outgoing family is being replaced at once
    /// and any of their marks counts. That is the conservative direction:
    /// the alternative would let a transition launder an invalidation.
    fn fenced_at(
        &self,
        key: &Arc<str>,
        vary: &VarySpec,
        selector: &Selector,
        groups: &[String],
        fetch: &Fetch,
        transition: bool,
    ) -> Option<u64> {
        let origin = key::origin_from_cache_key(key);
        if fetch.key.as_ref() != key.as_ref() {
            return Some(self.generation);
        }
        let mut stamp = self.families.get(key).and_then(|family| {
            family
                .variants
                .iter()
                .filter(|v| transition || v.selector == *selector)
                .filter_map(|v| v.invalidated_at)
                .max()
        });
        if let Some(fences) = self.fences.get(origin) {
            stamp = stamp.max(Some(fences.compacted_through));
            stamp = stamp.max(
                fences
                    .records
                    .get(&Fence::Key(Box::from(key.as_ref())))
                    .copied(),
            );
            for group in groups {
                stamp = stamp.max(
                    fences
                        .records
                        .get(&Fence::Group(Box::from(group.as_str())))
                        .copied(),
                );
            }
            if transition {
                // Every outgoing selector is replaced in a schema change.
                stamp = stamp.max(
                    fences
                        .records
                        .iter()
                        .filter_map(|(f, g)| match f {
                            Fence::Variant { key: k, .. } if k.as_ref() == key.as_ref() => Some(*g),
                            _ => None,
                        })
                        .max(),
                );
            } else {
                stamp = stamp.max(
                    fences
                        .records
                        .get(&Fence::Variant {
                            key: Box::from(key.as_ref()),
                            vary: vary.clone(),
                            selector: selector.clone(),
                        })
                        .copied(),
                );
            }
        }
        // Preserve the event that actually fenced this fetch. A later
        // event in another origin must not make valid newer work look old.
        stamp.filter(|g| *g > fetch.started_at)
    }

    fn remember_schema(&mut self, key: &str, vary: &VarySpec, epoch: u64) {
        if let Some(live) = self.live_keys.get_mut(key) {
            live.schema = Some((vary.clone(), epoch));
        }
    }

    /// Recompute which groups a family claims, and fold the difference into
    /// the global index.
    ///
    /// A base key stays indexed under a group for as long as *any* of its
    /// variants declares it, which is what makes per-variant invalidation
    /// possible without either losing members or leaving dangling ones.
    fn resync_claims(&mut self, key: &Arc<str>) {
        let origin = key::origin_from_cache_key(key);
        let new = self.families.get(key).map(|family| family.claims(origin));
        let old = match &new {
            Some(new) => {
                let family = self.families.get_mut(key).expect("present");
                std::mem::replace(&mut family.claimed, new.clone())
            }
            None => return,
        };
        let new = new.expect("checked above");
        for name in old.difference(&new) {
            let empty = match self.groups.get_mut(name) {
                Some(members) => {
                    members.remove(key);
                    members.is_empty()
                }
                None => false,
            };
            if empty {
                self.groups.remove(name);
            }
        }
        for name in new.difference(&old) {
            self.groups
                .entry(name.clone())
                .or_default()
                .insert(Arc::clone(key));
        }
    }

    /// Bring the store back inside the two global bounds, newest-last.
    ///
    /// One loop, one victim-picking operation, and the same
    /// [`Inner::evict_global_lru`] surgery for both bounds: the entry count
    /// and the byte total are two questions about when to stop, never two
    /// bookkeeping paths.
    fn trim(&mut self, max_entries: usize, max_bytes: usize) {
        while self.stored > max_entries || self.bytes > max_bytes {
            if !self.evict_global_lru() {
                return;
            }
        }
    }

    /// Remove one variant and repair everything that pointed at it.
    fn drop_variant(&mut self, key: &Arc<str>, index: usize) {
        let Some(family) = self.families.get_mut(key) else {
            return;
        };
        let variant = family.variants.remove(index);
        self.order.remove(&variant.tick);
        self.stored -= 1;
        self.bytes -= variant.bytes;
        if self.families[key].variants.is_empty() {
            // The last representation left: the family is not a thing that
            // exists any more, and neither are its group claims.
            self.drop_family(key);
        } else {
            self.resync_claims(key);
        }
    }

    /// Remove a whole family and every trace of it.
    fn drop_family(&mut self, key: &Arc<str>) {
        let Some(family) = self.families.remove(key) else {
            return;
        };
        for variant in &family.variants {
            self.order.remove(&variant.tick);
            self.bytes -= variant.bytes;
        }
        self.stored -= family.variants.len();
        for name in &family.claimed {
            let empty = match self.groups.get_mut(name) {
                Some(members) => {
                    members.remove(key);
                    members.is_empty()
                }
                None => false,
            };
            if empty {
                self.groups.remove(name);
            }
        }
    }

    /// Evict the globally least recently used variant. Returns whether one
    /// was found.
    fn evict_global_lru(&mut self) -> bool {
        let Some((_, (key, selector))) = self.order.pop_first() else {
            return false;
        };
        let Some(index) = self.families.get(&key).and_then(|f| f.position(&selector)) else {
            return false;
        };
        // `drop_variant` removes the order entry itself; it is already gone,
        // which is harmless.
        self.drop_variant(&key, index);
        true
    }
}

fn classify(entry: &StoredResponse, age: Duration, invalidated: bool) -> Usability {
    let sie_ok =
        |extra: Option<Duration>| extra.is_some_and(|w| age.saturating_sub(entry.ttl) <= w);

    if invalidated {
        // Invalidated: not servable by any route. RFC 9111 §4.4 requires
        // validation before subsequent use, and an invalidation may mean a
        // revoked permission or a corrected price — a cache cannot tell
        // "old" from "known wrong", so `stale-if-error` does not apply
        // either. The bytes are kept only for a conditional revalidation.
        return Usability::Unusable;
    }

    if entry.requires_validation {
        // RFC 9111 §5.2.2.4: `no-cache` on the response forbids reuse
        // "without successful validation on the origin" — before expiry as
        // much as after it, and with no stale window to fall back on. The
        // bytes are held for exactly one purpose, the same one an
        // invalidated entry's are: a conditional request.
        return Usability::Unusable;
    }

    if age < entry.ttl {
        return Usability::Fresh;
    }
    if entry.must_revalidate {
        return Usability::Unusable;
    }
    if sie_ok(entry.swr) {
        return Usability::StaleWhileRevalidate;
    }
    if sie_ok(entry.sie) {
        return Usability::StaleIfErrorOnly;
    }
    Usability::Unusable
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compacting_late_lineage_cannot_discard_newer_events() {
        let mut fences = OriginFences::default();
        fences.remember(Fence::Group("newer".into()), 2);
        let old = Fence::Variant {
            key: "k".into(),
            vary: spec(&["x-v"]),
            selector: Selector::for_request(
                &spec(&["x-v"]),
                &req(&[("x-v", &"x".repeat(MAX_FENCE_BYTES_PER_ORIGIN))]),
            ),
        };
        fences.remember(old, 1);
        assert_eq!(
            fences.compacted_through, 2,
            "compaction must retain the newer event too"
        );
        assert!(fences.records.is_empty());
        fences.remember(Fence::Group("latest".into()), 4);
        fences.remember(Fence::Group("latest".into()), 3);
        assert_eq!(fences.records.get(&Fence::Group("latest".into())), Some(&4));
    }

    #[test]
    fn duplicate_names_in_one_event_keep_its_stamp_and_scope() {
        let c = cache(10);
        let a = key::cache_key_for_origin("GET", "http://a.example", "/dup");
        let b = key::cache_key_for_origin("GET", "http://b.example", "/dup");
        put(&c, &a, entry(60, &["g"]));
        put(&c, &b, entry(60, &["g"]));
        let old_a = c.begin_fetch(&a);
        let old_b = c.begin_fetch(&b);
        let names: Vec<String> = vec!["g".into(), "g".into(), "g".into()];
        assert_eq!(c.invalidate_groups("http://a.example", &names), 1);
        let event = c.generation();
        {
            let inner = c.lock();
            let fa = &inner.fences["http://a.example"];
            assert_eq!(fa.records.get(&Fence::Group("g".into())), Some(&event));
            // One group record plus the stored variant's lineage, not three.
            assert_eq!(fa.records.len(), 2);
            assert!(inner.fences["http://b.example"].records.is_empty());
        }
        let young_a = c.begin_fetch(&a);
        // A later duplicate-name event in the other origin cannot re-date A.
        c.invalidate_groups("http://b.example", &["g2".into(), "g2".into()]);
        assert_eq!(
            c.lock().fences["http://a.example"]
                .records
                .get(&Fence::Group("g".into())),
            Some(&event)
        );
        assert_eq!(hit(&c, &b).unwrap().usability, Usability::Fresh);
        let store = |k: &str, f: &Fetch| {
            c.store(k, &HeaderMap::new(), &VarySpec::None, entry(60, &["g"]), f)
        };
        assert_eq!(store(&a, &old_a), Admission::Fenced);
        assert_eq!(store(&b, &old_b), Admission::Admitted);
        assert_eq!(store(&a, &young_a), Admission::Admitted);
        assert_eq!(hit(&c, &a).unwrap().usability, Usability::Fresh);
        drop((old_a, old_b, young_a));
        assert!(c.lock().fences.is_empty());
        c.check_invariants();
    }

    #[test]
    fn a_fenced_admission_also_leaves_lineage_after_eviction() {
        for evict in [false, true] {
            for transition in [false, true] {
                let c = cache(1);
                if transition {
                    put(&c, "k", entry(60, &["old"]));
                }
                let vary = if transition {
                    spec(&["x-new"])
                } else {
                    VarySpec::None
                };
                let request = HeaderMap::new();
                let early = c.begin_fetch("k");
                let late = c.begin_fetch("k");
                c.invalidate_groups(ORIGIN, &["old".into()]);
                let young = c.begin_fetch("k");
                assert_eq!(
                    c.store("k", &request, &vary, entry(60, &["old"]), &early),
                    Admission::Fenced
                );
                if evict {
                    put(&c, "pressure", entry(60, &[]));
                    assert!(matches!(c.lookup("k", &request), Lookup::Miss));
                }
                assert_eq!(
                    c.store("k", &request, &vary, entry(60, &["new"]), &late),
                    Admission::Fenced,
                    "evict={evict}, transition={transition}"
                );
                assert_eq!(hit(&c, "k").unwrap().usability, Usability::Unusable);
                assert_eq!(
                    c.store("k", &request, &vary, entry(60, &["new"]), &young),
                    Admission::Admitted
                );
                assert_eq!(hit(&c, "k").unwrap().usability, Usability::Fresh);
            }
        }
    }

    #[test]
    fn invalidation_lineage_survives_eviction_and_changed_groups() {
        for evict in [false, true] {
            for change_group in [false, true] {
                let c = Cache::new(10, 1, usize::MAX);
                let key = key::cache_key_for_origin("GET", "http://a.example", "/lineage");
                let vary = spec(&["x-variant"]);
                let a = req(&[("x-variant", "a")]);
                let b = req(&[("x-variant", "b")]);
                put_variant(&c, &key, &vary, &a, entry(60, &["old"]));
                let late = c.begin_fetch(&key);
                c.invalidate_groups("http://a.example", &["old".into()]);
                if evict {
                    put_variant(&c, &key, &vary, &b, entry(60, &["other"]));
                    assert_eq!(hit_for(&c, &key, &b).unwrap().usability, Usability::Fresh);
                    assert!(matches!(c.lookup(&key, &a), Lookup::VaryMiss { .. }));
                }
                let groups = if change_group {
                    &["new"][..]
                } else {
                    &["old"][..]
                };
                assert_eq!(
                    c.store(&key, &a, &vary, entry(60, groups), &late),
                    Admission::Fenced
                );
                assert_eq!(
                    hit_for(&c, &key, &a).unwrap().usability,
                    Usability::Unusable
                );
                // New work is not poisoned by the retained lineage.
                put_variant(&c, &key, &vary, &a, entry(60, &["new"]));
                assert_eq!(hit_for(&c, &key, &a).unwrap().usability, Usability::Fresh);
                c.check_invariants();
            }
        }
    }

    #[test]
    fn obsolete_schema_cannot_return_while_the_family_is_absent() {
        for evict in [false, true] {
            let c = cache(1);
            let key = key::cache_key_for_origin("GET", "http://a.example", "/item");
            let other = key::cache_key_for_origin("GET", "http://b.example", "/pressure");
            let s1 = spec(&["accept-language"]);
            let s2 = spec(&["accept-language", "x-account"]);
            let alice = req(&[("accept-language", "en"), ("x-account", "alice")]);
            let bob = req(&[("accept-language", "en"), ("x-account", "bob")]);
            put_variant(&c, &key, &s1, &alice, entry(60, &[]));
            let late = c.begin_fetch(&key);
            put_variant(&c, &key, &s2, &alice, entry(60, &[]));
            if evict {
                put(&c, &other, entry(60, &[]));
                assert!(matches!(c.lookup(&key, &alice), Lookup::Miss));
            }
            assert_eq!(
                c.store(&key, &alice, &s1, entry(60, &[]), &late),
                Admission::SchemaSuperseded
            );
            assert!(hit_for(&c, &key, &bob).is_none());
            // Agreeing with the latest schema remains admissible, even
            // from an older fetch and while no family is stored.
            assert_eq!(
                c.store(&key, &alice, &s2, entry(60, &[]), &late),
                Admission::Admitted
            );
            assert!(hit_for(&c, &key, &bob).is_none());
            drop(late);
            assert!(c.lock().live_keys.is_empty());
            c.check_invariants();
        }
    }

    #[test]
    fn an_unrelated_event_does_not_redate_an_applicable_fence() {
        let c = cache(10);
        let key = key::cache_key_for_origin("GET", "http://a.example", "/item");
        put(&c, &key, entry(60, &["g"]));
        let old = c.begin_fetch(&key);
        c.invalidate_groups("http://a.example", &["g".into()]);
        let young = c.begin_fetch(&key);
        c.invalidate_groups("http://b.example", &["unrelated".into()]);
        assert_eq!(
            c.store(
                &key,
                &HeaderMap::new(),
                &VarySpec::None,
                entry(60, &["g"]),
                &old
            ),
            Admission::Fenced
        );
        assert_eq!(
            c.store(
                &key,
                &HeaderMap::new(),
                &VarySpec::None,
                entry(60, &["g"]),
                &young
            ),
            Admission::Admitted
        );
        assert_eq!(hit(&c, &key).unwrap().usability, Usability::Fresh);
    }

    #[test]
    fn fence_compaction_is_bounded_conservative_and_origin_scoped() {
        for large_names in [false, true] {
            let c = cache(10);
            let key = key::cache_key_for_origin("GET", "http://a.example", "/held");
            let other = key::cache_key_for_origin("GET", "http://b.example", "/held");
            let old = c.begin_fetch(&key);
            let foreign = c.begin_fetch(&other);
            put(&c, "unrelated-stored", entry(60, &[]));
            let mut compacted = false;
            for n in 0..8192 {
                let name = if large_names {
                    format!("{n}:{}", "x".repeat(16384))
                } else {
                    n.to_string()
                };
                c.invalidate_groups("http://a.example", &[name]);
                let inner = c.lock();
                let origin = &inner.fences["http://a.example"];
                assert!(origin.records.len() <= MAX_FENCE_RECORDS_PER_ORIGIN);
                assert!(origin.bytes <= MAX_FENCE_BYTES_PER_ORIGIN);
                compacted |= origin.compacted_through > 0;
            }
            assert!(compacted);
            let young = c.begin_fetch(&key);
            // Even an unknown incoming group cannot evade compacted history.
            assert_eq!(
                c.store(
                    &key,
                    &HeaderMap::new(),
                    &VarySpec::None,
                    entry(60, &["other"]),
                    &old
                ),
                Admission::Fenced
            );
            assert_eq!(
                c.store(
                    &key,
                    &HeaderMap::new(),
                    &VarySpec::None,
                    entry(60, &["other"]),
                    &young
                ),
                Admission::Admitted
            );
            assert_eq!(
                c.store(
                    &other,
                    &HeaderMap::new(),
                    &VarySpec::None,
                    entry(60, &["other"]),
                    &foreign
                ),
                Admission::Admitted
            );
            assert_eq!(
                hit(&c, "unrelated-stored").unwrap().usability,
                Usability::Fresh
            );
            drop(old);
            assert_eq!(c.fence_records(), 0, "no older work can use the records");
            drop(young);
            drop(foreign);
            assert!(c.lock().fences.is_empty());
            assert!(c.lock().live_keys.is_empty());
            c.check_invariants();
        }
    }

    #[test]
    fn a_late_schema_changing_304_cannot_remove_a_newer_family() {
        let c = cache(10);
        put(&c, "k", entry(60, &[]));
        let validated = hit(&c, "k").unwrap().entry;
        let fetch = c.begin_fetch("k");
        put_variant(
            &c,
            "k",
            &spec(&["x-current"]),
            &HeaderMap::new(),
            entry(60, &[]),
        );
        let current = hit(&c, "k").unwrap().entry;
        assert!(matches!(
            c.refresh_after_not_modified(
                "k",
                &Selector::universal(),
                &spec(&["x-obsolete"]),
                &plan(60),
                HeaderMap::new(),
                vec![],
                &fetch,
                &validated,
                Duration::ZERO
            ),
            Refreshed::Superseded
        ));
        assert!(Arc::ptr_eq(&current, &hit(&c, "k").unwrap().entry));
    }

    #[test]
    fn stale_windows_cannot_overflow_and_still_obey_their_limits() {
        let mut e = entry(1, &[]);
        e.sie = Some(Duration::from_secs(u64::MAX));
        assert_eq!(
            classify(&e, Duration::from_secs(2), false),
            Usability::StaleIfErrorOnly
        );
        e.swr = e.sie;
        assert_eq!(
            classify(&e, Duration::MAX, false),
            Usability::StaleWhileRevalidate
        );
        assert_eq!(
            classify(&e, Duration::from_secs(2), true),
            Usability::Unusable
        );
        e.swr = None;
        e.sie = Some(Duration::from_secs(2));
        assert_eq!(
            classify(&e, Duration::from_secs(3), false),
            Usability::StaleIfErrorOnly
        );
        assert_eq!(
            classify(&e, Duration::from_secs(4), false),
            Usability::Unusable
        );
    }

    #[test]
    fn a_saved_fallback_must_still_be_current_valid_and_within_its_window() {
        for change in ["invalidate", "replace", "remove", "schema", "expire"] {
            let c = cache(10);
            let mut e = entry(0, &["g"]);
            e.sie = Some(Duration::from_secs(60));
            put(&c, "k", e);
            let saved = hit(&c, "k").unwrap().entry;
            assert!(c.stale_if_error("k", &HeaderMap::new(), &saved).is_some());
            match change {
                "invalidate" => {
                    c.invalidate_groups(ORIGIN, &["g".into()]);
                }
                "replace" => {
                    put(&c, "k", entry(60, &[]));
                }
                "remove" => {
                    c.remove("k");
                }
                "schema" => {
                    put_variant(
                        &c,
                        "k",
                        &spec(&["x-view"]),
                        &req(&[("x-view", "other")]),
                        entry(60, &[]),
                    );
                }
                "expire" => {
                    // Age the same saved Arc, preserving identity: expiration
                    // must be rejected independently of the replacement check.
                    drop(saved);
                    let mut inner = c.lock();
                    let variant = &mut inner.families.get_mut("k").unwrap().variants[0];
                    Arc::get_mut(&mut variant.entry).unwrap().initial_age = Duration::from_secs(61);
                    let expired = Arc::clone(&variant.entry);
                    drop(inner);
                    assert!(c.stale_if_error("k", &HeaderMap::new(), &expired).is_none());
                    continue;
                }
                _ => unreachable!(),
            }
            assert!(
                c.stale_if_error("k", &HeaderMap::new(), &saved).is_none(),
                "{change}"
            );
        }
    }

    #[test]
    fn exchange_time_is_added_once_to_received_age_and_saturates() {
        let c = cache(10);
        let fetch = c.begin_fetch("k");
        let now = fetch.request_sent + Duration::from_millis(1400);
        assert_eq!(
            fetch.initial_age_at(Duration::from_secs(30), now),
            Duration::from_millis(31400)
        );
        assert_eq!(fetch.initial_age_at(Duration::MAX, now), Duration::MAX);
    }

    #[test]
    fn extreme_age_and_ttl_keep_the_sign_of_remaining_freshness() {
        let mut e = entry(u64::MAX, &[]);
        e.initial_age = Duration::from_secs(u64::MAX);
        assert_eq!(
            e.ttl_remaining_at(e.stored_at + Duration::from_nanos(1)),
            -1
        );
        e.initial_age = Duration::ZERO;
        assert_eq!(e.ttl_remaining_at(e.stored_at), i64::MAX);
    }

    /// Synthetic unit-test keys intentionally live in one empty origin.
    const ORIGIN: &str = "";

    fn entry(ttl: u64, groups: &[&str]) -> StoredResponse {
        StoredResponse {
            status: 200,
            headers: HeaderMap::new(),
            body: Bytes::from_static(b"body"),
            is_head: false,
            authorization_used: false,
            stored_at: Instant::now(),
            initial_age: Duration::ZERO,
            ttl: Duration::from_secs(ttl),
            swr: None,
            sie: None,
            must_revalidate: false,
            requires_validation: false,
            groups: groups.iter().map(|s| (*s).to_string()).collect(),
        }
    }

    fn aged(mut e: StoredResponse, age_secs: u64) -> StoredResponse {
        e.initial_age = Duration::from_secs(age_secs);
        e
    }

    fn sized(mut e: StoredResponse, body_len: usize) -> StoredResponse {
        e.body = Bytes::from(vec![b'x'; body_len]);
        e
    }

    /// A byte budget far out of reach, so that a test written to exercise
    /// `--max-entries` or `--max-variants-per-key` still exercises exactly
    /// those.
    const ROOMY: usize = 64 * 1024 * 1024;

    fn cache(max_entries: usize) -> Cache {
        Cache::new(max_entries, 8, ROOMY)
    }

    /// A cache bounded *only* by bytes: the other two caps are set out of
    /// reach, so anything that gets evicted got evicted on bytes.
    fn byte_cache(max_bytes: usize) -> Cache {
        Cache::new(usize::MAX, usize::MAX, max_bytes)
    }

    /// What one variant of `key` with no selecting fields is charged.
    fn cost(key: &str, e: &StoredResponse) -> usize {
        accounted_bytes(
            key,
            &Selector::universal(),
            &e.headers,
            e.body.len(),
            &e.groups,
        )
    }

    /// Store filler until `key` is gone, without ever *looking up* `key` —
    /// a lookup is a use, and would keep the very variant under test at the
    /// hot end of the LRU order forever.
    fn evict_by_bytes_until_gone(c: &Cache, key: &str, body_len: usize) {
        let mut n = 0;
        while c.variants(key) > 0 {
            n += 1;
            assert!(n < 1_000, "{key:?} was never evicted by the byte budget");
            put(c, &format!("filler-{n}"), sized(entry(600, &[]), body_len));
        }
    }

    /// A request presenting `pairs`.
    fn req(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut h = HeaderMap::new();
        for (k, v) in pairs {
            h.append(
                crate::headers::header_name(k).unwrap(),
                crate::headers::header_value(v).unwrap(),
            );
        }
        h
    }

    fn spec(names: &[&str]) -> VarySpec {
        if names.is_empty() {
            return VarySpec::None;
        }
        VarySpec::Fields(names.iter().map(|n| Box::from(*n)).collect())
    }

    /// Store a response for a fetch that began (and ended) right now, which
    /// is what an uncontended fill looks like.
    fn put(c: &Cache, key: &str, e: StoredResponse) -> Admission {
        let fetch = c.begin_fetch(key);
        let out = c.store(key, &HeaderMap::new(), &VarySpec::None, e, &fetch);
        c.check_invariants();
        out
    }

    /// The same, for one variant of a family.
    fn put_variant(
        c: &Cache,
        key: &str,
        vary: &VarySpec,
        request: &HeaderMap,
        e: StoredResponse,
    ) -> Admission {
        let fetch = c.begin_fetch(key);
        let out = c.store(key, request, vary, e, &fetch);
        c.check_invariants();
        out
    }

    fn plan(ttl: u64) -> StorePlan {
        StorePlan {
            ttl: Duration::from_secs(ttl),
            swr: None,
            sie: None,
            must_revalidate: false,
            requires_validation: false,
        }
    }

    /// The hit for a request with no selecting fields.
    fn hit(c: &Cache, key: &str) -> Option<Hit> {
        hit_for(c, key, &HeaderMap::new())
    }

    fn hit_for(c: &Cache, key: &str, request: &HeaderMap) -> Option<Hit> {
        match c.lookup(key, request) {
            Lookup::Hit(h) => Some(*h),
            _ => None,
        }
    }

    /// The `Arc` the store is currently holding, which is what a
    /// conditional request's validators would have come from.
    fn held(c: &Cache, key: &str) -> Arc<StoredResponse> {
        hit(c, key).expect("stored").entry
    }

    fn refresh(
        c: &Cache,
        key: &str,
        p: &StorePlan,
        groups: Vec<String>,
        fetch: &Fetch,
        validated: &Arc<StoredResponse>,
    ) -> Refreshed {
        let out = c.refresh_after_not_modified(
            key,
            &Selector::universal(),
            &VarySpec::None,
            p,
            HeaderMap::new(),
            groups,
            fetch,
            validated,
            Duration::ZERO,
        );
        c.check_invariants();
        out
    }

    fn applied(outcome: Refreshed) -> Arc<StoredResponse> {
        match outcome {
            Refreshed::Applied(entry) => entry,
            other => panic!("expected an applied 304 refresh, got {other:?}"),
        }
    }

    #[test]
    fn store_then_lookup_is_fresh() {
        let c = cache(10);
        put(&c, "k", entry(60, &[]));
        let hit = hit(&c, "k").expect("stored");
        assert_eq!(hit.usability, Usability::Fresh);
        assert!(hit.ttl_remaining > 0);
        assert_eq!(c.len(), 1);
    }

    #[test]
    fn missing_key_is_a_plain_miss() {
        assert!(matches!(
            cache(10).lookup("nope", &HeaderMap::new()),
            Lookup::Miss
        ));
    }

    #[test]
    fn expired_without_stale_windows_is_unusable() {
        let c = cache(10);
        put(&c, "k", aged(entry(10, &[]), 30));
        let hit = hit(&c, "k").unwrap();
        assert_eq!(hit.usability, Usability::Unusable);
        assert!(hit.ttl_remaining < 0);
    }

    #[test]
    fn expired_within_swr_is_serve_and_refresh() {
        let c = cache(10);
        let mut e = aged(entry(10, &[]), 30);
        e.swr = Some(Duration::from_secs(60));
        put(&c, "k", e);
        assert_eq!(
            hit(&c, "k").unwrap().usability,
            Usability::StaleWhileRevalidate
        );
    }

    #[test]
    fn expired_past_swr_but_within_sie_is_error_only() {
        let c = cache(10);
        let mut e = aged(entry(10, &[]), 30);
        e.swr = Some(Duration::from_secs(5));
        e.sie = Some(Duration::from_secs(600));
        put(&c, "k", e);
        assert_eq!(hit(&c, "k").unwrap().usability, Usability::StaleIfErrorOnly);
    }

    #[test]
    fn must_revalidate_forbids_every_stale_window() {
        let c = cache(10);
        let mut e = aged(entry(10, &[]), 30);
        e.swr = Some(Duration::from_secs(600));
        e.sie = Some(Duration::from_secs(600));
        e.must_revalidate = true;
        put(&c, "k", e);
        assert_eq!(hit(&c, "k").unwrap().usability, Usability::Unusable);
    }

    #[test]
    fn group_invalidation_marks_every_member_stale() {
        let c = cache(10);
        put(&c, "a", entry(600, &["article:1", "articles:index"]));
        put(&c, "b", entry(600, &["articles:index"]));
        put(&c, "c", entry(600, &["article:2"]));

        assert_eq!(
            c.invalidate_groups(ORIGIN, &["articles:index".to_string()]),
            2
        );

        assert!(hit(&c, "a").unwrap().invalidated);
        assert!(hit(&c, "b").unwrap().invalidated);
        assert!(!hit(&c, "c").unwrap().invalidated);
        // Marked stale, not deleted.
        assert_eq!(c.len(), 3);
    }

    #[test]
    fn group_membership_and_invalidation_are_uri_origin_scoped() {
        let c = cache(10);
        let first_origin = key::request_origin("http", "first.example");
        let second_origin = key::request_origin("http", "second.example");
        let first_key = key::cache_key_for_origin("GET", &first_origin, "/resource");
        let second_key = key::cache_key_for_origin("GET", &second_origin, "/resource");
        put(&c, &first_key, entry(600, &["shared"]));
        put(&c, &second_key, entry(600, &["shared"]));

        assert_eq!(
            c.invalidate_groups(&second_origin, &["shared".to_string()]),
            1,
            "only the requesting URI origin's member is marked"
        );
        assert!(!hit(&c, &first_key).unwrap().invalidated);
        assert!(hit(&c, &second_key).unwrap().invalidated);
        assert_eq!(
            c.generation(),
            1,
            "the one bounded global clock advances, while scoped identities isolate effects"
        );
    }

    #[test]
    fn invalidation_is_idempotent_in_its_count() {
        let c = cache(10);
        put(&c, "a", entry(600, &["g"]));
        assert_eq!(c.invalidate_groups(ORIGIN, &["g".to_string()]), 1);
        assert_eq!(c.invalidate_groups(ORIGIN, &["g".to_string()]), 0);
    }

    #[test]
    fn an_invalidated_entry_is_unusable_even_with_stale_windows_wide_open() {
        // The strict reading of RFC 9111 §4.4: an invalidated stored
        // response must be validated before *any* subsequent use, so
        // neither stale window rescues it. The bytes stay for a conditional
        // revalidation; they are not servable.
        let c = cache(10);
        let mut e = entry(600, &["g"]);
        e.swr = Some(Duration::from_secs(600));
        e.sie = Some(Duration::from_secs(600));
        put(&c, "k", e);
        assert_eq!(hit(&c, "k").unwrap().usability, Usability::Fresh);

        c.invalidate_groups(ORIGIN, &["g".to_string()]);
        let hit = hit(&c, "k").unwrap();
        assert!(hit.invalidated);
        assert_eq!(hit.usability, Usability::Unusable);
        assert_eq!(
            hit.entry.body,
            Bytes::from_static(b"body"),
            "the bytes are retained for revalidation, just not served"
        );
    }

    #[test]
    fn restoring_a_key_clears_its_invalidated_flag_and_reindexes_groups() {
        let c = cache(10);
        put(&c, "k", entry(600, &["old"]));
        c.invalidate_groups(ORIGIN, &["old".to_string()]);
        assert!(hit(&c, "k").unwrap().invalidated);

        put(&c, "k", entry(600, &["new"]));
        assert!(!hit(&c, "k").unwrap().invalidated);

        // The old group no longer names this key.
        assert_eq!(c.invalidate_groups(ORIGIN, &["old".to_string()]), 0);
        assert_eq!(c.invalidate_groups(ORIGIN, &["new".to_string()]), 1);
        assert_eq!(c.indexed_groups(), 1);
    }

    #[test]
    fn key_invalidation_marks_only_that_key() {
        let c = cache(10);
        put(&c, "a", entry(600, &[]));
        put(&c, "b", entry(600, &[]));
        assert!(c.invalidate_key("a"));
        assert!(!c.invalidate_key("a"), "already invalidated");
        assert!(hit(&c, "a").unwrap().invalidated);
        assert!(!hit(&c, "b").unwrap().invalidated);
    }

    #[test]
    fn eviction_drops_the_least_recently_used_entry() {
        let c = cache(2);
        put(&c, "a", entry(600, &["ga"]));
        put(&c, "b", entry(600, &["gb"]));
        // Touch `a` so `b` becomes the victim.
        assert!(hit(&c, "a").is_some());
        put(&c, "c", entry(600, &["gc"]));

        assert_eq!(c.len(), 2);
        assert!(hit(&c, "a").is_some(), "recently used survives");
        assert!(hit(&c, "b").is_none(), "least recently used evicted");
        assert!(hit(&c, "c").is_some());
        c.check_invariants();
    }

    #[test]
    fn eviction_prunes_the_group_index() {
        let c = cache(1);
        put(&c, "a", entry(600, &["ga"]));
        assert_eq!(c.indexed_groups(), 1);
        put(&c, "b", entry(600, &["gb"]));
        assert_eq!(c.len(), 1);
        assert_eq!(c.indexed_groups(), 1, "evicted key's group is gone");
        assert_eq!(c.invalidate_groups(ORIGIN, &["ga".to_string()]), 0);
    }

    #[test]
    fn refresh_after_not_modified_keeps_the_body_and_clears_invalidation() {
        let c = cache(10);
        put(&c, "k", aged(entry(10, &["g"]), 30));
        let validated = held(&c, "k");
        c.invalidate_groups(ORIGIN, &["g".to_string()]);

        // The revalidation starts *after* the invalidation, so its `304` is
        // the origin certifying the stored body against current state.
        let fetch = c.begin_fetch("k");
        applied(refresh(
            &c,
            "k",
            &plan(600),
            vec!["g".to_string()],
            &fetch,
            &validated,
        ));

        let hit = hit(&c, "k").unwrap();
        assert!(!hit.invalidated);
        assert_eq!(hit.usability, Usability::Fresh);
        assert_eq!(hit.entry.body, Bytes::from_static(b"body"));
    }

    #[test]
    fn refresh_of_an_absent_key_is_a_no_op() {
        let c = cache(10);
        let orphan = Arc::new(entry(10, &[]));
        let fetch = c.begin_fetch("gone");
        assert!(matches!(
            refresh(&c, "gone", &plan(1), vec![], &fetch, &orphan),
            Refreshed::Superseded
        ));
        assert!(c.is_empty());
    }

    #[test]
    fn a_304_for_a_representation_the_store_no_longer_holds_is_discarded() {
        // A conditional request's validators came from *this* stored
        // response. If a concurrent fetch replaced it while the request was
        // in flight, the `304` certifies bytes that are no longer here, and
        // applying its metadata to whatever landed instead would be a
        // coherence bug rather than a refresh.
        let c = cache(10);
        put(&c, "k", aged(entry(10, &[]), 30));
        let validated = held(&c, "k");

        let fetch = c.begin_fetch("k");
        put(&c, "k", entry(5, &[])); // somebody else's 200 lands first

        assert!(matches!(
            refresh(&c, "k", &plan(600), vec![], &fetch, &validated),
            Refreshed::Superseded
        ));
        assert_eq!(
            hit(&c, "k").unwrap().entry.ttl,
            Duration::from_secs(5),
            "the newer entry keeps its own metadata"
        );
    }

    #[test]
    fn a_no_cache_response_is_stored_but_never_servable_without_validation() {
        // The distinction the code has to keep straight: `no-cache` is not
        // `no-store` (the bytes are held) and not `must-revalidate` (which
        // would leave the entry servable until `ttl` elapsed).
        let c = cache(10);
        let mut e = entry(600, &[]);
        e.requires_validation = true;
        e.swr = Some(Duration::from_secs(600));
        e.sie = Some(Duration::from_secs(600));
        put(&c, "k", e);

        let hit = hit(&c, "k").expect("stored, not bypassed");
        assert_eq!(
            hit.usability,
            Usability::Unusable,
            "nominally fresh, and still not reusable without validation"
        );
        assert!(!hit.invalidated, "no-cache is not an invalidation");
        assert_eq!(
            hit.entry.body,
            Bytes::from_static(b"body"),
            "the bytes are retained for the conditional request"
        );
        assert!(hit.ttl_remaining > 0, "its freshness lifetime is real");
    }

    #[test]
    fn a_304_can_keep_a_no_cache_entry_requiring_validation() {
        let c = cache(10);
        let mut e = entry(600, &[]);
        e.requires_validation = true;
        put(&c, "k", e);
        let validated = held(&c, "k");

        let fetch = c.begin_fetch("k");
        let mut still_no_cache = plan(600);
        still_no_cache.requires_validation = true;
        applied(refresh(
            &c,
            "k",
            &still_no_cache,
            vec![],
            &fetch,
            &validated,
        ));
        assert_eq!(
            hit(&c, "k").unwrap().usability,
            Usability::Unusable,
            "one successful validation licenses one reuse, not the next request's"
        );
    }

    // --- the invalidation fence ------------------------------------------

    #[test]
    fn a_fill_that_started_before_an_invalidation_is_stored_invalidated() {
        let c = cache(10);
        // The cold fill begins: nothing is stored under this key yet, so
        // there is nothing for the invalidation to mark.
        let fetch = c.begin_fetch("k");
        assert_eq!(
            c.invalidate_groups(ORIGIN, &["g".to_string()]),
            0,
            "nothing stored"
        );

        assert_eq!(
            c.store(
                "k",
                &HeaderMap::new(),
                &VarySpec::None,
                entry(600, &["g"]),
                &fetch
            ),
            Admission::Fenced,
            "a fill that began before the invalidation must not become fresh"
        );
        let hit = hit(&c, "k").unwrap();
        assert!(hit.invalidated);
        assert_eq!(hit.usability, Usability::Unusable);
    }

    #[test]
    fn another_origins_group_event_cannot_fence_an_inflight_fill() {
        let c = cache(10);
        let first_origin = key::request_origin("http", "first.example");
        let second_origin = key::request_origin("http", "second.example");
        let first_key = key::cache_key_for_origin("GET", &first_origin, "/resource");

        let fetch = c.begin_fetch(&first_key);
        assert_eq!(
            c.invalidate_groups(&second_origin, &["shared".to_string()]),
            0
        );
        assert_eq!(
            c.fence_records(),
            0,
            "a slow fetch in the first origin must not retain second-origin fence metadata"
        );
        assert_eq!(
            c.store(
                &first_key,
                &HeaderMap::new(),
                &VarySpec::None,
                entry(600, &["shared"]),
                &fetch,
            ),
            Admission::Admitted,
            "an event in the second origin must not re-date or fence first-origin work"
        );
        assert_eq!(hit(&c, &first_key).unwrap().usability, Usability::Fresh);
    }

    #[test]
    fn a_fill_that_started_after_an_invalidation_is_stored_fresh() {
        let c = cache(10);
        c.invalidate_groups(ORIGIN, &["g".to_string()]);
        assert_eq!(put(&c, "k", entry(600, &["g"])), Admission::Admitted);
        assert_eq!(hit(&c, "k").unwrap().usability, Usability::Fresh);
    }

    #[test]
    fn the_fence_follows_the_variant_when_the_group_set_changes_across_refills() {
        let c = cache(10);
        put(&c, "k", entry(600, &["old"]));
        // A refill is in flight …
        let fetch = c.begin_fetch("k");
        // … the entry's *current* group is invalidated …
        assert_eq!(c.invalidate_groups(ORIGIN, &["old".to_string()]), 1);
        // … and the response that lands declares an entirely different set.
        assert_eq!(
            c.store(
                "k",
                &HeaderMap::new(),
                &VarySpec::None,
                entry(600, &["new"]),
                &fetch
            ),
            Admission::Fenced,
            "the variant being replaced was invalidated after this fetch began"
        );
        assert!(hit(&c, "k").unwrap().invalidated);
    }

    #[test]
    fn a_uri_invalidation_fences_an_in_flight_fill_for_that_key() {
        let c = cache(10);
        let fetch = c.begin_fetch("k");
        // RFC 9111 §4.4 with nothing stored yet: no variant to mark, but
        // the key is fenced all the same.
        assert!(!c.invalidate_key("k"), "nothing stored to mark");
        assert_eq!(
            c.store(
                "k",
                &HeaderMap::new(),
                &VarySpec::None,
                entry(600, &[]),
                &fetch
            ),
            Admission::Fenced
        );
        assert!(hit(&c, "k").unwrap().invalidated);
    }

    #[test]
    fn a_fenced_304_is_discarded_rather_than_certifying_the_entry() {
        let c = cache(10);
        put(&c, "k", aged(entry(10, &["g"]), 30));
        let validated = held(&c, "k");
        // The revalidation begins …
        let fetch = c.begin_fetch("k");
        // … then an invalidation lands …
        assert_eq!(c.invalidate_groups(ORIGIN, &["g".to_string()]), 1);
        // … and the origin's `304` arrives afterwards, answering a question
        // that was asked before the change.
        assert!(matches!(
            refresh(
                &c,
                "k",
                &plan(600),
                vec!["g".to_string()],
                &fetch,
                &validated
            ),
            Refreshed::Fenced
        ));

        let hit = hit(&c, "k").unwrap();
        assert!(hit.invalidated, "the 304 must not clear the invalidation");
        assert_eq!(hit.usability, Usability::Unusable);
        assert_eq!(hit.entry.ttl, Duration::from_secs(10), "metadata untouched");
    }

    #[test]
    fn an_unrelated_invalidation_does_not_fence_a_fill() {
        let c = cache(10);
        let fetch = c.begin_fetch("k");
        c.invalidate_groups(ORIGIN, &["other".to_string()]);
        c.invalidate_key("some-other-key");
        assert_eq!(
            c.store(
                "k",
                &HeaderMap::new(),
                &VarySpec::None,
                entry(600, &["g"]),
                &fetch
            ),
            Admission::Admitted
        );
        assert_eq!(hit(&c, "k").unwrap().usability, Usability::Fresh);
    }

    #[test]
    fn a_fenced_entry_can_be_replaced_by_a_later_fetch() {
        let c = cache(10);
        let stale_fetch = c.begin_fetch("k");
        c.invalidate_groups(ORIGIN, &["g".to_string()]);
        assert_eq!(
            c.store(
                "k",
                &HeaderMap::new(),
                &VarySpec::None,
                entry(600, &["g"]),
                &stale_fetch
            ),
            Admission::Fenced
        );
        // The refetch the invalidation was asking for.
        assert_eq!(put(&c, "k", entry(600, &["g"])), Admission::Admitted);
        assert_eq!(hit(&c, "k").unwrap().usability, Usability::Fresh);
    }

    #[test]
    fn only_invalidation_advances_the_generation() {
        let c = cache(10);
        assert_eq!(c.generation(), 0);
        put(&c, "k", entry(600, &["g"]));
        assert!(hit(&c, "k").is_some());
        assert_eq!(c.generation(), 0, "storing and reading are not events");

        c.invalidate_groups(ORIGIN, &["a".to_string(), "b".to_string()]);
        assert_eq!(c.generation(), 1, "one event, however many groups");
        c.invalidate_key("k");
        assert_eq!(c.generation(), 2);
    }

    #[test]
    fn fence_records_are_pruned_once_they_can_no_longer_fence_anything() {
        let c = cache(10);
        put(&c, "k", entry(600, &["g1"]));
        // With a fetch in flight, records that could still fence it stay.
        let fetch = c.begin_fetch("k");
        c.invalidate_groups(ORIGIN, &["g1".to_string(), "g2".to_string()]);
        c.invalidate_key("k");
        assert_eq!(
            c.fence_records(),
            4,
            "two groups, one key, one variant lineage"
        );

        // Cleanup is immediate, without requiring another invalidation.
        drop(fetch);
        assert_eq!(c.fence_records(), 0);
        assert!(c.lock().live_keys.is_empty());
        c.invalidate_groups(ORIGIN, &["g3".to_string()]);
        assert_eq!(c.fence_records(), 0, "the fence table does not accumulate");

        // And the entry that invalidation marked is still invalidated: the
        // variant carries that, not the fence table.
        assert!(hit(&c, "k").unwrap().invalidated);
    }

    #[test]
    fn the_pruning_watermark_is_the_oldest_live_fetch() {
        let c = cache(10);
        let old = c.begin_fetch("k");
        c.invalidate_groups(ORIGIN, &["g".to_string()]);
        let young = c.begin_fetch("k");
        // Give the negative admission its own correctly keyed token, born
        // at the same watermark. Reusing `young` for k2 would be rejected
        // for a key mismatch even if group-fence checks were broken.
        let young_k2 = c.begin_fetch("k2");
        c.invalidate_groups(ORIGIN, &["h".to_string()]);
        // `old` can still be fenced by both records, so both must survive.
        assert_eq!(c.fence_records(), 2);

        drop(old);
        c.invalidate_groups(ORIGIN, &["i".to_string()]);
        // `young` started after "g" was recorded, so only the two records
        // newer than it remain reachable.
        assert_eq!(c.fence_records(), 2);
        assert_eq!(
            c.store(
                "k",
                &HeaderMap::new(),
                &VarySpec::None,
                entry(600, &["g"]),
                &young
            ),
            Admission::Admitted
        );
        drop(young);
        assert_eq!(
            c.fence_records(),
            2,
            "k2 still needs both newer group fences"
        );
        assert_eq!(
            c.store(
                "k2",
                &HeaderMap::new(),
                &VarySpec::None,
                entry(600, &["i"]),
                &young_k2
            ),
            Admission::Fenced
        );
        let fenced = hit(&c, "k2").expect("fenced bytes remain stored but unusable");
        assert!(fenced.invalidated);
        assert_eq!(fenced.usability, Usability::Unusable);
        drop(young_k2);
        assert_eq!(c.fence_records(), 0, "the final fetch releases the history");
        assert!(hit(&c, "k2").unwrap().invalidated);
    }

    #[test]
    fn initial_age_from_the_origin_counts_against_freshness() {
        let c = cache(10);
        put(&c, "k", aged(entry(10, &[]), 9));
        assert_eq!(hit(&c, "k").unwrap().usability, Usability::Fresh);
        put(&c, "k2", aged(entry(10, &[]), 11));
        assert_eq!(hit(&c, "k2").unwrap().usability, Usability::Unusable);
    }

    #[test]
    fn a_maximum_origin_age_saturates_during_cache_lookup() {
        let c = cache(10);
        let mut response = aged(entry(600, &[]), u64::MAX);
        response.stored_at = Instant::now()
            .checked_sub(Duration::from_secs(1))
            .expect("the monotonic clock has one second of range behind now");
        put(&c, "k", response);

        let found = hit(&c, "k").expect("the response remains stored");
        assert_eq!(found.entry.age_at(Instant::now()), Duration::MAX);
        assert_eq!(found.usability, Usability::Unusable);
    }

    // --- variants ---------------------------------------------------------

    #[test]
    fn two_selectors_are_two_representations_of_one_key() {
        let c = cache(10);
        let vary = spec(&["accept-language"]);
        let en = req(&[("accept-language", "en")]);
        let fr = req(&[("accept-language", "fr")]);

        put_variant(&c, "k", &vary, &en, entry(600, &["article:en"]));
        assert!(
            matches!(c.lookup("k", &fr), Lookup::VaryMiss { .. }),
            "the family exists but this representation does not"
        );
        put_variant(&c, "k", &vary, &fr, entry(600, &["article:fr"]));

        assert_eq!(c.len(), 2, "two stored responses, one resource");
        assert_eq!(c.families(), 1);
        assert!(hit_for(&c, "k", &en).is_some());
        assert!(hit_for(&c, "k", &fr).is_some());
        assert!(
            matches!(
                c.lookup("k", &req(&[("accept-language", "de")])),
                Lookup::VaryMiss { .. }
            ),
            "a third language selects nothing"
        );
    }

    #[test]
    fn a_request_absent_the_selecting_field_matches_only_a_recorded_absence() {
        let c = cache(10);
        let vary = spec(&["x-v"]);
        put_variant(&c, "k", &vary, &HeaderMap::new(), entry(600, &[]));
        assert!(hit_for(&c, "k", &HeaderMap::new()).is_some());
        assert!(hit_for(&c, "k", &req(&[("x-v", "")])).is_none());
        assert!(hit_for(&c, "k", &req(&[("x-v", "a")])).is_none());
    }

    #[test]
    fn group_invalidation_marks_only_the_variants_that_declare_the_group() {
        let c = cache(10);
        let vary = spec(&["accept-language"]);
        let en = req(&[("accept-language", "en")]);
        let fr = req(&[("accept-language", "fr")]);
        put_variant(&c, "k", &vary, &en, entry(600, &["article:en", "site"]));
        put_variant(&c, "k", &vary, &fr, entry(600, &["article:fr", "site"]));

        assert_eq!(
            c.invalidate_groups(ORIGIN, &["article:fr".to_string()]),
            1,
            "one variant, not the whole family"
        );
        assert!(!hit_for(&c, "k", &en).unwrap().invalidated);
        assert!(hit_for(&c, "k", &fr).unwrap().invalidated);

        // A group both variants claim reaches both.
        assert_eq!(c.invalidate_groups(ORIGIN, &["site".to_string()]), 1);
        assert!(hit_for(&c, "k", &en).unwrap().invalidated);
        c.check_invariants();
    }

    #[test]
    fn key_invalidation_reaches_every_variant() {
        let c = cache(10);
        let vary = spec(&["accept-language"]);
        let en = req(&[("accept-language", "en")]);
        let fr = req(&[("accept-language", "fr")]);
        put_variant(&c, "k", &vary, &en, entry(600, &["article:en"]));
        put_variant(&c, "k", &vary, &fr, entry(600, &["article:fr"]));

        assert!(c.invalidate_key("k"));
        assert!(hit_for(&c, "k", &en).unwrap().invalidated);
        assert!(hit_for(&c, "k", &fr).unwrap().invalidated);
    }

    #[test]
    fn a_group_stays_indexed_while_any_variant_still_claims_it() {
        let c = cache(10);
        let vary = spec(&["x-v"]);
        let a = req(&[("x-v", "a")]);
        let b = req(&[("x-v", "b")]);
        put_variant(&c, "k", &vary, &a, entry(600, &["shared"]));
        put_variant(&c, "k", &vary, &b, entry(600, &["shared"]));
        assert_eq!(c.indexed_groups(), 1);

        // Replacing one variant with a response that drops the group must
        // not unindex the key while the other still claims it.
        put_variant(&c, "k", &vary, &a, entry(600, &[]));
        assert_eq!(c.invalidate_groups(ORIGIN, &["shared".to_string()]), 1);
        assert!(!hit_for(&c, "k", &a).unwrap().invalidated);
        assert!(hit_for(&c, "k", &b).unwrap().invalidated);

        put_variant(&c, "k", &vary, &b, entry(600, &[]));
        assert_eq!(c.indexed_groups(), 0, "nobody claims it any more");
        c.check_invariants();
    }

    #[test]
    fn max_entries_counts_representations_not_resources() {
        let c = cache(3);
        let vary = spec(&["x-v"]);
        for key in ["a", "b"] {
            for v in ["1", "2", "3"] {
                put_variant(&c, key, &vary, &req(&[("x-v", v)]), entry(600, &["g"]));
            }
        }
        assert_eq!(c.len(), 3, "six representations offered, three retained");
        c.check_invariants();
    }

    #[test]
    fn the_per_key_bound_evicts_within_the_family_and_leaves_others_alone() {
        let c = Cache::new(100, 3, ROOMY);
        let vary = spec(&["x-v"]);
        put_variant(&c, "other", &vary, &req(&[("x-v", "z")]), entry(600, &[]));
        for v in ["1", "2", "3", "4", "5"] {
            put_variant(&c, "k", &vary, &req(&[("x-v", v)]), entry(600, &[]));
        }
        assert_eq!(c.variants("k"), 3, "the family is capped");
        assert!(
            hit_for(&c, "k", &req(&[("x-v", "1")])).is_none(),
            "least recently used within the family goes first"
        );
        assert!(hit_for(&c, "k", &req(&[("x-v", "2")])).is_none());
        for v in ["3", "4", "5"] {
            assert!(hit_for(&c, "k", &req(&[("x-v", v)])).is_some(), "{v}");
        }
        assert_eq!(c.variants("other"), 1, "another resource is untouched");
        assert_eq!(c.len(), 4);
        c.check_invariants();
    }

    #[test]
    fn the_last_variant_leaving_removes_the_family() {
        let c = cache(10);
        let vary = spec(&["x-v"]);
        let a = req(&[("x-v", "a")]);
        put_variant(&c, "k", &vary, &a, entry(600, &["g"]));
        assert!(c.remove_variant("k", &Selector::for_request(&vary, &a)));
        assert_eq!(c.families(), 0, "no empty shell left behind");
        assert_eq!(c.indexed_groups(), 0, "and no dangling group reference");
        assert!(matches!(c.lookup("k", &a), Lookup::Miss));
        c.check_invariants();
    }

    #[test]
    fn removing_one_variant_leaves_its_siblings() {
        let c = cache(10);
        let vary = spec(&["x-v"]);
        let a = req(&[("x-v", "a")]);
        let b = req(&[("x-v", "b")]);
        put_variant(&c, "k", &vary, &a, entry(600, &["ga"]));
        put_variant(&c, "k", &vary, &b, entry(600, &["gb"]));
        assert!(c.remove_variant("k", &Selector::for_request(&vary, &a)));
        assert_eq!(c.len(), 1);
        assert!(hit_for(&c, "k", &b).is_some());
        assert_eq!(c.indexed_groups(), 1);
        c.check_invariants();
    }

    // --- schema transitions and the epoch fence ---------------------------

    #[test]
    fn a_changed_vary_flushes_the_old_representations() {
        let c = cache(10);
        let by_lang = spec(&["accept-language"]);
        let en = req(&[("accept-language", "en")]);
        let fr = req(&[("accept-language", "fr")]);
        put_variant(&c, "k", &by_lang, &en, entry(600, &["g"]));
        put_variant(&c, "k", &by_lang, &fr, entry(600, &["g"]));
        assert_eq!(c.len(), 2);

        let by_encoding = spec(&["accept-encoding"]);
        let gzip = req(&[("accept-encoding", "gzip"), ("accept-language", "en")]);
        put_variant(&c, "k", &by_encoding, &gzip, entry(600, &["g"]));

        assert_eq!(c.len(), 1, "the old schema's representations are gone");
        assert_eq!(c.vary_spec("k"), Some(by_encoding.clone()));
        assert!(
            hit_for(&c, "k", &gzip).is_some(),
            "and the transition's own response is the first variant"
        );
        assert!(
            matches!(c.lookup("k", &en), Lookup::VaryMiss { .. }),
            "a request that used to hit now selects nothing"
        );
        c.check_invariants();
    }

    #[test]
    fn absence_of_vary_is_a_schema_like_any_other() {
        let c = cache(10);
        let by_lang = spec(&["accept-language"]);
        let en = req(&[("accept-language", "en")]);
        put_variant(&c, "k", &by_lang, &en, entry(600, &[]));

        // Fields(...) -> None
        put_variant(&c, "k", &VarySpec::None, &en, entry(600, &[]));
        assert_eq!(c.vary_spec("k"), Some(VarySpec::None));
        assert_eq!(c.len(), 1);
        assert!(
            hit_for(&c, "k", &req(&[("accept-language", "de")])).is_some(),
            "with no Vary, every request selects the one representation"
        );

        // None -> Fields(...)
        put_variant(&c, "k", &by_lang, &en, entry(600, &[]));
        assert_eq!(c.vary_spec("k"), Some(by_lang));
        assert!(hit_for(&c, "k", &req(&[("accept-language", "de")])).is_none());
        c.check_invariants();
    }

    #[test]
    fn field_name_order_is_not_a_schema_change() {
        let c = cache(10);
        let one = spec(&["accept", "accept-language"]);
        let other = VarySpec::Fields(vec![Box::from("accept"), Box::from("accept-language")]);
        let r = req(&[("accept", "text/html"), ("accept-language", "en")]);
        put_variant(&c, "k", &one, &r, entry(600, &[]));
        let epoch = c.schema_epoch("k");

        let second = req(&[("accept", "text/plain"), ("accept-language", "en")]);
        put_variant(&c, "k", &other, &second, entry(600, &[]));
        assert_eq!(c.len(), 2, "no flush: it is the same schema");
        assert_eq!(c.schema_epoch("k"), epoch, "and no new epoch");
    }

    #[test]
    fn a_superseded_schema_cannot_be_reverted_by_an_older_fetch() {
        // t0 fetch EN begins under S1; t1 fetch FR begins under S1;
        // t2 EN returns declaring S2 — the family transitions;
        // t3 FR returns declaring S1 — and must not undo it.
        let c = cache(10);
        let by_lang = spec(&["accept-language"]);
        let by_encoding = spec(&["accept-encoding"]);
        let en = req(&[("accept-language", "en"), ("accept-encoding", "gzip")]);
        let fr = req(&[("accept-language", "fr"), ("accept-encoding", "gzip")]);

        // The family exists under S1 to begin with.
        put_variant(&c, "k", &by_lang, &en, entry(600, &[]));

        let fetch_en = c.begin_fetch("k");
        let fetch_fr = c.begin_fetch("k");
        assert_eq!(fetch_en.schema_epoch(), fetch_fr.schema_epoch());

        assert_eq!(
            c.store("k", &en, &by_encoding, entry(600, &[]), &fetch_en),
            Admission::Admitted
        );
        assert_eq!(
            c.store("k", &fr, &by_lang, entry(600, &[]), &fetch_fr),
            Admission::SchemaSuperseded,
            "an older fetch may not redefine what a representation is"
        );

        assert_eq!(c.vary_spec("k"), Some(by_encoding));
        assert_eq!(c.len(), 1);
        c.check_invariants();
    }

    #[test]
    fn a_fetch_that_agrees_with_the_new_schema_still_stores() {
        // The epoch check is about *changing* the schema, not about being
        // old: a late fetch that declares the schema now in force is an
        // ordinary variant store.
        let c = cache(10);
        let by_lang = spec(&["accept-language"]);
        let en = req(&[("accept-language", "en")]);
        let fr = req(&[("accept-language", "fr")]);
        put_variant(&c, "k", &VarySpec::None, &en, entry(600, &[]));

        let late = c.begin_fetch("k");
        put_variant(&c, "k", &by_lang, &en, entry(600, &[]));
        assert_eq!(
            c.store("k", &fr, &by_lang, entry(600, &[]), &late),
            Admission::Admitted
        );
        assert_eq!(c.len(), 2);
    }

    #[test]
    fn a_schema_transition_cannot_launder_an_invalidation() {
        let c = cache(10);
        let by_lang = spec(&["accept-language"]);
        let en = req(&[("accept-language", "en")]);
        put_variant(&c, "k", &by_lang, &en, entry(600, &["g"]));

        let fetch = c.begin_fetch("k");
        assert_eq!(c.invalidate_groups(ORIGIN, &["g".to_string()]), 1);
        // A response with a wholly different schema *and* a different group
        // set: the only thing that can catch it is the outgoing family's
        // own mark.
        assert_eq!(
            c.store("k", &en, &VarySpec::None, entry(600, &["other"]), &fetch),
            Admission::Fenced
        );
        assert!(hit_for(&c, "k", &en).unwrap().invalidated);
    }

    #[test]
    fn a_304_whose_merged_metadata_changes_the_schema_is_not_applied() {
        let c = cache(10);
        let by_lang = spec(&["accept-language"]);
        let en = req(&[("accept-language", "en")]);
        put_variant(&c, "k", &by_lang, &en, aged(entry(10, &[]), 30));
        let validated = hit_for(&c, "k", &en).unwrap().entry;
        let selector = Selector::for_request(&by_lang, &en);

        let fetch = c.begin_fetch("k");
        assert!(matches!(
            c.refresh_after_not_modified(
                "k",
                &selector,
                &spec(&["accept-encoding"]),
                &plan(600),
                HeaderMap::new(),
                vec![],
                &fetch,
                &validated,
                Duration::ZERO,
            ),
            Refreshed::SchemaChanged
        ));
        assert!(
            hit_for(&c, "k", &en).is_none(),
            "obsolete selection must stop immediately"
        );
        assert_eq!(
            c.store("k", &en, &by_lang, entry(600, &[]), &fetch),
            Admission::SchemaSuperseded,
            "removing the family must not let old work restore its schema"
        );
    }

    #[test]
    fn a_304_refreshes_only_the_variant_it_certifies() {
        let c = cache(10);
        let vary = spec(&["x-v"]);
        let a = req(&[("x-v", "a")]);
        let b = req(&[("x-v", "b")]);
        put_variant(&c, "k", &vary, &a, aged(entry(10, &[]), 30));
        put_variant(&c, "k", &vary, &b, aged(entry(10, &[]), 30));
        let validated_a = hit_for(&c, "k", &a).unwrap().entry;

        let fetch = c.begin_fetch("k");
        applied(c.refresh_after_not_modified(
            "k",
            &Selector::for_request(&vary, &a),
            &vary,
            &plan(600),
            HeaderMap::new(),
            vec![],
            &fetch,
            &validated_a,
            Duration::ZERO,
        ));
        assert_eq!(
            hit_for(&c, "k", &a).unwrap().entry.ttl,
            Duration::from_secs(600)
        );
        assert_eq!(
            hit_for(&c, "k", &b).unwrap().entry.ttl,
            Duration::from_secs(10),
            "the sibling was not touched"
        );

        // And a `304` whose validators came from A cannot be applied to B's
        // slot even if the caller names B's selector.
        let fetch = c.begin_fetch("k");
        assert!(matches!(
            c.refresh_after_not_modified(
                "k",
                &Selector::for_request(&vary, &b),
                &vary,
                &plan(600),
                HeaderMap::new(),
                vec![],
                &fetch,
                &validated_a,
                Duration::ZERO,
            ),
            Refreshed::Superseded
        ));
    }

    #[test]
    fn a_304_refresh_preserves_the_age_received_during_validation() {
        let c = cache(10);
        put(&c, "k", aged(entry(10, &[]), 30));
        let validated = held(&c, "k");
        let fetch = c.begin_fetch("k");

        let refreshed = applied(c.refresh_after_not_modified(
            "k",
            &Selector::universal(),
            &VarySpec::None,
            &plan(60),
            HeaderMap::new(),
            vec![],
            &fetch,
            &validated,
            Duration::from_secs(30),
        ));

        assert_eq!(
            refreshed.initial_age,
            fetch.initial_age_at(Duration::from_secs(30), refreshed.stored_at)
        );
        assert_eq!(refreshed.ttl, Duration::from_secs(60));
        assert!(
            refreshed.age_at(Instant::now()) >= Duration::from_secs(30),
            "residence time is added to the received age rather than replacing it"
        );
    }

    #[test]
    fn an_invalidated_sibling_does_not_fence_a_fill_for_another_variant() {
        let c = cache(10);
        let vary = spec(&["x-v"]);
        let a = req(&[("x-v", "a")]);
        let b = req(&[("x-v", "b")]);
        put_variant(&c, "k", &vary, &a, entry(600, &["ga"]));
        put_variant(&c, "k", &vary, &b, entry(600, &["gb"]));

        let fetch = c.begin_fetch("k");
        assert_eq!(c.invalidate_groups(ORIGIN, &["ga".to_string()]), 1);
        assert_eq!(
            c.store("k", &b, &vary, entry(600, &["gb"]), &fetch),
            Admission::Admitted,
            "B's fill is fenced by B's history, not by A's"
        );
        assert!(!hit_for(&c, "k", &b).unwrap().invalidated);
        assert!(hit_for(&c, "k", &a).unwrap().invalidated);
    }

    // --- the total byte budget --------------------------------------------

    #[test]
    fn what_a_variant_is_charged_moves_with_everything_it_owns() {
        let base = accounted_bytes("k", &Selector::universal(), &HeaderMap::new(), 0, &[]);
        assert_eq!(base, VARIANT_OVERHEAD_BYTES + "k".len());

        let body = accounted_bytes("k", &Selector::universal(), &HeaderMap::new(), 4096, &[]);
        assert_eq!(body, base + 4096, "the body is charged exactly");

        let headers = accounted_bytes(
            "k",
            &Selector::universal(),
            &req(&[("x-v", "abcd")]),
            0,
            &[],
        );
        assert_eq!(
            headers,
            base + "x-v".len() + "abcd".len() + HEADER_FIELD_OVERHEAD,
            "an owned header field is charged its text plus its structure"
        );

        let groups = accounted_bytes(
            "k",
            &Selector::universal(),
            &HeaderMap::new(),
            0,
            &["article:1".to_string()],
        );
        assert_eq!(
            groups,
            base + GROUP_COPIES * "article:1".len() + GROUP_OVERHEAD,
            "a group name is owned by the response, its family and the index"
        );

        let selector = Selector::for_request(&spec(&["x-v"]), &req(&[("x-v", "abcd")]));
        let with_selector = accounted_bytes("k", &selector, &HeaderMap::new(), 0, &[]);
        assert!(
            with_selector > base + "abcd".len(),
            "selector values are charged their bytes and their structure"
        );

        let longer_key = accounted_bytes("kk", &Selector::universal(), &HeaderMap::new(), 0, &[]);
        assert_eq!(longer_key, base + 1, "the key is charged to every variant");
    }

    #[test]
    fn the_byte_budget_evicts_the_least_recently_used_variant() {
        let unit = cost("a", &sized(entry(600, &[]), 1024));
        let c = byte_cache(3 * unit);
        for key in ["a", "b", "c"] {
            put(&c, key, sized(entry(600, &[]), 1024));
        }
        assert_eq!(c.len(), 3);
        assert_eq!(c.bytes(), 3 * unit, "the total is the sum of the variants");

        // Touch `a` so `b` is the coldest thing in the store.
        assert!(hit(&c, "a").is_some());
        put(&c, "d", sized(entry(600, &[]), 1024));

        assert_eq!(c.len(), 3, "one in, one out");
        assert!(c.bytes() <= c.max_bytes());
        assert!(hit(&c, "a").is_some(), "recently used survives");
        assert!(
            hit(&c, "b").is_none(),
            "least recently used evicted on bytes"
        );
        assert!(hit(&c, "d").is_some());
        c.check_invariants();
    }

    #[test]
    fn the_byte_budget_evicts_as_many_victims_as_the_arrival_needs() {
        let small = cost("a", &sized(entry(600, &[]), 512));
        let c = byte_cache(8 * small);
        for key in ["a", "b", "c", "d", "e", "f", "g", "h"] {
            put(&c, key, sized(entry(600, &[]), 512));
        }
        assert_eq!(c.len(), 8);

        // One arrival worth roughly four of them displaces four of them.
        put(&c, "big", sized(entry(600, &[]), 4 * small));
        assert!(c.bytes() <= c.max_bytes());
        assert!(c.len() < 8, "several victims, one arrival");
        assert!(
            hit(&c, "big").is_some(),
            "the arrival is not its own victim"
        );
        c.check_invariants();
    }

    #[test]
    fn a_response_charged_more_than_the_whole_budget_is_served_but_not_stored() {
        let c = byte_cache(4096);
        put(&c, "k", sized(entry(600, &[]), 256));
        let before = c.bytes();

        let fetch = c.begin_fetch("huge");
        assert_eq!(
            c.store(
                "huge",
                &HeaderMap::new(),
                &VarySpec::None,
                sized(entry(600, &[]), 8192),
                &fetch
            ),
            Admission::TooLarge
        );
        assert_eq!(c.len(), 1, "nothing was evicted trying to fit it");
        assert_eq!(c.bytes(), before);
        assert!(hit(&c, "k").is_some());
        c.check_invariants();
    }

    #[test]
    fn an_over_budget_response_leaves_the_variant_it_would_have_replaced_alone() {
        // The refusal happens before any mutation, so the family keeps its
        // schema, its variants, its group claims and its marks — exactly as
        // if the response had never arrived.
        let c = byte_cache(4096);
        let by_lang = spec(&["accept-language"]);
        let en = req(&[("accept-language", "en")]);
        put_variant(&c, "k", &by_lang, &en, sized(entry(600, &["g"]), 256));
        let held = hit_for(&c, "k", &en).unwrap().entry;

        let fetch = c.begin_fetch("k");
        assert_eq!(
            c.store(
                "k",
                &en,
                &VarySpec::None,
                sized(entry(600, &[]), 8192),
                &fetch
            ),
            Admission::TooLarge
        );
        assert_eq!(c.vary_spec("k"), Some(by_lang), "no schema transition");
        assert!(Arc::ptr_eq(&hit_for(&c, "k", &en).unwrap().entry, &held));
        assert_eq!(c.indexed_groups(), 1, "and its group claim stands");
        c.check_invariants();
    }

    #[test]
    fn byte_eviction_cannot_launder_a_fenced_fetch_into_a_fresh_one() {
        // The law: once an invalidation is accepted, work that began before
        // it can never later become fresh. Eviction erases the *variant*
        // that carries the invalidated mark, so if the fence lived only in
        // the variant, evicting it and re-storing through the same
        // pre-invalidation fetch would resurrect the superseded bytes as
        // fresh. It does not: the generation fence is a property of the
        // fetch and the store, not of the row that happens to be present.
        let c = byte_cache(4 * cost("k", &sized(entry(600, &["g"]), 1024)));
        let fetch = c.begin_fetch("k");
        c.invalidate_groups(ORIGIN, &["g".to_string()]);
        assert_eq!(
            c.store(
                "k",
                &HeaderMap::new(),
                &VarySpec::None,
                sized(entry(600, &["g"]), 1024),
                &fetch
            ),
            Admission::Fenced
        );
        c.check_invariants();

        evict_by_bytes_until_gone(&c, "k", 1024);
        assert_eq!(c.variants("k"), 0, "gone on bytes, not on entry count");
        assert!(c.bytes() <= c.max_bytes());

        assert_eq!(
            c.store(
                "k",
                &HeaderMap::new(),
                &VarySpec::None,
                sized(entry(600, &["g"]), 1024),
                &fetch
            ),
            Admission::Fenced,
            "eviction is not a laundering step for a pre-invalidation fetch"
        );
        let hit = hit(&c, "k").expect("stored, invalidated");
        assert!(hit.invalidated);
        assert_eq!(hit.usability, Usability::Unusable);
        c.check_invariants();
    }

    #[test]
    fn byte_eviction_cannot_launder_a_key_fence_either() {
        let c = byte_cache(4 * cost("k", &sized(entry(600, &[]), 1024)));
        let fetch = c.begin_fetch("k");
        assert!(!c.invalidate_key("k"), "nothing stored to mark");
        put(&c, "k", sized(entry(600, &[]), 1024));
        evict_by_bytes_until_gone(&c, "k", 1024);

        assert_eq!(
            c.store(
                "k",
                &HeaderMap::new(),
                &VarySpec::None,
                sized(entry(600, &[]), 1024),
                &fetch
            ),
            Admission::Fenced,
            "the key fence outlives the variant the budget evicted"
        );
        c.check_invariants();
    }

    #[test]
    fn byte_eviction_does_not_rewind_the_schema_epoch() {
        // Representation identity is a global clock, not a per-family one,
        // and that is what survives eviction: a family the byte budget
        // removed and later re-created never reuses its old epoch, so a
        // fetch token captured before the eviction cannot pass the epoch
        // check and redefine the new family's representations.
        let c = byte_cache(4 * cost("k", &sized(entry(600, &[]), 1024)));
        let by_lang = spec(&["accept-language"]);
        let by_encoding = spec(&["accept-encoding"]);
        let en = req(&[("accept-language", "en"), ("accept-encoding", "gzip")]);

        put_variant(&c, "k", &by_lang, &en, sized(entry(600, &[]), 1024));
        let first_epoch = c.schema_epoch("k").expect("family exists");
        let stale = c.begin_fetch("k");
        assert_eq!(stale.schema_epoch(), first_epoch);

        evict_by_bytes_until_gone(&c, "k", 1024);
        assert_eq!(c.schema_epoch("k"), None, "the family went with it");

        put_variant(&c, "k", &by_lang, &en, sized(entry(600, &[]), 1024));
        let second_epoch = c.schema_epoch("k").expect("re-created");
        assert!(
            second_epoch > first_epoch,
            "a re-created family must not reuse an evicted one's epoch \
             ({second_epoch} vs {first_epoch})"
        );

        assert_eq!(
            c.store("k", &en, &by_encoding, sized(entry(600, &[]), 1024), &stale),
            Admission::SchemaSuperseded,
            "a fetch from before the eviction may not redefine what a \
             representation of this resource is"
        );
        assert_eq!(c.vary_spec("k"), Some(by_lang));
        c.check_invariants();
    }

    #[test]
    fn byte_eviction_prunes_the_group_index_and_the_families() {
        let c = byte_cache(3 * cost("a", &sized(entry(600, &["ga"]), 1024)));
        for (key, group) in [("a", "ga"), ("b", "gb"), ("c", "gc")] {
            put(&c, key, sized(entry(600, &[group]), 1024));
        }
        assert_eq!(c.indexed_groups(), 3);

        put(&c, "d", sized(entry(600, &["gd"]), 1024));
        assert_eq!(c.indexed_groups(), 3, "the evicted key's group is gone");
        assert_eq!(
            c.invalidate_groups(ORIGIN, &["ga".to_string()]),
            0,
            "and nothing dangles under it"
        );
        assert_eq!(c.families(), 3, "no empty shell survived the byte eviction");
        c.check_invariants();
    }

    #[test]
    fn byte_eviction_inside_a_family_leaves_the_family_consistent() {
        let vary = spec(&["x-v"]);
        let one = req(&[("x-v", "a")]);
        let unit = accounted_bytes(
            "k",
            &Selector::for_request(&vary, &one),
            &HeaderMap::new(),
            1024,
            &["shared"].map(str::to_string),
        );
        let c = byte_cache(2 * unit);
        for v in ["a", "b", "c", "d"] {
            put_variant(
                &c,
                "k",
                &vary,
                &req(&[("x-v", v)]),
                sized(entry(600, &["shared"]), 1024),
            );
        }
        assert_eq!(c.families(), 1);
        assert!(c.variants("k") < 4, "the byte budget bound the family");
        assert!(c.bytes() <= c.max_bytes());
        assert_eq!(
            c.indexed_groups(),
            1,
            "the group stays claimed while a variant still declares it"
        );
        c.check_invariants();
    }

    #[test]
    fn the_three_bounds_are_enforced_independently() {
        // Entry count alone, with bytes and variants out of reach.
        let by_entries = Cache::new(2, usize::MAX, ROOMY);
        for key in ["a", "b", "c"] {
            put(&by_entries, key, entry(600, &[]));
        }
        assert_eq!(by_entries.len(), 2);
        assert!(
            by_entries.bytes() < ROOMY,
            "bytes were never the binding cap"
        );
        by_entries.check_invariants();

        // Variants per key alone.
        let by_variants = Cache::new(usize::MAX, 2, ROOMY);
        let vary = spec(&["x-v"]);
        for v in ["1", "2", "3", "4"] {
            put_variant(
                &by_variants,
                "k",
                &vary,
                &req(&[("x-v", v)]),
                entry(600, &[]),
            );
        }
        assert_eq!(by_variants.variants("k"), 2);
        by_variants.check_invariants();

        // Bytes alone, with both counts out of reach.
        let unit = cost("a", &sized(entry(600, &[]), 1024));
        let by_bytes = byte_cache(2 * unit);
        for key in ["a", "b", "c", "d"] {
            put(&by_bytes, key, sized(entry(600, &[]), 1024));
        }
        assert_eq!(by_bytes.len(), 2, "two fit, and only two");
        assert!(by_bytes.bytes() <= by_bytes.max_bytes());
        by_bytes.check_invariants();
    }

    #[test]
    fn the_accounted_total_returns_to_zero_when_the_store_empties() {
        let c = byte_cache(ROOMY);
        assert_eq!(c.bytes(), 0);
        let vary = spec(&["x-v"]);
        put(&c, "a", sized(entry(600, &["g"]), 1024));
        put_variant(&c, "b", &vary, &req(&[("x-v", "1")]), entry(600, &["g"]));
        put_variant(&c, "b", &vary, &req(&[("x-v", "2")]), entry(600, &["g"]));
        assert!(c.bytes() > 0);

        assert!(c.remove_variant("b", &Selector::for_request(&vary, &req(&[("x-v", "1")]))));
        c.check_invariants();
        assert!(c.remove("b"));
        c.check_invariants();
        assert!(c.remove("a"));
        c.check_invariants();
        assert_eq!(c.bytes(), 0, "every removal path gave back what it took");
        assert_eq!(c.len(), 0);
    }

    #[test]
    fn replacing_a_variant_reprices_it_rather_than_adding_to_it() {
        let c = byte_cache(ROOMY);
        put(&c, "k", sized(entry(600, &[]), 4096));
        let big = c.bytes();
        put(&c, "k", sized(entry(600, &[]), 16));
        assert!(
            c.bytes() < big,
            "a smaller replacement must shrink the total, not stack on it"
        );
        assert_eq!(c.len(), 1);
        c.check_invariants();
    }

    #[test]
    fn a_schema_transition_gives_back_the_bytes_it_flushes() {
        let c = byte_cache(ROOMY);
        let by_lang = spec(&["accept-language"]);
        let en = req(&[("accept-language", "en")]);
        let fr = req(&[("accept-language", "fr")]);
        put_variant(&c, "k", &by_lang, &en, sized(entry(600, &[]), 4096));
        put_variant(&c, "k", &by_lang, &fr, sized(entry(600, &[]), 4096));
        assert_eq!(c.len(), 2);

        let gzip = req(&[("accept-encoding", "gzip"), ("accept-language", "en")]);
        put_variant(&c, "k", &spec(&["accept-encoding"]), &gzip, entry(600, &[]));
        assert_eq!(c.len(), 1);
        assert!(
            c.bytes() < 4096,
            "the flushed representations' bytes came back: {}",
            c.bytes()
        );
        c.check_invariants();
    }

    #[test]
    fn a_304_reprices_the_variant_it_refreshes() {
        let c = byte_cache(ROOMY);
        put(&c, "k", aged(sized(entry(10, &[]), 2048), 30));
        let before = c.bytes();
        let validated = held(&c, "k");

        let fetch = c.begin_fetch("k");
        let mut updated = HeaderMap::new();
        updated.append(
            crate::headers::header_name("x-note").unwrap(),
            crate::headers::header_value("added-by-the-304").unwrap(),
        );
        applied(c.refresh_after_not_modified(
            "k",
            &Selector::universal(),
            &VarySpec::None,
            &plan(600),
            updated,
            vec!["g".to_string()],
            &fetch,
            &validated,
            Duration::ZERO,
        ));
        c.check_invariants();
        assert_eq!(
            c.bytes(),
            before
                + "x-note".len()
                + "added-by-the-304".len()
                + HEADER_FIELD_OVERHEAD
                + GROUP_COPIES
                + GROUP_OVERHEAD,
            "the refreshed header block and group set are what is now charged"
        );
        assert_eq!(
            hit(&c, "k").unwrap().entry.body.len(),
            2048,
            "and the body it kept is still charged once"
        );
    }

    #[test]
    fn a_304_repriced_past_the_budget_still_returns_the_merged_response() {
        let original = sized(entry(600, &[]), 2048);
        let c = byte_cache(cost("k", &original));
        put(&c, "k", original);
        let validated = held(&c, "k");

        let fetch = c.begin_fetch("k");
        let mut updated = HeaderMap::new();
        updated.append(
            crate::headers::header_name("x-from-304").unwrap(),
            crate::headers::header_value("merged").unwrap(),
        );
        let refreshed = applied(c.refresh_after_not_modified(
            "k",
            &Selector::universal(),
            &VarySpec::None,
            &plan(600),
            updated,
            vec![],
            &fetch,
            &validated,
            Duration::ZERO,
        ));

        assert!(c.is_empty(), "repricing evicted the now-over-budget entry");
        assert_eq!(refreshed.body, Bytes::from(vec![b'x'; 2048]));
        assert_eq!(
            refreshed.headers.get("x-from-304").unwrap(),
            "merged",
            "the current client still owns the exact merged response"
        );
        c.check_invariants();
    }
}
