//! `radis-edge` — the self-hostable reference edge for the RADIS delivery
//! profile.
//!
//! This binary is the reference **consumer** of
//! `spec/delivery-profile.md`: a single-instance HTTP reverse proxy and
//! standards-aware shared cache that reads the headers a RADIS producer
//! emits and acts on them.
//!
//! - `CDN-Cache-Control` (RFC 9213) decides whether and for how long a
//!   response is stored whenever it is present and valid, and
//!   `Cache-Control` (RFC 9111) decides when it is not — one field governs
//!   the whole policy, never both. See [`policy`].
//! - `Cache-Groups` (RFC 9875) indexes stored responses so that
//!   `Cache-Group-Invalidation`, piggybacked or out of band, can make whole
//!   sets unservable-until-revalidated — including responses still being
//!   fetched when the invalidation arrives. See [`cache`] and [`wellknown`].
//! - `Cache-Status` (RFC 9211) reports, truthfully, what happened — see
//!   [`cache_status`].
//! - One resource may have several representations, selected by the
//!   request fields the origin nominates with `Vary` — see [`vary`] and
//!   [`cache`].
//! - Concurrent misses for one selected representation collapse into one
//!   origin request — see [`collapse`].
//! - Optionally, concurrent misses for *different* keys are held to a
//!   configured origin concurrency budget — see [`origin_admission`]. This
//!   is an experimental radis-edge capability, off by default, and no part
//!   of the RADIS Consumer Profile.
//!
//! Group parsing goes through `radis_http::parse_cache_groups` and
//! `radis_http::parse_cache_group_invalidation` rather than a second
//! hand-rolled parser: the codec crate is the conformance-tested one, and
//! an edge that disagreed with it would be a bug in the project, not a
//! feature of the edge.
//!
//! Run `radis-edge --help` for the full option list, and see
//! `edge/radis-edge/README.md` for a worked example against
//! `examples/axum-site`.

pub mod cache;
pub mod cache_status;
pub mod collapse;
pub mod config;
pub mod headers;
pub mod key;
pub mod metrics;
pub mod origin_admission;
pub mod policy;
pub mod proxy;
pub mod revalidate;
pub mod state;
pub mod validation;
pub mod vary;
pub mod wellknown;
