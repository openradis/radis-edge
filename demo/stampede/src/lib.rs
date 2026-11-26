//! Shared support for the RADIS stampede demo: the counting origin
//! ([`origin`]) and the load generator ([`blast`]).
//!
//! Split into a library, rather than living entirely in the two `src/bin`
//! files, so that both binaries share exactly one implementation of the
//! request-handling and reporting logic, and so the integration test can
//! drive both in-process — spawning the real [`origin::build_router`] on an
//! ephemeral port and firing a real [`blast::run`] at it — instead of
//! shelling out to compiled binaries.

pub mod blast;
pub mod origin;
