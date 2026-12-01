//! Name resolution for outpace: turning a name into a checkable descriptor.
//!
//! This crate is the network-neutral core of the open resolver design
//! (`docs/protocol/open-resolver-v1.md`, epic #610). It knows nothing about AceStream's
//! catalog, peers or transport files: those plug in as [`Source`]s, alongside open resolvers,
//! bundles and the DHT in later phases.
//!
//! - [`name`]: names and namespaces (`sha256:`, `btih:`, `key:`, `acestream:`) and their trust
//!   classes.
//! - [`record`]: content, pointer and attestation records, their JSON codec, and the one
//!   verification path every source shares.
//! - [`trust`]: which valid answers are usable: source trust, trusted attesters, and the
//!   replay and sequence memory.
//! - [`attest`]: signing attestations, for a resolver or relay that vouches with its own key.
//! - [`api`]: the client side of the HTTP API `/v1`, without the HTTP: what a reply means.
//! - [`bundle`]: bundle files (spec §6): a streaming validator and index, and a writer.
//! - [`json`], [`bencode`]: the strict encodings records use.
//! - [`source`]: the [`Source`] trait, whose answers are found, not found (with a negative TTL)
//!   or unavailable.
//! - [`down`]: process-wide memory of a source that is down.
//! - [`chain`]: the chain policy: staggered parallel starts, the first acceptable answer wins,
//!   saved copies only after errors, and provenance on every answer.
//!
//! As a library crate it returns errors and never logs; callers log provenance.

pub mod api;
pub mod attest;
pub mod bencode;
pub mod bundle;
pub mod chain;
pub mod down;
pub mod json;
pub mod name;
pub mod record;
pub mod source;
pub mod trust;

pub use chain::{Answered, Chain, Ended, Failed, Freshness, Provenance, Resolution, Saved};
pub use name::{Name, NameError, Namespace, TrustClass};
pub use source::{Entry, Outcome, Source, SourceId, Start, Trust};
pub use trust::{Accepted, Checker, Refused, SourceTrust, Vouch};
