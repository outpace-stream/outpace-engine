//! acestream-swarm: multi-peer live download orchestration.
//!
//! Connects to peers, performs the **signed** Acestream handshake
//! ([`acestream_wire::identity`] + `PeerSession::send_signed_extended_handshake`), and pulls
//! live pieces, feeding them to [`acestream_wire::reassembly::PieceReassembler`] for the media
//! layer. The piece-distribution decision core is [`scheduler::Scheduler`] (pure and
//! tested); the async peer I/O loop wraps it.
//!
//! [`live_session::follow_live`] owns the production multi-upstream follower, discovery,
//! recovery and session-wide seed lease, emitting [`live_session::LiveOutput`]. It is
//! the single production live entrypoint.
//!
//! Pre-1.0 Rust compatibility break (#193): removed `driver::download_from_peer`,
//! `driver::DownloadParams`, `live::LiveSession`, `live::LiveConfig` and `LiveSession::run`.
//! Callers must migrate to [`live_session::follow_live`] with [`live_session::LiveSessionInputs`].
//!
//! The production follower is validated against a live channel that is actually delivering data
//! (see `README.md` and `docs/protocol/notes/20-vlc-playback.md`); the scheduler is
//! validated here.

// The workspace's one logging macro, re-exported so `crate::alog!` resolves here.
// Operational events use it; user-facing CLI/banner lines stay plain `eprintln!`
// (see the `logging` crate docs for the distinction).
pub use logging::alog;

pub mod catalog_hosts;
pub mod catalog_register;
pub mod config_env;
pub mod dht;
pub mod discover;
pub mod engine_http;
pub mod engine_location;
pub mod engine_profile;
pub mod listen;
pub mod live_session;
pub mod peer_policy;
pub mod private_dir;
pub mod proxy;
pub mod reachability;
pub mod resolve;
#[cfg(test)]
mod resolver_tests;
pub mod scheduler;
pub mod seed;
pub mod store;
pub mod traffic;
pub mod types;
pub mod vod;
