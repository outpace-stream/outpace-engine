//! Networking shared by every network's provider: guarded HTTP fetching, the optional outbound
//! SOCKS5 proxy, the bounded DNS resolver, the outbound User-Agent and port mapping.
//!
//! This crate knows no network's protocol and depends on no network's crate. It owns the one
//! process-wide copy of the active proxy ([`proxy`]), the User-Agent ([`user_agent`]) and the
//! resolver's workers ([`resolver`]). Callers import them from here, never through a network's
//! crate.

// Lets `crate::alog!` resolve here.
pub(crate) use logging::alog;

pub mod http_fetch;
pub mod interfaces;
pub mod portmap;
pub mod proxy;
pub mod resolver;
pub mod socks5;
pub mod user_agent;
