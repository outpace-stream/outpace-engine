//! Shared playback over network-independent providers. The application supplies
//! canonical keys, policy snapshots and any per-session accounting context.
pub mod admission;
mod ring;
pub mod session;
pub mod startup;
pub mod worker;

/// Provider namespace and canonical resource identifier.
pub type StreamKey = (String, String);
