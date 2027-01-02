//! engine: the **outpace** daemon. A provider-agnostic streaming engine that fans
//! one shared live MPEG-TS download out to many HTTP clients, behind a clean
//! `/streams/{network}/{id}` API. All network-specific protocol lives behind the
//! [`provider::StreamProvider`] adapter (see the v1 design spec).
//!
//! [`media`] supplies pure MPEG-TS alignment, timing, keyframe/access-point, and
//! segment helpers without I/O. This crate owns their live integration: [`session`]
//! broadcasts source data and discontinuities, [`manager`] manages sessions and shared
//! packagers, and [`hls`] maintains the live segment window, readiness, and playlists.
//! [`http`] handles playlist and segment requests.
//!
//! The binary calls [`cli`] and [`panic_log`] and checks [`allocator`]. The
//! shared library (`engine-ffi`) calls [`embed`] and [`panic_log`]. Other public
//! modules support integration tests that construct the application in process.
//! The private groups below share the source directory to keep existing module
//! files and their submodules together.

// The workspace's one logging macro, re-exported so `crate::alog!` resolves here.
// Operational events use it; user-facing CLI/banner lines stay plain `eprintln!`
// (see the `logging` crate docs for the distinction).
pub(crate) use logging::alog;

/// Process startup, configuration and local state.
#[path = "."]
mod application {
    pub mod allocator;
    pub mod cli;
    pub mod config;
    pub(crate) mod dir_sync;
    pub mod embed;
    pub(crate) mod engine_identity;
    pub(crate) mod outbound_proxy;
    pub(crate) mod private_network;
    pub mod props;
    pub mod runtime;
    pub(crate) mod store_policy;
    #[cfg(windows)]
    pub(crate) mod win_acl;
    #[cfg(windows)]
    pub(crate) mod win_service;
}
pub use application::{allocator, cli, config, embed, props, runtime};
pub(crate) use application::{
    dir_sync, engine_identity, outbound_proxy, private_network, store_policy,
};
#[cfg(windows)]
pub(crate) use application::{win_acl, win_service};

/// Broadcast lifecycle, inputs and protocol adapters.
#[path = "."]
mod ingest {
    pub mod broadcast;
    pub(crate) mod broadcast_ingest;
    pub(crate) mod broadcast_options;
    pub(crate) mod broadcast_persist;
    pub(crate) mod broadcast_pull;
    pub(crate) mod rtmp;
    pub(crate) mod rtmp_ts;
    pub(crate) mod srt;
}
pub use ingest::broadcast;
pub(crate) use ingest::{
    broadcast_ingest, broadcast_options, broadcast_persist, broadcast_pull, rtmp, rtmp_ts, srt,
};

/// Session management, playback policy and packaging.
#[path = "."]
mod playback {
    pub(crate) mod admission;
    pub mod audio_normalize;
    pub(crate) mod cast;
    pub(crate) mod history;
    pub mod hls;
    pub(crate) mod hls_as_ts;
    pub mod hls_audio;
    pub mod manager;
    pub(crate) mod origin_hls;
    pub(crate) mod server_api;
    pub mod session;
    pub(crate) mod session_policy;
    pub(crate) mod source_options;
    pub(crate) mod start_failure;
    pub(crate) mod start_status;
    pub(crate) mod startup_buffer;
    pub(crate) mod vod_select;
}
pub(crate) use playback::{
    admission, cast, history, hls_as_ts, origin_hls, server_api, session_policy, source_options,
    start_failure, start_status, startup_buffer, vod_select,
};
pub use playback::{audio_normalize, hls, hls_audio, manager, session};

/// Provider contracts, discovery and name resolution.
#[path = "."]
mod providers {
    pub(crate) mod acestream_search;
    pub(crate) mod descriptor_bundles;
    pub(crate) mod hex_id;
    pub(crate) mod key_names;
    pub(crate) mod local_descriptors;
    pub(crate) mod magnet;
    pub mod provider;
    pub(crate) mod relay;
    pub(crate) mod resolvers;
    pub(crate) mod search;
    pub mod testprovider;
    pub(crate) mod transport_url;
    pub(crate) mod tvbus_provider;
}
pub(crate) use providers::{
    acestream_search, descriptor_bundles, hex_id, key_names, local_descriptors, magnet, relay,
    resolvers, search, transport_url, tvbus_provider,
};
pub use providers::{provider, testprovider};

/// Operational status, instrumentation and support reports.
#[path = "."]
mod diagnostics {
    pub(crate) mod engine_summary;
    pub(crate) mod events;
    pub(crate) mod healthcheck;
    pub(crate) mod metrics;
    pub mod panic_log;
    pub(crate) mod stream_log;
    pub(crate) mod support;
    pub(crate) mod support_config;
    pub(crate) mod support_control;
    pub(crate) mod traffic;
}
pub use diagnostics::panic_log;
pub(crate) use diagnostics::{
    engine_summary, events, healthcheck, metrics, stream_log, support, support_config,
    support_control, traffic,
};

pub(crate) use acestream_provider::disk_space;
#[cfg(test)]
pub(crate) use acestream_provider::live_stats;

// These module trees use scoped visibility paths rooted at their declarations.
pub(crate) mod ace_provider;
pub mod http;

#[cfg(test)]
#[path = "broadcast_options/tests.rs"]
mod broadcast_options_tests;
#[cfg(test)]
#[path = "broadcast_pull/tests.rs"]
mod broadcast_pull_tests;
#[cfg(test)]
pub(crate) mod test_dir;
#[cfg(test)]
pub(crate) mod test_media;
#[cfg(test)]
pub(crate) mod test_url;
