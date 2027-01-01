//! AceStream playback over the shared stream contracts. The host supplies discovery,
//! store factories and policy snapshots and owns any startup buffering.
pub mod announce;
pub mod catalog_resolution;
pub mod disk_space;
pub mod engine_alias;
pub mod live;
pub mod live_stats;
pub mod metadata_lookup;
pub mod vod;

pub(crate) use logging::alog;

use acestream_swarm::resolve::ResolveError;
use stream_core::{ProviderError, ProviderStartFailure, StartFailureKind};

pub fn provider_error(error: ResolveError) -> ProviderError {
    match error {
        acestream_swarm::resolve::ResolveError::ProtectedContent => ProviderError::ProtectedContent,
        acestream_swarm::resolve::ResolveError::InvalidProtection => {
            ProviderError::InvalidProtection
        }
        acestream_swarm::resolve::ResolveError::HlsOrigin(origin) => {
            ProviderError::DirectHls(origin)
        }
        acestream_swarm::resolve::ResolveError::Hls(reason) => {
            ProviderError::Unresolvable(reason.into())
        }
        other if other.failure_kind() == acestream_swarm::resolve::ResolveFailureKind::Network => {
            ProviderError::Network(format!("descriptor resolution: {other:?}"))
        }
        other => ProviderError::Backend(format!("descriptor resolution: {other:?}")),
    }
}
pub fn start_failure(error: ResolveError) -> ProviderStartFailure {
    ProviderStartFailure::new(
        StartFailureKind::Resolution(error.failure_kind()),
        provider_error(error),
    )
}
