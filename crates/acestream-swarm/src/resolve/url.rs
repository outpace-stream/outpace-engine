//! Fetch bounded transport files through the shared network policy.

use super::{stream_info_from_transport, ResolveError};
use crate::types::StreamInfo;
use net::http_fetch::{self, FetchError, FetchLimits, FetchPolicy, FetchUrl, GuardedBody};
#[cfg(test)]
use std::net::SocketAddr;
use std::time::Duration;

/// The process-wide opt-in to fetch transport files from non-global (private/LAN/loopback)
/// hosts. Off until the engine installs `discovery.transport_allow_non_global`
/// (`OUTPACE_ALLOW_NON_GLOBAL_TRANSPORT=1`), so the SSRF guard stays closed for normal use.
/// Intended for controlled self-hosted or test swarms on a private network, and mirrors
/// [`crate::discover::TrackerPolicy`].
static TRANSPORT_ALLOW_NON_GLOBAL: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Set the process-wide transport-fetch opt-in. Takes effect at the next transport fetch.
pub fn set_transport_allow_non_global(allow: bool) {
    TRANSPORT_ALLOW_NON_GLOBAL.store(allow, std::sync::atomic::Ordering::Relaxed);
}

/// Whether the process allows transport-file fetches from non-global hosts now.
pub fn allow_non_global_transport() -> bool {
    TRANSPORT_ALLOW_NON_GLOBAL.load(std::sync::atomic::Ordering::Relaxed)
}

// Retain the existing policy tests without duplicating the shared classifier.
#[cfg(test)]
pub(super) async fn resolve_safe_addr(host: &str, port: u16) -> Result<SocketAddr, ResolveError> {
    let (_cancel_tx, cancel) = tokio::sync::watch::channel(false);
    http_fetch::resolve_addr(
        host,
        port,
        FetchPolicy {
            allow_non_global: allow_non_global_transport(),
        },
        cancel,
    )
    .await
    .map_err(transport_fetch_error)
}

/// Upper bound on a fetched transport-file body (bytes). Matches the descriptor ceilings the
/// catalog path and `MAX_METADATA_SIZE` already impose on the same `AceStreamTransport` dict.
pub const MAX_TRANSPORT_FILE: u64 = 1_048_576;

const TRANSPORT_URL_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const TRANSPORT_URL_TOTAL_TIMEOUT: Duration = Duration::from_secs(15);

/// Retain the existing local transport tests while using the shared connector.
#[cfg(test)]
pub(super) async fn fetch_transport_from(
    url: &str,
    _host: &str,
    addr: SocketAddr,
) -> Result<StreamInfo, ResolveError> {
    let parsed = FetchUrl::parse_transport(url).map_err(transport_fetch_error)?;
    let (_cancel_tx, cancel) = tokio::sync::watch::channel(false);
    let hooks = http_fetch::test_support::TestHooks::new().with_dns_answers(vec![addr]);
    let body = http_fetch::test_support::open_with(
        &parsed,
        FetchPolicy {
            allow_non_global: true,
        },
        transport_fetch_limits(),
        cancel,
        hooks,
    )
    .await
    .map_err(transport_fetch_error)?;
    let bytes = collect_transport(body).await?;
    stream_info_from_transport(&bytes)
}

fn transport_fetch_limits() -> FetchLimits {
    FetchLimits {
        connect_timeout: TRANSPORT_URL_CONNECT_TIMEOUT,
        headers_timeout: TRANSPORT_URL_TOTAL_TIMEOUT,
        source_response: false,
    }
}

pub(super) fn transport_fetch_error(error: FetchError) -> ResolveError {
    ResolveError::Fetch(error)
}

pub(super) fn transport_fetch_reason(error: FetchError) -> &'static str {
    match error {
        FetchError::BadUrl | FetchError::InvalidSourceUrl => "bad url",
        FetchError::UnsupportedScheme => "unsupported scheme",
        FetchError::NoHost => "no host",
        FetchError::NoPort => "no port",
        FetchError::AddressBlocked | FetchError::SourceAddressBlocked => "blocked address",
        FetchError::DnsFailed | FetchError::DnsTimeout => "dns failed",
        FetchError::ClientBuildFailed => "client build failed",
        FetchError::HttpStatus | FetchError::RedirectRejected => "http status",
        _ => "fetch failed",
    }
}

async fn collect_transport(mut response: GuardedBody) -> Result<Vec<u8>, ResolveError> {
    let mut body = Vec::new();
    while let Some(chunk) = response.next_chunk().await.map_err(transport_fetch_error)? {
        if body.len() as u64 + chunk.len() as u64 > MAX_TRANSPORT_FILE {
            return Err(ResolveError::TransportTooLarge);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

/// Resolve a transport-file `url=` input into a [`StreamInfo`]: require an http/https scheme, run
/// the SSRF guard on the host, then fetch and decode through the shared guarded client.
/// Every failure path is fail-closed.
pub async fn stream_info_from_transport_url(url: &str) -> Result<StreamInfo, ResolveError> {
    stream_info_from_transport(&transport_bytes_from_url(url).await?)
}

/// Fetch raw `AceStreamTransport` bytes from an `http(s)` transport-file URL, applying the same
/// SSRF guard and size cap as [`stream_info_from_transport_url`]. The pure decode half is left
/// to the caller ([`super::vod_info_from_transport`] for VOD).
pub async fn transport_bytes_from_url(url: &str) -> Result<Vec<u8>, ResolveError> {
    let parsed = FetchUrl::parse_transport(url).map_err(transport_fetch_error)?;
    let policy = FetchPolicy {
        allow_non_global: allow_non_global_transport(),
    };
    let (_cancel_tx, cancel) = tokio::sync::watch::channel(false);
    // Shared transport mode retains the finite request/body budget after DNS;
    // source-only status/header/frame restrictions do not apply here.
    let response = http_fetch::open(&parsed, policy, transport_fetch_limits(), cancel)
        .await
        .map_err(transport_fetch_error)?;
    collect_transport(response).await
}
