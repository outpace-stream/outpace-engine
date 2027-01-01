//! Signed catalog queries and staggered host selection.

use super::response::catalog_response_transport;
use super::{
    hex20, http_response_body, stream_info_from_transport, ResolveError, CATALOG_RESPONSE_LIMIT,
    CATALOG_SIGNING_SECRET,
};
use crate::catalog_hosts::CatalogEndpoint;
use crate::types::StreamInfo;
use base64ct::{Base64, Encoding};
use rand::RngExt;
use sha1::{Digest, Sha1};
#[cfg(test)]
use std::net::SocketAddr;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

pub(super) const CATALOG_HOST_TIMEOUT: Duration = Duration::from_secs(4);
/// One lookup's overall budget. Hosts start [`CATALOG_HOST_STAGGER`] apart, so even eight
/// silent hosts finish well within it; it only binds when configured hosts resolve slowly.
pub(super) const CATALOG_LOOKUP_DEADLINE: Duration = Duration::from_secs(16);
/// How long a lookup waits on the hosts already asked before it also asks the next one.
/// Healthy catalog hosts answer in 0.2 to 0.6 s, so a reachable first host is almost never
/// asked twice, while each silently blocked host delays the next by at most this.
pub(super) const CATALOG_HOST_STAGGER: Duration = Duration::from_millis(750);

/// Resolve a content-id through the official signed transport catalog.
///
/// The catalog returns encrypted `AceStreamTransport` bytes. Response signature, request
/// nonce and checksum checks precede transport decoding for each host. The embedded shared key
/// matches engine verification but does not establish server-only authenticity; see protocol note 62.
pub async fn resolve_via_catalog(content_id: &str) -> Result<StreamInfo, ResolveError> {
    resolve_via_catalog_from(crate::catalog_hosts::current().endpoints(), content_id).await
}

pub(super) async fn resolve_via_catalog_from(
    hosts: &[CatalogEndpoint],
    content_id: &str,
) -> Result<StreamInfo, ResolveError> {
    hex20(content_id)?;
    live_catalog_query(hosts, CatalogTiming::PRODUCTION, "pid", content_id, None).await
}

/// Resolve a swarm infohash using the engine's signed, padded-Base64 catalog query.
/// Authentication precedes decoding; the returned descriptor must bind the requested hash.
pub async fn resolve_infohash_via_catalog(infohash: &str) -> Result<StreamInfo, ResolveError> {
    resolve_infohash_via_catalog_from(crate::catalog_hosts::current().endpoints(), infohash).await
}

pub(super) async fn resolve_infohash_via_catalog_from(
    hosts: &[CatalogEndpoint],
    infohash: &str,
) -> Result<StreamInfo, ResolveError> {
    let requested = hex20(infohash)?;
    let value = Base64::encode_string(&requested);
    live_catalog_query(
        hosts,
        CatalogTiming::PRODUCTION,
        "infohash",
        &value,
        Some(requested),
    )
    .await
}

/// Fetch the raw (encrypted) `AceStreamTransport` bytes for `content_id` from the signed
/// catalog. The first authenticated reply wins; its descriptor is decoded by the caller.
pub async fn catalog_transport_bytes(content_id: &str) -> Result<Vec<u8>, ResolveError> {
    hex20(content_id)?;
    catalog_lookup_from(
        crate::catalog_hosts::current().endpoints(),
        CatalogTiming::PRODUCTION,
        |endpoint| fetch_catalog_host(endpoint, "pid", content_id, Ok),
    )
    .await
}

pub(super) async fn live_catalog_query(
    hosts: &[CatalogEndpoint],
    timing: CatalogTiming,
    parameter: &str,
    value: &str,
    requested: Option<[u8; 20]>,
) -> Result<StreamInfo, ResolveError> {
    catalog_lookup_from(hosts, timing, |endpoint| {
        fetch_catalog_host(endpoint, parameter, value, |transport| {
            let result = match requested {
                Some(hash) => catalog_infohash_info(&transport, hash),
                None => stream_info_from_transport(&transport),
            };
            // Retry an unusable descriptor or an identity mismatch. Other outcomes are
            // decisive, including HLS, protection errors and matching protected descriptors.
            match result {
                Err(error @ (ResolveError::Transport(_) | ResolveError::Catalog(_))) => {
                    Err(CatalogHostFailure::Rejected(error))
                }
                result => Ok(result),
            }
        })
    })
    .await?
}

/// Per-host, stagger and overall time limits for one catalog lookup.
#[derive(Clone, Copy)]
pub(super) struct CatalogTiming {
    pub(super) host: Duration,
    pub(super) stagger: Duration,
    pub(super) overall: Duration,
}

impl CatalogTiming {
    pub(super) const PRODUCTION: Self = Self {
        host: CATALOG_HOST_TIMEOUT,
        stagger: CATALOG_HOST_STAGGER,
        overall: CATALOG_LOOKUP_DEADLINE,
    };
}

/// Why one catalog host gave no acceptable result.
#[derive(Debug)]
pub(super) enum CatalogHostFailure {
    /// No usable reply: unreachable, timed out, or an HTTP reply that is not a readable `200`
    /// (a wrong status, broken framing, an oversized body). It says nothing about the id.
    Unavailable(ResolveError),
    /// The host replied and the reply was rejected: its verdict on this request.
    Rejected(ResolveError),
}

#[cfg(test)]
impl CatalogHostFailure {
    fn into_error(self) -> ResolveError {
        match self {
            Self::Unavailable(error) | Self::Rejected(error) => error,
        }
    }
}

/// Report an authenticated descriptor error first: it supersedes saved content-ID metadata
/// and ends resolution. Other rejections outrank outages, where a network failure takes
/// precedence over an unusable HTTP reply (#526).
pub(super) fn catalog_lookup_error(failures: Vec<CatalogHostFailure>) -> ResolveError {
    let mut invalid_descriptor = None;
    let mut rejected = None;
    let mut network = None;
    let mut unavailable = None;
    for failure in failures {
        match failure {
            CatalogHostFailure::Rejected(error @ ResolveError::Transport(_)) => {
                invalid_descriptor.get_or_insert(error);
            }
            CatalogHostFailure::Rejected(error) => rejected = Some(error),
            CatalogHostFailure::Unavailable(error @ ResolveError::CatalogNetwork(_)) => {
                network.get_or_insert(error);
            }
            CatalogHostFailure::Unavailable(ResolveError::Catalog(reason)) => {
                unavailable = Some(ResolveError::CatalogUnavailable(reason));
            }
            CatalogHostFailure::Unavailable(error) => unavailable = Some(error),
        }
    }
    invalid_descriptor
        .or(rejected)
        .or(network)
        .or(unavailable)
        .unwrap_or(ResolveError::CatalogNetwork("catalog request failed"))
}

pub(super) async fn catalog_lookup_from<'h, T, F, Fut>(
    hosts: &'h [CatalogEndpoint],
    timing: CatalogTiming,
    fetch: F,
) -> Result<T, ResolveError>
where
    F: Fn(&'h CatalogEndpoint) -> Fut,
    Fut: std::future::Future<Output = Result<T, CatalogHostFailure>>,
{
    let failures = match catalog_host_attempts(hosts, timing, fetch).await {
        Ok(result) => return Ok(result),
        Err(failures) => failures,
    };
    // One line per failed lookup names each host's cause. Hosts are the built-in constants or
    // validated operator configuration and causes are static strings; the requested id is
    // never logged. Hosts past the overall deadline are named as skipped.
    let mut summary = hosts
        .iter()
        .zip(&failures)
        .map(|(endpoint, failure)| format!("{endpoint}={failure:?}"))
        .collect::<Vec<_>>()
        .join(" ");
    let skipped = hosts.len() - failures.len();
    if skipped > 0 {
        summary.push_str(&format!(" ({skipped} skipped: lookup deadline)"));
    }
    crate::alog!("[catalog] lookup failed on every host: {summary}");
    Err(catalog_lookup_error(failures))
}

/// Ask the catalog hosts in order, starting each [`CatalogTiming::stagger`] after the one
/// before it, or at once when an earlier attempt fails. Earlier attempts keep running, so at
/// most one attempt per host is in flight. The first accepted result wins and drops the
/// rest. If every attempt fails, return the failures in host order, including timeouts for
/// those still in flight at the deadline. Hosts never asked are left out.
pub(super) async fn catalog_host_attempts<'h, T, F, Fut>(
    hosts: &'h [CatalogEndpoint],
    timing: CatalogTiming,
    fetch: F,
) -> Result<T, Vec<CatalogHostFailure>>
where
    F: Fn(&'h CatalogEndpoint) -> Fut,
    Fut: std::future::Future<Output = Result<T, CatalogHostFailure>>,
{
    use std::future::Future;
    use std::pin::Pin;
    use std::task::Poll;
    type Attempt<Fut> = Pin<Box<tokio::time::Timeout<Fut>>>;

    let started = tokio::time::Instant::now();
    let deadline = started + timing.overall;
    // Indexed like `hosts`: the attempt in flight, then its failure once it ends.
    let mut attempts: Vec<Option<Attempt<Fut>>> = Vec::with_capacity(hosts.len());
    let mut failures: Vec<Option<CatalogHostFailure>> = Vec::with_capacity(hosts.len());
    let mut in_flight = 0usize;
    // When the next host may start without waiting for an attempt to end.
    let mut next_start = started;
    let stagger = tokio::time::sleep_until(started);
    tokio::pin!(stagger);
    loop {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            break;
        }
        let next = attempts.len();
        if next < hosts.len() && (in_flight == 0 || now >= next_start) {
            attempts.push(Some(Box::pin(tokio::time::timeout_at(
                deadline.min(now + timing.host),
                fetch(&hosts[next]),
            ))));
            failures.push(None);
            in_flight += 1;
            next_start = now + timing.stagger;
            if next + 1 < hosts.len() {
                stagger.as_mut().reset(next_start);
            }
            continue;
        }
        if in_flight == 0 {
            break;
        }
        let more = next < hosts.len();
        let ended = std::future::poll_fn(|cx| {
            for (index, slot) in attempts.iter_mut().enumerate() {
                if let Some(attempt) = slot {
                    if let Poll::Ready(result) = attempt.as_mut().poll(cx) {
                        *slot = None;
                        return Poll::Ready(Some((index, result)));
                    }
                }
            }
            if more && stagger.as_mut().poll(cx).is_ready() {
                return Poll::Ready(None);
            }
            Poll::Pending
        })
        .await;
        let Some((index, result)) = ended else {
            continue;
        };
        in_flight -= 1;
        failures[index] = Some(match result {
            Ok(Ok(result)) => return Ok(result),
            Ok(Err(failure)) => failure,
            Err(_elapsed) => catalog_timeout(),
        });
        // A failed host frees its turn: ask the next one now rather than after the stagger.
        next_start = tokio::time::Instant::now();
    }
    // Hosts still in flight at the deadline timed out.
    Err(failures
        .into_iter()
        .map(|failure| failure.unwrap_or_else(catalog_timeout))
        .collect())
}

fn catalog_timeout() -> CatalogHostFailure {
    CatalogHostFailure::Unavailable(ResolveError::CatalogNetwork("catalog timeout"))
}

#[cfg(test)]
pub(super) async fn fetch_catalog_transport(
    host: &str,
    port: u16,
    content_id: &str,
) -> Result<Vec<u8>, ResolveError> {
    fetch_catalog_transport_query(host, port, "pid", content_id).await
}

#[cfg(test)]
pub(super) async fn fetch_catalog_transport_query(
    host: &str,
    port: u16,
    parameter: &str,
    value: &str,
) -> Result<Vec<u8>, ResolveError> {
    let endpoint = CatalogEndpoint::Ip(SocketAddr::new(host.parse().unwrap(), port));
    fetch_catalog_host(&endpoint, parameter, value, Ok)
        .await
        .map_err(CatalogHostFailure::into_error)
}

pub(super) async fn fetch_catalog_host<T>(
    endpoint: &CatalogEndpoint,
    parameter: &str,
    value: &str,
    accept: impl FnOnce(Vec<u8>) -> Result<T, CatalogHostFailure>,
) -> Result<T, CatalogHostFailure> {
    use CatalogHostFailure::{Rejected, Unavailable};
    let request_random = {
        let mut rng = rand::rng();
        rng.random_range(1..=i64::MAX as u64)
    };
    let (version_name, version_code) = crate::engine_profile::version();
    let platform = crate::engine_profile::platform_name();
    let signature = catalog_query_signature(
        CatalogClient {
            version_name,
            version_code,
            platform,
        },
        parameter,
        value,
        request_random,
    );
    // Sign raw values, then form-encode them. In particular a Base64 '+' must not
    // become a space when the server decodes the query.
    let mut url = reqwest::Url::parse("http://catalog.example.invalid/gettorrent")
        .expect("constant catalog URL");
    url.query_pairs_mut()
        .append_pair("_n", version_name)
        .append_pair("_p", platform)
        .append_pair("_r", &request_random.to_string())
        .append_pair("_v", &version_code.to_string())
        .append_pair(parameter, value)
        .append_pair("_s", &signature);
    let path = format!("{}?{}", url.path(), url.query().expect("catalog query"));
    // `host:port`, with an IPv6 literal in brackets.
    let authority = endpoint.to_string();
    let request = catalog_request_head(crate::engine_profile::identity(), &path, &authority);

    let mut stream = crate::proxy::connect_catalog(endpoint)
        .await
        .map_err(|_| Unavailable(ResolveError::CatalogNetwork("catalog connect failed")))?;
    stream
        .write_all(request.as_bytes())
        .await
        .map_err(|_| Unavailable(ResolveError::CatalogNetwork("catalog write failed")))?;

    let mut response = Vec::new();
    let mut buf = [0u8; 8192];
    loop {
        let n = stream
            .read(&mut buf)
            .await
            .map_err(|_| Unavailable(ResolveError::CatalogNetwork("catalog read failed")))?;
        if n == 0 {
            break;
        }
        if response.len() + n > CATALOG_RESPONSE_LIMIT {
            return Err(Unavailable(ResolveError::Catalog(
                "catalog response too large",
            )));
        }
        response.extend_from_slice(&buf[..n]);
    }

    drop(stream);
    let transport = {
        // HTTP framing and status say whether the host could answer, not what it answered.
        let body = http_response_body(&response).map_err(Unavailable)?;
        catalog_response_transport(&body, request_random).map_err(Rejected)?
    };
    drop(response);
    accept(transport)
}

/// The catalog lookup request head. It sends the shared User-Agent; camouflage also keeps
/// the engine's header order.
pub(super) fn catalog_request_head(
    identity: Option<&crate::engine_profile::EngineIdentity>,
    path: &str,
    authority: &str,
) -> String {
    let user_agent = crate::engine_profile::user_agent_for(identity);
    match identity {
        Some(_) => crate::engine_profile::engine_request_head(path, authority, user_agent),
        None => format!(
            "GET {path} HTTP/1.1\r\nHost: {authority}\r\nUser-Agent: {user_agent}\r\nAccept: */*\r\nConnection: close\r\n\r\n"
        ),
    }
}

pub(super) fn catalog_infohash_info(
    bytes: &[u8],
    requested: [u8; 20],
) -> Result<StreamInfo, ResolveError> {
    let info = stream_info_from_transport(bytes)?;
    if info.infohash != requested {
        return Err(ResolveError::Catalog("catalog infohash mismatch"));
    }
    Ok(info)
}

/// The client version and platform a catalog request claims and signs.
#[derive(Clone, Copy)]
struct CatalogClient<'a> {
    version_name: &'a str,
    version_code: i64,
    platform: &'a str,
}

#[cfg(test)]
const DEFAULT_CATALOG_CLIENT: CatalogClient<'static> = CatalogClient {
    version_name: "3.2.11",
    version_code: 3021100,
    platform: "linux",
};

#[cfg(test)]
pub(super) fn catalog_signature(content_id: &str, request_random: u64) -> String {
    catalog_query_signature(DEFAULT_CATALOG_CLIENT, "pid", content_id, request_random)
}

fn catalog_query_signature(
    client: CatalogClient<'_>,
    parameter: &str,
    value: &str,
    request_random: u64,
) -> String {
    let mut hasher = Sha1::new();
    let CatalogClient {
        version_name,
        version_code,
        platform,
    } = client;
    let signed = format!(
        "_n={version_name}#_p={platform}#_r={request_random}#_v={version_code}#{parameter}={value}"
    );
    hasher.update(signed.as_bytes());
    hasher.update(CATALOG_SIGNING_SECRET);
    hex::encode(hasher.finalize())
}
