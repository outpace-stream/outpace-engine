use super::catalog::{
    catalog_lookup_error, catalog_lookup_from, fetch_catalog_host, fetch_catalog_transport_query,
    live_catalog_query, resolve_infohash_via_catalog_from, resolve_via_catalog_from,
    CatalogHostFailure, CatalogTiming, CATALOG_HOST_STAGGER, CATALOG_LOOKUP_DEADLINE,
};
use super::url::transport_fetch_error;
use super::*;
use crate::catalog_hosts::CatalogEndpoint;
use base64ct::{Base64, Encoding};
use sha1::{Digest, Sha1};
use std::net::SocketAddr;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// A local catalog host. `None` accepts and never answers; `Some` answers every request.
async fn local_catalog(reply: Option<&'static [u8]>) -> (u16, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let task = tokio::spawn(async move {
        let mut held = Vec::new();
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let Some(reply) = reply else {
                held.push(socket);
                continue;
            };
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                match socket.read_u8().await {
                    Ok(byte) => request.push(byte),
                    Err(_) => break,
                }
            }
            let _ = socket.write_all(reply).await;
            let _ = socket.shutdown().await;
        }
    });
    (port, task)
}

const NOT_FOUND: &[u8] =
    b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
const BAD_XML: &[u8] =
    b"HTTP/1.1 200 OK\r\nContent-Length: 9\r\nConnection: close\r\n\r\nnot <xml>";
const ID: &str = "0123456789abcdef0123456789abcdef01234567";

pub(super) fn local(port: u16) -> CatalogEndpoint {
    CatalogEndpoint::Ip(SocketAddr::from(([127, 0, 0, 1], port)))
}

/// A per-host timeout of `host_ms`, with an overall deadline that never binds first.
pub(super) fn timing(host_ms: u64) -> CatalogTiming {
    CatalogTiming {
        host: Duration::from_millis(host_ms),
        stagger: CATALOG_HOST_STAGGER,
        overall: Duration::from_secs(60),
    }
}

async fn lookup(hosts: &[CatalogEndpoint], timing: CatalogTiming) -> Result<Vec<u8>, ResolveError> {
    catalog_lookup_from(hosts, timing, |endpoint| {
        fetch_catalog_host(endpoint, "pid", ID, Ok)
    })
    .await
}

#[tokio::test]
async fn timeouts_then_a_non_200_host_report_a_network_failure() {
    // #526: hosts that time out, then one that answers every request with a non-200
    // status. The lookup must report the unreachable catalog, not a rejection.
    let (silent_a, a) = local_catalog(None).await;
    let (silent_b, b) = local_catalog(None).await;
    let (status, c) = local_catalog(Some(NOT_FOUND)).await;
    let hosts = [local(silent_a), local(silent_b), local(status)];
    let error = lookup(&hosts, timing(150)).await.unwrap_err();
    assert_eq!(format!("{error:?}"), "Catalog(\"catalog timeout\")");
    assert_eq!(error.failure_kind(), ResolveFailureKind::Network);
    for task in [a, b, c] {
        task.abort();
    }
}

#[tokio::test]
async fn a_rejected_reply_outranks_unavailable_hosts() {
    let (silent, a) = local_catalog(None).await;
    let (rejecting, b) = local_catalog(Some(BAD_XML)).await;
    let (status, c) = local_catalog(Some(NOT_FOUND)).await;
    let hosts = [local(silent), local(rejecting), local(status)];
    let error = lookup(&hosts, timing(150)).await.unwrap_err();
    assert_eq!(format!("{error:?}"), "Catalog(\"bad catalog xml\")");
    assert_eq!(error.failure_kind(), ResolveFailureKind::RejectedMetadata);
    for task in [a, b, c] {
        task.abort();
    }
}

enum CatalogReply {
    Signed(Vec<u8>),
    Http(&'static [u8]),
}

/// Each signed reply is bound to the nonce of the actual request.
async fn reply_to_catalog_request(
    mut socket: tokio::net::TcpStream,
    reply: &CatalogReply,
) -> String {
    let mut request = Vec::new();
    let mut buf = [0; 1024];
    while !request.ends_with(b"\r\n\r\n") {
        let read = socket.read(&mut buf).await.unwrap();
        assert_ne!(read, 0, "catalog request ended before its headers");
        request.extend_from_slice(&buf[..read]);
    }
    let request = String::from_utf8(request).unwrap();
    match reply {
        CatalogReply::Signed(transport) => {
            let random = request
                .split("_r=")
                .nth(1)
                .unwrap()
                .split('&')
                .next()
                .unwrap();
            let torrent = Base64::encode_string(transport);
            let checksum = hex::encode(Sha1::digest(transport));
            let body = super::tests::signed_catalog_response(&format!(
                "<response r=\"{random}\"><torrent>{torrent}</torrent><checksum>{checksum}</checksum></response>",
            ));
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len(),
            );
            socket.write_all(response.as_bytes()).await.unwrap();
        }
        CatalogReply::Http(response) => socket.write_all(response).await.unwrap(),
    }
    socket.shutdown().await.unwrap();
    request
}

async fn one_request_catalog(
    bind: &str,
    reply: CatalogReply,
) -> std::io::Result<(SocketAddr, tokio::task::JoinHandle<String>)> {
    let listener = tokio::net::TcpListener::bind(bind).await?;
    let address = listener.local_addr()?;
    let task = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        reply_to_catalog_request(socket, &reply).await
    });
    Ok((address, task))
}

const HEALTHY_TRANSPORT: &[u8] =
    include_bytes!("../../../../tests/vectors/transport/synthetic-live-512k.bin");
const MALFORMED_TRANSPORT: &[u8] = b"malformed descriptor";
// A backup can start only after an earlier attempt is rejected.
const FAILURE_TRIGGERED: CatalogTiming = CatalogTiming {
    stagger: CATALOG_LOOKUP_DEADLINE.saturating_add(Duration::from_secs(1)),
    ..CatalogTiming::PRODUCTION
};

async fn two_catalogs(
    first: CatalogReply,
    second: CatalogReply,
) -> ([CatalogEndpoint; 2], [tokio::task::JoinHandle<String>; 2]) {
    let (first_addr, first_task) = one_request_catalog("127.0.0.1:0", first).await.unwrap();
    let (second_addr, second_task) = one_request_catalog("127.0.0.1:0", second).await.unwrap();
    (
        [
            CatalogEndpoint::Ip(first_addr),
            CatalogEndpoint::Ip(second_addr),
        ],
        [first_task, second_task],
    )
}

async fn assert_catalog_query(task: tokio::task::JoinHandle<String>, parameter: &str) {
    let request = tokio::time::timeout(Duration::from_secs(1), task)
        .await
        .expect("catalog host was contacted")
        .unwrap();
    assert!(
        request.contains(parameter),
        "catalog query used the expected parameter"
    );
}

#[tokio::test]
async fn live_content_id_skips_an_authenticated_malformed_descriptor() {
    use CatalogReply::Signed;
    let (hosts, [first, second]) = two_catalogs(
        Signed(MALFORMED_TRANSPORT.to_vec()),
        Signed(HEALTHY_TRANSPORT.to_vec()),
    )
    .await;
    let result = live_catalog_query(&hosts, FAILURE_TRIGGERED, "pid", ID, None).await;
    assert_eq!(result.map(|info| info.piece_length), Ok(524_288));
    assert_catalog_query(first, "&pid=").await;
    assert_catalog_query(second, "&pid=").await;
}

#[tokio::test]
async fn live_infohash_skips_an_authenticated_descriptor_for_another_swarm() {
    use CatalogReply::Signed;
    // A syntactically valid descriptor with protection set. Its identity must be checked
    // before any playability decision for the requested swarm.
    let other_swarm = super::tests::make_transport(
        b"d10:authmethod3:RSA7:bitratei100e12:chunk_lengthi16384e4:name9:synthetic12:piece_lengthi65536e6:pubkey3:abc7:premiumi1ee",
    );
    let other = stream_info_from_transport(&other_swarm).unwrap();
    assert_eq!(other.ensure_playable(), Err(ResolveError::ProtectedContent));
    let requested = stream_info_from_transport(HEALTHY_TRANSPORT)
        .unwrap()
        .infohash;
    assert_ne!(other.infohash, requested);
    let (hosts, [first, second]) =
        two_catalogs(Signed(other_swarm), Signed(HEALTHY_TRANSPORT.to_vec())).await;
    let value = Base64::encode_string(&requested);
    let result = live_catalog_query(
        &hosts,
        FAILURE_TRIGGERED,
        "infohash",
        &value,
        Some(requested),
    )
    .await;
    assert_eq!(result.map(|info| info.infohash), Ok(requested));
    assert_catalog_query(first, "&infohash=").await;
    assert_catalog_query(second, "&infohash=").await;
}

#[tokio::test]
async fn exhausted_live_content_id_reports_malformed_descriptor_over_catalog_rejection() {
    use CatalogReply::{Http, Signed};
    // A rejected envelope would otherwise classify the whole lookup as ordinary not-found.
    // Keep the authenticated descriptor failure so playback evicts a saved copy and stops.
    for (first, second) in [
        (Signed(MALFORMED_TRANSPORT.to_vec()), Http(BAD_XML)),
        (Http(BAD_XML), Signed(MALFORMED_TRANSPORT.to_vec())),
        (Signed(MALFORMED_TRANSPORT.to_vec()), Http(NOT_FOUND)),
    ] {
        let (hosts, tasks) = two_catalogs(first, second).await;
        let error = resolve_via_catalog_from(&hosts, ID).await.unwrap_err();
        assert!(matches!(error, ResolveError::Transport(_)), "{error:?}");
        assert!(!error.is_catalog_outage());
        for task in tasks {
            assert_catalog_query(task, "&pid=").await;
        }
    }
}

#[tokio::test]
async fn exhausted_live_infohash_preserves_mismatch_over_outage() {
    use CatalogReply::{Http, Signed};
    let requested = hex20(ID).unwrap();
    assert_ne!(
        stream_info_from_transport(HEALTHY_TRANSPORT)
            .unwrap()
            .infohash,
        requested
    );
    let (hosts, tasks) = two_catalogs(Signed(HEALTHY_TRANSPORT.to_vec()), Http(NOT_FOUND)).await;
    let error = resolve_infohash_via_catalog_from(&hosts, ID)
        .await
        .unwrap_err();
    assert_eq!(error, ResolveError::Catalog("catalog infohash mismatch"));
    assert!(!error.is_catalog_outage());
    for task in tasks {
        assert_catalog_query(task, "&infohash=").await;
    }
}

#[tokio::test]
async fn live_catalog_keeps_hls_and_protection_results_terminal() {
    use CatalogReply::Signed;
    let hls = super::tests::hls_transport();
    let invalid_hls = super::tests::make_transport(b"d4:type3:hlse");
    let invalid_protection =
        super::tests::make_transport(b"d12:chunk_lengthi16384e12:piece_lengthi65536e7:premiumi2ee");
    let protected = super::tests::make_transport(
        b"d10:authmethod3:RSA7:bitratei100e12:chunk_lengthi16384e4:name9:synthetic12:piece_lengthi65536e6:pubkey3:abc7:premiumi1ee",
    );
    let responses = [
        (hls, None),
        (
            invalid_hls,
            Some(ResolveError::Hls("missing or invalid HLS manifest_url")),
        ),
        (invalid_protection, Some(ResolveError::InvalidProtection)),
        (protected, Some(ResolveError::ProtectedContent)),
    ];
    for (transport, expected) in responses {
        let (first_addr, first) = one_request_catalog("127.0.0.1:0", Signed(transport))
            .await
            .unwrap();
        let backup = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let hosts = [
            CatalogEndpoint::Ip(first_addr),
            CatalogEndpoint::Ip(backup.local_addr().unwrap()),
        ];
        let error = live_catalog_query(&hosts, FAILURE_TRIGGERED, "pid", ID, None)
            .await
            .and_then(|info| info.ensure_playable())
            .unwrap_err();
        if let Some(expected) = expected {
            assert_eq!(error, expected);
        } else {
            assert!(matches!(error, ResolveError::HlsOrigin(_)), "{error:?}");
        }
        assert_catalog_query(first, "&pid=").await;
        assert!(
            tokio::time::timeout(Duration::from_millis(20), backup.accept())
                .await
                .is_err(),
            "a terminal first reply must not contact the backup"
        );
    }
}

#[tokio::test]
#[ignore = "bounded release-mode benchmark with signed loopback catalog replies"]
async fn healthy_catalog_lookup_measurement() {
    const WARMUP: usize = 256;
    const SAMPLES: usize = 4096;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let healthy = CatalogEndpoint::Ip(listener.local_addr().unwrap());
    let backups = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backup = CatalogEndpoint::Ip(backups.local_addr().unwrap());
    let hosts = [healthy, backup.clone(), backup.clone(), backup];
    let server = tokio::spawn(async move {
        let reply = CatalogReply::Signed(HEALTHY_TRANSPORT.to_vec());
        for _ in 0..2 * (SAMPLES + WARMUP) {
            let (socket, _) = listener.accept().await.unwrap();
            reply_to_catalog_request(socket, &reply).await;
        }
    });
    let infohash = stream_info_from_transport(HEALTHY_TRANSPORT)
        .unwrap()
        .infohash;
    let hash = hex::encode(infohash);
    for by_hash in [false, true] {
        let mut timings = Vec::with_capacity(SAMPLES);
        for index in 0..WARMUP + SAMPLES {
            let started = std::time::Instant::now();
            let info = if by_hash {
                resolve_infohash_via_catalog_from(&hosts, &hash).await
            } else {
                resolve_via_catalog_from(&hosts, ID).await
            }
            .unwrap();
            let elapsed = started.elapsed();
            assert_eq!(info.infohash, infohash);
            if index >= WARMUP {
                timings.push(elapsed);
            }
        }
        let mean = timings.iter().sum::<Duration>() / SAMPLES as u32;
        timings.sort_unstable();
        let label = if by_hash { "infohash" } else { "content-id" };
        println!(
            "{label}: {SAMPLES} lookups, mean {mean:?}, p50 {:?}, p95 {:?}",
            timings[SAMPLES / 2],
            timings[SAMPLES * 95 / 100]
        );
    }
    server.await.unwrap();
}

#[tokio::test]
async fn lookup_fails_over_in_order_to_a_signed_reply() {
    // #575: an unreachable host, then one whose reply is rejected, then a valid one. A
    // rejection is about that host's reply, so the lookup still tries the next host.
    let closed = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let closed_port = closed.local_addr().unwrap().port();
    drop(closed);
    let (rejecting, rejecting_task) = local_catalog(Some(BAD_XML)).await;
    let (valid, valid_task) =
        one_request_catalog("127.0.0.1:0", CatalogReply::Signed(b"abc".to_vec()))
            .await
            .unwrap();
    let hosts = [
        local(closed_port),
        local(rejecting),
        CatalogEndpoint::Ip(valid),
    ];
    let transport = lookup(&hosts, timing(1000)).await.unwrap();
    assert_eq!(transport, b"abc");
    let request = valid_task.await.unwrap();
    assert!(
        request.contains(&format!("\r\nHost: {valid}\r\n")),
        "{request}"
    );
    rejecting_task.abort();
}

#[tokio::test]
async fn ipv6_endpoints_send_a_bracketed_host_authority() {
    let Ok((address, task)) =
        one_request_catalog("[::1]:0", CatalogReply::Signed(b"abc".to_vec())).await
    else {
        eprintln!("skipping ipv6_endpoints_send_a_bracketed_host_authority: no IPv6 loopback");
        return;
    };
    let hosts = [CatalogEndpoint::Ip(address)];
    let transport = lookup(&hosts, timing(1000)).await.unwrap();
    assert_eq!(transport, b"abc");
    let request = task.await.unwrap();
    let expected = format!("\r\nHost: [::1]:{}\r\n", address.port());
    assert!(request.contains(&expected), "{request}");
}

#[tokio::test]
async fn the_overall_deadline_skips_the_remaining_hosts() {
    // The first silent host takes its full per-host timeout, the second only what remains
    // of the overall deadline, and the third is never dialed.
    let (silent_a, a) = local_catalog(None).await;
    let (silent_b, b) = local_catalog(None).await;
    let untried = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hosts = [
        local(silent_a),
        local(silent_b),
        local(untried.local_addr().unwrap().port()),
    ];
    let timing = CatalogTiming {
        host: Duration::from_millis(150),
        stagger: CATALOG_HOST_STAGGER,
        overall: Duration::from_millis(200),
    };
    let started = tokio::time::Instant::now();
    let error = lookup(&hosts, timing).await.unwrap_err();
    assert!(started.elapsed() < Duration::from_secs(2));
    assert_eq!(format!("{error:?}"), "Catalog(\"catalog timeout\")");
    assert_eq!(error.failure_kind(), ResolveFailureKind::Network);
    // A dial would have completed in the kernel backlog even without an accept.
    let dialed = tokio::time::timeout(Duration::from_millis(50), untried.accept()).await;
    assert!(dialed.is_err(), "the host past the deadline was dialed");
    for task in [a, b] {
        task.abort();
    }
}

#[test]
fn lookup_error_precedence_is_rejected_then_network_then_unavailable() {
    use CatalogHostFailure::{Rejected, Unavailable};
    let status = || Unavailable(ResolveError::Catalog("catalog http status"));
    let timeout = || Unavailable(ResolveError::CatalogNetwork("catalog timeout"));
    let connect = || Unavailable(ResolveError::CatalogNetwork("catalog connect failed"));
    let rejected = || Rejected(ResolveError::Catalog("bad catalog xml"));
    let debug = |failures| format!("{:?}", catalog_lookup_error(failures));
    assert_eq!(
        debug(vec![timeout(), timeout(), timeout(), status()]),
        "Catalog(\"catalog timeout\")"
    );
    assert_eq!(
        debug(vec![connect(), timeout()]),
        "Catalog(\"catalog connect failed\")"
    );
    assert_eq!(
        debug(vec![status(), rejected(), timeout()]),
        "Catalog(\"bad catalog xml\")"
    );
    assert_eq!(
        catalog_lookup_error(vec![status(), status()]).failure_kind(),
        ResolveFailureKind::RejectedMetadata
    );
    assert_eq!(
        catalog_lookup_error(Vec::new()).failure_kind(),
        ResolveFailureKind::Network
    );
    // Outages (#562): no host said anything about the id. A rejection is never one.
    let unusable = catalog_lookup_error(vec![status(), status()]);
    assert_eq!(format!("{unusable:?}"), "Catalog(\"catalog http status\")");
    assert!(unusable.is_catalog_outage());
    assert!(catalog_lookup_error(vec![timeout(), status()]).is_catalog_outage());
    assert!(!catalog_lookup_error(vec![status(), rejected()]).is_catalog_outage());
}
#[tokio::test]
async fn catalog_connect_failure_retains_network_cause_before_formatting() {
    let error = tokio::time::timeout(
        Duration::from_secs(1),
        fetch_catalog_transport_query(
            "127.0.0.1",
            0,
            "pid",
            "0123456789abcdef0123456789abcdef01234567",
        ),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(format!("{error:?}"), "Catalog(\"catalog connect failed\")");
    assert_eq!(error.failure_kind(), ResolveFailureKind::Network);
}

#[test]
fn fetch_failure_causes_survive_identical_legacy_diagnostics() {
    let rejected = transport_fetch_error(FetchError::RedirectRejected);
    let unavailable = transport_fetch_error(FetchError::HttpStatus);
    assert_eq!(format!("{rejected:?}"), "Url(\"http status\")");
    assert_eq!(format!("{unavailable:?}"), "Url(\"http status\")");
    assert_eq!(rejected.failure_kind(), ResolveFailureKind::SafetyRefusal);
    assert_eq!(unavailable.failure_kind(), ResolveFailureKind::Network);
}

#[test]
fn guarded_fetch_causes_are_classified_without_message_matching() {
    for (error, expected) in [
        (FetchError::BadUrl, ResolveFailureKind::InvalidSelector),
        (
            FetchError::AddressBlocked,
            ResolveFailureKind::SafetyRefusal,
        ),
        (FetchError::ConnectTimeout, ResolveFailureKind::Network),
        (FetchError::BodyFailed, ResolveFailureKind::Network),
        (
            FetchError::BodyFrameTooLarge,
            ResolveFailureKind::RejectedMetadata,
        ),
        (FetchError::Cancelled, ResolveFailureKind::Cancelled),
    ] {
        assert_eq!(transport_fetch_error(error).failure_kind(), expected);
    }
    assert_eq!(
        ResolveError::ProtectedContent.failure_kind(),
        ResolveFailureKind::ProtectedContent
    );
    assert_eq!(
        ResolveError::InvalidProtection.failure_kind(),
        ResolveFailureKind::InvalidProtection
    );
}
