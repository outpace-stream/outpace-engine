//! AceStream's use of the outbound proxy ([`net::proxy`]): peer sessions, the signed catalog's
//! endpoints and UDP tracker announces. Each takes its original direct path while no proxy is
//! active, and never falls back to it while one is.

use crate::catalog_hosts::CatalogEndpoint;
use acestream_peer::session::PeerSession;
use acestream_tracker::codec::{
    build_announce_request, build_connect_request, parse_announce_response, parse_connect_response,
    AnnounceEvent, TransferState,
};
use net::proxy::{active_proxy, InstalledProxy, ProxyEndpoint, HANDSHAKE_TIMEOUT};
use net::resolver::Resolver;
use net::socks5::{self, Socks5Error, TargetAddr};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4};
use std::time::Duration;
use tokio::net::{TcpStream, UdpSocket};

/// Ceiling for one proxied UDP tracker exchange, matching the direct client's receive timeout.
const UDP_EXCHANGE_TIMEOUT: Duration = Duration::from_secs(8);
/// Datagrams from unexpected sources tolerated per reply before giving up.
const MAX_STRAY_DATAGRAMS: usize = 8;

async fn connect_proxied_peer(
    proxy: &InstalledProxy,
    endpoint: SocketAddrV4,
) -> acestream_peer::Result<PeerSession<TcpStream>> {
    // Boxed so the direct path's future stays the size it was before the proxy existed.
    let stream = Box::pin(proxy.connect(
        TargetAddr::Ip(SocketAddr::V4(endpoint)),
        acestream_peer::session::DEFAULT_PEER_TIMEOUT,
    ))
    .await
    .map_err(|error| acestream_peer::PeerError::Io(error.into()))?;
    let _ = stream.set_nodelay(true);
    Ok(PeerSession::new(stream))
}

/// Dial a peer: directly (the unchanged `acestream_peer` path) or through the active proxy. A
/// proxied stream is a plain `TcpStream` after the handshake, so the session is identical.
pub async fn connect_peer(
    endpoint: SocketAddrV4,
) -> acestream_peer::Result<PeerSession<TcpStream>> {
    let Some(proxy) = active_proxy() else {
        return acestream_peer::session::connect(&endpoint.to_string()).await;
    };
    connect_proxied_peer(proxy, endpoint).await
}

/// Dial a catalog endpoint for one `/gettorrent` request. A literal address is dialed as is,
/// with no resolver work. Through the proxy a host name is resolved remotely; directly it goes
/// through the bounded discovery resolver. The caller's per-host timeout bounds all of it.
pub(crate) async fn connect_catalog(endpoint: &CatalogEndpoint) -> std::io::Result<TcpStream> {
    let Some(proxy) = active_proxy() else {
        return match endpoint {
            CatalogEndpoint::Ip(address) => TcpStream::connect(*address).await,
            CatalogEndpoint::Name { .. } => {
                connect_resolved(&Resolver::global(), &endpoint.to_string()).await
            }
        };
    };
    Ok(Box::pin(proxy.connect(catalog_target(endpoint), HANDSHAKE_TIMEOUT)).await?)
}

/// The SOCKS5 `CONNECT` target for a catalog endpoint: names stay names for the proxy.
fn catalog_target(endpoint: &CatalogEndpoint) -> TargetAddr<'_> {
    match endpoint {
        CatalogEndpoint::Ip(address) => TargetAddr::Ip(*address),
        CatalogEndpoint::Name { host, port } => TargetAddr::Domain(host, *port),
    }
}

/// Resolve `host:port` with the bounded resolver and dial its addresses in order.
async fn connect_resolved(resolver: &Resolver, authority: &str) -> std::io::Result<TcpStream> {
    let mut last = std::io::Error::new(std::io::ErrorKind::NotFound, "no catalog address");
    for address in resolver.lookup(authority).await? {
        match TcpStream::connect(address).await {
            Ok(stream) => return Ok(stream),
            Err(error) => last = error,
        }
    }
    Err(last)
}

/// Announce to a UDP tracker through the active proxy's UDP relay, advertising port 0.
/// Returns `None` when no proxy is active (the caller announces directly). After the proxy
/// refuses `UDP ASSOCIATE` once, every later call returns an empty list without traffic.
pub(crate) async fn tracker_announce(
    tracker: SocketAddrV4,
    infohash: &[u8; 20],
    peer_id: &[u8; 20],
    num_want: i32,
    transfer: TransferState,
    event: AnnounceEvent,
) -> Option<Vec<SocketAddrV4>> {
    let proxy = active_proxy()?;
    if proxy.udp_unsupported() {
        return Some(Vec::new());
    }
    // Boxed: the relay future holds a 4 KiB receive buffer that the direct path must not carry.
    let result = Box::pin(relay_announce(
        proxy.endpoint(),
        tracker,
        infohash,
        peer_id,
        num_want,
        transfer,
        event,
    ))
    .await;
    match result {
        Ok(peers) => Some(peers),
        Err(RelayError::Socks(error)) => {
            proxy.note_udp_relay_error(&error);
            Some(Vec::new())
        }
        Err(RelayError::Tracker) => Some(Vec::new()),
    }
}

#[derive(Debug)]
enum RelayError {
    Socks(Socks5Error),
    Tracker,
}

impl From<Socks5Error> for RelayError {
    fn from(error: Socks5Error) -> Self {
        Self::Socks(error)
    }
}

/// One BEP-15 connect + announce through a fresh SOCKS5 UDP association.
async fn relay_announce(
    proxy: &ProxyEndpoint,
    tracker: SocketAddrV4,
    infohash: &[u8; 20],
    peer_id: &[u8; 20],
    num_want: i32,
    transfer: TransferState,
    event: AnnounceEvent,
) -> Result<Vec<SocketAddrV4>, RelayError> {
    // The association lives as long as this control connection.
    let (_control, relay) = proxy.udp_associate().await?;
    tokio::time::timeout(UDP_EXCHANGE_TIMEOUT, async {
        let bind = match relay {
            SocketAddr::V4(_) => SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0),
            SocketAddr::V6(_) => SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 0),
        };
        let sock = UdpSocket::bind(bind)
            .await
            .map_err(|_| RelayError::Tracker)?;
        sock.connect(relay).await.map_err(|_| RelayError::Tracker)?;
        let target = TargetAddr::Ip(SocketAddr::V4(tracker));
        let mut out = Vec::with_capacity(10 + 98);
        let mut buf = [0u8; 4096];

        let ctxid: u32 = rand::random();
        socks5::encode_udp_datagram(target, &build_connect_request(ctxid), &mut out)?;
        sock.send(&out).await.map_err(|_| RelayError::Tracker)?;
        let reply = recv_from_tracker(&sock, tracker, &mut buf).await?;
        let connection_id =
            parse_connect_response(reply, ctxid).map_err(|_| RelayError::Tracker)?;

        let atxid: u32 = rand::random();
        let request = build_announce_request(
            connection_id,
            atxid,
            infohash,
            peer_id,
            0,
            num_want,
            &transfer,
            event,
        );
        out.clear();
        socks5::encode_udp_datagram(target, &request, &mut out)?;
        sock.send(&out).await.map_err(|_| RelayError::Tracker)?;
        let reply = recv_from_tracker(&sock, tracker, &mut buf).await?;
        let (_interval, peers) =
            parse_announce_response(reply, atxid).map_err(|_| RelayError::Tracker)?;
        Ok(peers)
    })
    .await
    .map_err(|_| RelayError::Tracker)?
}

async fn recv_from_tracker<'a>(
    sock: &UdpSocket,
    tracker: SocketAddrV4,
    buf: &'a mut [u8; 4096],
) -> Result<&'a [u8], RelayError> {
    for _ in 0..MAX_STRAY_DATAGRAMS {
        let n = sock.recv(buf).await.map_err(|_| RelayError::Tracker)?;
        // Fragments, malformed headers and other sources are dropped as strays.
        let start = match socks5::decode_udp_datagram(&buf[..n]) {
            Ok((source, payload)) if source == SocketAddr::V4(tracker) => n - payload.len(),
            _ => continue,
        };
        return Ok(&buf[start..n]);
    }
    Err(RelayError::Tracker)
}

#[cfg(test)]
mod tests {
    use super::*;
    use acestream_tracker::codec::{build_announce_response, build_connect_response};
    use net::socks5::test_support::{serve_one, FakeProxy};
    use std::sync::Arc;
    use tokio::net::TcpListener;

    #[test]
    fn catalog_targets_keep_names_for_proxy_side_resolution() {
        let hosts = crate::catalog_hosts::CatalogHosts::parse(
            "catalog.example.net:80,192.0.2.10,[2001:db8::10]:8082",
        )
        .unwrap();
        let targets: Vec<_> = hosts.endpoints().iter().map(catalog_target).collect();
        assert_eq!(
            targets,
            [
                TargetAddr::Domain("catalog.example.net", 80),
                TargetAddr::Ip("192.0.2.10:8081".parse().unwrap()),
                TargetAddr::Ip("[2001:db8::10]:8082".parse().unwrap()),
            ]
        );
    }

    #[tokio::test]
    async fn catalog_names_resolve_through_the_bounded_resolver_in_address_order() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let open = listener.local_addr().unwrap();
        // A closed loopback port first: the dial falls through to the next address.
        let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closed_addr = closed.local_addr().unwrap();
        drop(closed);
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let record = seen.clone();
        let resolver = Resolver::controlled(move |host| {
            record.lock().unwrap().push(host.to_owned());
            Ok(vec![closed_addr, open])
        });
        let accept = tokio::spawn(async move { listener.accept().await.unwrap().1 });
        let stream = connect_resolved(&resolver, "catalog.test:8081")
            .await
            .unwrap();
        assert_eq!(stream.peer_addr().unwrap(), open);
        accept.await.unwrap();
        assert_eq!(*seen.lock().unwrap(), ["catalog.test:8081"]);

        let failing = Resolver::controlled(|_| {
            Err(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "nxdomain",
            ))
        });
        assert!(connect_resolved(&failing, "missing.test:8081")
            .await
            .is_err());
        let empty = Resolver::controlled(|_| Ok(Vec::new()));
        assert!(connect_resolved(&empty, "empty.test:8081").await.is_err());
        for resolver in [resolver, failing, empty] {
            resolver.finish_controlled().await;
        }
    }

    const PLACEHOLDER: [u8; 20] = [
        0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd,
        0xef, 0x01, 0x23, 0x45, 0x67,
    ];

    #[tokio::test]
    async fn udp_tracker_announce_round_trips_through_a_fake_relay() {
        // Relay socket stands in for both the proxy's UDP relay and the tracker behind it.
        let relay = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let relay_addr = relay.local_addr().unwrap();
        let tracker: SocketAddrV4 = "198.51.100.7:6969".parse().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_port = listener.local_addr().unwrap().port();
        tokio::spawn(serve_one(
            listener,
            FakeProxy {
                require_auth: true,
                reply: 0,
                relay: Some(relay_addr),
            },
        ));
        let peers: Vec<SocketAddrV4> = vec!["203.0.113.1:8621".parse().unwrap()];
        let served = peers.clone();
        let relay_task = tokio::spawn(async move {
            let mut buf = [0u8; 2048];
            let wrap = |payload: &[u8]| {
                let mut out = Vec::new();
                socks5::encode_udp_datagram(
                    TargetAddr::Ip(SocketAddr::V4(tracker)),
                    payload,
                    &mut out,
                )
                .unwrap();
                out
            };
            // Connect step: a stray datagram from another source must be ignored.
            let (n, client) = relay.recv_from(&mut buf).await.unwrap();
            let (dest, payload) = socks5::decode_udp_datagram(&buf[..n]).unwrap();
            assert_eq!(dest, SocketAddr::V4(tracker));
            let txid = u32::from_be_bytes(payload[12..16].try_into().unwrap());
            let mut stray = Vec::new();
            socks5::encode_udp_datagram(
                TargetAddr::Ip("192.0.2.1:1".parse().unwrap()),
                &build_connect_response(txid, 1),
                &mut stray,
            )
            .unwrap();
            relay.send_to(&stray, client).await.unwrap();
            relay
                .send_to(&wrap(&build_connect_response(txid, 42)), client)
                .await
                .unwrap();
            // Announce step: port must be 0 because the proxy cannot carry inbound peers.
            let (n, client) = relay.recv_from(&mut buf).await.unwrap();
            let (_, payload) = socks5::decode_udp_datagram(&buf[..n]).unwrap();
            let request = acestream_tracker::codec::parse_announce_request(payload).unwrap();
            assert_eq!(request.connection_id, 42);
            assert_eq!(request.port, 0);
            assert_eq!(request.infohash, PLACEHOLDER);
            relay
                .send_to(
                    &wrap(&build_announce_response(request.txid, 60, 0, 1, &served)),
                    client,
                )
                .await
                .unwrap();
        });
        let endpoint =
            ProxyEndpoint::parse(&format!("socks5://user:secret-pass@127.0.0.1:{proxy_port}"))
                .unwrap();
        let got = relay_announce(
            &endpoint,
            tracker,
            &PLACEHOLDER,
            &[7u8; 20],
            50,
            TransferState {
                downloaded: 0,
                left: 0,
                uploaded: 0,
            },
            AnnounceEvent::Started,
        )
        .await
        .unwrap();
        assert_eq!(got, peers);
        relay_task.await.unwrap();
    }

    #[tokio::test]
    async fn udp_associate_refusal_is_reported_as_command_not_supported() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(serve_one(
            listener,
            FakeProxy {
                require_auth: false,
                reply: socks5::REPLY_COMMAND_NOT_SUPPORTED,
                relay: None,
            },
        ));
        let endpoint = ProxyEndpoint::parse(&format!("socks5://127.0.0.1:{port}")).unwrap();
        let error = relay_announce(
            &endpoint,
            "198.51.100.7:6969".parse().unwrap(),
            &PLACEHOLDER,
            &[7u8; 20],
            50,
            TransferState {
                downloaded: 0,
                left: 0,
                uploaded: 0,
            },
            AnnounceEvent::Started,
        )
        .await
        .unwrap_err();
        assert!(matches!(
            error,
            RelayError::Socks(Socks5Error::Reply(socks5::REPLY_COMMAND_NOT_SUPPORTED))
        ));
    }

    #[tokio::test]
    async fn connect_peer_through_socks5_enables_tcp_nodelay() {
        let target = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target_addr = match target.local_addr().unwrap() {
            SocketAddr::V4(v4) => v4,
            SocketAddr::V6(_) => unreachable!(),
        };
        let accept_target = tokio::spawn(async move {
            let (socket, _) = target.accept().await.unwrap();
            socket
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(serve_one(
            listener,
            FakeProxy {
                require_auth: false,
                reply: 0,
                relay: None,
            },
        ));
        let installed = InstalledProxy::detached(
            ProxyEndpoint::parse(&format!("socks5://127.0.0.1:{port}")).unwrap(),
        );
        let session = connect_proxied_peer(&installed, target_addr).await.unwrap();
        assert_eq!(session.get_ref().nodelay().ok(), Some(true));
        drop(session);
        drop(accept_target.await.unwrap());
    }
}
