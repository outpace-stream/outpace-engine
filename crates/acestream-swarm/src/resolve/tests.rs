use super::catalog::{
    catalog_infohash_info, catalog_request_head, catalog_signature, fetch_catalog_transport,
    fetch_catalog_transport_query,
};
use super::descriptor::validate_hls_manifest_url;
use super::peer::checked_metadata_size;
use super::response::catalog_response_transport;
use super::url::{fetch_transport_from, resolve_safe_addr};
use super::*;
use crate::types::{StreamInfo, StreamMetadata, VodFile};
use acestream_wire::transport::decode_transport;
use base64ct::{Base64, Encoding};
use cbc::cipher::{block_padding::Pkcs7, BlockModeEncrypt, KeyIvInit};
use net::http_fetch::{is_private_or_loopback, is_safe_ip};
use sha1::{Digest, Sha1};
use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[test]
fn catalog_request_head_sends_the_shared_user_agent() {
    use crate::engine_profile::{default_user_agent, EngineIdentity, Platform};
    let plain = catalog_request_head(None, "/gettorrent?id=x", "203.0.113.1:80");
    assert!(plain.starts_with("GET /gettorrent?id=x HTTP/1.1\r\nHost: 203.0.113.1:80\r\n"));
    assert!(
        plain.contains(&format!("\r\nUser-Agent: {}\r\n", net::user_agent::OUTPACE)),
        "{plain}"
    );
    let identity = EngineIdentity::new(
        ("3.2.11".into(), 3_021_100),
        Platform::Linux,
        [0; 20],
        [0; 20],
        default_user_agent(Platform::Linux, "3.2.11"),
    );
    let camouflaged = catalog_request_head(Some(&identity), "/gettorrent?id=x", "203.0.113.1:80");
    assert!(
        camouflaged.contains(&format!("\r\nUser-Agent: {}\r\n", identity.user_agent)),
        "{camouflaged}"
    );
}

fn vod_transport(pieces_bytes: usize, length: Option<i64>, multifile: bool) -> Vec<u8> {
    use acestream_wire::bencode::Bencode;
    use std::collections::BTreeMap;
    let mut d = BTreeMap::new();
    d.insert(b"name".to_vec(), Bencode::Bytes(b"movie".to_vec()));
    // Fields the infohash formula requires (name/authmethod/pubkey/piece_length/
    // chunk_length/bitrate — see infohash_of_descriptor).
    d.insert(b"authmethod".to_vec(), Bencode::Bytes(b"None".to_vec()));
    d.insert(b"pubkey".to_vec(), Bencode::Bytes(vec![]));
    d.insert(b"bitrate".to_vec(), Bencode::Int(100000));
    d.insert(b"piece_length".to_vec(), Bencode::Int(131072));
    d.insert(b"chunk_length".to_vec(), Bencode::Int(16384));
    if let Some(len) = length {
        d.insert(b"length".to_vec(), Bencode::Int(len));
    }
    if pieces_bytes > 0 {
        d.insert(b"pieces".to_vec(), Bencode::Bytes(vec![7u8; pieces_bytes]));
    }
    if multifile {
        d.insert(b"files".to_vec(), Bencode::List(vec![]));
    }
    acestream_wire::transport::encode_transport(&Bencode::Dict(d))
}

fn vod_transport_with_provider_selectors() -> Vec<u8> {
    use acestream_wire::bencode::Bencode;

    let transport = vod_transport(60, Some(300000), false);
    let mut descriptor = acestream_wire::transport::decode_transport(&transport)
        .expect("existing synthetic VOD fixture decodes")
        .raw;
    let Bencode::Dict(fields) = &mut descriptor else {
        unreachable!("decoded transport descriptor is a dictionary");
    };
    fields.insert(
        b"provider_key".to_vec(),
        Bencode::Bytes(b"synthetic-provider-key".to_vec()),
    );
    fields.insert(
        b"provider_sid".to_vec(),
        Bencode::Bytes(b"synthetic-provider-session".to_vec()),
    );
    acestream_wire::transport::encode_transport(&descriptor)
}

fn independent_six_field_hash(descriptor: &acestream_wire::bencode::Bencode) -> [u8; 20] {
    use acestream_wire::bencode::Bencode;

    let pairs: Vec<Bencode> = [
        b"name".as_slice(),
        b"authmethod".as_slice(),
        b"pubkey".as_slice(),
        b"piece_length".as_slice(),
        b"chunk_length".as_slice(),
        b"bitrate".as_slice(),
    ]
    .iter()
    .map(|key| {
        Bencode::List(vec![
            Bencode::Bytes(key.to_vec()),
            descriptor
                .get(key)
                .expect("synthetic VOD has each legacy field")
                .clone(),
        ])
    })
    .collect();
    Sha1::digest(Bencode::List(pairs).encode()).into()
}

fn synthetic_live_transport_with_provider_selectors() -> (Vec<u8>, acestream_wire::bencode::Bencode)
{
    use acestream_wire::bencode::Bencode;

    let original = include_bytes!("../../../../tests/vectors/transport/synthetic-live-512k.bin");
    let mut descriptor = acestream_wire::transport::decode_transport(original)
        .expect("accepted synthetic live fixture decodes")
        .raw;
    let Bencode::Dict(fields) = &mut descriptor else {
        unreachable!("decoded transport descriptor is a dictionary");
    };
    fields.insert(
        b"provider_key".to_vec(),
        Bencode::Bytes(b"synthetic-provider-key".to_vec()),
    );
    fields.insert(
        b"provider_sid".to_vec(),
        Bencode::Bytes(b"synthetic-provider-session".to_vec()),
    );
    let wrapped = acestream_wire::transport::encode_transport(&descriptor);
    (wrapped, descriptor)
}

fn independent_live_selector_hash(descriptor: &acestream_wire::bencode::Bencode) -> [u8; 20] {
    use acestream_wire::bencode::Bencode;

    let pairs: Vec<Bencode> = [
        b"name".as_slice(),
        b"authmethod".as_slice(),
        b"pubkey".as_slice(),
        b"piece_length".as_slice(),
        b"chunk_length".as_slice(),
        b"bitrate".as_slice(),
        b"premium".as_slice(),
        b"commerce".as_slice(),
        b"provider_key".as_slice(),
        b"provider_sid".as_slice(),
        b"access".as_slice(),
        b"sharing".as_slice(),
        b"private".as_slice(),
        b"tns".as_slice(),
        b"license".as_slice(),
    ]
    .iter()
    .filter_map(|key| {
        descriptor
            .get(key)
            .map(|value| Bencode::List(vec![Bencode::Bytes(key.to_vec()), value.clone()]))
    })
    .collect();
    Sha1::digest(Bencode::List(pairs).encode()).into()
}

#[test]
fn vod_info_from_single_file_transport() {
    let tf = vod_transport(60, Some(300000), false); // 3 pieces, single-file
    let info = vod_info_from_transport(&tf).unwrap();
    assert_eq!(info.piece_hashes.len(), 3);
    assert_eq!(info.total_length, 300000);
    assert_eq!(info.piece_size(2), 300000 - 2 * 131072);
}

#[test]
fn wrapped_vod_resolution_keeps_legacy_hash_with_provider_selectors() {
    let transport = vod_transport_with_provider_selectors();
    let decoded = acestream_wire::transport::decode_transport(&transport).unwrap();
    assert!(
        !decoded.is_live,
        "synthetic descriptor must take the VOD path"
    );
    assert_eq!(
        decoded.pieces.len(),
        3,
        "synthetic VOD has valid piece hashes"
    );

    let expected = independent_six_field_hash(&decoded.raw);
    assert_eq!(
        vod_info_from_transport(&transport).unwrap().infohash,
        expected,
        "VOD resolver must preserve the legacy six-field identity"
    );
}

#[test]
fn live_stream_info_matches_raw_and_wrapped_fifteen_field_identity() {
    let (transport, descriptor) = synthetic_live_transport_with_provider_selectors();
    let decoded = acestream_wire::transport::decode_transport(&transport).unwrap();
    assert!(
        decoded.is_live,
        "synthetic descriptor must take the live path"
    );

    let expected = independent_live_selector_hash(&descriptor);
    assert_eq!(
        acestream_wire::infohash::infohash_of_descriptor(&decoded.raw).unwrap(),
        expected,
        "raw live descriptor uses the extended selector"
    );
    assert_eq!(
        acestream_wire::infohash::try_infohash_of_transport(&transport).unwrap(),
        expected,
        "wrapped live wire entrypoint uses the extended selector"
    );
    assert_eq!(
        stream_info_from_transport(&transport).unwrap().infohash,
        expected,
        "StreamInfo uses the same decoded live identity"
    );
}

#[test]
fn stream_info_accepts_optional_bearing_wrapped_vod_with_legacy_identity() {
    let transport = vod_transport_with_provider_selectors();
    let decoded = acestream_wire::transport::decode_transport(&transport).unwrap();
    assert!(
        !decoded.is_live,
        "synthetic descriptor must classify as VOD"
    );
    let expected = independent_six_field_hash(&decoded.raw);

    let info = stream_info_from_transport(&transport)
        .expect("StreamInfo path continues to accept the legacy wrapped VOD descriptor");
    assert_eq!(info.infohash, expected);
    assert_eq!(info.piece_length, decoded.piece_length);
    assert_eq!(info.chunk_length, decoded.chunk_length);
}

#[test]
fn optional_bearing_live_stream_info_keeps_geometry_key_and_index_binding() {
    let (base_transport, pubkey) = synthetic_512k_transport();
    let mut descriptor = acestream_wire::transport::decode_transport(&base_transport)
        .expect("synthetic 512 KiB live fixture decodes")
        .raw;
    let acestream_wire::bencode::Bencode::Dict(fields) = &mut descriptor else {
        unreachable!("decoded transport descriptor is a dictionary");
    };
    fields.insert(
        b"provider_key".to_vec(),
        acestream_wire::bencode::Bencode::Bytes(b"synthetic-provider-key".to_vec()),
    );
    fields.insert(
        b"provider_sid".to_vec(),
        acestream_wire::bencode::Bencode::Bytes(b"synthetic-provider-session".to_vec()),
    );
    let transport = acestream_wire::transport::encode_transport(&descriptor);
    let decoded = acestream_wire::transport::decode_transport(&transport).unwrap();
    assert!(
        decoded.is_live,
        "synthetic descriptor must classify as live"
    );

    let expected = independent_live_selector_hash(&descriptor);
    let previous_six_field = independent_six_field_hash(&descriptor);
    assert_ne!(expected, previous_six_field);

    let info = stream_info_from_transport(&transport).unwrap();
    assert_eq!(info.infohash, expected);
    assert_eq!(info.piece_length, 524_288);
    assert_eq!(info.chunk_length, 16_384);
    assert_eq!(info.chunks_per_piece(), 32);
    assert_eq!(info.sig_len, 96);
    assert_eq!(info.source_pubkey, pubkey);

    let index = InfohashIndex::new(2);
    index.put(info.clone());
    assert_eq!(index.get(&expected), Some(info));
    assert!(index.get(&previous_six_field).is_none());
}

#[test]
fn vod_info_rejects_live_transport() {
    let tf = vod_transport(0, None, false); // no pieces => live
    assert!(matches!(
        vod_info_from_transport(&tf),
        Err(ResolveError::Transport(_))
    ));
}

#[test]
fn vod_info_rejects_multifile() {
    let tf = vod_transport(20, Some(1000), true);
    assert!(matches!(
        vod_info_from_transport(&tf),
        Err(ResolveError::Transport(_))
    ));
}

fn multi_file_metainfo() -> Vec<u8> {
    use acestream_wire::bencode::Bencode;
    use std::collections::BTreeMap;
    let file = |length: i64, name: &[u8], attr: Option<&[u8]>| {
        let mut entry = BTreeMap::from([
            (b"length".to_vec(), Bencode::Int(length)),
            (
                b"path".to_vec(),
                Bencode::List(vec![Bencode::Bytes(name.to_vec())]),
            ),
        ]);
        if let Some(attr) = attr {
            entry.insert(b"attr".to_vec(), Bencode::Bytes(attr.to_vec()));
        }
        Bencode::Dict(entry)
    };
    let info = Bencode::Dict(BTreeMap::from([
        (
            b"files".to_vec(),
            Bencode::List(vec![
                file(100, b"a", None),
                file(16_284, b"pad", Some(b"p")),
                file(16_385, b"b", None),
            ]),
        ),
        (b"name".to_vec(), Bencode::Bytes(b"synthetic".to_vec())),
        (b"piece length".to_vec(), Bencode::Int(16_384)),
        (b"pieces".to_vec(), Bencode::Bytes(vec![0x11; 60])),
    ]));
    Bencode::Dict(BTreeMap::from([(b"info".to_vec(), info)])).encode()
}

#[test]
fn multi_file_metainfo_keeps_torrent_geometry_and_a_shared_file_table() {
    let bytes = multi_file_metainfo();
    let info = vod_info_from_transport(&bytes).unwrap();
    assert_eq!(info.total_length, 32_769);
    assert_eq!(info.piece_count(), 3);
    assert_eq!(
        info.peer_protocol,
        acestream_wire::handshake::HandshakeProtocol::BitTorrent
    );
    let files = info.files.clone().unwrap();
    assert_eq!(
        files.as_ref(),
        [
            VodFile {
                offset: 0,
                length: 100,
                padding: false
            },
            VodFile {
                offset: 100,
                length: 16_284,
                padding: true
            },
            VodFile {
                offset: 16_384,
                length: 16_385,
                padding: false
            },
        ]
    );
    let clone = info.clone();
    assert!(std::sync::Arc::ptr_eq(
        &files,
        clone.files.as_ref().unwrap()
    ));
}

#[test]
fn whole_content_callers_keep_rejecting_multi_file_metainfo() {
    // Inspection (get_media_files, analyze_content) and live entry points must never
    // report the torrent-wide aggregate as one file's size.
    let bytes = multi_file_metainfo();
    assert!(matches!(
        inspect_descriptor(&bytes),
        Err(ResolveError::Transport("invalid single-file metainfo"))
    ));
    assert!(matches!(
        single_file_vod_info(&bytes),
        Err(ResolveError::Transport("invalid single-file metainfo"))
    ));
    assert!(matches!(
        stream_info_from_transport(&bytes),
        Err(ResolveError::Transport("invalid single-file metainfo"))
    ));
}

#[test]
fn vod_info_rejects_missing_length() {
    for length in [None, Some(0), Some(-1)] {
        let tf = vod_transport(20, length, false);
        assert!(matches!(
            vod_info_from_transport(&tf),
            Err(ResolveError::Transport(_))
        ));
    }
}

#[test]
fn wrapped_vod_requires_exact_piece_count_for_its_length() {
    for length in [1, 131_071, 131_072, 131_073, 262_144, 262_145, i64::MAX] {
        for count in 1..=3 {
            let bytes = vod_transport(count * 20, Some(length), false);
            let expected = count as u64 == (length as u64).div_ceil(131_072);
            let vod = vod_info_from_transport(&bytes);
            assert_eq!(vod.is_ok(), expected, "length={length}, pieces={count}");
            assert_eq!(
                inspect_descriptor(&bytes).is_ok(),
                expected,
                "inspect length={length}, pieces={count}"
            );
            if !expected {
                assert!(matches!(
                    vod,
                    Err(ResolveError::Transport(
                        "VOD piece count does not match length"
                    ))
                ));
            }
        }
    }
}

#[test]
fn malformed_wrapped_pieces_are_terminal_not_live() {
    use acestream_wire::bencode::Bencode;
    for value in [
        Bencode::Bytes(vec![]),
        Bencode::Bytes(vec![0; 19]),
        Bencode::Bytes(vec![0; 21]),
        Bencode::Int(0),
        Bencode::List(vec![]),
    ] {
        let Bencode::Dict(mut raw) = decode_transport(&vod_transport(20, Some(16_384), false))
            .unwrap()
            .raw
        else {
            unreachable!()
        };
        raw.insert(b"pieces".to_vec(), value);
        let bytes = acestream_wire::transport::encode_transport(&Bencode::Dict(raw));
        assert!(inspect_descriptor(&bytes).is_err());
        assert!(vod_info_from_transport(&bytes).is_err());
        assert!(stream_info_from_transport(&bytes).is_err());
    }
}

#[test]
fn any_multifile_marker_is_rejected_without_live_or_single_file_fallback() {
    use acestream_wire::bencode::Bencode;
    for value in [
        Bencode::List(vec![]),
        Bencode::Int(0),
        Bencode::Bytes(vec![]),
        Bencode::Dict(Default::default()),
    ] {
        for with_pieces in [false, true] {
            let Bencode::Dict(mut raw) = decode_transport(&vod_transport(20, Some(16_384), false))
                .unwrap()
                .raw
            else {
                unreachable!()
            };
            if !with_pieces {
                raw.remove(b"pieces".as_slice());
            }
            raw.insert(b"files".to_vec(), value.clone());
            let bytes = acestream_wire::transport::encode_transport(&Bencode::Dict(raw));
            assert!(inspect_descriptor(&bytes).is_err());
            assert!(vod_info_from_transport(&bytes).is_err());
            assert!(stream_info_from_transport(&bytes).is_err());
        }
    }
}

pub(super) fn hls_transport() -> Vec<u8> {
    let raw = acestream_wire::bencode::Bencode::parse(
        include_bytes!("../../../../tests/vectors/hls-descriptor.bencode")
            .strip_suffix(b"\n")
            .unwrap(),
    )
    .unwrap();
    acestream_wire::transport::encode_transport(&raw)
}

#[test]
fn hls_descriptor_resolves_to_an_origin_instead_of_swarm_geometry() {
    let bytes = hls_transport();
    let Err(ResolveError::HlsOrigin(origin)) = stream_info_from_transport(&bytes) else {
        panic!("expected HLS origin")
    };
    assert!(origin.manifest_url.ends_with("?token=a%2Fb&expires=123"));
    assert_eq!(
        origin.metadata.title.as_deref(),
        Some("Synthetic HLS fixture")
    );
    assert_eq!(origin.metadata.bitrate, None);
    assert_eq!(origin.metadata.categories, vec!["fixture"]);
    let debug = format!("{:?}", ResolveError::HlsOrigin(origin));
    assert!(!debug.contains("cdn.example.test") && !debug.contains("token"));
    assert!(matches!(
        vod_info_from_transport(&bytes),
        Err(ResolveError::Hls(_))
    ));
    assert!(matches!(
        inspect_descriptor(&bytes),
        Err(ResolveError::Hls(_))
    ));
}

#[test]
fn hls_origin_accepts_http_https_and_preserves_the_url_bytes() {
    for url in [
        "http://cdn.example.test/path/master.m3u8",
        "https://cdn.example.test:8443/a%2Fb/master.m3u8?token=a%2Fb%3D&x=1&x=2",
    ] {
        assert_eq!(validate_hls_manifest_url(url), Ok(()));
    }
}

#[test]
fn hls_origin_rejects_non_http_credentials_and_ambiguous_input() {
    for url in [
        "file:///etc/passwd",
        "ftp://cdn.example.test/live",
        "/relative.m3u8",
        "javascript:alert(1)",
        "http:///cdn.example.test/x",
        "http:cdn.example.test/x",
        "HTTP://cdn.example.test/x",
        "https://user:password@cdn.example.test/x",
        "https://cdn.example.test/a\rb",
        "https://cdn.example.test/a b",
        "https://cdn.example.test/a\\b",
        "http://",
    ] {
        assert!(
            matches!(validate_hls_manifest_url(url), Err(ResolveError::Hls(_))),
            "{url}"
        );
    }
}

#[test]
fn infohash_hex_is_lowercase_and_zero_padded() {
    let infohash = [
        0x00, 0x01, 0x0a, 0x0f, 0x10, 0xab, 0xcd, 0xef, 0x20, 0x30, 0x40, 0x50, 0x60, 0x70, 0x80,
        0x90, 0xa0, 0xb0, 0xc0, 0xd0,
    ];
    let encoded = infohash_hex(&infohash);

    assert_eq!(encoded, "00010a0f10abcdef2030405060708090a0b0c0d0");
    assert_eq!(hex20(&encoded).unwrap(), infohash);
}

#[test]
fn ssrf_guard_rejects_unsafe_ip_literals() {
    use std::net::Ipv4Addr;
    for ip in [
        "127.0.0.1",
        "10.1.2.3",
        "192.168.0.1",
        "172.16.0.1",
        "169.254.0.1",
        "100.64.0.1",
        "0.0.0.0",
        "255.255.255.255",
        "224.0.0.1",
    ] {
        assert!(!is_safe_ip(&ip.parse().unwrap()), "{ip} must be unsafe");
    }
    for ip in ["::1", "fc00::1", "fe80::1", "::", "ff02::1"] {
        assert!(!is_safe_ip(&ip.parse().unwrap()), "{ip} must be unsafe");
    }
    // IPv4-mapped loopback must also be rejected.
    assert!(!is_safe_ip(&"::ffff:127.0.0.1".parse().unwrap()));
    // Public addresses are allowed.
    assert!(is_safe_ip(&IpAddr::V4(Ipv4Addr::new(93, 184, 216, 34))));
    assert!(is_safe_ip(&IpAddr::V6(
        "2606:2800:220:1:248:1893:25c8:1946".parse().unwrap()
    )));
}

#[test]
fn non_global_transport_optin_stays_narrow() {
    // The opt-in path ANDs `is_private_or_loopback`, so these extra targets must be
    // unblocked by it (private/LAN/loopback + CGNAT)...
    for ip in [
        "127.0.0.1",
        "10.1.2.3",
        "192.168.0.1",
        "172.16.0.1",
        "172.28.0.1", // the interop harness's bridge gateway
        "100.64.0.1",
    ] {
        assert!(
            is_private_or_loopback(&ip.parse().unwrap()),
            "{ip} must be reachable under the opt-in"
        );
    }
    for ip in ["::1", "fc00::1", "::ffff:127.0.0.1"] {
        assert!(
            is_private_or_loopback(&ip.parse().unwrap()),
            "{ip} must be reachable under the opt-in"
        );
    }
    // ...but link-local (incl. the cloud metadata endpoint), unspecified, broadcast,
    // and multicast stay blocked even with the opt-in on.
    for ip in [
        "169.254.169.254",
        "169.254.0.1",
        "0.0.0.0",
        "255.255.255.255",
        "224.0.0.1",
    ] {
        assert!(
            !is_private_or_loopback(&ip.parse().unwrap()),
            "{ip} must stay blocked even under the opt-in"
        );
    }
    for ip in ["fe80::1", "::", "ff02::1"] {
        assert!(
            !is_private_or_loopback(&ip.parse().unwrap()),
            "{ip} must stay blocked even under the opt-in"
        );
    }
}

#[tokio::test]
async fn ssrf_guard_rejects_loopback_host() {
    assert_eq!(
        resolve_safe_addr("127.0.0.1", 80).await,
        Err(ResolveError::Fetch(FetchError::AddressBlocked))
    );
}

#[tokio::test]
async fn ssrf_guard_handles_bracketed_ipv6_literal() {
    // `Url::host_str` returns IPv6 literals bracketed; they must be parsed+validated, not
    // treated as an (always-failing) hostname. Bracketed loopback -> blocked (not dns failed).
    assert_eq!(
        resolve_safe_addr("[::1]", 80).await,
        Err(ResolveError::Fetch(FetchError::AddressBlocked))
    );
    // A bracketed public IPv6 literal resolves to a safe address.
    let ok = resolve_safe_addr("[2606:2800:220:1:248:1893:25c8:1946]", 443)
        .await
        .unwrap();
    assert_eq!(ok.port(), 443);
    assert!(ok.is_ipv6());
}

// Minimal one-shot HTTP/1.1 server: serves `status`+`body` to the first connection.
async fn serve_once(status: &'static str, body: Vec<u8>) -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        if let Ok((mut sock, _)) = listener.accept().await {
            let mut buf = [0u8; 1024];
            let _ = sock.read(&mut buf).await; // drain request headers
            let header = format!(
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = sock.write_all(header.as_bytes()).await;
            let _ = sock.write_all(&body).await;
            let _ = sock.shutdown().await;
        }
    });
    addr
}

#[tokio::test]
async fn fetch_decodes_a_valid_transport() {
    let tf = make_transport(
        b"d10:authmethod3:RSA7:bitratei100000e12:chunk_lengthi16384e4:name4:Test12:piece_lengthi1048576e6:pubkey3:abc8:trackersl18:udp://t.example:80ee",
    );
    let addr = serve_once("200 OK", tf).await;
    let url = format!("http://127.0.0.1:{}/t.bin", addr.port());
    let si = fetch_transport_from(&url, "127.0.0.1", addr).await.unwrap();
    assert_eq!(si.piece_length, 1_048_576);
    assert_eq!(si.infohash[0], 0x92);
}

#[tokio::test]
async fn fetch_rejects_oversized_body() {
    let addr = serve_once("200 OK", vec![b'x'; (MAX_TRANSPORT_FILE + 1) as usize]).await;
    let url = format!("http://127.0.0.1:{}/big.bin", addr.port());
    assert_eq!(
        fetch_transport_from(&url, "127.0.0.1", addr).await,
        Err(ResolveError::TransportTooLarge)
    );
}

#[tokio::test]
async fn fetch_rejects_non_transport_body() {
    let addr = serve_once("200 OK", b"not a transport".to_vec()).await;
    let url = format!("http://127.0.0.1:{}/x", addr.port());
    assert!(matches!(
        fetch_transport_from(&url, "127.0.0.1", addr).await,
        Err(ResolveError::Transport(_))
    ));
}

#[tokio::test]
async fn fetch_rejects_non_200_status() {
    let addr = serve_once("404 Not Found", b"nope".to_vec()).await;
    let url = format!("http://127.0.0.1:{}/missing", addr.port());
    assert_eq!(
        fetch_transport_from(&url, "127.0.0.1", addr).await,
        Err(ResolveError::Fetch(FetchError::HttpStatus))
    );
}

#[tokio::test]
async fn transport_url_rejects_unsupported_scheme() {
    assert_eq!(
        stream_info_from_transport_url("file:///etc/passwd").await,
        Err(ResolveError::Fetch(FetchError::UnsupportedScheme))
    );
    assert_eq!(
        stream_info_from_transport_url("ftp://example.com/x").await,
        Err(ResolveError::Fetch(FetchError::UnsupportedScheme))
    );
}

#[tokio::test]
#[ignore = "network: fetches a real public transport-file URL"]
async fn live_transport_url_fetch() {
    // Replace with a known public/free transport-file URL when validating live.
    let url = std::env::var("OUTPACE_TEST_TRANSPORT_URL").expect("set OUTPACE_TEST_TRANSPORT_URL");
    let si = stream_info_from_transport_url(&url).await.unwrap();
    assert_ne!(si.infohash, [0u8; 20]);
}

// Wrap raw bencode into a transport file under the global key/IV (mirrors transport.rs).
pub(super) fn make_transport(plaintext: &[u8]) -> Vec<u8> {
    type Enc = cbc::Encryptor<aes::Aes128>;
    let body = Enc::new_from_slices(
        &acestream_wire::transport::TRANSPORT_KEY,
        &acestream_wire::transport::TRANSPORT_IV,
    )
    .unwrap()
    .encrypt_padded_vec::<Pkcs7>(plaintext);
    let mut out = b"AceStreamTransport\x00\x02".to_vec();
    out.extend_from_slice(&body);
    out
}

#[test]
fn protected_raw_metainfo_is_terminal_even_on_live_entry() {
    use acestream_wire::bencode::Bencode;
    let fixture = include_bytes!("../../../../tests/vectors/metainfo/single-file-unsorted.torrent");
    let mut descriptor = Bencode::parse(fixture).unwrap();
    let Bencode::Dict(root) = &mut descriptor else {
        unreachable!()
    };
    let Bencode::Dict(info) = root.get_mut(b"info".as_slice()).unwrap() else {
        unreachable!()
    };
    info.insert(b"premium".to_vec(), Bencode::Int(1));
    let bytes = descriptor.encode();
    assert_eq!(
        stream_info_from_transport(&bytes),
        Err(ResolveError::ProtectedContent)
    );
    assert_eq!(
        vod_info_from_transport(&bytes).unwrap().ensure_playable(),
        Err(ResolveError::ProtectedContent)
    );
    assert_eq!(
        inspect_descriptor(&bytes).unwrap().protection,
        acestream_wire::protection::Protection::Protected
    );
}

#[test]
fn protection_inspection_survives_resolution_and_cache() {
    use acestream_wire::protection::Protection;
    for (premium, expected) in [
        ("", Protection::Public),
        ("7:premiumi0e", Protection::Public),
        ("7:premiumi1e", Protection::Protected),
    ] {
        let bytes = make_transport(format!("d10:authmethod3:RSA7:bitratei100e12:chunk_lengthi16384e4:name9:synthetic12:piece_lengthi65536e6:pubkey3:abc{premium}e").as_bytes());
        let info = stream_info_from_transport(&bytes).unwrap();
        assert_eq!(info.protection, Some(expected));
        let cache = ResolveCache::new(Duration::from_secs(10));
        cache.put("synthetic", info);
        let cached = cache.get("synthetic").unwrap();
        assert_eq!(cached.protection, Some(expected));
        assert_eq!(
            cached.ensure_playable(),
            if expected == Protection::Protected {
                Err(ResolveError::ProtectedContent)
            } else {
                Ok(())
            }
        );
    }
    for premium in ["i2e", "i-1e", "1:1", "le"] {
        let bytes = make_transport(
            format!("d12:chunk_lengthi16384e12:piece_lengthi65536e7:premium{premium}e").as_bytes(),
        );
        assert_eq!(
            stream_info_from_transport(&bytes),
            Err(ResolveError::InvalidProtection)
        );
    }
}

#[test]
fn transport_yields_stream_info() {
    let tf = make_transport(
        b"d10:authmethod3:RSA7:bitratei100000e12:chunk_lengthi16384e4:name4:Test12:piece_lengthi1048576e6:pubkey3:abc8:trackersl18:udp://t.example:80ee",
    );
    let si = stream_info_from_transport(&tf).unwrap();
    assert_eq!(si.piece_length, 1_048_576);
    assert_eq!(si.chunk_length, 16_384);
    assert_eq!(si.chunks_per_piece(), 64);
    assert_eq!(si.trackers, vec!["udp://t.example:80".to_string()]);
    assert_eq!(si.metadata.title.as_deref(), Some("Test"));
    assert_eq!(si.metadata.bitrate, Some(100_000));
    assert!(si.metadata.categories.is_empty());
    assert_eq!(
        si.infohash,
        [
            0x92, 0x6e, 0x81, 0x18, 0x33, 0x4d, 0xfa, 0x31, 0xa4, 0x5d, 0x5b, 0xd9, 0x02, 0x30,
            0x6d, 0x42, 0xae, 0xa7, 0xf8, 0x8c,
        ]
    );
}

#[test]
fn transport_preserves_categories_in_stream_metadata() {
    let tf = make_transport(
        b"d10:authmethod3:RSA7:bitratei100000e10:categoriesl6:sports4:livee12:chunk_lengthi16384e4:name4:Test12:piece_lengthi1048576e6:pubkey3:abce",
    );
    let si = stream_info_from_transport(&tf).unwrap();

    assert_eq!(si.metadata.categories, vec!["sports", "live"]);
}

#[test]
fn rejects_oversized_piece_length() {
    // 100 MiB pieces would force a huge per-piece reassembly buffer at stream start;
    // reject the untrusted geometry before it becomes a StreamInfo.
    let tf = make_transport(b"d12:chunk_lengthi16384e12:piece_lengthi104857600ee");
    assert_eq!(
        stream_info_from_transport(&tf),
        Err(ResolveError::Transport("piece_length too large"))
    );
}

#[test]
fn rejects_unexpected_chunk_length() {
    // The wire codec's chunk size is the fixed Acestream protocol constant (16 KiB).
    let tf = make_transport(b"d12:chunk_lengthi8192e12:piece_lengthi65536ee");
    assert_eq!(
        stream_info_from_transport(&tf),
        Err(ResolveError::Transport("unexpected chunk_length"))
    );
}

#[test]
fn rejects_piece_length_not_multiple_of_chunk() {
    // A piece that isn't a whole number of chunks makes chunk request generation
    // inconsistent with the descriptor.
    let tf = make_transport(b"d12:chunk_lengthi16384e12:piece_lengthi65537ee");
    assert_eq!(
        stream_info_from_transport(&tf),
        Err(ResolveError::Transport(
            "piece_length not a multiple of chunk_length"
        ))
    );
}

#[test]
fn accepts_broadcast_geometry() {
    // 64 KiB pieces / 16 KiB chunks — the source-node geometry outpace itself mints.
    let tf = make_transport(
        b"d10:authmethod3:RSA7:bitratei8375e12:chunk_lengthi16384e4:name4:Test12:piece_lengthi65536e6:pubkey3:abce",
    );
    let si = stream_info_from_transport(&tf).unwrap();
    assert_eq!(si.piece_length, 65_536);
    assert_eq!(si.chunk_length, 16_384);
    assert_eq!(si.chunks_per_piece(), 4);
}

#[test]
fn bad_infohash_rejected() {
    assert_eq!(hex20("xyz"), Err(ResolveError::BadInfohash));
    assert_eq!(hex20(&"z".repeat(40)), Err(ResolveError::BadInfohash));
}

#[test]
fn catalog_signature_matches_engine_vectors() {
    let cid = "2123456789abcdef0123456789abcdef01234567";
    assert_eq!(
        catalog_signature(cid, 4_245_094_384_320_117_676),
        "ee6c8422795ced4cd5c1fb80f10276801ab636c6"
    );
    assert_eq!(
        catalog_signature(cid, 2_142_790_664_659_308_268),
        "08c4ba548457e883f8711d3f3cb846c20058d912"
    );
    assert_eq!(
        catalog_signature(cid, 3_472_462_845_767_567_311),
        "c7c3cd3c7268be1a48144653cdbd7912991cb337"
    );
}

#[test]
fn catalog_response_rejects_substitution_even_with_updated_checksum() {
    let body = include_bytes!("../../../../tests/vectors/catalog/substituted.xml");
    assert!(catalog_response_transport(body, 123).is_err());
}

#[test]
fn catalog_response_rejects_missing_or_invalid_signature() {
    let body = include_str!("../../../../tests/vectors/catalog/response.xml");
    let sig_start = body.find(" sig=\"").unwrap();
    let sig_end = sig_start + " sig=\"".len() + 40 + 1;
    let mut unsigned = body.to_string();
    unsigned.replace_range(sig_start..sig_end, "");
    assert!(catalog_response_transport(unsigned.as_bytes(), 123).is_err());
    let mut invalid = body.to_string();
    invalid.replace_range(sig_start + 6..sig_end - 1, &"0".repeat(40));
    assert!(catalog_response_transport(invalid.as_bytes(), 123).is_err());
}

#[test]
fn catalog_response_accepts_engine_verified_synthetic_descriptor() {
    let body = include_bytes!("../../../../tests/vectors/catalog/response.xml");
    let transport = catalog_response_transport(body, 123).unwrap();
    let info = stream_info_from_transport(&transport).unwrap();
    assert_eq!(info.piece_length, 65_536);
    assert_eq!(info.trackers, ["http://tracker.example.invalid/announce"]);
}

#[test]
fn decode_hex20_rejects_non_ascii_without_panicking() {
    let placeholder = "0123456789abcdef0123456789abcdef01234567";
    assert!(decode_hex20(placeholder).is_some());
    // 40 bytes of UTF-8, but a multi-byte character straddles a two-byte boundary.
    let wide = format!("\u{20ac}{}", "0".repeat(37));
    assert_eq!(wide.len(), 40);
    assert_eq!(decode_hex20(&wide), None);
    assert!(hex20(&wide).is_err());
}

#[test]
fn decode_hex20_rejects_signed_digit_pairs() {
    // `u8::from_str_radix` accepts a leading `+`, so `+f` once decoded to 0x0f.
    let placeholder = "0123456789abcdef0123456789abcdef01234567";
    for at in [0, 2, 38] {
        let mut signed = placeholder.to_string();
        signed.replace_range(at..at + 2, "+f");
        assert_eq!(signed.len(), 40);
        assert_eq!(decode_hex20(&signed), None, "{signed}");
        assert!(hex20(&signed).is_err(), "{signed}");
    }
    let all_signed = "+f".repeat(20);
    assert_eq!(decode_hex20(&all_signed), None);
    assert_eq!(decode_hex20(&"-f".repeat(20)), None);
    assert_eq!(decode_hex20(&" f".repeat(20)), None);
}

#[test]
fn catalog_response_rejects_replay_for_a_different_request() {
    let body = include_bytes!("../../../../tests/vectors/catalog/response.xml");
    assert_eq!(
        catalog_response_transport(body, 124),
        Err(ResolveError::Catalog("catalog random mismatch"))
    );
}

pub(super) fn signed_catalog_response(unsigned: &str) -> String {
    let mut hasher = Sha1::new();
    hasher.update(unsigned.as_bytes());
    hasher.update(CATALOG_RESPONSE_KEY);
    let signature = hex::encode(hasher.finalize());
    unsigned.replacen("<response", &format!("<response sig=\"{signature}\""), 1)
}

#[test]
fn catalog_infohash_rejects_authenticated_descriptor_for_another_swarm() {
    let body = include_bytes!("../../../../tests/vectors/catalog/response.xml");
    let bytes = catalog_response_transport(body, 123).unwrap();
    let expected = stream_info_from_transport(&bytes).unwrap();
    assert_eq!(
        catalog_infohash_info(&bytes, expected.infohash).unwrap(),
        expected
    );
    assert_eq!(
        catalog_infohash_info(&bytes, [0; 20]),
        Err(ResolveError::Catalog("catalog infohash mismatch"))
    );
}

#[tokio::test]
async fn catalog_infohash_query_encodes_base64_but_signs_raw_value() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            request.push(socket.read_u8().await.unwrap());
        }
        socket
            .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        socket.shutdown().await.unwrap();
        String::from_utf8(request).unwrap()
    });
    let value = Base64::encode_string(&[0xfb; 20]);
    let _ = fetch_catalog_transport_query("127.0.0.1", port, "infohash", &value).await;
    let request = server.await.unwrap();
    let path = request.split_whitespace().nth(1).unwrap();
    let url = reqwest::Url::parse(&format!("http://catalog.example.invalid{path}")).unwrap();
    let params: HashMap<_, _> = url.query_pairs().into_owned().collect();
    assert_eq!(params.get("infohash"), Some(&value));
    assert!(!params.contains_key("pid"));
    for escape in ["%2B", "%2F", "%3D"] {
        assert!(path.contains(escape), "missing Base64 URL escape {escape}");
    }
    let signed = format!(
        "_n=3.2.11#_p=linux#_r={}#_v=3021100#infohash={value}",
        params["_r"]
    );
    let mut hasher = Sha1::new();
    hasher.update(signed.as_bytes());
    hasher.update(CATALOG_SIGNING_SECRET);
    assert_eq!(params["_s"], hex::encode(hasher.finalize()));
}

#[test]
fn catalog_response_still_requires_checksum_after_authentication() {
    let body = signed_catalog_response(
        "<response r=\"123\"><torrent>YWJj</torrent><checksum>0000000000000000000000000000000000000000</checksum></response>",
    );
    assert_eq!(
        catalog_response_transport(body.as_bytes(), 123),
        Err(ResolveError::Catalog("checksum mismatch"))
    );
}

#[test]
fn catalog_response_rejects_malformed_or_ambiguous_xml() {
    for unsigned in [
        "<wrapper><response r=\"123\"/></wrapper>",
        "<response r=\"123\"/><response r=\"123\"/>",
        "<response r=\"123\" r=\"124\"/>",
        "<response sig=\"abc\" r=\"123\"/>",
        "<!DOCTYPE response [<!ENTITY nonce '123'>]><response r=\"&nonce;\"/>",
        "<response/>",
        "<response r=\"not-a-number\"/>",
        "<response r=\"123\"><wrapper><torrent>YWJj</torrent></wrapper></response>",
        "<response r=\"123\"><torrent>YWJj</torrent><torrent>ZGVm</torrent></response>",
        "<response r=\"123\"><torrent><nested/></torrent></response>",
    ] {
        let body = signed_catalog_response(unsigned);
        assert!(
            catalog_response_transport(body.as_bytes(), 123).is_err(),
            "{unsigned}"
        );
    }
}

#[test]
fn catalog_response_authenticates_original_bytes_and_bounds_input() {
    let body = include_str!("../../../../tests/vectors/catalog/response.xml");
    // XML-equivalent whitespace changes must invalidate a signature over the raw text.
    let modified = body.replace("</torrent>", "</torrent>\n");
    assert_eq!(
        catalog_response_transport(modified.as_bytes(), 123),
        Err(ResolveError::Catalog("catalog signature mismatch"))
    );
    assert!(catalog_response_transport(&[0xff], 123).is_err());
    assert!(catalog_response_transport(&vec![b' '; CATALOG_RESPONSE_LIMIT + 1], 123).is_err());
}

#[tokio::test]
async fn catalog_http_fetch_binds_response_to_its_generated_nonce() {
    use tokio::net::TcpListener;

    for replay in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(socket.read_u8().await.unwrap());
            }
            let request = String::from_utf8(request).unwrap();
            let random: u64 = request
                .split("_r=")
                .nth(1)
                .unwrap()
                .split('&')
                .next()
                .unwrap()
                .parse()
                .unwrap();
            let response_random = if replay { random + 1 } else { random };
            let body = signed_catalog_response(&format!(
                "<response r=\"{response_random}\"><torrent>YWJj</torrent><checksum>a9993e364706816aba3e25717850c26c9cd0d89d</checksum></response>",
            ));
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len(),
            );
            socket.write_all(response.as_bytes()).await.unwrap();
            socket.shutdown().await.unwrap();
        });
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            fetch_catalog_transport(
                "127.0.0.1",
                port,
                "0123456789abcdef0123456789abcdef01234567",
            ),
        )
        .await
        .unwrap();
        server.await.unwrap();
        if replay {
            assert_eq!(
                result,
                Err(ResolveError::Catalog("catalog random mismatch"))
            );
        } else {
            assert_eq!(result.unwrap(), b"abc");
        }
    }
}

#[test]
fn http_response_body_inflates_gzip_and_bounds_it() {
    use std::io::Write;
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gz.write_all(b"<xml/>").unwrap();
    let mut response = b"HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\n\r\n".to_vec();
    response.extend_from_slice(&gz.finish().unwrap());
    assert_eq!(http_response_body(&response).unwrap(), b"<xml/>");

    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::best());
    gz.write_all(&vec![0u8; CATALOG_RESPONSE_LIMIT + 1])
        .unwrap();
    let mut response = b"HTTP/1.1 200 OK\r\ncontent-encoding: gzip\r\n\r\n".to_vec();
    response.extend_from_slice(&gz.finish().unwrap());
    assert!(http_response_body(&response).is_err());
}

#[test]
fn http_response_body_decodes_chunked_catalog_response() {
    let response =
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n4\r\ndefg\r\n0\r\n\r\n";
    assert_eq!(http_response_body(response).unwrap(), b"abcdefg");
}

#[test]
fn http_response_body_rejects_signed_chunk_size() {
    let response = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n+3\r\nabc\r\n0\r\n\r\n";
    assert!(http_response_body(response).is_err());
}

#[test]
fn metadata_size_accepts_plausible_values() {
    assert_eq!(checked_metadata_size(1), Ok(1));
    assert_eq!(checked_metadata_size(4096), Ok(4096));
    assert_eq!(
        checked_metadata_size(MAX_METADATA_SIZE as i64),
        Ok(MAX_METADATA_SIZE)
    );
}

#[test]
fn metadata_size_rejects_non_positive() {
    assert_eq!(
        checked_metadata_size(0),
        Err(ResolveError::Peer("invalid ut_metadata params"))
    );
    assert_eq!(
        checked_metadata_size(-1),
        Err(ResolveError::Peer("invalid ut_metadata params"))
    );
}

#[test]
fn metadata_size_rejects_oversize() {
    // A hostile peer advertising a huge metadata_size would force a large BEP-9 request
    // fan-out and a `vec![0u8; metadata_size]` allocation before any descriptor is decoded.
    assert_eq!(
        checked_metadata_size(MAX_METADATA_SIZE as i64 + 1),
        Err(ResolveError::Peer("invalid ut_metadata params"))
    );
    assert_eq!(
        checked_metadata_size(i64::MAX),
        Err(ResolveError::Peer("invalid ut_metadata params"))
    );
}

#[test]
fn cache_returns_stored_value_then_expires() {
    let c = ResolveCache::new(Duration::from_millis(40));
    let info = StreamInfo {
        protection: None,
        infohash: [7; 20],
        piece_length: 1,
        chunk_length: 1,
        trackers: vec![],
        metadata: StreamMetadata::default(),
        sig_len: 0,
        source_pubkey: vec![],
    };
    assert_eq!(c.get("k"), None);
    c.put("k", info.clone());
    assert_eq!(c.get("k"), Some(info));
    std::thread::sleep(Duration::from_millis(55));
    assert_eq!(c.get("k"), None, "entry expires after the TTL");
}

fn indexed_info(infohash: [u8; 20], piece_length: u64) -> StreamInfo {
    StreamInfo {
        protection: None,
        infohash,
        piece_length,
        chunk_length: 16_384,
        trackers: vec![],
        metadata: StreamMetadata::default(),
        sig_len: 0,
        source_pubkey: vec![],
    }
}

#[test]
fn infohash_index_returns_only_the_entry_for_that_infohash() {
    let index = InfohashIndex::new(4);
    assert_eq!(index.get(&[1; 20]), None);
    index.put(indexed_info([1; 20], 524_288));
    index.put(indexed_info([2; 20], 65_536));
    assert_eq!(index.get(&[1; 20]).unwrap().piece_length, 524_288);
    assert_eq!(index.get(&[2; 20]).unwrap().piece_length, 65_536);
    assert_eq!(index.get(&[3; 20]), None);
}

#[test]
fn infohash_index_replaces_an_entry_and_evicts_the_oldest_when_full() {
    let index = InfohashIndex::new(2);
    index.put(indexed_info([1; 20], 1));
    index.put(indexed_info([2; 20], 2));
    // Re-storing [1] replaces it in place and makes it the newest entry.
    index.put(indexed_info([1; 20], 10));
    index.put(indexed_info([3; 20], 3));
    assert_eq!(index.get(&[2; 20]), None, "the oldest entry is evicted");
    assert_eq!(index.get(&[1; 20]).unwrap().piece_length, 10);
    assert_eq!(index.get(&[3; 20]).unwrap().piece_length, 3);
}

/// A synthetic live transport with 512 KiB pieces and a freshly generated RSA source key,
/// built with outpace's own encoder (#164). Nothing here comes from a real stream.
fn synthetic_512k_transport() -> (Vec<u8>, Vec<u8>) {
    use acestream_wire::bencode::Bencode;
    let pubkey = acestream_wire::live_auth::LiveSourceAuth::generate().pubkey_der();
    let mut d = std::collections::BTreeMap::new();
    d.insert(b"name".to_vec(), Bencode::Bytes(b"Synthetic Live".to_vec()));
    d.insert(b"piece_length".to_vec(), Bencode::Int(524_288));
    d.insert(b"chunk_length".to_vec(), Bencode::Int(16_384));
    d.insert(b"bitrate".to_vec(), Bencode::Int(1_000_000));
    d.insert(b"authmethod".to_vec(), Bencode::Bytes(b"RSA".to_vec()));
    d.insert(b"pubkey".to_vec(), Bencode::Bytes(pubkey.clone()));
    d.insert(
        b"trackers".to_vec(),
        Bencode::List(vec![Bencode::Bytes(b"udp://tracker.invalid:80".to_vec())]),
    );
    (
        acestream_wire::transport::encode_transport(&Bencode::Dict(d)),
        pubkey,
    )
}

#[test]
fn synthetic_512k_descriptor_keeps_geometry_and_pubkey_through_the_index() {
    let (transport, pubkey) = synthetic_512k_transport();
    let info = stream_info_from_transport(&transport).unwrap();
    // The infohash is computed at test time, never written down.
    assert_eq!(
        info.infohash,
        acestream_wire::infohash::infohash_of_transport(&transport)
    );
    assert_eq!(info.piece_length, 524_288);
    assert_eq!(info.chunk_length, 16_384);
    assert_eq!(info.chunks_per_piece(), 32);
    assert_eq!(
        info.sig_len, 96,
        "768-bit source key => 96-byte signature tail"
    );
    assert_eq!(info.source_pubkey, pubkey);

    let index = InfohashIndex::new(8);
    index.put(info.clone());
    assert_eq!(index.get(&info.infohash), Some(info));
}
