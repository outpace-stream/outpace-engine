//! Resolve a stream identifier to a downloadable [`StreamInfo`](crate::types::StreamInfo).
//!
//! Every live [`StreamInfo`] comes from a decoded `AceStreamTransport` descriptor
//! ([`stream_info_from_transport`]): the descriptor supplies the swarm infohash, geometry,
//! trackers and source pubkey. The descriptor is located by content id through the signed
//! catalog or fetched from a transport-file URL. Explicitly opted-in callers may also use
//! BEP-9 for the outpace raw-transport-hash namespace; this is not a verified derivation of
//! public catalog content ids. A bare
//! infohash carries no geometry, so it is never turned into a `StreamInfo` by guessing
//! (issue #164); callers keep descriptors they have verified in an [`InfohashIndex`].

mod cache;
mod catalog;
mod descriptor;
mod peer;
mod response;
mod url;

pub use cache::{InfohashIndex, ResolveCache};
pub use catalog::{catalog_transport_bytes, resolve_infohash_via_catalog, resolve_via_catalog};
pub use descriptor::{
    inspect_descriptor, single_file_vod_info, stream_info_from_transport, validate_geometry,
    vod_info_from_transport, DescriptorInspection,
};
pub use peer::{resolve_via_peer, transport_bytes_via_peer, transport_bytes_via_peer_with_policy};
pub(crate) use response::{
    authenticated_catalog_document, catalog_field, catalog_response_text, http_response_body,
};
pub use url::{
    allow_non_global_transport, set_transport_allow_non_global, stream_info_from_transport_url,
    transport_bytes_from_url, MAX_TRANSPORT_FILE,
};

use acestream_wire::infohash::transport_file_hash;
use net::http_fetch::FetchError;
use url::transport_fetch_reason;

/// The fixed Acestream chunk size (16 KiB) that the wire codec and every descriptor use.
pub const DEFAULT_CHUNK_LENGTH: u64 = 16_384;

/// Upper bound on a metadata-swarm peer's advertised `metadata_size` (bytes).
///
/// The `metadata_size` in a peer's extended handshake is untrusted: it drives both the BEP-9
/// request fan-out (one request per 16 KiB block) and a `vec![0u8; metadata_size]` allocation
/// before any transport descriptor is decoded. Acestream `AceStreamTransport` files are small
/// bencoded dicts (geometry + trackers + pubkey), far under this ceiling — which also matches
/// the 1 MiB limit the signed catalog path imposes on the same descriptor. Anything larger is
/// a hostile peer trying to force a large fan-out/allocation, and is rejected before the fetch.
pub const MAX_METADATA_SIZE: usize = 1_048_576;

/// Upper bound on a transport descriptor's advertised `piece_length` (bytes).
///
/// The piece length is untrusted and sizes the [`PieceReassembler`](acestream_wire::reassembly)
/// per-piece buffer (`vec![0u8; piece_length]`, allocated on the first block of every
/// in-flight piece) as well as the request fan-out. Real Acestream geometry is small: 64 KiB
/// source-node pieces (`broadcast::PIECE_LENGTH`) and 512 KiB-1 MiB public live pieces. This
/// ceiling leaves generous headroom for higher-bitrate sources while bounding the allocation a
/// hostile transport can force at stream start.
pub const MAX_PIECE_LENGTH: u64 = 8 * 1_048_576;

pub(crate) const CATALOG_RESPONSE_LIMIT: usize = 1024 * 1024;
pub(crate) const CATALOG_SIGNING_SECRET: &[u8] =
    b"H!+:H1NnvvX\\x0bS'(;0/A\\nR{${\\n/3%1\\x0b*[r0o>QzNGKkXT@v\\x0b3DN;gx_66L2 {`F0,\\tKm>XoG~iY(\\x0bu]6E}\\t~07&H;9qE1d?d-A7S(";

// TSService.get_key(2), the response counterpart of get_key(1) above.
// Public protocol interoperability constant, not a private server credential.
pub(crate) const CATALOG_RESPONSE_KEY: &[u8] = b"CNVU\\\\w5S/HGg\"pSzY&O\"`uGCD18\\x0cfS|h2H4eJBihWumSD7zSv;8,=z2?<\\tl6ka\\n\\x0c*O<3dzOZ|MT11]f0 Xuc| R\"$D;SsYm\\rw*..8h7d4k";

pub use stream_core::HlsOrigin;

#[derive(PartialEq, Eq)]
pub enum ResolveError {
    /// The descriptor is a usable HLS origin, not a live swarm.
    HlsOrigin(Box<HlsOrigin>),
    /// A recognized HLS descriptor has no usable manifest.
    Hls(&'static str),
    ProtectedContent,
    InvalidProtection,
    BadInfohash,
    Transport(&'static str),
    /// A signed catalog request/response step failed during content-id resolution.
    Catalog(&'static str),
    /// Catalog I/O failure, distinct from rejected response/authentication metadata.
    CatalogNetwork(&'static str),
    /// Every catalog host replied without a usable answer (a non-`200` status, broken framing,
    /// an oversized body). Reported like [`Self::Catalog`], but says nothing about the id, so
    /// [`Self::is_catalog_outage`] treats it as an outage.
    CatalogUnavailable(&'static str),
    /// A peer/network step failed during content-id resolution.
    Peer(&'static str),
    /// A transport-file `url=` fetch failed a safety check or the network step.
    Url(&'static str),
    /// Original guarded-client cause, retained before legacy diagnostic formatting.
    Fetch(FetchError),
    TransportTooLarge,
}

pub use stream_core::ResolveFailureKind;

impl ResolveError {
    /// Whether the catalog gave no answer about the id: unreachable, or only unusable replies.
    /// A rejected or not-found reply is not an outage.
    pub fn is_catalog_outage(&self) -> bool {
        matches!(self, Self::CatalogNetwork(_) | Self::CatalogUnavailable(_))
    }

    pub fn failure_kind(&self) -> ResolveFailureKind {
        use ResolveFailureKind as Kind;
        match self {
            Self::ProtectedContent => Kind::ProtectedContent,
            Self::InvalidProtection => Kind::InvalidProtection,
            Self::BadInfohash => Kind::InvalidSelector,
            Self::HlsOrigin(_) | Self::Hls(_) | Self::Transport(_) => Kind::InvalidDescriptor,
            Self::Catalog(_) | Self::CatalogUnavailable(_) | Self::TransportTooLarge => {
                Kind::RejectedMetadata
            }
            Self::Peer(_) | Self::CatalogNetwork(_) => Kind::Network,
            Self::Url(_) => Kind::Unclassified,
            Self::Fetch(error) => match error {
                FetchError::InvalidSourceConfig
                | FetchError::InvalidSourceUrl
                | FetchError::BadUrl
                | FetchError::UnsupportedScheme
                | FetchError::NoHost
                | FetchError::NoPort => Kind::InvalidSelector,
                FetchError::SourceAddressBlocked
                | FetchError::AddressBlocked
                | FetchError::RedirectRejected => Kind::SafetyRefusal,
                FetchError::Cancelled => Kind::Cancelled,
                FetchError::UnsupportedResponse
                | FetchError::BodyFrameTooLarge
                | FetchError::BodyTooLarge => Kind::RejectedMetadata,
                FetchError::DnsTimeout
                | FetchError::DnsFailed
                | FetchError::ClientBuildFailed
                | FetchError::ConnectTimeout
                | FetchError::ConnectFailed
                | FetchError::TlsFailed
                | FetchError::HeadersTimeout
                | FetchError::HttpStatus
                | FetchError::ResourceHttpStatus(_)
                | FetchError::BodyFailed
                | FetchError::BodyTimeout => Kind::Network,
            },
        }
    }
}

// Preserve established diagnostic/HTTP strings while retaining machine-readable causes.
impl std::fmt::Debug for ResolveError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::HlsOrigin(_) => f.write_str("HlsOrigin"),
            Self::Hls(reason) => f.debug_tuple("Hls").field(reason).finish(),
            Self::ProtectedContent => f.write_str("ProtectedContent"),
            Self::InvalidProtection => f.write_str("InvalidProtection"),
            Self::BadInfohash => f.write_str("BadInfohash"),
            Self::Transport(reason) => f.debug_tuple("Transport").field(reason).finish(),
            Self::Catalog(reason)
            | Self::CatalogNetwork(reason)
            | Self::CatalogUnavailable(reason) => f.debug_tuple("Catalog").field(reason).finish(),
            Self::Peer(reason) => f.debug_tuple("Peer").field(reason).finish(),
            Self::Url(reason) => f.debug_tuple("Url").field(reason).finish(),
            Self::Fetch(error) => f
                .debug_tuple("Url")
                .field(&transport_fetch_reason(*error))
                .finish(),
            Self::TransportTooLarge => f.debug_tuple("Url").field(&"transport too large").finish(),
        }
    }
}

/// Decode a 40-hex content-id/infohash into 20 bytes (the metadata-swarm handshake key).
pub fn hex20(hex: &str) -> Result<[u8; 20], ResolveError> {
    decode_hex20(hex).ok_or(ResolveError::BadInfohash)
}

/// Encode a 20-byte infohash/content-id as canonical lowercase hex.
pub fn infohash_hex(infohash: &[u8; 20]) -> String {
    hex::encode(&infohash[..])
}

fn decode_hex20(hex: &str) -> Option<[u8; 20]> {
    // Hex digits first: byte-offset slicing below would panic inside a multi-byte character
    // (callers pass text from catalog replies), and `from_str_radix` alone would accept a
    // sign (`+f`).
    if hex.len() != 40 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let mut out = [0u8; 20];
    for (i, b) in out.iter_mut().enumerate() {
        *b = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).ok()?;
    }
    Some(out)
}

/// Whether `blob` is the transport file identified by `expected` (SHA-1 of the raw bytes).
///
/// Catalog checksums identify the raw transport bytes, not necessarily the requested content
/// id. BEP-9 callers deliberately opt into the outpace raw-hash namespace (protocol note 63).
fn checked_transport_file_hash(blob: &[u8], expected: [u8; 20]) -> bool {
    transport_file_hash(blob) == expected
}

#[cfg(test)]
mod failure_cause_tests;
/// The staggered schedule against in-process fake hosts, on paused time.
#[cfg(test)]
mod stagger_tests;
#[cfg(test)]
mod tests;

#[cfg(test)]
#[tokio::test]
async fn private_metadata_wire_does_not_advertise_inbound_port() {
    use acestream_peer::session::PeerSession;
    use acestream_wire::{handshake::random_peer_id, identity::Identity, message::PeerMessage};
    use std::time::Duration;

    for private in [false, true] {
        let payload = tokio::time::timeout(Duration::from_secs(2), async {
            let (client, remote) = tokio::io::duplex(8192);
            let policy = if private {
                crate::peer_policy::PeerPolicy::from_private_peers(Some("127.0.0.1:1234")).unwrap()
            } else {
                Default::default()
            };
            let identity = Identity::generate();
            let mut client = PeerSession::new(client);
            let fetch =
                transport_bytes_via_peer_with_policy(&mut client, [0; 20], &identity, &policy);
            let capture = async {
                let mut remote = PeerSession::new(remote);
                remote
                    .accept_handshake(random_peer_id(), |hash| hash == &[0; 20])
                    .await
                    .unwrap();
                let PeerMessage::Extended { ext_id: 0, payload } =
                    remote.read_message().await.unwrap()
                else {
                    panic!("signed metadata extension")
                };
                payload
            };
            let (result, payload) = tokio::join!(fetch, capture);
            assert!(
                result.is_err(),
                "capture peer deliberately closes before metadata"
            );
            payload
        })
        .await
        .expect("bounded metadata capture");
        crate::peer_policy::assert_signed_listen_port(&payload, if private { 0 } else { 8621 });
    }
}
