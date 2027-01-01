//! Decode live, VOD and HLS descriptors and validate their geometry without I/O.

use super::{HlsOrigin, ResolveError, DEFAULT_CHUNK_LENGTH, MAX_PIECE_LENGTH};
use crate::types::{StreamInfo, StreamMetadata, VodFile, VodInfo};
use acestream_wire::infohash::infohash_of_decoded_transport;
use acestream_wire::transport::{decode_transport, decode_transport_source, TransportSource};

const MAX_TITLE_BYTES: usize = 256;

fn protection_wire_error(error: acestream_wire::WireError) -> ResolveError {
    match error {
        acestream_wire::WireError::InvalidProtection => ResolveError::InvalidProtection,
        acestream_wire::WireError::Hls(reason) => ResolveError::Hls(reason),
        _ => ResolveError::Transport("decode failed"),
    }
}

fn normalized_title(value: &str) -> Option<String> {
    let value = value.trim();
    if value.is_empty() {
        return None;
    }
    let mut end = value.len().min(MAX_TITLE_BYTES);
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    Some(value[..end].to_string())
}

/// Build a [`StreamInfo`] from raw `AceStreamTransport` file bytes (the pure half of
/// content-id resolution): official swarm infohash + geometry + trackers from the descriptor.
pub fn stream_info_from_transport(bytes: &[u8]) -> Result<StreamInfo, ResolveError> {
    if !acestream_wire::infohash::is_transport_file(bytes) {
        // Inspect supported VOD formats even at a live entry point: a protection refusal
        // must not be obscured as a format failure and retried without metadata.
        let info = single_file_vod_info(bytes)?;
        info.ensure_playable()?;
        return Err(ResolveError::Transport("not a live transport"));
    }
    let d = match decode_transport_source(bytes).map_err(protection_wire_error)? {
        TransportSource::Swarm(descriptor) => *descriptor,
        TransportSource::Hls(descriptor) => {
            validate_hls_manifest_url(&descriptor.manifest_url)?;
            return Err(ResolveError::HlsOrigin(Box::new(HlsOrigin {
                manifest_url: descriptor.manifest_url,
                metadata: StreamMetadata {
                    title: descriptor.title,
                    bitrate: None,
                    categories: descriptor.categories,
                },
            })));
        }
    };
    let protection = d.protection().map_err(protection_wire_error)?;
    if d.is_multifile() {
        return Err(ResolveError::Transport(
            "multi-file descriptor is not a live stream",
        ));
    }
    validate_geometry(d.piece_length, d.chunk_length)?;
    // A valid RSA pubkey => pieces carry a modulus-length signature tail to strip *and* a key
    // to verify each piece's in-band signature against (issue #10); no parseable pubkey =>
    // treat pieces as unsigned (don't strip, nothing to verify).
    let sig_len = acestream_wire::live_auth::signature_len_from_pubkey_der(&d.pubkey);
    let infohash = infohash_of_decoded_transport(&d)
        .map_err(|_| ResolveError::Transport("infohash failed"))?;
    let metadata = StreamMetadata {
        title: normalized_title(&d.name),
        bitrate: d
            .bitrate
            .and_then(|value| u64::try_from(value).ok())
            .filter(|value| *value > 0),
        categories: d.categories,
    };
    Ok(StreamInfo {
        protection: Some(protection),
        infohash,
        piece_length: d.piece_length,
        chunk_length: d.chunk_length,
        trackers: d.trackers,
        metadata,
        sig_len: sig_len.unwrap_or(0),
        source_pubkey: if sig_len.is_some() {
            d.pubkey
        } else {
            Vec::new()
        },
    })
}

/// Build a [`VodInfo`] from bare or original-disk-enveloped torrent metainfo, or legacy
/// `AceStreamTransport` bytes (the pure half of VOD resolution). Metainfo uses the original
/// encoded `info` bytes for identity and standard BitTorrent peer handshakes. Legacy wrapped
/// descriptors retain AceStream peer handshakes and their existing identity formula.
///
/// Metainfo may carry a multi-file `info.files` table: the result then keeps torrent-wide
/// geometry plus [`VodInfo::files`], and callers must select one file before serving bytes.
/// Errors if the descriptor is live (no `pieces`), is a legacy wrapped descriptor with a root
/// `files` key (unsupported), fails geometry validation, or lacks a single-file `length`.
pub fn vod_info_from_transport(bytes: &[u8]) -> Result<VodInfo, ResolveError> {
    if !acestream_wire::infohash::is_transport_file(bytes) {
        let metainfo = if acestream_wire::disk_envelope::is_disk_envelope(bytes) {
            // A recognized envelope is terminal: never retry bare or legacy decoding.
            acestream_wire::disk_envelope::decode_disk_metainfo(bytes)
        } else {
            acestream_wire::metainfo::decode_metainfo(bytes)
        }
        .map_err(|e| {
            if matches!(e, acestream_wire::WireError::InvalidProtection) {
                ResolveError::InvalidProtection
            } else {
                ResolveError::Transport("invalid single-file metainfo")
            }
        })?;
        validate_geometry(metainfo.piece_length, DEFAULT_CHUNK_LENGTH)?;
        return Ok(VodInfo {
            protection: Some(metainfo.protection),
            infohash: metainfo.infohash,
            peer_protocol: acestream_wire::handshake::HandshakeProtocol::BitTorrent,
            piece_length: metainfo.piece_length,
            chunk_length: DEFAULT_CHUNK_LENGTH,
            trackers: metainfo.trackers,
            piece_hashes: metainfo.piece_hashes,
            total_length: metainfo.total_length,
            files: metainfo.files.map(|files| {
                files
                    .iter()
                    .map(|file| VodFile {
                        offset: file.offset,
                        length: file.length,
                        padding: file.padding,
                    })
                    .collect()
            }),
        });
    }
    let d = decode_transport(bytes).map_err(protection_wire_error)?;
    let protection = d.protection().map_err(protection_wire_error)?;
    if d.is_live {
        return Err(ResolveError::Transport("not a VOD transport (no pieces)"));
    }
    if d.is_multifile() {
        return Err(ResolveError::Transport("multi-file VOD is not supported"));
    }
    validate_geometry(d.piece_length, d.chunk_length)?;
    let total_length = d
        .vod_total_length()
        .ok_or(ResolveError::Transport("VOD descriptor missing length"))?;
    if d.pieces.len() as u64 != total_length.div_ceil(d.piece_length) {
        return Err(ResolveError::Transport(
            "VOD piece count does not match length",
        ));
    }
    Ok(VodInfo {
        protection: Some(protection),
        infohash: infohash_of_decoded_transport(&d)
            .map_err(|_| ResolveError::Transport("infohash failed"))?,
        peer_protocol: acestream_wire::handshake::HandshakeProtocol::AceStream,
        piece_length: d.piece_length,
        chunk_length: d.chunk_length,
        trackers: d.trackers,
        piece_hashes: d.pieces,
        total_length,
        files: None,
    })
}

/// [`vod_info_from_transport`] restricted to single-file content, for callers that report a
/// whole-content size or classification. A multi-file table keeps the error these callers
/// returned before multi-file decoding existed, so no aggregate size ever leaks out.
pub fn single_file_vod_info(bytes: &[u8]) -> Result<VodInfo, ResolveError> {
    let info = vod_info_from_transport(bytes)?;
    if info.files.is_some() {
        return Err(ResolveError::Transport("invalid single-file metainfo"));
    }
    Ok(info)
}

/// Require an ordinary, absolute HTTP(S) URL without ambiguous whitespace or userinfo.
/// By default this URL is returned to the player, not fetched by the engine. Redirecting
/// the complete manifest URL keeps relative variants, segments and signed queries relative
/// to the origin. This is not the separate Acestream HLS-over-P2P distribution protocol.
pub(super) fn validate_hls_manifest_url(value: &str) -> Result<(), ResolveError> {
    if value
        .bytes()
        .any(|b| b.is_ascii_control() || b.is_ascii_whitespace() || b == b'\\')
    {
        return Err(ResolveError::Hls("invalid HLS manifest URL"));
    }
    let url =
        reqwest::Url::parse(value).map_err(|_| ResolveError::Hls("invalid HLS manifest URL"))?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || !value.starts_with(&format!("{}://", url.scheme()))
        || value
            .split_once("://")
            .is_none_or(|(_, rest)| rest.starts_with('/'))
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err(ResolveError::Hls("unsupported HLS manifest URL"));
    }
    Ok(())
}

/// Classified descriptor identity, without joining its swarm.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescriptorInspection {
    pub infohash: [u8; 20],
    pub is_live: bool,
    pub protection: acestream_wire::protection::Protection,
    /// Only a verified single-file VOD descriptor establishes a finite size.
    pub total_length: Option<u64>,
}

/// Inspect supported descriptor identity and protection without joining its swarm.
pub fn inspect_descriptor(bytes: &[u8]) -> Result<DescriptorInspection, ResolveError> {
    if acestream_wire::infohash::is_transport_file(bytes) {
        let descriptor = decode_transport(bytes).map_err(protection_wire_error)?;
        if descriptor.is_live {
            let protection = descriptor.protection().map_err(protection_wire_error)?;
            if descriptor.is_multifile() {
                return Err(ResolveError::Transport(
                    "multi-file descriptor is not a live stream",
                ));
            }
            validate_geometry(descriptor.piece_length, descriptor.chunk_length)?;
            let infohash = infohash_of_decoded_transport(&descriptor)
                .map_err(|_| ResolveError::Transport("infohash failed"))?;
            return Ok(DescriptorInspection {
                infohash,
                is_live: true,
                protection,
                total_length: None,
            });
        }
    }
    let info = single_file_vod_info(bytes)?;
    Ok(DescriptorInspection {
        infohash: info.infohash,
        is_live: false,
        protection: info.protection.expect("decoded VOD inspection"),
        total_length: Some(info.total_length),
    })
}

/// Validate untrusted transport geometry before it becomes a [`StreamInfo`].
///
/// `piece_length`/`chunk_length` come from a metadata-swarm peer's transport descriptor. The
/// wire codec addresses chunks within a piece by a `u16` index and assumes the fixed Acestream
/// chunk size, so a downloadable descriptor must satisfy:
/// - `chunk_length == DEFAULT_CHUNK_LENGTH` — the 16 KiB protocol constant the wire codec and
///   both live/broadcast paths use; any other value is rejected rather than trusted.
/// - `piece_length <= MAX_PIECE_LENGTH` — bounds the per-piece reassembly allocation.
/// - `piece_length` is an exact multiple of `chunk_length` — whole chunks per piece, so request
///   generation stays consistent with the descriptor.
/// - `piece_length / chunk_length <= u16::MAX` — the chunks-per-piece count must fit the wire
///   chunk index without truncation (see [`StreamInfo::chunks_per_piece`]).
pub fn validate_geometry(piece_length: u64, chunk_length: u64) -> Result<(), ResolveError> {
    if chunk_length != DEFAULT_CHUNK_LENGTH {
        return Err(ResolveError::Transport("unexpected chunk_length"));
    }
    if piece_length > MAX_PIECE_LENGTH {
        return Err(ResolveError::Transport("piece_length too large"));
    }
    if !piece_length.is_multiple_of(chunk_length) {
        return Err(ResolveError::Transport(
            "piece_length not a multiple of chunk_length",
        ));
    }
    if piece_length / chunk_length > u16::MAX as u64 {
        return Err(ResolveError::Transport("too many chunks per piece"));
    }
    Ok(())
}
