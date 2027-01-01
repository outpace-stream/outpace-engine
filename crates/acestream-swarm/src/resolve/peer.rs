//! Retrieve raw transport bytes over a connected metadata peer.

use super::{
    checked_transport_file_hash, stream_info_from_transport, ResolveError, MAX_METADATA_SIZE,
};
use crate::types::StreamInfo;
use acestream_peer::session::PeerSession;
use acestream_wire::extended::{ExtendedHandshake, OutgoingExtendedHandshake};
use acestream_wire::handshake::random_peer_id;
use acestream_wire::identity::Identity;
use acestream_wire::message::PeerMessage;
use tokio::io::{AsyncRead, AsyncWrite};

/// The ext id we assign to `ut_metadata` in our `m` dict (what the peer addresses replies to).
const OUR_UT_METADATA_ID: i64 = 2;
/// How many messages to read while waiting for the peer's extended handshake.
const HANDSHAKE_READ_BUDGET: usize = 32;

/// Resolve an outpace raw-transport-hash identifier to a [`StreamInfo`] over an
/// already-connected peer, fetching `AceStreamTransport` metadata via BEP-9 `ut_metadata`.
///
/// `handshake_infohash` must be SHA-1 of the complete wrapped transport bytes. This convention
/// is used by outpace broadcasts; public catalog content ids are not known to follow it.
/// The returned `StreamInfo` carries the distinct descriptor-derived swarm infohash, geometry
/// and trackers. This low-level function does not apply the daemon's opt-in policy.
pub async fn resolve_via_peer<S: AsyncRead + AsyncWrite + Unpin>(
    session: &mut PeerSession<S>,
    handshake_infohash: [u8; 20],
    identity: &Identity,
) -> Result<StreamInfo, ResolveError> {
    stream_info_from_transport(
        &transport_bytes_via_peer(session, handshake_infohash, identity).await?,
    )
}

/// Fetch the raw `AceStreamTransport` metadata bytes over a peer via BEP-9 `ut_metadata`. The
/// pure decode half is left to the caller ([`stream_info_from_transport`] for live,
/// [`vod_info_from_transport`] for VOD).
///
/// After the fetch, SHA-1 of the raw wrapped blob must equal `handshake_infohash`, rejecting
/// substitution in the outpace raw-hash namespace. This does not implement a general public
/// catalog content-id derivation, nor grant catalog provenance to peer-supplied trackers.
pub async fn transport_bytes_via_peer<S: AsyncRead + AsyncWrite + Unpin>(
    session: &mut PeerSession<S>,
    handshake_infohash: [u8; 20],
    identity: &Identity,
) -> Result<Vec<u8>, ResolveError> {
    transport_bytes_via_peer_with_policy(session, handshake_infohash, identity, &Default::default())
        .await
}

/// Fetch metadata with the immutable outbound policy's advertised node fields.
/// The caller remains responsible for policy-checking the already-connected socket.
pub async fn transport_bytes_via_peer_with_policy<S: AsyncRead + AsyncWrite + Unpin>(
    session: &mut PeerSession<S>,
    handshake_infohash: [u8; 20],
    identity: &Identity,
    policy: &crate::peer_policy::PeerPolicy,
) -> Result<Vec<u8>, ResolveError> {
    session
        .perform_handshake(handshake_infohash, random_peer_id())
        .await
        .map_err(|_| ResolveError::Peer("BT handshake failed"))?;

    let hs = OutgoingExtendedHandshake {
        ace_metadata_version: 1,
        ut_metadata_id: OUR_UT_METADATA_ID,
        mi: None,
        node: policy.node_fields(),
        peer_ip: None,
        metadata_size: None,
    };
    session
        .send_signed_extended_handshake(&hs, identity)
        .await
        .map_err(|_| ResolveError::Peer("send extended handshake failed"))?;

    let (peer_ut_id, metadata_size) = read_metadata_params(session).await?;
    let blob = session
        .fetch_metadata(peer_ut_id, OUR_UT_METADATA_ID as u8, metadata_size)
        .await
        .map_err(|_| ResolveError::Peer("ut_metadata fetch failed"))?;
    if !checked_transport_file_hash(&blob, handshake_infohash) {
        return Err(ResolveError::Peer("metadata hash mismatch"));
    }
    Ok(blob)
}

/// Read messages until the peer's extended handshake arrives; extract its `ut_metadata` ext id
/// and advertised `metadata_size`.
async fn read_metadata_params<S: AsyncRead + AsyncWrite + Unpin>(
    session: &mut PeerSession<S>,
) -> Result<(u8, usize), ResolveError> {
    for _ in 0..HANDSHAKE_READ_BUDGET {
        let msg = session
            .read_message()
            .await
            .map_err(|_| ResolveError::Peer("closed before extended handshake"))?;
        if let PeerMessage::Extended { ext_id: 0, payload } = msg {
            let eh = ExtendedHandshake::parse(&payload)
                .map_err(|_| ResolveError::Peer("bad extended handshake"))?;
            let ut_id = eh
                .ut_metadata_id()
                .ok_or(ResolveError::Peer("peer has no ut_metadata"))?;
            let size = eh
                .metadata_size()
                .ok_or(ResolveError::Peer("peer sent no metadata_size"))?;
            // 0 in an `m` dict means the extension is disabled.
            if !(1..=255).contains(&ut_id) {
                return Err(ResolveError::Peer("invalid ut_metadata params"));
            }
            return Ok((ut_id as u8, checked_metadata_size(size)?));
        }
    }
    Err(ResolveError::Peer("no extended handshake"))
}

/// Validate a peer-advertised `metadata_size` before it drives a BEP-9 fetch/allocation.
///
/// Rejects non-positive sizes and anything above [`MAX_METADATA_SIZE`] (a hostile peer trying
/// to force a large request fan-out / allocation before any descriptor is decoded).
pub(super) fn checked_metadata_size(size: i64) -> Result<usize, ResolveError> {
    if size <= 0 || size > MAX_METADATA_SIZE as i64 {
        return Err(ResolveError::Peer("invalid ut_metadata params"));
    }
    Ok(size as usize)
}
