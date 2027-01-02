//! Request/reply mechanics shared by inbound and reciprocal serving.
//!
//! Callers retain connection eligibility, transport writes and accounting. In particular,
//! reciprocal serving is outside the inbound coordinator budget and can serve before interest.
use crate::store::PieceStore;
use acestream_wire::live_codec::{build_piece, live_lost};
use acestream_wire::live_id;
use acestream_wire::message::PeerMessage;
use std::sync::Arc;
use tokio::sync::Mutex;

#[derive(Clone, Copy)]
pub(crate) enum ServeProfile {
    /// Echo the request stream, replace zero stored headers, and allow BT block requests.
    Inbound { fallback_header: [u8; 8] },
    /// Live requests only, stream zero, and the stored header exactly (including zero).
    Reciprocal,
}

/// An answer to one request: the data, or `LOST` with no media bytes for an evicted piece.
pub(crate) struct PreparedReply {
    pub(crate) message: PeerMessage,
    /// Stored payload bytes, excluding the live wire header; used at caller success boundaries.
    pub(crate) media_bytes: usize,
}

pub(crate) async fn prepare_reply(
    request: &PeerMessage,
    store: Option<&Arc<Mutex<PieceStore>>>,
    profile: ServeProfile,
) -> Option<PreparedReply> {
    let store = store?;
    match request {
        PeerMessage::Unknown {
            id: live_id::REQUEST | live_id::HP_REQUEST,
            payload,
        } if payload.len() >= 10 => {
            let requested_stream = u32::from_be_bytes(payload[0..4].try_into().ok()?);
            let piece = u32::from_be_bytes(payload[4..8].try_into().ok()?);
            let chunk = u16::from_be_bytes(payload[8..10].try_into().ok()?);
            let reciprocal;
            let ordinary;
            let found: Option<(&[u8], [u8; 8])> = match profile {
                ServeProfile::Reciprocal => {
                    reciprocal =
                        PieceStore::shared_reciprocal_chunk(store, piece as u64, chunk).await;
                    reciprocal
                        .as_ref()
                        .map(|found| (found.data(), found.header))
                }
                ServeProfile::Inbound { .. } => {
                    ordinary = PieceStore::shared_serving_chunk(store, piece as u64, chunk).await;
                    ordinary.as_ref().map(|(data, header)| (&data[..], *header))
                }
            };
            let Some((data, stored_header)) = found else {
                // `LOST` takes the whole piece off the peer's list until a HAVE, and we send none
                // below the announced head. So say it only for a piece that is gone, and stay
                // silent for one that may still arrive, or that we hold without this chunk.
                let passed = store.lock().await.has_passed(piece as u64);
                return passed.then(|| PreparedReply {
                    message: live_lost(piece),
                    media_bytes: 0,
                });
            };
            let (stream, header) = match profile {
                ServeProfile::Inbound { fallback_header } => (
                    requested_stream,
                    if stored_header == [0; 8] {
                        fallback_header
                    } else {
                        stored_header
                    },
                ),
                ServeProfile::Reciprocal => (0, stored_header),
            };
            Some(PreparedReply {
                message: build_piece(stream, piece, chunk, header, data),
                media_bytes: data.len(),
            })
        }
        PeerMessage::Request {
            index,
            begin,
            length,
        } if matches!(profile, ServeProfile::Inbound { .. }) => {
            let block = PieceStore::shared_block(store, *index as u64, *begin, *length).await?;
            Some(PreparedReply {
                media_bytes: block.len(),
                message: PeerMessage::Piece {
                    index: *index,
                    begin: *begin,
                    block,
                },
            })
        }
        _ => None,
    }
}

#[cfg(test)]
mod serving_bench;

#[cfg(test)]
mod shared_reply_tests;
