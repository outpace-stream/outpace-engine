//! Read this daemon's signed broadcast pieces directly from the producer's store.

use crate::broadcast::{cancelled, Broadcast, PublishedPiece};
use crate::provider::{LivePositionStats, SourceStats, TsSource};
use ace_media::mpegts::TsResync;
use ace_swarm::store::PieceStore;
use ace_swarm::types::StreamMetadata;
use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::watch;

pub(in crate::ace_provider) struct BroadcastSource {
    broadcast: Broadcast,
    metadata: StreamMetadata,
    published: watch::Receiver<Option<PublishedPiece>>,
    stopped: watch::Receiver<bool>,
    next_piece: Option<u64>,
    resync: TsResync,
    discontinuity: bool,
}

impl BroadcastSource {
    pub(in crate::ace_provider) fn new(broadcast: Broadcast, metadata: StreamMetadata) -> Self {
        Self {
            published: broadcast.cursor.published.subscribe(),
            stopped: broadcast.cursor.cancel.clone(),
            broadcast,
            metadata,
            next_piece: None,
            resync: TsResync::new(),
            discontinuity: false,
        }
    }

    async fn read(&mut self) -> Option<Bytes> {
        loop {
            let latest = *self.published.borrow_and_update();
            if let Some(latest) = latest {
                let index = self.next_piece.unwrap_or(latest.index);
                if index <= latest.index {
                    let wire_len = if index == latest.index {
                        latest.wire_len
                    } else {
                        self.broadcast.geometry.piece_length as usize
                    };
                    if let Some(payload) = read_payload(&self.broadcast, index, wire_len).await {
                        self.next_piece = Some(index + 1);
                        let bytes = self.resync.push(&payload);
                        if !bytes.is_empty() {
                            return Some(Bytes::from(bytes));
                        }
                    } else {
                        // Eviction or an interrupted producer can leave a gap. Resume at
                        // the live edge and never carry a partial TS packet across the gap.
                        self.resync = TsResync::new();
                        self.discontinuity = true;
                        self.next_piece = Some(if index < latest.index {
                            latest.index
                        } else {
                            index + 1
                        });
                    }
                    continue;
                }
            }
            self.published.changed().await.ok()?;
        }
    }
}

async fn read_payload(broadcast: &Broadcast, index: u64, wire_len: usize) -> Option<Vec<u8>> {
    let chunk_len = broadcast.geometry.chunk_length as usize;
    let payload_len = wire_len.checked_sub(broadcast.auth.signature_len())?;
    let mut payload = Vec::with_capacity(payload_len);
    for (number, offset) in (0..wire_len).step_by(chunk_len).enumerate() {
        let (chunk, _) = PieceStore::shared_chunk(&broadcast.store, index, number as u16).await?;
        if chunk.len() != chunk_len.min(wire_len - offset) {
            return None;
        }
        // The producer appends the signature after the media, even on a short final piece.
        let media_len = chunk.len().min(payload_len.saturating_sub(offset));
        payload.extend_from_slice(&chunk[..media_len]);
    }
    Some(payload)
}

#[async_trait]
impl TsSource for BroadcastSource {
    async fn next(&mut self) -> Option<Bytes> {
        let mut stopped = self.stopped.clone();
        tokio::select! {
            biased;
            () = cancelled(&mut stopped) => None,
            bytes = self.read() => bytes,
        }
    }

    fn take_discontinuity(&mut self) -> bool {
        std::mem::take(&mut self.discontinuity)
    }

    fn stats(&self) -> SourceStats {
        SourceStats {
            // Let the normal startup buffer release once it has caught up with the
            // producer, even if the configured prebuffer target exceeds the live window.
            livepos: self.published.borrow().map(|piece| LivePositionStats {
                delivered: self.next_piece,
                last: Some(piece.index),
                head: Some(piece.index),
                ..LivePositionStats::default()
            }),
            ..SourceStats::default()
        }
    }

    fn metadata(&self) -> StreamMetadata {
        self.metadata.clone()
    }
}
