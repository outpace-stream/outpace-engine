//! What a channel's sessions share: our identity, the blocks we can serve and who is connected.

use crate::wire::{self, Identity, PeerRecord, Summary, Totals};
use crate::Transport;
use bytes::Bytes;
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddrV4;
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU32, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use stream_core::{LivePositionStats, PeerChanges, PeerStatsRow, PieceWindowCell};
use tokio::sync::watch;
use tokio::time::Instant;

/// How much to upload, and to whom.
#[derive(Debug, Clone)]
pub struct Upload {
    /// Keep a block for this long after a newer one exists, but no longer than the window.
    pub retention: Duration,
    /// Memory for blocks to upload. Blocks not yet played count, but are not copied.
    pub max_bytes: usize,
    /// Most connections to accept from other peers. Zero accepts none. Changes apply to the
    /// running channel, where lowering it ends the newest ones.
    pub max_inbound: watch::Receiver<usize>,
}

/// A block that starts this far before the newest one belongs to a clock that has wrapped.
const WRAPPED: u32 = 1 << 20;
/// Served peers to remember, so that a returning one is not counted again.
const MAX_SERVED: usize = 4096;

#[derive(Default)]
struct Store {
    blocks: BTreeMap<u32, (Bytes, bool)>,
    bytes: usize,
}

/// What the scheduler last showed to readers. Locked only to copy it.
#[derive(Default)]
pub(crate) struct View {
    pub at: Option<Instant>,
    pub position: Option<LivePositionStats>,
    /// Accepted peers, the oldest connection first.
    pub peers: Vec<PeerStatsRow>,
    /// Peers that came and went since they were last read.
    pub changes: PeerChanges,
}

/// What a session notes about its peer, for the scheduler to report.
#[derive(Default)]
pub(crate) struct Traffic {
    pub uploaded: AtomicU64,
    /// The peer's player version, or 0 while unknown.
    pub version: AtomicU16,
    /// Whether the peer has asked for blocks.
    pub asked: AtomicBool,
}

#[derive(Default)]
pub(crate) struct Counters {
    pub peers: AtomicU32,
    pub downloaded: AtomicU64,
    pub uploaded: AtomicU64,
    pub peers_served: AtomicU32,
    pub buffered_blocks: AtomicU32,
    pub block_ms: AtomicU32,
    pub skips: AtomicU64,
    /// Times a peer accepted us after all the earlier ones were gone.
    pub reconnects: AtomicU64,
    pub download_rate: AtomicU32,
    pub upload_rate: AtomicU32,
    pub peak_download_rate: AtomicU32,
    pub peak_upload_rate: AtomicU32,
    pub view: Mutex<View>,
    /// The blocks around the next one to output, when a reader asks for them.
    pub window: PieceWindowCell,
}

impl Counters {
    pub fn totals(&self) -> Totals {
        Totals {
            upload_rate: self.upload_rate.load(Relaxed),
            download_rate: self.download_rate.load(Relaxed),
            uploaded: self.uploaded.load(Relaxed),
            downloaded: self.downloaded.load(Relaxed),
            peak_upload_rate: self.peak_upload_rate.load(Relaxed),
            peak_download_rate: self.peak_download_rate.load(Relaxed),
            buffered_blocks: self.buffered_blocks.load(Relaxed),
        }
    }
}

pub(crate) struct Shared {
    pub upload: Option<Upload>,
    /// Apart from the rest, so that reading final statistics does not keep the media.
    pub counters: Arc<Counters>,
    pub began: Instant,
    transport: Arc<dyn Transport>,
    /// Who we are, and whether that is safe to say through a proxy.
    me: Mutex<(Identity, bool)>,
    served: Mutex<BTreeSet<[u8; 8]>>,
    store: Mutex<Store>,
    /// The channel's stream header, as another peer sent it.
    header: Mutex<Option<Box<[u8]>>>,
    /// Accepted peers by session key.
    peers: Mutex<BTreeMap<u64, PeerRecord>>,
    /// The channel's current window: its first block and length.
    window: Mutex<(u32, usize)>,
}

pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

impl Shared {
    pub fn new(me: Identity, upload: Option<Upload>, transport: Arc<dyn Transport>) -> Self {
        Self {
            upload,
            counters: Arc::default(),
            began: Instant::now(),
            transport,
            me: Mutex::new((me, false)),
            served: Mutex::default(),
            store: Mutex::default(),
            header: Mutex::default(),
            peers: Mutex::default(),
            window: Mutex::default(),
        }
    }

    /// Who we are at the moment. A session keeps the identity that it began with.
    pub fn me(&self) -> Identity {
        self.identity().0
    }

    /// Who we are, and whether to say so only from our own address.
    pub fn identity(&self) -> (Identity, bool) {
        let mut me = lock(&self.me);
        if !me.1 && !self.transport.is_direct() {
            // Nothing may link the proxy's address to ours.
            *me = (Identity::random(), true);
        }
        (me.0, !me.1)
    }

    pub fn set_reachability(&self, external: SocketAddrV4, link_type: u16) {
        let (me, hidden) = &mut *lock(&self.me);
        if !*hidden {
            (me.external, me.link_type) = (external, link_type);
        }
    }

    pub fn window(&self) -> Option<(u32, usize)> {
        Some(*lock(&self.window)).filter(|(_, len)| *len > 0)
    }

    pub fn set_window(&self, start: u32, len: usize) {
        *lock(&self.window) = (start, len);
    }

    pub fn set_header(&self, body: &[u8]) {
        lock(&self.header).get_or_insert_with(|| body.into());
    }

    /// The stream header to pass on, with our own window start.
    pub fn header(&self) -> Option<Vec<u8>> {
        let mut message = wire::stream_header(lock(&self.header).as_deref()?);
        let (start, _) = self.window()?;
        message
            .get_mut(24..28)?
            .copy_from_slice(&start.to_be_bytes());
        Some(message)
    }

    pub fn add_peer(&self, key: u64, record: PeerRecord) {
        lock(&self.peers).insert(key, record);
    }

    pub fn remove_peer(&self, key: u64) {
        lock(&self.peers).remove(&key);
    }

    /// A list of up to `most` connected peers for the peer with this key.
    pub fn peer_list(&self, channel: u32, key: u64, most: usize) -> Vec<u8> {
        let peers = lock(&self.peers);
        let others = peers.iter().filter(|(other, _)| **other != key);
        wire::peer_list(channel, others.map(|(_, record)| record).take(most))
    }

    pub fn statistics(&self, channel: u32) -> Vec<u8> {
        let peers = lock(&self.peers).len() as u16;
        wire::statistics(channel, peers, &self.counters.totals())
    }

    /// Our availability map, covering the channel's window.
    pub fn map(&self, channel: u32, seen_as: Option<SocketAddrV4>) -> Option<Vec<u8>> {
        let (start, len) = self.window()?;
        let totals = self.counters.totals();
        let summary = Summary {
            peers: lock(&self.peers).len() as u16,
            uptime_secs: self.began.elapsed().as_secs() as u32,
            upload_rate: totals.upload_rate,
            peak_upload_rate: totals.peak_upload_rate,
            seen_as,
        };
        let store = lock(&self.store);
        let blocks = (0..len).map(|index| {
            let block = start.checked_add(index as u32);
            let block = block.and_then(|id| store.blocks.get(&id));
            block.map_or((false, false), |(_, keyframe)| (true, *keyframe))
        });
        Some(wire::map(channel, start, blocks, &summary))
    }

    /// Keep a block for other peers, if we upload at all.
    pub fn keep(&self, id: u32, media: Bytes, keyframe: bool) {
        let Some(upload) = &self.upload else {
            return;
        };
        let block_ms = self.counters.block_ms.load(Relaxed).max(1);
        let most = upload.retention.as_millis() / u128::from(block_ms) + 1;
        let mut store = lock(&self.store);
        let store = &mut *store;
        let newest = store
            .blocks
            .last_key_value()
            .map_or(id, |(newest, _)| *newest);
        if newest.saturating_sub(id) > WRAPPED {
            *store = Store::default();
        }
        store.bytes += media.len();
        if let Some((old, _)) = store.blocks.insert(id, (media, keyframe)) {
            store.bytes -= old.len();
        }
        let newest = store
            .blocks
            .last_key_value()
            .map_or(id, |(newest, _)| *newest);
        while let Some(oldest) = store.blocks.first_entry() {
            let age = u128::from(newest - oldest.key());
            if age < most && store.bytes <= upload.max_bytes {
                break;
            }
            let (media, _) = oldest.remove();
            store.bytes -= media.len();
        }
    }

    /// Count a peer that has received media.
    pub fn add_served(&self, id: [u8; 8]) {
        let mut served = lock(&self.served);
        if served.len() < MAX_SERVED && served.insert(id) {
            self.counters.peers_served.fetch_add(1, Relaxed);
        }
    }

    pub fn block(&self, id: u32) -> Option<Bytes> {
        let store = lock(&self.store);
        store.blocks.get(&id).map(|(media, _)| media.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::Message;

    fn shared(max_bytes: usize) -> Shared {
        let me = Identity {
            peer_id: [1; 8],
            user_id: [0; 8],
            ip: [10, 0, 0, 2].into(),
            port: 5000,
            external: SocketAddrV4::new([0, 0, 0, 0].into(), 0),
            link_type: 80,
        };
        let upload = Upload {
            retention: Duration::from_secs(10),
            max_bytes,
            max_inbound: watch::channel(0).1,
        };
        let shared = Shared::new(me, Some(upload), crate::testing::fake(vec![]));
        shared.counters.block_ms.store(1000, Relaxed);
        shared
    }

    fn held(shared: &Shared) -> Vec<u32> {
        lock(&shared.store).blocks.keys().copied().collect()
    }

    #[tokio::test]
    async fn keeps_a_bounded_window_of_blocks() {
        let limited = shared(1000);
        for id in 0..50 {
            limited.keep(id, vec![0; 90].into(), false);
        }
        assert_eq!(
            held(&limited),
            (39..50).collect::<Vec<_>>(),
            "by age and by size"
        );
        limited.keep(49, vec![0; 90].into(), false);
        assert_eq!(lock(&limited.store).bytes, 990);
        let short = shared(200);
        for id in 0..5 {
            short.keep(id, vec![0; 90].into(), false);
        }
        assert_eq!(held(&short), [3, 4]);
        // The clock starts over.
        short.keep(u32::MAX - 100, vec![0; 90].into(), false);
        short.keep(7, vec![0; 90].into(), false);
        assert_eq!(held(&short), [7]);
    }

    #[tokio::test]
    async fn the_map_shows_what_is_kept() {
        let shared = shared(1000);
        assert!(shared.map(11, None).is_none(), "no window yet");
        shared.set_window(100, 8);
        shared.keep(99, Bytes::from_static(b"x"), false);
        shared.keep(101, Bytes::from_static(b"x"), true);
        shared.keep(103, Bytes::from_static(b"x"), false);
        let sent = shared.map(11, None).unwrap();
        let Ok(Message::Map(map)) = wire::parse(&sent) else {
            panic!()
        };
        let blocks: Vec<_> = map.blocks().collect();
        let mut expected = vec![(false, false); 8];
        expected[1] = (true, true);
        expected[3] = (true, false);
        assert_eq!((map.start, blocks), (100, expected));
        assert!(shared.block(103).is_some() && shared.block(102).is_none());
    }
}
