//! Per-peer statistics of one live session's upstream pool (#700), read by the HTTP layer.
//!
//! The pool actor and each peer worker update relaxed atomics where they already handle the
//! matching event; nothing on the receive path takes a lock, allocates or spawns. The membership
//! list is locked only when a pool peer is admitted or dropped, and when a reader snapshots it.
//! It holds at most one entry per active upstream, so it is bounded by the pool size.
use ace_wire::message::PeerMessage;
use std::net::SocketAddrV4;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

/// Who opened the connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PeerDirection {
    /// We dialled the peer.
    Outbound,
    /// The peer dialled our listener and was adopted into the pool (`OUTPACE_ADOPT_INBOUND`).
    Inbound,
}

/// How the session first learned the peer's address.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PeerSource {
    /// Peer discovery: DHT, trackers or catalog. The discovery channel carries bare
    /// addresses, so which of these found the peer is not known.
    Discovery,
    /// Peer exchange gossip from another upstream.
    Pex,
    /// A source-node announce from another upstream.
    SourceAnnounce,
    /// The warm-peer cache of previously productive peers.
    WarmCache,
    /// The peer dialled us.
    Incoming,
}

/// The client fields of the peer's extended handshake, when it sent them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PeerClient {
    /// AceStream engine version code (`v`).
    pub version: Option<i64>,
    /// AceStream platform code (`platform`).
    pub platform: Option<i64>,
}

/// A read-time copy of one peer's statistics.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeerSnapshot {
    /// Stable for the life of this connection; distinct across connections of one table.
    pub key: u64,
    /// `None` under a private peer policy, which never exposes endpoints.
    pub addr: Option<SocketAddrV4>,
    pub direction: PeerDirection,
    /// `None` when the pool admitted the peer without a recorded origin.
    pub source: Option<PeerSource>,
    pub client: PeerClient,
    /// Hops from the broadcaster in the peer's handshake (`0` is the source node).
    pub distance_from_source: Option<i64>,
    pub min_piece: u64,
    pub max_piece: u64,
    pub peer_choking: bool,
    pub peer_interested: bool,
    pub am_choking: bool,
    /// Received piece-message payload bytes.
    pub downloaded: u64,
    /// Media bytes queued to the peer by reciprocal serving.
    pub uploaded: u64,
    pub connected_for: Duration,
}

const PEER_UNCHOKED: u8 = 1;
const PEER_INTERESTED: u8 = 2;
const AM_UNCHOKED: u8 = 4;

const ORIGIN_INBOUND: u8 = 0x80;

/// Fixed connection facts recorded at admission.
#[derive(Clone, Copy, Debug)]
pub(crate) struct PeerFacts {
    pub(crate) addr: SocketAddrV4,
    pub(crate) client: PeerClient,
    pub(crate) distance_from_source: i64,
    pub(crate) min_piece: u64,
    pub(crate) max_piece: u64,
    pub(crate) peer_unchoked: bool,
}

pub(crate) struct PeerStats {
    key: u64,
    facts: PeerFacts,
    /// The table listing this peer; dangling for detached statistics.
    table: Weak<TableInner>,
    connected_at: Instant,
    downloaded: AtomicU64,
    uploaded: AtomicU64,
    min_piece: AtomicU64,
    max_piece: AtomicU64,
    flags: AtomicU8,
    origin: AtomicU8,
}

impl PeerStats {
    fn new(key: u64, facts: PeerFacts, table: Weak<TableInner>) -> Self {
        Self {
            key,
            facts,
            table,
            connected_at: Instant::now(),
            downloaded: AtomicU64::new(0),
            uploaded: AtomicU64::new(0),
            min_piece: AtomicU64::new(facts.min_piece),
            max_piece: AtomicU64::new(facts.max_piece),
            flags: AtomicU8::new(if facts.peer_unchoked {
                PEER_UNCHOKED
            } else {
                0
            }),
            origin: AtomicU8::new(0),
        }
    }

    #[inline]
    pub(crate) fn add_downloaded(&self, bytes: usize) {
        self.downloaded.fetch_add(bytes as u64, Ordering::Relaxed);
    }

    #[inline]
    pub(crate) fn add_uploaded(&self, bytes: usize) {
        self.uploaded.fetch_add(bytes as u64, Ordering::Relaxed);
    }

    /// Account one message the peer worker received, before it is forwarded to the pool
    /// actor. Data, HAVE and choke/interest frames only touch this peer's own atomics, so the
    /// single pool actor does no extra work for them.
    #[inline]
    pub(crate) fn observe_received(&self, msg: &PeerMessage) {
        match msg {
            PeerMessage::Piece { block, .. } => self.add_downloaded(block.len()),
            PeerMessage::Have(piece) => self.raise_max_piece(u64::from(*piece)),
            PeerMessage::Unknown { id: 4, payload } if payload.len() == 8 => {
                let piece = u32::from_be_bytes([payload[4], payload[5], payload[6], payload[7]]);
                self.raise_max_piece(u64::from(piece));
            }
            // Live trailing edge: real peers advance their eviction pointer with this frame,
            // carrying `min_piece + 1` (docs/protocol/notes/22-live-edge-never-advances.md).
            PeerMessage::Unknown { id: 10, payload } if payload.len() == 8 => {
                let piece = u32::from_be_bytes([payload[4], payload[5], payload[6], payload[7]]);
                self.raise_min_piece(u64::from(piece).saturating_sub(1));
            }
            PeerMessage::Choke => self.set_flag(PEER_UNCHOKED, false),
            PeerMessage::Unchoke => self.set_flag(PEER_UNCHOKED, true),
            PeerMessage::Interested => self.set_flag(PEER_INTERESTED, true),
            PeerMessage::NotInterested => self.set_flag(PEER_INTERESTED, false),
            _ => {}
        }
    }

    /// Account one message the peer worker wrote: piece payload sent while seeding.
    #[inline]
    pub(crate) fn observe_sent(&self, msg: &PeerMessage) {
        if let PeerMessage::Piece { block, .. } = msg {
            self.add_uploaded(block.len());
        }
    }

    #[inline]
    fn raise_max_piece(&self, piece: u64) {
        self.max_piece.fetch_max(piece, Ordering::Relaxed);
    }

    /// Advance the trailing edge, never back, and keep `min <= max`.
    #[inline]
    fn raise_min_piece(&self, piece: u64) {
        self.min_piece.fetch_max(piece, Ordering::Relaxed);
        self.raise_max_piece(piece);
    }

    /// A full window the peer advertised (`mi`): both bounds move, the upper one never back.
    pub(crate) fn set_window(&self, min_piece: u64, max_piece: u64) {
        self.min_piece.store(min_piece, Ordering::Relaxed);
        self.raise_max_piece(max_piece);
    }

    #[inline]
    fn set_flag(&self, flag: u8, on: bool) {
        if on {
            self.flags.fetch_or(flag, Ordering::Relaxed);
        } else {
            self.flags.fetch_and(!flag, Ordering::Relaxed);
        }
    }

    pub(crate) fn set_am_unchoked(&self, on: bool) {
        self.set_flag(AM_UNCHOKED, on);
    }

    /// Record how the connection came about; called once, right after admission.
    pub(crate) fn set_origin(&self, direction: PeerDirection, source: PeerSource) {
        let source = match source {
            PeerSource::Discovery => 1,
            PeerSource::Pex => 2,
            PeerSource::SourceAnnounce => 3,
            PeerSource::WarmCache => 4,
            PeerSource::Incoming => 5,
        };
        let direction = match direction {
            PeerDirection::Outbound => 0,
            PeerDirection::Inbound => ORIGIN_INBOUND,
        };
        self.origin.store(source | direction, Ordering::Relaxed);
    }

    fn snapshot(&self, now: Instant, redact: bool) -> PeerSnapshot {
        let flags = self.flags.load(Ordering::Relaxed);
        let origin = self.origin.load(Ordering::Relaxed);
        let facts = &self.facts;
        PeerSnapshot {
            key: self.key,
            addr: (!redact).then_some(facts.addr),
            direction: if origin & ORIGIN_INBOUND != 0 {
                PeerDirection::Inbound
            } else {
                PeerDirection::Outbound
            },
            source: match origin & !ORIGIN_INBOUND {
                1 => Some(PeerSource::Discovery),
                2 => Some(PeerSource::Pex),
                3 => Some(PeerSource::SourceAnnounce),
                4 => Some(PeerSource::WarmCache),
                5 => Some(PeerSource::Incoming),
                _ => None,
            },
            client: facts.client,
            distance_from_source: (facts.distance_from_source >= 0)
                .then_some(facts.distance_from_source),
            min_piece: self.min_piece.load(Ordering::Relaxed),
            max_piece: self.max_piece.load(Ordering::Relaxed),
            peer_choking: flags & PEER_UNCHOKED == 0,
            peer_interested: flags & PEER_INTERESTED != 0,
            am_choking: flags & AM_UNCHOKED == 0,
            downloaded: self.downloaded.load(Ordering::Relaxed),
            uploaded: self.uploaded.load(Ordering::Relaxed),
            connected_for: now.saturating_duration_since(self.connected_at),
        }
    }
}

#[derive(Default)]
struct TableInner {
    next_key: AtomicU64,
    /// Set under a private peer policy: endpoints are never exposed.
    redact: AtomicBool,
    peers: Mutex<Vec<Arc<PeerStats>>>,
}

/// The connected upstream peers of one live session. Cheap to clone; clones share the table.
#[derive(Clone, Default)]
pub struct PeerTable(Arc<TableInner>);

impl PeerTable {
    pub fn new() -> Self {
        Self::default()
    }

    /// Copy every connected peer's statistics. Locks the membership list only for the copy.
    pub fn snapshot(&self) -> Vec<PeerSnapshot> {
        let now = Instant::now();
        let peers = self.0.peers.lock().unwrap_or_else(|e| e.into_inner());
        // Read under the membership lock: a snapshot that sees a private session's peer also
        // sees the redaction the pool set before registering it.
        let redact = self.0.redact.load(Ordering::Relaxed);
        peers
            .iter()
            .map(|peer| peer.snapshot(now, redact))
            .collect()
    }

    /// Hide every endpoint from snapshots, for sessions under a private peer policy.
    pub(crate) fn set_redacted(&self, redact: bool) {
        self.0.redact.store(redact, Ordering::Relaxed);
    }

    pub(crate) fn register(&self, facts: PeerFacts) -> PeerStatsEntry {
        let key = self.0.next_key.fetch_add(1, Ordering::Relaxed);
        let stats = Arc::new(PeerStats::new(key, facts, Arc::downgrade(&self.0)));
        self.0
            .peers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(stats.clone());
        PeerStatsEntry(stats)
    }
}

#[cfg(any(test, feature = "test-support"))]
impl PeerTable {
    /// List a synthetic outbound peer, for readers' tests in other crates (`test-support`
    /// feature, never enabled in release builds). The pool registers real peers at admission.
    pub fn register_synthetic(
        &self,
        addr: SocketAddrV4,
        min_piece: u64,
        max_piece: u64,
        client: PeerClient,
    ) -> SyntheticPeer {
        let entry = self.register(PeerFacts {
            addr,
            client,
            distance_from_source: 1,
            min_piece,
            max_piece,
            peer_unchoked: true,
        });
        entry
            .stats()
            .set_origin(PeerDirection::Outbound, PeerSource::Discovery);
        SyntheticPeer(entry)
    }
}

/// A synthetic table entry; dropping it removes the peer. See [`PeerTable::register_synthetic`].
#[cfg(any(test, feature = "test-support"))]
pub struct SyntheticPeer(PeerStatsEntry);

#[cfg(any(test, feature = "test-support"))]
impl SyntheticPeer {
    pub fn add_downloaded(&self, bytes: usize) {
        self.0.stats().add_downloaded(bytes);
    }
    pub fn add_uploaded(&self, bytes: usize) {
        self.0.stats().add_uploaded(bytes);
    }
    pub fn set_window(&self, min_piece: u64, max_piece: u64) {
        self.0.stats().set_window(min_piece, max_piece);
    }

    /// Count a frame as if the peer worker had received it.
    pub fn observe_received(&self, msg: &PeerMessage) {
        self.0.stats().observe_received(msg);
    }
}

/// One admitted peer's statistics; dropping it removes the peer from its table. One pointer,
/// so it adds 8 bytes to each pool peer's runtime.
pub(crate) struct PeerStatsEntry(Arc<PeerStats>);

impl PeerStatsEntry {
    pub(crate) fn stats(&self) -> &Arc<PeerStats> {
        &self.0
    }
}

impl Default for PeerStatsEntry {
    /// Statistics no table lists, for pool peers built outside the admission path (tests).
    fn default() -> Self {
        Self(Arc::new(PeerStats::new(
            0,
            PeerFacts {
                addr: SocketAddrV4::new([0, 0, 0, 0].into(), 0),
                client: PeerClient::default(),
                distance_from_source: -1,
                min_piece: 0,
                max_piece: 0,
                peer_unchoked: false,
            },
            Weak::new(),
        )))
    }
}

impl Drop for PeerStatsEntry {
    fn drop(&mut self) {
        if let Some(table) = self.0.table.upgrade() {
            let mut peers = table.peers.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(index) = peers.iter().position(|p| Arc::ptr_eq(p, &self.0)) {
                peers.swap_remove(index);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn facts(port: u16) -> PeerFacts {
        PeerFacts {
            addr: SocketAddrV4::new([192, 0, 2, 1].into(), port),
            client: PeerClient {
                version: Some(3),
                platform: None,
            },
            distance_from_source: 2,
            min_piece: 10,
            max_piece: 20,
            peer_unchoked: true,
        }
    }

    #[test]
    fn entries_join_update_and_leave_the_table() {
        let table = PeerTable::new();
        let first = table.register(facts(1));
        let second = table.register(facts(2));
        first.stats().add_downloaded(100);
        first.stats().add_downloaded(50);
        first.stats().add_uploaded(7);
        first.stats().observe_received(&PeerMessage::Have(25));
        first.stats().observe_received(&PeerMessage::Have(24));
        first.stats().observe_received(&PeerMessage::Interested);
        first.stats().set_am_unchoked(true);
        first
            .stats()
            .set_origin(PeerDirection::Inbound, PeerSource::Incoming);
        second.stats().observe_received(&PeerMessage::Choke);
        second.stats().observe_received(&PeerMessage::Unknown {
            id: 4,
            payload: [0, 0, 0, 0, 0, 0, 0, 40].to_vec(),
        });
        second.stats().set_window(30, 35);
        second.stats().observe_sent(&PeerMessage::Piece {
            index: 0,
            begin: 30,
            block: vec![0; 9],
        });
        second
            .stats()
            .set_origin(PeerDirection::Outbound, PeerSource::WarmCache);

        let mut rows = table.snapshot();
        rows.sort_by_key(|row| row.key);
        assert_eq!(rows.len(), 2);
        let row = &rows[0];
        assert_eq!(row.addr, Some(facts(1).addr));
        assert_eq!(row.direction, PeerDirection::Inbound);
        assert_eq!(row.source, Some(PeerSource::Incoming));
        assert_eq!(row.client.version, Some(3));
        assert_eq!(row.distance_from_source, Some(2));
        assert_eq!((row.min_piece, row.max_piece), (10, 25));
        assert_eq!((row.downloaded, row.uploaded), (150, 7));
        assert!(!row.peer_choking && row.peer_interested && !row.am_choking);
        let row = &rows[1];
        assert_eq!(row.direction, PeerDirection::Outbound);
        assert_eq!(row.source, Some(PeerSource::WarmCache));
        assert!(row.peer_choking && !row.peer_interested && row.am_choking);
        assert_eq!(
            (row.min_piece, row.max_piece),
            (30, 40),
            "a new window moves the lower bound; the upper bound never moves back"
        );
        assert_eq!(row.uploaded, 9);

        drop(first);
        let rows = table.snapshot();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].addr, Some(facts(2).addr));
        drop(second);
        assert!(table.snapshot().is_empty());
    }

    #[test]
    fn trailing_edge_frames_advance_the_lower_bound() {
        let table = PeerTable::new();
        let entry = table.register(facts(4));
        let trailing = |piece: u32| PeerMessage::Unknown {
            id: 10,
            payload: [[0; 4], piece.to_be_bytes()].concat(),
        };
        let bounds = || {
            let row = &table.snapshot()[0];
            (row.min_piece, row.max_piece)
        };
        // The frame carries `min_piece + 1`: the peer now holds 15..=20.
        entry.stats().observe_received(&trailing(16));
        assert_eq!(bounds(), (15, 20));
        // Never back, and malformed frames are ignored.
        entry.stats().observe_received(&trailing(12));
        entry.stats().observe_received(&PeerMessage::Unknown {
            id: 10,
            payload: vec![0, 0, 0, 30],
        });
        assert_eq!(bounds(), (15, 20));
        // An edge past the advertised head keeps the window ordered.
        entry.stats().observe_received(&trailing(26));
        assert_eq!(bounds(), (25, 25));
        entry.stats().observe_received(&trailing(0));
        assert_eq!(bounds(), (25, 25));
    }

    #[test]
    fn private_peers_are_redacted_and_detached_entries_are_unlisted() {
        let table = PeerTable::new();
        table.set_redacted(true);
        let _entry = table.register(PeerFacts {
            distance_from_source: -1,
            ..facts(3)
        });
        let rows = table.snapshot();
        assert_eq!(rows[0].addr, None);
        assert_eq!(rows[0].distance_from_source, None);
        assert_eq!(rows[0].source, None);
        let detached = PeerStatsEntry::default();
        detached.stats().add_downloaded(1);
        drop(detached);
        assert_eq!(table.snapshot().len(), 1);
    }
}
