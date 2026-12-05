//! Per-peer statistics of one live session's upstream pool (#700), read by the HTTP layer.
//!
//! The pool actor and each peer worker update relaxed atomics where they already handle the
//! matching event; nothing on the receive path takes a lock, allocates or spawns. The membership
//! list is locked only when a pool peer is admitted or dropped, and when a reader snapshots it.
//! It holds at most one entry per active upstream, so it is bounded by the pool size.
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
    connected_at: Instant,
    downloaded: AtomicU64,
    uploaded: AtomicU64,
    max_piece: AtomicU64,
    flags: AtomicU8,
    origin: AtomicU8,
}

impl PeerStats {
    fn new(key: u64, facts: PeerFacts) -> Self {
        Self {
            key,
            facts,
            connected_at: Instant::now(),
            downloaded: AtomicU64::new(0),
            uploaded: AtomicU64::new(0),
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

    #[inline]
    pub(crate) fn set_max_piece(&self, piece: u64) {
        self.max_piece.store(piece, Ordering::Relaxed);
    }

    #[inline]
    fn set_flag(&self, flag: u8, on: bool) {
        if on {
            self.flags.fetch_or(flag, Ordering::Relaxed);
        } else {
            self.flags.fetch_and(!flag, Ordering::Relaxed);
        }
    }

    pub(crate) fn set_peer_unchoked(&self, on: bool) {
        self.set_flag(PEER_UNCHOKED, on);
    }

    pub(crate) fn set_peer_interested(&self, on: bool) {
        self.set_flag(PEER_INTERESTED, on);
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
            min_piece: facts.min_piece,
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
        let redact = self.0.redact.load(Ordering::Relaxed);
        let peers = self.0.peers.lock().unwrap_or_else(|e| e.into_inner());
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
        let stats = Arc::new(PeerStats::new(key, facts));
        self.0
            .peers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(stats.clone());
        PeerStatsEntry {
            stats,
            table: Arc::downgrade(&self.0),
        }
    }
}

impl PeerTable {
    /// List a synthetic outbound peer, for readers' tests in other crates. Not used by the
    /// engine; the pool registers real peers at admission.
    #[doc(hidden)]
    pub fn register_synthetic(
        &self,
        addr: SocketAddrV4,
        min_piece: u64,
        max_piece: u64,
    ) -> SyntheticPeer {
        let entry = self.register(PeerFacts {
            addr,
            client: PeerClient::default(),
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
#[doc(hidden)]
pub struct SyntheticPeer(PeerStatsEntry);

impl SyntheticPeer {
    pub fn add_downloaded(&self, bytes: usize) {
        self.0.stats().add_downloaded(bytes);
    }
    pub fn add_uploaded(&self, bytes: usize) {
        self.0.stats().add_uploaded(bytes);
    }
}

/// One admitted peer's statistics; dropping it removes the peer from its table.
pub(crate) struct PeerStatsEntry {
    stats: Arc<PeerStats>,
    table: Weak<TableInner>,
}

impl PeerStatsEntry {
    pub(crate) fn stats(&self) -> &Arc<PeerStats> {
        &self.stats
    }
}

impl Default for PeerStatsEntry {
    /// Statistics no table lists, for pool peers built outside the admission path (tests).
    fn default() -> Self {
        Self {
            stats: Arc::new(PeerStats::new(
                0,
                PeerFacts {
                    addr: SocketAddrV4::new([0, 0, 0, 0].into(), 0),
                    client: PeerClient::default(),
                    distance_from_source: -1,
                    min_piece: 0,
                    max_piece: 0,
                    peer_unchoked: false,
                },
            )),
            table: Weak::new(),
        }
    }
}

impl Drop for PeerStatsEntry {
    fn drop(&mut self) {
        if let Some(table) = self.table.upgrade() {
            let mut peers = table.peers.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(index) = peers.iter().position(|p| Arc::ptr_eq(p, &self.stats)) {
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
        first.stats().set_max_piece(25);
        first.stats().set_peer_interested(true);
        first.stats().set_am_unchoked(true);
        first
            .stats()
            .set_origin(PeerDirection::Inbound, PeerSource::Incoming);
        second.stats().set_peer_unchoked(false);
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

        drop(first);
        let rows = table.snapshot();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].addr, Some(facts(2).addr));
        drop(second);
        assert!(table.snapshot().is_empty());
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
