//! Per-peer statistics of one live session's upstream pool (#700), read by the HTTP layer.
//!
//! The pool actor and each peer worker update relaxed atomics where they already handle the
//! matching event; nothing on the receive path takes a lock, allocates or spawns. The membership
//! list is locked only when a pool peer is admitted or dropped, and when a reader snapshots it.
//! It holds at most one entry per active upstream, so it is bounded by the pool size.
//!
//! Under the same lock, admission and drop also note the change in a fixed-size journal of
//! [`PEER_JOURNAL_CAPACITY`] entries plus two counters, which the engine's stream log drains
//! about once a second ([`PeerTable::drain_changes`]). Writing it copies one small entry or
//! bumps a counter: no allocation, no extra lock.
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

/// Membership changes a table's journal holds between two drains; further changes are only
/// counted.
pub const PEER_JOURNAL_CAPACITY: usize = 16;

/// One peer joining or leaving a table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PeerChange {
    /// True when the peer was admitted, false when it was dropped.
    pub joined: bool,
    /// `None` under a private peer policy, as in [`PeerSnapshot`].
    pub addr: Option<SocketAddrV4>,
}

/// The membership changes since the last drain: the first [`PEER_JOURNAL_CAPACITY`] in order,
/// and the count of every join and drop, so a burst larger than the journal is still summed.
#[derive(Clone, Debug)]
pub struct PeerChanges {
    changes: [PeerChange; PEER_JOURNAL_CAPACITY],
    len: usize,
    joined: usize,
    dropped: usize,
}

impl Default for PeerChanges {
    fn default() -> Self {
        Self {
            changes: [PeerChange {
                joined: false,
                addr: None,
            }; PEER_JOURNAL_CAPACITY],
            len: 0,
            joined: 0,
            dropped: 0,
        }
    }
}

impl PeerChanges {
    /// Note one change: kept in order while the journal has room, counted either way.
    pub fn record(&mut self, change: PeerChange) {
        if let Some(slot) = self.changes.get_mut(self.len) {
            *slot = change;
            self.len += 1;
        }
        let counter = if change.joined {
            &mut self.joined
        } else {
            &mut self.dropped
        };
        *counter = counter.saturating_add(1);
    }

    /// The changes kept, oldest first; all of them unless [`overflowed`](Self::overflowed).
    pub fn changes(&self) -> &[PeerChange] {
        &self.changes[..self.len]
    }

    /// Peers admitted since the last drain.
    pub fn joined(&self) -> usize {
        self.joined
    }

    /// Peers dropped since the last drain.
    pub fn dropped(&self) -> usize {
        self.dropped
    }

    /// True when more changes happened than the journal keeps.
    pub fn overflowed(&self) -> bool {
        self.joined.saturating_add(self.dropped) > self.len
    }

    pub fn clear(&mut self) {
        self.len = 0;
        self.joined = 0;
        self.dropped = 0;
    }
}

#[derive(Default)]
struct Membership {
    peers: Vec<Arc<PeerStats>>,
    /// Changes since the last [`PeerTable::drain_changes`], with unredacted addresses.
    journal: PeerChanges,
}

#[derive(Default)]
struct TableInner {
    next_key: AtomicU64,
    /// Set under a private peer policy: endpoints are never exposed.
    redact: AtomicBool,
    membership: Mutex<Membership>,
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
        let membership = self.0.membership.lock().unwrap_or_else(|e| e.into_inner());
        // Read under the membership lock: a snapshot that sees a private session's peer also
        // sees the redaction the pool set before registering it.
        let redact = self.0.redact.load(Ordering::Relaxed);
        membership
            .peers
            .iter()
            .map(|peer| peer.snapshot(now, redact))
            .collect()
    }

    /// Move the membership changes since the previous drain into `out`, replacing what it
    /// held, and start a new journal. Addresses are redacted under a private peer policy, as
    /// in [`snapshot`](Self::snapshot). Locks the membership list for a fixed-size copy.
    pub fn drain_changes(&self, out: &mut PeerChanges) {
        out.clear();
        let redact = {
            let mut membership = self.0.membership.lock().unwrap_or_else(|e| e.into_inner());
            std::mem::swap(&mut membership.journal, out);
            self.0.redact.load(Ordering::Relaxed)
        };
        if redact {
            for change in &mut out.changes[..out.len] {
                change.addr = None;
            }
        }
    }

    /// Hide every endpoint from snapshots, for sessions under a private peer policy.
    pub(crate) fn set_redacted(&self, redact: bool) {
        self.0.redact.store(redact, Ordering::Relaxed);
    }

    pub(crate) fn register(&self, facts: PeerFacts) -> PeerStatsEntry {
        let key = self.0.next_key.fetch_add(1, Ordering::Relaxed);
        let stats = Arc::new(PeerStats::new(key, facts, Arc::downgrade(&self.0)));
        let mut membership = self.0.membership.lock().unwrap_or_else(|e| e.into_inner());
        membership.peers.push(stats.clone());
        membership.journal.record(PeerChange {
            joined: true,
            addr: Some(facts.addr),
        });
        drop(membership);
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
            let mut membership = table.membership.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(index) = membership
                .peers
                .iter()
                .position(|p| Arc::ptr_eq(p, &self.0))
            {
                membership.peers.swap_remove(index);
                membership.journal.record(PeerChange {
                    joined: false,
                    addr: Some(self.0.facts.addr),
                });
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

    #[test]
    fn the_journal_keeps_changes_in_order_and_counts_overflow() {
        let table = PeerTable::new();
        let first = table.register(facts(1));
        let second = table.register(facts(2));
        drop(first);
        let mut changes = PeerChanges::default();
        table.drain_changes(&mut changes);
        let addr = |port| Some(facts(port).addr);
        assert_eq!(
            changes.changes(),
            [
                PeerChange {
                    joined: true,
                    addr: addr(1)
                },
                PeerChange {
                    joined: true,
                    addr: addr(2)
                },
                PeerChange {
                    joined: false,
                    addr: addr(1)
                },
            ]
        );
        assert_eq!((changes.joined(), changes.dropped()), (2, 1));
        assert!(!changes.overflowed());
        // Drained: the next drain starts empty.
        table.drain_changes(&mut changes);
        assert!(changes.changes().is_empty());
        assert_eq!((changes.joined(), changes.dropped()), (0, 0));

        let burst: Vec<PeerStatsEntry> = (0..PEER_JOURNAL_CAPACITY as u16 + 5)
            .map(|port| table.register(facts(port + 10)))
            .collect();
        drop(burst);
        table.drain_changes(&mut changes);
        assert!(changes.overflowed());
        assert_eq!(changes.changes().len(), PEER_JOURNAL_CAPACITY);
        assert_eq!(
            (changes.joined(), changes.dropped()),
            (PEER_JOURNAL_CAPACITY + 5, PEER_JOURNAL_CAPACITY + 5)
        );
        drop(second);
        // Detached statistics never reach a journal.
        drop(PeerStatsEntry::default());
        table.drain_changes(&mut changes);
        assert_eq!((changes.joined(), changes.dropped()), (0, 1));
    }

    #[test]
    fn drained_changes_of_a_private_table_are_redacted() {
        let table = PeerTable::new();
        table.set_redacted(true);
        drop(table.register(facts(1)));
        let mut changes = PeerChanges::default();
        table.drain_changes(&mut changes);
        assert_eq!(
            changes.changes(),
            [
                PeerChange {
                    joined: true,
                    addr: None
                },
                PeerChange {
                    joined: false,
                    addr: None
                },
            ]
        );
    }

    /// Bounded admission benchmark: register and drop one peer against a table already holding
    /// a full pool, the membership work the pool does per admitted peer. The journal is drained
    /// every `DRAIN_EVERY` rounds (two changes each), as the stream log's sampler drains it, so
    /// every change takes the journal's normal write path and never only its overflow count. Run
    /// with
    /// `cargo test --release --locked -p ace-swarm peer_admission_measurement -- --ignored --nocapture`.
    #[test]
    #[ignore]
    fn peer_admission_measurement() {
        const POOL: u16 = 40;
        const ROUNDS: u32 = 200_000;
        /// A register and a drop are two changes, so 8 rounds fill the journal exactly.
        const DRAIN_EVERY: u32 = (PEER_JOURNAL_CAPACITY / 2) as u32;
        let table = PeerTable::new();
        let _pool: Vec<PeerStatsEntry> =
            (0..POOL).map(|port| table.register(facts(port))).collect();
        let mut changes = PeerChanges::default();
        for trial in 1..=3 {
            table.drain_changes(&mut changes);
            let start = Instant::now();
            for round in 0..ROUNDS {
                let entry = table.register(facts(POOL + (round % 1000) as u16));
                std::hint::black_box(&entry);
                drop(entry);
                if (round + 1) % DRAIN_EVERY == 0 {
                    table.drain_changes(&mut changes);
                    debug_assert!(!changes.overflowed());
                    std::hint::black_box(&changes);
                }
            }
            let seconds = start.elapsed().as_secs_f64();
            println!(
                "{{\"trial\":{trial},\"admissions\":{ROUNDS},\"pool\":{POOL},\"seconds\":{seconds:.6},\"ns_per_admission\":{:.1}}}",
                seconds * 1e9 / f64::from(ROUNDS)
            );
        }
    }
}
