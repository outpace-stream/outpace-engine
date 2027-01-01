use std::net::SocketAddrV4;
use std::time::Duration;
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
    /// engine version code (`v`).
    pub version: Option<i64>,
    /// platform code (`platform`).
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
    /// The first and last piece the peer advertises; `None` when it advertises none.
    pub window: Option<(u64, u64)>,
    pub peer_choking: bool,
    pub peer_interested: bool,
    pub am_choking: bool,
    /// Received piece-message payload bytes.
    pub downloaded: u64,
    /// Media bytes queued to the peer by reciprocal serving.
    pub uploaded: u64,
    pub connected_for: Duration,
    /// EWMA request-to-completion time for clean unhedged live pieces in milliseconds, or `None`
    /// before this peer has completed one.
    pub delivery_ms: Option<u64>,
    /// Consecutive request timeouts without a new chunk from this peer.
    pub unanswered_timeouts: u32,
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

    pub fn redact_addresses(&mut self) {
        for change in &mut self.changes[..self.len] {
            change.addr = None;
        }
    }

    pub fn clear(&mut self) {
        self.len = 0;
        self.joined = 0;
        self.dropped = 0;
    }
}
