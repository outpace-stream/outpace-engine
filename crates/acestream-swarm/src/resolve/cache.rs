//! Keep content IDs and verified swarm descriptors in separate key spaces.

use crate::types::StreamInfo;
use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// A small TTL cache of resolved `content-id → StreamInfo` so repeated `open()`s of the same
/// stream don't re-fetch metadata.
pub struct ResolveCache {
    entries: Mutex<HashMap<String, (StreamInfo, Instant)>>,
    ttl: Duration,
}

impl ResolveCache {
    pub fn new(ttl: Duration) -> Self {
        ResolveCache {
            entries: Mutex::new(HashMap::new()),
            ttl,
        }
    }

    /// Return a cached, unexpired `StreamInfo` for `key`, if any.
    pub fn get(&self, key: &str) -> Option<StreamInfo> {
        let map = self.entries.lock().unwrap();
        map.get(key)
            .and_then(|(info, at)| (at.elapsed() < self.ttl).then(|| info.clone()))
    }

    /// Store `info` under `key` with the current time.
    pub fn put(&self, key: &str, info: StreamInfo) {
        self.entries
            .lock()
            .unwrap()
            .insert(key.to_string(), (info, Instant::now()));
    }
}

/// Verified live descriptors keyed by their swarm infohash (issue #164).
///
/// Deliberately separate from [`ResolveCache`], which is keyed by the content-id *string*:
/// content ids and infohashes share the 40-hex space, so a shared map could hand one kind of
/// id's entry to a lookup of the other. Every entry here is keyed by its own `info.infohash`,
/// which [`super::stream_info_from_transport`] computed from the same descriptor that supplied the
/// geometry and pubkey. The swarm infohash commits to `piece_length`, `chunk_length` and
/// `pubkey` (see [`acestream_wire::infohash::infohash_of_decoded_transport`]), so an entry can neither pair an infohash with
/// another stream's geometry nor go stale. Entries therefore carry no TTL; the index is bounded
/// by evicting the least recently stored entry once `capacity` is reached.
pub struct InfohashIndex {
    entries: Mutex<VecDeque<StreamInfo>>,
    capacity: usize,
}

impl InfohashIndex {
    /// An empty index holding at most `capacity` descriptors (at least one).
    pub fn new(capacity: usize) -> Self {
        InfohashIndex {
            entries: Mutex::new(VecDeque::new()),
            capacity: capacity.max(1),
        }
    }

    /// Record a verified descriptor under `info.infohash`, replacing any previous entry for that
    /// infohash and evicting the least recently stored entry when full.
    pub fn put(&self, info: StreamInfo) {
        let mut entries = self.entries.lock().unwrap();
        entries.retain(|e| e.infohash != info.infohash);
        if entries.len() >= self.capacity {
            entries.pop_front();
        }
        entries.push_back(info);
    }

    /// The verified descriptor stored for `infohash`, if any.
    pub fn get(&self, infohash: &[u8; 20]) -> Option<StreamInfo> {
        self.entries
            .lock()
            .unwrap()
            .iter()
            .find(|e| &e.infohash == infohash)
            .cloned()
    }
}
