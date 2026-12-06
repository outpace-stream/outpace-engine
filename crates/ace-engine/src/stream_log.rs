//! Bounded per-stream event log behind `GET /streams/{network}/{id}/log` (#706).
//!
//! Each stream keeps its recent events (lifecycle, phase changes, stalls, recoveries, upstream
//! reconnects, peer joins and drops) in a ring of at most [`LOG_CAPACITY`] entries. The log is
//! fed by the same sites that publish the live event feed's discrete events, so nothing is
//! instrumented twice:
//!
//! - `stream_started` and `stream_stopped` are recorded by the stream manager, always, when a
//!   session enters or leaves its map.
//! - Phase, stall, recovery and upstream-reconnect events come from the event feed's ticker,
//!   which compares ticks only while an `/events` subscriber is open; peer events only for the
//!   streams a subscriber named. A change made while nobody subscribes is not logged.
//!
//! Recording takes one uncontended std mutex and appends a small typed entry; it happens at
//! most a few times per second per stream, never per chunk. A log is allocated by the stream's
//! first `stream_started`, so a stream nobody started has none. Only a running session's log
//! takes new events: one that stopped is moved to a short retention list
//! ([`STOPPED_LOG_TTL`], at most [`STOPPED_LOG_CAPACITY`] logs) so a client can still read why
//! it ended, then freed. A new start of the same stream replaces its retained log.

use crate::events::StreamKey;
use crate::start_status::{StartError, StartPhase, START_ATTEMPT_TTL};
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::net::SocketAddrV4;
use std::sync::Mutex;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

/// Entries one stream's log keeps; older ones are dropped first.
pub const LOG_CAPACITY: usize = 200;
/// Stopped streams whose log is kept after their session left; the oldest goes first.
pub const STOPPED_LOG_CAPACITY: usize = 16;
/// How long a stopped stream's log stays readable: as long as `/status` reports its end.
pub const STOPPED_LOG_TTL: std::time::Duration = START_ATTEMPT_TTL;

/// One logged event, without its stream.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum LogEvent {
    Started,
    Stopped {
        reason: &'static str,
        error: Option<StartError>,
    },
    Phase {
        phase: StartPhase,
        previous: StartPhase,
    },
    Stalled {
        idle_ms: Option<u64>,
    },
    Recovered,
    UpstreamReconnect {
        count: u64,
        total: u64,
    },
    /// `address` is `None` in private peer mode, as on `/peers`.
    PeerJoined {
        address: Option<SocketAddrV4>,
    },
    PeerDropped {
        address: Option<SocketAddrV4>,
    },
    PeersChanged {
        joined: usize,
        dropped: usize,
    },
}

impl LogEvent {
    /// The event's `type`, the same name the live event feed uses.
    pub(crate) fn kind(&self) -> &'static str {
        match self {
            Self::Started => "stream_started",
            Self::Stopped { .. } => "stream_stopped",
            Self::Phase { .. } => "stream_phase",
            Self::Stalled { .. } => "stream_stalled",
            Self::Recovered => "stream_recovered",
            Self::UpstreamReconnect { .. } => "upstream_reconnect",
            Self::PeerJoined { .. } => "peer_joined",
            Self::PeerDropped { .. } => "peer_dropped",
            Self::PeersChanged { .. } => "peers_changed",
        }
    }

    fn fields(&self, object: &mut serde_json::Map<String, Value>) {
        let mut put = |name: &str, value: Value| {
            object.insert(name.into(), value);
        };
        match self {
            Self::Started | Self::Recovered => {}
            Self::Stopped { reason, error } => {
                put("reason", json!(reason));
                put("error", json!(error.as_ref().map(StartError::to_json)));
            }
            Self::Phase { phase, previous } => {
                put("phase", json!(phase.as_str()));
                put("previous", json!(previous.as_str()));
            }
            Self::Stalled { idle_ms } => put("idle_ms", json!(idle_ms)),
            Self::UpstreamReconnect { count, total } => {
                put("count", json!(count));
                put("total", json!(total));
            }
            Self::PeerJoined { address } | Self::PeerDropped { address } => {
                put("address", json!(address.map(|address| address.to_string())));
            }
            Self::PeersChanged { joined, dropped } => {
                put("joined", json!(joined));
                put("dropped", json!(dropped));
            }
        }
    }
}

#[derive(Clone, Debug)]
struct Entry {
    seq: u64,
    at_ms: u64,
    event: LogEvent,
}

impl Entry {
    fn to_json(&self) -> Value {
        let mut object = serde_json::Map::new();
        object.insert("seq".into(), json!(self.seq));
        object.insert("at_ms".into(), json!(self.at_ms));
        object.insert("type".into(), json!(self.event.kind()));
        self.event.fields(&mut object);
        Value::Object(object)
    }
}

#[derive(Default)]
struct StreamLog {
    entries: VecDeque<Entry>,
    /// The seq of the newest entry the cap dropped (0 when none was).
    dropped_through: u64,
}

impl StreamLog {
    fn push(&mut self, entry: Entry) {
        if self.entries.len() >= LOG_CAPACITY {
            if let Some(oldest) = self.entries.pop_front() {
                self.dropped_through = oldest.seq;
            }
        }
        self.entries.push_back(entry);
    }
}

#[derive(Default)]
struct Logs {
    /// The last seq handed out, engine-wide, so `since` stays valid across a restart.
    seq: u64,
    running: HashMap<StreamKey, StreamLog>,
    /// Logs of stopped streams, oldest first, with when they stopped.
    stopped: VecDeque<(StreamKey, Instant, StreamLog)>,
}

impl Logs {
    fn prune(&mut self, now: Instant) {
        self.stopped
            .retain(|(_, at, _)| now.saturating_duration_since(*at) < STOPPED_LOG_TTL);
    }

    fn entry(&mut self, event: LogEvent) -> Entry {
        self.seq += 1;
        let at_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |since| {
                u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
            });
        Entry {
            seq: self.seq,
            at_ms,
            event,
        }
    }
}

/// A read of one stream's log.
#[derive(Debug)]
pub(crate) struct LogRead {
    /// Entries with a seq above the requested one, oldest first.
    entries: Vec<Entry>,
    /// The newest seq in the log (0 when empty), for the next `since`.
    pub(crate) last_seq: u64,
    /// True when the cap dropped entries newer than the requested seq.
    pub(crate) truncated: bool,
    /// True while the stream's session is running; false for a retained stopped log.
    pub(crate) running: bool,
}

impl LogRead {
    pub(crate) fn entries_json(&self) -> Vec<Value> {
        self.entries.iter().map(Entry::to_json).collect()
    }
}

/// Every stream's log. Owned by the [`StreamManager`](crate::manager::StreamManager).
#[derive(Default)]
pub(crate) struct StreamLogs {
    logs: Mutex<Logs>,
}

impl StreamLogs {
    fn lock(&self) -> std::sync::MutexGuard<'_, Logs> {
        self.logs.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// A session for `key` entered the manager's map: start a fresh log with `stream_started`,
    /// replacing any log retained from an earlier session of the same stream.
    pub(crate) fn started(&self, key: &StreamKey) {
        let mut logs = self.lock();
        logs.stopped.retain(|(stopped, _, _)| stopped != key);
        let entry = logs.entry(LogEvent::Started);
        let mut log = StreamLog::default();
        log.push(entry);
        logs.running.insert(key.clone(), log);
    }

    /// Append an event to the log of `key`'s running session. A stream with no running log
    /// (one that already stopped, or was never started) records nothing.
    pub(crate) fn record(&self, key: &StreamKey, event: LogEvent) {
        let mut logs = self.lock();
        if !logs.running.contains_key(key) {
            return;
        }
        let entry = logs.entry(event);
        if let Some(log) = logs.running.get_mut(key) {
            log.push(entry);
        }
    }

    /// `key`'s session left the manager's map: append `stream_stopped` and retain the log for
    /// [`STOPPED_LOG_TTL`].
    pub(crate) fn stopped(&self, key: &StreamKey, reason: &'static str, error: Option<StartError>) {
        self.stopped_at(key, reason, error, Instant::now());
    }

    fn stopped_at(
        &self,
        key: &StreamKey,
        reason: &'static str,
        error: Option<StartError>,
        now: Instant,
    ) {
        let mut logs = self.lock();
        logs.prune(now);
        let entry = logs.entry(LogEvent::Stopped { reason, error });
        let mut log = logs.running.remove(key).unwrap_or_default();
        log.push(entry);
        logs.stopped.retain(|(stopped, _, _)| stopped != key);
        if logs.stopped.len() >= STOPPED_LOG_CAPACITY {
            logs.stopped.pop_front();
        }
        logs.stopped.push_back((key.clone(), now, log));
    }

    /// Entries of `key` with a seq above `since`, from its running log or its retained stopped
    /// one; `None` when it has neither.
    pub(crate) fn read(&self, key: &StreamKey, since: u64) -> Option<LogRead> {
        self.read_at(key, since, Instant::now())
    }

    fn read_at(&self, key: &StreamKey, since: u64, now: Instant) -> Option<LogRead> {
        let mut logs = self.lock();
        logs.prune(now);
        let (log, running) = match logs.running.get(key) {
            Some(log) => (log, true),
            None => (
                logs.stopped
                    .iter()
                    .rev()
                    .find(|(stopped, _, _)| stopped == key)
                    .map(|(_, _, log)| log)?,
                false,
            ),
        };
        Some(LogRead {
            entries: log
                .entries
                .iter()
                .filter(|entry| entry.seq > since)
                .cloned()
                .collect(),
            last_seq: log.entries.back().map_or(0, |entry| entry.seq),
            truncated: log.dropped_through > since,
            running,
        })
    }

    /// Running and retained stopped logs currently held.
    #[cfg(test)]
    pub(crate) fn held(&self) -> (usize, usize) {
        let logs = self.lock();
        (logs.running.len(), logs.stopped.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn key(id: &str) -> StreamKey {
        ("ace".into(), id.into())
    }

    fn kinds(read: &LogRead) -> Vec<&'static str> {
        read.entries
            .iter()
            .map(|entry| entry.event.kind())
            .collect()
    }

    #[test]
    fn nothing_is_held_until_a_stream_starts() {
        let logs = StreamLogs::default();
        logs.record(&key("a"), LogEvent::Recovered);
        assert_eq!(logs.held(), (0, 0));
        assert!(logs.read(&key("a"), 0).is_none());
        assert_eq!(logs.lock().seq, 0, "an unrecorded event takes no seq");
    }

    #[test]
    fn a_started_stream_logs_only_what_happens() {
        let logs = StreamLogs::default();
        logs.started(&key("a"));
        let read = logs.read(&key("a"), 0).unwrap();
        assert_eq!(kinds(&read), ["stream_started"]);
        assert!(read.running);
        // Reads record nothing.
        assert_eq!(logs.read(&key("a"), 0).unwrap().last_seq, read.last_seq);
    }

    #[test]
    fn the_cap_drops_the_oldest_entries_and_keeps_order() {
        let logs = StreamLogs::default();
        logs.started(&key("a"));
        for total in 0..(LOG_CAPACITY as u64 * 3) {
            logs.record(&key("a"), LogEvent::UpstreamReconnect { count: 1, total });
        }
        let read = logs.read(&key("a"), 0).unwrap();
        assert_eq!(read.entries.len(), LOG_CAPACITY);
        let seqs: Vec<u64> = read.entries.iter().map(|entry| entry.seq).collect();
        assert!(seqs.windows(2).all(|pair| pair[1] == pair[0] + 1));
        assert_eq!(read.last_seq, *seqs.last().unwrap());
        assert_eq!(
            read.entries.last().unwrap().event,
            LogEvent::UpstreamReconnect {
                count: 1,
                total: LOG_CAPACITY as u64 * 3 - 1
            }
        );
        assert!(read.truncated);
        // A client that read up to the newest dropped entry missed nothing.
        let oldest = seqs[0];
        assert!(!logs.read(&key("a"), oldest - 1).unwrap().truncated);
        assert!(logs.read(&key("a"), oldest - 2).unwrap().truncated);
    }

    #[test]
    fn since_returns_only_newer_entries() {
        let logs = StreamLogs::default();
        logs.started(&key("a"));
        logs.started(&key("b"));
        logs.record(&key("a"), LogEvent::Recovered);
        let first = logs.read(&key("a"), 0).unwrap();
        assert_eq!(kinds(&first), ["stream_started", "stream_recovered"]);
        logs.record(
            &key("a"),
            LogEvent::Stalled {
                idle_ms: Some(10_000),
            },
        );
        let next = logs.read(&key("a"), first.last_seq).unwrap();
        assert_eq!(kinds(&next), ["stream_stalled"]);
        assert!(!next.truncated);
        let none = logs.read(&key("a"), next.last_seq).unwrap();
        assert!(none.entries.is_empty());
        assert_eq!(none.last_seq, next.last_seq);
        // Another stream's events never appear.
        assert_eq!(kinds(&logs.read(&key("b"), 0).unwrap()), ["stream_started"]);
    }

    #[test]
    fn a_stopped_log_is_retained_for_the_ttl_then_freed() {
        let logs = StreamLogs::default();
        let start = Instant::now();
        logs.started(&key("a"));
        logs.stopped_at(&key("a"), "idle", None, start);
        assert_eq!(logs.held(), (0, 1));
        let read = logs.read_at(&key("a"), 0, start).unwrap();
        assert_eq!(kinds(&read), ["stream_started", "stream_stopped"]);
        assert!(!read.running);
        // A stopped stream takes no more events.
        logs.record(&key("a"), LogEvent::Recovered);
        assert_eq!(logs.read_at(&key("a"), 0, start).unwrap().entries.len(), 2);
        assert!(logs
            .read_at(
                &key("a"),
                0,
                start + STOPPED_LOG_TTL - Duration::from_millis(1)
            )
            .is_some());
        assert!(logs
            .read_at(&key("a"), 0, start + STOPPED_LOG_TTL)
            .is_none());
        assert_eq!(logs.held(), (0, 0));
    }

    #[test]
    fn retained_stopped_logs_are_bounded() {
        let logs = StreamLogs::default();
        let now = Instant::now();
        for n in 0..(STOPPED_LOG_CAPACITY + 5) {
            let key = key(&n.to_string());
            logs.started(&key);
            logs.stopped_at(&key, "stopped", None, now);
        }
        assert_eq!(logs.held(), (0, STOPPED_LOG_CAPACITY));
        assert!(logs.read_at(&key("0"), 0, now).is_none());
        let newest = (STOPPED_LOG_CAPACITY + 4).to_string();
        assert!(logs.read_at(&key(&newest), 0, now).is_some());
    }

    #[test]
    fn a_restart_replaces_the_retained_log_and_keeps_seq_increasing() {
        let logs = StreamLogs::default();
        logs.started(&key("a"));
        logs.stopped(&key("a"), "source_ended", None);
        let before = logs.read(&key("a"), 0).unwrap().last_seq;
        logs.started(&key("a"));
        assert_eq!(logs.held(), (1, 0));
        let read = logs.read(&key("a"), before).unwrap();
        assert_eq!(kinds(&read), ["stream_started"]);
        assert!(read.entries[0].seq > before);
        assert_eq!(
            read.entries.len(),
            logs.read(&key("a"), 0).unwrap().entries.len()
        );
    }

    #[test]
    fn entries_serialize_type_time_and_payload() {
        let logs = StreamLogs::default();
        logs.started(&key("a"));
        logs.record(
            &key("a"),
            LogEvent::PeerJoined {
                address: Some("192.0.2.7:8621".parse().unwrap()),
            },
        );
        logs.record(&key("a"), LogEvent::PeerDropped { address: None });
        logs.record(
            &key("a"),
            LogEvent::Phase {
                phase: StartPhase::Playing,
                previous: StartPhase::Buffering,
            },
        );
        let json = logs.read(&key("a"), 1).unwrap().entries_json();
        assert_eq!(json[0]["type"], "peer_joined");
        assert_eq!(json[0]["address"], "192.0.2.7:8621");
        assert!(json[0]["at_ms"].as_u64().unwrap() > 0);
        assert_eq!(json[1]["address"], Value::Null);
        assert_eq!(json[2]["phase"], "playing");
        assert_eq!(json[2]["previous"], "buffering");
    }
}
