//! Bounded per-stream event log behind `GET /streams/{network}/{id}/log` (#706).
//!
//! Each stream keeps its recent events (lifecycle, phase changes, stalls, recoveries, upstream
//! reconnects, peer joins and drops). Stream events and peer events have separate rings of
//! [`STREAM_EVENT_CAPACITY`] and [`PEER_EVENT_CAPACITY`] entries, merged by seq on read, so a
//! burst of peer churn never evicts a stall or a phase change.
//!
//! Where the events come from:
//!
//! - `stream_started` and `stream_stopped` are recorded by the stream manager when a session
//!   enters or leaves its map.
//! - Everything else is found by one sampler task, owned by [`StreamLogs`], which runs only
//!   while at least one stream is running: it starts with the first running log and exits when
//!   the last one stops. Once per [`SAMPLE_INTERVAL`] it reads, for each running session, the
//!   inputs of its phase (output started, output idle time, source ended, peer count), its
//!   upstream reconnect counter, and the peer table's membership journal, and compares them
//!   with the previous sample. That is a few atomic loads and one short, uncontended lock per
//!   session (the peer table's membership lock, to drain its journal), then one lock of the
//!   logs for every session at once. It allocates nothing in steady state, builds no JSON and
//!   touches nothing on the media or peer-wire path. It does not depend on `/events`: the
//!   log records the same events whether or not anyone subscribes to the feed.
//!
//! A log is allocated by the stream's `stream_started`, so a stream nobody started has none.
//! Only a running session's log takes new events: one that stopped is moved to a short
//! retention list ([`STOPPED_LOG_TTL`], at most [`STOPPED_LOG_CAPACITY`] logs) so a client can
//! still read why it ended, then freed. A new start of the same stream replaces its retained
//! log. Each log remembers which session it belongs to, so a sample of a session that was
//! replaced meanwhile is discarded rather than written into its successor's log.

use crate::events::StreamKey;
use crate::session::StreamSession;
use crate::start_status::{StartError, StartPhase, OUTPUT_STALL_AFTER, START_ATTEMPT_TTL};
use ace_swarm::live_session::PeerChanges;
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::net::SocketAddrV4;
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Stream events (lifecycle, phase, stall, recovery, reconnect) one log keeps.
pub const STREAM_EVENT_CAPACITY: usize = 150;
/// Peer events (joins, drops, summaries) one log keeps, apart from its stream events.
pub const PEER_EVENT_CAPACITY: usize = 50;
/// Entries one stream's log keeps in all; the oldest of each kind is dropped first.
pub const LOG_CAPACITY: usize = STREAM_EVENT_CAPACITY + PEER_EVENT_CAPACITY;
/// Stopped streams whose log is kept after their session left; the oldest goes first.
pub const STOPPED_LOG_CAPACITY: usize = 16;
/// How long a stopped stream's log stays readable: as long as `/status` reports its end.
pub const STOPPED_LOG_TTL: Duration = START_ATTEMPT_TTL;
/// How often the sampler compares each running session with its previous sample.
pub const SAMPLE_INTERVAL: Duration = Duration::from_secs(1);
/// Peer joins and drops of one stream in one sample logged as separate events; more become one
/// `peers_changed` summary. The same limit as the live event feed's.
pub const PEER_EVENT_LIMIT: usize = ace_swarm::live_session::PEER_JOURNAL_CAPACITY;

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

    fn is_peer(&self) -> bool {
        matches!(
            self,
            Self::PeerJoined { .. } | Self::PeerDropped { .. } | Self::PeersChanged { .. }
        )
    }

    /// The event's own fields, as the log and the live event feed serialize them.
    pub(crate) fn fields(&self, object: &mut serde_json::Map<String, Value>) {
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

/// What is compared between two samples of one running session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct StreamState {
    pub(crate) phase: StartPhase,
    pub(crate) stalled: bool,
    pub(crate) idle_ms: Option<u64>,
    pub(crate) upstream_reconnects: u64,
}

impl StreamState {
    /// Where every session starts: connecting, with nothing reconnected yet.
    pub(crate) const START: Self = Self {
        phase: StartPhase::Connecting,
        stalled: false,
        idle_ms: None,
        upstream_reconnects: 0,
    };

    pub(crate) fn of(phase: StartPhase, idle: Option<Duration>, upstream_reconnects: u64) -> Self {
        Self {
            phase,
            stalled: output_stalled(phase, idle),
            idle_ms: idle.map(|idle| u64::try_from(idle.as_millis()).unwrap_or(u64::MAX)),
            upstream_reconnects,
        }
    }
}

/// The events between two states of one session, in order: phase, stall or recovery, reconnect.
pub(crate) fn stream_changes(
    before: &StreamState,
    now: &StreamState,
    mut emit: impl FnMut(LogEvent),
) {
    if before.phase != now.phase {
        emit(LogEvent::Phase {
            phase: now.phase,
            previous: before.phase,
        });
    }
    match (before.stalled, now.stalled) {
        (false, true) => emit(LogEvent::Stalled {
            idle_ms: now.idle_ms,
        }),
        // Only media flowing again is a recovery: a stalled stream that ends is not.
        (true, false) if now.phase == StartPhase::Playing => emit(LogEvent::Recovered),
        _ => {}
    }
    if now.upstream_reconnects > before.upstream_reconnects {
        emit(LogEvent::UpstreamReconnect {
            count: now.upstream_reconnects - before.upstream_reconnects,
            total: now.upstream_reconnects,
        });
    }
}

/// A playing session whose source is still open but has published nothing for
/// [`OUTPUT_STALL_AFTER`] (for example when every upstream peer is gone).
pub(crate) fn output_stalled(phase: StartPhase, idle: Option<Duration>) -> bool {
    phase == StartPhase::Playing && idle.is_some_and(|idle| idle >= OUTPUT_STALL_AFTER)
}

/// Phase of a running session with `peers` connected upstreams: `failed` when audio
/// normalization failed, `ended` once its source stopped producing (it leaves the manager
/// shortly after), `playing` once media has left the session, `buffering` while connected peers
/// have not produced output yet, `connecting` before any peer connects. A normalization failure
/// after output started reports `playing` until the source ends.
pub(crate) fn session_phase(
    session: &StreamSession,
    peers: u32,
) -> (StartPhase, Option<StartError>) {
    let failure = session
        .playback_state()
        .and_then(|state| match state.snapshot().phase {
            crate::audio_normalize::PlaybackPhase::Failed(reason) => Some(reason),
            _ => None,
        });
    let source_ended = session.source_ended();
    if let Some(reason) = failure {
        if source_ended || !session.output_started() {
            return (
                StartPhase::Failed,
                Some(StartError::from_normalization(reason)),
            );
        }
    }
    if source_ended {
        return (StartPhase::Ended, None);
    }
    if session.output_started() {
        return (StartPhase::Playing, None);
    }
    let phase = if peers > 0 {
        StartPhase::Buffering
    } else {
        StartPhase::Connecting
    };
    (phase, None)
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

/// One bounded ring of entries.
#[derive(Default)]
struct Ring {
    entries: VecDeque<Entry>,
    /// The seq of the newest entry the cap dropped (0 when none was).
    dropped_through: u64,
}

impl Ring {
    fn push(&mut self, entry: Entry, capacity: usize) {
        if self.entries.len() >= capacity {
            if let Some(oldest) = self.entries.pop_front() {
                self.dropped_through = oldest.seq;
            }
        }
        self.entries.push_back(entry);
    }
}

struct StreamLog {
    /// Distinct for every log the engine creates, so a sample finds the log it was taken for.
    id: u64,
    /// The session this log belongs to. Weak, so the log never keeps a session alive.
    session: Weak<StreamSession>,
    /// The previous sample, compared with the next one.
    state: StreamState,
    stream: Ring,
    peers: Ring,
}

impl StreamLog {
    fn new(id: u64, session: Weak<StreamSession>) -> Self {
        Self {
            id,
            session,
            state: StreamState::START,
            stream: Ring::default(),
            peers: Ring::default(),
        }
    }

    fn push(&mut self, seq: &mut u64, at_ms: u64, event: LogEvent) {
        *seq += 1;
        let entry = Entry {
            seq: *seq,
            at_ms,
            event,
        };
        if entry.event.is_peer() {
            self.peers.push(entry, PEER_EVENT_CAPACITY);
        } else {
            self.stream.push(entry, STREAM_EVENT_CAPACITY);
        }
    }

    /// Record what changed since the previous sample.
    fn apply(&mut self, seq: &mut u64, at_ms: u64, probe: &Probe) {
        if let Some(state) = probe.state {
            let before = self.state;
            stream_changes(&before, &state, |event| self.push(seq, at_ms, event));
            self.state = state;
        }
        let changes = &probe.peers;
        if changes.joined() + changes.dropped() > PEER_EVENT_LIMIT || changes.overflowed() {
            self.push(
                seq,
                at_ms,
                LogEvent::PeersChanged {
                    joined: changes.joined(),
                    dropped: changes.dropped(),
                },
            );
        } else {
            for change in changes.changes() {
                let address = change.addr;
                let event = if change.joined {
                    LogEvent::PeerJoined { address }
                } else {
                    LogEvent::PeerDropped { address }
                };
                self.push(seq, at_ms, event);
            }
        }
    }
}

#[derive(Default)]
struct Logs {
    /// The last seq handed out, engine-wide, so `since` stays valid across a restart.
    seq: u64,
    /// The last log id handed out.
    next_id: u64,
    running: HashMap<StreamKey, StreamLog>,
    /// Logs of stopped streams, oldest first, with when they stopped.
    stopped: VecDeque<(StreamKey, Instant, StreamLog)>,
    /// Whether a sampler task owns the running logs. Set and cleared only under this lock, so
    /// a start that races the sampler's exit either keeps it running or starts the next one.
    sampler: bool,
}

impl Logs {
    fn prune(&mut self, now: Instant) {
        self.stopped
            .retain(|(_, at, _)| now.saturating_duration_since(*at) < STOPPED_LOG_TTL);
    }
}

fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| {
            u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
        })
}

/// A read of one stream's log.
#[derive(Debug)]
pub(crate) struct LogRead {
    /// Entries with a seq above the requested one, oldest first.
    entries: Vec<Entry>,
    /// The newest seq in the log (0 when empty), for the next `since`.
    pub(crate) last_seq: u64,
    /// True when a cap dropped entries newer than the requested seq.
    pub(crate) truncated: bool,
    /// True while the stream's session is running; false for a retained stopped log.
    pub(crate) running: bool,
}

impl LogRead {
    pub(crate) fn entries_json(&self) -> Vec<Value> {
        self.entries.iter().map(Entry::to_json).collect()
    }
}

/// One running session's sample, read outside the logs lock.
struct Probe {
    /// The [`StreamLog::id`] the sample was taken for.
    log: u64,
    /// `None` when the session's statistics were busy: this sample compares nothing.
    state: Option<StreamState>,
    peers: PeerChanges,
}

impl Probe {
    fn read(&mut self, session: &StreamSession) {
        self.state = session.log_counters().map(|(peers, reconnects)| {
            let (phase, _) = session_phase(session, peers);
            StreamState::of(phase, session.output_idle(), reconnects)
        });
        session.drain_peer_changes(&mut self.peers);
    }
}

struct Shared {
    logs: Mutex<Logs>,
    /// Woken when the last running log stops, so the sampler exits without waiting a tick.
    idle: tokio::sync::Notify,
    #[cfg(test)]
    samples: std::sync::atomic::AtomicU64,
}

/// Every stream's log, and the sampler that feeds them. Owned by the
/// [`StreamManager`](crate::manager::StreamManager).
pub(crate) struct StreamLogs {
    shared: Arc<Shared>,
}

impl Default for StreamLogs {
    fn default() -> Self {
        Self {
            shared: Arc::new(Shared {
                logs: Mutex::default(),
                idle: tokio::sync::Notify::new(),
                #[cfg(test)]
                samples: Default::default(),
            }),
        }
    }
}

impl Shared {
    fn lock(&self) -> std::sync::MutexGuard<'_, Logs> {
        self.logs.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Exit the sampler when no log is running; under the lock, so a start sees the outcome.
    fn exit_if_idle(&self) -> bool {
        let mut logs = self.lock();
        if logs.running.is_empty() {
            logs.sampler = false;
            return true;
        }
        false
    }

    /// One probe per running log whose session is still alive, with the session at the same
    /// index; false (and the sampler marked stopped) when no log is running.
    fn collect(&self, probes: &mut Vec<Probe>, sessions: &mut Vec<Arc<StreamSession>>) -> bool {
        let mut logs = self.lock();
        if logs.running.is_empty() {
            logs.sampler = false;
            return false;
        }
        for log in logs.running.values() {
            if let Some(session) = log.session.upgrade() {
                probes.push(Probe {
                    log: log.id,
                    state: None,
                    peers: PeerChanges::default(),
                });
                sessions.push(session);
            }
        }
        true
    }

    /// Write each probe into the log it was taken for, if that log is still running.
    fn apply(&self, probes: &[Probe]) {
        let at_ms = unix_ms();
        let mut logs = self.lock();
        let Logs { seq, running, .. } = &mut *logs;
        for log in running.values_mut() {
            if let Some(probe) = probes.iter().find(|probe| probe.log == log.id) {
                log.apply(seq, at_ms, probe);
            }
        }
        #[cfg(test)]
        self.samples
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

/// Sample every running session once per [`SAMPLE_INTERVAL`]; exit when none is running.
async fn run_sampler(shared: Arc<Shared>) {
    let mut guard = SamplerGuard(Some(shared.clone()));
    let mut interval = tokio::time::interval_at(
        tokio::time::Instant::now() + SAMPLE_INTERVAL,
        SAMPLE_INTERVAL,
    );
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    // Reused every tick: the sampler allocates only when more sessions run than ever before.
    let mut probes: Vec<Probe> = Vec::new();
    let mut sessions: Vec<Arc<StreamSession>> = Vec::new();
    loop {
        tokio::select! {
            _ = interval.tick() => {}
            _ = shared.idle.notified() => {
                if shared.exit_if_idle() {
                    break;
                }
                continue;
            }
        }
        if !shared.collect(&mut probes, &mut sessions) {
            break;
        }
        for (probe, session) in probes.iter_mut().zip(&sessions) {
            probe.read(session);
        }
        shared.apply(&probes);
        probes.clear();
        // Drop the sessions outside every lock: a session dropped here may be the last owner.
        sessions.clear();
    }
    // `sampler` was cleared under the lock by whichever check ended the loop.
    guard.0 = None;
}

/// Clears `sampler` when the task ends without doing so itself (a panic), so the next start
/// spawns a new one.
struct SamplerGuard(Option<Arc<Shared>>);

impl Drop for SamplerGuard {
    fn drop(&mut self) {
        if let Some(shared) = &self.0 {
            shared.lock().sampler = false;
        }
    }
}

impl StreamLogs {
    fn lock(&self) -> std::sync::MutexGuard<'_, Logs> {
        self.shared.lock()
    }

    /// `session` entered the manager's map under `key`: start a fresh log with
    /// `stream_started`, replacing any log retained from an earlier session of the same stream,
    /// and start the sampler if none runs.
    pub(crate) fn started(&self, key: &StreamKey, session: &Arc<StreamSession>) {
        self.started_weak(key, Arc::downgrade(session));
    }

    fn started_weak(&self, key: &StreamKey, session: Weak<StreamSession>) {
        let mut logs = self.lock();
        logs.stopped.retain(|(stopped, _, _)| stopped != key);
        logs.next_id += 1;
        let mut log = StreamLog::new(logs.next_id, session);
        log.push(&mut logs.seq, unix_ms(), LogEvent::Started);
        logs.running.insert(key.clone(), log);
        if !logs.sampler {
            // Without a runtime (unit tests of the log itself) nothing is sampled.
            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                logs.sampler = true;
                runtime.spawn(run_sampler(self.shared.clone()));
            }
        }
    }

    /// Append an event to the log of `key`'s running session, as the sampler would.
    #[cfg(test)]
    pub(crate) fn record(&self, key: &StreamKey, event: LogEvent) {
        let mut logs = self.lock();
        let Logs { seq, running, .. } = &mut *logs;
        if let Some(log) = running.get_mut(key) {
            log.push(seq, unix_ms(), event);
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
        logs.next_id += 1;
        let mut log = logs
            .running
            .remove(key)
            .unwrap_or_else(|| StreamLog::new(logs.next_id, Weak::new()));
        log.push(
            &mut logs.seq,
            unix_ms(),
            LogEvent::Stopped { reason, error },
        );
        logs.stopped.retain(|(stopped, _, _)| stopped != key);
        if logs.stopped.len() >= STOPPED_LOG_CAPACITY {
            logs.stopped.pop_front();
        }
        logs.stopped.push_back((key.clone(), now, log));
        if logs.running.is_empty() && logs.sampler {
            self.shared.idle.notify_one();
        }
    }

    /// Entries of `key` with a seq above `since`, from its running log or its retained stopped
    /// one; `None` when it has neither. A `since` above every seq this engine handed out (one
    /// read from an engine that has restarted since) reads the whole log.
    pub(crate) fn read(&self, key: &StreamKey, since: u64) -> Option<LogRead> {
        self.read_at(key, since, Instant::now())
    }

    fn read_at(&self, key: &StreamKey, since: u64, now: Instant) -> Option<LogRead> {
        let mut logs = self.lock();
        logs.prune(now);
        let since = if since > logs.seq { 0 } else { since };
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
        let mut entries: Vec<Entry> = Vec::new();
        let mut stream = log
            .stream
            .entries
            .iter()
            .filter(|e| e.seq > since)
            .peekable();
        let mut peers = log
            .peers
            .entries
            .iter()
            .filter(|e| e.seq > since)
            .peekable();
        loop {
            let next = match (stream.peek(), peers.peek()) {
                (Some(a), Some(b)) if a.seq < b.seq => stream.next(),
                (Some(_), Some(_)) => peers.next(),
                (Some(_), None) => stream.next(),
                (None, Some(_)) => peers.next(),
                (None, None) => break,
            };
            entries.extend(next.cloned());
        }
        let last_seq = log
            .stream
            .entries
            .back()
            .map_or(0, |entry| entry.seq)
            .max(log.peers.entries.back().map_or(0, |entry| entry.seq));
        Some(LogRead {
            entries,
            last_seq,
            truncated: log.stream.dropped_through > since || log.peers.dropped_through > since,
            running,
        })
    }

    /// Running and retained stopped logs currently held.
    #[cfg(test)]
    pub(crate) fn held(&self) -> (usize, usize) {
        let logs = self.lock();
        (logs.running.len(), logs.stopped.len())
    }

    /// Whether a sampler task is running, and how many samples it has applied.
    #[cfg(test)]
    pub(crate) fn sampler_probe(&self) -> (bool, u64) {
        (
            self.lock().sampler,
            self.shared
                .samples
                .load(std::sync::atomic::Ordering::Relaxed),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ace_swarm::live_session::PeerChange;

    fn key(id: &str) -> StreamKey {
        ("ace".into(), id.into())
    }

    fn kinds(read: &LogRead) -> Vec<&'static str> {
        read.entries
            .iter()
            .map(|entry| entry.event.kind())
            .collect()
    }

    fn start(logs: &StreamLogs, id: &str) {
        logs.started_weak(&key(id), Weak::new());
    }

    /// Feed one sample of `id`'s session to its log, as the sampler does.
    fn sample(logs: &StreamLogs, id: &str, state: StreamState, peers: PeerChanges) {
        let mut guard = logs.lock();
        let Logs { seq, running, .. } = &mut *guard;
        let log = running.get_mut(&key(id)).unwrap();
        let probe = Probe {
            log: log.id,
            state: Some(state),
            peers,
        };
        log.apply(seq, unix_ms(), &probe);
    }

    fn playing(idle_ms: u64, reconnects: u64) -> StreamState {
        StreamState::of(
            StartPhase::Playing,
            Some(Duration::from_millis(idle_ms)),
            reconnects,
        )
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
        start(&logs, "a");
        let read = logs.read(&key("a"), 0).unwrap();
        assert_eq!(kinds(&read), ["stream_started"]);
        assert!(read.running);
        // Reads record nothing.
        assert_eq!(logs.read(&key("a"), 0).unwrap().last_seq, read.last_seq);
        assert!(!logs.sampler_probe().0, "no runtime, no sampler");
    }

    #[test]
    fn samples_log_phase_stall_recovery_and_reconnects() {
        let logs = StreamLogs::default();
        start(&logs, "a");
        let none = PeerChanges::default;
        sample(
            &logs,
            "a",
            StreamState::of(StartPhase::Buffering, None, 0),
            none(),
        );
        sample(&logs, "a", playing(0, 0), none());
        // Quiet, but not yet for OUTPUT_STALL_AFTER: nothing.
        let quiet = u64::try_from(OUTPUT_STALL_AFTER.as_millis()).unwrap();
        sample(&logs, "a", playing(quiet - 1, 0), none());
        sample(&logs, "a", playing(quiet, 0), none());
        sample(&logs, "a", playing(quiet + 1000, 0), none());
        sample(&logs, "a", playing(5, 2), none());
        let read = logs.read(&key("a"), 0).unwrap();
        assert_eq!(
            kinds(&read),
            [
                "stream_started",
                "stream_phase",
                "stream_phase",
                "stream_stalled",
                "stream_recovered",
                "upstream_reconnect"
            ]
        );
        assert_eq!(
            read.entries[2].event,
            LogEvent::Phase {
                phase: StartPhase::Playing,
                previous: StartPhase::Buffering
            }
        );
        assert_eq!(
            read.entries[3].event,
            LogEvent::Stalled {
                idle_ms: Some(quiet)
            }
        );
        assert_eq!(
            read.entries[5].event,
            LogEvent::UpstreamReconnect { count: 2, total: 2 }
        );
    }

    #[test]
    fn a_sample_of_a_replaced_session_is_discarded() {
        let logs = StreamLogs::default();
        start(&logs, "a");
        let stale = logs.lock().running[&key("a")].id;
        // The stream restarts between the sampler's read and its write.
        start(&logs, "a");
        let probe = Probe {
            log: stale,
            state: Some(playing(0, 7)),
            peers: PeerChanges::default(),
        };
        logs.shared.apply(std::slice::from_ref(&probe));
        assert_eq!(kinds(&logs.read(&key("a"), 0).unwrap()), ["stream_started"]);
    }

    fn changes(list: &[(bool, u8)]) -> PeerChanges {
        let mut changes = PeerChanges::default();
        for &(joined, last) in list {
            changes.record(PeerChange {
                joined,
                addr: Some(SocketAddrV4::new([192, 0, 2, last].into(), 8621)),
            });
        }
        changes
    }

    #[test]
    fn peer_changes_are_logged_or_summarized() {
        let logs = StreamLogs::default();
        start(&logs, "a");
        let state = StreamState::START;
        sample(&logs, "a", state, changes(&[(true, 1), (false, 1)]));
        let read = logs.read(&key("a"), 0).unwrap();
        assert_eq!(
            kinds(&read),
            ["stream_started", "peer_joined", "peer_dropped"]
        );
        let many: Vec<(bool, u8)> = (0..=PEER_EVENT_LIMIT as u8 + 3)
            .map(|n| (true, n))
            .collect();
        sample(&logs, "a", state, changes(&many));
        let next = logs.read(&key("a"), read.last_seq).unwrap();
        assert_eq!(
            next.entries[0].event,
            LogEvent::PeersChanged {
                joined: many.len(),
                dropped: 0
            }
        );
    }

    #[test]
    fn peer_churn_never_evicts_stream_events() {
        let logs = StreamLogs::default();
        start(&logs, "a");
        sample(&logs, "a", playing(0, 0), PeerChanges::default());
        for _ in 0..(PEER_EVENT_CAPACITY * 4) {
            sample(&logs, "a", playing(0, 0), changes(&[(true, 1), (false, 1)]));
        }
        let read = logs.read(&key("a"), 0).unwrap();
        assert_eq!(&kinds(&read)[..2], ["stream_started", "stream_phase"]);
        assert_eq!(read.entries.len(), 2 + PEER_EVENT_CAPACITY);
        assert!(read.truncated, "peer entries were dropped");
        let seqs: Vec<u64> = read.entries.iter().map(|entry| entry.seq).collect();
        assert!(
            seqs.windows(2).all(|pair| pair[0] < pair[1]),
            "merged by seq"
        );
        assert_eq!(read.last_seq, *seqs.last().unwrap());
    }

    #[test]
    fn the_cap_drops_the_oldest_entries_and_keeps_order() {
        let logs = StreamLogs::default();
        start(&logs, "a");
        for total in 0..(STREAM_EVENT_CAPACITY as u64 * 3) {
            logs.record(&key("a"), LogEvent::UpstreamReconnect { count: 1, total });
        }
        let read = logs.read(&key("a"), 0).unwrap();
        assert_eq!(read.entries.len(), STREAM_EVENT_CAPACITY);
        let seqs: Vec<u64> = read.entries.iter().map(|entry| entry.seq).collect();
        assert!(seqs.windows(2).all(|pair| pair[1] == pair[0] + 1));
        assert_eq!(read.last_seq, *seqs.last().unwrap());
        assert_eq!(
            read.entries.last().unwrap().event,
            LogEvent::UpstreamReconnect {
                count: 1,
                total: STREAM_EVENT_CAPACITY as u64 * 3 - 1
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
        start(&logs, "a");
        start(&logs, "b");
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
    fn a_since_from_before_an_engine_restart_reads_the_whole_log() {
        let logs = StreamLogs::default();
        start(&logs, "a");
        logs.record(&key("a"), LogEvent::Recovered);
        let read = logs.read(&key("a"), 1_000_000).unwrap();
        assert_eq!(kinds(&read), ["stream_started", "stream_recovered"]);
        assert!(!read.truncated);
        // The newest seq itself is still a valid `since`.
        assert!(logs
            .read(&key("a"), read.last_seq)
            .unwrap()
            .entries
            .is_empty());
    }

    #[test]
    fn a_stopped_log_is_retained_for_the_ttl_then_freed() {
        let logs = StreamLogs::default();
        let start_at = Instant::now();
        start(&logs, "a");
        logs.stopped_at(&key("a"), "idle", None, start_at);
        assert_eq!(logs.held(), (0, 1));
        let read = logs.read_at(&key("a"), 0, start_at).unwrap();
        assert_eq!(kinds(&read), ["stream_started", "stream_stopped"]);
        assert!(!read.running);
        // A stopped stream takes no more events.
        logs.record(&key("a"), LogEvent::Recovered);
        assert_eq!(
            logs.read_at(&key("a"), 0, start_at).unwrap().entries.len(),
            2
        );
        assert!(logs
            .read_at(
                &key("a"),
                0,
                start_at + STOPPED_LOG_TTL - Duration::from_millis(1)
            )
            .is_some());
        assert!(logs
            .read_at(&key("a"), 0, start_at + STOPPED_LOG_TTL)
            .is_none());
        assert_eq!(logs.held(), (0, 0));
    }

    #[test]
    fn retained_stopped_logs_are_bounded() {
        let logs = StreamLogs::default();
        let now = Instant::now();
        for n in 0..(STOPPED_LOG_CAPACITY + 5) {
            let id = n.to_string();
            start(&logs, &id);
            logs.stopped_at(&key(&id), "stopped", None, now);
        }
        assert_eq!(logs.held(), (0, STOPPED_LOG_CAPACITY));
        assert!(logs.read_at(&key("0"), 0, now).is_none());
        let newest = (STOPPED_LOG_CAPACITY + 4).to_string();
        assert!(logs.read_at(&key(&newest), 0, now).is_some());
    }

    #[test]
    fn a_restart_replaces_the_retained_log_and_keeps_seq_increasing() {
        let logs = StreamLogs::default();
        start(&logs, "a");
        logs.stopped(&key("a"), "source_ended", None);
        let before = logs.read(&key("a"), 0).unwrap().last_seq;
        start(&logs, "a");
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
        start(&logs, "a");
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
