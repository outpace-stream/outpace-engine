//! Engine-wide traffic totals by kind (#745), reported on `GET /engine` and in the event feed's
//! `snapshot`.
//!
//! Three kinds of work move media: `played` sessions (started for viewers), `seeding` sessions
//! (support sources running with no viewer) and `broadcast`s (download is producer ingest,
//! upload is serving peers). Each kind keeps a cumulative byte total per direction since the
//! engine started, plus a [`RateMeter`] per direction, and so does their sum.
//!
//! Totals are accumulated from deltas, never recomputed from what is running now, so they
//! survive session and peer churn and never go backwards:
//! - Every session and broadcast carries a [`TrafficCursor`]: the counters already counted.
//!   A read adds what each one moved since its cursor to the kind it has at that moment, and a
//!   session that ends (or a broadcast that is removed) is read once more and marked retired,
//!   so a reader that still holds it adds nothing more.
//! - A session's retirement is begun when it leaves the session map, keeping the kind it ran
//!   as (a support source whose last pin is released is still `seeding`), and finished once its
//!   source has stopped, waiting for its counters if they are busy, so the bytes it moved while
//!   stopping are counted.
//! - A session's upload is its live pool's reciprocal uploads plus the inbound peers served
//!   from its seed store. The latter, and everything a broadcast uploads, is counted by the
//!   [`SeedSlot`] of the seed store's registry entry, which its leases hand out. Whoever holds
//!   a slot may count it, in any order: the slot returns each byte once. Several sessions can
//!   share one (two spellings of one stream); its bytes go to `played` when any of them is
//!   played.
//! - A broadcast can take over a store that sessions were serving. The slot splits its bytes at
//!   that moment: earlier ones are the sessions', later ones `broadcast`, also when a session
//!   playing the broadcast counts them.
//! - When the last seed lease on a store drops, its serve coordinator is closed and the
//!   inbound peers served from it stop before their next reply (#759). A retired session's or
//!   broadcast's slot is kept and still read until its lease has dropped and its last peer has
//!   left, so a reply that was being written when the lease dropped is counted too.
//! - A counter that went backwards (a restarted source) counts from zero again.
//!
//! Cost: no background loop and nothing on the media or peer-wire path. Each read takes one
//! lock, samples each running session and broadcast's counters (atomics, or a cached stats
//! copy when it is free) and their serve slots, and is bounded by the number of running
//! sessions and broadcasts plus the retired slots that still linger. Rates are measured
//! between reads at least [`acestream_swarm::traffic::RATE_MIN_INTERVAL`] apart and shared by every
//! reader.

use crate::broadcast::{BroadcastRegistry, BroadcastTraffic};
use crate::provider::SourceTraffic;
use acestream_swarm::traffic::RateMeter;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, OnceLock, Weak};
use std::time::Instant;
use stream_core::SeedSlot;

/// What a session or broadcast's traffic counts as.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TrafficKind {
    /// A session started for viewers.
    Played = 0,
    /// A support source running with no viewer.
    Seeding = 1,
    /// A broadcast this engine originates.
    Broadcast = 2,
}

const KINDS: usize = 3;
/// `played`, `seeding`, `broadcast`, then `total`.
const METERED: usize = KINDS + 1;

/// The counters of one session or broadcast already added to the totals. Changed only under
/// the [`EngineTraffic`] lock.
#[derive(Debug, Default)]
pub struct TrafficCursor {
    downloaded: AtomicU64,
    uploaded: AtomicU64,
    retired: AtomicBool,
}

/// A session's view for the totals: its kind and its counters, sampled under the lock.
pub(crate) trait TrafficSource {
    fn traffic_cursor(&self) -> &TrafficCursor;
    fn traffic_kind(&self) -> TrafficKind;
    /// `None` when the counters cannot be read without waiting; the next read catches up.
    fn traffic_sample(&self) -> Option<SourceTraffic>;
}

/// One direction pair of one kind, in bytes and bytes per second.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct KindTraffic {
    pub downloaded: u64,
    pub download_rate: Option<u64>,
    pub uploaded: u64,
    pub upload_rate: Option<u64>,
}

impl KindTraffic {
    fn to_json(self) -> Value {
        json!({
            "downloaded": self.downloaded,
            "download_rate": self.download_rate,
            "uploaded": self.uploaded,
            "upload_rate": self.upload_rate,
        })
    }
}

/// One read of the totals.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TrafficReport {
    pub played: KindTraffic,
    pub seeding: KindTraffic,
    pub broadcast: KindTraffic,
    pub total: KindTraffic,
}

impl TrafficReport {
    /// The `traffic` object of `GET /engine` and the feed's `snapshot`.
    pub fn to_json(self) -> Value {
        json!({
            "played": self.played.to_json(),
            "seeding": self.seeding.to_json(),
            "broadcast": self.broadcast.to_json(),
            "total": self.total.to_json(),
        })
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct Totals {
    downloaded: u64,
    uploaded: u64,
}

#[derive(Default)]
struct State {
    totals: [Totals; KINDS],
    /// Download and upload meters of each kind, then of the total.
    meters: [[RateMeter; 2]; METERED],
    /// Serve slots of retired sessions and broadcasts, read until [`SeedSlot::is_finished`],
    /// with the kind of the session that retired (`None` for a broadcast's). Bounded by the
    /// seed entries whose lease has not dropped yet or whose peers are still leaving.
    lingering: Vec<(SeedSlot, Option<TrafficKind>)>,
}

/// Bytes a counter moved since `last`; a counter that went backwards restarted from zero.
fn delta(last: u64, now: u64) -> u64 {
    if now >= last {
        now - last
    } else {
        now
    }
}

/// A session's counters. A source whose statistics panic is skipped rather than taking down the
/// reader or the session-end hook, as the stream log's sampler does.
fn sample_of<S: TrafficSource>(session: &S) -> Option<SourceTraffic> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| session.traffic_sample()))
        .ok()
        .flatten()
}

impl State {
    fn add(&mut self, kind: TrafficKind, downloaded: u64, uploaded: u64) {
        let totals = &mut self.totals[kind as usize];
        totals.downloaded = totals.downloaded.saturating_add(downloaded);
        totals.uploaded = totals.uploaded.saturating_add(uploaded);
    }

    /// Add what `cursor` moved since it was last counted, unless it is retired.
    fn account(
        &mut self,
        kind: TrafficKind,
        cursor: &TrafficCursor,
        downloaded: u64,
        uploaded: u64,
    ) {
        if cursor.retired.load(Ordering::Relaxed) {
            return;
        }
        let down = delta(
            cursor.downloaded.swap(downloaded, Ordering::Relaxed),
            downloaded,
        );
        let up = delta(cursor.uploaded.swap(uploaded, Ordering::Relaxed), uploaded);
        self.add(kind, down, up);
    }

    /// Add the bytes `slot`'s peers were sent that are not counted yet. Those sent before a
    /// broadcast owned the store count as `kind`; a broadcast has none to give and leaves them
    /// to the session they belong to.
    fn count_slot(&mut self, slot: &SeedSlot, kind: Option<TrafficKind>) {
        if let Some(kind) = kind {
            self.add(kind, 0, slot.take_leech_uploads());
        }
        self.add(TrafficKind::Broadcast, 0, slot.take_broadcast_uploads());
    }

    /// Keep counting `slot` after its session (of `kind`) or broadcast retired.
    fn linger(&mut self, slot: &SeedSlot, kind: Option<TrafficKind>) {
        match self
            .lingering
            .iter_mut()
            .find(|(known, _)| Arc::ptr_eq(known, slot))
        {
            Some((_, known)) => *known = kind.or(*known),
            None => self.lingering.push((slot.clone(), kind)),
        }
    }

    /// Count the lingering slots, or only the finished ones, and stop keeping those that
    /// finished. A finished slot has no lease left, so no running session shares it and its
    /// lingering kind is the right one. A slot this read already counted as another kind (in
    /// `counted`) is left for the next read, so bytes sent since then keep that kind.
    fn count_lingering(&mut self, only_finished: bool, counted: &[(SeedSlot, TrafficKind)]) {
        for (slot, kind) in std::mem::take(&mut self.lingering) {
            let other_kind = |(known, as_kind): &(SeedSlot, TrafficKind)| {
                kind.is_some_and(|kind| kind != *as_kind) && Arc::ptr_eq(known, &slot)
            };
            if counted.iter().any(other_kind) {
                self.lingering.push((slot, kind));
                continue;
            }
            // Checked before the count: once finished, the slot no longer grows.
            let finished = slot.is_finished();
            if finished || !only_finished {
                self.count_slot(&slot, kind);
            }
            if !finished {
                self.lingering.push((slot, kind));
            }
        }
    }

    /// Count what `broadcast` ingested, unless it is retired, and what its peers were sent.
    fn count_broadcast(&mut self, broadcast: &BroadcastTraffic) {
        self.account(
            TrafficKind::Broadcast,
            &broadcast.cursor,
            broadcast.ingested(),
            0,
        );
        for slot in broadcast.slots() {
            self.count_slot(&slot.accounting(), None);
        }
    }

    /// Bring the totals up to date with the running `sessions` and, when given, a session
    /// that is `leaving` the running set, which is then marked retired. The leaving session's
    /// seed-store bytes go to `played` when a running session sharing its slot is played, as
    /// for any shared slot.
    fn fold_sessions<'a, S: TrafficSource + 'a>(
        &mut self,
        sessions: impl IntoIterator<Item = &'a S>,
        leaving: Option<Leaving<'_>>,
    ) {
        // Played sessions count their slots first, then seeding ones, then the lingering. Each
        // slot is counted as one kind only: bytes sent while this read runs would otherwise go
        // to a later kind than the one the slot has.
        let mut counted: Vec<(SeedSlot, TrafficKind)> = Vec::new();
        let mut seeding = Vec::new();
        for session in sessions {
            let cursor = session.traffic_cursor();
            if cursor.retired.load(Ordering::Relaxed) {
                continue;
            }
            let Some(sample) = sample_of(session) else {
                continue;
            };
            let kind = session.traffic_kind();
            self.account(kind, cursor, sample.downloaded, sample.uploaded);
            match sample.seed_slot {
                Some(slot) if kind == TrafficKind::Seeding => seeding.push(slot),
                Some(slot) => {
                    self.count_slot(&slot, Some(kind));
                    counted.push((slot, kind));
                }
                None => {}
            }
        }
        if let Some(leaving) = leaving {
            if !leaving.cursor.retired.load(Ordering::Relaxed) {
                // The slot captured when the retirement began lingers even without a final
                // sample, so the bytes its peers are still sent are counted.
                let mut slot = leaving.slot;
                if let Some(sample) = leaving.sample {
                    self.account(
                        leaving.kind,
                        leaving.cursor,
                        sample.downloaded,
                        sample.uploaded,
                    );
                    slot = sample.seed_slot.or(slot);
                }
                if let Some(slot) = slot {
                    self.linger(&slot, Some(leaving.kind));
                    if leaving.kind == TrafficKind::Seeding {
                        seeding.push(slot);
                    } else {
                        self.count_slot(&slot, Some(leaving.kind));
                        counted.push((slot, leaving.kind));
                    }
                }
                leaving.cursor.retired.store(true, Ordering::Relaxed);
            }
        }
        let played = counted.len();
        for slot in seeding {
            if !counted[..played]
                .iter()
                .any(|(known, _)| Arc::ptr_eq(known, &slot))
            {
                self.count_slot(&slot, Some(TrafficKind::Seeding));
                counted.push((slot, TrafficKind::Seeding));
            }
        }
        self.count_lingering(false, &counted);
    }

    fn report(&mut self, now: Instant) -> TrafficReport {
        let mut sum = Totals::default();
        for totals in &self.totals {
            sum.downloaded = sum.downloaded.saturating_add(totals.downloaded);
            sum.uploaded = sum.uploaded.saturating_add(totals.uploaded);
        }
        let all = [self.totals[0], self.totals[1], self.totals[2], sum];
        let mut out = [KindTraffic::default(); METERED];
        for (slot, (totals, meters)) in out.iter_mut().zip(all.iter().zip(&mut self.meters)) {
            *slot = KindTraffic {
                downloaded: totals.downloaded,
                download_rate: meters[0].read(now, totals.downloaded),
                uploaded: totals.uploaded,
                upload_rate: meters[1].read(now, totals.uploaded),
            };
        }
        TrafficReport {
            played: out[0],
            seeding: out[1],
            broadcast: out[2],
            total: out[3],
        }
    }
}

/// The engine's traffic totals. Owned by the [`StreamManager`](crate::manager::StreamManager);
/// see the module docs.
#[derive(Default)]
pub struct EngineTraffic {
    state: StdMutex<State>,
    /// Attached once by the runtime.
    broadcasts: OnceLock<Weak<BroadcastRegistry>>,
}

impl EngineTraffic {
    /// Count the traffic of `broadcasts`. Only the first call takes effect.
    pub fn attach(&self, broadcasts: &Arc<BroadcastRegistry>) {
        let _ = self.broadcasts.set(Arc::downgrade(broadcasts));
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Bring the totals up to date with `sessions` and the attached broadcasts, then read them
    /// and advance the rate meters. Never awaits: callers collect `sessions` first, and must
    /// not hold the session map lock (the session-end hook takes this lock under it).
    pub(crate) fn read<'a, S: TrafficSource + 'a>(
        &self,
        sessions: impl IntoIterator<Item = &'a S>,
    ) -> TrafficReport {
        self.read_at(sessions, Instant::now())
    }

    /// [`Self::read`] measuring rates at `now`.
    fn read_at<'a, S: TrafficSource + 'a>(
        &self,
        sessions: impl IntoIterator<Item = &'a S>,
        now: Instant,
    ) -> TrafficReport {
        let broadcasts = self
            .broadcasts
            .get()
            .and_then(Weak::upgrade)
            .map(|registry| registry.traffic_sources())
            .unwrap_or_default();
        self.read_with(sessions, &broadcasts, now)
    }

    /// [`Self::read_at`] with the running `broadcasts` already collected.
    fn read_with<'a, S: TrafficSource + 'a>(
        &self,
        sessions: impl IntoIterator<Item = &'a S>,
        broadcasts: &[Arc<BroadcastTraffic>],
        now: Instant,
    ) -> TrafficReport {
        let mut state = self.lock();
        state.fold_sessions(sessions, None);
        for broadcast in broadcasts {
            state.count_broadcast(broadcast);
        }
        state.report(now)
    }

    /// Start retiring `session`, which is leaving the running set, as `kind`: the kind it had
    /// while it ran (a support source whose last pin is being released is still `seeding`).
    /// Call it before the source is cancelled, then [`TrafficRetirement::finish`] it once the
    /// source has stopped, so the bytes moved while it stopped are counted. Until then, reads
    /// skip it.
    pub(crate) fn begin_retire<S: TrafficSource>(
        self: &Arc<Self>,
        session: Arc<S>,
        kind: TrafficKind,
    ) -> TrafficRetirement<S> {
        let slot = sample_of(&*session).and_then(|sample| sample.seed_slot);
        TrafficRetirement {
            traffic: self.clone(),
            session: Some(session),
            kind,
            slot,
        }
    }

    /// Count a session that is ending for the last time, as the kind it has now. Later reads
    /// skip it.
    #[cfg(test)]
    pub(crate) fn retire<S: TrafficSource>(&self, session: &S) {
        let leaving = Leaving {
            cursor: session.traffic_cursor(),
            kind: session.traffic_kind(),
            sample: sample_of(session),
            slot: None,
        };
        self.lock()
            .fold_sessions(std::iter::empty::<&S>(), Some(leaving));
    }

    /// Count a broadcast that has been removed for the last time, once its seed lease has
    /// dropped. A slot whose peers have not all left yet lingers, so what they are still sent
    /// is counted too (see the module docs). Finished slots are settled here as well, so
    /// repeated deletes between traffic reads cannot pile them up.
    pub(crate) fn retire_broadcast(&self, broadcast: &BroadcastTraffic) {
        let mut state = self.lock();
        state.count_broadcast(broadcast);
        for slot in broadcast.slots() {
            state.linger(&slot.accounting(), None);
        }
        state.count_lingering(true, &[]);
        broadcast.cursor.retired.store(true, Ordering::Relaxed);
    }
}

/// A session leaving the running set, for [`State::fold_sessions`].
struct Leaving<'a> {
    cursor: &'a TrafficCursor,
    kind: TrafficKind,
    sample: Option<SourceTraffic>,
    slot: Option<SeedSlot>,
}

/// A session retirement begun by [`EngineTraffic::begin_retire`]. Dropped unfinished (its
/// stop was abandoned), it counts what the session's counters show without waiting.
pub(crate) struct TrafficRetirement<S: TrafficSource> {
    traffic: Arc<EngineTraffic>,
    session: Option<Arc<S>>,
    kind: TrafficKind,
    /// The seed store's serve slot when the retirement began, for a source whose counters
    /// cannot be read at the end.
    slot: Option<SeedSlot>,
}

impl<S: TrafficSource> TrafficRetirement<S> {
    /// The retiring session.
    pub(crate) fn session(&self) -> &Arc<S> {
        self.session.as_ref().expect("retirement not finished")
    }

    /// Count the session's final counters, `sample` (read once its source stopped, waiting
    /// for them if they are busy; `None` only when they cannot be read at all), together with
    /// the `running` sessions, so a serve slot it shares with a played one counts as played.
    pub(crate) fn finish<'a>(
        mut self,
        sample: Option<SourceTraffic>,
        running: impl IntoIterator<Item = &'a S>,
    ) where
        S: 'a,
    {
        if let Some(session) = self.session.take() {
            self.fold(&session, sample, running);
        }
    }

    fn fold<'a>(
        &self,
        session: &S,
        sample: Option<SourceTraffic>,
        running: impl IntoIterator<Item = &'a S>,
    ) where
        S: 'a,
    {
        let leaving = Leaving {
            cursor: session.traffic_cursor(),
            kind: self.kind,
            sample,
            slot: self.slot.clone(),
        };
        self.traffic.lock().fold_sessions(running, Some(leaving));
    }
}

impl<S: TrafficSource> Drop for TrafficRetirement<S> {
    fn drop(&mut self) {
        if let Some(session) = self.session.take() {
            let sample = sample_of(&*session);
            self.fold(&session, sample, std::iter::empty::<&S>());
        }
    }
}

#[cfg(test)]
mod tests;
