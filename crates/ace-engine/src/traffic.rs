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
//! - A session's upload is its live pool's reciprocal uploads plus the inbound peers served
//!   from its seed store. Several sessions can share one serve coordinator (two spellings of
//!   one stream), so the seed store's bytes are counted per coordinator, with a cursor of their
//!   own, and go to `played` when any session sharing the coordinator is played. A
//!   broadcast's coordinators belong to the broadcast, never to a session playing it.
//! - A counter that went backwards (a restarted source) counts from zero again.
//!
//! Cost: no background loop and nothing on the media or peer-wire path. Each read takes one
//! lock, samples each running session and broadcast's counters (atomics, or a cached stats
//! copy when it is free) and the seed registry once, and is bounded by the number of running
//! sessions and broadcasts. Rates are measured between reads at least
//! [`ace_swarm::traffic::RATE_MIN_INTERVAL`] apart and shared by every reader.

use crate::broadcast::{BroadcastRegistry, BroadcastTraffic};
use crate::provider::SourceTraffic;
use ace_swarm::listen::SeedRegistry;
use ace_swarm::seed::ServeCoordinator;
use ace_swarm::traffic::RateMeter;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, OnceLock, Weak};
use std::time::Instant;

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
    pub fn to_json(&self) -> Value {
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
    /// Seed-store bytes already counted, per serve coordinator. The weak reference keeps the
    /// allocation alive, so an address is never reused while it is compared; entries whose
    /// coordinator is gone are pruned on each read. Bounded by the running sessions.
    coordinators: Vec<(Weak<ServeCoordinator>, u64)>,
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

    /// Add the seed-store bytes of the coordinators behind `keys` (each with the kind of the
    /// session it came from), once per coordinator, `played` winning over `seeding`.
    fn account_coordinators(&mut self, seeds: &SeedRegistry, keys: &[([u8; 20], TrafficKind)]) {
        self.coordinators
            .retain(|(coordinator, _)| coordinator.strong_count() > 0);
        if keys.is_empty() {
            return;
        }
        let ids: Vec<[u8; 20]> = keys.iter().map(|(key, _)| *key).collect();
        let mut found: Vec<(Arc<ServeCoordinator>, TrafficKind)> = Vec::new();
        for (coordinator, (_, kind)) in seeds.leech_coordinators(&ids).into_iter().zip(keys) {
            let Some(coordinator) = coordinator else {
                continue;
            };
            match found
                .iter_mut()
                .find(|(known, _)| Arc::ptr_eq(known, &coordinator))
            {
                Some((_, known)) if *kind == TrafficKind::Played => *known = TrafficKind::Played,
                Some(_) => {}
                None => found.push((coordinator, *kind)),
            }
        }
        for (coordinator, kind) in found {
            let total = coordinator.uploaded_total();
            let at = Arc::as_ptr(&coordinator);
            let last = match self
                .coordinators
                .iter_mut()
                .find(|(known, _)| std::ptr::eq(known.as_ptr(), at))
            {
                Some((_, last)) => std::mem::replace(last, total),
                None => {
                    self.coordinators
                        .push((Arc::downgrade(&coordinator), total));
                    0
                }
            };
            self.add(kind, 0, delta(last, total));
        }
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

/// Where the totals find seed-store and broadcast counters, attached once by the runtime.
struct Sources {
    seeds: SeedRegistry,
    broadcasts: Option<Weak<BroadcastRegistry>>,
}

/// The engine's traffic totals. Owned by the [`StreamManager`](crate::manager::StreamManager);
/// see the module docs.
#[derive(Default)]
pub struct EngineTraffic {
    state: StdMutex<State>,
    sources: OnceLock<Sources>,
}

impl EngineTraffic {
    /// Count inbound uploads from `seeds` and, when given, the traffic of `broadcasts`. Only
    /// the first call takes effect.
    pub fn attach(&self, seeds: SeedRegistry, broadcasts: Option<&Arc<BroadcastRegistry>>) {
        let _ = self.sources.set(Sources {
            seeds,
            broadcasts: broadcasts.map(Arc::downgrade),
        });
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
        let sources = self.sources.get();
        let broadcasts = sources
            .and_then(|sources| sources.broadcasts.as_ref())
            .and_then(Weak::upgrade)
            .map(|registry| registry.traffic_sources())
            .unwrap_or_default();
        let mut state = self.lock();
        let mut seed_keys = Vec::new();
        for session in sessions {
            let cursor = session.traffic_cursor();
            if cursor.retired.load(Ordering::Relaxed) {
                continue;
            }
            let Some(sample) = sample_of(session) else {
                continue;
            };
            let kind = session.traffic_kind();
            state.account(kind, cursor, sample.downloaded, sample.uploaded);
            if let Some(key) = sample.seed_key {
                seed_keys.push((key, kind));
            }
        }
        if let Some(sources) = sources {
            state.account_coordinators(&sources.seeds, &seed_keys);
            for (keys, traffic) in &broadcasts {
                let uploaded = sources.seeds.uploaded_total(keys);
                state.account(
                    TrafficKind::Broadcast,
                    &traffic.cursor,
                    traffic.ingested(),
                    uploaded,
                );
            }
        }
        state.report(now)
    }

    /// Count a session that is ending for the last time. Later reads skip it.
    pub(crate) fn retire<S: TrafficSource>(&self, session: &S) {
        let mut state = self.lock();
        let cursor = session.traffic_cursor();
        if cursor.retired.load(Ordering::Relaxed) {
            return;
        }
        if let Some(sample) = sample_of(session) {
            let kind = session.traffic_kind();
            state.account(kind, cursor, sample.downloaded, sample.uploaded);
            if let (Some(key), Some(sources)) = (sample.seed_key, self.sources.get()) {
                state.account_coordinators(&sources.seeds, &[(key, kind)]);
            }
        }
        cursor.retired.store(true, Ordering::Relaxed);
    }

    /// Count a broadcast that is being removed for the last time, before its seed lease drops.
    pub(crate) fn retire_broadcast(&self, keys: &[[u8; 20]; 2], traffic: &BroadcastTraffic) {
        let mut state = self.lock();
        let uploaded = self
            .sources
            .get()
            .map(|sources| sources.seeds.uploaded_total(keys));
        if let Some(uploaded) = uploaded {
            state.account(
                TrafficKind::Broadcast,
                &traffic.cursor,
                traffic.ingested(),
                uploaded,
            );
        }
        traffic.cursor.retired.store(true, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests;
