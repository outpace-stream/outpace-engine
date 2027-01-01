//! Per-broadcast ingest and upload counters.
use super::*;

/// A broadcast's traffic since it was loaded (#744): media bytes accepted from producers, and
/// rate meters for its ingest and its upload to peers. Uploaded bytes live in the seed
/// registry's coordinators, which the caller sums; this only measures them.
#[derive(Debug, Default)]
pub struct BroadcastTraffic {
    ingested: AtomicU64,
    meters: StdMutex<(
        acestream_swarm::traffic::RateMeter,
        acestream_swarm::traffic::RateMeter,
    )>,
    /// The counters already in the engine's traffic totals (#745).
    pub(crate) cursor: crate::traffic::TrafficCursor,
    /// The serve slots of the broadcast's seed lease, which count what peers are served.
    slots: Vec<acestream_swarm::listen::ServeSlot>,
}

/// One read of a [`BroadcastTraffic`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TrafficReading {
    pub ingested: u64,
    pub ingest_rate: Option<u64>,
    pub uploaded: u64,
    pub upload_rate: Option<u64>,
}

impl BroadcastTraffic {
    /// The traffic of a broadcast whose seed lease has `slots`.
    pub(crate) fn serving(slots: Vec<acestream_swarm::listen::ServeSlot>) -> Self {
        Self {
            slots,
            ..Self::default()
        }
    }

    /// The serve slots of the broadcast's seed lease.
    pub(crate) fn slots(&self) -> &[acestream_swarm::listen::ServeSlot] {
        &self.slots
    }

    /// Count bytes a producer pushed. Called once per `push_bytes`, not per piece.
    pub fn add_ingested(&self, bytes: usize) {
        self.ingested.fetch_add(bytes as u64, Ordering::Relaxed);
    }

    /// Media bytes producers pushed so far.
    pub fn ingested(&self) -> u64 {
        self.ingested.load(Ordering::Relaxed)
    }

    /// Read the counters and advance both rate meters. `uploaded` reports the bytes served so far;
    /// it is called, and the clock and ingest counter read, under the meters' lock, so a reader
    /// that paused never replaces a newer sample with an older observation.
    pub fn read(&self, uploaded: impl FnOnce() -> u64) -> TrafficReading {
        let mut meters = self.meters.lock().unwrap();
        let now = std::time::Instant::now();
        let ingested = self.ingested.load(Ordering::Relaxed);
        let uploaded = uploaded();
        TrafficReading {
            ingested,
            ingest_rate: meters.0.read(now, ingested),
            uploaded,
            upload_rate: meters.1.read(now, uploaded),
        }
    }
}
