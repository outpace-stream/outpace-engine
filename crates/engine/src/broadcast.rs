//! Exclusive broadcast producers, durable piece reservations and owned entry lifetime.

mod catalog;
mod cursor;
mod descriptor;
mod keys;
mod producer;
mod source;
mod traffic;

pub(crate) use catalog::CatalogRegistration;
pub use catalog::CatalogStatus;
#[cfg(test)]
use catalog::RegistrarFactory;
#[cfg(test)]
pub(crate) use catalog::RegistrarFuture;
pub use cursor::BroadcastCursor;
pub(crate) use cursor::{BroadcastPublication, PublishedPiece};
use cursor::{CatalogRecord, CursorSink};
pub use descriptor::BroadcastGeometry;
use descriptor::{check_store_capacity, initialize};
pub(crate) use descriptor::{preflight_broadcasts, validate_store_fits_profiles};
#[cfg(test)]
pub(crate) use keys::check_key_labels;
pub(crate) use keys::{configure_key_names, update_key_names, validate_key_labels};
use keys::{release_key_label, KeyLabels};
pub(crate) use producer::ProducerAuthority;
pub use producer::{IngressTask, ProducerKind, ProducerSession};
use source::SourceAttachment;
pub use traffic::{BroadcastTraffic, TrafficReading};

use crate::ace_provider::build_piece_store;
use crate::broadcast_ingest::{BroadcastIngest, IngestError};
use crate::broadcast_options::{
    validate_broadcast_options, BroadcastOptions, BroadcastOptionsError, ResolvedBroadcastOptions,
};
use crate::broadcast_persist::{BroadcastPersist, PersistedBroadcast};
use crate::broadcast_pull::{run_source, SourceStatus, SourceStatusWriter, ValidatedSourceConfig};
use crate::config::{CacheType, Config};
use acestream_swarm::listen::{SeedLease, SeedRegistry};
use acestream_swarm::resolve::infohash_hex;
use acestream_swarm::store::PieceStore;
use acestream_wire::bencode::Bencode;
use acestream_wire::infohash::{
    infohash_of_descriptor, infohash_of_transport, transport_file_hash,
};
use acestream_wire::live_auth::LiveSourceAuth;
use acestream_wire::transport::{decode_transport, encode_transport, TransportDescriptor};
use net::http_fetch::FetchPolicy;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, OnceLock};
use std::time::Duration;
use tokio::sync::{watch, Mutex, OwnedMutexGuard};
use tokio::task::{AbortHandle, JoinHandle};

pub const PIECE_LENGTH: u64 = 65_536;
pub const CHUNK_LENGTH: u64 = 16_384;
pub const CURSOR_PERSIST_INTERVAL: u64 = 128;
pub const CLEANUP_GRACE: Duration = Duration::from_secs(5);

pub fn valid_broadcast_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name != "."
        && name != ".."
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

/// One broadcast as `GET /broadcasts` lists it. Carries no source URL or credential.
#[derive(Clone, Debug)]
pub struct BroadcastSummary {
    pub name: String,
    pub content_id: [u8; 20],
    pub infohash: [u8; 20],
    /// The active producer, if any.
    pub ingest: Option<ProducerKind>,
    /// When the active producer attached (monotonic); `None` while idle.
    pub ingest_since: Option<std::time::Instant>,
    /// The pull source's status, exactly as `GET /broadcast/{name}/source` reports it.
    pub source: Option<crate::broadcast_pull::SourceStatus>,
    pub catalog: CatalogStatus,
    pub catalog_content_id: Option<[u8; 20]>,
    pub key_name: Option<String>,
    pub traffic: Arc<BroadcastTraffic>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum BroadcastError {
    InvalidName,
    /// Another broadcast already uses the `key:` label this one would get (#616).
    KeyLabelInUse,
    ProducerConflict,
    SourceConflict,
    OptionsConflict,
    Stopping,
    ServiceStopping,
    PersistenceFailed,
    StateInvalid,
    PieceIndexExhausted,
    CleanupTimeout,
}

impl BroadcastError {
    pub fn code(self) -> &'static str {
        match self {
            Self::InvalidName => "invalid_name",
            Self::KeyLabelInUse => "key_label_in_use",
            Self::ProducerConflict => "producer_conflict",
            Self::SourceConflict => "source_conflict",
            Self::OptionsConflict => "broadcast_options_conflict",
            Self::Stopping => "broadcast_stopping",
            Self::ServiceStopping => "broadcast_service_stopping",
            Self::PersistenceFailed => "broadcast_persistence_failed",
            Self::StateInvalid => "broadcast_state_invalid",
            Self::PieceIndexExhausted => "piece_index_exhausted",
            Self::CleanupTimeout => "broadcast_cleanup_timeout",
        }
    }
}
// Runtime/CLI may box this error directly after actual reload. Termination uses
// Debug, so every presentation must retain the fixed public code.
impl std::fmt::Debug for BroadcastError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}
impl std::fmt::Display for BroadcastError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.code())
    }
}
impl std::error::Error for BroadcastError {}

type Completion = watch::Receiver<Option<Result<(), BroadcastError>>>;

async fn completed(mut rx: Completion) -> Result<(), BroadcastError> {
    loop {
        if let Some(result) = *rx.borrow_and_update() {
            return result;
        }
        if rx.changed().await.is_err() {
            return Err(BroadcastError::StateInvalid);
        }
    }
}

pub(crate) async fn cancelled(rx: &mut watch::Receiver<bool>) {
    loop {
        if *rx.borrow_and_update() {
            return;
        }
        if rx.changed().await.is_err() {
            return;
        }
    }
}

#[derive(Clone)]
pub struct Broadcast {
    pub infohash: [u8; 20],
    pub content_id: [u8; 20],
    pub transport_bytes: Arc<Vec<u8>>,
    pub geometry: BroadcastGeometry,
    pub trackers: Arc<Vec<String>>,
    pub store: Arc<Mutex<PieceStore>>,
    pub auth: Arc<LiveSourceAuth>,
    pub cursor: Arc<BroadcastCursor>,
    pub traffic: Arc<BroadcastTraffic>,
}

struct EntryData {
    broadcast: Option<Broadcast>,
    lease: Option<SeedLease>,
    invalid: Option<BroadcastError>,
    stopping: bool,
    closed: bool,
    producer: Option<Arc<ProducerAuthority>>,
    announcing: bool,
    /// Announcing was asked for while there was no inbound port to announce.
    announce_waiting: bool,
    source: Option<SourceAttachment>,
    source_detach: Option<(Completion, tokio::time::Instant)>,
}
struct EntryState {
    capacity_invalid: AtomicBool,
    data: StdMutex<EntryData>,
    cancel: watch::Sender<bool>,
    service_closed: Arc<AtomicBool>,
    io: Arc<Mutex<()>>,
    publication: Arc<Mutex<()>>,
}
struct StopJob {
    completion: Completion,
    deadline: tokio::time::Instant,
    _join: JoinHandle<()>,
}
struct BroadcastEntry {
    state: Arc<EntryState>,
    lifecycle: Arc<Mutex<()>>,
    source_gate: Arc<Mutex<()>>,
    initializers: StdMutex<Vec<JoinHandle<()>>>,
    tasks: StdMutex<Vec<JoinHandle<()>>>,
    aborters: StdMutex<Vec<AbortHandle>>,
    stop: StdMutex<Option<StopJob>>,
}
impl BroadcastEntry {
    fn new(service_closed: Arc<AtomicBool>) -> Self {
        Self {
            state: Arc::new(EntryState {
                capacity_invalid: AtomicBool::new(false),
                data: StdMutex::new(EntryData {
                    broadcast: None,
                    lease: None,
                    invalid: None,
                    stopping: false,
                    closed: false,
                    producer: None,
                    announcing: false,
                    announce_waiting: false,
                    source: None,
                    source_detach: None,
                }),
                cancel: watch::channel(false).0,
                service_closed,
                io: Arc::new(Mutex::new(())),
                publication: Arc::new(Mutex::new(())),
            }),
            lifecycle: Arc::new(Mutex::new(())),
            source_gate: Arc::new(Mutex::new(())),
            initializers: StdMutex::new(Vec::new()),
            tasks: StdMutex::new(Vec::new()),
            aborters: StdMutex::new(Vec::new()),
            stop: StdMutex::new(None),
        }
    }
    fn stop_admissions(&self) {
        let mut data = self.state.data.lock().unwrap();
        data.stopping = true;
        if let Some(source) = &data.source {
            source.status.stopping();
        }
        self.state.cancel.send_replace(true);
        if let Some(producer) = &data.producer {
            producer.cancel.send_replace(true);
        }
    }
    fn abort_async(&self) {
        for abort in self.aborters.lock().unwrap().iter() {
            abort.abort();
        }
    }
}

/// Registry map locks only locate controllers; joins and all filesystem work are per entry.
pub struct BroadcastRegistry {
    /// Origination profiles by name (`broadcast.options`), read at identity admission. Live:
    /// replaced as a whole; minted identities keep the profile they were admitted with.
    options: StdMutex<Arc<BTreeMap<String, BroadcastOptions>>>,
    by_name: Arc<StdMutex<BTreeMap<String, Arc<BroadcastEntry>>>>,
    closed: Arc<AtomicBool>,
    service_cancel: watch::Sender<bool>,
    next_generation: AtomicU64,
    persist: Option<BroadcastPersist>,
    cache_type: CacheType,
    cache_dir: PathBuf,
    shutdown_deadline: StdMutex<Option<tokio::time::Instant>>,
    source_policy: watch::Sender<FetchPolicy>,
    /// Opt-in AceStream catalog registration of announced broadcasts.
    catalog_registration: AtomicBool,
    /// False in private peer mode: no broadcast registers, whatever its saved intent.
    catalog_allowed: AtomicBool,
    /// Catalog content ids by the broadcast's own transport hash. Keyed by transport, so a
    /// deleted and recreated name can never report the old identity's id.
    catalog_ids: Arc<StdMutex<BTreeMap<[u8; 20], [u8; 20]>>>,
    /// Publishes `key:` names (#616); `None` unless a broadcast may have one.
    key_publisher: StdMutex<Option<Arc<crate::key_names::Publisher>>>,
    /// `OUTPACE_BROADCAST_KEY_NAMES`: every broadcast gets a key name, not only opted-in ones.
    key_names_all: AtomicBool,
    /// Who owns each `key:` label ([`KeyLabel`]). May be taken with entry state held, never the
    /// other way round; the publisher's locks nest inside it.
    key_labels: Arc<KeyLabels>,
    /// The engine's traffic totals (#745), which a removed broadcast folds into.
    traffic: OnceLock<Arc<crate::traffic::EngineTraffic>>,
    #[cfg(test)]
    source_hooks: StdMutex<crate::broadcast_pull::SourceTestHooks>,
    #[cfg(test)]
    announcer: StdMutex<Option<AnnouncerFactory>>,
    #[cfg(test)]
    registrar: StdMutex<Option<RegistrarFactory>>,
}

type AnnounceFuture = Pin<Box<dyn Future<Output = ()> + Send>>;
#[cfg(test)]
pub(crate) type AnnouncerFactory =
    Arc<dyn Fn([u8; 20], Vec<String>) -> AnnounceFuture + Send + Sync>;
impl BroadcastRegistry {
    pub fn new() -> Arc<Self> {
        Self::configured(None, CacheType::Memory, PathBuf::new())
    }
    pub fn with_persist(data_dir: &Path, cache_type: CacheType, cache_dir: PathBuf) -> Arc<Self> {
        Self::configured(Some(BroadcastPersist::new(data_dir)), cache_type, cache_dir)
    }
    fn configured(
        persist: Option<BroadcastPersist>,
        cache_type: CacheType,
        cache_dir: PathBuf,
    ) -> Arc<Self> {
        Self::configured_with_options(persist, cache_type, cache_dir, BTreeMap::new())
    }
    pub fn new_with_options(
        options: BTreeMap<String, BroadcastOptions>,
    ) -> Result<Arc<Self>, BroadcastOptionsError> {
        validate_broadcast_options(&options)?;
        Ok(Self::configured_with_options(
            None,
            CacheType::Memory,
            PathBuf::new(),
            options,
        ))
    }
    pub fn with_persist_and_options(
        data_dir: &Path,
        cache_type: CacheType,
        cache_dir: PathBuf,
        options: BTreeMap<String, BroadcastOptions>,
    ) -> Result<Arc<Self>, BroadcastOptionsError> {
        validate_broadcast_options(&options)?;
        Ok(Self::configured_with_options(
            Some(BroadcastPersist::new(data_dir)),
            cache_type,
            cache_dir,
            options,
        ))
    }
    fn configured_with_options(
        persist: Option<BroadcastPersist>,
        cache_type: CacheType,
        cache_dir: PathBuf,
        options: BTreeMap<String, BroadcastOptions>,
    ) -> Arc<Self> {
        Arc::new(Self {
            options: StdMutex::new(Arc::new(options)),
            by_name: Arc::new(StdMutex::new(BTreeMap::new())),
            closed: Arc::new(AtomicBool::new(false)),
            service_cancel: watch::channel(false).0,
            next_generation: AtomicU64::new(1),
            persist,
            cache_type,
            cache_dir,
            shutdown_deadline: StdMutex::new(None),
            source_policy: watch::channel(FetchPolicy::default()).0,
            catalog_registration: AtomicBool::new(false),
            catalog_allowed: AtomicBool::new(true),
            catalog_ids: Arc::new(StdMutex::new(BTreeMap::new())),
            key_publisher: StdMutex::new(None),
            key_names_all: AtomicBool::new(false),
            key_labels: Arc::new(StdMutex::new(BTreeMap::new())),
            traffic: OnceLock::new(),
            #[cfg(test)]
            source_hooks: StdMutex::new(crate::broadcast_pull::SourceTestHooks::default()),
            #[cfg(test)]
            announcer: StdMutex::new(None),
            #[cfg(test)]
            registrar: StdMutex::new(None),
        })
    }
    #[cfg(test)]
    pub(crate) fn with_test_persist(persist: BroadcastPersist) -> Arc<Self> {
        Self::configured(Some(persist), CacheType::Memory, PathBuf::new())
    }
    #[cfg(test)]
    pub(crate) fn set_test_announcer(&self, factory: AnnouncerFactory) {
        *self.announcer.lock().unwrap() = Some(factory);
    }

    pub fn is_service_stopping(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }
    pub(crate) fn service_cancellation(&self) -> watch::Receiver<bool> {
        self.service_cancel.subscribe()
    }

    fn entry(&self, name: &str) -> Result<Arc<BroadcastEntry>, BroadcastError> {
        if !valid_broadcast_name(name) {
            return Err(BroadcastError::InvalidName);
        }
        let mut map = self.by_name.lock().unwrap();
        if self.closed.load(Ordering::SeqCst) {
            return Err(BroadcastError::ServiceStopping);
        }
        Ok(map
            .entry(name.to_owned())
            .or_insert_with(|| Arc::new(BroadcastEntry::new(self.closed.clone())))
            .clone())
    }
    fn check_entry(state: &EntryState, data: &EntryData) -> Result<(), BroadcastError> {
        if state.service_closed.load(Ordering::SeqCst) {
            return Err(BroadcastError::ServiceStopping);
        }
        if data.stopping || data.closed {
            return Err(BroadcastError::Stopping);
        }
        if let Some(error) = data.invalid {
            return Err(error);
        }
        Ok(())
    }
    pub async fn get(&self, name: &str) -> Option<Broadcast> {
        let entry = self.by_name.lock().unwrap().get(name).cloned()?;
        let data = entry.state.data.lock().unwrap();
        if data.stopping || data.closed {
            None
        } else {
            data.broadcast.clone()
        }
    }
    pub(crate) fn get_by_infohash(&self, infohash: &[u8; 20]) -> Option<Broadcast> {
        self.by_name.lock().unwrap().values().find_map(|entry| {
            let data = entry.state.data.lock().unwrap();
            data.broadcast
                .as_ref()
                .filter(|bc| &bc.infohash == infohash && !data.stopping && !data.closed)
                .cloned()
        })
    }

    pub async fn names(&self) -> Vec<String> {
        self.by_name
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(name, entry)| {
                let data = entry.state.data.lock().unwrap();
                (data.broadcast.is_some() && !data.stopping && !data.closed).then(|| name.clone())
            })
            .collect()
    }

    /// A name-ordered snapshot of every listed broadcast, for `GET /broadcasts`. Lists the
    /// same broadcasts `get`/`names` do. Takes only short synchronous locks (map, then each
    /// entry's data, then the catalog/key maps one at a time), never an ingest/io lock.
    pub fn list(&self) -> Vec<BroadcastSummary> {
        let entries: Vec<_> = self
            .by_name
            .lock()
            .unwrap()
            .iter()
            .map(|(name, entry)| (name.clone(), entry.clone()))
            .collect();
        entries
            .into_iter()
            .filter_map(|(name, entry)| {
                let (broadcast, ingest, source) = {
                    let data = entry.state.data.lock().unwrap();
                    if data.stopping || data.closed {
                        return None;
                    }
                    let broadcast = data.broadcast.clone()?;
                    let ingest = data
                        .producer
                        .as_ref()
                        .filter(|p| p.owner_alive.load(Ordering::SeqCst))
                        .map(|p| (p.kind, p.attached_at));
                    let source = data.source.as_ref().map(|s| s.status.snapshot());
                    (broadcast, ingest, source)
                };
                let catalog_content_id = self.catalog_content_id(&broadcast.content_id);
                let catalog = if catalog_content_id.is_some() {
                    CatalogStatus::Registered
                } else if !self.catalog_allowed.load(Ordering::SeqCst) {
                    CatalogStatus::Disabled
                } else if self.catalog_registration.load(Ordering::SeqCst)
                    || broadcast.cursor.register_intent()
                {
                    CatalogStatus::Pending
                } else {
                    CatalogStatus::Off
                };
                Some(BroadcastSummary {
                    key_name: self.key_name(&name),
                    name,
                    content_id: broadcast.content_id,
                    infohash: broadcast.infohash,
                    ingest: ingest.map(|(kind, _)| kind),
                    ingest_since: ingest.map(|(_, since)| since),
                    source,
                    catalog,
                    catalog_content_id,
                    traffic: broadcast.traffic.clone(),
                })
            })
            .collect()
    }

    /// Fold each broadcast's traffic into `traffic` when it is removed (#745). Only the first
    /// call takes effect.
    pub fn set_traffic(&self, traffic: Arc<crate::traffic::EngineTraffic>) {
        let _ = self.traffic.set(traffic);
    }

    /// The traffic of every loaded broadcast, stopping ones included (their cursor stops
    /// counting once they are removed), for the engine's traffic totals.
    pub(crate) fn traffic_sources(&self) -> Vec<Arc<BroadcastTraffic>> {
        let entries: Vec<_> = self.by_name.lock().unwrap().values().cloned().collect();
        entries
            .iter()
            .filter_map(|entry| {
                let data = entry.state.data.lock().unwrap();
                let broadcast = data.broadcast.as_ref()?;
                Some(broadcast.traffic.clone())
            })
            .collect()
    }

    async fn lock_lifecycle(entry: &BroadcastEntry) -> Result<OwnedMutexGuard<()>, BroadcastError> {
        {
            let data = entry.state.data.lock().unwrap();
            Self::check_entry(&entry.state, &data)?;
        }
        let mut cancel = entry.state.cancel.subscribe();
        tokio::select! {
            biased;
            () = cancelled(&mut cancel) => {
                if entry.state.service_closed.load(Ordering::SeqCst) {
                    Err(BroadcastError::ServiceStopping)
                } else { Err(BroadcastError::Stopping) }
            }
            guard = entry.lifecycle.clone().lock_owned() => Ok(guard),
        }
    }

    async fn prepare(
        &self,
        name: &str,
        trackers: &[String],
        seed_registry: &SeedRegistry,
        store_bytes: u64,
        require_persisted: bool,
    ) -> Result<(Arc<BroadcastEntry>, Broadcast), BroadcastError> {
        let entry = self.entry(name)?;
        let lifecycle = Self::lock_lifecycle(&entry).await?;
        {
            let data = entry.state.data.lock().unwrap();
            Self::check_entry(&entry.state, &data)?;
            if let Some(bc) = &data.broadcast {
                check_store_capacity(bc.geometry, store_bytes, self.cache_type)?;
                return Ok((entry.clone(), bc.clone()));
            }
        }
        // One snapshot of the profiles for the whole admission, its key label included.
        let profiles = self.options();
        // The key label is taken at admission, so two broadcasts can never share a key name.
        // A new broadcast whose label is held is refused; a saved one resumes without one.
        let key_label = match self.reserve_key_label(name, &profiles) {
            Ok(reserved) => reserved,
            Err(holder) if require_persisted => {
                crate::alog!(
                    "[keyname] {name}: no key name: its label is used by broadcast {holder}"
                );
                None
            }
            Err(_) => return Err(BroadcastError::KeyLabelInUse),
        };
        let state = entry.state.clone();
        let name = name.to_owned();
        let mut options = profiles.get(&name).cloned().unwrap_or_default();
        if options.register && !self.catalog_allowed.load(Ordering::SeqCst) {
            // A private-era descriptor must never publish later without a fresh opt-in.
            options.register = false;
            crate::alog!("[broadcast] {name}: profile register ignored in private peer mode");
        }
        let trackers = trackers.to_vec();
        let seed_registry = seed_registry.clone();
        let persist = self.persist.clone();
        let cache_type = self.cache_type;
        let cache_dir = self.cache_dir.clone();
        let catalog_ids = self.catalog_ids.clone();
        let (tx, rx) = watch::channel(None);
        // Ownership is committed before waiting: cancellation of the HTTP/CLI caller cannot
        // drop an in-flight initialization or free its lifecycle/I/O fence.
        let job = tokio::spawn(async move {
            let _lifecycle = lifecycle;
            let io = state.io.clone().lock_owned().await;
            let init_state = state.clone();
            let result = tokio::task::spawn_blocking(move || {
                let _io = io;
                initialize(
                    &name,
                    &options,
                    &trackers,
                    &seed_registry,
                    store_bytes,
                    persist,
                    cache_type,
                    cache_dir,
                    &init_state,
                    require_persisted,
                )
            })
            .await
            .unwrap_or(Err(BroadcastError::StateInvalid));
            if let Some(key_label) = key_label {
                match &result {
                    Ok(_) => key_label.commit(),
                    Err(_) => key_label.roll_back(),
                }
            }
            let mut data = state.data.lock().unwrap();
            let outcome = match result {
                Ok((bc, lease)) => {
                    // A saved catalog id replaces the checktorrent round on resume.
                    if let Some(id) = bc.cursor.catalog.lock().unwrap().id {
                        catalog_ids.lock().unwrap().insert(bc.content_id, id);
                    }
                    data.broadcast = Some(bc);
                    data.lease = Some(lease);
                    Self::check_entry(&state, &data)
                }
                Err(error) => {
                    // A failed save wrote no identity and published nothing, so a later
                    // admission retries from what is on disk. Rejected state stays fenced.
                    if error != BroadcastError::PersistenceFailed {
                        data.invalid = Some(error);
                    }
                    Err(error)
                }
            };
            tx.send_replace(Some(outcome));
        });
        entry.initializers.lock().unwrap().push(job);
        let mut cancel = entry.state.cancel.subscribe();
        tokio::select! {
            biased;
            () = cancelled(&mut cancel) => {
                return Err(if entry.state.service_closed.load(Ordering::SeqCst) {
                    BroadcastError::ServiceStopping
                } else { BroadcastError::Stopping });
            }
            result = completed(rx) => result?,
        }
        let bc = entry
            .state
            .data
            .lock()
            .unwrap()
            .broadcast
            .clone()
            .ok_or(BroadcastError::StateInvalid)?;
        Ok((entry, bc))
    }

    pub async fn mint(
        &self,
        name: &str,
        trackers: &[String],
        seed_registry: &SeedRegistry,
        store_bytes: u64,
    ) -> Result<Broadcast, BroadcastError> {
        let (_, bc) = self
            .prepare(name, trackers, seed_registry, store_bytes, false)
            .await?;
        bc.cursor.check()?;
        Ok(bc)
    }

    /// The origination profiles new identity admissions use.
    fn options(&self) -> Arc<BTreeMap<String, BroadcastOptions>> {
        self.options.lock().unwrap().clone()
    }

    #[cfg(test)]
    pub(crate) fn profiles(&self) -> Arc<BTreeMap<String, BroadcastOptions>> {
        self.options()
    }

    /// Use `options` (validated) for every identity admitted afterwards
    /// (`broadcast.options`). A minted identity keeps the profile it was admitted with.
    pub(crate) fn set_options(&self, options: BTreeMap<String, BroadcastOptions>) {
        *self.options.lock().unwrap() = Arc::new(options);
    }

    /// Startup reconstructs/reserves identities but starts no network work. Invalid names
    /// retain their tombstones; a directory-enumeration failure is a startup error.
    pub async fn reload_persisted(
        &self,
        seed_registry: &SeedRegistry,
        store_bytes: u64,
        configured_sources: &BTreeSet<String>,
    ) -> Result<Vec<Broadcast>, BroadcastError> {
        let Some(persist) = &self.persist else {
            return Ok(Vec::new());
        };
        let persist = persist.clone();
        let records = tokio::task::spawn_blocking(move || persist.load_all())
            .await
            .map_err(|_| BroadcastError::StateInvalid)?
            .map_err(|_| BroadcastError::PersistenceFailed)?;
        let mut out = Vec::new();
        for (name, _record) in records {
            if !valid_broadcast_name(&name) {
                let mut map = self.by_name.lock().unwrap();
                let entry = map
                    .entry(name)
                    .or_insert_with(|| Arc::new(BroadcastEntry::new(self.closed.clone())));
                entry.state.data.lock().unwrap().invalid = Some(BroadcastError::StateInvalid);
                crate::alog!("[broadcast] persisted state rejected: broadcast_state_invalid");
                continue;
            }
            // Re-read and validate inside prepare's owned lifecycle/I/O fences. The
            // enumeration snapshot cannot authorize a later, replaced record.
            let restored = self
                .prepare(&name, &[], seed_registry, store_bytes, true)
                .await
                .and_then(|(_, bc)| {
                    bc.cursor.check()?;
                    Ok(bc)
                });
            match restored {
                Ok(bc) => out.push(bc),
                Err(error) => {
                    let capacity_invalid =
                        self.by_name
                            .lock()
                            .unwrap()
                            .get(&name)
                            .is_some_and(|entry| {
                                entry.state.capacity_invalid.load(Ordering::SeqCst)
                                    || entry
                                        .state
                                        .data
                                        .lock()
                                        .unwrap()
                                        .broadcast
                                        .as_ref()
                                        .is_some_and(|bc| {
                                            check_store_capacity(
                                                bc.geometry,
                                                store_bytes,
                                                self.cache_type,
                                            )
                                            .is_err()
                                        })
                            });
                    if capacity_invalid
                        || !matches!(
                            error,
                            BroadcastError::StateInvalid | BroadcastError::PieceIndexExhausted
                        )
                        || self.options().contains_key(&name)
                        || configured_sources.contains(&name)
                    {
                        return Err(error);
                    }
                    crate::alog!("[broadcast] persisted state rejected: {}", error.code());
                }
            }
        }
        Ok(out)
    }

    /// Start announcing the broadcasts that could not before: a reload gave `port` a value.
    pub(crate) async fn announce_waiting(&self, port: &watch::Receiver<Option<u16>>) {
        let entries: Vec<_> = self
            .by_name
            .lock()
            .unwrap()
            .iter()
            .map(|(name, entry)| (name.clone(), entry.clone()))
            .collect();
        for (name, entry) in entries {
            let waiting = entry.state.data.lock().unwrap().announce_waiting;
            if waiting {
                // One that ended meanwhile refuses, and has nothing to announce.
                let _ = self.ensure_announcing(&name, port.clone()).await;
            }
        }
    }

    pub async fn ensure_announcing(
        &self,
        name: &str,
        port: watch::Receiver<Option<u16>>,
    ) -> Result<(), BroadcastError> {
        let entry = self
            .by_name
            .lock()
            .unwrap()
            .get(name)
            .cloned()
            .ok_or(BroadcastError::StateInvalid)?;
        let mut data = entry.state.data.lock().unwrap();
        Self::check_entry(&entry.state, &data)?;
        if data.announcing {
            return Ok(());
        }
        if port.borrow().is_none() {
            data.announce_waiting = true;
            return Ok(());
        }
        let bc = data
            .broadcast
            .as_ref()
            .ok_or(BroadcastError::StateInvalid)?;
        bc.cursor.check()?;
        let mut tasks = entry.tasks.lock().unwrap();
        let trackers = bc.trackers.as_ref();
        for id in [bc.infohash, bc.content_id] {
            #[cfg(test)]
            let factory = self.announcer.lock().unwrap().clone();
            #[cfg(test)]
            let announce: AnnounceFuture = match factory {
                Some(factory) => factory(id, trackers.to_vec()),
                None => Box::pin(crate::ace_provider::announce_infohash_periodically_dynamic(
                    trackers.to_vec(),
                    id,
                    port.clone(),
                )),
            };
            #[cfg(not(test))]
            let announce: AnnounceFuture =
                Box::pin(crate::ace_provider::announce_infohash_periodically_dynamic(
                    trackers.to_vec(),
                    id,
                    port.clone(),
                ));
            let mut cancel = entry.state.cancel.subscribe();
            let task = tokio::spawn(async move {
                tokio::select! { biased; () = cancelled(&mut cancel) => {}, () = announce => {} }
            });
            entry.aborters.lock().unwrap().push(task.abort_handle());
            tasks.push(task);
        }
        if self.catalog_registration.load(Ordering::SeqCst) || bc.cursor.register_intent() {
            self.start_registration(&entry, &mut tasks, name, bc);
        }
        self.start_key_name(&entry, &mut tasks, name, bc);
        data.announcing = true;
        data.announce_waiting = false;
        Ok(())
    }

    pub fn cleanup_deadline(&self) -> tokio::time::Instant {
        *self
            .shutdown_deadline
            .lock()
            .unwrap()
            .get_or_insert_with(|| tokio::time::Instant::now() + CLEANUP_GRACE)
    }

    /// Whether [`Self::cleanup_deadline`] started the one shutdown grace of this registry.
    #[cfg(test)]
    pub(crate) fn grace_started(&self) -> bool {
        self.shutdown_deadline.lock().unwrap().is_some()
    }

    pub fn close_admissions(&self) {
        self.cleanup_deadline();
        let map = self.by_name.lock().unwrap();
        self.closed.store(true, Ordering::SeqCst);
        self.service_cancel.send_replace(true);
        for entry in map.values() {
            entry.stop_admissions();
        }
    }

    fn start_stop(
        &self,
        name: &str,
        entry: &BroadcastEntry,
        delete: bool,
        deadline: tokio::time::Instant,
    ) -> (Completion, tokio::time::Instant) {
        let mut stop = entry.stop.lock().unwrap();
        if let Some(job) = stop.as_ref() {
            let result = *job.completion.borrow();
            if result.is_none() || result == Some(Ok(())) {
                return (job.completion.clone(), job.deadline.min(deadline));
            }
            // Only an explicit subsequent call retries a settled failed deletion.
        }
        entry.stop_admissions();
        let state = entry.state.clone();
        let lifecycle = entry.lifecycle.clone();
        let tasks = std::mem::take(&mut *entry.tasks.lock().unwrap());
        let initializers = std::mem::take(&mut *entry.initializers.lock().unwrap());
        let persist = self.persist.clone();
        let name = name.to_owned();
        let key_labels = Arc::clone(&self.key_labels);
        let map = Arc::downgrade(&self.by_name);
        let traffic = self.traffic.get().cloned();
        let (tx, rx) = watch::channel(None);
        let job = tokio::spawn(async move {
            let _lifecycle = lifecycle.lock_owned().await;
            for init in initializers {
                let _ = init.await;
            }
            for task in tasks {
                let _ = task.await;
            }
            let producer = state.data.lock().unwrap().producer.clone();
            let _operation = if let Some(producer) = &producer {
                Some(producer.operation.clone().lock_owned().await)
            } else {
                None
            };
            if let Some(producer) = &producer {
                let jobs = std::mem::take(&mut *producer.jobs.lock().unwrap());
                for job in jobs {
                    let _ = job.await;
                }
                if let Err(error) = producer.wait_transport_retired().await {
                    // Preserve the entry, seed and authority when native cleanup is
                    // unconfirmed. A failed observer is not a retirement acknowledgment.
                    tx.send_replace(Some(Err(error)));
                    return;
                }
            }
            let _publication = state.publication.clone().lock_owned().await;
            let io = state.io.clone().lock_owned().await;
            let bc = state.data.lock().unwrap().broadcast.clone();
            if let Some(bc) = &bc {
                bc.cursor.closed.store(true, Ordering::SeqCst);
                let jobs = std::mem::take(&mut *bc.cursor.io_jobs.lock().unwrap());
                for job in jobs {
                    let _ = job.await;
                }
            }
            // Keep the guard and blocking handle in this non-abortable stop continuation.
            let result = if delete {
                if let Some(persist) = persist {
                    let name = name.clone();
                    tokio::task::spawn_blocking(move || {
                        let _io = io;
                        persist
                            .delete(&name)
                            .map_err(|_| BroadcastError::PersistenceFailed)
                    })
                    .await
                    .unwrap_or(Err(BroadcastError::StateInvalid))
                } else {
                    drop(io);
                    Ok(())
                }
            } else {
                drop(io);
                Ok(())
            };
            if result.is_ok() {
                let mut data = state.data.lock().unwrap();
                let lease = data.lease.take();
                data.broadcast.take();
                data.producer.take();
                data.source.take();
                data.closed = true;
                drop(data);
                drop(lease);
                if let (Some(traffic), Some(bc)) = (&traffic, &bc) {
                    // After the lease dropped, so no peer can be admitted uncounted (#745).
                    traffic.retire_broadcast(&bc.traffic);
                }
                if delete {
                    // Here, not in the caller, which can time out or go away first. Before the
                    // entry goes: until then no new identity of this name can be admitted.
                    release_key_label(&key_labels, &name);
                    if let Some(map) = map.upgrade() {
                        let mut map = map.lock().unwrap();
                        // Locate by state identity; never remove a replacement controller.
                        map.retain(|_, current| !Arc::ptr_eq(&current.state, &state));
                    }
                }
            }
            tx.send_replace(Some(result));
        });
        *stop = Some(StopJob {
            completion: rx.clone(),
            deadline,
            _join: job,
        });
        (rx, deadline)
    }

    pub async fn delete(&self, name: &str) -> Result<(), BroadcastError> {
        if !valid_broadcast_name(name) {
            return Err(BroadcastError::InvalidName);
        }
        let entry = {
            let mut map = self.by_name.lock().unwrap();
            if self.closed.load(Ordering::SeqCst) {
                return Err(BroadcastError::ServiceStopping);
            }
            map.entry(name.to_owned())
                .or_insert_with(|| Arc::new(BroadcastEntry::new(self.closed.clone())))
                .clone()
        };
        let (rx, deadline) = self.start_stop(
            name,
            &entry,
            true,
            tokio::time::Instant::now() + CLEANUP_GRACE,
        );
        match tokio::time::timeout_at(deadline, completed(rx)).await {
            Ok(result) => result,
            Err(_) => {
                entry.abort_async();
                Err(BroadcastError::CleanupTimeout)
            }
        }
    }

    pub async fn shutdown(&self) -> Result<(), BroadcastError> {
        self.close_admissions();
        let entries: Vec<_> = self
            .by_name
            .lock()
            .unwrap()
            .iter()
            .map(|(name, entry)| (name.clone(), entry.clone()))
            .collect();
        let deadline = self.cleanup_deadline();
        let stops: Vec<_> = entries
            .iter()
            .map(|(name, entry)| self.start_stop(name, entry, false, deadline))
            .collect();
        let mut outcome = Ok(());
        for (stop, stop_deadline) in stops {
            match tokio::time::timeout_at(stop_deadline, completed(stop)).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    outcome = Err(error);
                }
                Err(_) => {
                    for (_, entry) in &entries {
                        entry.abort_async();
                    }
                    outcome = Err(BroadcastError::CleanupTimeout);
                }
            }
        }
        outcome
    }
}

impl Drop for BroadcastRegistry {
    fn drop(&mut self) {
        // Async shutdown is the normal joined path. This backstop also fences publication
        // when a serving caller is canceled or drops its final registry owner unexpectedly.
        self.close_admissions();
        for entry in self.by_name.lock().unwrap().values() {
            entry.abort_async();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn registry() -> (Arc<BroadcastRegistry>, SeedRegistry) {
        (BroadcastRegistry::new(), SeedRegistry::new())
    }

    fn tmp_dir() -> crate::test_dir::TestDir {
        crate::test_dir::TestDir::new("bc-test")
    }

    #[tokio::test]
    async fn minted_broadcast_decodes_to_a_live_descriptor_with_our_pubkey() {
        let options = std::collections::BTreeMap::from([(
            "test".to_owned(),
            crate::broadcast_options::BroadcastOptions {
                title: Some("Test Stream".to_owned()),
                ..Default::default()
            },
        )]);
        let registry = BroadcastRegistry::new_with_options(options).unwrap();
        let seed = SeedRegistry::new();
        let bc = registry
            .mint(
                "test",
                &["udp://t.example:1/announce".into()],
                &seed,
                1 << 20,
            )
            .await
            .unwrap();
        let decoded = decode_transport(&bc.transport_bytes).unwrap();
        assert_eq!(decoded.name, "Test Stream");
        assert_eq!(decoded.piece_length, PIECE_LENGTH);
        assert_eq!(decoded.chunk_length, CHUNK_LENGTH);
        assert_eq!(decoded.bitrate, Some(8375));
        assert!(decoded.is_live);
        assert!((120..=128).contains(&decoded.pubkey.len()));
        assert_eq!(decoded.trackers, vec!["udp://t.example:1/announce"]);
    }

    #[tokio::test]
    async fn minted_descriptor_hash_and_seed_metadata_match() {
        let (registry, seed) = registry();
        let bc = registry
            .mint(
                "channel",
                &["udp://tracker.example:2710/announce".into()],
                &seed,
                1 << 20,
            )
            .await
            .unwrap();
        assert_eq!(bc.infohash, infohash_of_transport(&bc.transport_bytes));
        assert_eq!(bc.content_id, transport_file_hash(&bc.transport_bytes));
        assert_eq!(
            seed.metadata(&bc.content_id).as_deref().map(Vec::as_slice),
            Some(bc.transport_bytes.as_slice())
        );
        assert!(seed.serves(&bc.infohash));
        assert!(seed.serves(&bc.content_id));
    }

    #[tokio::test]
    async fn delete_releases_seed_lease_and_allows_a_fresh_identity() {
        let dir = tmp_dir();
        let seed = SeedRegistry::new();
        let registry = BroadcastRegistry::with_persist(&dir, CacheType::Memory, PathBuf::new());
        let old = registry.mint("channel", &[], &seed, 1 << 20).await.unwrap();
        assert!(seed.serves(&old.infohash));
        registry.delete("channel").await.unwrap();
        assert!(BroadcastPersist::new(&dir)
            .load("channel")
            .unwrap()
            .is_none());
        assert!(!seed.serves(&old.infohash));
        assert!(!seed.serves(&old.content_id));
        let new = registry.mint("channel", &[], &seed, 1 << 20).await.unwrap();
        assert_ne!(old.infohash, new.infohash);
    }

    #[tokio::test]
    async fn persisted_identity_reloads_with_exclusive_reservation() {
        let dir = tmp_dir();
        let seed1 = SeedRegistry::new();
        let first = BroadcastRegistry::with_persist(&dir, CacheType::Memory, PathBuf::new())
            .mint("news", &[], &seed1, 1 << 20)
            .await
            .unwrap();
        let seed2 = SeedRegistry::new();
        let second_registry =
            BroadcastRegistry::with_persist(&dir, CacheType::Memory, PathBuf::new());
        let loaded = second_registry
            .reload_persisted(&seed2, 1 << 20, &std::collections::BTreeSet::new())
            .await
            .unwrap();
        let second = loaded
            .into_iter()
            .find(|bc| bc.infohash == first.infohash)
            .unwrap();
        assert_eq!(second.transport_bytes, first.transport_bytes);
        assert_eq!(second.auth.pubkey_der(), first.auth.pubkey_der());
        assert_eq!(second.cursor.start_piece(), CURSOR_PERSIST_INTERVAL);
        assert_eq!(second.cursor.reserved_until(), CURSOR_PERSIST_INTERVAL * 2);
        assert!(seed2.serves(&second.infohash));
    }

    #[tokio::test]
    async fn different_names_get_different_infohashes() {
        let (registry, seed) = registry();
        let a = registry.mint("a", &[], &seed, 1 << 20).await.unwrap();
        let b = registry.mint("b", &[], &seed, 1 << 20).await.unwrap();
        assert_ne!(a.infohash, b.infohash);
    }
}

#[cfg(test)]
mod tests_catalog;
#[cfg(test)]
mod tests_key_labels;
#[cfg(test)]
mod tests_options51;
#[cfg(test)]
mod tests_pull206;

#[cfg(test)]
#[path = "broadcast/tests_srt.rs"]
mod tests_srt;
