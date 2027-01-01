//! Exclusive producer claims. ProducerSession::drop cancels the claim on failure
//! or disconnect. A successor must still wait for outstanding publication and I/O.
use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProducerKind {
    #[cfg(feature = "srt")]
    Srt,
    RawPut,
    Rtmp,
    Pull,
}

impl ProducerKind {
    /// The `ingest` value `GET /broadcasts` reports for an active producer.
    pub fn code(self) -> &'static str {
        match self {
            #[cfg(feature = "srt")]
            Self::Srt => "srt",
            Self::RawPut => "http_put",
            Self::Rtmp => "rtmp",
            Self::Pull => "pull",
        }
    }
}

pub(crate) struct ProducerAuthority {
    generation: u64,
    pub(crate) cancel: watch::Sender<bool>,
    pub(super) owner_alive: AtomicBool,
    pub(crate) ingest_busy: Arc<AtomicBool>,
    pub(crate) operation: Arc<Mutex<()>>,
    // Publication jobs are deliberately not abortable: an already queued store write must
    // settle while still holding publication authority. Jobs hold no authority/controller.
    pub(crate) jobs: StdMutex<Vec<JoinHandle<()>>>,
    pub(super) ingress: StdMutex<Option<IngressTask>>,
    transport_retirement: Option<watch::Receiver<bool>>,
    pub(super) kind: ProducerKind,
    /// When this claim was admitted; a reconnecting producer gets a new claim.
    pub(super) attached_at: std::time::Instant,
}

impl ProducerAuthority {
    /// Whether it still publishes `bc`, or has work of it left.
    pub(super) fn busy(&self, bc: &Broadcast) -> bool {
        self.owner_alive.load(Ordering::SeqCst)
            || !self.transport_retired()
            || self.ingest_busy.load(Ordering::SeqCst)
            || self.operation.try_lock().is_err()
            || bc.cursor.publication.try_lock().is_err()
            || bc.cursor.io.try_lock().is_err()
    }
    fn transport_retired(&self) -> bool {
        self.transport_retirement
            .as_ref()
            .is_none_or(|completion| *completion.borrow())
    }
    pub(super) async fn wait_transport_retired(&self) -> Result<(), BroadcastError> {
        // Completion is installed atomically with the claim and cannot be replaced.
        let completion = self.transport_retirement.clone();
        if let Some(mut completion) = completion {
            loop {
                if *completion.borrow_and_update() {
                    return Ok(());
                }
                if completion.changed().await.is_err() {
                    return Err(BroadcastError::CleanupTimeout);
                }
            }
        }
        Ok(())
    }
}

/// Completion observer for entry-owned ingress. It owns no controller/task handle, so a
/// source attachment or test may observe completion without taking join ownership away.
#[derive(Clone)]
pub struct IngressTask {
    pub(super) completion: watch::Receiver<bool>,
}
impl IngressTask {
    pub async fn wait(&self) -> Result<(), BroadcastError> {
        let mut completion = self.completion.clone();
        loop {
            if *completion.borrow_and_update() {
                return Ok(());
            }
            if completion.changed().await.is_err() {
                return Err(BroadcastError::StateInvalid);
            }
        }
    }
}

/// Noncloneable producer claim. An ingest holds its own noncloneable attempt permit.
/// Dropping the session cancels all attempts; pending operations still own their fences.
pub struct ProducerSession {
    broadcast: Broadcast,
    pub(crate) authority: Arc<ProducerAuthority>,
}

impl ProducerSession {
    pub fn open_ingest(&mut self) -> Result<BroadcastIngest, IngestError> {
        self.check().map_err(IngestError::from)?;
        if self
            .authority
            .ingest_busy
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return Err(IngestError::ActiveIngest);
        }
        Ok(BroadcastIngest::authorized(
            self.broadcast.clone(),
            self.authority.clone(),
        ))
    }

    pub fn kind(&self) -> ProducerKind {
        self.authority.kind
    }
    pub fn generation(&self) -> u64 {
        self.authority.generation
    }
    pub fn cancellation(&self) -> watch::Receiver<bool> {
        self.authority.cancel.subscribe()
    }
    pub(crate) fn generation_cancellation(&self) -> watch::Receiver<bool> {
        self.broadcast.cursor.cancel.clone()
    }
    pub fn check(&self) -> Result<(), BroadcastError> {
        self.broadcast.cursor.check()?;
        if *self.authority.cancel.borrow() {
            return Err(BroadcastError::Stopping);
        }
        Ok(())
    }
    /// RTMP holds this barrier across mux, ingest and finite finish. Cleanup waits for it
    /// without requiring the enclosing dependency-owned connection task to terminate.
    pub(crate) fn operation_barrier(&self) -> Arc<Mutex<()>> {
        self.authority.operation.clone()
    }
}
impl Drop for ProducerSession {
    fn drop(&mut self) {
        self.authority.owner_alive.store(false, Ordering::SeqCst);
        self.authority.cancel.send_replace(true);
    }
}

impl BroadcastRegistry {
    pub async fn acquire_producer(
        &self,
        name: &str,
        trackers: &[String],
        seed_registry: &SeedRegistry,
        store_bytes: u64,
        kind: ProducerKind,
    ) -> Result<(Broadcast, ProducerSession), BroadcastError> {
        self.acquire_producer_inner(name, trackers, seed_registry, store_bytes, kind, None)
            .await
    }

    /// Install transport ownership before the claim can escape an acquisition future.
    #[cfg(any(test, feature = "srt"))]
    pub(crate) async fn acquire_producer_with_retirement(
        &self,
        name: &str,
        trackers: &[String],
        seed_registry: &SeedRegistry,
        store_bytes: u64,
        kind: ProducerKind,
        retirement: watch::Receiver<bool>,
    ) -> Result<(Broadcast, ProducerSession), BroadcastError> {
        self.acquire_producer_inner(
            name,
            trackers,
            seed_registry,
            store_bytes,
            kind,
            Some(retirement),
        )
        .await
    }

    async fn acquire_producer_inner(
        &self,
        name: &str,
        trackers: &[String],
        seed_registry: &SeedRegistry,
        store_bytes: u64,
        kind: ProducerKind,
        transport_retirement: Option<watch::Receiver<bool>>,
    ) -> Result<(Broadcast, ProducerSession), BroadcastError> {
        self.source_preflight(name, true)?;
        let (entry, bc) = self
            .prepare(name, trackers, seed_registry, store_bytes, false)
            .await?;
        let _lifecycle = Self::lock_lifecycle(&entry).await?;
        let mut data = entry.state.data.lock().unwrap();
        Self::check_entry(&entry.state, &data)?;
        if data.source_detach.is_some() {
            return Err(BroadcastError::Stopping);
        }
        if let Some(source) = &data.source {
            return Err(if source.stopping {
                BroadcastError::Stopping
            } else {
                BroadcastError::ProducerConflict
            });
        }
        if let Some(old) = &data.producer {
            if old.busy(&bc) {
                return Err(BroadcastError::ProducerConflict);
            }
        }
        bc.cursor.check()?;
        let generation = self
            .next_generation
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |generation| {
                generation.checked_add(1)
            })
            .map_err(|_| BroadcastError::StateInvalid)?;
        let authority = Arc::new(ProducerAuthority {
            generation,
            cancel: watch::channel(false).0,
            owner_alive: AtomicBool::new(true),
            ingest_busy: Arc::new(AtomicBool::new(false)),
            operation: Arc::new(Mutex::new(())),
            jobs: StdMutex::new(Vec::new()),
            ingress: StdMutex::new(None),
            transport_retirement,
            kind,
            attached_at: std::time::Instant::now(),
        });
        data.producer = Some(authority.clone());
        Ok((
            bc.clone(),
            ProducerSession {
                broadcast: bc,
                authority,
            },
        ))
    }

    /// Atomically register a task while the generation is open. The future owns only its
    /// producer/session data; the entry owns the handle, avoiding controller/worker cycles.
    pub fn spawn_ingress<F, Run>(
        &self,
        name: &str,
        session: ProducerSession,
        run: Run,
    ) -> Result<IngressTask, BroadcastError>
    where
        F: Future<Output = ()> + Send + 'static,
        Run: FnOnce(ProducerSession) -> F,
    {
        let entry = self
            .by_name
            .lock()
            .unwrap()
            .get(name)
            .cloned()
            .ok_or(BroadcastError::Stopping)?;
        let data = entry.state.data.lock().unwrap();
        Self::check_entry(&entry.state, &data)?;
        if !data
            .producer
            .as_ref()
            .is_some_and(|p| Arc::ptr_eq(p, &session.authority))
        {
            return Err(BroadcastError::Stopping);
        }
        session.check()?;
        let mut tasks = entry.tasks.lock().unwrap();
        // Reap completed handles; completed tasks have no outstanding work to detach.
        tasks.retain(|task| !task.is_finished());
        let authority = session.authority.clone();
        let future = run(session);
        let (done, completion) = watch::channel(false);
        let observer = IngressTask { completion };
        *authority.ingress.lock().unwrap() = Some(observer.clone());
        let task = tokio::spawn(async move {
            future.await;
            done.send_replace(true);
        });
        let mut aborters = entry.aborters.lock().unwrap();
        aborters.retain(|abort| !abort.is_finished());
        aborters.push(task.abort_handle());
        tasks.push(task);
        Ok(observer)
    }
}
