//! Registration requests serialize with entry lifecycle changes. The entry owns
//! the retry task and cancels it when admissions close.
use super::*;

/// Catalog registration as `GET /broadcasts` reports it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CatalogStatus {
    /// Not registering: the broadcast has no saved registration choice.
    Off,
    /// Registration chosen (per broadcast or engine-wide); it starts once the broadcast
    /// announces, or is in progress.
    Pending,
    /// Registered; `catalog_content_id` is known.
    Registered,
    /// Private peer mode: the catalog is never used.
    Disabled,
}

impl CatalogStatus {
    pub fn code(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Pending => "pending",
            Self::Registered => "registered",
            Self::Disabled => "disabled",
        }
    }
}

/// Outcome of a registration request for one broadcast name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CatalogRegistration {
    /// No broadcast identity exists under the name.
    Unknown,
    /// Registered; the catalog content id is known.
    Registered([u8; 20]),
    /// Intent saved; registration runs in the background.
    Pending,
}

pub(crate) type RegistrarFuture = Pin<Box<dyn Future<Output = Result<[u8; 20], String>> + Send>>;
/// Registers one transport with the catalog. Boxed so the retry task has a single type.
pub(crate) type RegistrarFactory = Arc<dyn Fn(Arc<Vec<u8>>) -> RegistrarFuture + Send + Sync>;

fn catalog_registrar() -> RegistrarFactory {
    Arc::new(|transport| {
        Box::pin(async move {
            acestream_swarm::catalog_register::register_live_transport(&transport)
                .await
                .map_err(|error| format!("{error:?}"))
        })
    })
}

/// The cancellable registration task, boxed so both callers spawn one small type.
#[inline(never)]
fn catalog_registration_task(
    name: String,
    key: [u8; 20],
    transport: Arc<Vec<u8>>,
    cursor: Arc<BroadcastCursor>,
    ids: Arc<StdMutex<BTreeMap<[u8; 20], [u8; 20]>>>,
    register: RegistrarFactory,
    mut cancel: watch::Receiver<bool>,
) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    Box::pin(async move {
        let registration = register_in_catalog(name, key, transport, cursor, ids, register);
        tokio::select! { biased; () = cancelled(&mut cancel) => {}, () = registration => {} }
    })
}

const CATALOG_RETRY_INITIAL: std::time::Duration = std::time::Duration::from_secs(30);
const CATALOG_RETRY_MAX: std::time::Duration = std::time::Duration::from_secs(30 * 60);

/// Register until the catalog answers with an id, backing off between failed rounds. The
/// catalog keys registrations by transport hash, so a restart re-checks instead of duplicating.
async fn register_in_catalog(
    name: String,
    key: [u8; 20],
    transport: Arc<Vec<u8>>,
    cursor: Arc<BroadcastCursor>,
    ids: Arc<StdMutex<BTreeMap<[u8; 20], [u8; 20]>>>,
    register: RegistrarFactory,
) {
    let mut delay = CATALOG_RETRY_INITIAL;
    loop {
        match register(transport.clone()).await {
            Ok(id) => {
                ids.lock().unwrap().insert(key, id);
                cursor.catalog.lock().unwrap().id = Some(id);
                crate::alog!(
                    "[broadcast] {name}: catalog content id {}",
                    infohash_hex(&id)
                );
                // Saved with the identity so a restart skips the checktorrent round.
                if let Err(error) = cursor.flush().await {
                    crate::alog!("[broadcast] {name}: catalog content id not saved ({error})");
                }
                return;
            }
            Err(error) => {
                crate::alog!(
                    "[broadcast] {name}: catalog registration failed ({error}); retrying in {}s",
                    delay.as_secs()
                );
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(CATALOG_RETRY_MAX);
            }
        }
    }
}

impl BroadcastRegistry {
    #[cfg(test)]
    pub(crate) fn catalog_registration(&self) -> bool {
        self.catalog_registration.load(Ordering::SeqCst)
    }

    /// Enable or disable catalog registration (`broadcast.catalog_register`). Enabling it
    /// also starts registering every announcing broadcast not registered yet; disabling it
    /// stops none that already started, and a broadcast's own saved intent still applies.
    pub(crate) fn set_catalog_registration(&self, enabled: bool) {
        let was = self.catalog_registration.swap(enabled, Ordering::SeqCst);
        if enabled && !was {
            self.register_announcing();
        }
    }

    /// Start registering every announcing broadcast that is not registered yet.
    fn register_announcing(&self) {
        if !self.catalog_allowed.load(Ordering::SeqCst) {
            return;
        }
        let entries: Vec<(String, Arc<BroadcastEntry>)> = self
            .by_name
            .lock()
            .unwrap()
            .iter()
            .map(|(name, entry)| (name.clone(), entry.clone()))
            .collect();
        for (name, entry) in entries {
            let data = entry.state.data.lock().unwrap();
            if !data.announcing || Self::check_entry(&entry.state, &data).is_err() {
                continue;
            }
            let Some(bc) = data.broadcast.clone() else {
                continue;
            };
            let mut tasks = entry.tasks.lock().unwrap();
            tasks.retain(|task| !task.is_finished());
            self.start_registration(&entry, &mut tasks, &name, &bc);
        }
    }

    /// Allow catalog registration at all. Off in private peer mode, which also overrides a
    /// broadcast's saved registration intent.
    pub(crate) fn set_catalog_allowed(&self, allowed: bool) {
        self.catalog_allowed.store(allowed, Ordering::SeqCst);
    }

    /// Spawn the registration task for `bc` unless its catalog id is known or a task already
    /// started for this identity. Callers hold the entry data lock after `check_entry`.
    pub(super) fn start_registration(
        &self,
        entry: &BroadcastEntry,
        tasks: &mut Vec<JoinHandle<()>>,
        name: &str,
        bc: &Broadcast,
    ) {
        if !self.catalog_allowed.load(Ordering::SeqCst)
            || self.catalog_content_id(&bc.content_id).is_some()
            || bc.cursor.registering.swap(true, Ordering::SeqCst)
        {
            return;
        }
        #[cfg(test)]
        let register = self
            .registrar
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(catalog_registrar);
        #[cfg(not(test))]
        let register = catalog_registrar();
        let task = tokio::spawn(catalog_registration_task(
            name.to_owned(),
            bc.content_id,
            bc.transport_bytes.clone(),
            bc.cursor.clone(),
            self.catalog_ids.clone(),
            register,
            entry.state.cancel.subscribe(),
        ));
        entry.aborters.lock().unwrap().push(task.abort_handle());
        tasks.push(task);
    }

    /// Save and set the sticky catalog registration intent of an existing broadcast and, with
    /// `start`, begin registering it now if it is announcing. Never mints an identity.
    pub(crate) async fn request_registration(
        &self,
        name: &str,
        start: bool,
    ) -> Result<CatalogRegistration, BroadcastError> {
        if !valid_broadcast_name(name) {
            return Err(BroadcastError::InvalidName);
        }
        let Some(entry) = self.by_name.lock().unwrap().get(name).cloned() else {
            return Ok(CatalogRegistration::Unknown);
        };
        let existing = entry.state.data.lock().unwrap().broadcast.clone();
        let bc = match existing {
            Some(bc) => bc,
            None => {
                // An identity may still be initializing: wait for it rather than report 404.
                let _lifecycle = Self::lock_lifecycle(&entry).await?;
                let data = entry.state.data.lock().unwrap();
                match data.broadcast.clone() {
                    Some(bc) => bc,
                    None => return Ok(CatalogRegistration::Unknown),
                }
            }
        };
        {
            let data = entry.state.data.lock().unwrap();
            Self::check_entry(&entry.state, &data)?;
        }
        bc.cursor.check()?;
        if bc.cursor.save_register_intent().await? {
            crate::alog!("[broadcast] {name}: catalog registration requested");
        }
        if start {
            // Only an announcing broadcast registers now; otherwise announcing starts it.
            let data = entry.state.data.lock().unwrap();
            Self::check_entry(&entry.state, &data)?;
            if data.announcing {
                let mut tasks = entry.tasks.lock().unwrap();
                tasks.retain(|task| !task.is_finished());
                self.start_registration(&entry, &mut tasks, name, &bc);
            }
        }
        Ok(match self.catalog_content_id(&bc.content_id) {
            Some(id) => CatalogRegistration::Registered(id),
            None => CatalogRegistration::Pending,
        })
    }

    /// The AceStream catalog content id registered for the broadcast whose raw transport hash
    /// is `content_id`, once registration has succeeded.
    /// Never reported in private peer mode, where a saved id stays on disk only.
    pub fn catalog_content_id(&self, content_id: &[u8; 20]) -> Option<[u8; 20]> {
        if !self.catalog_allowed.load(Ordering::SeqCst) {
            return None;
        }
        self.catalog_ids.lock().unwrap().get(content_id).copied()
    }

    #[cfg(test)]
    pub(crate) fn catalog_allowed(&self) -> bool {
        self.catalog_allowed.load(Ordering::SeqCst)
    }

    #[cfg(test)]
    pub(crate) fn set_registrar(&self, registrar: RegistrarFactory) {
        *self.registrar.lock().unwrap() = Some(registrar);
    }
}
