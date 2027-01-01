//! Attachment commits the worker and claim together under the entry lock.
//! Detach cancels before joining and keeps the claim until the I/O fence clears.
use super::*;

pub(super) struct SourceAttachment {
    config: ValidatedSourceConfig,
    pub(super) status: SourceStatusWriter,
    authority: Arc<ProducerAuthority>,
    worker_abort: AbortHandle,
    pub(super) stopping: bool,
}

impl BroadcastRegistry {
    /// The destination policy for source attachments and reconnects that start afterwards
    /// (`broadcast.sources_allow_non_global`). A stricter one also ends, at its next frame, a
    /// connection to an address it no longer admits.
    pub(crate) fn set_source_policy(&self, policy: FetchPolicy) {
        self.source_policy.send_replace(policy);
    }
    pub(crate) fn source_policy(&self) -> FetchPolicy {
        *self.source_policy.borrow()
    }

    /// Hold the disk fence of broadcast `name`, which a detach waits for.
    #[cfg(test)]
    pub(crate) async fn hold_io_for_test(&self, name: &str) -> OwnedMutexGuard<()> {
        let entry = self.by_name.lock().unwrap().get(name).cloned().unwrap();
        entry.state.io.clone().lock_owned().await
    }

    #[cfg(test)]
    pub(crate) fn set_source_test_hooks(&self, hooks: crate::broadcast_pull::SourceTestHooks) {
        *self.source_hooks.lock().unwrap() = hooks;
    }

    /// Read-only route preflight. Unknown names never mint an entry or identity. GET may
    /// inspect a stopping source, while mutation admission observes its stopping fence.
    pub(crate) fn source_preflight(
        &self,
        name: &str,
        attaching: bool,
    ) -> Result<(), BroadcastError> {
        if !valid_broadcast_name(name) {
            return Err(BroadcastError::InvalidName);
        }
        if self.is_service_stopping() {
            return Err(BroadcastError::ServiceStopping);
        }
        if let Some(entry) = self.by_name.lock().unwrap().get(name) {
            let data = entry.state.data.lock().unwrap();
            if attaching
                && (data.stopping
                    || data.closed
                    || data.source_detach.is_some()
                    || data.source.as_ref().is_some_and(|s| s.stopping))
            {
                return Err(BroadcastError::Stopping);
            }
        }
        Ok(())
    }

    /// Why [`Self::attach_source`] would refuse `config` now, once the source `replaces`
    /// describes, if it is the attached one, is gone. Changes nothing. A new identity's key
    /// label is checked against `claimed` too, the labels of the new identities the caller
    /// attaches before this one, and added to it. What only the admission itself finds out (a
    /// failed write, a publisher that connects meanwhile) is not checked.
    pub(crate) fn check_source(
        &self,
        name: &str,
        config: &ValidatedSourceConfig,
        replaces: Option<&ValidatedSourceConfig>,
        store_bytes: u64,
        claimed: &mut BTreeMap<String, bool>,
    ) -> Result<(), BroadcastError> {
        self.source_preflight(name, true)?;
        let Some(entry) = self.by_name.lock().unwrap().get(name).cloned() else {
            return self.check_key_label(name, claimed);
        };
        let data = entry.state.data.lock().unwrap();
        Self::check_entry(&entry.state, &data)?;
        match &data.broadcast {
            Some(bc) => {
                check_store_capacity(bc.geometry, store_bytes, self.cache_type)?;
                bc.cursor.check()?;
            }
            None => self.check_key_label(name, claimed)?,
        }
        match (&data.source, &data.producer, &data.broadcast) {
            (Some(source), ..) if source.config == *config => Ok(()),
            (Some(source), ..) if Some(&source.config) == replaces => Ok(()),
            (Some(_), ..) => Err(BroadcastError::SourceConflict),
            (None, Some(producer), Some(bc)) if producer.busy(bc) => {
                Err(BroadcastError::ProducerConflict)
            }
            _ => Ok(()),
        }
    }

    /// Admission itself is an entry-owned task before its first await. An HTTP future can
    /// disappear at any point without dropping an admitted claim between acquire and spawn.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn attach_source(
        self: &Arc<Self>,
        name: &str,
        config: ValidatedSourceConfig,
        seeds: &SeedRegistry,
        trackers: &[String],
        store_bytes: u64,
        port: watch::Receiver<Option<u16>>,
    ) -> Result<(Broadcast, SourceStatus), BroadcastError> {
        self.source_preflight(name, true)?;
        let entry = self.entry(name)?;
        let registry = self.clone();
        let name = name.to_owned();
        let seeds = seeds.clone();
        let trackers = trackers.to_vec();
        let owned_entry = entry.clone();
        let (tx, mut rx) = watch::channel(None);
        {
            // start_stop first closes this data gate before taking owned initializers.
            let data = entry.state.data.lock().unwrap();
            Self::check_entry(&entry.state, &data)?;
            let task = tokio::spawn(async move {
                let result = registry
                    .commit_source(
                        &owned_entry,
                        &name,
                        config,
                        &seeds,
                        &trackers,
                        store_bytes,
                        port,
                    )
                    .await;
                tx.send_replace(Some(result));
            });
            let mut initializers = entry.initializers.lock().unwrap();
            initializers.retain(|job| !job.is_finished());
            initializers.push(task);
        }
        let mut service_cancel = self.service_cancellation();
        // Cancel only this request's observer. The initializer and any persistence work
        // stay entry-owned even when shutdown releases the HTTP request before they settle.
        tokio::select! {
            biased;
            () = cancelled(&mut service_cancel) => Err(BroadcastError::ServiceStopping),
            result = async {
                loop {
                    let result = rx.borrow_and_update().clone();
                    if let Some(result) = result {
                        #[cfg(test)]
                        if result.is_ok() {
                            let gate = self.source_hooks.lock().unwrap().after_commit.clone();
                            if let Some(gate) = gate { gate().await; }
                        }
                        return result;
                    }
                    if rx.changed().await.is_err() { return Err(BroadcastError::StateInvalid); }
                }
            } => {
                if self.is_service_stopping() { Err(BroadcastError::ServiceStopping) }
                else { result }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn commit_source(
        &self,
        entry: &BroadcastEntry,
        name: &str,
        config: ValidatedSourceConfig,
        seeds: &SeedRegistry,
        trackers: &[String],
        store_bytes: u64,
        port: watch::Receiver<Option<u16>>,
    ) -> Result<(Broadcast, SourceStatus), BroadcastError> {
        #[cfg(test)]
        {
            let hook = self.source_hooks.lock().unwrap().before_source_gate.clone();
            if let Some(hook) = hook {
                hook().await;
            }
        }
        let mut service_cancel = self.service_cancellation();
        let mut entry_cancel = entry.state.cancel.subscribe();
        let _gate = tokio::select! {
            biased;
            () = cancelled(&mut service_cancel) => return Err(BroadcastError::ServiceStopping),
            () = cancelled(&mut entry_cancel) => return Err(if self.is_service_stopping() {
                BroadcastError::ServiceStopping
            } else { BroadcastError::Stopping }),
            gate = entry.source_gate.lock() => gate,
        };
        {
            let data = entry.state.data.lock().unwrap();
            // Cancellation may race lock readiness; recheck before inspecting or changing
            // the attachment, even when the lock branch won the selection.
            Self::check_entry(&entry.state, &data)?;
            if data.source_detach.is_some() {
                return Err(BroadcastError::Stopping);
            }
            if let Some(source) = &data.source {
                if source.stopping {
                    return Err(BroadcastError::Stopping);
                }
                if source.config != config {
                    return Err(BroadcastError::SourceConflict);
                }
                let bc = data.broadcast.clone().ok_or(BroadcastError::StateInvalid)?;
                check_store_capacity(bc.geometry, store_bytes, self.cache_type)?;
                return Ok((bc, source.status.snapshot()));
            }
        }
        let (bc, session) = self
            .acquire_producer(name, trackers, seeds, store_bytes, ProducerKind::Pull)
            .await?;
        self.ensure_announcing(name, port).await?;
        let status = SourceStatusWriter::new(name);
        #[cfg(test)]
        let status = {
            let mut status = status;
            status.hooks = self.source_hooks.lock().unwrap().clone();
            status
        };
        // Worker/status/handle visibility commits together below, with no await.
        let mut data = entry.state.data.lock().unwrap();
        Self::check_entry(&entry.state, &data)?;
        if data.source_detach.is_some() {
            return Err(BroadcastError::Stopping);
        }
        session.check()?;
        let authority = session.authority.clone();
        let policy = self.source_policy.subscribe();
        let worker_config = config.clone();
        let worker_status = status.clone();
        let (done, completion) = watch::channel(false);
        let worker = IngressTask { completion };
        *authority.ingress.lock().unwrap() = Some(worker.clone());
        let task = tokio::spawn(async move {
            run_source(session, worker_config, policy, worker_status).await;
            done.send_replace(true);
        });
        let worker_abort = task.abort_handle();
        let mut aborters = entry.aborters.lock().unwrap();
        aborters.retain(|abort| !abort.is_finished());
        aborters.push(worker_abort.clone());
        let mut tasks = entry.tasks.lock().unwrap();
        tasks.retain(|task| !task.is_finished());
        tasks.push(task);
        data.source = Some(SourceAttachment {
            config,
            status: status.clone(),
            authority,
            worker_abort,
            stopping: false,
        });
        Ok((bc, status.snapshot()))
    }

    pub(crate) async fn source_status(
        &self,
        name: &str,
    ) -> Result<Option<SourceStatus>, BroadcastError> {
        self.source_preflight(name, false)?;
        let entry = self.by_name.lock().unwrap().get(name).cloned();
        Ok(entry.and_then(|entry| {
            entry
                .state
                .data
                .lock()
                .unwrap()
                .source
                .as_ref()
                .map(|source| source.status.snapshot())
        }))
    }

    pub(crate) async fn detach_source(self: &Arc<Self>, name: &str) -> Result<(), BroadcastError> {
        self.detach(name, None).await
    }

    /// Whether a detach of `name`'s source has not finished its cleanup yet.
    pub(crate) fn source_detach_pending(&self, name: &str) -> bool {
        let entry = self.by_name.lock().unwrap().get(name).cloned();
        entry.is_some_and(|entry| entry.state.data.lock().unwrap().source_detach.is_some())
    }

    /// [`Self::detach_source`] if the attached source is the one `config` describes, else
    /// nothing.
    pub(crate) async fn detach_source_of(
        &self,
        name: &str,
        config: &ValidatedSourceConfig,
    ) -> Result<(), BroadcastError> {
        self.detach(name, Some(config)).await
    }

    async fn detach(
        &self,
        name: &str,
        only: Option<&ValidatedSourceConfig>,
    ) -> Result<(), BroadcastError> {
        self.source_preflight(name, false)?;
        let Some(entry) = self.by_name.lock().unwrap().get(name).cloned() else {
            return Ok(());
        };
        let stop = Self::queue_source_detach(&entry, only)?;
        let Some((completion, deadline, worker)) = stop else {
            return Ok(());
        };
        match tokio::time::timeout_at(deadline, completed(completion)).await {
            Ok(result) => result,
            Err(_) => {
                // Only the attachment this detach stopped: one attached after it is not ours.
                if let Some(worker) = worker {
                    worker.abort();
                }
                Err(BroadcastError::CleanupTimeout)
            }
        }
    }

    fn queue_source_detach(
        entry: &BroadcastEntry,
        only: Option<&ValidatedSourceConfig>,
    ) -> Result<Option<(Completion, tokio::time::Instant, Option<AbortHandle>)>, BroadcastError>
    {
        let mut data = entry.state.data.lock().unwrap();
        if only.is_some_and(|only| data.source.as_ref().is_none_or(|s| s.config != *only)) {
            return Ok(None);
        }
        if entry.state.service_closed.load(Ordering::SeqCst) {
            return Err(BroadcastError::ServiceStopping);
        }
        if data.stopping || data.closed {
            return Err(BroadcastError::Stopping);
        }
        // While a detach is pending no other source attaches, so this is the one it stops.
        let selected = data.source.as_ref().map(|s| s.worker_abort.clone());
        if let Some((completion, deadline)) = &data.source_detach {
            return Ok(Some((completion.clone(), *deadline, selected)));
        }
        // No attachment and no admission occupying its gate: raw/RTMP is an immediate no-op.
        if data.source.is_none() && entry.source_gate.try_lock().is_ok() {
            return Ok(None);
        }
        if let Some(source) = data.source.as_mut() {
            source.stopping = true;
            source.status.stopping();
            source.authority.cancel.send_replace(true);
        }
        let state = entry.state.clone();
        let source_gate = entry.source_gate.clone();
        // Only the task list is shared, not the entry/controller; the continuation cannot
        // own the registry. Taking the worker handle happens under the admission data gate.
        let worker = if let Some(source) = &data.source {
            let mut tasks = entry.tasks.lock().unwrap();
            let index = tasks
                .iter()
                .position(|task| task.id() == source.worker_abort.id())
                .ok_or(BroadcastError::StateInvalid)?;
            Some((tasks.swap_remove(index), source.authority.clone()))
        } else {
            None
        };
        let (tx, rx) = watch::channel(None);
        let deadline = tokio::time::Instant::now() + CLEANUP_GRACE;
        data.source_detach = Some((rx.clone(), deadline));
        // Owned before waiting on a pending admission. That admission rechecks the detach
        // fence before claiming/spawning; an HTTP timeout cannot later resurrect a source.
        let job = tokio::spawn(async move {
            let _gate = source_gate.lock().await;
            if let Some((worker, authority)) = worker {
                let _ = worker.await;
                let _operation = authority.operation.clone().lock_owned().await;
                let jobs = std::mem::take(&mut *authority.jobs.lock().unwrap());
                for job in jobs {
                    let _ = job.await;
                }
                let _publication = state.publication.clone().lock_owned().await;
                let _io = state.io.clone().lock_owned().await;
                let mut data = state.data.lock().unwrap();
                if data
                    .source
                    .as_ref()
                    .is_some_and(|s| Arc::ptr_eq(&s.authority, &authority))
                {
                    data.source.take();
                    if data
                        .producer
                        .as_ref()
                        .is_some_and(|p| Arc::ptr_eq(p, &authority))
                    {
                        data.producer.take();
                    }
                }
                data.source_detach.take();
            } else {
                // A still-running admission may own a noncancelable initialization save.
                // Its source gate is released only after that admission has settled.
                state.data.lock().unwrap().source_detach.take();
            }
            tx.send_replace(Some(Ok(())));
        });
        let mut initializers = entry.initializers.lock().unwrap();
        initializers.retain(|job| !job.is_finished());
        initializers.push(job);
        Ok(Some((rx, deadline, selected)))
    }
}
