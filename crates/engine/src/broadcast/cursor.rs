//! Durable reservations, serialized cursor writes and the local playback edge.
use super::*;

#[derive(Clone)]
pub(super) struct CursorSink {
    pub(super) persist: BroadcastPersist,
    pub(super) name: String,
    pub(super) transport: Vec<u8>,
    pub(super) key_pkcs1_pem: String,
}

struct PoisonOnFailure {
    pub(super) poisoned: Arc<AtomicBool>,
    succeeded: bool,
}
impl Drop for PoisonOnFailure {
    fn drop(&mut self) {
        if !self.succeeded {
            self.poisoned.store(true, Ordering::SeqCst);
        }
    }
}

/// Actual consumed next index is independent of the exclusive durable high-water mark.
/// The I/O guard is moved into the blocking syscall job, never owned by its waiting caller.
pub struct BroadcastCursor {
    pub(super) next: AtomicU64,
    pub(super) reserved: AtomicU64,
    pub(super) poisoned: Arc<AtomicBool>,
    pub(super) closed: AtomicBool,
    pub(super) service_closed: Arc<AtomicBool>,
    pub(crate) cancel: watch::Receiver<bool>,
    pub(crate) published: watch::Sender<BroadcastPublication>,
    pub(super) sink: Option<CursorSink>,
    pub(super) io: Arc<Mutex<()>>,
    pub(crate) publication: Arc<Mutex<()>>,
    pub(super) io_jobs: StdMutex<Vec<JoinHandle<()>>>,
    /// Catalog state saved with the identity on every cursor write.
    pub(super) catalog: StdMutex<CatalogRecord>,
    /// Set once a registration task has started for this identity.
    pub(super) registering: AtomicBool,
}

#[derive(Clone, Copy, Default)]
pub(super) struct CatalogRecord {
    pub(super) register: bool,
    pub(super) id: Option<[u8; 20]>,
}

impl BroadcastCursor {
    /// Whether this broadcast's identity carries the sticky catalog registration intent.
    pub fn register_intent(&self) -> bool {
        self.catalog.lock().unwrap().register
    }

    pub fn start_piece(&self) -> u64 {
        self.next.load(Ordering::SeqCst)
    }
    pub fn reserved_until(&self) -> u64 {
        self.reserved.load(Ordering::SeqCst)
    }

    pub(crate) fn check(&self) -> Result<(), BroadcastError> {
        if self.poisoned.load(Ordering::SeqCst) {
            return Err(BroadcastError::PersistenceFailed);
        }
        if self.closed.load(Ordering::SeqCst)
            || self.service_closed.load(Ordering::SeqCst)
            || *self.cancel.borrow()
        {
            return Err(BroadcastError::Stopping);
        }
        Ok(())
    }

    fn record(&self, reserved_until: u64, register: bool) -> Option<PersistedBroadcast> {
        let catalog = *self.catalog.lock().unwrap();
        self.sink.as_ref().map(|sink| PersistedBroadcast {
            transport: sink.transport.clone(),
            key_pkcs1_pem: sink.key_pkcs1_pem.clone(),
            next_piece: self.start_piece(),
            reserved_until: Some(reserved_until),
            register: catalog.register || register,
            catalog_content_id: catalog.id,
        })
    }

    // Called only under publication, so a diagnostic flush cannot race an extension and
    // write an older reservation after it. The blocking guard also fences deletion.
    async fn save(&self, reservation: u64) -> Result<(), BroadcastError> {
        self.save_as(reservation, false).await
    }

    /// `save`, writing the registration intent as set when `register` is true.
    async fn save_as(&self, reservation: u64, register: bool) -> Result<(), BroadcastError> {
        self.check()?;
        let Some(rec) = self.record(reservation, register) else {
            return Ok(());
        };
        let sink = self.sink.as_ref().unwrap().clone();
        let io = self.io.clone().lock_owned().await;
        self.check()?;
        let poison = self.poisoned.clone();
        let (tx, rx) = watch::channel(None);
        let job = tokio::task::spawn_blocking(move || {
            let _io = io;
            let mut fence = PoisonOnFailure {
                poisoned: poison,
                succeeded: false,
            };
            let result = sink
                .persist
                .save(&sink.name, &rec)
                .map_err(|_| BroadcastError::PersistenceFailed);
            fence.succeeded = result.is_ok();
            tx.send_replace(Some(result));
        });
        {
            let mut jobs = self.io_jobs.lock().unwrap();
            jobs.retain(|job| !job.is_finished());
            jobs.push(job);
        }
        if completed(rx).await.is_err() {
            self.poisoned.store(true, Ordering::SeqCst);
            return Err(BroadcastError::PersistenceFailed);
        }
        // Never let a successful write authorize publication after cancellation.
        self.check()?;
        self.reserved.fetch_max(reservation, Ordering::SeqCst);
        Ok(())
    }

    pub(crate) async fn consume(&self, piece: u64) -> Result<(), BroadcastError> {
        self.check()?;
        let next = piece
            .checked_add(1)
            .ok_or(BroadcastError::PieceIndexExhausted)?;
        let current = self.reserved_until();
        if piece >= current {
            let blocks = (piece - current) / CURSOR_PERSIST_INTERVAL;
            let extension = blocks
                .checked_add(1)
                .and_then(|n| n.checked_mul(CURSOR_PERSIST_INTERVAL))
                .and_then(|n| current.checked_add(n))
                .ok_or(BroadcastError::PieceIndexExhausted)?;
            self.save(extension).await?;
            self.reserved.fetch_max(extension, Ordering::SeqCst);
        }
        self.next.fetch_max(next, Ordering::SeqCst);
        self.check()
    }

    pub(crate) async fn checkpoint(&self) -> Result<(), BroadcastError> {
        self.save(self.reserved_until()).await
    }

    pub async fn flush(&self) -> Result<(), BroadcastError> {
        let _publication = self.publication.lock().await;
        self.save(self.reserved_until()).await
    }

    /// Save the registration intent, then set it in memory: a failed save leaves it unset,
    /// so a retry saves again. Publication fences every other cursor write in between.
    /// Returns whether the intent was newly set.
    pub(super) async fn save_register_intent(&self) -> Result<bool, BroadcastError> {
        let _publication = self.publication.lock().await;
        if self.register_intent() {
            return Ok(false);
        }
        self.save_as(self.reserved_until(), true).await?;
        self.catalog.lock().unwrap().register = true;
        Ok(true)
    }
}

#[derive(Clone, Copy)]
pub(crate) struct PublishedPiece {
    pub(crate) index: u64,
    pub(crate) wire_len: usize,
}

/// The local playback edge and exact lengths of short pieces. Full pieces use
/// descriptor geometry and need no history entry.
#[derive(Default)]
pub(crate) struct BroadcastPublication {
    pub(crate) latest: Option<PublishedPiece>,
    short_lengths: BTreeMap<u64, usize>,
}

impl BroadcastPublication {
    pub(crate) fn short_length(&self, index: u64) -> Option<usize> {
        self.short_lengths.get(&index).copied()
    }

    pub(crate) fn record_short_piece(&mut self, piece: PublishedPiece, window: Option<(u64, u64)>) {
        // The store evicts from the lowest index. Pruning on each short publish
        // bounds the map by the store budget without involving full-piece writes.
        if let Some((oldest, newest)) = window {
            while self
                .short_lengths
                .first_key_value()
                .is_some_and(|(&index, _)| index < oldest)
            {
                self.short_lengths.pop_first();
            }
            // Publication indices increase under the producer fence. If this
            // write retained any bytes, its piece must be at the store edge.
            if piece.index == newest {
                self.short_lengths.insert(piece.index, piece.wire_len);
            }
        } else {
            self.short_lengths.clear();
        }
    }
}
