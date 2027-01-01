//! The serve slot of one seed-registry entry: its coordinator, and the record of which of the
//! coordinator's uploads have been counted (#858, #859).

use crate::seed::ServeCoordinator;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex, OnceLock};

/// The serve coordinator of one registry entry, for as long as that entry exists.
///
/// The coordinator is created when the first inbound peer arrives, so a holder may take the slot
/// before there is one and still find it later. A key registered again after its entry was
/// evicted gets a new slot, so a holder never sees a successor's coordinator. Leases hand their
/// slots out ([`SeedLease::slots`](super::SeedLease::slots)).
///
/// The slot also keeps what has been counted, once for every holder: each byte is returned by
/// exactly one [`take_leech_uploads`](Self::take_leech_uploads) or
/// [`take_broadcast_uploads`](Self::take_broadcast_uploads) call, whoever makes it. A broadcast
/// can take over a store that streams were serving; bytes sent before that moment are the
/// leech's, and those sent after it the broadcast's.
#[derive(Clone, Default)]
pub struct ServeSlot(Arc<Inner>);

#[derive(Default)]
struct Inner {
    /// Set only under the registry's mutation lock, through the entry that owns the slot.
    coordinator: OnceLock<Arc<ServeCoordinator>>,
    /// The entry was evicted with its last lease: no coordinator is created any more.
    evicted: AtomicBool,
    counted: StdMutex<Counted>,
}

#[derive(Default)]
struct Counted {
    /// The coordinator's total when a broadcast first owned the entry.
    broadcast_from: Option<u64>,
    leech: u64,
    broadcast: u64,
}

impl std::fmt::Debug for ServeSlot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServeSlot").finish_non_exhaustive()
    }
}

impl ServeSlot {
    pub(super) fn coordinator(&self) -> Option<&Arc<ServeCoordinator>> {
        self.0.coordinator.get()
    }

    pub(super) fn coordinator_or_init(
        &self,
        make: impl FnOnce() -> Arc<ServeCoordinator>,
    ) -> &Arc<ServeCoordinator> {
        self.0.coordinator.get_or_init(make)
    }

    /// A broadcast owns the entry from now on. Only the first call takes effect.
    pub(super) fn own_as_broadcast(&self) {
        // The total is read under the lock the takes use, so none can count past the boundary.
        let mut counted = self.0.counted.lock().unwrap();
        if counted.broadcast_from.is_none() {
            counted.broadcast_from = Some(self.uploaded_total());
        }
    }

    /// The entry's last lease dropped: stop serving its connections (#759).
    pub(super) fn close(&self) {
        self.0.evicted.store(true, Ordering::Release);
        if let Some(coordinator) = self.coordinator() {
            coordinator.close();
        }
    }

    fn uploaded_total(&self) -> u64 {
        self.coordinator()
            .map_or(0, |coordinator| coordinator.uploaded_total())
    }

    /// Whether `self` and `other` are the same entry's slot.
    pub fn same(&self, other: &ServeSlot) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    /// Share the original allocation so accounting can identify a store across leases.
    pub fn accounting(&self) -> stream_core::SeedSlot {
        self.0.clone()
    }

    pub fn is_finished(&self) -> bool {
        stream_core::SeedAccounting::is_finished(&*self.0)
    }
    pub fn take_leech_uploads(&self) -> u64 {
        stream_core::SeedAccounting::take_leech_uploads(&*self.0)
    }
    pub fn take_broadcast_uploads(&self) -> u64 {
        stream_core::SeedAccounting::take_broadcast_uploads(&*self.0)
    }
}

impl std::fmt::Debug for Inner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SeedAccounting").finish_non_exhaustive()
    }
}

impl stream_core::SeedAccounting for Inner {
    /// Whether the entry's last lease has dropped and every connection served from it has left,
    /// so nothing more will be uploaded. Check it before a final take, not after.
    fn is_finished(&self) -> bool {
        self.evicted.load(Ordering::Acquire)
            && self
                .coordinator
                .get()
                .is_none_or(|coordinator| coordinator.is_finished())
    }

    /// The media bytes sent while no broadcast had owned the entry that no call returned yet.
    fn take_leech_uploads(&self) -> u64 {
        let mut counted = self.counted.lock().unwrap();
        let total = self.coordinator.get().map_or(0, |c| c.uploaded_total());
        let sent = counted.broadcast_from.map_or(total, |from| from.min(total));
        let new = sent.saturating_sub(counted.leech);
        counted.leech += new;
        new
    }

    /// The media bytes sent since a broadcast first owned the entry that no call returned yet.
    fn take_broadcast_uploads(&self) -> u64 {
        let mut counted = self.counted.lock().unwrap();
        let Some(from) = counted.broadcast_from else {
            return 0;
        };
        let sent = self
            .coordinator
            .get()
            .map_or(0, |c| c.uploaded_total())
            .saturating_sub(from);
        let new = sent.saturating_sub(counted.broadcast);
        counted.broadcast += new;
        new
    }
}
