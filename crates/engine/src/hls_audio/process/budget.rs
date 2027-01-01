//! Shared admission and input allocation limits.

use super::{cancelled, HlsFailure};
use std::sync::{Arc, OnceLock};
use tokio::sync::{watch, OwnedSemaphorePermit, Semaphore};

pub const INPUT_BYTES: usize = 1_048_576;

pub struct ChildAdmission {
    slots: Arc<Semaphore>,
}
impl ChildAdmission {
    pub fn global() -> Arc<Self> {
        static GLOBAL: OnceLock<Arc<ChildAdmission>> = OnceLock::new();
        GLOBAL
            .get_or_init(|| {
                Arc::new(Self {
                    slots: Arc::new(Semaphore::new(4)),
                })
            })
            .clone()
    }
    pub fn try_acquire(&self) -> Result<OwnedSemaphorePermit, HlsFailure> {
        self.slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| HlsFailure::Admission)
    }
}

/// Shared by classification, replay, the input channel and the active writer.
#[derive(Clone)]
pub struct InputBudget {
    bytes: Arc<Semaphore>,
}
impl Default for InputBudget {
    fn default() -> Self {
        Self::new()
    }
}
impl InputBudget {
    pub fn new() -> Self {
        Self {
            bytes: Arc::new(Semaphore::new(INPUT_BYTES)),
        }
    }

    /// Ownership is charged by allocation capacity, never logical slice length.
    /// An already-owned allocation cannot wait outside the budget; exhaustion is
    /// overflow. Producers needing backpressure reserve before copying via acquire_copy.
    pub async fn acquire_owned(
        &self,
        bytes: Vec<u8>,
        cancel: &mut watch::Receiver<bool>,
    ) -> Result<BudgetedInput, HlsFailure> {
        if *cancel.borrow() {
            return Err(HlsFailure::Pipe);
        }
        let capacity = bytes.capacity();
        if capacity > INPUT_BYTES {
            return Err(HlsFailure::InputOverflow);
        }
        let permit = self
            .bytes
            .clone()
            .try_acquire_many_owned(capacity as u32)
            .map_err(|_| HlsFailure::InputOverflow)?;
        Ok(BudgetedInput { bytes, permit })
    }

    /// Reserve before detaching a broadcast view. This must not wait while the
    /// caller owns an unaccounted backing allocation, even for a tiny view.
    pub fn try_copy(&self, bytes: &[u8]) -> Result<BudgetedInput, HlsFailure> {
        if bytes.len() > INPUT_BYTES {
            return Err(HlsFailure::InputOverflow);
        }
        let permit = self
            .bytes
            .clone()
            .try_acquire_many_owned(bytes.len() as u32)
            .map_err(|_| HlsFailure::InputOverflow)?;
        let bytes = bytes.to_vec().into_boxed_slice().into_vec();
        Ok(BudgetedInput { bytes, permit })
    }

    /// Reserve before copying a borrowed slice whose backing storage is already
    /// bounded/accounted by the caller throughout the wait.
    pub async fn acquire_copy(
        &self,
        bytes: &[u8],
        cancel: &mut watch::Receiver<bool>,
    ) -> Result<BudgetedInput, HlsFailure> {
        if bytes.len() > INPUT_BYTES {
            return Err(HlsFailure::InputOverflow);
        }
        if *cancel.borrow() {
            return Err(HlsFailure::Pipe);
        }
        let permit = tokio::select! {
            biased;
            _ = cancelled(cancel) => return Err(HlsFailure::Pipe),
            p = self.bytes.clone().acquire_many_owned(bytes.len() as u32) => p.map_err(|_| HlsFailure::InputOverflow)?,
        };
        // Boxed slice fixes capacity to the charged length, including under allocators
        // that reserve more usable memory than requested internally.
        let bytes = bytes.to_vec().into_boxed_slice().into_vec();
        Ok(BudgetedInput { bytes, permit })
    }
    pub fn charged(&self) -> usize {
        INPUT_BYTES - self.bytes.available_permits()
    }
}

pub struct BudgetedInput {
    // Drop data before its permits. Partially written Vec storage stays fully charged.
    bytes: Vec<u8>,
    pub(super) permit: OwnedSemaphorePermit,
}
impl BudgetedInput {
    pub fn as_slice(&self) -> &[u8] {
        &self.bytes
    }
    pub fn len(&self) -> usize {
        self.bytes.len()
    }
    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }
    pub fn charged(&self) -> usize {
        self.permit.num_permits()
    }
}
