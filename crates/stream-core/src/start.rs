use crate::ProviderError;
use std::sync::Arc;
/// Structured resolution cause; never derive retry behavior from diagnostic text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResolveFailureKind {
    InvalidSelector,
    InvalidDescriptor,
    SafetyRefusal,
    ProtectedContent,
    InvalidProtection,
    Network,
    RejectedMetadata,
    Cancelled,
    Unclassified,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StartFailureKind {
    Resolution(ResolveFailureKind),
    Capacity,
    Cooldown,
    Discovery,
    Cancelled,
    CleanupUnconfirmed,
    Unclassified,
}
impl StartFailureKind {
    pub fn retryable(self) -> bool {
        matches!(
            self,
            Self::Capacity
                | Self::Cooldown
                | Self::Discovery
                | Self::Unclassified
                | Self::Resolution(
                    ResolveFailureKind::Network
                        | ResolveFailureKind::RejectedMetadata
                        | ResolveFailureKind::Unclassified
                )
        )
    }
}

#[derive(Debug)]
pub struct ProviderStartFailure {
    pub kind: StartFailureKind,
    pub error: ProviderError,
}
impl ProviderStartFailure {
    pub fn new(kind: StartFailureKind, error: ProviderError) -> Self {
        Self { kind, error }
    }
}
impl From<ProviderError> for ProviderStartFailure {
    fn from(error: ProviderError) -> Self {
        let kind = match &error {
            ProviderError::ProtectedContent => {
                StartFailureKind::Resolution(ResolveFailureKind::ProtectedContent)
            }
            ProviderError::InvalidProtection => {
                StartFailureKind::Resolution(ResolveFailureKind::InvalidProtection)
            }
            ProviderError::CapacityExhausted | ProviderError::ResolverBusy(_) => {
                StartFailureKind::Capacity
            }
            ProviderError::NoPeers(_) => StartFailureKind::Discovery,
            ProviderError::Network(_) | ProviderError::UnresolvableNetwork(_) => {
                StartFailureKind::Resolution(ResolveFailureKind::Network)
            }
            _ => StartFailureKind::Unclassified,
        };
        Self::new(kind, error)
    }
}
impl From<ProviderStartFailure> for ProviderError {
    fn from(failure: ProviderStartFailure) -> Self {
        failure.error
    }
}

/// A detached reporter ignores progress. The session owner binds a callback to
/// an individual attempt so a late notification cannot advance a newer start.
#[derive(Clone, Default)]
pub struct StartProgress(Option<Arc<dyn Fn() + Send + Sync>>);
impl StartProgress {
    pub fn new(report: impl Fn() + Send + Sync + 'static) -> Self {
        Self(Some(Arc::new(report)))
    }
    pub fn none() -> Self {
        Self::default()
    }
    pub fn resolved(&self) {
        if let Some(report) = &self.0 {
            report();
        }
    }
}
