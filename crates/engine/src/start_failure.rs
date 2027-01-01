pub use stream_core::{ProviderStartFailure, StartFailureKind};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::provider::StreamProvider;
    use acestream_swarm::resolve::ResolveError;
    use async_trait::async_trait;
    use stream_core::{ProviderError, ResolveFailureKind};
    struct Unknown;
    #[async_trait]
    impl StreamProvider for Unknown {
        fn network(&self) -> &'static str {
            "synthetic"
        }
        async fn open(&self, _: &str) -> Result<Box<dyn crate::provider::TsSource>, ProviderError> {
            Err(ProviderError::Backend("same diagnostic".into()))
        }
    }
    #[tokio::test]
    async fn unknown_provider_errors_remain_bounded_retry_candidates() {
        let error = Unknown.open_classified("synthetic").await.err().unwrap();
        assert_eq!(error.kind, StartFailureKind::Unclassified);
        assert!(error.kind.retryable());
        assert_eq!(error.error.to_string(), "same diagnostic");
    }
    #[test]
    fn resolved_cause_is_retained_before_legacy_error_conversion() {
        let safety = crate::ace_provider::start_failure(ResolveError::Fetch(
            net::http_fetch::FetchError::RedirectRejected,
        ));
        let network = crate::ace_provider::start_failure(ResolveError::Fetch(
            net::http_fetch::FetchError::HttpStatus,
        ));
        assert_eq!(safety.error.to_string(), network.error.to_string());
        assert_eq!(
            safety.kind,
            StartFailureKind::Resolution(ResolveFailureKind::SafetyRefusal)
        );
        assert!(!safety.kind.retryable());
        assert_eq!(
            network.kind,
            StartFailureKind::Resolution(ResolveFailureKind::Network)
        );
        assert!(network.kind.retryable());
    }
    #[test]
    fn explicit_capacity_and_protection_keep_their_known_policies() {
        assert!(ProviderStartFailure::from(ProviderError::CapacityExhausted)
            .kind
            .retryable());
        assert_eq!(
            ProviderStartFailure::from(ProviderError::CapacityExhausted).kind,
            StartFailureKind::Capacity
        );
        assert!(!ProviderStartFailure::from(ProviderError::ProtectedContent)
            .kind
            .retryable());
        assert!(
            !ProviderStartFailure::from(ProviderError::InvalidProtection)
                .kind
                .retryable()
        );
        assert!(!StartFailureKind::Cancelled.retryable());
        assert!(!StartFailureKind::CleanupUnconfirmed.retryable());
    }
}
