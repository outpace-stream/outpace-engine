//! Application registration of generic providers and optional Ace compatibility hooks.
use crate::ace_provider::AceCatalog;
use std::collections::HashMap;
use std::sync::Arc;
pub use stream_core::*;
/// Maps network name → provider.
#[derive(Default, Clone)]
pub struct ProviderRegistry {
    catalogs: HashMap<&'static str, Arc<dyn AceCatalog>>,
    providers: HashMap<&'static str, Arc<dyn StreamProvider>>,
}

impl ProviderRegistry {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn register(&mut self, p: Arc<dyn StreamProvider>) {
        self.catalogs.remove(p.network());
        self.providers.insert(p.network(), p);
    }
    pub(crate) fn register_ace<P: StreamProvider + AceCatalog + 'static>(
        &mut self,
        provider: Arc<P>,
    ) {
        self.register(provider.clone());
        self.catalogs.insert(provider.network(), provider);
    }
    pub(crate) fn catalog(&self, network: &str) -> Option<&dyn AceCatalog> {
        self.catalogs.get(network).map(Arc::as_ref)
    }
    pub fn get(&self, network: &str) -> Option<Arc<dyn StreamProvider>> {
        self.providers.get(network).cloned()
    }
    pub fn networks(&self) -> Vec<&'static str> {
        let mut v: Vec<_> = self.providers.keys().copied().collect();
        v.sort();
        v
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct DummyProvider;
    #[async_trait]
    impl StreamProvider for DummyProvider {
        fn network(&self) -> &'static str {
            "dummy"
        }
        async fn open(&self, _id: &str) -> Result<Box<dyn TsSource>, ProviderError> {
            Err(ProviderError::NotFound)
        }
    }

    #[test]
    fn registry_registers_and_looks_up() {
        let mut r = ProviderRegistry::new();
        r.register(Arc::new(DummyProvider));
        assert!(r.get("dummy").is_some());
        assert!(r.get("nope").is_none());
        assert_eq!(r.networks(), vec!["dummy"]);
    }

    #[test]
    fn provider_error_display_is_the_user_facing_message() {
        assert_eq!(
            ProviderError::Unresolvable("use cid:<id>".into()).to_string(),
            "use cid:<id>"
        );
        assert_eq!(
            ProviderError::Backend("no peers".into()).to_string(),
            "no peers"
        );
        assert_eq!(ProviderError::NotFound.to_string(), "not found");
    }

    #[test]
    fn default_check_openable_accepts_any_id() {
        assert!(DummyProvider.check_openable("anything").is_ok());
    }

    #[test]
    fn source_stats_has_upload_counters() {
        let s = SourceStats {
            peers: 1,
            bitrate: 0,
            buffer_ms: 0,
            downloaded: 8192,
            uploaded: 4096,
            peers_served: 2,
            ..SourceStats::default()
        };
        assert_eq!(s.downloaded, 8192);
        assert_eq!(s.uploaded, 4096);
        assert_eq!(s.peers_served, 2);
    }
}
