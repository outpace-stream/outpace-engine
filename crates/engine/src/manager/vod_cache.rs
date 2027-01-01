//! Cached handles own provider resources and admission slots. Every removal transfers ownership
//! to the caller, which must release the entry outside both the cache and publication locks.

use super::{HlsConfig, StreamKey, VodContent};
use std::collections::HashMap;
use std::sync::{Arc, Mutex as StdMutex, Weak};
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

// A playback's manifest and segments share a handle and the layout it was resolved under.
pub(super) type Entry = (Arc<dyn VodContent>, Instant, HlsConfig);
type Entries = HashMap<StreamKey, Entry>;

#[derive(Default)]
pub(super) struct VodCache {
    pub(super) entries: Mutex<Entries>,
    resolving: StdMutex<HashMap<StreamKey, Weak<Mutex<()>>>>,
}

impl VodCache {
    pub(super) fn resolution_lock(&self, key: &StreamKey) -> Arc<Mutex<()>> {
        let mut locks = self.resolving.lock().unwrap();
        locks.retain(|_, lock| lock.strong_count() > 0);
        if let Some(lock) = locks.get(key).and_then(Weak::upgrade) {
            return lock;
        }
        let lock = Arc::new(Mutex::new(()));
        locks.insert(key.clone(), Arc::downgrade(&lock));
        lock
    }

    fn expire(entries: &mut Entries, now: Instant, grace: Duration) -> Vec<Entry> {
        // Vec stays allocation-free when the iterator is empty, including ordinary hits.
        entries
            .extract_if(|_, (_, at, _)| now.saturating_duration_since(*at) >= grace)
            .map(|(_, entry)| entry)
            .collect()
    }

    pub(super) async fn lookup(
        &self,
        key: &StreamKey,
        grace: Duration,
    ) -> (Option<(Arc<dyn VodContent>, HlsConfig)>, Vec<Entry>) {
        let mut entries = self.entries.lock().await;
        let now = crate::session::monotonic_now();
        let retired = Self::expire(&mut entries, now, grace);
        let hit = entries.get_mut(key).map(|(vod, at, hls)| {
            *at = now;
            (vod.clone(), *hls)
        });
        (hit, retired)
    }

    pub(super) async fn sweep(&self, now: Instant, grace: Duration) -> Vec<Entry> {
        let mut entries = self.entries.lock().await;
        Self::expire(&mut entries, now, grace)
    }

    pub(super) async fn insert(
        &self,
        key: StreamKey,
        vod: &Arc<dyn VodContent>,
        hls: HlsConfig,
    ) -> Option<Entry> {
        self.entries
            .lock()
            .await
            .insert(key, (vod.clone(), crate::session::monotonic_now(), hls))
    }

    pub(super) async fn forget(&self, key: &StreamKey, vod: &Arc<dyn VodContent>) -> Option<Entry> {
        let mut entries = self.entries.lock().await;
        if entries
            .get(key)
            .is_some_and(|(cached, _, _)| Arc::ptr_eq(cached, vod))
        {
            entries.remove(key)
        } else {
            None
        }
    }

    pub(super) async fn take_all(&self) -> Entries {
        std::mem::take(&mut *self.entries.lock().await)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::manager::StreamManager;
    use crate::provider::{
        ProviderError, ProviderRegistry, StreamProvider, TsSource, VodByteSource,
    };
    use async_trait::async_trait;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;

    #[derive(Default)]
    struct Probe {
        manager: StdMutex<Weak<StreamManager>>,
        calls: AtomicUsize,
        drops: AtomicUsize,
        release: Notify,
    }

    struct Content(Arc<Probe>);
    impl Drop for Content {
        fn drop(&mut self) {
            let manager = self.0.manager.lock().unwrap().upgrade().unwrap();
            assert!(manager.vod_cache.entries.try_lock().is_ok());
            assert!(manager.lifecycle.try_lock().is_ok());
            assert!(manager.admission_status().0 > 0);
            self.0.drops.fetch_add(1, Ordering::SeqCst);
        }
    }

    struct Range;
    #[async_trait]
    impl VodByteSource for Range {
        fn content_length(&self) -> u64 {
            1
        }
        async fn next(&mut self) -> Option<bytes::Bytes> {
            None
        }
    }

    #[async_trait]
    impl VodContent for Content {
        fn content_length(&self) -> u64 {
            1
        }
        async fn open_range(
            &self,
            _: u64,
            _: u64,
        ) -> Result<Box<dyn VodByteSource>, ProviderError> {
            Ok(Box::new(Range))
        }
        fn files(&self) -> Option<&[acestream_swarm::types::VodFile]> {
            None
        }
        async fn prepare_file(&self, _: usize) -> Result<(), ProviderError> {
            Ok(())
        }
    }

    struct Provider(Arc<Probe>);
    #[async_trait]
    impl StreamProvider for Provider {
        fn network(&self) -> &'static str {
            "probe"
        }
        fn canonical_id<'a>(&self, id: &'a str) -> std::borrow::Cow<'a, str> {
            id.to_ascii_lowercase().into()
        }
        async fn open(&self, _: &str) -> Result<Box<dyn TsSource>, ProviderError> {
            Err(ProviderError::NotFound)
        }
        async fn resolve_vod(&self, id: &str) -> Result<Box<dyn VodContent>, ProviderError> {
            self.0.calls.fetch_add(1, Ordering::SeqCst);
            if id == "blocked" {
                self.0.release.notified().await;
            }
            Ok(Box::new(Content(self.0.clone())))
        }
    }

    fn setup() -> (Arc<StreamManager>, Arc<Probe>) {
        let probe = Arc::new(Probe::default());
        let mut registry = ProviderRegistry::new();
        registry.register(Arc::new(Provider(probe.clone())));
        let manager = StreamManager::new(registry);
        *probe.manager.lock().unwrap() = Arc::downgrade(&manager);
        (manager, probe)
    }

    #[tokio::test(start_paused = true)]
    async fn vod_lookup_sweep_and_shutdown_release_unlocked() {
        let (m, probe) = setup();
        drop(m.resolve_vod("probe", "old").await.unwrap());
        tokio::time::advance(m.grace).await;
        drop(m.resolve_vod("probe", "next").await.unwrap());
        assert_eq!(probe.drops.load(Ordering::SeqCst), 1);
        m.reap_idle_at(crate::session::monotonic_now() + m.grace)
            .await;
        assert_eq!(probe.drops.load(Ordering::SeqCst), 2);
        drop(m.resolve_vod("probe", "last").await.unwrap());
        assert!(m.shutdown().await);
        assert_eq!(probe.drops.load(Ordering::SeqCst), 3);
        assert_eq!(m.admission_status().0, 0);
    }

    #[tokio::test]
    async fn vod_eviction_keeps_range_owner_and_protects_replacement() {
        let (m, probe) = setup();
        let old = m.resolve_vod("probe", "item").await.unwrap();
        let range = old.open_range(0, 0).await.unwrap();
        m.forget_vod("probe", "item", &old).await;
        let new = m.resolve_vod("probe", "item").await.unwrap();
        assert!(!Arc::ptr_eq(&old, &new));
        m.forget_vod("probe", "item", &old).await;
        drop(old);
        assert!(Arc::ptr_eq(
            &new,
            &m.resolve_vod("probe", "item").await.unwrap()
        ));
        assert_eq!(m.admission_status().0, 2);
        assert_eq!(probe.drops.load(Ordering::SeqCst), 0);
        drop(range);
        assert_eq!(m.admission_status().0, 1);
        m.forget_vod("probe", "item", &new).await;
        drop(new);
        assert_eq!(probe.drops.load(Ordering::SeqCst), 2);
        assert_eq!(m.admission_status().0, 0);
    }

    #[tokio::test]
    async fn vod_misses_serialize_only_the_same_canonical_key() {
        let (m, probe) = setup();
        let mut first = std::pin::pin!(m.resolve_vod("probe", "BLOCKED"));
        let mut second = std::pin::pin!(m.resolve_vod("probe", "blocked"));
        assert!(futures::poll!(&mut first).is_pending());
        assert!(futures::poll!(&mut second).is_pending());
        drop(
            tokio::time::timeout(Duration::from_secs(1), m.resolve_vod("probe", "other"))
                .await
                .unwrap()
                .unwrap(),
        );
        probe.release.notify_one();
        let a = first.await.unwrap();
        let b = second.await.unwrap();
        assert!(Arc::ptr_eq(&a, &b));
        assert_eq!(probe.calls.load(Ordering::SeqCst), 2);
        drop((a, b));
        assert!(m.shutdown().await);
        assert_eq!(probe.drops.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn vod_shutdown_rejects_late_publication_and_releases_unlocked() {
        let (m, probe) = setup();
        let mut pending = std::pin::pin!(m.resolve_vod("probe", "blocked"));
        assert!(futures::poll!(&mut pending).is_pending());
        assert!(m.shutdown().await);
        probe.release.notify_one();
        assert!(matches!(pending.await, Err(ProviderError::NotFound)));
        assert!(m.vod_cache.entries.lock().await.is_empty());
        assert_eq!(probe.drops.load(Ordering::SeqCst), 1);
        assert_eq!(m.admission_status().0, 0);
    }
}
