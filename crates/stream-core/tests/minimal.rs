use stream_core::{async_trait, Bytes, ProviderError, SourceStats, StreamProvider, TsSource};

struct Fixture;
#[async_trait]
impl StreamProvider for Fixture {
    fn network(&self) -> &'static str {
        "fixture"
    }
    async fn open(&self, _: &str) -> Result<Box<dyn TsSource>, ProviderError> {
        Ok(Box::new(Once(Some(Bytes::from_static(b"media")))))
    }
}
struct Once(Option<Bytes>);
#[async_trait]
impl TsSource for Once {
    async fn next(&mut self) -> Option<Bytes> {
        self.0.take()
    }
    fn stats(&self) -> SourceStats {
        SourceStats::default()
    }
}
#[tokio::test]
async fn standalone_provider_preserves_the_shared_payload() {
    let provider: &dyn StreamProvider = &Fixture;
    let mut source = provider.open("fixture").await.unwrap();
    let chunk = source.next().await.unwrap();
    assert_eq!(chunk.as_ptr(), b"media".as_ptr());
    assert!(source.next().await.is_none());
    assert!(source.stats_handle().is_none());
}
