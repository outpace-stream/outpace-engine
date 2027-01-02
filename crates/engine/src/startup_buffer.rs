//! One-shot CLI output uses the same startup rules as the session ring.
pub use streaming::startup::StartupBufferedSource;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::provider::{SourceStats, StatsHandle, StatsReader, TsSource};
    use async_trait::async_trait;
    use bytes::Bytes;
    use std::sync::Arc;
    #[tokio::test]
    #[ignore = "bounded steady-state metrics measurement; run explicitly in release mode"]
    async fn steady_live_stats_measurement() {
        use acestream_swarm::live_session::{LiveObserver, LivePosition};
        use std::hint::black_box;

        struct MeasuredSource {
            metrics: Arc<crate::live_stats::LiveMetrics>,
            index: u64,
        }

        #[async_trait]
        impl TsSource for MeasuredSource {
            async fn next(&mut self) -> Option<Bytes> {
                let ready = LivePosition {
                    pos: Some(self.index),
                    buffer_pieces: 1,
                    buffer_complete: true,
                    delivered: None,
                    last: None,
                    head: None,
                    live_first: None,
                    live_last: None,
                };
                self.index += 1;
                let drained = LivePosition {
                    pos: Some(self.index),
                    buffer_pieces: 0,
                    ..ready
                };
                LiveObserver::publish_position(self.metrics.as_ref(), Some(ready), 1000);
                LiveObserver::publish_position(self.metrics.as_ref(), Some(drained), 0);
                Some(Bytes::from_static(&[0x47; 188]))
            }

            fn stats(&self) -> SourceStats {
                self.metrics.snapshot()
            }

            fn stats_handle(&self) -> Option<StatsHandle> {
                Some(self.metrics.clone())
            }
        }

        const CHUNKS: u64 = 500_000;
        for trial in 0..=5 {
            let metrics = crate::live_stats::LiveMetrics::new(
                Arc::default(),
                Arc::default(),
                Arc::default(),
                Arc::default(),
                Arc::default(),
            );
            let inner = MeasuredSource { metrics, index: 0 };
            let mut source = StartupBufferedSource::new(
                Box::new(inner),
                crate::config::StartupBufferConfig {
                    target_ms: 0,
                    ..Default::default()
                },
                None,
            );
            black_box(source.next().await.unwrap());
            let start = std::time::Instant::now();
            for index in 0..CHUNKS {
                black_box(source.next().await.unwrap());
                if index % 1024 == 0 {
                    black_box(source.stats());
                }
            }
            if trial != 0 {
                println!(
                    r#"{{"trial":{trial},"chunks":{CHUNKS},"ns_per_chunk":{:.1}}}"#,
                    start.elapsed().as_secs_f64() * 1e9 / CHUNKS as f64
                );
            }
        }
    }
}
