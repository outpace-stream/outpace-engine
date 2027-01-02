//! Engine traffic accounting for shared playback.
pub use streaming::session::{
    monotonic_now, ClientInfo, ClientSnapshot, Output, Outputs, StreamEvent, Subscription,
    CLIENT_LIST_CAP,
};
pub type StreamSession = streaming::session::Session<crate::traffic::TrafficCursor>;
pub type SupportPin = streaming::session::SupportPin<crate::traffic::TrafficCursor>;

/// Unit tests can inject ordered converter events independently of a session.
pub(crate) enum Events {
    Ring(streaming::session::Receiver),
    #[cfg(test)]
    Fixture(tokio::sync::broadcast::Receiver<StreamEvent>),
}
impl From<streaming::session::Receiver> for Events {
    fn from(rx: streaming::session::Receiver) -> Self {
        Self::Ring(rx)
    }
}
#[cfg(test)]
impl From<tokio::sync::broadcast::Receiver<StreamEvent>> for Events {
    fn from(rx: tokio::sync::broadcast::Receiver<StreamEvent>) -> Self {
        Self::Fixture(rx)
    }
}
impl Events {
    pub async fn recv(&mut self) -> Result<StreamEvent, tokio::sync::broadcast::error::RecvError> {
        match self {
            Self::Ring(rx) => rx.recv().await,
            #[cfg(test)]
            Self::Fixture(rx) => rx.recv().await,
        }
    }
    pub fn replay_complete(&self) -> bool {
        match self {
            Self::Ring(rx) => rx.replay_complete(),
            #[cfg(test)]
            Self::Fixture(_) => true,
        }
    }
}

impl crate::traffic::TrafficSource for StreamSession {
    fn traffic_cursor(&self) -> &crate::traffic::TrafficCursor {
        self.context()
    }
    /// A support source with no viewer is seeding; anything else is played.
    fn traffic_kind(&self) -> crate::traffic::TrafficKind {
        if self.support_pin_count() > 0 && self.subscriber_count() == 0 {
            crate::traffic::TrafficKind::Seeding
        } else {
            crate::traffic::TrafficKind::Played
        }
    }
    fn traffic_sample(&self) -> Option<crate::provider::SourceTraffic> {
        self.traffic_counters()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::provider::{SourceStats, TsSource};
    use bytes::Bytes;
    use tokio::sync::broadcast;

    #[tokio::test]
    async fn playback_failure_survives_decorators_eof_and_confirmed_cleanup() {
        use crate::audio_normalize::{
            Failure, PlaybackPhase, PlaybackPublisher, PlaybackStateHandle,
        };
        struct FailingSource {
            publisher: PlaybackPublisher,
            handle: PlaybackStateHandle,
        }
        #[async_trait::async_trait]
        impl TsSource for FailingSource {
            async fn next(&mut self) -> Option<Bytes> {
                self.publisher.fail(1, Failure::ChildExit);
                None
            }
            fn stats(&self) -> SourceStats {
                SourceStats::default()
            }
            fn playback_state(&self) -> Option<PlaybackStateHandle> {
                Some(self.handle.clone())
            }
        }
        let (publisher, handle) = PlaybackPublisher::new();
        assert!(publisher.begin_generation(1));
        let admission = crate::admission::Admission::new(1);
        let source = crate::admission::Source {
            inner: Box::new(FailingSource { publisher, handle }),
            _reservation: admission.reserve().unwrap(),
        };
        let source = crate::startup_buffer::StartupBufferedSource::new(
            Box::new(source),
            crate::config::StartupBufferConfig::default(),
            None,
        );
        let session = StreamSession::start(source, 4);
        let retained = session.playback_state().expect("decorators preserve state");
        let mut receiver = session.subscribe();
        assert!(matches!(
            receiver.rx.recv().await,
            Err(broadcast::error::RecvError::Closed)
        ));
        assert!(session.stop().await);
        assert_eq!(admission.snapshot().0, 0);
        assert!(retained.is_closed());
        assert_eq!(
            retained.snapshot().phase,
            PlaybackPhase::Failed(Failure::ChildExit)
        );
        assert_eq!(
            session.playback_state().unwrap().snapshot().phase,
            PlaybackPhase::Failed(Failure::ChildExit)
        );
    }
}
