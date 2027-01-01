//! Shared fixed-profile audio process outcomes; HLS keeps its existing aliases.

pub use stream_core::playback::Failure;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum State {
    Starting,
    Ready,
    Recovering,
    Failed(Failure),
    Stopped,
}

pub(crate) use playback::PlaybackPublisher;
pub use playback::{PlaybackPhase, PlaybackSnapshot, PlaybackStateHandle, PlaybackWaitError};
use stream_core::playback;

pub(crate) mod output;
