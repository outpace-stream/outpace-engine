//! The engine's live event bus behind `GET /events` (#701).
//!
//! One bounded broadcast ring carries every feed message: the periodic snapshots the feed's
//! ticker builds and the discrete events the stream manager emits when a session starts or
//! stops. Each message is serialized once, when it is published, and shared by every
//! subscriber as an `Arc<str>`.
//!
//! Publishing never blocks and does nothing at all while nobody subscribes: [`EventBus::publish`]
//! checks for a receiver before it builds or serializes anything, so the manager's emit sites
//! cost one atomic load when the feed is unused. Subscribers never read the ring directly:
//! each has a forwarder that copies into a small per-subscriber queue and drops the subscriber
//! as soon as that queue fills, so a client that stops reading cannot hold ring entries.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::{broadcast, watch};

/// Messages the ring holds for subscribers that have not read them yet. Forwarders drain it
/// without waiting on their clients, so it only absorbs scheduling delays.
pub(crate) const RING_CAPACITY: usize = 256;

/// `(network, id)` with the manager's internal id, as the session map keys it.
pub(crate) type StreamKey = (String, String);

/// Who a message is for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Scope {
    /// Every subscriber: snapshots and stream lifecycle events.
    All,
    /// Only subscribers that asked for this stream's detail: its status and peers, and its
    /// peer joins and drops.
    Stream(Arc<StreamKey>),
}

/// One published feed message: SSE `id:`, `event:` and `data:`.
#[derive(Clone, Debug)]
pub(crate) struct FeedMessage {
    pub(crate) seq: u64,
    pub(crate) kind: &'static str,
    pub(crate) scope: Scope,
    pub(crate) data: Arc<str>,
}

/// The bus. Owned by the [`StreamManager`](crate::manager::StreamManager).
pub(crate) struct EventBus {
    tx: broadcast::Sender<FeedMessage>,
    seq: AtomicU64,
    closed: watch::Sender<bool>,
}

impl Default for EventBus {
    fn default() -> Self {
        Self::new()
    }
}

impl EventBus {
    pub(crate) fn new() -> Self {
        Self {
            tx: broadcast::channel(RING_CAPACITY).0,
            seq: AtomicU64::new(0),
            closed: watch::Sender::new(false),
        }
    }

    /// True while at least one subscriber's forwarder is attached.
    pub(crate) fn has_subscribers(&self) -> bool {
        self.tx.receiver_count() > 0
    }

    /// A fresh sequence number for a message sent to one subscriber only (its greeting and
    /// first snapshot), so `id:` keeps increasing across both kinds of message.
    pub(crate) fn next_seq(&self) -> u64 {
        self.seq.fetch_add(1, Ordering::Relaxed) + 1
    }

    /// Publish a message to current subscribers. `data` runs only when someone is
    /// subscribed. Never blocks: a full ring overwrites its oldest entry.
    pub(crate) fn publish(
        &self,
        kind: &'static str,
        scope: Scope,
        data: impl FnOnce() -> serde_json::Value,
    ) {
        if !self.has_subscribers() || *self.closed.borrow() {
            return;
        }
        let data: Arc<str> = data().to_string().into();
        let message = FeedMessage {
            seq: self.next_seq(),
            kind,
            scope,
            data,
        };
        // An error only means the last subscriber left meanwhile.
        let _ = self.tx.send(message);
    }

    pub(crate) fn subscribe(&self) -> broadcast::Receiver<FeedMessage> {
        self.tx.subscribe()
    }

    /// Ends every subscription (daemon shutdown), so no open feed holds HTTP drain open.
    pub(crate) fn close(&self) {
        self.closed.send_replace(true);
    }

    pub(crate) fn closed(&self) -> watch::Receiver<bool> {
        self.closed.subscribe()
    }

    pub(crate) fn is_closed(&self) -> bool {
        *self.closed.borrow()
    }

    /// Messages currently retained by the ring.
    #[cfg(test)]
    pub(crate) fn retained(&self) -> usize {
        self.tx.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn publishing_without_subscribers_builds_nothing() {
        let bus = EventBus::new();
        bus.publish("stream_started", Scope::All, || {
            panic!("payload built with no subscriber")
        });
        assert_eq!(bus.retained(), 0);
    }

    #[test]
    fn a_reader_that_never_reads_is_bounded_by_the_ring() {
        let bus = EventBus::new();
        let mut rx = bus.subscribe();
        for n in 0..(RING_CAPACITY * 8) {
            bus.publish("snapshot", Scope::All, || serde_json::json!({ "n": n }));
        }
        assert_eq!(bus.retained(), RING_CAPACITY);
        assert!(matches!(
            rx.try_recv(),
            Err(broadcast::error::TryRecvError::Lagged(_))
        ));
    }

    #[test]
    fn a_closed_bus_publishes_nothing() {
        let bus = EventBus::new();
        let _rx = bus.subscribe();
        bus.close();
        bus.publish("snapshot", Scope::All, || panic!("built after close"));
        assert!(bus.is_closed());
    }
}
