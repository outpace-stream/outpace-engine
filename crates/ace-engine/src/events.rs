//! The engine's live event bus behind `GET /events` (#701).
//!
//! One bounded broadcast ring carries every feed message: the periodic ticks the feed's ticker
//! builds and the discrete events the stream manager emits when a session starts or stops. Each
//! ring entry is a [`Batch`]: one whole tick, or one discrete event, so the ring's capacity
//! counts ticks and events rather than the messages inside a tick, and no tick can overflow it
//! however many streams subscribers named. Each message is serialized once, when it is
//! published, and shared by every subscriber as an `Arc<str>`; tokio frees an entry as soon as
//! every receiver has read it.
//!
//! Publishing never blocks and builds nothing while nobody subscribes: [`EventBus::publish`]
//! checks for a receiver before it builds or serializes anything. That check takes the
//! broadcast channel's tail mutex and the closed flag's read lock, both uncontended, and the
//! manager only reaches it when a session starts or stops, never per chunk. Subscribers never
//! read the ring directly: each has a forwarder that copies into a small per-subscriber queue
//! and drops the subscriber when it stays behind, so a stalled client cannot hold ring entries
//! for long.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::{broadcast, watch};

/// Batches (ticks or discrete events) the ring holds for subscribers that have not read them
/// yet. A forwarder drops its subscriber when it reads a batch published more than its lag
/// deadline (a few ticks) ago, or waits that long for room in its queue, so a slow reader
/// retains at most those few ticks; the rest of the capacity absorbs bursts of session starts
/// and stops, which are small. A slot costs a pointer and an instant while empty.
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

/// One ring entry: a whole tick, or one discrete event. Ids increase within and across batches.
#[derive(Clone, Debug)]
pub(crate) struct Batch {
    /// When it was published: a forwarder that reads a batch older than its lag deadline has
    /// fallen behind and drops its subscriber, which bounds what a slow reader keeps in the
    /// ring.
    pub(crate) at: tokio::time::Instant,
    pub(crate) messages: Arc<[FeedMessage]>,
}

/// The bus. Owned by the [`StreamManager`](crate::manager::StreamManager).
pub(crate) struct EventBus {
    tx: broadcast::Sender<Batch>,
    /// The last id handed out. Ids are taken and the batch sent under this lock, so the ring
    /// order always matches the id order.
    seq: Mutex<u64>,
    /// Sessions started or stopped so far, counted when the manager publishes the event (under
    /// its map lock), so a tick can tell its stream list went stale while it was built.
    lifecycle: AtomicU64,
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
            seq: Mutex::new(0),
            lifecycle: AtomicU64::new(0),
            closed: watch::Sender::new(false),
        }
    }

    /// True while at least one subscriber's forwarder is attached.
    pub(crate) fn has_subscribers(&self) -> bool {
        self.tx.receiver_count() > 0
    }

    /// A fresh sequence number for a message sent to one subscriber only (its greeting, first
    /// snapshot and `lagged` notice), so `id:` keeps increasing across both kinds of message.
    pub(crate) fn next_seq(&self) -> u64 {
        self.reserve_seq(1)
    }

    /// Reserve `count` consecutive ids and return the first.
    pub(crate) fn reserve_seq(&self, count: u64) -> u64 {
        let mut seq = self.seq.lock().unwrap_or_else(|e| e.into_inner());
        let first = *seq + 1;
        *seq += count;
        first
    }

    /// Publish one message to current subscribers. `data` runs only when someone is
    /// subscribed. Never waits on a subscriber: a full ring overwrites its oldest entry.
    pub(crate) fn publish(
        &self,
        kind: &'static str,
        scope: Scope,
        data: impl FnOnce() -> serde_json::Value,
    ) {
        if matches!(kind, "stream_started" | "stream_stopped") {
            self.lifecycle.fetch_add(1, Ordering::SeqCst);
        }
        if !self.has_subscribers() || self.is_closed() {
            return;
        }
        self.send(vec![(kind, scope, data().to_string().into())]);
    }

    /// The session start and stop count, read before a tick captures the session map.
    pub(crate) fn lifecycle(&self) -> u64 {
        self.lifecycle.load(Ordering::SeqCst)
    }

    /// Publish several messages as one ring entry (one tick), with consecutive ids. A tick
    /// whose `lifecycle` mark is out of date leaves out its `snapshot`: a session started or
    /// stopped after the tick captured its stream list, and that event's id would otherwise
    /// precede a list that contradicts it. The next tick sends a fresh one.
    pub(crate) fn publish_tick(
        &self,
        mut messages: Vec<(&'static str, Scope, Arc<str>)>,
        lifecycle: u64,
    ) {
        if messages.is_empty() || !self.has_subscribers() || self.is_closed() {
            return;
        }
        // Compared under the id lock: an event counted after this sends after the tick.
        let seq = self.seq.lock().unwrap_or_else(|e| e.into_inner());
        if self.lifecycle() != lifecycle {
            messages.retain(|(kind, _, _)| *kind != "snapshot");
        }
        self.send_locked(seq, messages);
    }

    fn send(&self, messages: Vec<(&'static str, Scope, Arc<str>)>) {
        let seq = self.seq.lock().unwrap_or_else(|e| e.into_inner());
        self.send_locked(seq, messages);
    }

    fn send_locked(
        &self,
        mut seq: std::sync::MutexGuard<'_, u64>,
        messages: Vec<(&'static str, Scope, Arc<str>)>,
    ) {
        if messages.is_empty() {
            return;
        }
        let messages: Arc<[FeedMessage]> = messages
            .into_iter()
            .map(|(kind, scope, data)| {
                *seq += 1;
                FeedMessage {
                    seq: *seq,
                    kind,
                    scope,
                    data,
                }
            })
            .collect();
        let batch = Batch {
            at: tokio::time::Instant::now(),
            messages,
        };
        // An error only means the last subscriber left meanwhile.
        let _ = self.tx.send(batch);
    }

    pub(crate) fn subscribe(&self) -> broadcast::Receiver<Batch> {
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
    fn a_batch_is_one_ring_entry_with_consecutive_ids() {
        let bus = EventBus::new();
        let mut rx = bus.subscribe();
        let before = bus.next_seq();
        let messages = (0..1000)
            .map(|n| ("stream", Scope::All, Arc::from(n.to_string())))
            .collect();
        bus.publish_tick(messages, bus.lifecycle());
        assert_eq!(bus.retained(), 1);
        let batch = rx.try_recv().unwrap();
        assert_eq!(batch.messages.len(), 1000);
        let ids: Vec<u64> = batch.messages.iter().map(|message| message.seq).collect();
        assert_eq!(ids, (before + 1..=before + 1000).collect::<Vec<_>>());
        assert_eq!(bus.next_seq(), before + 1001);
    }

    #[test]
    fn a_tick_built_across_a_stop_leaves_out_its_stale_snapshot() {
        let bus = EventBus::new();
        let mut rx = bus.subscribe();
        let tick = || {
            vec![
                ("stream_phase", Scope::All, Arc::from("{}")),
                ("snapshot", Scope::All, Arc::from("{}")),
            ]
        };
        let mark = bus.lifecycle();
        bus.publish("stream_stopped", Scope::All, || serde_json::json!({}));
        bus.publish_tick(tick(), mark);
        assert_eq!(rx.try_recv().unwrap().messages[0].kind, "stream_stopped");
        let kinds: Vec<_> = rx
            .try_recv()
            .unwrap()
            .messages
            .iter()
            .map(|m| m.kind)
            .collect();
        assert_eq!(kinds, ["stream_phase"]);
        // An unchanged session map keeps the snapshot.
        bus.publish_tick(tick(), bus.lifecycle());
        assert_eq!(rx.try_recv().unwrap().messages.len(), 2);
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
