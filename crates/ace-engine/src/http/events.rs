//! `GET /events`: the live event feed (#701), as Server-Sent Events.
//!
//! A subscriber first gets a `hello` message and an immediate `snapshot`, then one `snapshot`
//! (engine totals and the stream list) every [`SNAPSHOT_INTERVAL`], a `stream` message (its
//! `/status` and `/peers` bodies) per tick for each stream it named in `?streams=`, and the
//! discrete events in between. Every message has an `id:` from one engine-wide counter, so ids
//! increase but are not contiguous for any one subscriber: the forwarder skips any message
//! whose id is not above the last one it queued. There is no replay: a reconnect starts again
//! from a fresh `hello` and `snapshot`.
//!
//! Cost model:
//! - With no subscriber there is no ticker task, and the manager's emit sites (session start
//!   and stop only) return after checking for a receiver, without building anything
//!   ([`EventBus::publish`](crate::events::EventBus::publish)).
//! - With subscribers, one ticker builds each tick once, for every subscriber: the snapshot,
//!   plus the detail of the union of the streams they asked for, each serialized once, and
//!   publishes it as one ring entry.
//! - Phase, stall, recovery and upstream-reconnect events are found by comparing each tick
//!   with the previous one, and peer joins and drops by comparing the peer lists of the
//!   streams subscribers asked for, so nothing on the media or peer-wire path changes. A
//!   change that is undone within one tick (a peer that connects and drops within a second)
//!   is not reported. More than [`PEER_EVENT_LIMIT`] peer changes on one stream in one tick
//!   become a single `peers_changed` summary.
//! - Each subscriber has a forwarder task that copies references to its messages from the
//!   shared ring into a bounded queue of [`SUBSCRIBER_QUEUE`] entries, waiting for room when the
//!   queue is full, so a burst larger than the queue reaches a client that keeps reading. A
//!   queued entry shares the ring's serialized payload (`Arc<str>`); the SSE frame is built only
//!   when the response writes it.
//! - A client is dropped with a final `lagged` frame when the response is about to write a
//!   message published more than [`LAG_DEADLINE`] ago, so no client is ever served a message
//!   older than that, however slowly it reads. Its forwarder also drops it, after whatever is
//!   already queued, when it frees no room in its queue for [`LAG_DEADLINE`] from a batch's
//!   publication, reads a batch already older than that, or is overtaken by the ring. Either
//!   way its forwarder releases its streams and stops; a client that stops reading holds at
//!   most its queue and never the engine. Its connection still counts towards
//!   [`MAX_SUBSCRIBERS`] until it closes.
//! - A forwarder that sees no tick for two [`SNAPSHOT_INTERVAL`]s asks for a ticker, so a ticker
//!   that died (a panic) is replaced without waiting for a new subscriber.

use super::streams::{
    native_stream_id, output_stalled, outputs_json, peer_json, session_phase, status_of,
    stream_list_entry,
};
use crate::events::{Batch, Scope, StreamKey};
use crate::hex_id::native_public_stream_id;
use crate::manager::StreamManager;
use crate::start_status::StartPhase;
use crate::stream_log::LogEvent;
use axum::extract::{Query, State};
use axum::http::{header, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::broadcast::error::RecvError;
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use tokio::time::Instant;

/// How often subscribers get a `snapshot` (and a `stream` message per stream they named).
pub const SNAPSHOT_INTERVAL: Duration = Duration::from_secs(1);
/// An SSE comment is sent after this long without any other message.
pub const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(15);
/// The reconnect delay suggested to clients (`retry:` on every message).
pub const RETRY_AFTER: Duration = Duration::from_secs(3);
/// Concurrent subscribers; more get `503`.
pub const MAX_SUBSCRIBERS: usize = 32;
/// Streams one subscriber may name in `?streams=`; more get `400`.
pub const MAX_STREAMS: usize = 8;
/// The longest id one `?streams=` entry may carry; longer gets `400`. Generous enough for a
/// `turl-` playback id of a long transport URL (the bound support registration uses too).
pub const MAX_STREAM_ID_BYTES: usize = 8192;
/// Frames queued for one subscriber that has not read them yet.
pub const SUBSCRIBER_QUEUE: usize = 64;
/// The oldest a message may be when the response writes it, and how long after a batch's
/// publication its last message may enter a subscriber's queue; past either, the subscriber
/// gets `lagged` and is dropped.
pub const LAG_DEADLINE: Duration = Duration::from_secs(3);
/// Peer joins and drops of one stream in one tick sent as separate events; more become one
/// `peers_changed` summary (the `stream` message carries the full list).
pub const PEER_EVENT_LIMIT: usize = 16;

type Streams = Arc<[Arc<StreamKey>]>;

struct Feed {
    manager: Arc<StreamManager>,
    subscribers: Mutex<Registry>,
    ticker_running: AtomicBool,
    /// The state the next tick is compared with: the ticker's previous tick, plus the first
    /// snapshot of each subscriber for what that tick did not cover.
    diff: Mutex<Diff>,
    /// Ticks built by the ticker, for the zero-subscriber test.
    #[cfg(test)]
    ticks: std::sync::atomic::AtomicU64,
    /// The running ticker, so a test can kill it the way a panic would.
    #[cfg(test)]
    ticker_task: Mutex<Option<tokio::task::AbortHandle>>,
}

#[derive(Default)]
struct Registry {
    next_id: u64,
    /// Subscribers whose forwarder runs, and the streams they named.
    entries: Vec<(u64, Streams)>,
    /// Open responses, including dropped subscribers whose client has not closed yet.
    connections: usize,
}

/// One open response, released when its body is dropped (the connection closed).
struct Connection(Arc<Feed>);

impl Drop for Connection {
    fn drop(&mut self) {
        let mut registry = self.0.subscribers.lock().unwrap_or_else(|e| e.into_inner());
        registry.connections -= 1;
    }
}

/// One subscriber's place in the registry, released when its forwarder stops.
struct Slot {
    feed: Arc<Feed>,
    id: u64,
}

impl Drop for Slot {
    fn drop(&mut self) {
        let mut registry = self
            .feed
            .subscribers
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        registry.entries.retain(|(id, _)| *id != self.id);
    }
}

impl Feed {
    fn register(self: &Arc<Self>, streams: Streams) -> Option<(Slot, Connection)> {
        let mut registry = self.subscribers.lock().unwrap_or_else(|e| e.into_inner());
        // Both counts: a closed response releases its connection before its forwarder removes
        // its entry, so a quick reconnect could otherwise add an entry over the cap.
        if registry.connections >= MAX_SUBSCRIBERS || registry.entries.len() >= MAX_SUBSCRIBERS {
            return None;
        }
        let id = registry.next_id;
        registry.next_id += 1;
        registry.connections += 1;
        registry.entries.push((id, streams));
        Some((
            Slot {
                feed: self.clone(),
                id,
            },
            Connection(self.clone()),
        ))
    }

    /// The union of the streams current subscribers named.
    fn wanted(&self) -> Vec<Arc<StreamKey>> {
        let registry = self.subscribers.lock().unwrap_or_else(|e| e.into_inner());
        let mut seen = HashSet::new();
        registry
            .entries
            .iter()
            .flat_map(|(_, streams)| streams.iter())
            .filter(|key| seen.insert(Arc::clone(key)))
            .cloned()
            .collect()
    }

    #[cfg(test)]
    fn connection_count(&self) -> usize {
        self.subscribers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .connections
    }

    #[cfg(test)]
    fn subscriber_count(&self) -> usize {
        self.subscribers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entries
            .len()
    }

    /// Start a ticker unless one runs. Called by a new subscriber before it seeds the diff, and
    /// by a forwarder that has seen no tick for a while (a ticker that panicked).
    fn ensure_ticker(self: &Arc<Self>) {
        // Under the diff lock: a subscriber that finds a ticker running seeds after any reset
        // made here, so a reset never wipes its seed.
        let mut diff = self.diff.lock().unwrap_or_else(|e| e.into_inner());
        if !self.ticker_running.swap(true, Ordering::SeqCst) {
            // A new ticker starts from its subscribers' snapshots, not from a previous ticker's
            // last tick.
            *diff = Diff::default();
            let _task = tokio::spawn(run_ticker(self.clone()));
            #[cfg(test)]
            {
                *self.ticker_task.lock().unwrap() = Some(_task.abort_handle());
            }
        }
    }
}

/// Add `GET /events` to `app`. Mount it like `/engine`: before `metrics::instrument` and the
/// host guard layer, so it sits behind the guard like every other route.
pub fn mount(app: Router, manager: Arc<StreamManager>) -> Router {
    app.route("/events", get(events).with_state(new_feed(manager)))
}

fn new_feed(manager: Arc<StreamManager>) -> Arc<Feed> {
    Arc::new(Feed {
        manager,
        subscribers: Mutex::default(),
        ticker_running: AtomicBool::new(false),
        diff: Mutex::default(),
        #[cfg(test)]
        ticks: Default::default(),
        #[cfg(test)]
        ticker_task: Mutex::default(),
    })
}

fn error(status: StatusCode, code: &str, message: &str) -> Response {
    (
        status,
        Json(json!({ "error": { "code": code, "message": message } })),
    )
        .into_response()
}

/// Parse `?streams=<network>:<id>,...` into native stream keys, deduplicated.
fn parse_streams(raw: Option<&str>) -> Result<Streams, Box<Response>> {
    let mut keys: Vec<Arc<StreamKey>> = Vec::new();
    for item in raw.unwrap_or("").split(',').map(str::trim) {
        if item.is_empty() {
            continue;
        }
        let invalid = || {
            error(
                StatusCode::BAD_REQUEST,
                "invalid_stream",
                "streams takes <network>:<id> pairs separated by commas",
            )
        };
        let Some((network, id)) = item.split_once(':') else {
            return Err(Box::new(invalid()));
        };
        if network.is_empty() || id.is_empty() || id.len() > MAX_STREAM_ID_BYTES {
            return Err(Box::new(invalid()));
        }
        let id = native_stream_id(network, id).map_err(|_| Box::new(invalid()))?;
        let key = Arc::new((network.to_owned(), id.into_owned()));
        if !keys.contains(&key) {
            keys.push(key);
        }
        if keys.len() > MAX_STREAMS {
            return Err(Box::new(error(
                StatusCode::BAD_REQUEST,
                "too_many_streams",
                "at most 8 streams per subscription",
            )));
        }
    }
    Ok(keys.into())
}

async fn events(
    State(feed): State<Arc<Feed>>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    let bus = feed.manager.events();
    if bus.is_closed() {
        return error(
            StatusCode::SERVICE_UNAVAILABLE,
            "shutting_down",
            "the engine is shutting down",
        );
    }
    let streams = match parse_streams(query.get("streams").map(String::as_str)) {
        Ok(streams) => streams,
        Err(response) => return *response,
    };
    let Some((slot, connection)) = feed.register(streams.clone()) else {
        let mut response = error(
            StatusCode::SERVICE_UNAVAILABLE,
            "capacity",
            "too many event feed subscribers",
        );
        response
            .headers_mut()
            .insert(header::RETRY_AFTER, header::HeaderValue::from_static("5"));
        return response;
    };
    // Subscribe, then reserve the ids of the greeting and the first snapshot before building
    // it: anything published while it is built gets higher ids and follows it, and anything
    // published before is already in it.
    let rx = bus.subscribe();
    let count = 2 + streams.len() as u64;
    let first = bus.reserve_seq(count);
    let last = first + count - 1;
    let (tx, out) = mpsc::channel(SUBSCRIBER_QUEUE);
    let greeted = Instant::now();
    let hello = json!({
        "interval_ms": SNAPSHOT_INTERVAL.as_millis() as u64,
        "heartbeat_ms": HEARTBEAT_INTERVAL.as_millis() as u64,
        "max_streams": MAX_STREAMS,
        "streams": streams.iter().map(|key| stream_ref(key)).collect::<Vec<_>>(),
    });
    // The queue is empty: the greeting and one snapshot (at most 2 + MAX_STREAMS frames) fit.
    let _ = tx.try_send(Queued {
        seq: first,
        kind: "hello",
        data: hello.to_string().into(),
        at: greeted,
    });
    let tick = build_tick(&feed.manager, &streams).await;
    let built = Instant::now();
    let messages = tick.snapshot_messages();
    debug_assert_eq!(messages.len() as u64, count - 1);
    for (seq, (kind, _, data)) in (first + 1..).zip(messages) {
        let _ = tx.try_send(Queued {
            seq,
            kind,
            data: data.to_string().into(),
            at: built,
        });
    }
    // Make sure a ticker runs first: starting one resets the diff, so seeding after that keeps
    // the seed. Events then report changes after this snapshot.
    feed.ensure_ticker();
    feed.diff
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .seed(&tick);
    let (lag_tx, lag) = oneshot::channel();
    tokio::spawn(forward(Forwarder {
        rx,
        tx,
        streams,
        slot,
        closed: bus.closed(),
        last,
        lag: lag_tx,
    }));
    let body = Body {
        out: Some(out),
        lag,
        closed: bus.closed(),
        connection,
    };
    let body = futures::stream::unfold(body, |mut body| async move {
        let out = body.out.as_mut()?;
        let queued = tokio::select! {
            biased;
            // Shutdown ends the response at once, without waiting for the client to read
            // what is queued, so an open feed never holds the HTTP drain.
            _ = body.closed.wait_for(|closed| *closed) => return None,
            queued = out.recv() => queued,
        };
        let event = match queued {
            Some(queued) if queued.at.elapsed() <= LAG_DEADLINE => {
                frame(queued.seq, queued.kind, &queued.data)
            }
            // The client is more than the deadline behind: end with `lagged`. Dropping the
            // queue stops the forwarder, which releases this subscriber's streams.
            Some(_) => {
                body.out = None;
                lagged(body.connection.0.manager.events().next_seq())
            }
            // The forwarder stopped: end with its `lagged` notice if it left one.
            None => {
                body.out = None;
                lagged(body.lag.try_recv().ok()?)
            }
        };
        Some((Ok::<_, Infallible>(event), body))
    });
    let mut response = Sse::new(body)
        .keep_alive(
            KeepAlive::new()
                .interval(HEARTBEAT_INTERVAL)
                .text("keep-alive"),
        )
        .into_response();
    // Ask reverse proxies not to buffer the stream.
    response
        .headers_mut()
        .insert("x-accel-buffering", header::HeaderValue::from_static("no"));
    response
}

/// One SSE frame: `id:`, `event:`, `data:` and the `retry:` reconnect hint.
fn frame(seq: u64, kind: &str, data: &str) -> Event {
    Event::default()
        .id(seq.to_string())
        .event(kind)
        .data(data)
        .retry(RETRY_AFTER)
}

/// The final frame of a dropped subscriber.
fn lagged(seq: u64) -> Event {
    frame(seq, "lagged", r#"{"reason":"slow_consumer"}"#)
}

/// One queued message: the ring's shared payload, no copy, and when it was published, so the
/// body can tell how far behind the client is when it writes the frame.
struct Queued {
    seq: u64,
    kind: &'static str,
    data: Arc<str>,
    at: Instant,
}

/// What an open response's body holds: its queue (gone once it ended with `lagged`), the id of
/// the forwarder's final `lagged` notice, and its place in the connection count.
struct Body {
    out: Option<mpsc::Receiver<Queued>>,
    lag: oneshot::Receiver<u64>,
    closed: watch::Receiver<bool>,
    connection: Connection,
}

struct Forwarder {
    rx: broadcast::Receiver<Batch>,
    tx: mpsc::Sender<Queued>,
    streams: Streams,
    slot: Slot,
    closed: watch::Receiver<bool>,
    /// The id of the last message queued: anything not above it is skipped.
    last: u64,
    lag: oneshot::Sender<u64>,
}

/// Queue this subscriber's messages from the ring until the client leaves (or its body drops
/// the queue for being behind), the engine shuts down, or the client stays behind: a batch not
/// fully queued within [`LAG_DEADLINE`] of its publication (a client that frees no room, or too
/// little), a batch already older than that, or the ring moved past it. Then leave a `lagged`
/// notice for after the queued messages.
async fn forward(forwarder: Forwarder) {
    let Forwarder {
        mut rx,
        tx,
        streams,
        slot,
        mut closed,
        mut last,
        lag,
    } = forwarder;
    // When to ask for a ticker if no tick has arrived by then. Reset per tick, so a healthy
    // ticker never lets it fire.
    let tick_overdue = tokio::time::sleep(SNAPSHOT_INTERVAL * 2);
    tokio::pin!(tick_overdue);
    'ring: loop {
        let batch = tokio::select! {
            biased;
            _ = closed.wait_for(|closed| *closed) => return,
            () = tx.closed() => return,
            batch = rx.recv() => batch,
            () = &mut tick_overdue => {
                // The ticker died (a panic): start another rather than wait for a new
                // subscriber.
                slot.feed.ensure_ticker();
                tick_overdue.as_mut().reset(Instant::now() + SNAPSHOT_INTERVAL * 2);
                continue;
            }
        };
        let batch = match batch {
            // A batch this old means the client reads, but too slowly to keep up: dropping it
            // here bounds what it keeps in the ring to the last few ticks.
            Ok(batch) if batch.at.elapsed() > LAG_DEADLINE => break 'ring,
            Ok(batch) => batch,
            Err(RecvError::Lagged(_)) => break 'ring,
            Err(RecvError::Closed) => return,
        };
        if batch
            .messages
            .iter()
            .any(|message| message.kind == "snapshot")
        {
            tick_overdue
                .as_mut()
                .reset(batch.at + SNAPSHOT_INTERVAL * 2);
        }
        for message in batch.messages.iter() {
            if message.seq <= last {
                continue;
            }
            if let Scope::Stream(key) = &message.scope {
                if !streams.contains(key) {
                    continue;
                }
            }
            let permit = tokio::select! {
                biased;
                _ = closed.wait_for(|closed| *closed) => return,
                // One deadline per batch, from its publication: a client that frees room now
                // and then but takes longer than that over one batch is behind too.
                permit = tokio::time::timeout_at(batch.at + LAG_DEADLINE, tx.reserve()) => permit,
            };
            match permit {
                Ok(Ok(permit)) => permit.send(Queued {
                    seq: message.seq,
                    kind: message.kind,
                    data: message.data.clone(),
                    at: batch.at,
                }),
                // The client left.
                Ok(Err(_)) => return,
                Err(_) => break 'ring,
            }
            last = message.seq;
        }
    }
    // Stop asking the ticker for this subscriber's streams before the client drains its queue.
    let feed = slot.feed.clone();
    drop(slot);
    let _ = lag.send(feed.manager.events().next_seq());
}

/// Publish one tick per [`SNAPSHOT_INTERVAL`] while anyone subscribes; exit when nobody does.
async fn run_ticker(feed: Arc<Feed>) {
    let mut guard = TickerGuard(Some(feed.clone()));
    let bus = feed.manager.events();
    let mut closed = bus.closed();
    let mut interval = tokio::time::interval_at(
        tokio::time::Instant::now() + SNAPSHOT_INTERVAL,
        SNAPSHOT_INTERVAL,
    );
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            _ = closed.wait_for(|closed| *closed) => break,
            _ = interval.tick() => {}
        }
        if !bus.has_subscribers() {
            // The diff stays: a subscriber arriving now may already have seeded it. The next
            // ticker resets it when it starts (`ensure_ticker`).
            feed.ticker_running.store(false, Ordering::SeqCst);
            // A subscriber that arrived meanwhile either found the flag set (and relies on
            // this ticker) or cleared (and started its own): continue only in the first case.
            if !bus.has_subscribers() || feed.ticker_running.swap(true, Ordering::SeqCst) {
                // The flag now belongs to whichever ticker runs next: leave it alone.
                guard.0 = None;
                return;
            }
        }
        // Before the session map is captured, so a start or stop during the build is noticed.
        let lifecycle = bus.lifecycle();
        let wanted = feed.wanted();
        let tick = build_tick(&feed.manager, &wanted).await;
        #[cfg(test)]
        feed.ticks.fetch_add(1, Ordering::Relaxed);
        let events = feed
            .diff
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .update(&tick);
        // Each event goes to its stream's log and to the feed from this one site.
        let logs = feed.manager.stream_logs();
        for event in &events {
            logs.record(&event.key, event.event.clone());
        }
        let messages = events
            .into_iter()
            .map(|event| event.message)
            .chain(tick.snapshot_messages())
            .map(|(kind, scope, data)| (kind, scope, Arc::from(data.to_string())))
            .collect();
        bus.publish_tick(messages, lifecycle);
    }
}

/// Clears `ticker_running` when the ticker ends, however it ends (a panic included), so the
/// next subscriber starts a new one.
struct TickerGuard(Option<Arc<Feed>>);

impl Drop for TickerGuard {
    fn drop(&mut self) {
        if let Some(feed) = &self.0 {
            feed.ticker_running.store(false, Ordering::SeqCst);
        }
    }
}

/// `{"network", "id"}` of a native key, with the id as the public routes spell it.
fn stream_ref((network, id): &StreamKey) -> Value {
    json!({ "network": network, "id": native_public_stream_id(network, id) })
}

/// A stream reference with more fields.
fn stream_event(key: &StreamKey, fields: Value) -> Value {
    let mut value = stream_ref(key);
    if let (Some(object), Value::Object(fields)) = (value.as_object_mut(), fields) {
        object.extend(fields);
    }
    value
}

/// What the diff compares between ticks for one running session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct StreamState {
    phase: StartPhase,
    stalled: bool,
    idle_ms: Option<u64>,
    upstream_reconnects: u64,
}

/// One connected peer of a stream a subscriber named.
struct PeerRow {
    key: u64,
    /// `None` in private peer mode, as on `/peers`.
    address: Option<std::net::SocketAddrV4>,
    json: Value,
}

/// One discrete event the diff found: what the stream's log records and what the feed sends.
struct DiffEvent {
    key: StreamKey,
    event: LogEvent,
    message: (&'static str, Scope, Value),
}

/// Which session a tick saw for a stream, so a stream that stopped and started again between
/// two ticks is compared with nothing rather than with its previous session. The weak
/// reference keeps the session's allocation (not the session) alive, so its address cannot be
/// reused while it is compared.
#[derive(Clone, Default)]
struct SessionRef(std::sync::Weak<crate::session::StreamSession>);

impl SessionRef {
    fn of(session: &Arc<crate::session::StreamSession>) -> Self {
        Self(Arc::downgrade(session))
    }
}

impl PartialEq for SessionRef {
    fn eq(&self, other: &Self) -> bool {
        self.0.ptr_eq(&other.0)
    }
}

struct Detail {
    key: Arc<StreamKey>,
    status: Option<Value>,
    /// The running session and its connected peers; `None` when no session is running.
    running: Option<(SessionRef, Vec<PeerRow>)>,
}

/// Everything one tick publishes, built once for every subscriber.
struct Tick {
    engine: Value,
    streams: Vec<Value>,
    states: Vec<(StreamKey, SessionRef, StreamState)>,
    details: Vec<Detail>,
}

impl Tick {
    /// The `snapshot` message and one `stream` message per named stream.
    fn snapshot_messages(&self) -> Vec<(&'static str, Scope, Value)> {
        let mut messages = Vec::with_capacity(1 + self.details.len());
        messages.push((
            "snapshot",
            Scope::All,
            json!({ "engine": self.engine, "streams": self.streams }),
        ));
        for detail in &self.details {
            let peers: Vec<&Value> = detail
                .running
                .iter()
                .flat_map(|(_, rows)| rows)
                .map(|peer| &peer.json)
                .collect();
            messages.push((
                "stream",
                Scope::Stream(detail.key.clone()),
                stream_event(
                    &detail.key,
                    json!({ "status": detail.status, "peers": peers }),
                ),
            ));
        }
        messages
    }
}

async fn build_tick(manager: &StreamManager, wanted: &[Arc<StreamKey>]) -> Tick {
    let sessions = manager.sessions().await;
    let mut streams = Vec::with_capacity(sessions.len());
    let mut states = Vec::with_capacity(sessions.len());
    let (mut viewers, mut peers, mut down, mut up) = (0u64, 0u64, 0u64, 0u64);
    for ((network, id), session) in &sessions {
        let stats = session.stats().await;
        let (phase, _) = session_phase(session, &stats);
        let idle = session.output_idle();
        let clients = session.client_snapshot();
        let mut outputs = clients.outputs;
        if manager.hls_in_use(network, id).await {
            outputs.insert(crate::session::Output::Hls);
        }
        let download_bps = stats.download_rate.saturating_mul(8);
        let upload_bps = stats.upload_rate.saturating_mul(8);
        viewers += clients.count;
        peers += u64::from(stats.peers);
        down = down.saturating_add(download_bps);
        up = up.saturating_add(upload_bps);
        let idle_ms = idle.map(|idle| u64::try_from(idle.as_millis()).unwrap_or(u64::MAX));
        let stalled = output_stalled(phase, idle);
        let mut entry = stream_list_entry(network, id, &clients, session.metadata());
        if let Some(object) = entry.as_object_mut() {
            object.insert("phase".into(), json!(phase.as_str()));
            object.insert("stalled".into(), json!(stalled));
            object.insert("idle_ms".into(), json!(idle_ms));
            object.insert("peers".into(), json!(stats.peers));
            object.insert("download_bps".into(), json!(download_bps));
            object.insert("upload_bps".into(), json!(upload_bps));
            object.insert("outputs".into(), outputs_json(outputs));
        }
        streams.push(entry);
        states.push((
            (network.clone(), id.clone()),
            SessionRef::of(session),
            StreamState {
                phase,
                stalled,
                idle_ms,
                upstream_reconnects: stats
                    .recovery
                    .as_ref()
                    .map_or(0, |recovery| recovery.upstream_reconnects),
            },
        ));
    }
    let (occupied, max) = manager.admission_status();
    let engine = json!({
        "active_sessions": sessions.len(),
        "viewers": viewers,
        "occupied_sessions": occupied,
        "max_sessions": max,
        "peers": peers,
        "download_bps": down,
        "upload_bps": up,
    });
    let mut details = Vec::with_capacity(wanted.len());
    for key in wanted {
        let (network, id) = &**key;
        // One session lookup for both, so a restart between them cannot mix two sessions.
        let attempt = manager.start_status(network, id);
        let session = manager.get(network, id).await;
        let status = status_of(manager, network, id, attempt, session.clone()).await;
        let running = session.map(|session| {
            let rows = session
                .peers()
                .iter()
                .map(|row| PeerRow {
                    key: row.peer.key,
                    address: row.peer.addr,
                    json: peer_json(row),
                })
                .collect();
            (SessionRef::of(&session), rows)
        });
        details.push(Detail {
            key: key.clone(),
            status,
            running,
        });
    }
    Tick {
        engine,
        streams,
        states,
        details,
    }
}

/// The previous tick, for turning state changes into events.
#[derive(Default)]
struct Diff {
    primed: bool,
    streams: HashMap<StreamKey, (SessionRef, StreamState)>,
    /// Connected peers (key to address) of each named stream with a running session.
    peers: HashMap<Arc<StreamKey>, (SessionRef, PeerMap)>,
}

type PeerMap = HashMap<u64, Option<std::net::SocketAddrV4>>;

fn peer_map(rows: &[PeerRow]) -> PeerMap {
    rows.iter().map(|row| (row.key, row.address)).collect()
}

impl Diff {
    /// Record a subscriber's first snapshot as the starting point for whatever the ticker has
    /// no previous state of yet, so changes after that snapshot are reported.
    fn seed(&mut self, tick: &Tick) {
        for (key, session, state) in &tick.states {
            self.streams
                .entry(key.clone())
                .or_insert_with(|| (session.clone(), *state));
        }
        for detail in &tick.details {
            if let Some((session, rows)) = &detail.running {
                self.peers
                    .entry(detail.key.clone())
                    .or_insert_with(|| (session.clone(), peer_map(rows)));
            }
        }
        self.primed = true;
    }

    /// Events for what changed since the previous tick. A stream or peer seen for the first
    /// time, or a stream whose session was replaced, is part of the snapshot, not an event.
    fn update(&mut self, tick: &Tick) -> Vec<DiffEvent> {
        let mut events = Vec::new();
        let mut streams = HashMap::with_capacity(tick.states.len());
        for (key, session, now) in &tick.states {
            if let Some((_, before)) = self
                .streams
                .get(key)
                .filter(|(before, _)| self.primed && before == session)
            {
                stream_changes(key, before, now, &mut events);
            }
            streams.insert(key.clone(), (session.clone(), *now));
        }
        self.streams = streams;
        let mut peers = HashMap::with_capacity(tick.details.len());
        for detail in &tick.details {
            let Some((session, rows)) = &detail.running else {
                continue;
            };
            let now = peer_map(rows);
            if let Some((_, before)) = self
                .peers
                .get(&detail.key)
                .filter(|(before, _)| before == session)
            {
                let scope = || Scope::Stream(detail.key.clone());
                let joined: Vec<&PeerRow> = rows
                    .iter()
                    .filter(|row| !before.contains_key(&row.key))
                    .collect();
                let dropped: Vec<Option<std::net::SocketAddrV4>> = before
                    .iter()
                    .filter(|(key, _)| !now.contains_key(key))
                    .map(|(_, address)| *address)
                    .collect();
                let mut push = |event: LogEvent, fields: Value| {
                    events.push(DiffEvent {
                        key: (*detail.key).clone(),
                        message: (event.kind(), scope(), stream_event(&detail.key, fields)),
                        event,
                    })
                };
                if joined.len() + dropped.len() > PEER_EVENT_LIMIT {
                    push(
                        LogEvent::PeersChanged {
                            joined: joined.len(),
                            dropped: dropped.len(),
                        },
                        json!({ "joined": joined.len(), "dropped": dropped.len() }),
                    );
                } else {
                    for row in joined {
                        push(
                            LogEvent::PeerJoined {
                                address: row.address,
                            },
                            json!({ "peer": row.json }),
                        );
                    }
                    for address in dropped {
                        push(
                            LogEvent::PeerDropped { address },
                            json!({ "address": address.map(|address| address.to_string()) }),
                        );
                    }
                }
            }
            peers.insert(detail.key.clone(), (session.clone(), now));
        }
        self.peers = peers;
        self.primed = true;
        events
    }
}

fn stream_changes(
    key: &StreamKey,
    before: &StreamState,
    now: &StreamState,
    events: &mut Vec<DiffEvent>,
) {
    let mut push = |event: LogEvent, fields: Value| {
        events.push(DiffEvent {
            key: key.clone(),
            message: (event.kind(), Scope::All, stream_event(key, fields)),
            event,
        })
    };
    if before.phase != now.phase {
        push(
            LogEvent::Phase {
                phase: now.phase,
                previous: before.phase,
            },
            json!({ "phase": now.phase.as_str(), "previous": before.phase.as_str() }),
        );
    }
    match (before.stalled, now.stalled) {
        (false, true) => push(
            LogEvent::Stalled {
                idle_ms: now.idle_ms,
            },
            json!({ "idle_ms": now.idle_ms }),
        ),
        // Only media flowing again is a recovery: a stalled stream that ends is not.
        (true, false) if now.phase == StartPhase::Playing => push(LogEvent::Recovered, json!({})),
        _ => {}
    }
    if now.upstream_reconnects > before.upstream_reconnects {
        let count = now.upstream_reconnects - before.upstream_reconnects;
        push(
            LogEvent::UpstreamReconnect {
                count,
                total: now.upstream_reconnects,
            },
            json!({ "count": count, "total": now.upstream_reconnects }),
        );
    }
}

#[cfg(test)]
pub(super) mod test_support {
    use super::*;

    /// The router with `/events` mounted, and a handle on the feed's internals.
    pub(in crate::http) fn mount_for_test(manager: Arc<StreamManager>) -> (Router, FeedProbe) {
        let feed = new_feed(manager);
        let app = Router::new().route("/events", get(events).with_state(feed.clone()));
        (app, FeedProbe(feed))
    }

    pub(in crate::http) struct FeedProbe(Arc<Feed>);

    impl FeedProbe {
        pub(in crate::http) fn ticks(&self) -> u64 {
            self.0.ticks.load(Ordering::Relaxed)
        }
        pub(in crate::http) fn ticker_running(&self) -> bool {
            self.0.ticker_running.load(Ordering::SeqCst)
        }
        pub(in crate::http) fn subscribers(&self) -> usize {
            self.0.subscriber_count()
        }
        pub(in crate::http) fn connections(&self) -> usize {
            self.0.connection_count()
        }
        pub(in crate::http) fn ensure_ticker(&self) {
            self.0.ensure_ticker();
        }
        /// Fill the cap with subscribers whose responses closed but whose forwarders have not
        /// removed their entries yet (a client that reconnects quickly), then report whether
        /// one more subscriber is admitted.
        pub(in crate::http) fn admits_over_lingering_entries(&self) -> bool {
            let slots: Vec<Slot> = (0..MAX_SUBSCRIBERS)
                .map(|_| self.0.register(Streams::from(Vec::new())).unwrap().0)
                .collect();
            assert_eq!(self.0.connection_count(), 0);
            let admitted = self.0.register(Streams::from(Vec::new())).is_some();
            drop(slots);
            admitted
        }
        /// Kill the running ticker the way a panic would: its guard clears `ticker_running`.
        pub(in crate::http) fn abort_ticker(&self) {
            if let Some(task) = self.0.ticker_task.lock().unwrap().take() {
                task.abort();
            }
        }
        /// Put a marker stream into the diff, as a subscriber's seed would.
        pub(in crate::http) fn mark_diff(&self) {
            let key: StreamKey = ("probe".into(), "marker".into());
            let state = state(StartPhase::Playing, false, 0);
            self.0
                .diff
                .lock()
                .unwrap()
                .streams
                .insert(key, (SessionRef::default(), state));
        }
        pub(in crate::http) fn diff_marked(&self) -> bool {
            let key: StreamKey = ("probe".into(), "marker".into());
            self.0.diff.lock().unwrap().streams.contains_key(&key)
        }
        /// A ticker body that panics: its guard must still clear `ticker_running`.
        pub(in crate::http) fn spawn_panicking_ticker(&self) -> tokio::task::JoinHandle<()> {
            self.0.ticker_running.store(true, Ordering::SeqCst);
            let feed = self.0.clone();
            tokio::spawn(async move {
                let _guard = TickerGuard(Some(feed));
                panic!("ticker panicked");
            })
        }
    }

    fn state(phase: StartPhase, stalled: bool, upstream_reconnects: u64) -> StreamState {
        StreamState {
            phase,
            stalled,
            idle_ms: stalled.then_some(6000),
            upstream_reconnects,
        }
    }

    /// Run the diff over three ticks of one named stream: session `a` stalled with one peer,
    /// then session `b` (a restart) playing with one peer under the same key, then `b` with
    /// no peer. Returns each tick's events.
    pub(in crate::http) fn diff_across_restart(
        a: &Arc<crate::session::StreamSession>,
        b: &Arc<crate::session::StreamSession>,
    ) -> Vec<Vec<(&'static str, Value)>> {
        let key: Arc<StreamKey> = Arc::new(("feed".into(), "chan".into()));
        let peer = |address: &str| PeerRow {
            key: 0,
            address: Some(address.parse().unwrap()),
            json: json!({ "address": address }),
        };
        let tick = |session: &Arc<crate::session::StreamSession>, stalled, peers| Tick {
            engine: Value::Null,
            streams: Vec::new(),
            states: vec![(
                (*key).clone(),
                SessionRef::of(session),
                state(StartPhase::Playing, stalled, 0),
            )],
            details: vec![Detail {
                key: key.clone(),
                status: None,
                running: Some((SessionRef::of(session), peers)),
            }],
        };
        let mut diff = Diff::default();
        [
            tick(a, true, vec![peer("192.0.2.7:8621")]),
            tick(b, false, vec![peer("192.0.2.9:8621")]),
            tick(b, false, Vec::new()),
        ]
        .iter()
        .map(|tick| {
            diff.update(tick)
                .into_iter()
                .map(|event| (event.message.0, event.message.2))
                .collect()
        })
        .collect()
    }

    /// Run the diff over three ticks of one named stream whose peer rows carry no address, as
    /// in private peer mode: peer 1, then peers 1 and 2, then peer 2. Returns each tick's
    /// logged events.
    pub(in crate::http) fn diff_redacted_peers(
        session: &Arc<crate::session::StreamSession>,
    ) -> Vec<Vec<LogEvent>> {
        let key: Arc<StreamKey> = Arc::new(("feed".into(), "chan".into()));
        let tick = |peers: &[u64]| Tick {
            engine: Value::Null,
            streams: Vec::new(),
            states: vec![(
                (*key).clone(),
                SessionRef::of(session),
                state(StartPhase::Playing, false, 0),
            )],
            details: vec![Detail {
                key: key.clone(),
                status: None,
                running: Some((
                    SessionRef::of(session),
                    peers
                        .iter()
                        .map(|&key| PeerRow {
                            key,
                            address: None,
                            json: json!({ "address": null }),
                        })
                        .collect(),
                )),
            }],
        };
        let mut diff = Diff::default();
        [tick(&[1]), tick(&[1, 2]), tick(&[2])]
            .iter()
            .map(|tick| {
                diff.update(tick)
                    .into_iter()
                    .map(|event| event.event)
                    .collect()
            })
            .collect()
    }

    /// Run the diff over a sequence of per-tick states of one stream; returns each tick's
    /// event kinds and payloads.
    pub(in crate::http) fn diff_kinds(
        ticks: &[(StartPhase, bool, u64)],
    ) -> Vec<Vec<(&'static str, Value)>> {
        let mut diff = Diff::default();
        let key: StreamKey = ("ace".into(), "chan".into());
        ticks
            .iter()
            .map(|&(phase, stalled, reconnects)| {
                let tick = Tick {
                    engine: Value::Null,
                    streams: Vec::new(),
                    states: vec![(
                        key.clone(),
                        SessionRef::default(),
                        state(phase, stalled, reconnects),
                    )],
                    details: Vec::new(),
                };
                diff.update(&tick)
                    .into_iter()
                    .map(|event| (event.message.0, event.message.2))
                    .collect()
            })
            .collect()
    }
}
