//! `GET /events`: the live event feed (#701), as Server-Sent Events.
//!
//! A subscriber first gets a `hello` message and an immediate `snapshot`, then one `snapshot`
//! (engine totals and the stream list) every [`SNAPSHOT_INTERVAL`], a `stream` message (its
//! `/status` and `/peers` bodies) per tick for each stream it named in `?streams=`, and the
//! discrete events in between. Every message has an `id:` from one engine-wide counter, so ids
//! increase but are not contiguous for any one subscriber. There is no replay: a reconnect
//! starts again from a fresh `hello` and `snapshot`.
//!
//! Cost model:
//! - With no subscriber there is no ticker task and every emit site returns after one atomic
//!   load ([`EventBus::publish`](crate::events::EventBus::publish)).
//! - With subscribers, one ticker builds each tick once, for every subscriber: the snapshot,
//!   plus the detail of the union of the streams they asked for, each serialized once.
//! - Phase, stall, recovery and upstream-reconnect events are found by comparing each tick
//!   with the previous one, and peer joins and drops by comparing the peer lists of the
//!   streams subscribers asked for, so nothing on the media or peer-wire path changes. A
//!   change that is undone within one tick (a peer that connects and drops within a second)
//!   is not reported.
//! - Each subscriber has a forwarder task that copies its messages from the shared ring into a
//!   bounded queue of [`SUBSCRIBER_QUEUE`] frames. When the queue is full the forwarder queues a
//!   final `lagged` frame, releases the subscriber's slot and stops, so a client that stops
//!   reading holds at most that queue and never the engine.

use super::streams::{
    native_stream_id, output_stalled, outputs_json, peer_json, session_phase, status_body,
    stream_list_entry,
};
use crate::events::{FeedMessage, Scope, StreamKey};
use crate::hex_id::native_public_stream_id;
use crate::manager::StreamManager;
use crate::start_status::StartPhase;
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
use tokio::sync::{broadcast, mpsc, watch};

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
/// Frames queued for one subscriber that has not read them yet; a fuller queue drops it.
pub const SUBSCRIBER_QUEUE: usize = 64;

type Streams = Arc<[Arc<StreamKey>]>;

struct Feed {
    manager: Arc<StreamManager>,
    subscribers: Mutex<Registry>,
    ticker_running: AtomicBool,
    /// Ticks built by the ticker, for the zero-subscriber test.
    #[cfg(test)]
    ticks: std::sync::atomic::AtomicU64,
}

#[derive(Default)]
struct Registry {
    next_id: u64,
    entries: Vec<(u64, Streams)>,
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
    fn register(self: &Arc<Self>, streams: Streams) -> Option<Slot> {
        let mut registry = self.subscribers.lock().unwrap_or_else(|e| e.into_inner());
        if registry.entries.len() >= MAX_SUBSCRIBERS {
            return None;
        }
        let id = registry.next_id;
        registry.next_id += 1;
        registry.entries.push((id, streams));
        Some(Slot {
            feed: self.clone(),
            id,
        })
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
    fn subscriber_count(&self) -> usize {
        self.subscribers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entries
            .len()
    }

    fn ensure_ticker(self: &Arc<Self>) {
        if !self.ticker_running.swap(true, Ordering::SeqCst) {
            tokio::spawn(run_ticker(self.clone()));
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
        #[cfg(test)]
        ticks: Default::default(),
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
        if network.is_empty() || id.is_empty() || id.len() > 512 {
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
    let Some(slot) = feed.register(streams.clone()) else {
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
    // Subscribe before building the first snapshot, so no event falls between the two.
    let rx = bus.subscribe();
    let (tx, out) = mpsc::channel(SUBSCRIBER_QUEUE);
    let hello = json!({
        "interval_ms": SNAPSHOT_INTERVAL.as_millis() as u64,
        "heartbeat_ms": HEARTBEAT_INTERVAL.as_millis() as u64,
        "max_streams": MAX_STREAMS,
        "streams": streams.iter().map(|key| stream_ref(key)).collect::<Vec<_>>(),
    });
    // The queue is empty: the greeting and one snapshot (at most 2 + MAX_STREAMS frames) fit.
    let _ = tx.try_send(frame(bus.next_seq(), "hello", &hello.to_string()));
    let tick = build_tick(&feed.manager, &streams).await;
    for (kind, _, data) in tick.snapshot_messages() {
        let _ = tx.try_send(frame(bus.next_seq(), kind, &data.to_string()));
    }
    feed.ensure_ticker();
    tokio::spawn(forward(rx, tx, streams, slot, bus.closed()));
    let body = futures::stream::unfold(out, |mut out| async move {
        out.recv()
            .await
            .map(|event| (Ok::<_, Infallible>(event), out))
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

/// Copy this subscriber's messages from the ring into its queue until the client leaves, the
/// engine shuts down, or the client falls behind. Never waits on the client.
async fn forward(
    mut rx: broadcast::Receiver<FeedMessage>,
    tx: mpsc::Sender<Event>,
    streams: Streams,
    slot: Slot,
    mut closed: watch::Receiver<bool>,
) {
    let lagged = |tx: &mpsc::Sender<Event>, slot: &Slot| {
        let data = json!({ "reason": "slow_consumer" }).to_string();
        let seq = slot.feed.manager.events().next_seq();
        let _ = tx.try_send(frame(seq, "lagged", &data));
    };
    loop {
        let message = tokio::select! {
            biased;
            _ = closed.wait_for(|closed| *closed) => return,
            () = tx.closed() => return,
            message = rx.recv() => message,
        };
        match message {
            Ok(message) => {
                if let Scope::Stream(key) = &message.scope {
                    if !streams.contains(key) {
                        continue;
                    }
                }
                // Keep the last free frame for the `lagged` notice.
                if tx.capacity() <= 1 {
                    lagged(&tx, &slot);
                    return;
                }
                if tx
                    .try_send(frame(message.seq, message.kind, &message.data))
                    .is_err()
                {
                    return;
                }
            }
            Err(RecvError::Lagged(_)) => {
                lagged(&tx, &slot);
                return;
            }
            Err(RecvError::Closed) => return,
        }
    }
}

/// Publish one tick per [`SNAPSHOT_INTERVAL`] while anyone subscribes; exit when nobody does.
async fn run_ticker(feed: Arc<Feed>) {
    let bus = feed.manager.events();
    let mut closed = bus.closed();
    let mut interval = tokio::time::interval_at(
        tokio::time::Instant::now() + SNAPSHOT_INTERVAL,
        SNAPSHOT_INTERVAL,
    );
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut diff = Diff::default();
    loop {
        tokio::select! {
            biased;
            _ = closed.wait_for(|closed| *closed) => break,
            _ = interval.tick() => {}
        }
        if !bus.has_subscribers() {
            feed.ticker_running.store(false, Ordering::SeqCst);
            // A subscriber that arrived meanwhile either found the flag set (and relies on
            // this ticker) or cleared (and started its own): continue only in the first case.
            if !bus.has_subscribers() || feed.ticker_running.swap(true, Ordering::SeqCst) {
                return;
            }
        }
        let wanted = feed.wanted();
        let tick = build_tick(&feed.manager, &wanted).await;
        #[cfg(test)]
        feed.ticks.fetch_add(1, Ordering::Relaxed);
        for (kind, scope, data) in diff.update(&tick) {
            bus.publish(kind, scope, || data);
        }
        for (kind, scope, data) in tick.snapshot_messages() {
            bus.publish(kind, scope, || data);
        }
    }
    feed.ticker_running.store(false, Ordering::SeqCst);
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
    address: Option<String>,
    json: Value,
}

struct Detail {
    key: Arc<StreamKey>,
    status: Option<Value>,
    /// `None` when no session is running.
    peers: Option<Vec<PeerRow>>,
}

/// Everything one tick publishes, built once for every subscriber.
struct Tick {
    engine: Value,
    streams: Vec<Value>,
    states: Vec<(StreamKey, StreamState)>,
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
                .peers
                .iter()
                .flatten()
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
        let status = status_body(manager, network, id).await;
        let peers = manager.get(network, id).await.map(|session| {
            session
                .peers()
                .iter()
                .map(|row| PeerRow {
                    key: row.peer.key,
                    address: row.peer.addr.map(|addr| addr.to_string()),
                    json: peer_json(row),
                })
                .collect()
        });
        details.push(Detail {
            key: key.clone(),
            status,
            peers,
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
    streams: HashMap<StreamKey, StreamState>,
    /// Connected peers (key to address) of each named stream with a running session.
    peers: HashMap<Arc<StreamKey>, HashMap<u64, Option<String>>>,
}

impl Diff {
    /// Events for what changed since the previous tick. The first tick only records state:
    /// a stream or peer seen for the first time is part of the snapshot, not an event.
    fn update(&mut self, tick: &Tick) -> Vec<(&'static str, Scope, Value)> {
        let mut events = Vec::new();
        let mut streams = HashMap::with_capacity(tick.states.len());
        for (key, now) in &tick.states {
            if let Some(before) = self.streams.get(key).filter(|_| self.primed) {
                stream_changes(key, before, now, &mut events);
            }
            streams.insert(key.clone(), *now);
        }
        self.streams = streams;
        let mut peers = HashMap::with_capacity(tick.details.len());
        for detail in &tick.details {
            let Some(rows) = &detail.peers else {
                continue;
            };
            let now: HashMap<u64, Option<String>> = rows
                .iter()
                .map(|row| (row.key, row.address.clone()))
                .collect();
            if let Some(before) = self.peers.get(&detail.key) {
                for row in rows.iter().filter(|row| !before.contains_key(&row.key)) {
                    events.push((
                        "peer_joined",
                        Scope::Stream(detail.key.clone()),
                        stream_event(&detail.key, json!({ "peer": row.json })),
                    ));
                }
                for (_, address) in before.iter().filter(|(key, _)| !now.contains_key(key)) {
                    events.push((
                        "peer_dropped",
                        Scope::Stream(detail.key.clone()),
                        stream_event(&detail.key, json!({ "address": address })),
                    ));
                }
            }
            peers.insert(detail.key.clone(), now);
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
    events: &mut Vec<(&'static str, Scope, Value)>,
) {
    if before.phase != now.phase {
        events.push((
            "stream_phase",
            Scope::All,
            stream_event(
                key,
                json!({ "phase": now.phase.as_str(), "previous": before.phase.as_str() }),
            ),
        ));
    }
    match (before.stalled, now.stalled) {
        (false, true) => events.push((
            "stream_stalled",
            Scope::All,
            stream_event(key, json!({ "idle_ms": now.idle_ms })),
        )),
        (true, false) => events.push(("stream_recovered", Scope::All, stream_ref(key))),
        _ => {}
    }
    if now.upstream_reconnects > before.upstream_reconnects {
        events.push((
            "upstream_reconnect",
            Scope::All,
            stream_event(
                key,
                json!({
                    "count": now.upstream_reconnects - before.upstream_reconnects,
                    "total": now.upstream_reconnects,
                }),
            ),
        ));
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
    }

    fn state(phase: StartPhase, stalled: bool, upstream_reconnects: u64) -> StreamState {
        StreamState {
            phase,
            stalled,
            idle_ms: stalled.then_some(6000),
            upstream_reconnects,
        }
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
                    states: vec![(key.clone(), state(phase, stalled, reconnects))],
                    details: Vec::new(),
                };
                diff.update(&tick)
                    .into_iter()
                    .map(|(kind, _, data)| (kind, data))
                    .collect()
            })
            .collect()
    }
}
