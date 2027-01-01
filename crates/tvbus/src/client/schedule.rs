//! Chooses peers, requests blocks and puts them in order.

mod view;

use super::{register, Block, OpenError, Registration, Sockets, StreamError};
use crate::address::Address;
use crate::broker::{self, Verb};
use crate::datagram::{kcp::Kcp, Host, MAX_MESSAGE};
use crate::peer::{Event, Opening, Request, Session, Window, TCP_MESSAGE};
use crate::shared::{Shared, Traffic};
use crate::wire::{self, Datagrams, Identity, PeerRecord, RESERVED_BLOCKS};
use crate::{Listener, PeerStream, Transport};
use bytes::Bytes;
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::net::SocketAddrV4;
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::sync::Arc;
use std::time::Duration;
use stream_core::PeerSource;
use tokio::sync::{mpsc, watch, OnceCell};
use tokio::task::JoinSet;
use tokio::time::{interval, timeout, Instant};

/// Peers to connect to, and the most to keep. Those that connected to us are extra.
const TARGET_PEERS: usize = 8;
const MAX_PEERS: usize = 12;
/// Most candidates never answer, so try many at once.
const MAX_DIALS: usize = 16;
const MAX_CANDIDATES: usize = 256;
/// Enough for four attempts over UDP, some of which may only open the way through a NAT.
const DIAL_TIMEOUT: Duration = Duration::from_secs(6);
/// Connections to accept from one address, which may be shared behind a NAT.
const MAX_INBOUND_PER_IP: usize = 4;
/// Extra callers to hold just long enough to send them elsewhere.
const MAX_TURNED_AWAY: usize = 8;
/// A cache node that closed was seen to accept again after this long.
const RECONNECT_DELAY: Duration = Duration::from_secs(15);
const RETRY_DELAY: Duration = Duration::from_secs(30);
const MAX_RETRY_SHIFT: u32 = 4;
/// How often to ask the broker for more peers, without and with a working one.
const REGISTER_INTERVAL: Duration = Duration::from_secs(20);
const REFRESH_INTERVAL: Duration = Duration::from_secs(300);
/// How often players report to the broker.
const STATUS_INTERVAL: Duration = Duration::from_secs(60);
const RATE_INTERVAL: Duration = Duration::from_secs(1);
/// How long to wait for goodbyes over UDP to arrive.
const SETTLE_TIMEOUT: Duration = Duration::from_millis(500);

/// Assumed until the channel reports its interval.
const DEFAULT_BLOCK_MS: u32 = 500;
/// Blocks requested or held beyond the next one to output.
const LOOKAHEAD: u32 = 16;
const MAX_HELD_BYTES: usize = 32 * 1024 * 1024;
const REQUESTS_PER_PEER: usize = 4;
/// The slowest block of a ten-minute live run took 1.14 s.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(3);
/// Assumed for a peer that has not sent a block yet.
const DEFAULT_PACE: Duration = Duration::from_millis(500);
/// How long to prefer other peers for a block this one failed to supply.
const DENIED_FOR: Duration = Duration::from_secs(1);
const MAX_TIMEOUTS: u32 = 4;
/// How long to try for a missing block before jumping over it.
const SKIP_AFTER: Duration = Duration::from_secs(8);
const GIVE_UP: Duration = Duration::from_secs(60);
/// How far behind our idea of the window others may be, in blocks.
const MAX_WINDOW_LAG: u64 = 20;
const TICK: Duration = Duration::from_millis(250);

const MPEG_TS: u32 = 11;

/// Session keys from here up belong to peers that connected to us.
const INBOUND: u64 = 1 << 32;

/// A known peer. Its index is the key of its session; a session's last event is always
/// `Closed`, and only that clears `active`, so keys never refer to an old session.
struct Candidate {
    record: PeerRecord,
    source: PeerSource,
    active: bool,
    failures: u32,
    not_before: Instant,
}

struct Peer {
    requests: mpsc::Sender<Request>,
    /// Who it is, once the handshake is complete.
    record: Option<PeerRecord>,
    /// Where an inbound connection came from.
    from: Option<SocketAddrV4>,
    /// How long a block takes to arrive: a moving average.
    pace: Duration,
    window: Window,
    denied: Vec<(u32, Instant)>,
    timeouts: u32,
    report: view::Report,
}

/// A connected transport.
struct Link {
    stream: Box<dyn PeerStream>,
    room: usize,
    seen_as: Option<SocketAddrV4>,
}

impl Link {
    fn tcp(stream: Box<dyn PeerStream>) -> Self {
        Self {
            stream,
            room: TCP_MESSAGE,
            seen_as: None,
        }
    }

    fn datagram(stream: Box<dyn PeerStream>, peer: SocketAddrV4) -> Self {
        Self {
            stream,
            room: MAX_MESSAGE,
            seen_as: Some(peer),
        }
    }
}

pub(super) struct Scheduler {
    behind: Duration,
    address: Address,
    transport: Arc<dyn Transport>,
    shared: Arc<Shared>,
    sockets: Sockets,
    /// Opened when a peer first needs it, which is rare.
    kcp: Arc<OnceCell<Option<Host>>>,
    /// Connections that peers opened over TCP.
    callers: mpsc::Receiver<(Box<dyn PeerStream>, SocketAddrV4)>,
    /// Gives connections to `callers`.
    called: mpsc::Sender<(Box<dyn PeerStream>, SocketAddrV4)>,
    listening: JoinSet<()>,
    /// Connections to accept at the moment.
    max_inbound: usize,
    called_over_tcp: bool,
    next_inbound: u64,
    /// Sessions so far.
    sessions_begun: u64,
    output: mpsc::Sender<Block>,
    events: mpsc::Sender<(u64, Event)>,
    incoming: mpsc::Receiver<(u64, Event)>,
    sessions: JoinSet<()>,
    registering: JoinSet<Result<Registration, OpenError>>,
    registered_at: Instant,
    reporting: JoinSet<()>,
    reported_at: Instant,
    /// When the rates were last measured, and the totals then.
    measured: (Instant, u64, u64),

    candidates: Vec<Candidate>,
    peers: HashMap<u64, Peer>,
    block_ms: Option<u32>,
    /// The channel's window start at some time. It advances with the clock.
    window_at: Option<(u32, Instant)>,
    /// The next block to output, once a start has been chosen.
    next: Option<u32>,
    next_since: Instant,
    /// The block after the last one handed over.
    delivered: Option<u32>,
    /// The last live head, as `edges` estimates it.
    head: Option<u32>,
    published_at: Instant,
    held: BTreeMap<u32, Bytes>,
    held_bytes: usize,
    assigned: HashMap<u32, (u64, Instant)>,
    discontinuity: bool,
    received_any: bool,
    accepted_any: bool,
    progress_at: Instant,
}

impl Scheduler {
    pub fn new(
        registration: Registration,
        transport: Arc<dyn Transport>,
        shared: Arc<Shared>,
        sockets: Sockets,
        output: mpsc::Sender<Block>,
        behind: Duration,
    ) -> Self {
        let now = Instant::now();
        let (called, callers) = mpsc::channel(4);
        let (events, incoming) = mpsc::channel(64);
        let mut scheduler = Self {
            behind,
            address: registration.address,
            transport,
            shared,
            sockets,
            kcp: Arc::default(),
            callers,
            called,
            listening: JoinSet::new(),
            max_inbound: 0,
            called_over_tcp: false,
            next_inbound: INBOUND,
            sessions_begun: 0,
            output,
            events,
            incoming,
            sessions: JoinSet::new(),
            registering: JoinSet::new(),
            registered_at: now,
            reporting: JoinSet::new(),
            reported_at: now,
            measured: (now, 0, 0),
            candidates: Vec::new(),
            peers: HashMap::new(),
            block_ms: None,
            window_at: None,
            next: None,
            next_since: now,
            delivered: None,
            head: None,
            published_at: now,
            held: BTreeMap::new(),
            held_bytes: 0,
            assigned: HashMap::new(),
            discontinuity: false,
            received_any: false,
            accepted_any: false,
            progress_at: now,
        };
        scheduler.set_block_ms(registration.block_ms);
        scheduler.add_candidates(registration.peers, PeerSource::Discovery);
        scheduler
    }

    pub async fn run(mut self) -> StreamError {
        let ended = self.drive().await;
        // Closing the request channels makes each session say goodbye and finish. Keep
        // draining events meanwhile, so that none blocks on a full channel.
        self.publish_end();
        self.registering.abort_all();
        self.reporting.abort_all();
        self.listening.abort_all();
        self.sockets.inbound.close();
        self.report(Verb::Leave);
        let _ = timeout(Duration::from_secs(2), async {
            loop {
                tokio::select! {
                    done = self.sessions.join_next() => if done.is_none() { break },
                    _ = self.incoming.recv() => {}
                }
            }
            if let Some(host) = &self.sockets.enet {
                let _ = timeout(SETTLE_TIMEOUT, host.settle()).await;
            }
            while self.reporting.join_next().await.is_some() {}
        })
        .await;
        ended
    }

    /// Tell the broker something, without waiting for or caring about its answer.
    fn report(&mut self, verb: Verb) {
        let (me, direct) = self.shared.identity();
        let request = broker::request(&self.address, &me, direct, &verb);
        let transport = self.transport.clone();
        self.reporting.spawn(async move {
            let _ = transport.post(request).await;
        });
    }

    async fn drive(&mut self) -> StreamError {
        let output = self.output.clone();
        let upload = self.shared.upload.as_ref();
        let mut limit = upload.map(|upload| upload.max_inbound.clone());
        let mut tick = interval(TICK);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            if let Some(ended) = self.maintain(Instant::now()) {
                return ended;
            }
            let ready = self.next.is_some_and(|next| self.held.contains_key(&next));
            tokio::select! {
                permit = output.reserve(), if ready => {
                    let Ok(permit) = permit else { return StreamError::Closed };
                    if let Some(media) = self.take_next(Instant::now()) {
                        let discontinuity = std::mem::take(&mut self.discontinuity);
                        permit.send(Block { media, discontinuity });
                    }
                }
                () = output.closed() => return StreamError::Closed,
                Some((key, event)) = self.incoming.recv() => {
                    if let Some(ended) = self.handle(key, event) {
                        return ended;
                    }
                }
                Some((stream, from)) = self.callers.recv() => {
                    self.called_over_tcp = true;
                    self.answer(Link::tcp(stream), from);
                }
                Some((connection, from)) = self.sockets.inbound.recv() => {
                    self.answer(Link::datagram(Box::new(connection), from), from);
                }
                Some(_) = self.reporting.join_next() => {}
                Some(_) = self.sessions.join_next() => {}
                Some(result) = self.registering.join_next() => match result {
                    Ok(Ok(registration)) => {
                        self.address = registration.address;
                        self.set_block_ms(registration.block_ms);
                        self.add_candidates(registration.peers, PeerSource::Discovery);
                    }
                    Ok(Err(OpenError::Offline)) if self.accepted() == 0 && self.held.is_empty() => {
                        return StreamError::Offline;
                    }
                    // Try again after the interval.
                    _ => {}
                },
                Some(()) = changed(&mut limit) => {}
                _ = tick.tick() => {}
            }
        }
    }

    fn set_block_ms(&mut self, block_ms: Option<u32>) {
        if let Some(ms) = block_ms.filter(|ms| *ms > 0) {
            self.block_ms = Some(ms);
            self.shared.counters.block_ms.store(ms, Relaxed);
        }
    }

    fn accepted(&self) -> usize {
        let accepted = |peer: &&Peer| peer.record.is_some();
        self.peers.values().filter(accepted).count()
    }

    /// Peers that we connected to, before and after they accepted.
    fn outbound(&self) -> (usize, usize) {
        let ours = self.peers.values().filter(|peer| peer.from.is_none());
        let accepted = ours.clone().filter(|peer| peer.record.is_some()).count();
        (ours.count() - accepted, accepted)
    }

    fn add_candidates(&mut self, records: Vec<PeerRecord>, source: PeerSource) {
        let me = self.shared.me();
        let udp = self.sockets.enet.is_some();
        for record in records {
            let usable = record.reachable() && (udp || record.accepts_tcp());
            // A peer at our own address could only be reached at its private one.
            let ours = record.id == me.peer_id
                || (wire::usable(me.external) && record.external.ip() == me.external.ip());
            if !usable || ours {
                continue;
            }
            let fresh = Candidate {
                record,
                source,
                active: false,
                failures: 0,
                not_before: Instant::now(),
            };
            let same = |known: &Candidate| known.record.external == record.external;
            if let Some(known) = self.candidates.iter_mut().find(|known| same(known)) {
                // A restarted peer may listen with another internal port.
                if !known.active && known.record != record {
                    *known = fresh;
                }
            } else if self.candidates.len() < MAX_CANDIDATES {
                self.candidates.push(fresh);
            } else if let Some(dead) = self
                .candidates
                .iter_mut()
                .find(|known| !known.active && known.failures > 1)
            {
                *dead = fresh;
            }
        }
    }

    fn handle(&mut self, key: u64, event: Event) -> Option<StreamError> {
        let now = Instant::now();
        match event {
            Event::Closed => {
                self.forget_peer(key);
                if key >= INBOUND {
                    return None;
                }
                let candidate = &mut self.candidates[key as usize];
                candidate.active = false;
                candidate.not_before = now
                    + if candidate.failures == 0 {
                        RECONNECT_DELAY
                    } else {
                        RETRY_DELAY * (1 << (candidate.failures - 1).min(MAX_RETRY_SHIFT))
                    };
                // Counts as a failure unless the next attempt is accepted.
                candidate.failures = candidate.failures.saturating_add(1);
                return None;
            }
            Event::Peers(mut records) => {
                // Whoever lists a peer is connected to it, so it can announce us there.
                let candidate = usize::try_from(key)
                    .ok()
                    .and_then(|key| self.candidates.get(key));
                let peer = self.peers.get(&key).and_then(|peer| peer.record);
                let relay = peer.or(candidate.map(|known| known.record));
                for record in &mut records {
                    record.relay = relay.map(|relay| relay.external).or(record.relay);
                }
                self.add_candidates(records, PeerSource::Pex);
                return None;
            }
            _ => {}
        }
        // Events of a peer that was already given up are stale.
        if !self.peers.contains_key(&key) {
            return None;
        }
        if let Event::Accepted(record) = &event {
            // Before `admit`, which may replace another connection to the same peer.
            let alone = self.accepted_any && self.accepted() == 0;
            if !self.admit(key, record.id) {
                self.forget_peer(key);
                return None;
            }
            if alone {
                self.shared.counters.reconnects.fetch_add(1, Relaxed);
            }
        }
        let peer = self.peers.get_mut(&key)?;
        match event {
            Event::Accepted(record) => {
                let outbound = peer.from.is_none();
                peer.record = Some(record);
                peer.report.accepted(now);
                self.shared.add_peer(key, record);
                self.accepted_any = true;
                if outbound {
                    self.candidates[key as usize].failures = 0;
                }
                self.note_change(&self.peers[&key], true);
            }
            Event::Header {
                media_type,
                block_ms,
                body,
            } => {
                if media_type != MPEG_TS {
                    // Whoever connected to us must not be able to end playback.
                    if !self.received_any && peer.from.is_none() {
                        return Some(StreamError::UnsupportedMedia);
                    }
                    self.forget_peer(key);
                    return None;
                }
                if let Some(body) = body {
                    self.shared.set_header(&body);
                }
                if self.block_ms.is_none() {
                    self.set_block_ms(Some(block_ms));
                }
            }
            Event::Map(window) => peer.window = window,
            Event::Unavailable { id } => {
                peer.denied.push((id, now + DENIED_FOR));
                self.unassign(id, key);
            }
            Event::Block { id, media } => {
                peer.timeouts = 0;
                let asked = self.assigned.remove(&id).filter(|(by, _)| *by == key);
                let after = asked.map(|(_, asked)| now - asked);
                if let Some(after) = after {
                    peer.pace = (peer.pace * 3 + after) / 4;
                }
                peer.report.received(media.len(), after);
                let keyframe = peer.window.get(id).is_some_and(|(_, keyframe)| keyframe);
                self.shared.keep(id, media.clone(), keyframe);
                self.received_any = true;
                self.progress_at = now;
                let useful = self
                    .next
                    .is_some_and(|next| id.checked_sub(next).is_some_and(|gap| gap < LOOKAHEAD));
                if useful && !self.held.contains_key(&id) {
                    let downloaded = &self.shared.counters.downloaded;
                    downloaded.fetch_add(media.len() as u64, Relaxed);
                    self.held_bytes += media.len();
                    self.held.insert(id, media);
                }
            }
            Event::Closed | Event::Peers(_) => {}
        }
        None
    }

    /// Whether to keep a connection that has just been accepted.
    ///
    /// Two peers may connect to each other at once. Both then have to keep the same
    /// connection: the one that the peer with the lower id opened. If that is the new one, it
    /// replaces the other even when there are enough peers, or both could end.
    fn admit(&mut self, key: u64, id: [u8; 8]) -> bool {
        let same = |peer: &Peer| peer.record.is_some_and(|record| record.id == id);
        let other = self.peers.iter().find(|(_, peer)| same(peer));
        let Some((&other, _)) = other else {
            return key >= INBOUND || self.outbound().1 < MAX_PEERS;
        };
        let ours = |key: u64| key < INBOUND;
        if ours(key) == ours(other) || ours(key) != (self.shared.me().peer_id < id) {
            return false;
        }
        self.forget_peer(other);
        true
    }

    fn unassign(&mut self, id: u32, key: u64) {
        if self
            .assigned
            .get(&id)
            .is_some_and(|(owner, _)| *owner == key)
        {
            self.assigned.remove(&id);
        }
    }

    /// Dropping the request channel ends the session, which then reports `Closed`.
    fn forget_peer(&mut self, key: u64) {
        if let Some(peer) = self.peers.remove(&key).filter(|peer| peer.record.is_some()) {
            self.note_change(&peer, false);
        }
        self.shared.remove_peer(key);
        self.assigned.retain(|_, (owner, _)| *owner != key);
    }

    fn maintain(&mut self, now: Instant) -> Option<StreamError> {
        self.follow_policy();
        self.expire_requests(now);
        self.connect(now);
        self.position(now);
        // Peers need our map before a request, and it needs the window.
        self.advance_window(now);
        self.request(now);
        self.introduce(now);
        self.measure(now);
        let counters = &self.shared.counters;
        counters.peers.store(self.accepted() as u32, Relaxed);
        counters
            .buffered_blocks
            .store(self.held.len() as u32, Relaxed);
        self.publish(now);
        // A slow reader is not a stalled channel.
        if self.next.is_some_and(|next| self.held.contains_key(&next)) {
            self.progress_at = now;
        }
        (now - self.progress_at >= GIVE_UP).then_some(if self.accepted_any {
            StreamError::Stalled
        } else {
            StreamError::NoPeers
        })
    }

    /// The most connections to accept, as the caller wants it right now.
    fn inbound_limit(&self) -> usize {
        match (&self.sockets.enet, &self.shared.upload) {
            (Some(_), Some(upload)) if self.transport.is_direct() => *upload.max_inbound.borrow(),
            _ => 0,
        }
    }

    /// Apply changes that the caller made to the transport and the inbound limit.
    fn follow_policy(&mut self) {
        if self.sockets.enet.is_some() && !self.transport.is_direct() {
            let kcp = std::mem::take(&mut self.kcp);
            let kcp = kcp.get().cloned().flatten();
            for host in [self.sockets.enet.take(), kcp].into_iter().flatten() {
                host.stop();
            }
        }
        let limit = self.inbound_limit();
        if limit == self.max_inbound {
            return;
        }
        self.max_inbound = limit;
        if let Some(enet) = &self.sockets.enet {
            enet.set_max_inbound(limit);
        }
        if limit == 0 {
            self.listening = JoinSet::new();
        } else if self.listening.is_empty() {
            let (transport, called) = (self.transport.clone(), self.called.clone());
            let port = self.sockets.port;
            self.listening.spawn(async move {
                // Without a listener, peers can still connect over UDP.
                if let Ok(listener) = transport.listen(port).await {
                    listen(listener, called).await;
                }
            });
        }
        let inbound = self.peers.iter().filter(|(_, peer)| peer.from.is_some());
        let mut inbound: Vec<u64> = inbound.map(|(key, _)| *key).collect();
        inbound.sort_unstable();
        for key in inbound.into_iter().skip(limit) {
            self.forget_peer(key);
        }
    }

    /// Work out the window that our own map covers. It has to follow the clock: other viewers
    /// may take theirs from ours, so copying what they show would let it stand still.
    fn advance_window(&mut self, now: Instant) {
        let mut shown: Vec<_> = self.windows().map(|w| (w.start, w.blocks.len())).collect();
        if shown.is_empty() {
            return;
        }
        // The middle one, so that a single peer cannot move it.
        let middle = shown.len() / 2;
        let (_, &mut (start, len), _) = shown.select_nth_unstable(middle);
        let block_ms = self.block_ms.unwrap_or(DEFAULT_BLOCK_MS);
        let expected = self.window_at.map(|(from, at)| {
            let passed = (now - at).as_millis() / u128::from(block_ms);
            u64::from(from) + passed as u64
        });
        let start = match expected {
            // Further back than others lag, so the channel has paused or its clock has wrapped.
            Some(expected)
                if (start.into()..u64::from(start) + MAX_WINDOW_LAG).contains(&expected) =>
            {
                expected as u32
            }
            _ => {
                self.window_at = Some((start, now));
                start
            }
        };
        self.shared.set_window(start, len);
    }

    fn expire_requests(&mut self, now: Instant) {
        let peers = &mut self.peers;
        self.assigned.retain(|id, (key, asked)| {
            let live = now - *asked < REQUEST_TIMEOUT;
            if !live {
                if let Some(peer) = peers.get_mut(key) {
                    peer.timeouts += 1;
                    peer.denied.push((*id, now + DENIED_FOR));
                }
            }
            live
        });
        let failed: Vec<_> = peers
            .iter_mut()
            .filter_map(|(key, peer)| {
                peer.denied.retain(|(_, until)| *until > now);
                (peer.timeouts >= MAX_TIMEOUTS).then_some(*key)
            })
            .collect();
        failed.into_iter().for_each(|key| self.forget_peer(key));
    }

    /// Keep our own description current, and tell the broker about it.
    fn introduce(&mut self, now: Instant) {
        let mut due = now - self.reported_at >= STATUS_INTERVAL;
        if let Some(external) = self.sockets.enet.as_ref().and_then(Host::external) {
            // Without room for callers there is no point in being reachable.
            let mut link_type = if external.symmetric || self.max_inbound == 0 {
                wire::LINK_SYMMETRIC_NAT
            } else {
                wire::LINK_NAT
            };
            if self.called_over_tcp {
                link_type |= wire::LINK_TCP;
            }
            let me = self.shared.me();
            if (me.external, me.link_type) != (external.address, link_type) {
                self.shared.set_reachability(external.address, link_type);
                due = true;
            }
        }
        if due && self.reporting.is_empty() {
            self.reported_at = now;
            self.report(Verb::Status {
                peers: self.accepted(),
                uptime_secs: self.shared.began.elapsed().as_secs(),
                totals: self.shared.counters.totals(),
            });
        }
    }

    fn measure(&mut self, now: Instant) {
        let (since, downloaded, uploaded) = self.measured;
        let elapsed = (now - since).as_millis() as u64;
        if elapsed < RATE_INTERVAL.as_millis() as u64 {
            return;
        }
        let counters = &self.shared.counters;
        let totals = counters.totals();
        self.measured = (now, totals.downloaded, totals.uploaded);
        let store = |bytes: u64, rate: &AtomicU32, peak: &AtomicU32| {
            let per_second = u32::try_from(bytes * 1000 / elapsed).unwrap_or(u32::MAX);
            rate.store(per_second, Relaxed);
            peak.fetch_max(per_second, Relaxed);
        };
        let (down, up) = (totals.downloaded - downloaded, totals.uploaded - uploaded);
        store(down, &counters.download_rate, &counters.peak_download_rate);
        store(up, &counters.upload_rate, &counters.peak_upload_rate);
        let accepted = self.peers.values_mut().filter(|peer| peer.record.is_some());
        accepted.for_each(|peer| peer.report.measure(now));
    }

    fn connect(&mut self, now: Instant) {
        let (mut dialling, accepted) = self.outbound();
        if accepted >= TARGET_PEERS {
            return;
        }
        // Peers that connected to us need no second connection.
        let records = self.peers.values().filter_map(|peer| peer.record);
        let connected: Vec<_> = records.map(|record| record.id).collect();
        while dialling < MAX_DIALS {
            let next = self
                .candidates
                .iter_mut()
                .enumerate()
                .filter(|(_, candidate)| !candidate.active && candidate.not_before <= now)
                .filter(|(_, candidate)| !connected.contains(&candidate.record.id))
                .min_by_key(|(_, candidate)| candidate.failures);
            let Some((index, candidate)) = next else {
                break;
            };
            candidate.active = true;
            let record = candidate.record;
            dialling += 1;
            self.call(index as u64, record);
        }
        let wait = if accepted == 0 {
            REGISTER_INTERVAL
        } else {
            REFRESH_INTERVAL
        };
        if self.registering.is_empty() && now - self.registered_at >= wait {
            self.registered_at = now;
            let (address, shared) = (self.address.clone(), self.shared.clone());
            let transport = self.transport.clone();
            self.registering
                .spawn(async move { register(address, &*transport, &shared).await });
        }
    }

    /// Connect to a peer over every transport it has; the first to answer is used.
    fn call(&mut self, key: u64, remote: PeerRecord) {
        let session = self.session(key, Opening::Call(remote), None);
        let (transport, events) = (self.transport.clone(), self.events.clone());
        let (enet, kcp) = (self.sockets.enet.clone(), self.kcp.clone());
        let shared = self.shared.clone();
        self.sessions.spawn(async move {
            let (_, before) = shared.identity();
            let dialled = timeout(DIAL_TIMEOUT, dial(remote, &*transport, enet, &kcp)).await;
            if let Ok(Some(link)) = dialled {
                let (me, direct) = shared.identity();
                // If a proxy took over meanwhile, this may still be a direct connection, and
                // must not show the identity that we now use through the proxy.
                if direct == before {
                    session(link, me).await;
                }
            }
            let _ = events.send((key, Event::Closed)).await;
        });
    }

    /// Serve a peer that connected to us, or send it elsewhere.
    fn answer(&mut self, link: Link, from: SocketAddrV4) {
        let inbound = || self.peers.values().filter_map(|peer| peer.from);
        // It may have changed since this caller was queued.
        let most = self.max_inbound.min(self.inbound_limit());
        let (me, direct) = self.shared.identity();
        let same = inbound().filter(|other| other.ip() == from.ip()).count();
        let crowded = inbound().count() >= most + MAX_TURNED_AWAY || same >= MAX_INBOUND_PER_IP;
        if most == 0 || crowded || !direct {
            return;
        }
        let full = inbound().count() >= most;
        let key = self.next_inbound;
        self.next_inbound += 1;
        let session = self.session(key, Opening::Answer { from, full }, Some(from));
        let events = self.events.clone();
        self.sessions.spawn(async move {
            session(link, me).await;
            let _ = events.send((key, Event::Closed)).await;
        });
    }

    /// Track a new session. The result runs it once there is a connection.
    fn session(
        &mut self,
        key: u64,
        opening: Opening,
        from: Option<SocketAddrV4>,
    ) -> impl FnOnce(Link, Identity) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send {
        let (requests, receiver) = mpsc::channel(REQUESTS_PER_PEER);
        let traffic = Arc::<Traffic>::default();
        let source = if from.is_some() {
            PeerSource::Incoming
        } else {
            self.candidates[key as usize].source
        };
        self.sessions_begun += 1;
        self.peers.insert(
            key,
            Peer {
                requests,
                record: None,
                from,
                pace: DEFAULT_PACE,
                window: Window::default(),
                denied: Vec::new(),
                timeouts: 0,
                report: view::Report::new(self.sessions_begun, source, traffic.clone()),
            },
        );
        let (channel, shared, events) = (
            self.address.channel,
            self.shared.clone(),
            self.events.clone(),
        );
        move |link: Link, me: Identity| {
            let session = Session {
                key,
                channel,
                shared,
                traffic,
                me,
                opening,
                room: link.room,
                seen_as: link.seen_as,
                events,
                requests: receiver,
            };
            Box::pin(session.run(link.stream))
        }
    }

    /// Choose the start, or move past blocks that can no longer be had.
    fn position(&mut self, now: Instant) {
        let Some(next) = self.next else {
            if let Some(start) = self.choose_start() {
                self.set_next(Some(start), now);
            }
            return;
        };
        if self.held.contains_key(&next) || self.assigned.contains_key(&next) {
            return;
        }
        // Without a peer there is nothing to try, so do not count the wait against the block.
        if self.windows().next().is_none() {
            self.next_since = now;
            return;
        }
        let covered = self.windows().any(|window| window.get(next).is_some());
        let passed = self.windows().any(|window| window.start > next);
        if (passed && !covered) || now - self.next_since >= SKIP_AFTER {
            let later = self
                .windows()
                .filter_map(|window| window.available().map(|(id, _)| id).find(|id| *id > next))
                .chain(self.held.range(next..).next().map(|(id, _)| *id))
                .min();
            // Every window ends well before `next`: the 32-bit block clock has wrapped, so start
            // over. Being just past a window only means that the channel has paused.
            let ended = |window: &Window| {
                u64::from(window.start) + window.blocks.len() as u64 + u64::from(LOOKAHEAD)
            };
            let wrapped = self.windows().all(|window| ended(window) < u64::from(next));
            if later.is_some() || wrapped {
                self.discontinuity = true;
                self.shared.counters.skips.fetch_add(1, Relaxed);
                self.set_next(later, now);
            }
        }
    }

    fn windows(&self) -> impl Iterator<Item = &Window> {
        self.peers
            .values()
            .map(|peer| &peer.window)
            .filter(|window| !window.blocks.is_empty())
    }

    fn set_next(&mut self, next: Option<u32>, now: Instant) {
        self.next = next;
        self.next_since = now;
        if next.is_none() {
            self.delivered = None;
        }
        let keep = next.unwrap_or(u32::MAX);
        self.held.retain(|id, _| *id >= keep);
        self.held_bytes = self.held.values().map(Bytes::len).sum();
        self.assigned.retain(|id, _| *id >= keep);
    }

    /// `behind` the newest block, on a keyframe if one is flagged before that point. The oldest
    /// quarter of the window is never chosen, because peers are about to drop it.
    fn choose_start(&self) -> Option<u32> {
        let block_ms = self.block_ms.unwrap_or(DEFAULT_BLOCK_MS);
        let behind = self.behind.as_millis().div_ceil(block_ms.into());
        let behind = usize::try_from(behind).unwrap_or(usize::MAX);
        self.windows()
            .filter_map(|window| {
                let count = window.available().count();
                let oldest = count / 4;
                let target = count.checked_sub(1)?.saturating_sub(behind).max(oldest);
                let (fallback, _) = window.available().nth(target)?;
                let keyframe = window
                    .available()
                    .take(target + 1)
                    .skip(oldest)
                    .filter(|(_, key)| *key)
                    .last();
                Some(keyframe.map_or(fallback, |(id, _)| id))
            })
            .max()
    }

    fn take_next(&mut self, now: Instant) -> Option<Bytes> {
        let next = self.next?;
        let media = self.held.remove(&next)?;
        self.held_bytes -= media.len();
        self.next = next.checked_add(1).filter(|id| *id < RESERVED_BLOCKS);
        self.delivered = self.next;
        self.next_since = now;
        // An empty block is complete, but there is nothing to output.
        (!media.is_empty()).then_some(media)
    }

    fn request(&mut self, now: Instant) {
        let Some(next) = self.next else { return };
        let mut batches: HashMap<u64, Request> = HashMap::new();
        for id in next..next.saturating_add(LOOKAHEAD) {
            if self.held.contains_key(&id) || self.assigned.contains_key(&id) {
                continue;
            }
            // The next block is always allowed, or a full buffer could never drain.
            if id != next && self.held_bytes >= MAX_HELD_BYTES {
                break;
            }
            let load = |key: &u64| {
                let owners = self.assigned.values();
                owners.filter(|(owner, _)| owner == key).count()
            };
            let chosen = self
                .peers
                .iter()
                .filter(|(_, peer)| peer.record.is_some() && peer.window.has(id))
                .filter(|(_, peer)| peer.denied.iter().all(|(denied, _)| *denied != id))
                .map(|(key, peer)| (load(key), peer, *key))
                .filter(|(load, ..)| *load < REQUESTS_PER_PEER)
                // Whoever should be done first.
                .min_by_key(|(load, peer, key)| {
                    (peer.timeouts, peer.pace * (*load as u32 + 1), *key)
                });
            if let Some((.., key)) = chosen {
                self.assigned.insert(id, (key, now));
                batches.entry(key).or_default().push(id);
            }
        }
        for (key, ids) in batches {
            let peer = self.peers.get(&key);
            if peer.is_some_and(|peer| peer.requests.try_send(ids).is_err()) {
                // It has stopped reading requests.
                self.forget_peer(key);
            }
        }
    }
}

/// Accept TCP connections for as long as anybody takes them.
/// Ready when the inbound limit changes, or with `None` if it no longer can.
async fn changed(limit: &mut Option<watch::Receiver<usize>>) -> Option<()> {
    limit.as_mut()?.changed().await.ok()
}

async fn listen(
    mut listener: Box<dyn Listener>,
    called: mpsc::Sender<(Box<dyn PeerStream>, SocketAddrV4)>,
) {
    loop {
        match listener.accept().await {
            Ok(caller) => {
                if called.send(caller).await.is_err() {
                    return;
                }
            }
            // For example, too many open files.
            Err(_) => tokio::time::sleep(Duration::from_secs(1)).await,
        }
    }
}

/// Try every transport that leads to `remote` at once.
async fn dial(
    remote: PeerRecord,
    transport: &dyn Transport,
    enet: Option<Host>,
    kcp: &OnceCell<Option<Host>>,
) -> Option<Link> {
    let tcp = async {
        if !remote.accepts_tcp() {
            return None;
        }
        transport.dial(remote.external).await.ok().map(Link::tcp)
    };
    let datagrams = async {
        // Without ENet, the caller does not allow UDP at all.
        let enet = enet?;
        let host = match remote.datagrams()? {
            Datagrams::Enet => enet,
            Datagrams::Kcp => {
                let open = || async {
                    let socket = transport.bind_udp().await.ok()?;
                    Some(Host::new(Box::new(Kcp::new(0)), socket, None))
                };
                kcp.get_or_init(open).await.clone()?
            }
        };
        let connection = host.connect(remote.external, remote.relay).await.ok()?;
        Some(Link::datagram(Box::new(connection), remote.external))
    };
    tokio::select! {
        Some(link) = tcp => Some(link),
        Some(link) = datagrams => Some(link),
        else => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::fake;

    fn scheduler() -> Scheduler {
        let transport = fake(vec![]);
        let shared = Arc::new(Shared::new(Identity::random(), None, transport.clone()));
        let registration = Registration {
            address: "sop://broker.example:80/11".parse().unwrap(),
            peers: vec![],
            block_ms: None,
        };
        let sockets = Sockets {
            enet: None,
            port: 0,
            inbound: mpsc::channel(1).1,
        };
        let output = mpsc::channel(1).0;
        Scheduler::new(
            registration,
            transport,
            shared,
            sockets,
            output,
            Duration::ZERO,
        )
    }

    fn record(id: [u8; 8]) -> PeerRecord {
        let external = SocketAddrV4::new([198, 51, 100, 9].into(), 4000);
        PeerRecord {
            id,
            external,
            internal_port: 5000,
            internal_ip: [10, 0, 0, 9].into(),
            link_type: wire::LINK_TCP_ONLY,
            relay: None,
        }
    }

    /// Add a session, not yet accepted. Returns its key.
    fn add(scheduler: &mut Scheduler, id: [u8; 8], inbound: bool) -> u64 {
        let record = record(id);
        if inbound {
            let (from, full) = (record.external, false);
            let opening = Opening::Answer { from, full };
            drop(scheduler.session(INBOUND, opening, Some(from)));
            return INBOUND;
        }
        scheduler.add_candidates(vec![record], PeerSource::Discovery);
        drop(scheduler.session(0, Opening::Call(record), None));
        0
    }

    #[tokio::test]
    async fn both_sides_keep_the_same_one_of_two_connections() {
        for (theirs, kept_inbound) in [([0; 8], true), ([0xff; 8], false)] {
            for inbound_first in [false, true] {
                let mut scheduler = scheduler();
                for inbound in [inbound_first, !inbound_first] {
                    let key = add(&mut scheduler, theirs, inbound);
                    scheduler.handle(key, Event::Accepted(record(theirs)));
                }
                let reconnects = &scheduler.shared.counters.reconnects;
                assert_eq!(reconnects.load(Relaxed), 0);
                let kept: Vec<_> = scheduler.peers.keys().copied().collect();
                assert_eq!(kept, [if kept_inbound { INBOUND } else { 0 }]);
            }
        }
    }

    #[tokio::test]
    async fn a_caller_that_is_gone_does_not_replace_a_connection() {
        let mut scheduler = scheduler();
        // Its connection would win.
        let theirs = [0; 8];
        let ours = add(&mut scheduler, theirs, false);
        scheduler.handle(ours, Event::Accepted(record(theirs)));
        let caller = add(&mut scheduler, theirs, true);
        scheduler.forget_peer(caller);
        scheduler.handle(caller, Event::Accepted(record(theirs)));
        assert!(scheduler.peers.contains_key(&ours));
    }

    #[tokio::test]
    async fn a_duplicate_is_settled_before_the_peer_limit() {
        let mut scheduler = scheduler();
        let theirs = [0xff; 8];
        let caller = add(&mut scheduler, theirs, true);
        scheduler.handle(caller, Event::Accepted(record(theirs)));
        let ours = add(&mut scheduler, theirs, false);
        let extra = MAX_PEERS as u64 + 1;
        let mut others = Vec::new();
        for key in 1..=extra {
            let mut other = record([key as u8; 8]);
            other.external.set_port(5000 + key as u16);
            others.push(other);
        }
        scheduler.add_candidates(others.clone(), PeerSource::Discovery);
        for (key, other) in (1..extra).zip(others.iter().copied()) {
            drop(scheduler.session(key, Opening::Call(other), None));
            scheduler.handle(key, Event::Accepted(other));
        }
        // Theirs would lose on the other side too, so ours has to stay.
        scheduler.handle(ours, Event::Accepted(record(theirs)));
        assert!(scheduler.peers.contains_key(&ours) && !scheduler.peers.contains_key(&caller));
        // One more peer is too many.
        let last = others[MAX_PEERS];
        drop(scheduler.session(extra, Opening::Call(last), None));
        scheduler.handle(extra, Event::Accepted(last));
        assert!(!scheduler.peers.contains_key(&extra));
    }

    #[tokio::test]
    async fn a_caller_cannot_end_playback_or_replace_the_header() {
        let header = |media_type| Event::Header {
            media_type,
            block_ms: 500,
            body: Some(vec![media_type as u8; 24].into()),
        };
        let mut scheduler = scheduler();
        let caller = add(&mut scheduler, [1; 8], true);
        scheduler.handle(caller, Event::Accepted(record([1; 8])));
        assert!(scheduler.handle(caller, header(2)).is_none());
        assert!(scheduler.peers.is_empty());
        scheduler.shared.set_window(1000, 112);
        assert!(scheduler.shared.header().is_none());
        let ours = add(&mut scheduler, [2; 8], false);
        assert!(scheduler.handle(ours, header(MPEG_TS)).is_none());
        assert_eq!(scheduler.shared.header().unwrap()[4], MPEG_TS as u8);
        let ours = add(&mut scheduler, [2; 8], false);
        let ended = scheduler.handle(ours, header(2));
        assert_eq!(ended, Some(StreamError::UnsupportedMedia));
    }

    #[tokio::test]
    async fn one_peer_cannot_move_the_live_head() {
        let mut scheduler = scheduler();
        let windows = [(1000, 8), (1002, 8), (900_000, 8), (5, 0)];
        for (key, (start, len)) in (0..).zip(windows) {
            let mut other = record([key as u8; 8]);
            other.external.set_port(5000 + key as u16);
            scheduler.add_candidates(vec![other], PeerSource::Discovery);
            drop(scheduler.session(key, Opening::Call(other), None));
            scheduler.handle(key, Event::Accepted(other));
            let blocks = vec![(true, false); len];
            scheduler.handle(key, Event::Map(Window { start, blocks }));
        }
        scheduler.set_next(Some(1004), Instant::now());
        scheduler.published_at = Instant::now() - Duration::from_secs(1);
        scheduler.publish(Instant::now());
        let view = crate::shared::lock(&scheduler.shared.counters.view);
        let position = view.position.as_ref().unwrap();
        assert_eq!(position.head, Some(1009));
        assert_eq!(position.last, Some(1004 + u64::from(LOOKAHEAD) - 1));
        let (first, last) = (position.live_first, position.live_last);
        assert_eq!((first, last), (Some(1000), Some(900_007)));
        let shares: Vec<_> = view.peers.iter().map(|row| row.has_percent).collect();
        assert_eq!(shares, [Some(25.0), Some(37.5), Some(0.0), Some(0.0)]);
        assert_eq!(view.peers[3].peer.window, None);
    }

    /// One copy of everything readers can see, which happens four times a second, with the
    /// most peers there can be: `cargo test --release --locked -p tvbus publish_measurement
    /// -- --ignored --nocapture`.
    #[tokio::test]
    #[ignore = "benchmark"]
    async fn publish_measurement() {
        const ROUNDS: u32 = 20_000;
        let mut scheduler = scheduler();
        for key in 0..MAX_PEERS as u64 + 64 {
            let mut other = record([key as u8; 8]);
            other.external.set_port(5000 + key as u16);
            scheduler.add_candidates(vec![other], PeerSource::Discovery);
            drop(scheduler.session(key, Opening::Call(other), None));
            scheduler.peers.get_mut(&key).unwrap().record = Some(other);
            let blocks = vec![(true, false); 112];
            let map = Event::Map(Window {
                start: 1000,
                blocks,
            });
            scheduler.handle(key, map);
        }
        scheduler.set_next(Some(1050), Instant::now());
        let began = std::time::Instant::now();
        for _ in 0..ROUNDS {
            scheduler.published_at = Instant::now() - Duration::from_secs(1);
            scheduler.publish(Instant::now());
        }
        println!("{:?} per copy", began.elapsed() / ROUNDS);
    }
}
