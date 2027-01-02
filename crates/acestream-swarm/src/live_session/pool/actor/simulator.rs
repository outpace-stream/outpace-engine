//! Plays a simulated swarm through the real pool on a virtual clock (#968).
//!
//! Real: [`PoolActor`], [`Continuity`], the scheduler, reassembly, output gating, the peer
//! workers and the wire codec. Modelled: the swarm and the links ([`network`]), dialling after a
//! pool ends, and the viewer. Tokio's paused clock drives both sides, so an hour of playback
//! takes seconds. `docs/testing/scheduler-simulator.md` explains the use and the limits.
mod network;
mod scenarios;

use super::test_harness::{TestChannels, TestCounters, TestDeps};
use super::*;
use crate::live_session::ts_test_packets::{pat, pes_nal, pmt, ts};
use network::{Ask, Item, Network, PeerSpec, Rate, Rng, CHUNK_BYTES};
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::rc::Rc;
use tokio::io::DuplexStream;

const PACKET: usize = 188;
/// The newest piece that exists when a run starts.
const FIRST_EDGE: u64 = 1_000;
/// Pieces each peer still has behind its newest one.
const PEER_HISTORY: u64 = 200;

/// The engine's own startup defaults: release at 20 s of media, or 5 s after the first.
const STARTUP_MEDIA_SECS: f64 = 20.0;
const STARTUP_WAIT_SECS: f64 = 5.0;
/// Media a stalled player collects before it goes on.
const REBUFFER_SECS: f64 = 1.0;

#[derive(Clone, Debug)]
struct Scenario {
    name: &'static str,
    peers: Vec<PeerSpec>,
    /// The viewer's download link, shared by every peer.
    link: Rate,
    /// Bytes of media per second.
    bitrate: f64,
    chunks_per_piece: u16,
    secs: f64,
}

impl Scenario {
    fn piece_bytes(&self) -> u64 {
        u64::from(self.chunks_per_piece) * CHUNK_BYTES as u64
    }

    fn piece_secs(&self) -> f64 {
        self.piece_bytes() as f64 / self.bitrate
    }

    /// What the engine derives for its default startup buffer and a known bitrate.
    fn prefetch_pieces(&self) -> u64 {
        (STARTUP_MEDIA_SECS / self.piece_secs()).ceil() as u64 + 2
    }
}

/// Something the swarm did, as the real pool noticed it. `Dialled` is the exception: the
/// harness dials for the pool.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Event {
    /// Peers left in the running pool after it dropped one.
    Upstreams(u32),
    Recovery(RecoveryEvent),
    Dialled(usize),
    /// The pool's first request on a new connection.
    Asked(usize),
}

/// Receives what the real pool reports about itself.
struct Recorder {
    start: Instant,
    events: Arc<std::sync::Mutex<Vec<(f64, Event)>>>,
}

impl Recorder {
    fn record(&self, event: Event) {
        let at = self.start.elapsed().as_secs_f64();
        self.events.lock().unwrap().push((at, event));
    }
}

impl LiveObserver for Recorder {
    fn recovery_event(&self, event: RecoveryEvent) {
        self.record(Event::Recovery(event));
    }
    fn active_upstreams(&self, count: u32) {
        self.record(Event::Upstreams(count));
    }
    fn received_bytes(&self, _: u64) {}
    fn publish_position(&self, _: Option<LivePosition>, _: u64) {}
    fn clear_active_coverage(&self) {}
}

#[derive(Clone, Debug, Default, PartialEq)]
struct Report {
    /// Seconds until the first media and until the player starts.
    first_media: Option<f64>,
    startup: Option<f64>,
    stalls: u32,
    stalled_secs: f64,
    /// Media the viewer never got because playback skipped ahead.
    skipped_secs: f64,
    delivered_bytes: u64,
    /// Chunks that had already arrived once.
    duplicate_bytes: u64,
    /// First copies of chunks that playback had already passed.
    late_bytes: u64,
    /// Requests for a piece with at least one chunk that had been requested before.
    rerequested_pieces: u32,
    /// The most chunks any one peer owed us at once, in pieces.
    peak_outstanding_pieces: f64,
    /// Times the whole pool was given up and dialled again.
    rebuilds: u32,
    events: Vec<(f64, Event)>,
    /// When media came out of the pool, and how many bytes.
    output: Vec<(f64, u64)>,
    /// A hash of every request, arrival and output with its time.
    trace: u64,
}

/// What the viewer's side of the network saw.
#[derive(Default)]
struct Ledger {
    requested: HashSet<(u64, u16)>,
    received: HashSet<(u64, u16)>,
    /// Chunks each peer still owes us on its current connection.
    owed: Vec<HashMap<(u64, u16), u32>>,
    owed_total: Vec<u32>,
    last_ask: Vec<Option<(u64, u16, bool)>>,
    /// Connections that the pool has asked for something.
    asked_since_dial: BTreeSet<usize>,
    peak_chunks: u32,
    duplicate_chunks: u64,
    late_chunks: u64,
    rerequested_pieces: u32,
    output: Vec<(f64, u64)>,
    first_packet: Option<u64>,
    last_packet: u64,
    trace: u64,
}

impl Ledger {
    fn note(&mut self, now: f64, values: [u64; 3]) {
        for value in [now.to_bits()].into_iter().chain(values) {
            for byte in value.to_le_bytes() {
                self.trace = (self.trace ^ u64::from(byte)).wrapping_mul(0x100_0000_01b3);
            }
        }
    }

    /// Returns whether this was the first request on the connection.
    fn asked(&mut self, now: f64, peer: usize, ask: Ask, connected: bool) -> bool {
        let (piece, chunk) = match ask {
            Ask::Request { piece, chunk } => (piece, chunk),
            Ask::Cancel { piece, chunk } => {
                self.note(now, [3 << 32 | peer as u64, piece, u64::from(chunk)]);
                return false;
            }
        };
        self.note(now, [peer as u64, piece, u64::from(chunk)]);
        let again = !self.requested.insert((piece, chunk));
        // One command asks for a run of rising chunks of one piece. It counts once.
        let counted = match self.last_ask[peer] {
            Some((p, c, counted)) if p == piece && c < chunk => counted,
            _ => false,
        };
        if again && !counted {
            self.rerequested_pieces += 1;
        }
        self.last_ask[peer] = Some((piece, chunk, counted || again));
        if !connected {
            return false;
        }
        *self.owed[peer].entry((piece, chunk)).or_default() += 1;
        self.owed_total[peer] += 1;
        self.peak_chunks = self.peak_chunks.max(self.owed_total[peer]);
        self.asked_since_dial.insert(peer)
    }

    /// The peer no longer owes us one copy: it arrived, or a `Cancel` took it back.
    fn settled(&mut self, peer: usize, piece: u64, chunk: u16) {
        if let Some(copies) = self.owed[peer].get_mut(&(piece, chunk)) {
            if *copies > 0 {
                *copies -= 1;
                self.owed_total[peer] -= 1;
            }
        }
    }

    fn arrived(&mut self, now: f64, peer: usize, piece: u64, chunk: u16, cursor: u64) {
        self.note(now, [1 << 32 | peer as u64, piece, u64::from(chunk)]);
        self.settled(peer, piece, chunk);
        if !self.received.insert((piece, chunk)) {
            self.duplicate_chunks += 1;
        } else if piece < cursor {
            self.late_chunks += 1;
        }
    }

    fn hung_up(&mut self, peer: usize) {
        self.owed[peer].clear();
        self.owed_total[peer] = 0;
        self.last_ask[peer] = None;
        self.asked_since_dial.remove(&peer);
    }

    fn played_out(&mut self, now: f64, output: &LiveOutput) {
        let (packets, rest) = output.bytes.as_chunks::<PACKET>();
        assert!(rest.is_empty(), "whole packets");
        for number in packets.iter().filter_map(packet_number) {
            assert!(
                self.first_packet.is_none() || number > self.last_packet,
                "output goes forward"
            );
            self.first_packet.get_or_insert(number);
            self.last_packet = number;
        }
        self.note(now, [2 << 32, self.last_packet, output.bytes.len() as u64]);
        self.output.push((now, output.bytes.len() as u64));
    }
}

/// An endless transport stream: numbered null packets, and tables with a keyframe every
/// `GOP` packets, which is what the output gate needs to start again after a skip.
struct Media {
    tables: [Vec<u8>; 3],
}

const GOP: u64 = 2_000;

impl Media {
    fn new() -> Self {
        Self {
            tables: [
                pat(0x100),
                pmt(0x100, 0x101),
                ts(0x101, true, true, &pes_nal(&[0x65, 0x88])),
            ],
        }
    }

    fn packet(&self, number: u64) -> [u8; PACKET] {
        if let Some(table) = self.tables.get((number % GOP) as usize) {
            let mut packet: [u8; PACKET] = table.as_slice().try_into().expect("one packet");
            packet[3] |= (number / GOP % 16) as u8;
            return packet;
        }
        let mut packet = [0xff; PACKET];
        packet[..4].copy_from_slice(&[0x47, 0x1f, 0xff, 0x10]);
        packet[4..12].copy_from_slice(&number.to_be_bytes());
        packet
    }

    fn chunk(&self, piece_bytes: u64, piece: u64, chunk: u16) -> Vec<u8> {
        let start = piece * piece_bytes + u64::from(chunk) * CHUNK_BYTES as u64;
        let skip = (start % PACKET as u64) as usize;
        let mut bytes = Vec::with_capacity(skip + CHUNK_BYTES + PACKET);
        let mut number = start / PACKET as u64;
        while bytes.len() < skip + CHUNK_BYTES {
            bytes.extend_from_slice(&self.packet(number));
            number += 1;
        }
        bytes.truncate(skip + CHUNK_BYTES);
        bytes.drain(..skip);
        bytes
    }
}

fn packet_number(packet: &[u8; PACKET]) -> Option<u64> {
    (packet[1..3] == [0x1f, 0xff])
        .then(|| u64::from_be_bytes(packet[4..12].try_into().expect("eight bytes")))
}

/// The far ends of the connections, shared by the pump and the dialler.
struct Swarm {
    network: Network,
    ledger: Ledger,
    streams: Vec<Option<tokio::io::WriteHalf<DuplexStream>>>,
    recorder: Arc<Recorder>,
    /// Tells `pump` that a new connection changed what happens next.
    dialled: Rc<tokio::sync::Notify>,
}

impl Swarm {
    fn ask(&mut self, now: f64, peer: usize, ask: Ask) {
        let connected = self.network.ask(peer, now, ask);
        if self.ledger.asked(now, peer, ask, connected) {
            self.recorder.record(Event::Asked(peer));
        }
    }
}

/// Let everything that the last event set off at this instant finish, so that the order of
/// events never depends on how tokio interleaves its tasks. 8 to 64 turns give the same runs.
async fn settle() {
    for _ in 0..16 {
        tokio::task::yield_now().await;
    }
}

fn addr(peer: usize) -> SocketAddrV4 {
    SocketAddrV4::new([10, 0, 0, peer as u8 + 1].into(), 8621)
}

/// Carries what the modelled peers send to the real peer workers, one message at a time.
async fn pump(
    swarm: Rc<RefCell<Swarm>>,
    mut asks: mpsc::UnboundedReceiver<(usize, Ask)>,
    cursor: Arc<std::sync::Mutex<Arc<AtomicU64>>>,
    piece_bytes: u64,
    start: Instant,
) {
    use tokio::io::AsyncWriteExt;
    let media = Media::new();
    let dialled = swarm.borrow().dialled.clone();
    loop {
        settle().await;
        let now = start.elapsed().as_secs_f64();
        while let Ok((peer, ask)) = asks.try_recv() {
            swarm.borrow_mut().ask(now, peer, ask);
        }
        let arrived = {
            let swarm = &mut *swarm.borrow_mut();
            let arrived = swarm.network.arrived(now);
            for (peer, piece, chunk) in swarm.network.cancelled.drain(..) {
                swarm.ledger.settled(peer, piece, chunk);
            }
            arrived
        };
        let Some((peer, _, item)) = arrived else {
            let next = swarm.borrow().network.next_event();
            let wait = Duration::from_secs_f64((next - now).clamp(1e-6, 1e6));
            tokio::select! {
                biased;
                ask = asks.recv() => {
                    let Some((peer, ask)) = ask else { return };
                    swarm.borrow_mut().ask(start.elapsed().as_secs_f64(), peer, ask);
                }
                _ = dialled.notified() => {}
                // Timers have a resolution of 1 ms and never fire early.
                _ = tokio::time::sleep(wait) => {}
            }
            continue;
        };
        let frame = match item {
            Item::Unchoke => PeerMessage::Unchoke.encode(),
            Item::Have(piece) => acestream_wire::live_codec::live_have_frame(piece as u32).to_vec(),
            Item::Chunk { piece, chunk } => {
                let cursor = cursor.lock().unwrap().load(Ordering::Relaxed);
                swarm
                    .borrow_mut()
                    .ledger
                    .arrived(now, peer, piece, chunk, cursor);
                let data = media.chunk(piece_bytes, piece, chunk);
                acestream_wire::live_codec::build_piece(0, piece as u32, chunk, [0; 8], &data)
                    .encode()
            }
            Item::Closed => {
                swarm.borrow_mut().ledger.hung_up(peer);
                let stream = swarm.borrow_mut().streams[peer].take();
                if let Some(mut stream) = stream {
                    // Dropping this half is not enough: `read_asks` keeps the stream open.
                    stream.shutdown().await.expect("closing cannot fail");
                }
                continue;
            }
        };
        let stream = swarm.borrow_mut().streams[peer].take();
        if let Some(mut stream) = stream {
            if stream.write_all(&frame).await.is_ok() {
                swarm.borrow_mut().streams[peer] = Some(stream);
            }
        }
    }
}

/// Reads what the real worker writes to one peer until the connection ends.
async fn read_asks(
    peer: usize,
    stream: tokio::io::ReadHalf<DuplexStream>,
    asks: mpsc::UnboundedSender<(usize, Ask)>,
) {
    struct ReadOnly(tokio::io::ReadHalf<DuplexStream>);
    impl AsyncRead for ReadOnly {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            Pin::new(&mut self.0).poll_read(cx, buf)
        }
    }
    impl AsyncWrite for ReadOnly {
        fn poll_write(
            self: Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
            buf: &[u8],
        ) -> std::task::Poll<std::io::Result<usize>> {
            std::task::Poll::Ready(Ok(buf.len()))
        }
        fn poll_flush(
            self: Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
        fn poll_shutdown(
            self: Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }
    let mut session =
        PeerSession::new(ReadOnly(stream)).with_timeout(Duration::from_secs(1_000_000));
    while let Ok(message) = session.read_message().await {
        let (id, payload) = match message {
            PeerMessage::Unknown { id, payload } => (id, payload),
            _ => continue,
        };
        let Ok(fields) = <[u8; 10]>::try_from(payload.as_slice()) else {
            continue;
        };
        let piece = u64::from(u32::from_be_bytes(fields[4..8].try_into().expect("four")));
        let chunk = u16::from_be_bytes(fields[8..].try_into().expect("two"));
        let ask = match id {
            6 => Ask::Request { piece, chunk },
            // The live path sends no Cancel yet (#824). Assumed to carry a request's fields.
            8 => Ask::Cancel { piece, chunk },
            _ => continue,
        };
        if asks.send((peer, ask)).is_err() {
            return;
        }
    }
}

/// Run `scenario` once. The same seed gives the same report.
fn simulate(scenario: &Scenario, seed: u64) -> Report {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap();
    tokio::task::LocalSet::new().block_on(&runtime, play(scenario, seed))
}

async fn play(scenario: &Scenario, seed: u64) -> Report {
    let start = Instant::now();
    let end = start + Duration::from_secs_f64(scenario.secs);
    let secs = || start.elapsed().as_secs_f64();
    let count = scenario.peers.len();
    let network = Network::new(
        &scenario.peers,
        scenario.link,
        scenario.piece_secs(),
        FIRST_EDGE,
        Rng(seed),
    );
    let recorder = Arc::new(Recorder {
        start,
        events: Default::default(),
    });
    let swarm = Rc::new(RefCell::new(Swarm {
        recorder: recorder.clone(),
        dialled: Default::default(),
        network,
        ledger: Ledger {
            owed: vec![HashMap::new(); count],
            owed_total: vec![0; count],
            last_ask: vec![None; count],
            trace: 0xcbf2_9ce4_8422_2325,
            ..Default::default()
        },
        streams: (0..count).map(|_| None).collect(),
    }));
    let info = StreamInfo {
        protection: None,
        infohash: [0; 20],
        piece_length: scenario.piece_bytes(),
        chunk_length: CHUNK_BYTES as u64,
        trackers: vec![],
        metadata: Default::default(),
        sig_len: 0,
        source_pubkey: vec![],
    };
    let live_recovery = LiveRecoveryConfig::default();
    assert!(
        count <= live_recovery.max_active_upstreams,
        "every peer fits in the pool, so it never looks for a better one to dial"
    );
    let seed_config = SeedConfig {
        peer_policy: Default::default(),
        metrics: None,
        registry: SeedRegistry::new(),
        store_factory: test_store_factory(4096, None),
        enabled: false,
        prefetch_pieces: scenario.prefetch_pieces(),
        skip_repeats: false,
        live_recovery,
        warm_peers: WarmPeerCache::memory(),
    };
    let identity = Identity::generate();
    let store = Arc::new(tokio::sync::Mutex::new(PieceStore::new(
        info.piece_length,
        info.chunk_length,
        4 * info.piece_length,
    )));
    let counters = TestCounters::default();
    let (tx, mut output) = mpsc::channel::<LiveOutput>(64);
    let viewer = tokio::task::spawn_local({
        let swarm = swarm.clone();
        async move {
            while let Some(output) = output.recv().await {
                let now = start.elapsed().as_secs_f64();
                swarm.borrow_mut().ledger.played_out(now, &output);
            }
        }
    });
    let (asks_tx, asks_rx) = mpsc::unbounded_channel();
    let cursor = Arc::new(std::sync::Mutex::new(Arc::new(AtomicU64::new(0))));
    let pump = tokio::task::spawn_local(pump(
        swarm.clone(),
        asks_rx,
        cursor.clone(),
        info.piece_length,
        start,
    ));

    // The session's own table decides who is dialled and when, as in `follow_live`.
    let mut table = SessionCandidates::default();
    for peer in 0..count {
        table.learn(addr(peer), CandidateKind::Discovered);
    }
    let mut continuity: Option<Continuity> = None;
    let mut next_peer_id = 1;
    let mut rebuilds = 0;
    while Instant::now() < end {
        table.shorten_backoffs(Instant::now());
        if table.eligible(Instant::now()).is_empty() {
            table.release_choked_holds(Instant::now());
        }
        let mut ready = false;
        for peer in table.eligible(Instant::now()) {
            let id = usize::from(peer.ip().octets()[3]) - 1;
            if swarm.borrow().network.is_up(id, secs()) {
                ready = true;
            } else {
                table.explored(peer);
                table.failed(peer, Instant::now());
            }
        }
        // Once one peer may be dialled, all join. The real pool adds the others as their
        // backoffs run out, at most `POOLLESS_BACKOFF` later, which this one cannot do. A
        // pool that never got them back would be further from the real one.
        let dialled: Vec<usize> = (0..count)
            .filter(|&peer| ready && swarm.borrow().network.is_up(peer, secs()))
            .collect();
        if dialled.is_empty() {
            let delay = table
                .retry_delay(Instant::now())
                .max(Duration::from_millis(50));
            tokio::time::sleep_until(end.min(Instant::now() + delay)).await;
            continue;
        }
        if continuity.is_some() {
            // TCP, the handshake and the peer's window: three round trips to the slowest.
            let rtt = dialled
                .iter()
                .map(|&peer| scenario.peers[peer].rtt)
                .fold(0.0, f64::max);
            tokio::time::sleep(Duration::from_secs_f64(3.0 * rtt)).await;
        }
        let windows: Vec<WireLivePosition> = dialled
            .iter()
            .map(|&peer| {
                let newest = swarm.borrow_mut().network.connect(peer, secs());
                recorder.record(Event::Dialled(peer));
                WireLivePosition {
                    min_piece: newest.saturating_sub(PEER_HISTORY) as i64,
                    max_piece: newest as i64,
                    position: -1,
                    distance_from_source: 1,
                }
            })
            .collect();
        swarm.borrow().dialled.notify_one();
        let (min, max) = (windows[0].min_piece as u64, windows[0].max_piece as u64);
        let c = match &mut continuity {
            None => {
                let prefetch = seed_config.prefetch_pieces;
                let c = Continuity::fresh(&info, min, max, prefetch, live_recovery).0;
                let c = continuity.insert(c);
                c.observer = Some(recorder.clone());
                if dialled.len() == 1 {
                    c.startup_deadline = Some(Instant::now() + LIVE_START_CORROBORATION);
                    c.startup_prefetch = true;
                }
                c
            }
            Some(c) => {
                c.resume(addr(dialled[0]), min, max);
                c
            }
        };
        c.admitted_upstreams = dialled.len() as u32;
        *cursor.lock().unwrap() = c.request_floor.clone();
        let (events, refills) = recovery_channel_capacities(live_recovery).unwrap();
        let channels = TestChannels::with_capacity(events, refills);
        let mut peers = BTreeMap::new();
        for (&peer, &window) in dialled.iter().zip(&windows) {
            let id = next_peer_id;
            next_peer_id += 1;
            let (near, far) = tokio::io::duplex(64 << 20);
            let (read, write) = tokio::io::split(far);
            swarm.borrow_mut().streams[peer] = Some(write);
            tokio::task::spawn_local(read_asks(peer, read, asks_tx.clone()));
            c.register_active_peer(id, addr(peer), window);
            c.refresh_trusted_head();
            let (commands, command_rx) = mpsc::channel(64);
            let worker = tokio::spawn(peer_worker_with_stats(
                id,
                addr(peer),
                PeerSession::new(near),
                command_rx,
                channels.event_tx.clone(),
                c.request_floor.clone(),
                PeerStatsEntry::default().stats().clone(),
            ));
            peers.insert(
                id,
                PeerRuntime {
                    addr: addr(peer),
                    min_piece: window.min_piece as u64,
                    max_piece: window.max_piece as u64,
                    unchoked_peer: false,
                    produced_output: false,
                    seen_ids: HashSet::new(),
                    stats: Default::default(),
                    commands,
                    worker,
                },
            );
            table.admitted(addr(peer));
        }
        let mut discovery = None;
        let deps = TestDeps {
            info: &info,
            identity: &identity,
            seed: &seed_config,
            store: &store,
            tx: &tx,
            counters: &counters,
            candidates: &mut table,
            discovery_run: &mut discovery,
            continuity: c,
        };
        let actor = PoolActor {
            observed_capacity: (dialled.len(), 0),
            chunks_per_piece: scenario.chunks_per_piece,
            // The pool keeps the session's own table, so output and losses count as they do
            // live. It gets no room to dial: real sockets do not follow the virtual clock.
            live_recovery: LiveRecoveryConfig {
                max_parallel_connect: 0,
                ..live_recovery
            },
            ..PoolActor::for_test(deps, channels, peers)
        };
        let ended = tokio::time::timeout_at(end, actor.run()).await;
        {
            let mut swarm = swarm.borrow_mut();
            for &peer in &dialled {
                swarm.network.disconnect(peer, secs());
                swarm.ledger.hung_up(peer);
                swarm.streams[peer] = None;
            }
        }
        let Ok(ended) = ended else {
            break;
        };
        rebuilds += 1;
        // The pool has recorded the peers it lost itself.
        if let FollowEnd::PoolStale { stalled, .. } = ended {
            for peer in stalled {
                table.pool_lost(peer, Instant::now());
            }
        }
        table.prefer_recent_producers(Instant::now());
        drain_retained(
            c,
            &mut table,
            &info,
            &seed_config,
            &store,
            &counters.downloaded,
            &tx,
        )
        .await;
    }
    drop(tx);
    viewer.await.unwrap();
    pump.abort();
    let swarm = swarm.borrow();
    let events = recorder.events.lock().unwrap().clone();
    report(scenario, &swarm.ledger, rebuilds, events)
}

fn report(
    scenario: &Scenario,
    ledger: &Ledger,
    rebuilds: u32,
    events: Vec<(f64, Event)>,
) -> Report {
    let media: Vec<(f64, f64)> = ledger
        .output
        .iter()
        .map(|&(at, bytes)| (at, bytes as f64 / scenario.bitrate))
        .collect();
    let playback = watch(&media, scenario.secs);
    let delivered_bytes: u64 = ledger.output.iter().map(|&(_, bytes)| bytes).sum();
    let spanned = ledger
        .first_packet
        .map_or(0, |first| (ledger.last_packet + 1 - first) * PACKET as u64);
    Report {
        first_media: media.first().map(|&(at, _)| at),
        startup: playback.startup,
        stalls: playback.stalls,
        stalled_secs: playback.stalled_secs,
        skipped_secs: spanned.saturating_sub(delivered_bytes) as f64 / scenario.bitrate,
        delivered_bytes,
        duplicate_bytes: ledger.duplicate_chunks * CHUNK_BYTES as u64,
        late_bytes: ledger.late_chunks * CHUNK_BYTES as u64,
        rerequested_pieces: ledger.rerequested_pieces,
        peak_outstanding_pieces: f64::from(ledger.peak_chunks)
            / f64::from(scenario.chunks_per_piece),
        rebuilds,
        events,
        output: ledger.output.clone(),
        trace: ledger.trace,
    }
}

#[derive(Debug, Default, PartialEq)]
struct Playback {
    startup: Option<f64>,
    stalls: u32,
    stalled_secs: f64,
}

/// Play media that came in as `(time, seconds of media)` until `end`.
fn watch(media: &[(f64, f64)], end: f64) -> Playback {
    let mut playback = Playback::default();
    let Some(&(first, _)) = media.first() else {
        return playback;
    };
    let give_up = first + STARTUP_WAIT_SECS;
    let mut held = 0.0;
    let mut now: f64 = 0.0;
    let mut playing = false;
    let after = [(end, 0.0)];
    for &(at, secs) in media.iter().chain(&after) {
        if playback.startup.is_none() && give_up <= at {
            playback.startup = Some(give_up);
            playing = true;
            now = give_up;
        }
        if playing {
            held -= at - now;
            // Rounding in the sums above is not a stall.
            if held < -1e-6 {
                playback.stalls += 1;
                playback.stalled_secs -= held;
                held = 0.0;
                playing = false;
            }
        } else if playback.startup.is_some() {
            playback.stalled_secs += at - now;
        }
        now = at;
        held += secs;
        if playback.startup.is_none() && held >= STARTUP_MEDIA_SECS {
            playback.startup = Some(at);
            playing = true;
        } else if playback.startup.is_some() && held >= REBUFFER_SECS {
            playing = true;
        }
    }
    playback
}
