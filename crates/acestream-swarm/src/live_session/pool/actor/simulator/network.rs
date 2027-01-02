//! The modelled swarm: an emitter, peers that serve chunks, and the viewer's link.
//!
//! No clock and no I/O: callers say what time it is, in seconds from the start of the run.
//! Bytes flow as a fluid. Every peer with something to send gets its own upload rate or a fair
//! share of the viewer's link, whichever is lower, and what it cannot use goes to the others.
//! Each connection is one ordered queue, as over TCP: what a peer has already written to its
//! socket can no longer be cancelled, and a HAVE waits behind it.
use std::collections::VecDeque;

/// Bytes on the wire for one 16 KiB live chunk: the data and the 23 bytes around it.
pub(super) const CHUNK_WIRE: f64 = (CHUNK_BYTES + 23) as f64;
pub(super) const CHUNK_BYTES: usize = 16 * 1024;
const HAVE_WIRE: f64 = 13.0;
/// Chunks a serving peer has in its socket buffer, past the reach of `Cancel`.
const SOCKET_CHUNKS: usize = 8;

/// SplitMix64. Written out so that a seed means the same run after any dependency update.
#[derive(Clone)]
pub(super) struct Rng(pub(super) u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    pub(super) fn uniform(&mut self, low: f64, high: f64) -> f64 {
        low + (high - low) * (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }

    fn exponential(&mut self, mean: f64) -> f64 {
        -mean * (1.0 - self.uniform(0.0, 1.0)).ln()
    }
}

/// A speed in bytes per second.
#[derive(Clone, Copy, Debug)]
pub(super) enum Rate {
    Fixed(f64),
    /// Switches between two speeds and stays at each for an exponential time.
    Dips {
        good: f64,
        bad: f64,
        good_secs: f64,
        bad_secs: f64,
    },
}

struct RateState {
    rate: Rate,
    current: f64,
    good: bool,
    switch_at: f64,
}

impl RateState {
    fn new(rate: Rate, rng: &mut Rng) -> Self {
        let (current, switch_at) = match rate {
            Rate::Fixed(speed) => (speed, f64::INFINITY),
            Rate::Dips {
                good, good_secs, ..
            } => (good, rng.exponential(good_secs)),
        };
        Self {
            rate,
            current,
            good: true,
            switch_at,
        }
    }

    fn switch(&mut self, rng: &mut Rng) {
        if let Rate::Dips {
            good,
            bad,
            good_secs,
            bad_secs,
        } = self.rate
        {
            self.good = !self.good;
            let (speed, stay) = if self.good {
                (good, good_secs)
            } else {
                (bad, bad_secs)
            };
            self.current = speed;
            self.switch_at += rng.exponential(stay);
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) struct PeerSpec {
    pub(super) upload: Rate,
    /// Round trip time in seconds. Half of it is added each way.
    pub(super) rtt: f64,
    /// Seconds between the emitter finishing a piece and this peer having it.
    pub(super) lag: f64,
    /// From the first second to the second one the peer announces pieces but answers no more
    /// requests. The few chunks already in its socket still go out.
    pub(super) silent: Option<(f64, f64)>,
    /// Closes its connection for good at this second.
    pub(super) leaves_at: Option<f64>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Item {
    Unchoke,
    Have(u64),
    Chunk { piece: u64, chunk: u16 },
    Closed,
}

impl Item {
    fn wire(self) -> f64 {
        match self {
            Item::Chunk { .. } => CHUNK_WIRE,
            Item::Have(_) => HAVE_WIRE,
            Item::Unchoke | Item::Closed => 0.0,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Ask {
    Request { piece: u64, chunk: u16 },
    Cancel { piece: u64, chunk: u16 },
}

struct Peer {
    spec: PeerSpec,
    upload: RateState,
    connected: bool,
    asks: VecDeque<(f64, Ask)>,
    /// Requests not yet written to the socket.
    backlog: VecDeque<(u64, u16)>,
    socket: VecDeque<Item>,
    /// Bytes of the first item in `socket` still to go out.
    left: f64,
    next_have: u64,
    /// On their way to the viewer, in order.
    flight: VecDeque<(f64, Item)>,
}

impl Peer {
    fn silent(&self, now: f64) -> bool {
        self.spec
            .silent
            .is_some_and(|(from, until)| from <= now && now < until)
    }

    fn push(&mut self, item: Item) {
        if self.socket.is_empty() {
            self.left = item.wire();
        }
        self.socket.push_back(item);
    }

    /// Write requested chunks to the socket while it has room.
    fn fill_socket(&mut self, now: f64) {
        if self.silent(now) {
            return;
        }
        let chunk = |item: &&Item| matches!(item, Item::Chunk { .. });
        let mut room = SOCKET_CHUNKS.saturating_sub(self.socket.iter().filter(chunk).count());
        while room > 0 {
            let Some((piece, chunk)) = self.backlog.pop_front() else {
                return;
            };
            self.push(Item::Chunk { piece, chunk });
            room -= 1;
        }
    }

    /// Stop sending. What is already on its way still arrives.
    fn close(&mut self) {
        self.connected = false;
        self.asks.clear();
        self.backlog.clear();
        self.socket.clear();
    }
}

pub(super) struct Network {
    now: f64,
    piece_secs: f64,
    /// The newest piece that exists at the start.
    first_edge: u64,
    link: RateState,
    peers: Vec<Peer>,
    rng: Rng,
    /// `(peer, piece, chunk)` of requests that a `Cancel` took back in time.
    pub(super) cancelled: Vec<(usize, u64, u16)>,
}

impl Network {
    pub(super) fn new(
        specs: &[PeerSpec],
        link: Rate,
        piece_secs: f64,
        first_edge: u64,
        mut rng: Rng,
    ) -> Self {
        let link = RateState::new(link, &mut rng);
        let peers = specs
            .iter()
            .map(|&spec| {
                // Pieces this peer does not have yet at the start.
                let behind = (spec.lag / piece_secs).ceil() as u64;
                Peer {
                    spec,
                    upload: RateState::new(spec.upload, &mut rng),
                    connected: false,
                    asks: VecDeque::new(),
                    backlog: VecDeque::new(),
                    socket: VecDeque::new(),
                    left: 0.0,
                    next_have: first_edge + 1 - behind.min(first_edge),
                    flight: VecDeque::new(),
                }
            })
            .collect();
        Self {
            now: 0.0,
            piece_secs,
            first_edge,
            link,
            peers,
            rng,
            cancelled: Vec::new(),
        }
    }

    /// Open a connection whose handshake is done. The peer's Unchoke answers the viewer's
    /// Interested, one round trip later. Returns the newest piece the peer has.
    pub(super) fn connect(&mut self, peer: usize, now: f64) -> u64 {
        self.advance(now);
        let peer = &mut self.peers[peer];
        peer.close();
        peer.flight.clear();
        peer.connected = true;
        peer.flight.push_back((now + peer.spec.rtt, Item::Unchoke));
        peer.next_have - 1
    }

    pub(super) fn disconnect(&mut self, peer: usize, now: f64) {
        self.advance(now);
        self.peers[peer].close();
        self.peers[peer].flight.clear();
    }

    pub(super) fn is_up(&self, peer: usize, now: f64) -> bool {
        self.peers[peer].spec.leaves_at.is_none_or(|at| now < at)
    }

    /// Returns whether there is a connection to send it on.
    pub(super) fn ask(&mut self, peer: usize, now: f64, ask: Ask) -> bool {
        let peer = &mut self.peers[peer];
        if peer.connected {
            peer.asks.push_back((now + peer.spec.rtt / 2.0, ask));
        }
        peer.connected
    }

    /// When a peer has `piece`.
    fn have_at(&self, peer: &Peer, piece: u64) -> f64 {
        (piece as f64 - self.first_edge as f64) * self.piece_secs + peer.spec.lag
    }

    /// Each peer's speed now: max-min fair shares of the link under the peers' own limits.
    fn speeds(&self) -> Vec<f64> {
        let mut speeds = vec![0.0; self.peers.len()];
        let mut sending: Vec<usize> = (0..self.peers.len())
            .filter(|&id| !self.peers[id].socket.is_empty())
            .collect();
        sending.sort_by(|&a, &b| {
            let speed = |id: usize| self.peers[id].upload.current;
            speed(a).total_cmp(&speed(b)).then(a.cmp(&b))
        });
        let mut link = self.link.current;
        for (taken, &id) in sending.iter().enumerate() {
            let share = link / (sending.len() - taken) as f64;
            speeds[id] = self.peers[id].upload.current.min(share);
            link -= speeds[id];
        }
        speeds
    }

    /// The next time something changes inside the swarm, leaving out arrivals at the viewer.
    fn next_change(&self, speeds: &[f64]) -> f64 {
        let mut next = self.link.switch_at;
        for (peer, &speed) in self.peers.iter().zip(speeds) {
            next = next
                .min(peer.upload.switch_at)
                .min(self.have_at(peer, peer.next_have));
            if !peer.connected {
                continue;
            }
            if let Some(&(at, _)) = peer.asks.front() {
                next = next.min(at);
            }
            if !peer.socket.is_empty() && speed > 0.0 {
                next = next.min(self.now + peer.left / speed);
            }
            if let Some((_, until)) = peer.spec.silent.filter(|_| peer.silent(self.now)) {
                next = next.min(until);
            }
            if let Some(at) = peer.spec.leaves_at {
                next = next.min(at);
            }
        }
        next.max(self.now)
    }

    /// Move the swarm on to `to`.
    fn advance(&mut self, to: f64) {
        loop {
            let speeds = self.speeds();
            let next = self.next_change(&speeds);
            let step = next.min(to);
            for (peer, &speed) in self.peers.iter_mut().zip(&speeds) {
                if !peer.socket.is_empty() {
                    peer.left -= speed * (step - self.now);
                }
            }
            self.now = step;
            if next > to {
                return;
            }
            self.change(&speeds);
        }
    }

    fn change(&mut self, speeds: &[f64]) {
        let now = self.now;
        if self.link.switch_at <= now {
            self.link.switch(&mut self.rng);
        }
        for id in 0..self.peers.len() {
            while self.have_at(&self.peers[id], self.peers[id].next_have) <= now {
                let peer = &mut self.peers[id];
                let piece = peer.next_have;
                peer.next_have += 1;
                if peer.connected {
                    peer.push(Item::Have(piece));
                }
            }
            let peer = &mut self.peers[id];
            if peer.upload.switch_at <= now {
                peer.upload.switch(&mut self.rng);
            }
            if !peer.connected {
                continue;
            }
            let delay = peer.spec.rtt / 2.0;
            if peer.spec.leaves_at.is_some_and(|at| at <= now) {
                peer.close();
                peer.flight.push_back((now + delay, Item::Closed));
                continue;
            }
            // Rounding can leave a trace of an item. It is out when what is left takes too little
            // time to move the clock.
            let speed = speeds[id];
            while !peer.socket.is_empty()
                && (peer.left <= 1e-6 || speed > 0.0 && now + peer.left / speed <= now)
            {
                let item = peer.socket.pop_front().expect("checked");
                peer.flight.push_back((now + delay, item));
                peer.left = peer.socket.front().map_or(0.0, |item| item.wire());
            }
            while peer.asks.front().is_some_and(|&(at, _)| at <= now) {
                match peer.asks.pop_front().expect("checked").1 {
                    Ask::Request { piece, chunk } if piece < peer.next_have => {
                        peer.backlog.push_back((piece, chunk));
                    }
                    Ask::Request { .. } => {}
                    Ask::Cancel { piece, chunk } => {
                        let before = peer.backlog.len();
                        peer.backlog.retain(|&asked| asked != (piece, chunk));
                        for _ in peer.backlog.len()..before {
                            self.cancelled.push((id, piece, chunk));
                        }
                    }
                }
            }
            peer.fill_socket(now);
        }
    }

    /// When to look again: the next change or the next arrival at the viewer.
    pub(super) fn next_event(&self) -> f64 {
        let arrival = self
            .peers
            .iter()
            .filter_map(|peer| peer.flight.front())
            .map(|&(at, _)| at)
            .fold(f64::INFINITY, f64::min);
        self.next_change(&self.speeds()).min(arrival)
    }

    /// The earliest item that has reached the viewer by `now`, with its peer and arrival time.
    pub(super) fn arrived(&mut self, now: f64) -> Option<(usize, f64, Item)> {
        self.advance(now);
        let (id, _) = self
            .peers
            .iter()
            .enumerate()
            .filter_map(|(id, peer)| Some((id, peer.flight.front()?.0)))
            .filter(|&(_, at)| at <= now)
            .min_by(|a, b| a.1.total_cmp(&b.1))?;
        let (at, item) = self.peers[id].flight.pop_front().expect("has a front");
        Some((id, at, item))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peer(speed: f64, rtt: f64) -> PeerSpec {
        PeerSpec {
            upload: Rate::Fixed(speed),
            rtt,
            lag: 0.0,
            silent: None,
            leaves_at: None,
        }
    }

    /// An emitter so slow that no HAVE falls inside these checks.
    fn network(peers: &[PeerSpec], link: f64) -> Network {
        let mut network = Network::new(peers, Rate::Fixed(link), 1e6, 100, Rng(1));
        for id in 0..peers.len() {
            network.connect(id, 0.0);
        }
        network
    }

    fn request(network: &mut Network, peer: usize, at: f64, chunks: std::ops::Range<u16>) {
        for chunk in chunks {
            network.ask(peer, at, Ask::Request { piece: 1, chunk });
        }
    }

    /// `(peer, chunk, arrival)` of every chunk that arrives before `until`.
    fn chunks(network: &mut Network, until: f64) -> Vec<(usize, u16, f64)> {
        std::iter::from_fn(|| network.arrived(until))
            .filter_map(|(peer, at, item)| match item {
                Item::Chunk { chunk, .. } => Some((peer, chunk, at)),
                _ => None,
            })
            .collect()
    }

    fn assert_times(got: &[(usize, u16, f64)], want: &[(usize, u16, f64)]) {
        assert_eq!(got.len(), want.len(), "{got:?}");
        for (got, want) in got.iter().zip(want) {
            assert_eq!((got.0, got.1), (want.0, want.1), "{got:?}");
            assert!((got.2 - want.2).abs() < 1e-6, "{got:?} instead of {want:?}");
        }
    }

    #[test]
    fn a_lone_peer_delivers_one_chunk_per_transmission_time_after_one_round_trip() {
        // One chunk takes 0.5 s at this speed; the request and the answer take 0.1 s each.
        let mut n = network(&[peer(2.0 * CHUNK_WIRE, 0.2)], 1e9);
        request(&mut n, 0, 1.0, 0..3);
        let got = chunks(&mut n, 10.0);
        assert_times(&got, &[(0, 0, 1.7), (0, 1, 2.2), (0, 2, 2.7)]);
    }

    #[test]
    fn a_shared_link_is_split_fairly_and_spare_capacity_goes_to_the_others() {
        // Link of 4 chunks/s. The slow peer needs 1, so the other two get 1.5 each.
        let peers = [1.0, 9.0, 9.0].map(|speed| peer(speed * CHUNK_WIRE, 0.0));
        let mut n = network(&peers, 4.0 * CHUNK_WIRE);
        for id in 0..3 {
            request(&mut n, id, 0.0, 0..1);
        }
        let speeds = {
            n.advance(0.1);
            n.speeds()
        };
        let want = [1.0, 1.5, 1.5].map(|speed| speed * CHUNK_WIRE);
        assert!(speeds.iter().zip(want).all(|(a, b)| (a - b).abs() < 1e-6));
        // The fast pair finish at 2/3 s. The slow peer stays at its own limit: 1 s.
        let got = chunks(&mut n, 10.0);
        assert_times(&got, &[(1, 0, 2.0 / 3.0), (2, 0, 2.0 / 3.0), (0, 0, 1.0)]);
    }

    #[test]
    fn cancel_removes_queued_chunks_but_not_what_the_socket_already_holds() {
        let mut n = network(&[peer(CHUNK_WIRE, 0.2)], 1e9);
        request(&mut n, 0, 0.0, 0..20);
        for chunk in 0..20 {
            n.ask(0, 2.5, Ask::Cancel { piece: 1, chunk });
        }
        // At 2.6 s, when the Cancel lands, two chunks are out and the next eight are in the
        // socket.
        let got = chunks(&mut n, 100.0);
        assert_eq!(got.len(), 2 + SOCKET_CHUNKS);
        let taken_back: Vec<u16> = n.cancelled.iter().map(|&(.., chunk)| chunk).collect();
        assert_eq!(taken_back, (10..20).collect::<Vec<_>>());
    }

    #[test]
    fn a_have_waits_behind_the_chunks_already_in_the_socket() {
        let mut n = Network::new(&[peer(CHUNK_WIRE, 0.0)], Rate::Fixed(1e9), 0.5, 100, Rng(1));
        n.connect(0, 0.0);
        request(&mut n, 0, 0.0, 0..20);
        let have = std::iter::from_fn(|| n.arrived(30.0))
            .find(|(.., item)| *item == Item::Have(101))
            .expect("announced");
        let want = SOCKET_CHUNKS as f64 + HAVE_WIRE / CHUNK_WIRE;
        assert!((have.1 - want).abs() < 1e-6, "{have:?} instead of {want}");
    }

    /// Late in a run, a fast peer's last fraction of a byte takes less time than the clock can
    /// show.
    #[test]
    fn a_very_fast_peer_late_in_a_run_still_finishes() {
        let mut n = network(&[peer(250e6, 0.0)], 1e12);
        n.advance(180.0);
        request(&mut n, 0, 180.0, 0..1);
        assert_times(
            &chunks(&mut n, 200.0),
            &[(0, 0, 180.0 + CHUNK_WIRE / 250e6)],
        );
    }

    #[test]
    fn a_silent_peer_resumes_its_queue_and_a_leaving_one_closes() {
        let mut quiet = peer(CHUNK_WIRE, 0.0);
        quiet.silent = Some((0.0, 5.0));
        let mut leaver = peer(CHUNK_WIRE, 0.0);
        leaver.leaves_at = Some(1.5);
        let mut n = network(&[quiet, leaver], 1e9);
        request(&mut n, 0, 0.0, 0..1);
        request(&mut n, 1, 0.0, 0..3);
        let got: Vec<_> = std::iter::from_fn(|| n.arrived(50.0))
            .filter(|(.., item)| *item != Item::Unchoke)
            .map(|(peer, at, item)| (peer, (at * 1e3).round(), item))
            .collect();
        let chunk = |chunk| Item::Chunk { piece: 1, chunk };
        assert_eq!(
            got,
            [
                (1, 1000.0, chunk(0)),
                (1, 1500.0, Item::Closed),
                (0, 6000.0, chunk(0))
            ]
        );
    }
}
