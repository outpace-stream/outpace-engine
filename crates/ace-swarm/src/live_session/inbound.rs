//! Inbound adoption (#589): offer a peer that dialled us to the live pool following the same
//! infohash, so it can become a download source like a peer we dialled. Off unless
//! `OUTPACE_ADOPT_INBOUND` is set. The idea, and the adoption floor, come from the fork
//! discussed in #571. Only TCP inbound connections are offered; peers on other transports
//! (uTP) are always served by the seeder.
//!
//! The listener reads the peer's extended handshake *without consuming it*, so a peer that is
//! not adopted reaches the seeder exactly as it would have without this feature. A peer is
//! offered only when a pool has emitted output, has no adopted inbound peer yet, has a free
//! upstream slot, and the peer's `mi.max_piece` is at or above the pool's floor: the exact
//! edge of the pool's own stale-window check (`ResumeCursor::floor`), published lock-free.
//! Every decline the pool makes before writing to the peer (late floor change, capacity,
//! duplicate host, policy) hands the untouched session back to the listener task, which serves
//! it with the seeder. Once the pool starts its activation the listener lets go: the pool has
//! then written its own handshake, so a later decline closes the connection instead (a
//! seeder answering after our client handshake would send the peer a second, conflicting
//! one). Each pool holds at most one queued offer and at most one adopted inbound peer, the
//! waiting is done by the listener's existing connection task, and the pool admits an
//! adopted peer through its normal refill path and slot limits. An address whose adopted
//! connection a pool dropped or closed is not adopted again during a short, bounded cooldown.
use super::*;
use std::sync::atomic::AtomicBool;
use std::sync::Mutex as StdMutex;
use tokio::sync::oneshot;

/// Longest wait for an inbound peer's extended handshake before the seeder answers it.
/// Peers send it right after the basic handshake, within a round trip.
const WINDOW_PEEK: Duration = Duration::from_secs(1);
/// Frames before the handshake that the peek inspects, matching outbound window reads.
const PEEK_FRAMES: usize = 32;
/// Input the peek may buffer before giving up; the seeder reads it afterwards as usual.
const PEEK_BYTES: usize = 64 * 1024;
/// Longest wait for a queued offer to be claimed before the seeder serves the peer, and again
/// for the pool's verdict once it has claimed it. The pool decides without awaiting, so the
/// second wait is only a backstop that bounds how long the listener holds admission permits.
const OFFER_WAIT: Duration = Duration::from_secs(1);
/// How long an address whose adopted connection a pool dropped or closed goes straight to the
/// seeder. Without it a peer that only downloads could reconnect and be adopted again, losing
/// its download connection on every cycle.
const COOLDOWN: Duration = Duration::from_secs(120);
/// Addresses remembered for the cooldown. Each pool adopts at most one inbound peer at a time,
/// so a few entries cover every pool; when full, the entry closest to expiry is replaced.
const COOLDOWN_SLOTS: usize = 8;

type Slot = Arc<StdMutex<Option<PeerSession<TcpStream>>>>;

fn take(slot: &Slot) -> Option<PeerSession<TcpStream>> {
    slot.lock().unwrap_or_else(|e| e.into_inner()).take()
}

/// Live pools that accept inbound offers, by infohash. Shared through `SeedRegistry`.
#[derive(Default)]
pub(crate) struct InboundPorts {
    enabled: AtomicBool,
    ports: StdMutex<HashMap<[u8; 20], Vec<Arc<AdoptionPort>>>>,
    /// Addresses not to adopt again yet, with their expiry. Shared by all pools, so a pool
    /// that ends and restarts for the same stream does not re-adopt the peer either.
    cooldown: StdMutex<[Option<(std::net::Ipv4Addr, Instant)>; COOLDOWN_SLOTS]>,
}

/// One pool's lock-free adoption state, written by the pool and read by the listener.
struct AdoptionPort {
    /// Lowest `mi.max_piece` the pool still accepts (`Continuity::resume_floor`).
    floor: AtomicU64,
    /// The pool has a free upstream slot.
    room: AtomicBool,
    /// An offer is queued on `refill`; at most one per pool.
    queued: AtomicBool,
    refill: mpsc::Sender<PoolRefill>,
}

impl InboundPorts {
    pub(crate) fn enable(&self) {
        self.enabled.store(true, Ordering::Relaxed);
    }

    pub(crate) fn enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }

    /// Accept offers for `infohash` on the pool's refill channel until the registration drops.
    /// `None` while adoption is off.
    pub(super) fn register(
        self: &Arc<Self>,
        infohash: [u8; 20],
        refill: mpsc::Sender<PoolRefill>,
        floor: u64,
    ) -> Option<Registration> {
        if !self.enabled() {
            return None;
        }
        let port = Arc::new(AdoptionPort {
            floor: AtomicU64::new(floor),
            room: AtomicBool::new(false),
            queued: AtomicBool::new(false),
            refill,
        });
        self.ports
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(infohash)
            .or_default()
            .push(port.clone());
        Some(Registration {
            owner: self.clone(),
            infohash,
            port,
        })
    }

    /// Keep `ip` from being adopted again for `COOLDOWN` after `now`.
    pub(super) fn cool_down(&self, ip: std::net::Ipv4Addr, now: Instant) {
        let mut slots = self.cooldown.lock().unwrap_or_else(|e| e.into_inner());
        let index = slots
            .iter()
            .position(|slot| slot.is_some_and(|(cooling, _)| cooling == ip))
            .or_else(|| {
                slots
                    .iter()
                    .position(|slot| slot.is_none_or(|(_, until)| until <= now))
            })
            .unwrap_or_else(|| {
                (0..COOLDOWN_SLOTS)
                    .min_by_key(|&i| slots[i].map(|(_, until)| until))
                    .unwrap_or(0)
            });
        slots[index] = Some((ip, now + COOLDOWN));
    }

    /// `ip` is still in its cooldown at `now`.
    pub(super) fn cooling(&self, ip: std::net::Ipv4Addr, now: Instant) -> bool {
        self.cooldown
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .any(|slot| slot.is_some_and(|(cooling, until)| cooling == ip && until > now))
    }

    /// A registered pool for `infohash` currently publishes a free slot.
    #[cfg(test)]
    pub(super) fn has_room(&self, infohash: &[u8; 20]) -> bool {
        self.port_with_room(infohash).is_some()
    }

    fn port_with_room(&self, infohash: &[u8; 20]) -> Option<Arc<AdoptionPort>> {
        let ports = self.ports.lock().unwrap_or_else(|e| e.into_inner());
        ports
            .get(infohash)?
            .iter()
            .find(|port| port.room.load(Ordering::Relaxed) && !port.queued.load(Ordering::Relaxed))
            .cloned()
    }
}

/// A pool's registration; dropping it (pool end) stops new offers to that pool.
pub(crate) struct Registration {
    owner: Arc<InboundPorts>,
    infohash: [u8; 20],
    port: Arc<AdoptionPort>,
}

impl Registration {
    /// Two relaxed stores per pool turn; the listener only reads them as a hint and the pool
    /// re-checks every offer against its current state. `room` is set only while the pool
    /// would take an inbound peer at all (see `PoolActor::inbound_room`).
    pub(super) fn publish(&self, floor: u64, room: bool) {
        self.port.floor.store(floor, Ordering::Relaxed);
        self.port.room.store(room, Ordering::Relaxed);
    }

    /// See `InboundPorts::cooling`.
    pub(super) fn cooling(&self, ip: std::net::Ipv4Addr) -> bool {
        self.owner.cooling(ip, Instant::now())
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        let mut ports = self.owner.ports.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(list) = ports.get_mut(&self.infohash) {
            list.retain(|port| !Arc::ptr_eq(port, &self.port));
            if list.is_empty() {
                ports.remove(&self.infohash);
            }
        }
    }
}

/// A pool's inbound adoption state (#589), owned by its actor.
#[derive(Default)]
pub(crate) struct PoolInbound {
    /// `None` while adoption is off (or in private peer mode): nothing is ever offered.
    pub(super) registration: Option<Registration>,
    /// The one adopted inbound peer (pool peer id and address), while it may still be active.
    /// One per pool, so an unsolicited host can never be the second edge that the trusted
    /// head follows once output exists (#560).
    pub(super) adopted: Option<(u64, SocketAddrV4)>,
    /// The most recently adopted peer's address, kept after it is released so pieces it
    /// produced and still waiting for output are never recorded as warm-peer hints.
    pub(super) last_addr: Option<SocketAddrV4>,
}

impl PoolInbound {
    pub(super) fn new(registration: Option<Registration>) -> Self {
        Self {
            registration,
            adopted: None,
            last_addr: None,
        }
    }

    /// Forget the adopted peer once the pool has dropped or closed it, and start its
    /// address's cooldown so its next connection goes straight to the seeder.
    pub(super) fn release(&mut self) {
        if let (Some(registration), Some((_, addr))) = (&self.registration, self.adopted.take()) {
            registration.owner.cool_down(*addr.ip(), Instant::now());
        }
    }
}

impl Drop for PoolInbound {
    /// A pool that ends closes its adopted peer along with every other upstream.
    fn drop(&mut self) {
        self.release();
    }
}

/// Clears the pool's single queued-offer flag when the offer is claimed or discarded.
struct Queued(Arc<AdoptionPort>);

impl Drop for Queued {
    fn drop(&mut self) {
        self.0.queued.store(false, Ordering::Release);
    }
}

/// An inbound connection queued for a pool. The listener can reclaim the session from `slot`
/// until the pool claims it.
pub(crate) struct InboundOffer {
    slot: Slot,
    verdict: oneshot::Sender<PeerSession<TcpStream>>,
    addr: SocketAddrV4,
    window: WireLivePosition,
    unchoked: bool,
    client: PeerClient,
    _queued: Queued,
}

impl InboundOffer {
    /// Take the connection, unless the listener already reclaimed it for the seeder. Frames up
    /// to and including the peer's extended handshake are still buffered in the session; the
    /// peer worker replays them, which leaves the window and choke state unchanged.
    pub(super) fn claim(self) -> Option<(ConnectedUpstream, InboundReturn)> {
        let session = take(&self.slot)?;
        Some((
            ConnectedUpstream {
                session,
                addr: self.addr,
                window: self.window,
                unchoked: self.unchoked,
                // Only peers we dialled count as evidence of our public address: a peer that
                // dialled us chose what to echo, so its `yourip` is not used.
                yourip: None,
                client: self.client,
            },
            InboundReturn(self.verdict),
        ))
    }
}

/// The way back to the listener for a claimed inbound peer, valid only until the pool first
/// writes to it. Dropping it means the pool owns the connection from then on.
pub(crate) struct InboundReturn(oneshot::Sender<PeerSession<TcpStream>>);

impl InboundReturn {
    /// Give a declined peer back to the listener task, which serves it with the seeder.
    pub(super) fn decline(self, upstream: ConnectedUpstream) {
        // An Err means the listener task is already gone; the connection then closes.
        let _ = self.0.send(upstream.session);
    }
}

/// Offer an accepted inbound TCP peer to a live pool following `infohash`. Returns the session
/// when the seeder should serve it: adoption is off, no pool has a free slot, the peer's window
/// is unreadable in time or below the pool's floor, or the pool declined it. `None` once a pool
/// owns the connection.
pub(crate) async fn offer_inbound(
    ports: &InboundPorts,
    infohash: &[u8; 20],
    session: PeerSession<TcpStream>,
) -> Option<PeerSession<TcpStream>> {
    offer(ports, infohash, session, true).await
}

/// Offer as if the pool's floor moved after the listener checked it, to exercise the pool's
/// own stale-window decline.
#[cfg(test)]
pub(super) async fn offer_past_the_floor_check(
    ports: &InboundPorts,
    infohash: &[u8; 20],
    session: PeerSession<TcpStream>,
) -> Option<PeerSession<TcpStream>> {
    offer(ports, infohash, session, false).await
}

async fn offer(
    ports: &InboundPorts,
    infohash: &[u8; 20],
    mut session: PeerSession<TcpStream>,
    check_floor: bool,
) -> Option<PeerSession<TcpStream>> {
    if !ports.enabled() {
        return Some(session);
    }
    let Some(port) = ports.port_with_room(infohash) else {
        return Some(session);
    };
    let Ok(std::net::SocketAddr::V4(addr)) = session.get_ref().peer_addr() else {
        return Some(session);
    };
    if ports.cooling(*addr.ip(), Instant::now()) {
        crate::alog!("[inbound] {addr}: recently dropped by a live pool; serving");
        return Some(session);
    }
    let peeked = tokio::time::timeout(
        WINDOW_PEEK,
        session.peek_extended_handshake(PEEK_FRAMES, PEEK_BYTES),
    )
    .await;
    let Ok(Ok(Some(peeked))) = peeked else {
        return Some(session);
    };
    let Some((window, _yourip, client)) = parse_peer_window(&peeked.payload) else {
        return Some(session);
    };
    let floor = port.floor.load(Ordering::Relaxed);
    if check_floor && window.max_piece < i64::try_from(floor).unwrap_or(i64::MAX) {
        crate::alog!(
            "[inbound] {addr}: window max={} below pool floor {floor}; serving",
            window.max_piece
        );
        return Some(session);
    }
    if port
        .queued
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
        .is_err()
    {
        return Some(session);
    }
    let slot: Slot = Arc::new(StdMutex::new(Some(session)));
    let (verdict_tx, verdict_rx) = oneshot::channel();
    let offer = InboundOffer {
        slot: slot.clone(),
        verdict: verdict_tx,
        addr,
        window,
        unchoked: peeked.unchoked,
        client,
        _queued: Queued(port.clone()),
    };
    // A full refill channel (or an ended pool) returns the offer, dropping its queued flag.
    if port.refill.try_send(PoolRefill::Inbound(offer)).is_err() {
        return take(&slot);
    }
    drop(port);
    crate::alog!(
        "[inbound] {addr}: offered to live pool (window max={} floor={floor})",
        window.max_piece
    );
    let session = resolve(slot, verdict_rx).await;
    if session.is_some() {
        crate::alog!("[inbound] {addr}: not adopted; serving");
    }
    session
}

async fn resolve(
    slot: Slot,
    mut verdict: oneshot::Receiver<PeerSession<TcpStream>>,
) -> Option<PeerSession<TcpStream>> {
    match tokio::time::timeout(OFFER_WAIT, &mut verdict).await {
        Ok(Ok(session)) => return Some(session),
        // Kept by the pool (slot empty), or discarded unclaimed (slot still full).
        Ok(Err(_)) => return take(&slot),
        Err(_) => {}
    }
    // Not claimed in time: reclaim it, so a busy pool never delays the seeder further.
    if let Some(session) = take(&slot) {
        return Some(session);
    }
    // Claimed: the pool gives it back at once or keeps it. Should it ever not answer, the
    // pool owns the connection and the listener stops waiting.
    tokio::time::timeout(OFFER_WAIT, verdict).await.ok()?.ok()
}

impl InboundOffer {
    /// Take the session back as the listener does when the pool is too slow to claim it.
    #[cfg(test)]
    pub(super) fn reclaim(&self) -> Option<PeerSession<TcpStream>> {
        take(&self.slot)
    }
}

/// A queued offer for `session`, as the listener would send it, and the listener's end of its
/// verdict channel.
#[cfg(test)]
pub(super) fn test_offer(
    session: PeerSession<TcpStream>,
    addr: SocketAddrV4,
    window: WireLivePosition,
) -> (InboundOffer, oneshot::Receiver<PeerSession<TcpStream>>) {
    let (refill, _) = mpsc::channel(1);
    let port = Arc::new(AdoptionPort {
        floor: AtomicU64::new(0),
        room: AtomicBool::new(true),
        queued: AtomicBool::new(true),
        refill,
    });
    let (verdict, rx) = oneshot::channel();
    (
        InboundOffer {
            slot: Arc::new(StdMutex::new(Some(session))),
            verdict,
            addr,
            window,
            unchoked: true,
            client: PeerClient::default(),
            _queued: Queued(port),
        },
        rx,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

    const IH: [u8; 20] = [0x5a; 20];

    fn handshake(max_piece: i64) -> Vec<u8> {
        PeerMessage::Extended {
            ext_id: 0,
            payload: OutgoingExtendedHandshake {
                ace_metadata_version: 1,
                ut_metadata_id: 2,
                mi: Some(WireLivePosition {
                    min_piece: 0,
                    max_piece,
                    position: max_piece,
                    distance_from_source: 1,
                }),
                node: Default::default(),
                peer_ip: None,
                metadata_size: None,
            }
            .encode_payload(),
        }
        .encode()
    }

    /// An accepted session whose peer has already sent Unchoke and its extended handshake.
    async fn inbound(max_piece: i64) -> (PeerSession<TcpStream>, TcpStream) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut peer = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (ours, _) = listener.accept().await.unwrap();
        let mut wire = PeerMessage::Unchoke.encode();
        wire.extend(handshake(max_piece));
        peer.write_all(&wire).await.unwrap();
        (PeerSession::new(ours), peer)
    }

    fn ports() -> Arc<InboundPorts> {
        let ports = Arc::new(InboundPorts::default());
        ports.enable();
        ports
    }

    fn expect_offer(rx: &mut mpsc::Receiver<PoolRefill>) -> InboundOffer {
        match rx.try_recv() {
            Ok(PoolRefill::Inbound(offer)) => offer,
            Ok(_) => panic!("unexpected refill kind"),
            Err(e) => panic!("no offer queued: {e:?}"),
        }
    }

    async fn assert_served_intact(session: Option<PeerSession<TcpStream>>, max_piece: i64) {
        let mut session = session.expect("returned to the seeder");
        assert_eq!(session.read_message().await.unwrap(), PeerMessage::Unchoke);
        let PeerMessage::Extended { ext_id: 0, payload } = session.read_message().await.unwrap()
        else {
            panic!("the seeder must still see the peer's extended handshake");
        };
        assert_eq!(parse_peer_window(&payload).unwrap().0.max_piece, max_piece);
    }

    #[tokio::test]
    async fn disabled_adoption_registers_nothing_and_serves_everyone() {
        let ports = Arc::new(InboundPorts::default());
        let (tx, mut rx) = mpsc::channel(4);
        assert!(ports.register(IH, tx, 0).is_none());
        let (session, _peer) = inbound(100).await;
        assert_served_intact(offer_inbound(&ports, &IH, session).await, 100).await;
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn a_peer_below_the_floor_stays_with_the_seeder() {
        let ports = ports();
        let (tx, mut rx) = mpsc::channel(4);
        let registration = ports.register(IH, tx, 0).unwrap();
        registration.publish(100, true);
        let (session, _peer) = inbound(99).await;
        assert_served_intact(offer_inbound(&ports, &IH, session).await, 99).await;
        assert!(rx.try_recv().is_err(), "never offered");
    }

    #[tokio::test]
    async fn a_pool_without_room_is_not_offered() {
        let ports = ports();
        let (tx, mut rx) = mpsc::channel(4);
        let registration = ports.register(IH, tx, 0).unwrap();
        registration.publish(100, false);
        let (session, _peer) = inbound(150).await;
        assert_served_intact(offer_inbound(&ports, &IH, session).await, 150).await;
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn a_peer_at_the_floor_is_adopted_when_the_pool_keeps_it() {
        let ports = ports();
        let (tx, mut rx) = mpsc::channel(4);
        let registration = ports.register(IH, tx, 0).unwrap();
        registration.publish(100, true);
        let (session, _peer) = inbound(100).await;
        let listener = tokio::spawn({
            let ports = ports.clone();
            async move { offer_inbound(&ports, &IH, session).await.is_none() }
        });
        let offer = loop {
            match rx.try_recv() {
                Ok(PoolRefill::Inbound(offer)) => break offer,
                _ => tokio::task::yield_now().await,
            }
        };
        let (upstream, kept) = offer.claim().expect("still offered");
        assert_eq!(upstream.window.max_piece, 100);
        assert!(upstream.unchoked);
        drop(kept);
        assert!(listener.await.unwrap(), "the pool owns the connection");
        assert!(
            ports.port_with_room(&IH).is_some(),
            "claiming frees the queued slot"
        );
        drop(upstream);
    }

    #[tokio::test]
    async fn a_declined_peer_is_served_with_every_frame_intact() {
        let ports = ports();
        let (tx, mut rx) = mpsc::channel(4);
        let registration = ports.register(IH, tx, 0).unwrap();
        registration.publish(10, true);
        let (session, _peer) = inbound(100).await;
        let listener = tokio::spawn({
            let ports = ports.clone();
            async move { offer_inbound(&ports, &IH, session).await }
        });
        let offer = loop {
            match rx.try_recv() {
                Ok(PoolRefill::Inbound(offer)) => break offer,
                _ => tokio::task::yield_now().await,
            }
        };
        let (upstream, back) = offer.claim().unwrap();
        back.decline(upstream);
        assert_served_intact(listener.await.unwrap(), 100).await;
    }

    #[tokio::test]
    async fn an_unclaimed_offer_is_reclaimed_and_one_offer_queues_per_pool() {
        let ports = ports();
        let (tx, mut rx) = mpsc::channel(4);
        let registration = ports.register(IH, tx, 0).unwrap();
        registration.publish(0, true);
        let (first, _peer1) = inbound(100).await;
        let waiting = tokio::spawn({
            let ports = ports.clone();
            async move { offer_inbound(&ports, &IH, first).await }
        });
        while ports.port_with_room(&IH).is_some() {
            tokio::task::yield_now().await;
        }
        // The pool has not read the first offer: a second peer goes straight to the seeder.
        let (second, _peer2) = inbound(100).await;
        assert_served_intact(offer_inbound(&ports, &IH, second).await, 100).await;
        // A pool that never reads its queue cannot delay the seeder past OFFER_WAIT.
        assert_served_intact(waiting.await.unwrap(), 100).await;
        let stale = expect_offer(&mut rx);
        assert!(stale.claim().is_none(), "the listener already took it back");
        assert!(ports.port_with_room(&IH).is_some());
    }

    #[tokio::test]
    async fn a_cooling_address_goes_straight_to_the_seeder() {
        let ports = ports();
        let (tx, mut rx) = mpsc::channel(4);
        let registration = ports.register(IH, tx, 0).unwrap();
        registration.publish(0, true);
        ports.cool_down(std::net::Ipv4Addr::LOCALHOST, Instant::now());
        let (session, _peer) = inbound(100).await;
        assert_served_intact(offer_inbound(&ports, &IH, session).await, 100).await;
        assert!(rx.try_recv().is_err(), "never offered");
    }

    #[test]
    fn the_cooldown_is_bounded_and_expires() {
        let ports = InboundPorts::default();
        let now = Instant::now();
        let ip = |n: u8| std::net::Ipv4Addr::new(10, 0, 0, n);
        ports.cool_down(ip(1), now);
        assert!(ports.cooling(ip(1), now + COOLDOWN - Duration::from_millis(1)));
        assert!(!ports.cooling(ip(1), now + COOLDOWN));
        assert!(!ports.cooling(ip(2), now));
        // Re-cooling an address refreshes its entry rather than taking another slot.
        for step in 0..COOLDOWN_SLOTS as u32 {
            ports.cool_down(ip(1), now + Duration::from_secs(step.into()));
        }
        assert_eq!(ports.cooldown.lock().unwrap().iter().flatten().count(), 1);
        // Full: the entry closest to expiry gives way, and the table never grows.
        for n in 2..=COOLDOWN_SLOTS as u8 + 1 {
            ports.cool_down(ip(n), now + Duration::from_secs(10 + u64::from(n)));
        }
        let later = now + Duration::from_secs(20);
        assert!(!ports.cooling(ip(1), later), "oldest entry replaced");
        assert!((2..=COOLDOWN_SLOTS as u8 + 1).all(|n| ports.cooling(ip(n), later)));
        assert_eq!(ports.cooldown.lock().unwrap().len(), COOLDOWN_SLOTS);
        // An expired entry is reused before a live one is replaced.
        ports.cool_down(ip(200), now + COOLDOWN + Duration::from_secs(12));
        assert!(!ports.cooling(ip(2), now + COOLDOWN + Duration::from_secs(12)));
        assert!(ports.cooling(ip(9), now + COOLDOWN + Duration::from_secs(12)));
    }

    #[test]
    fn a_pool_that_ends_cools_its_adopted_peer() {
        let ports = ports();
        let (tx, _rx) = mpsc::channel(1);
        let mut pool = PoolInbound::new(ports.register(IH, tx, 0));
        let addr = SocketAddrV4::new(std::net::Ipv4Addr::new(10, 0, 0, 3), 6000);
        pool.adopted = Some((7, addr));
        drop(pool);
        assert!(ports.cooling(*addr.ip(), Instant::now()));
    }

    #[tokio::test(start_paused = true)]
    async fn the_wait_after_a_claim_is_bounded() {
        // Claimed (slot empty), and the pool neither answers nor drops its verdict sender.
        let (verdict, rx) = oneshot::channel::<PeerSession<TcpStream>>();
        let started = tokio::time::Instant::now();
        let outcome =
            tokio::time::timeout(OFFER_WAIT * 10, resolve(Arc::new(StdMutex::new(None)), rx)).await;
        assert!(matches!(outcome, Ok(None)), "the listener stops waiting");
        assert!(started.elapsed() <= OFFER_WAIT * 2);
        drop(verdict);
    }

    #[tokio::test]
    async fn an_ended_pool_takes_no_offers() {
        let ports = ports();
        let (tx, rx) = mpsc::channel(4);
        let registration = ports.register(IH, tx, 0).unwrap();
        registration.publish(0, true);
        drop(registration);
        assert!(ports.ports.lock().unwrap().is_empty());
        let (session, _peer) = inbound(100).await;
        assert_served_intact(offer_inbound(&ports, &IH, session).await, 100).await;
        drop(rx);

        // A registration whose pool dropped its receiver: the send fails and the seeder serves.
        let (tx, rx) = mpsc::channel(4);
        let registration = ports.register(IH, tx, 0).unwrap();
        registration.publish(0, true);
        drop(rx);
        let (session, _peer) = inbound(100).await;
        assert_served_intact(offer_inbound(&ports, &IH, session).await, 100).await;
        assert!(ports.port_with_room(&IH).is_some(), "queued flag released");
    }
}
