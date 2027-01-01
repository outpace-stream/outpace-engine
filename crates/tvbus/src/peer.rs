//! One peer session, over any transport. It turns the peer's messages into [`Event`]s for the
//! scheduler, and serves the peer's own requests from the shared store.

use crate::shared::{Shared, Traffic};
use crate::wire::{self, Identity, Malformed, Message, PeerRecord};
use crate::PeerStream;
use bytes::{Bytes, BytesMut};
use std::collections::VecDeque;
use std::net::SocketAddrV4;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc;
use tokio::time::{interval, sleep_until, timeout, Instant};

/// Peers answer a connect at once or not at all.
const ACCEPT_TIMEOUT: Duration = Duration::from_secs(8);
/// A live peer sends its map about once per block.
const IDLE_TIMEOUT: Duration = Duration::from_secs(20);
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
/// How often to send our map, with and without blocks to offer.
const MAP_INTERVAL: Duration = Duration::from_secs(1);
const EMPTY_MAP_INTERVAL: Duration = Duration::from_secs(5);
/// How often to send our peer list, and how many peers a new caller gets at once.
const LIST_INTERVAL: Duration = Duration::from_secs(60);
const LIST_ON_ACCEPT: usize = 10;
const MAX_RECEIVED_LIST: usize = 64;
/// The largest live block was 245 KB.
const MAX_BLOCK: usize = 4 * 1024 * 1024;
/// Reserved up front for a block; a larger one grows as its bytes arrive.
const INITIAL_BLOCK: usize = 256 * 1024;
/// Late answers to timed-out requests stay welcome, up to this many.
const MAX_WANTED: usize = 64;
/// Two of the largest messages, so a partial one always has room to complete.
const READ_BUFFER: usize = 2 * 64 * 1024;
/// What players write to TCP at once.
pub(crate) const TCP_MESSAGE: usize = 1440;
/// Media put in the write buffer at once. Small, so that our own messages do not wait long.
const WRITE_BATCH: usize = 8;
/// As in players. Requests beyond it are declined.
const MAX_UPLOADS: usize = 50;
/// Answers waiting to be written. A peer that asks without reading is cut off.
const MAX_ANSWERS: usize = 64 * 1024;
/// The most that a stream header from a peer may take. Live ones took 56 bytes.
const MAX_HEADER: usize = 1024;

pub(crate) enum Event {
    /// The handshake is complete. The record is what others can reach the peer by.
    Accepted(PeerRecord),
    Header {
        media_type: u32,
        block_ms: u32,
        /// To pass on, if the scheduler accepts it.
        body: Option<Box<[u8]>>,
    },
    Map(Window),
    Block {
        id: u32,
        media: Bytes,
    },
    Unavailable {
        id: u32,
    },
    Peers(Vec<PeerRecord>),
    Closed,
}

/// A peer's advertised window.
#[derive(Default)]
pub(crate) struct Window {
    pub start: u32,
    /// `(available, keyframe)` per block.
    pub blocks: Vec<(bool, bool)>,
}

impl Window {
    /// The entry for `id`, if the window covers it. Ids wrap with the 32-bit clock.
    pub fn get(&self, id: u32) -> Option<(bool, bool)> {
        let index = id.checked_sub(self.start)?;
        self.blocks.get(index as usize).copied()
    }

    pub fn has(&self, id: u32) -> bool {
        self.get(id).is_some_and(|(available, _)| available)
    }

    /// The first and last available block.
    pub fn bounds(&self) -> Option<(u32, u32)> {
        let mut available = self.available().map(|(id, _)| id);
        let first = available.next()?;
        Some((first, available.next_back().unwrap_or(first)))
    }

    pub fn available(&self) -> impl DoubleEndedIterator<Item = (u32, bool)> + '_ {
        let start = self.start;
        let entries = self.blocks.iter().enumerate();
        entries
            .filter(|(_, (available, _))| *available)
            .filter_map(move |(index, (_, key))| Some((start.checked_add(index as u32)?, *key)))
            .filter(|(id, _)| *id < wire::RESERVED_BLOCKS)
    }
}

/// Ids to request, ascending.
pub(crate) type Request = Vec<u32>;

/// How a session begins.
#[derive(Clone, Copy)]
pub(crate) enum Opening {
    /// We connected to this peer.
    Call(PeerRecord),
    /// A peer connected to us from this address. With `full`, it only gets a peer list.
    Answer { from: SocketAddrV4, full: bool },
}

pub(crate) struct Session {
    pub key: u64,
    pub channel: u32,
    pub shared: Arc<Shared>,
    pub traffic: Arc<Traffic>,
    /// Who we are to this peer, which has to fit the route that the connection took.
    pub me: Identity,
    pub opening: Opening,
    /// The largest message the transport carries whole.
    pub room: usize,
    /// The peer's address, on transports where players tell each other.
    pub seen_as: Option<SocketAddrV4>,
    pub events: mpsc::Sender<(u64, Event)>,
    pub requests: mpsc::Receiver<Request>,
}

/// Messages on their way to the peer. Everything in `buffer` is scrambled and consists of
/// whole messages.
struct Outbox {
    key: u8,
    room: usize,
    buffer: Vec<u8>,
    written: usize,
    /// Blocks to upload. They stay in the store until their turn, which bounds their memory.
    uploads: VecDeque<u32>,
    /// The block being sent, and how far it has got.
    sending: Option<(u32, Bytes)>,
    offset: usize,
    /// Media bytes in `buffer` not yet counted as sent, and where the last one ends.
    media: (usize, usize),
    /// When the peer last took data, or had none waiting.
    moving_at: Instant,
    /// Whether the peer has had a map from us.
    mapped: bool,
    /// The peer, until it has been sent media.
    unserved: Option<[u8; 8]>,
    traffic: Arc<Traffic>,
    /// Media bytes put in `buffer` so far. `traffic` shows them once all have been written.
    queued: u64,
}

impl Outbox {
    fn is_empty(&self) -> bool {
        self.written == self.buffer.len()
    }

    /// Queue a message. `None` if the peer has stopped reading.
    fn push(&mut self, mut message: Vec<u8>) -> Option<()> {
        if self.is_empty() {
            self.buffer.clear();
            self.written = 0;
            self.moving_at = Instant::now();
        } else if self.written > 0 {
            self.buffer.drain(..self.written);
            self.media.1 = self.media.1.saturating_sub(self.written);
            self.written = 0;
        }
        wire::scramble(&mut message, self.key);
        self.buffer.extend(message);
        (self.buffer.len() <= MAX_ANSWERS).then_some(())
    }

    /// Put more media in an empty buffer.
    fn refill(&mut self, shared: &Shared) {
        if !self.is_empty() || (self.uploads.is_empty() && self.sending.is_none()) {
            return;
        }
        self.buffer.clear();
        self.written = 0;
        self.moving_at = Instant::now();
        let mut added = 0;
        for _ in 0..WRITE_BATCH {
            if self.sending.is_none() {
                let Some(id) = self.uploads.pop_front() else {
                    break;
                };
                let Some(media) = shared.block(id) else {
                    // Too old by now.
                    let mut message = wire::unavailable(id);
                    wire::scramble(&mut message, self.key);
                    self.buffer.extend(message);
                    continue;
                };
                self.sending = Some((id, media));
            }
            let Some((id, media)) = &self.sending else {
                break;
            };
            let (buffer, key) = (&mut self.buffer, self.key);
            let next = wire::put_fragment(buffer, *id, media, self.offset, self.room, key);
            added += next - self.offset;
            self.offset = next;
            if next >= media.len() {
                self.sending = None;
                self.offset = 0;
            }
        }
        self.media = (added, self.buffer.len());
        self.queued += added as u64;
    }

    /// The peer has taken `len` more bytes. Counts the media among them, and never too much:
    /// until all of it has gone, the message headers still to come are taken for media.
    fn wrote(&mut self, len: usize, shared: &Shared) {
        self.written += len;
        self.moving_at = Instant::now();
        let (media, end) = &mut self.media;
        let left = end.saturating_sub(self.written).min(*media);
        let sent = std::mem::replace(media, left) - left;
        if sent > 0 {
            shared.counters.uploaded.fetch_add(sent as u64, Relaxed);
            if left == 0 {
                self.traffic.uploaded.store(self.queued, Relaxed);
            }
            if let Some(id) = self.unserved.take() {
                shared.add_served(id);
            }
        }
    }

    fn is_queued(&self, id: u32) -> bool {
        let sending = self.sending.as_ref().is_some_and(|(sent, _)| *sent == id);
        sending || self.uploads.contains(&id)
    }
}

impl Session {
    /// Run until the connection ends. The caller reports the end to the scheduler.
    pub async fn run(mut self, stream: Box<dyn PeerStream>) {
        let (mut reader, mut writer) = tokio::io::split(stream);
        let key = match &self.opening {
            Opening::Call(remote) => wire::scramble_key(remote.internal_port),
            // Known once the caller has introduced itself.
            Opening::Answer { .. } => 0,
        };
        let mut out = Outbox {
            key,
            room: self.room,
            buffer: Vec::new(),
            written: 0,
            uploads: VecDeque::new(),
            sending: None,
            offset: 0,
            media: (0, 0),
            moving_at: Instant::now(),
            mapped: false,
            unserved: None,
            traffic: self.traffic.clone(),
            queued: 0,
        };
        let me = self.me;
        // Whatever ended it, the scheduler treats every peer failure the same way.
        let _ = self.drive(&me, &mut reader, &mut writer, &mut out).await;
        let _ = timeout(Duration::from_secs(1), async {
            // Finish the messages already begun, or the peer could not read the goodbye.
            let quit = wire::quit(self.channel, &me);
            let _ = out.push(quit);
            while !out.is_empty() {
                match writer.write(&out.buffer[out.written..]).await {
                    Ok(len) if len > 0 => out.wrote(len, &self.shared),
                    _ => return,
                }
            }
            let _ = writer.shutdown().await;
        })
        .await;
    }

    async fn drive(
        &mut self,
        me: &Identity,
        reader: &mut (impl AsyncReadExt + Unpin),
        writer: &mut (impl AsyncWriteExt + Unpin),
        out: &mut Outbox,
    ) -> Option<()> {
        let receive_key = wire::scramble_key(me.port);
        if let Opening::Call(_) = self.opening {
            out.push(wire::connect(self.channel, me))?;
        }
        let mut buffer = vec![0u8; READ_BUFFER].into_boxed_slice();
        let mut filled = 0;
        // Whether the handshake is over.
        let mut accepted = false;
        let mut deadline = Instant::now() + ACCEPT_TIMEOUT;
        let mut window: Option<(u32, usize)> = None;
        let mut blocks = Assembler::default();
        let map_interval = if self.shared.upload.is_some() {
            MAP_INTERVAL
        } else {
            EMPTY_MAP_INTERVAL
        };
        let mut maps = interval(map_interval);
        maps.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut lists = tokio::time::interval_at(Instant::now() + LIST_INTERVAL, LIST_INTERVAL);
        loop {
            out.refill(&self.shared);
            let stuck = out.moving_at + WRITE_TIMEOUT;
            tokio::select! {
                read = reader.read(&mut buffer[filled..]) => {
                    let read = read.ok().filter(|read| *read > 0)?;
                    filled += read;
                    let mut at = 0;
                    while let Some(len) = wire::message_len(&buffer[at..filled]).ok()? {
                        if filled - at < len {
                            break;
                        }
                        let message = &mut buffer[at..at + len];
                        at += len;
                        wire::scramble(message, receive_key);
                        let message = wire::parse(message).ok()?;
                        if !accepted {
                            match self.greet(me, &message, out).await? {
                                Some(record) => {
                                    accepted = true;
                                    out.unserved = Some(record.id);
                                    self.emit(Event::Accepted(record)).await?;
                                }
                                None => self.answer(&message, out)?,
                            }
                            continue;
                        }
                        let event = match message {
                            Message::Deny { .. } | Message::Quit => return None,
                            Message::Peers(peers) => {
                                let peers = peers.iter().take(MAX_RECEIVED_LIST).collect();
                                Some(Event::Peers(peers))
                            }
                            Message::StreamHeader { media_type, block_ms, body } => {
                                let body = (body.len() <= MAX_HEADER).then(|| body.into());
                                Some(Event::Header { media_type, block_ms, body })
                            }
                            Message::Map(map) if map.channel == self.channel => {
                                let entries: Vec<_> = map.blocks().collect();
                                window = Some((map.start, entries.len()));
                                Some(Event::Map(Window { start: map.start, blocks: entries }))
                            }
                            Message::Unavailable { block } => {
                                blocks.forget(block).then_some(Event::Unavailable { id: block })
                            }
                            Message::First { block, size, media } => {
                                blocks.first(block, size, media).ok()?
                            }
                            Message::More { block, offset, media } => {
                                blocks.more(block, offset, media).ok()?
                            }
                            other => {
                                self.answer(&other, out)?;
                                None
                            }
                        };
                        if let Some(event) = event {
                            self.emit(event).await?;
                        }
                    }
                    buffer.copy_within(at..filled, 0);
                    filled -= at;
                    if accepted && at > 0 {
                        deadline = Instant::now() + IDLE_TIMEOUT;
                    }
                }
                wrote = writer.write(&out.buffer[out.written..]), if !out.is_empty() => {
                    out.wrote(wrote.ok().filter(|wrote| *wrote > 0)?, &self.shared);
                }
                request = self.requests.recv() => {
                    // A closed channel means the scheduler has dropped this peer.
                    let ids = request?;
                    let (start, len) = window?;
                    // Cache nodes were seen to deny every block until they had our map.
                    if !std::mem::replace(&mut out.mapped, true) {
                        out.push(self.shared.map(self.channel, self.seen_as)?)?;
                    }
                    blocks.want(&ids);
                    out.push(wire::block_request(&ids, start, len))?;
                }
                _ = maps.tick(), if accepted => {
                    if let Some(map) = self.shared.map(self.channel, self.seen_as) {
                        out.push(map)?;
                        out.mapped = true;
                    }
                }
                _ = lists.tick(), if accepted && self.shared.window().is_some() => {
                    out.push(self.peer_list(wire::MAX_LISTED))?;
                }
                () = sleep_until(deadline) => return None,
                () = sleep_until(stuck), if !out.is_empty() => return None,
            }
        }
    }

    /// Handle a message before the handshake is over. Returns the peer once it is, and `None`
    /// inside if the message was no part of it.
    async fn greet(
        &mut self,
        me: &Identity,
        message: &Message<'_>,
        out: &mut Outbox,
    ) -> Option<Option<PeerRecord>> {
        match (self.opening, message) {
            (
                Opening::Call(remote),
                Message::Accept {
                    channel_low,
                    version,
                },
            ) => {
                if *channel_low != self.channel & 0x00ff_ffff {
                    return None;
                }
                self.traffic.version.store(*version, Relaxed);
                out.push(wire::header_request(self.channel, me))?;
                Some(Some(remote))
            }
            (Opening::Call(_), Message::Peers(peers)) => {
                // Instead of an accept, a peer list is a refusal.
                let peers = peers.iter().take(MAX_RECEIVED_LIST).collect();
                self.emit(Event::Peers(peers)).await;
                None
            }
            (
                Opening::Answer { from, full },
                Message::Connect {
                    channel,
                    from: claimed,
                    version,
                },
            ) => {
                self.traffic.version.store(*version, Relaxed);
                out.key = wire::scramble_key(claimed.internal_port);
                if *channel != self.channel {
                    out.push(wire::deny_other_channel())?;
                    return None;
                }
                if full {
                    out.push(self.peer_list(wire::MAX_LISTED))?;
                    return None;
                }
                out.push(wire::accept(self.channel, me))?;
                // A player takes a list for a refusal until it has seen a map.
                if let Some(map) = self.shared.map(self.channel, self.seen_as) {
                    out.push(map)?;
                    out.mapped = true;
                    out.push(self.peer_list(LIST_ON_ACCEPT))?;
                }
                if self.shared.header().is_none() {
                    out.push(wire::header_request(self.channel, me))?;
                }
                // Others get the address that the connection came from, whatever it claims.
                let port = match claimed.external.port() {
                    0 => from.port(),
                    port => port,
                };
                Some(Some(PeerRecord {
                    external: SocketAddrV4::new(*from.ip(), port),
                    ..*claimed
                }))
            }
            (Opening::Call(_), Message::Deny { .. } | Message::Quit) => None,
            (Opening::Call(_), _) => Some(None),
            // Without an introduction there is no key to answer with.
            (Opening::Answer { .. }, _) => None,
        }
    }

    /// Answer a request, if the message is one.
    fn answer(&self, message: &Message, out: &mut Outbox) -> Option<()> {
        match message {
            Message::HeaderWanted => match self.shared.header() {
                Some(header) => out.push(header),
                None => Some(()),
            },
            Message::MapWanted => match self.shared.map(self.channel, self.seen_as) {
                Some(map) => out.push(map),
                None => Some(()),
            },
            Message::PeersWanted => out.push(self.peer_list(wire::MAX_LISTED)),
            Message::StatisticsWanted => out.push(self.shared.statistics(self.channel)),
            Message::BlocksWanted(wanted) => {
                self.traffic.asked.store(true, Relaxed);
                out.uploads.retain(|id| *id >= wanted.window_start);
                let mut declined = 0;
                for id in wanted.blocks() {
                    if out.is_queued(id) {
                        continue;
                    }
                    match self.shared.block(id) {
                        Some(_) if out.uploads.len() < MAX_UPLOADS => {
                            out.uploads.push_back(id);
                        }
                        // The rest of an absurd request goes unanswered.
                        _ if declined < MAX_UPLOADS => {
                            declined += 1;
                            out.push(wire::unavailable(id))?;
                        }
                        _ => break,
                    }
                }
                Some(())
            }
            _ => Some(()),
        }
    }

    fn peer_list(&self, most: usize) -> Vec<u8> {
        self.shared.peer_list(self.channel, self.key, most)
    }

    async fn emit(&self, event: Event) -> Option<()> {
        self.events.send((self.key, event)).await.ok()
    }
}

/// Rebuilds requested blocks. Every transport keeps a block's fragments in order, so each fragment must
/// start exactly where the last one ended; anything else is a protocol error. Memory therefore
/// follows bytes received, never an advertised size.
#[derive(Default)]
struct Assembler {
    wanted: Vec<u32>,
    /// Live peers send one block at a time.
    current: Option<(u32, usize, BytesMut)>,
}

impl Assembler {
    fn want(&mut self, ids: &[u32]) {
        for id in ids {
            if !self.wanted.contains(id) {
                self.wanted.push(*id);
            }
        }
        let excess = self.wanted.len().saturating_sub(MAX_WANTED);
        self.wanted.drain(..excess);
    }

    /// Whether `id` was wanted.
    fn forget(&mut self, id: u32) -> bool {
        let before = self.wanted.len();
        self.wanted.retain(|wanted| *wanted != id);
        self.wanted.len() != before
    }

    fn first(&mut self, id: u32, size: u32, media: &[u8]) -> Result<Option<Event>, Malformed> {
        let size = size as usize;
        if size > MAX_BLOCK {
            return Err(Malformed);
        }
        self.current = None;
        if !self.wanted.contains(&id) {
            return Ok(None);
        }
        let mut data = BytesMut::with_capacity(size.min(INITIAL_BLOCK));
        data.extend_from_slice(media);
        self.current = Some((id, size, data));
        Ok(self.complete())
    }

    fn more(&mut self, id: u32, offset: u32, media: &[u8]) -> Result<Option<Event>, Malformed> {
        match &mut self.current {
            Some((current, size, data)) if *current == id => {
                if offset as usize != data.len() || media.len() > *size - data.len() {
                    return Err(Malformed);
                }
                data.extend_from_slice(media);
                Ok(self.complete())
            }
            // The rest of a block that was not wanted.
            _ => Ok(None),
        }
    }

    fn complete(&mut self) -> Option<Event> {
        let (id, _, data) = self
            .current
            .take_if(|(_, size, data)| data.len() == *size)?;
        self.forget(id);
        Some(Event::Block {
            id,
            media: data.freeze(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn block(event: Result<Option<Event>, Malformed>) -> Option<(u32, Vec<u8>)> {
        match event.unwrap()? {
            Event::Block { id, media } => Some((id, media.to_vec())),
            _ => panic!("expected a block"),
        }
    }

    #[test]
    fn joins_fragments_and_completes_once() {
        let mut blocks = Assembler::default();
        blocks.want(&[7, 8]);
        assert!(block(blocks.first(7, 5, b"ab")).is_none());
        assert!(block(blocks.more(7, 2, b"c")).is_none());
        assert_eq!(block(blocks.more(7, 3, b"de")), Some((7, b"abcde".into())));
        assert!(block(blocks.more(7, 5, b"")).is_none());
        assert_eq!(block(blocks.first(8, 2, b"xy")), Some((8, b"xy".into())));
        assert!(blocks.wanted.is_empty());
    }

    #[test]
    fn a_missing_middle_fragment_never_completes_a_block() {
        let mut blocks = Assembler::default();
        blocks.want(&[7]);
        assert!(block(blocks.first(7, 6, b"ab")).is_none());
        // The original player would call this block complete.
        assert!(blocks.more(7, 4, b"ef").is_err());
    }

    #[test]
    fn rejects_overlong_and_oversized_blocks() {
        let mut blocks = Assembler::default();
        blocks.want(&[7]);
        assert!(blocks.first(7, MAX_BLOCK as u32 + 1, b"").is_err());
        assert!(block(blocks.first(7, 3, b"ab")).is_none());
        assert!(blocks.more(7, 2, b"cd").is_err());
    }

    #[test]
    fn ignores_blocks_that_were_not_requested() {
        let mut blocks = Assembler::default();
        assert!(block(blocks.first(7, 2, b"ab")).is_none());
        assert!(block(blocks.more(7, 0, b"ab")).is_none());
        assert!(!blocks.forget(7));
    }

    #[test]
    fn window_lookups_stay_in_bounds() {
        let window = Window {
            start: u32::MAX - 1,
            blocks: vec![(true, true); 4],
        };
        assert!(!window.has(0) && !window.has(u32::MAX - 2));
        assert!(window.has(u32::MAX));
        assert_eq!(window.available().count(), 0, "reserved ids");
    }

    /// Players take a peer list for a refusal unless a map came first.
    #[tokio::test(start_paused = true)]
    async fn greets_a_caller_with_the_map_before_the_list() {
        let identity = |last: u8| wire::Identity {
            peer_id: [last; 8],
            user_id: [0; 8],
            ip: [10, 0, 0, last].into(),
            port: 5000 + u16::from(last),
            external: SocketAddrV4::new([198, 51, 100, last].into(), 4000),
            link_type: wire::LINK_NAT,
        };
        let shared = Arc::new(Shared::new(identity(1), None, crate::testing::fake(vec![])));
        shared.set_window(1000, 112);
        let (events, mut incoming) = mpsc::channel(8);
        let (_requests, receiver) = mpsc::channel(1);
        let session = Session {
            key: 1,
            channel: 11,
            shared,
            traffic: Arc::default(),
            me: identity(1),
            opening: Opening::Answer {
                from: SocketAddrV4::new([203, 0, 113, 9].into(), 4100),
                full: false,
            },
            room: TCP_MESSAGE,
            seen_as: None,
            events,
            requests: receiver,
        };
        let (mut caller, ours) = tokio::io::duplex(64 * 1024);
        tokio::spawn(session.run(Box::new(ours)));
        let mut hello = wire::connect(11, &identity(2));
        wire::scramble(&mut hello, wire::scramble_key(5001));
        caller.write_all(&hello).await.unwrap();
        let mut kinds = Vec::new();
        for _ in 0..4 {
            let len = caller.read_u16().await.unwrap();
            let mut body = vec![0; usize::from(len) - 2];
            caller.read_exact(&mut body).await.unwrap();
            kinds.push(body[1] ^ wire::scramble_key(5002));
        }
        assert_eq!(kinds, [0x01, 0x29, 0x16, 0x1c]);
        // Others are told where the connection came from, not what the caller claims.
        let Some((1, Event::Accepted(record))) = incoming.recv().await else {
            panic!()
        };
        assert_eq!(record.external.ip().octets(), [203, 0, 113, 9]);
    }

    #[tokio::test]
    async fn queued_uploads_hold_no_evicted_media_and_count_once_written() {
        let upload = crate::Upload {
            retention: Duration::from_secs(1),
            max_bytes: 1 << 20,
            max_inbound: tokio::sync::watch::channel(0).1,
        };
        let transport = crate::testing::fake(vec![]);
        let shared = Shared::new(Identity::random(), Some(upload), transport);
        shared.counters.block_ms.store(1000, Relaxed);
        let evicted = Bytes::from(vec![1; 5000]);
        shared.keep(1, evicted.clone(), false);
        let mut out = Outbox {
            key: 0,
            room: TCP_MESSAGE,
            buffer: Vec::new(),
            written: 0,
            uploads: [1, 9].into(),
            sending: None,
            offset: 0,
            media: (0, 0),
            moving_at: Instant::now(),
            mapped: true,
            unserved: Some([1; 8]),
            traffic: Arc::default(),
            queued: 0,
        };
        shared.keep(9, vec![2; 5000].into(), false);
        assert!(evicted.is_unique());
        out.refill(&shared);
        let first = wire::parse(&out.buffer[..13]);
        assert_eq!(first, Ok(Message::Unavailable { block: 1 }));
        let counted = || {
            let counters = &shared.counters;
            let served = counters.peers_served.load(Relaxed);
            (counters.uploaded.load(Relaxed), served)
        };
        out.wrote(13, &shared);
        assert_eq!(counted(), (0, 0), "no media yet");
        out.push(wire::unavailable(3)).unwrap();
        // Everything but the message behind the media.
        let rest = out.buffer.len() - 13;
        out.wrote(1000, &shared);
        let (partly, served) = counted();
        assert!((900..=1000).contains(&partly) && served == 1, "{partly}");
        out.wrote(rest - 1000 - 1, &shared);
        assert_eq!(counted(), (4999, 1));
        out.wrote(1, &shared);
        out.wrote(13, &shared);
        assert_eq!(counted(), (5000, 1));
        assert_eq!(out.traffic.uploaded.load(Relaxed), 5000);

        shared.add_served([1; 8]);
        shared.add_served([1; 8]);
        assert_eq!(shared.counters.peers_served.load(Relaxed), 1);
    }

    /// Receive-path throughput: `cargo test --release --locked -p tvbus
    /// receive_measurement -- --ignored --nocapture`.
    #[test]
    #[ignore = "benchmark"]
    fn receive_measurement() {
        const BLOCK: usize = 120_000;
        const ROUNDS: usize = 5_000;
        let mut messages: Vec<Vec<u8>> = Vec::new();
        let mut at = 0;
        while at < BLOCK {
            let (head, room) = if at == 0 { (13, 1427) } else { (12, 1428) };
            let len = room.min(BLOCK - at);
            let mut message = vec![0; head];
            message[..2].copy_from_slice(&((head + len) as u16).to_be_bytes());
            message[2] = 1;
            message[3] = if at == 0 { 0x3d } else { 0x3e };
            message[7] = 7;
            if at == 0 {
                message[8..12].copy_from_slice(&(BLOCK as u32).to_be_bytes());
            } else {
                message[8..11].copy_from_slice(&(at as u32).to_be_bytes()[1..]);
            }
            message.resize(head + len, 0x47);
            messages.push(message);
            at += len;
        }
        let mut blocks = Assembler::default();
        let began = std::time::Instant::now();
        let mut done = 0;
        for _ in 0..ROUNDS {
            blocks.want(&[7]);
            for message in &mut messages {
                // Twice, so the message is clear again: the real cost is once.
                wire::scramble(std::hint::black_box(message), 0x5a);
                wire::scramble(std::hint::black_box(message), 0x5a);
                let event = match wire::parse(std::hint::black_box(message)).unwrap() {
                    Message::First { block, size, media } => blocks.first(block, size, media),
                    Message::More {
                        block,
                        offset,
                        media,
                    } => blocks.more(block, offset, media),
                    _ => unreachable!(),
                };
                done += usize::from(event.unwrap().is_some());
            }
        }
        assert_eq!(done, ROUNDS);
        let rate = (BLOCK * ROUNDS) as f64 / began.elapsed().as_secs_f64() / 1e6;
        println!("{rate:.0} MB/s");
    }

    /// Serving throughput: `cargo test --release --locked -p tvbus serving_measurement --
    /// --ignored --nocapture`.
    #[tokio::test]
    #[ignore = "benchmark"]
    async fn serving_measurement() {
        const BLOCK: usize = 120_000;
        const ROUNDS: usize = 20_000;
        let upload = crate::Upload {
            retention: Duration::from_secs(1),
            max_bytes: 1 << 20,
            max_inbound: tokio::sync::watch::channel(0).1,
        };
        let transport = crate::testing::fake(vec![]);
        let shared = Shared::new(Identity::random(), Some(upload), transport);
        shared.keep(1, vec![0x47; BLOCK].into(), false);
        let mut out = Outbox {
            key: 0x5a,
            room: TCP_MESSAGE,
            buffer: Vec::new(),
            written: 0,
            uploads: VecDeque::new(),
            sending: None,
            offset: 0,
            media: (0, 0),
            moving_at: Instant::now(),
            mapped: true,
            unserved: Some([1; 8]),
            traffic: Arc::default(),
            queued: 0,
        };
        let began = std::time::Instant::now();
        for _ in 0..ROUNDS {
            out.uploads.push_back(1);
            while !out.uploads.is_empty() || out.sending.is_some() || !out.is_empty() {
                out.refill(&shared);
                // As much as a socket takes at once.
                let len = (out.buffer.len() - out.written).min(TCP_MESSAGE);
                std::hint::black_box(&out.buffer[out.written..]);
                out.wrote(len, &shared);
            }
        }
        let uploaded = shared.counters.uploaded.load(Relaxed);
        assert_eq!(uploaded, (BLOCK * ROUNDS) as u64);
        let rate = uploaded as f64 / began.elapsed().as_secs_f64() / 1e6;
        println!("{rate:.0} MB/s");
    }
}
