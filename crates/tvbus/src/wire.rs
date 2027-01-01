//! Peer messages. Layouts are those of protocol note 77; integers are big-endian.

use std::net::{Ipv4Addr, SocketAddrV4};

/// The player version this client identifies as. It decides which map layout peers send.
pub const VERSION: u16 = 651;
/// The value official players use for "TCP only".
pub const LINK_TCP_ONLY: u16 = 82;
/// Behind a NAT that gives every peer the same mapping, and one that does not. Players add
/// [`LINK_TCP`] once they have seen an inbound TCP connection.
pub(crate) const LINK_NAT: u16 = 0x51;
pub(crate) const LINK_SYMMETRIC_NAT: u16 = 0x50;
const LINK_UDP: u16 = 1;
pub(crate) const LINK_TCP: u16 = 2;
const LINK_KCP: u16 = 4;
/// Not reachable at all, whatever the low bits say.
const LINK_UNREACHABLE: u16 = 0x60;
/// Block ids from here up are reserved for system-channel data.
pub const RESERVED_BLOCKS: u32 = 0xffff_fff0;
/// Real windows are 112 blocks.
pub const MAX_WINDOW: usize = 4096;
/// Most peers in a list that this client sends.
pub(crate) const MAX_LISTED: usize = 40;
const HEADER_MARKER: &[u8; 16] = b"key8482765976534";

/// How this client introduces itself.
#[derive(Clone, Copy)]
pub(crate) struct Identity {
    pub peer_id: [u8; 8],
    pub user_id: [u8; 8],
    /// The local address to report, and the port that selects our scrambling key.
    pub ip: Ipv4Addr,
    pub port: u16,
    /// How others can reach us. Changes once peers have told us our address.
    pub external: SocketAddrV4,
    pub link_type: u16,
}

impl Identity {
    /// Official players put most of the public address in the peer id and report the local
    /// one; this client sends neither. The broker still sees the connection's source address,
    /// and peers over UDP get the public one, as they need it to reach us.
    pub fn random() -> Self {
        let mut peer_id: [u8; 8] = rand::random();
        peer_id[2] &= 0x7f;
        let [a, b]: [u8; 2] = rand::random();
        let ip = [10, 0, 0, 2].into();
        // Without a socket the port only selects the key that peers scramble with.
        let port = rand::random_range(10_000..60_000);
        Self {
            peer_id,
            user_id: [a, b, 0, 0, 0, 0, 0, 0],
            ip,
            port,
            external: SocketAddrV4::new(ip, port),
            link_type: LINK_TCP_ONLY,
        }
    }
}

/// A peer offered by the broker or by another peer. `Debug` hides it.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct PeerRecord {
    pub id: [u8; 8],
    pub external: SocketAddrV4,
    /// Selects the scrambling key for messages sent to this peer.
    pub internal_port: u16,
    pub internal_ip: Ipv4Addr,
    pub link_type: u16,
    /// Can announce us to this peer, which opens its NAT.
    pub relay: Option<SocketAddrV4>,
}

/// A datagram transport.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Datagrams {
    Enet,
    Kcp,
}

impl PeerRecord {
    /// Whether any transport leads to this peer, the way players decide it.
    pub(crate) fn reachable(&self) -> bool {
        self.link_type & 0xf0 != LINK_UNREACHABLE
            && self.external.port() != 0
            && (self.link_type & 0x0f != 0 || self.relay.is_some())
    }

    pub(crate) fn accepts_tcp(&self) -> bool {
        self.link_type & LINK_TCP != 0
    }

    pub(crate) fn datagrams(&self) -> Option<Datagrams> {
        if self.link_type & LINK_KCP != 0 {
            Some(Datagrams::Kcp)
        } else if self.link_type & LINK_UDP != 0 || self.relay.is_some() {
            Some(Datagrams::Enet)
        } else {
            None
        }
    }
}

impl std::fmt::Debug for PeerRecord {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PeerRecord").finish_non_exhaustive()
    }
}

/// The one-byte XOR key for messages received on `internal_port`.
pub fn scramble_key(internal_port: u16) -> u8 {
    let [high, low] = internal_port.to_be_bytes();
    high.wrapping_add(low)
}

/// Scramble or unscramble a whole message. The length field stays clear.
pub fn scramble(message: &mut [u8], key: u8) {
    if let Some(body) = message.get_mut(2..) {
        body.iter_mut().for_each(|byte| *byte ^= key);
    }
}

/// A received message, borrowing from the unscrambled bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Message<'a> {
    /// A caller introducing itself. The record's address is the one it claims.
    Connect {
        channel: u32,
        from: PeerRecord,
        version: u16,
    },
    Accept {
        channel_low: u32,
        version: u16,
    },
    Deny {
        reason: u32,
    },
    Quit,
    Peers(PeerList<'a>),
    /// `body` is everything after the message header, to pass on unchanged.
    StreamHeader {
        media_type: u32,
        block_ms: u32,
        body: &'a [u8],
    },
    Map(Map<'a>),
    PeersWanted,
    HeaderWanted,
    MapWanted,
    StatisticsWanted,
    BlocksWanted(Wanted<'a>),
    /// The first fragment. `size` is the whole block's media length.
    First {
        block: u32,
        size: u32,
        media: &'a [u8],
    },
    /// The peer cannot supply this block.
    Unavailable {
        block: u32,
    },
    More {
        block: u32,
        offset: u32,
        media: &'a [u8],
    },
    Other(u8),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Malformed;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeerList<'a>(&'a [[u8; 28]]);

impl PeerList<'_> {
    pub fn iter(&self) -> impl Iterator<Item = PeerRecord> + '_ {
        self.0.iter().map(|record| {
            let mut id = [0; 8];
            id.copy_from_slice(&record[..8]);
            let ip = ip_at(record, 8);
            let relay = ip_at(record, 22);
            let relay = SocketAddrV4::new(relay, u16_at(record, 26));
            PeerRecord {
                id,
                external: SocketAddrV4::new(ip, u16_at(record, 12)),
                internal_ip: ip_at(record, 14),
                internal_port: u16_at(record, 18),
                link_type: u16_at(record, 20),
                relay: usable(relay).then_some(relay),
            }
        })
    }
}

/// A version 2 availability map: two bits per block, first block highest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Map<'a> {
    pub channel: u32,
    pub start: u32,
    /// Our address as the sender sees it. Only sent over ENet.
    pub seen_as: Option<SocketAddrV4>,
    bits: &'a [u8],
}

impl Map<'_> {
    /// `(available, keyframe)` for each block from `start`.
    pub fn blocks(&self) -> impl Iterator<Item = (bool, bool)> + '_ {
        self.bits.iter().flat_map(|byte| {
            [6, 4, 2, 0].map(|shift| {
                let pair = byte >> shift;
                (pair & 1 != 0, pair & 2 != 0)
            })
        })
    }
}

/// A request for whole blocks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Wanted<'a> {
    first: u32,
    /// The requester no longer needs anything older.
    pub window_start: u32,
    bitmap: &'a [u8],
}

impl Wanted<'_> {
    pub fn blocks(&self) -> impl Iterator<Item = u32> + '_ {
        let bits = self.bitmap.iter().take(MAX_WINDOW / 8).enumerate();
        bits.flat_map(|(at, byte)| (0..8).map(move |bit| (at * 8 + bit, byte >> bit & 1 != 0)))
            .filter(|(_, wanted)| *wanted)
            .filter_map(|(offset, _)| self.first.checked_add(offset as u32))
    }
}

/// The total length of the message at the start of `data`, once its length field is there.
pub fn message_len(data: &[u8]) -> Result<Option<usize>, Malformed> {
    let [high, low, ..] = data else {
        return Ok(None);
    };
    match usize::from(u16::from_be_bytes([*high, *low])) {
        0..4 => Err(Malformed),
        len => Ok(Some(len)),
    }
}

/// Parse one complete, unscrambled message.
pub fn parse(message: &[u8]) -> Result<Message<'_>, Malformed> {
    if message_len(message)? != Some(message.len()) {
        return Err(Malformed);
    }
    let need = |len: usize| (message.len() >= len).then_some(()).ok_or(Malformed);
    Ok(match message[3] {
        0x05 => {
            need(48)?;
            let mut id = [0; 8];
            id.copy_from_slice(&message[8..16]);
            Message::Connect {
                channel: u32_at(message, 4),
                from: PeerRecord {
                    id,
                    external: SocketAddrV4::new(ip_at(message, 16), u16_at(message, 20)),
                    internal_ip: ip_at(message, 22),
                    internal_port: u16_at(message, 26),
                    link_type: u16_at(message, 28),
                    relay: None,
                },
                version: u16_at(message, 36),
            }
        }
        0x14 | 0x15 => Message::PeersWanted,
        0x1c => Message::HeaderWanted,
        0x28 => Message::MapWanted,
        0x2a => Message::StatisticsWanted,
        0x3c => {
            need(12)?;
            Message::BlocksWanted(Wanted {
                first: u32_at(message, 4),
                window_start: u32_at(message, 8),
                bitmap: &message[12..],
            })
        }
        0x01 => {
            need(20)?;
            Message::Accept {
                channel_low: u32_at(message, 8) & 0x00ff_ffff,
                version: u16_at(message, 4),
            }
        }
        0x02 => {
            need(8)?;
            Message::Deny {
                reason: u32_at(message, 4),
            }
        }
        0x06 => Message::Quit,
        0x16 => {
            need(14)?;
            let (records, []) = message[14..].as_chunks::<28>() else {
                return Err(Malformed);
            };
            Message::Peers(PeerList(records))
        }
        0x1d | 0x2d => {
            need(28)?;
            Message::StreamHeader {
                media_type: u32_at(message, 4),
                block_ms: u32_at(message, 16),
                body: &message[4..],
            }
        }
        // Peers choose the layout from our version, so only version 2 is expected.
        0x29 if message[2] == 2 => {
            need(34)?;
            let bits = &message[34..];
            if bits.len() * 4 > MAX_WINDOW {
                return Err(Malformed);
            }
            Message::Map(Map {
                channel: u32_at(message, 4),
                start: u32_at(message, 8),
                seen_as: Some(SocketAddrV4::new(ip_at(message, 28), u16_at(message, 32)))
                    .filter(|address| usable(*address)),
                bits,
            })
        }
        0x3d => {
            need(13)?;
            let block = u32_at(message, 4);
            let media = &message[13..];
            match u32_at(message, 8) {
                u32::MAX => Message::Unavailable { block },
                // An empty block; players discard any payload.
                0 => Message::First {
                    block,
                    size: 0,
                    media: &[],
                },
                size if media.len() as u64 > u64::from(size) => return Err(Malformed),
                size => Message::First { block, size, media },
            }
        }
        0x3e => {
            need(12)?;
            Message::More {
                block: u32_at(message, 4),
                offset: u32_at(message, 7) & 0x00ff_ffff,
                media: &message[12..],
            }
        }
        other => Message::Other(other),
    })
}

fn u16_at(data: &[u8], at: usize) -> u16 {
    u16::from_be_bytes([data[at], data[at + 1]])
}

fn u32_at(data: &[u8], at: usize) -> u32 {
    u32::from_be_bytes([data[at], data[at + 1], data[at + 2], data[at + 3]])
}

fn ip_at(data: &[u8], at: usize) -> Ipv4Addr {
    Ipv4Addr::new(data[at], data[at + 1], data[at + 2], data[at + 3])
}

/// Players send zeros for an address they do not know.
pub(crate) fn usable(address: SocketAddrV4) -> bool {
    !address.ip().is_unspecified() && address.port() != 0
}

fn frame(version: u8, kind: u8, body: &[&[u8]]) -> Vec<u8> {
    let len = 4 + body.iter().map(|part| part.len()).sum::<usize>();
    let len = u16::try_from(len).expect("messages sent by this client are small");
    let mut out = Vec::with_capacity(usize::from(len));
    out.extend(len.to_be_bytes());
    out.extend([version, kind]);
    body.iter().for_each(|part| out.extend(*part));
    out
}

/// Bytes 4:38, shared by `05` and `1c`.
fn introduction(channel: u32, me: &Identity) -> [u8; 34] {
    let mut out = [0; 34];
    out[..4].copy_from_slice(&channel.to_be_bytes());
    out[4..12].copy_from_slice(&me.peer_id);
    let internal = SocketAddrV4::new(me.ip, me.port);
    for (at, address) in [(12, me.external), (18, internal)] {
        out[at..at + 4].copy_from_slice(&address.ip().octets());
        out[at + 4..at + 6].copy_from_slice(&address.port().to_be_bytes());
    }
    out[24..26].copy_from_slice(&me.link_type.to_be_bytes());
    out[32..].copy_from_slice(&VERSION.to_be_bytes());
    out
}

pub(crate) fn connect(channel: u32, me: &Identity) -> Vec<u8> {
    const ROLE_PEER: [u8; 8] = [2, 0, 0, 0, 0, 0, 0, 0];
    frame(
        1,
        0x05,
        &[&introduction(channel, me), &me.user_id, &ROLE_PEER],
    )
}

pub(crate) fn header_request(channel: u32, me: &Identity) -> Vec<u8> {
    frame(1, 0x1c, &[&introduction(channel, me), HEADER_MARKER])
}

pub(crate) fn quit(channel: u32, me: &Identity) -> Vec<u8> {
    frame(1, 0x06, &[&channel.to_be_bytes(), &me.peer_id, &[0; 8]])
}

pub(crate) fn accept(channel: u32, me: &Identity) -> Vec<u8> {
    let mut body = [0; 8];
    body[..2].copy_from_slice(&VERSION.to_be_bytes());
    body[3] = 9;
    // The role flags are zero for a player, and the channel has only 24 bits here.
    body[5..].copy_from_slice(&channel.to_be_bytes()[1..]);
    frame(1, 0x01, &[&body, &me.peer_id])
}

pub(crate) fn deny_other_channel() -> Vec<u8> {
    frame(1, 0x02, &[&2u32.to_be_bytes(), &[0; 4]])
}

pub(crate) fn peer_list<'a>(channel: u32, peers: impl Iterator<Item = &'a PeerRecord>) -> Vec<u8> {
    let mut records = Vec::new();
    for peer in peers.take(MAX_LISTED) {
        records.extend(peer.id);
        records.extend(peer.external.ip().octets());
        records.extend(peer.external.port().to_be_bytes());
        records.extend(peer.internal_ip.octets());
        records.extend(peer.internal_port.to_be_bytes());
        records.extend(peer.link_type.to_be_bytes());
        records.extend([0; 6]);
    }
    frame(1, 0x16, &[&channel.to_be_bytes(), &[0; 6], &records])
}

/// Pass on a stream header, whose body came from another peer.
pub(crate) fn stream_header(body: &[u8]) -> Vec<u8> {
    frame(1, 0x1d, &[body])
}

/// What our availability map says besides the blocks.
#[derive(Clone, Copy, Default)]
pub(crate) struct Summary {
    pub peers: u16,
    pub uptime_secs: u32,
    /// Bytes per second.
    pub upload_rate: u32,
    pub peak_upload_rate: u32,
    /// The receiver's address, if a datagram transport showed it to us.
    pub seen_as: Option<SocketAddrV4>,
}

/// Our availability map: `(available, keyframe)` for each block from `start`.
pub(crate) fn map(
    channel: u32,
    start: u32,
    blocks: impl ExactSizeIterator<Item = (bool, bool)>,
    summary: &Summary,
) -> Vec<u8> {
    let mut bits = vec![0; blocks.len().div_ceil(4)];
    for (index, (available, keyframe)) in blocks.enumerate() {
        let pair = u8::from(available) | u8::from(keyframe) << 1;
        bits[index / 4] |= pair << (6 - 2 * (index % 4));
    }
    let mut fixed = [0; 30];
    fixed[..4].copy_from_slice(&channel.to_be_bytes());
    fixed[4..8].copy_from_slice(&start.to_be_bytes());
    fixed[10..12].copy_from_slice(&summary.peers.to_be_bytes());
    let bit_rates = [summary.peak_upload_rate, summary.upload_rate].map(|r| r.saturating_mul(8));
    fixed[12..16].copy_from_slice(&bit_rates[0].to_be_bytes());
    fixed[16..20].copy_from_slice(&bit_rates[1].to_be_bytes());
    fixed[20..24].copy_from_slice(&summary.uptime_secs.to_be_bytes());
    if let Some(address) = summary.seen_as {
        fixed[24..28].copy_from_slice(&address.ip().octets());
        fixed[28..].copy_from_slice(&address.port().to_be_bytes());
    }
    frame(2, 0x29, &[&fixed, &bits])
}

/// Totals for a `2b` message, in bytes and bytes per second.
#[derive(Clone, Copy, Default)]
pub(crate) struct Totals {
    pub upload_rate: u32,
    pub download_rate: u32,
    pub uploaded: u64,
    pub downloaded: u64,
    pub peak_upload_rate: u32,
    pub peak_download_rate: u32,
    pub buffered_blocks: u32,
}

pub(crate) fn statistics(channel: u32, peers: u16, totals: &Totals) -> Vec<u8> {
    let [high, low] = VERSION.to_be_bytes();
    let [peers_high, peers_low] = peers.to_be_bytes();
    let words = [
        totals.upload_rate,
        totals.download_rate,
        (totals.uploaded >> 16) as u32,
        (totals.downloaded >> 16) as u32,
        totals.peak_upload_rate,
        totals.peak_download_rate,
        totals.buffered_blocks.min(100),
    ];
    let words = words.map(u32::to_be_bytes);
    let versions = [high, low, high, low, peers_high, peers_low, 0, 0];
    frame(
        1,
        0x2b,
        &[&channel.to_be_bytes(), &versions, words.as_flattened()],
    )
}

/// Tell a requester that we do not have `block`.
pub(crate) fn unavailable(block: u32) -> Vec<u8> {
    frame(
        1,
        0x3d,
        &[&block.to_be_bytes(), &[0xff, 0xff, 0xff, 0xff, 0]],
    )
}

/// Append the fragment of `media` that starts at `offset`, as a message of at most `room`
/// bytes scrambled with `key`. Returns where the next fragment starts. Blocks must be shorter
/// than 16 MiB, which is all that the offset field can address.
pub(crate) fn put_fragment(
    out: &mut Vec<u8>,
    block: u32,
    media: &[u8],
    offset: usize,
    room: usize,
    key: u8,
) -> usize {
    let head = if offset == 0 { 13 } else { 12 };
    let end = media.len().min(offset + room - head);
    let at = out.len();
    out.extend(((head + end - offset) as u16).to_be_bytes());
    out.extend([1, if offset == 0 { 0x3d } else { 0x3e }]);
    out.extend(block.to_be_bytes());
    if offset == 0 {
        out.extend((media.len() as u32).to_be_bytes());
    } else {
        out.extend(&(offset as u32).to_be_bytes()[1..]);
    }
    out.push(0);
    out.extend_from_slice(&media[offset..end]);
    scramble(&mut out[at..], key);
    end
}

/// Request whole blocks. `ids` must be ascending and lie within `window` blocks of the first;
/// ids beyond that are left out.
pub(crate) fn block_request(ids: &[u32], window_start: u32, window: usize) -> Vec<u8> {
    let first = ids.first().copied().unwrap_or(window_start);
    let mut bitmap = vec![0u8; window.div_ceil(8)];
    for id in ids {
        let bit = id.wrapping_sub(first) as usize;
        if let Some(byte) = bitmap.get_mut(bit / 8) {
            *byte |= 1 << (bit % 8);
        }
    }
    frame(
        1,
        0x3c,
        &[&first.to_be_bytes(), &window_start.to_be_bytes(), &bitmap],
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn unhex(text: &str) -> Vec<u8> {
        hex::decode(text.replace(' ', "")).unwrap()
    }

    fn me() -> Identity {
        Identity {
            peer_id: [1, 2, 3, 4, 5, 6, 7, 8],
            user_id: [0xaa, 0xbb, 0, 0, 0, 0, 0, 0],
            ip: [198, 51, 100, 20].into(),
            port: 5000,
            external: "192.0.2.10:4000".parse().unwrap(),
            link_type: 81,
        }
    }

    fn empty_map(channel: u32, start: u32, blocks: usize) -> Vec<u8> {
        map(
            channel,
            start,
            vec![(false, false); blocks].into_iter(),
            &Summary::default(),
        )
    }

    #[test]
    fn sent_messages_match_the_note_vectors() {
        assert_eq!(
            connect(11, &me()),
            unhex(
                "00360105 0000000b 01020304 05060708 c000020a 0fa0 c6336414 1388 0051 \
                 000000000000 028b aabb0000 00000000 02 00 000000000000"
            )
        );
        assert_eq!(
            header_request(11, &me()),
            unhex(
                "0036011c 0000000b 01020304 05060708 c000020a 0fa0 c6336414 1388 0051 \
                 000000000000 028b 6b657938 34383237 36353937 36353334"
            )
        );
        let mut request = unhex("001a013c 000003e8 000003e8 0902");
        request.resize(26, 0);
        assert_eq!(block_request(&[1000, 1003, 1009], 1000, 112), request);
        assert_eq!(
            quit(11, &me()),
            unhex("00180106 0000000b 01020304 05060708 00000000 00000000")
        );
    }

    #[test]
    fn scrambling_matches_the_note_vector() {
        let mut message = connect(11, &me());
        assert_eq!(scramble_key(5100), 0xff);
        scramble(&mut message, scramble_key(5100));
        assert_eq!(message[..8], unhex("0036 fefa fffffff4"));
    }

    #[test]
    fn parses_the_note_vectors() {
        assert_eq!(
            parse(&unhex("00140101 028b 0009 00 00000b 01020304 05060708")),
            Ok(Message::Accept {
                channel_low: 11,
                version: 651
            })
        );
        assert_eq!(
            parse(&unhex("000c0102 00000002 00000000")),
            Ok(Message::Deny { reason: 2 })
        );
        let list = unhex(
            "002a0116 0000000b 000000000000 \
             11121314 15161718 c000021e 1004 c6336428 13ec 0051 000000000000",
        );
        let Ok(Message::Peers(peers)) = parse(&list) else {
            panic!()
        };
        let peers: Vec<_> = peers.iter().collect();
        assert_eq!(peers.len(), 1);
        assert_eq!(peers[0].external, "192.0.2.30:4100".parse().unwrap());
        assert_eq!(peers[0].internal_port, 5100);
        assert_eq!(peers[0].internal_ip, Ipv4Addr::new(198, 51, 100, 40));
        assert!(!peers[0].accepts_tcp() && peers[0].reachable());
        assert_eq!(peers[0].datagrams(), Some(Datagrams::Enet));

        let mut header =
            unhex("0038011d 0000000b 00030d40 000186a0 00000fa0 0064 0070 000003e8 000000bc");
        header.resize(56, 0);
        assert_eq!(
            parse(&header),
            Ok(Message::StreamHeader {
                media_type: 11,
                block_ms: 4000,
                body: &header[4..],
            })
        );
        let mut first = unhex("0071013d 000003e8 000000bc 00");
        first.resize(113, 7);
        assert_eq!(
            parse(&first),
            Ok(Message::First {
                block: 1000,
                size: 188,
                media: &[7; 100]
            })
        );
        let mut more = unhex("0064013e 000003e8 000064 00");
        more.resize(100, 7);
        assert_eq!(
            parse(&more),
            Ok(Message::More {
                block: 1000,
                offset: 100,
                media: &[7; 88]
            })
        );
    }

    #[test]
    fn answers_match_the_note_vectors() {
        assert_eq!(
            accept(11, &me()),
            unhex("00140101 028b 0009 00 00000b 01020304 05060708")
        );
        assert_eq!(deny_other_channel(), unhex("000c0102 00000002 00000000"));
        let list = unhex(
            "002a0116 0000000b 000000000000 \
             11121314 15161718 c000021e 1004 c6336428 13ec 0051 000000000000",
        );
        let Ok(Message::Peers(peers)) = parse(&list) else {
            panic!()
        };
        let peers: Vec<_> = peers.iter().collect();
        assert_eq!(peer_list(11, peers.iter()), list);

        let sent = connect(11, &me());
        let Ok(Message::Connect {
            channel: 11,
            from,
            version: VERSION,
        }) = parse(&sent)
        else {
            panic!()
        };
        assert_eq!((from.id, from.external), (me().peer_id, me().external));
        assert_eq!((from.internal_ip, from.internal_port), (me().ip, 5000));
        let request = block_request(&[1000, 1003, 1009], 990, 112);
        let Ok(Message::BlocksWanted(wanted)) = parse(&request) else {
            panic!()
        };
        assert_eq!(wanted.window_start, 990);
        assert_eq!(wanted.blocks().collect::<Vec<_>>(), [1000, 1003, 1009]);
        assert_eq!(statistics(11, 3, &Totals::default()).len(), 44);
    }

    #[test]
    fn fragments_match_the_note_sizes() {
        for (len, ends) in [
            (1187, vec![1187]),
            (1188, vec![1187, 1188]),
            (2375, vec![1187, 2375]),
            (2376, vec![1187, 2375, 2376]),
        ] {
            let media: Vec<u8> = (0..len).map(|at| at as u8).collect();
            let (mut offset, mut found) = (0, Vec::new());
            while offset < media.len() {
                let mut message = Vec::new();
                let next = put_fragment(&mut message, 1000, &media, offset, 1200, 0x5a);
                scramble(&mut message, 0x5a);
                let part = match parse(&message).unwrap() {
                    Message::First {
                        block: 1000,
                        size,
                        media: part,
                    } => {
                        assert_eq!((size, offset), (len, 0));
                        part
                    }
                    Message::More {
                        block: 1000,
                        offset: at,
                        media: part,
                    } => {
                        assert_eq!(at as usize, offset);
                        part
                    }
                    other => panic!("{other:?}"),
                };
                assert_eq!(part, &media[offset..next]);
                found.push(next);
                offset = next;
            }
            assert_eq!(found, ends);
        }
    }

    #[test]
    fn chooses_transports_like_a_player() {
        let base = PeerRecord {
            id: [1; 8],
            external: "192.0.2.30:4100".parse().unwrap(),
            internal_ip: [10, 0, 0, 1].into(),
            internal_port: 5100,
            link_type: 0,
            relay: None,
        };
        let relay = Some("192.0.2.31:4100".parse().unwrap());
        for (link_type, relay, tcp, datagrams) in [
            (0x51, None, false, Some(Datagrams::Enet)),
            (0x53, None, true, Some(Datagrams::Enet)),
            (0x52, None, true, None),
            (0x54, relay, false, Some(Datagrams::Kcp)),
            (0x50, relay, false, Some(Datagrams::Enet)),
        ] {
            let peer = PeerRecord {
                link_type,
                relay,
                ..base
            };
            assert!(peer.reachable(), "{link_type:x}");
            assert_eq!((peer.accepts_tcp(), peer.datagrams()), (tcp, datagrams));
        }
        for (link_type, relay) in [(0x50, None), (0x60, relay), (0x62, None), (0, None)] {
            let peer = PeerRecord {
                link_type,
                relay,
                ..base
            };
            assert!(!peer.reachable(), "{link_type:x}");
        }
    }

    #[test]
    fn map_bits_start_from_the_high_end() {
        let blocks = [(true, true), (true, false), (false, false), (true, false)];
        let summary = Summary {
            seen_as: Some("192.0.2.30:4100".parse().unwrap()),
            ..Summary::default()
        };
        let sent = map(11, 1000, blocks.into_iter(), &summary);
        assert_eq!(sent[34], 0xd1);
        let Ok(Message::Map(parsed)) = parse(&sent) else {
            panic!()
        };
        assert_eq!(parsed.blocks().collect::<Vec<_>>(), blocks);
        assert_eq!(parsed.seen_as, summary.seen_as);

        let mut message = empty_map(11, 1000, 8);
        message[34] = 0xd1;
        let Ok(Message::Map(map)) = parse(&message) else {
            panic!()
        };
        assert_eq!((map.channel, map.start), (11, 1000));
        let blocks: Vec<_> = map.blocks().take(4).collect();
        assert_eq!(
            blocks,
            [(true, true), (true, false), (false, false), (true, false)]
        );
    }

    #[test]
    fn special_block_sizes() {
        assert_eq!(
            parse(&unhex("000d013d 000003e8 ffffffff 00")),
            Ok(Message::Unavailable { block: 1000 })
        );
        // A zero size means an empty block, and any payload is discarded.
        assert_eq!(
            parse(&unhex("000f013d 000003e8 00000000 00 aabb")),
            Ok(Message::First {
                block: 1000,
                size: 0,
                media: &[]
            })
        );
        assert_eq!(
            parse(&unhex("000f013d 000003e8 00000001 00 aabb")),
            Err(Malformed)
        );
    }

    #[test]
    fn rejects_short_and_mislabelled_messages() {
        assert_eq!(message_len(&[0]), Ok(None));
        assert_eq!(message_len(&[0, 3]), Err(Malformed));
        for kind in [0x01, 0x02, 0x16, 0x1d, 0x2d, 0x3d, 0x3e] {
            assert_eq!(parse(&[0, 5, 1, kind, 0]), Err(Malformed), "{kind:02x}");
        }
        assert_eq!(parse(&[0, 5, 2, 0x29, 0]), Err(Malformed));
        assert_eq!(parse(&[0, 5, 1, 0x29, 0]), Ok(Message::Other(0x29)));
        assert_eq!(parse(&[0, 9, 1, 6]), Err(Malformed));
        assert_eq!(parse(&empty_map(11, 0, MAX_WINDOW + 4)), Err(Malformed));
    }
}
