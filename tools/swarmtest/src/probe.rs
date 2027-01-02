//! A scripted live peer: connects to one real node, sends the steps it is given, and prints
//! every message with its time. Used to establish what the official engine does with a message
//! (see note 79).

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::net::SocketAddrV4;
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

use acestream_peer::session;
use acestream_wire::bencode::Bencode;
use acestream_wire::extended::{
    ExtendedHandshake, LivePosition, NodeFields, OutgoingExtendedHandshake,
};
use acestream_wire::identity::Identity;
use acestream_wire::live_codec::{live_bitfield, LiveChunk};
use acestream_wire::live_id;
use acestream_wire::message::PeerMessage;
use anyhow::{anyhow, bail, Context, Result};
use tokio::time::Instant;

#[derive(clap::Args)]
pub struct ProbeArgs {
    /// Node to connect to, `ip:port`.
    peer: SocketAddrV4,
    /// The swarm's `.acelive` file.
    #[arg(long)]
    transport: PathBuf,
    /// How long to stay connected.
    #[arg(long, default_value_t = 30)]
    seconds: u64,
    /// Advertise these pieces as held and the last one as our position.
    #[arg(long, value_name = "FIRST,LAST")]
    claim: Option<String>,
    /// Advertise this playback position without claiming pieces.
    #[arg(long, conflicts_with = "claim")]
    position: Option<i64>,
    /// With `--claim`, announce one more piece every this many milliseconds.
    #[arg(long, requires = "claim")]
    grow_ms: Option<u64>,
    /// Request every chunk of each piece the node announces, by BITFIELD or HAVE.
    #[arg(long)]
    follow: bool,
    /// Send MYINFO every second with our position at the newest known piece.
    #[arg(long)]
    myinfo: bool,
    /// Answer PING with this many bytes of padding missing (0: a correct PONG).
    #[arg(long)]
    pong_short: Option<usize>,
    /// Answer every chunk request with this message id and the requested piece.
    #[arg(long)]
    answer_requests: Option<u8>,
    /// With `--answer-requests`, announce each refused piece with a HAVE this many
    /// milliseconds after its first refusal, and serve nothing.
    #[arg(long, requires = "answer_requests")]
    then_have_ms: Option<u64>,
    /// Print only the first of a run of identical message kinds.
    #[arg(long)]
    brief: bool,
    /// A step, `SECONDS:ACTION`. Actions: `interested`, `request:P`, `hp:P`, `cancel:P`,
    /// `lost:P`, `have:P`, `raw:ID:HEX`. P is a piece number, or `min` or `max` of the node's
    /// window with an optional offset, as in `max+3`.
    #[arg(long = "do", value_name = "STEP")]
    steps: Vec<Step>,
}

#[derive(Clone, Debug, PartialEq)]
struct Step {
    at: Duration,
    action: Action,
}

#[derive(Clone, Debug, PartialEq)]
enum Action {
    Interested,
    /// A message made of a piece, and chunk 0 when the id asks for a chunk.
    Piece(u8, PieceRef),
    Raw(u8, Vec<u8>),
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum PieceRef {
    Exact(u32),
    Min(i64),
    Max(i64),
}

impl FromStr for PieceRef {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        let offset = |rest: &str| match rest {
            "" => Ok(0),
            _ => rest.parse().with_context(|| format!("bad offset in {s}")),
        };
        if let Some(rest) = s.strip_prefix("min") {
            Ok(PieceRef::Min(offset(rest)?))
        } else if let Some(rest) = s.strip_prefix("max") {
            Ok(PieceRef::Max(offset(rest)?))
        } else {
            Ok(PieceRef::Exact(s.parse().context("bad piece")?))
        }
    }
}

impl FromStr for Step {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        let (at, action) = s.split_once(':').context("expected SECONDS:ACTION")?;
        let at = Duration::try_from_secs_f64(at.parse()?)?;
        let (name, arg) = action.split_once(':').unwrap_or((action, ""));
        let action = match name {
            "interested" => Action::Interested,
            "request" => Action::Piece(live_id::REQUEST, arg.parse()?),
            "hp" => Action::Piece(live_id::HP_REQUEST, arg.parse()?),
            "cancel" => Action::Piece(live_id::CANCEL, arg.parse()?),
            "lost" => Action::Piece(live_id::LOST, arg.parse()?),
            "have" => Action::Piece(live_id::HAVE, arg.parse()?),
            "raw" => {
                let (id, payload) = arg.split_once(':').unwrap_or((arg, ""));
                Action::Raw(id.parse()?, hex::decode(payload)?)
            }
            _ => bail!("unknown action {name}"),
        };
        Ok(Step { at, action })
    }
}

/// The node's window as its messages describe it.
#[derive(Default)]
struct Window {
    min: u32,
    max: u32,
    lost: BTreeSet<u32>,
}

impl Window {
    fn resolve(&self, piece: PieceRef) -> u32 {
        let (base, offset) = match piece {
            PieceRef::Exact(piece) => return piece,
            PieceRef::Min(offset) => (self.min, offset),
            PieceRef::Max(offset) => (self.max, offset),
        };
        (i64::from(base) + offset).clamp(0, i64::from(u32::MAX)) as u32
    }

    fn have(&mut self, piece: u32) {
        self.lost.remove(&piece);
        self.max = self.max.max(piece);
    }

    fn lose(&mut self, piece: u32) {
        self.lost.insert(piece);
        while self.min < self.max && self.lost.remove(&self.min) {
            self.min += 1;
        }
    }
}

/// The pieces that a live BITFIELD, `[stream][first][count][bits]`, says are held.
fn held_pieces(payload: &[u8]) -> Vec<u32> {
    let (Some(first), Some(count)) = (word(payload, 4), word(payload, 8)) else {
        return Vec::new();
    };
    let bits = payload[12..]
        .iter()
        .flat_map(|byte| (0..8).map(move |bit| byte << bit & 0x80 != 0));
    (first..=u32::MAX)
        .zip(bits.take(count as usize))
        .filter_map(|(piece, held)| held.then_some(piece))
        .collect()
}

fn piece_message(id: u8, piece: u32, chunk: Option<u16>) -> PeerMessage {
    let mut payload = vec![0; 4];
    payload.extend(piece.to_be_bytes());
    if let Some(chunk) = chunk {
        payload.extend(chunk.to_be_bytes());
    }
    PeerMessage::Unknown { id, payload }
}

fn request_piece(piece: u32, chunks: u16) -> impl Iterator<Item = PeerMessage> {
    (0..chunks).map(move |chunk| piece_message(live_id::REQUEST, piece, Some(chunk)))
}

fn takes_chunk(id: u8) -> bool {
    matches!(id, live_id::REQUEST | live_id::HP_REQUEST | live_id::CANCEL)
}

fn word(payload: &[u8], at: usize) -> Option<u32> {
    Some(u32::from_be_bytes(
        payload.get(at..at + 4)?.try_into().ok()?,
    ))
}

fn name(msg: &PeerMessage) -> String {
    match msg {
        PeerMessage::Bitfield(_) => "BITFIELD".into(),
        PeerMessage::Piece { .. } => "PIECE".into(),
        PeerMessage::Extended { .. } => "EXTEND".into(),
        PeerMessage::Unknown { id, .. } => match *id {
            live_id::HAVE => "HAVE".into(),
            live_id::REQUEST => "REQUEST".into(),
            live_id::CANCEL => "CANCEL".into(),
            live_id::LOST => "LOST".into(),
            live_id::MYINFO => "MYINFO".into(),
            live_id::PEERS => "PEERS".into(),
            live_id::CLOSE => "CLOSE".into(),
            live_id::HP_REQUEST => "HP_REQUEST".into(),
            live_id::PING => "PING".into(),
            live_id::PONG => "PONG".into(),
            live_id::BROADCAST => "BROADCAST".into(),
            live_id::GET_PEERS => "GET_PEERS".into(),
            id => format!("id {id}"),
        },
        other => format!("{other:?}"),
    }
}

fn detail(msg: &PeerMessage) -> String {
    match msg {
        PeerMessage::Bitfield(p) => format!(
            "first={:?} count={:?}",
            word(p, 4).unwrap_or(0),
            word(p, 8).unwrap_or(0)
        ),
        PeerMessage::Piece { .. } => match LiveChunk::borrow_from_message(msg) {
            Some(chunk) => format!("piece={} chunk={}", chunk.piece, chunk.chunk),
            None => "short".into(),
        },
        PeerMessage::Extended { ext_id, payload } => match ExtendedHandshake::parse(payload) {
            Ok(eh) => {
                let mi = |key: &[u8]| eh.raw.get(b"mi")?.get(key)?.as_int();
                format!(
                    "v={:?} nt={:?} mi min={:?} max={:?} position={:?} live_window_size={:?}",
                    eh.raw.get(b"v").and_then(Bencode::as_int),
                    eh.raw.get(b"nt").and_then(Bencode::as_int),
                    mi(b"min_piece"),
                    mi(b"max_piece"),
                    mi(b"position"),
                    mi(b"live_window_size"),
                )
            }
            Err(_) => format!("ext_id={ext_id} bytes={}", payload.len()),
        },
        PeerMessage::Unknown { id, payload } => match *id {
            live_id::MYINFO => String::from_utf8_lossy(payload).into_owned(),
            live_id::PONG => format!("{} bytes", payload.len()),
            _ => match (payload.len(), word(payload, 0), word(payload, 4)) {
                (8, Some(0), Some(piece)) => format!("piece={piece}"),
                (8, Some(a), Some(b)) => format!("{a} {b}"),
                (10, _, Some(piece)) => format!(
                    "piece={piece} chunk={}",
                    u16::from_be_bytes([payload[8], payload[9]])
                ),
                (len, ..) => format!("{len} bytes {}", hex::encode(&payload[..len.min(24)])),
            },
        },
        _ => String::new(),
    }
}

pub async fn run(args: ProbeArgs) -> Result<()> {
    let bytes = std::fs::read(&args.transport)
        .with_context(|| format!("reading {}", args.transport.display()))?;
    let descriptor = acestream_wire::transport::decode_transport(&bytes)
        .map_err(|e| anyhow!("decoding the transport: {e:?}"))?;
    let infohash = acestream_wire::infohash::try_infohash_of_transport(&bytes)
        .map_err(|e| anyhow!("hashing the transport: {e:?}"))?;
    let chunks = (descriptor.piece_length / descriptor.chunk_length.max(1)) as u16;
    let claim = args.claim.as_deref().map(parse_claim).transpose()?;

    let identity = Identity::generate();
    let mut peer_id = *b"R30------swarmprobe0";
    peer_id[9..].copy_from_slice(&hex::encode(&identity.node_id()[..6]).as_bytes()[..11]);

    let started = Instant::now();
    let log = |dir: &str, msg: &PeerMessage| {
        let at = started.elapsed().as_secs_f64();
        println!("{at:8.3} {dir} {} {}", name(msg), detail(msg));
    };
    let mut session = session::connect(&args.peer.to_string())
        .await
        .map_err(|e| anyhow!("connecting: {e:?}"))?
        .with_timeout(Duration::from_secs(args.seconds + 30));
    session
        .perform_handshake(infohash, peer_id)
        .await
        .map_err(|e| anyhow!("handshake: {e:?}"))?;
    let position = |min, max, position| LivePosition {
        min_piece: min,
        max_piece: max,
        position,
        distance_from_source: -1,
    };
    let hello = OutgoingExtendedHandshake {
        ace_metadata_version: 1,
        ut_metadata_id: 2,
        mi: claim
            .map(|(min, max)| position(min.into(), max.into(), max.into()))
            .or(args.position.map(|at| position(-1, -1, at))),
        node: NodeFields::default(),
        peer_ip: Some(args.peer.ip().octets()),
        metadata_size: None,
    };
    let send_err = |e| anyhow!("sending: {e:?}");
    session
        .send_signed_extended_handshake(&hello, &identity)
        .await
        .map_err(send_err)?;

    let mut claimed_max = claim.map(|(_, max)| max);
    let mut window = Window::default();
    let mut counts: BTreeMap<(&str, String), u64> = BTreeMap::new();
    let mut last_kind = String::new();
    let mut steps = args.steps.clone();
    steps.sort_by_key(|step| step.at);
    let mut steps = steps.into_iter().peekable();
    let mut second = tokio::time::interval(Duration::from_secs(1));
    let mut grow = tokio::time::interval(Duration::from_millis(args.grow_ms.unwrap_or(3_600_000)));
    grow.tick().await;
    let end = started + Duration::from_secs(args.seconds);
    let mut refused = BTreeSet::new();
    let mut offers: VecDeque<(Instant, u32)> = VecDeque::new();
    let mut out: Vec<PeerMessage> = Vec::new();
    if let Some((min, max)) = claim {
        out.push(live_bitfield(min, max - min + 1));
    }
    loop {
        for msg in out.drain(..) {
            let kind = name(&msg);
            if !args.brief || last_kind != kind {
                log("->", &msg);
            }
            last_kind.clone_from(&kind);
            *counts.entry(("->", kind)).or_default() += 1;
            session.send(&msg).await.map_err(send_err)?;
        }
        let next_step = steps
            .peek()
            .map_or(end, |step| (started + step.at).min(end));
        let msg = tokio::select! {
            msg = session.read_message() => match msg {
                Ok(msg) => msg,
                Err(e) => {
                    println!("{:8.3} closed: {e:?}", started.elapsed().as_secs_f64());
                    break;
                }
            },
            _ = tokio::time::sleep_until(next_step) => {
                if Instant::now() >= end {
                    break;
                }
                out.extend(steps.next().map(|step| match step.action {
                    Action::Interested => PeerMessage::Interested,
                    Action::Piece(id, piece) => {
                        piece_message(id, window.resolve(piece), takes_chunk(id).then_some(0))
                    }
                    Action::Raw(id, payload) => PeerMessage::Unknown { id, payload },
                }));
                continue;
            },
            _ = tokio::time::sleep_until(offers.front().map_or(end, |offer| offer.0)) => {
                if let Some((_, piece)) = offers.pop_front() {
                    out.push(piece_message(live_id::HAVE, piece, None));
                }
                continue;
            },
            _ = grow.tick() => {
                if let Some(max) = claimed_max.as_mut() {
                    *max += 1;
                    out.push(piece_message(live_id::HAVE, *max, None));
                }
                continue;
            },
            _ = second.tick(), if args.myinfo => {
                out.push(PeerMessage::Unknown {
                    id: live_id::MYINFO,
                    payload: myinfo(window.max, claimed_max),
                });
                continue;
            },
        };
        let kind = name(&msg);
        if !args.brief || last_kind != kind {
            log("<-", &msg);
        }
        last_kind.clone_from(&kind);
        *counts.entry(("<-", kind)).or_default() += 1;
        match &msg {
            PeerMessage::Extended { ext_id: 0, payload } => {
                if let Ok(eh) = ExtendedHandshake::parse(payload) {
                    let mi = |key: &[u8]| eh.raw.get(b"mi")?.get(key)?.as_int();
                    window.min = mi(b"min_piece").unwrap_or(0).max(0) as u32;
                    window.max = mi(b"max_piece").unwrap_or(0).max(0) as u32;
                }
            }
            PeerMessage::Bitfield(payload) => {
                for piece in held_pieces(payload) {
                    window.have(piece);
                    if args.follow {
                        out.extend(request_piece(piece, chunks));
                    }
                }
            }
            PeerMessage::Interested if claim.is_some() => out.push(PeerMessage::Unchoke),
            PeerMessage::Unknown { id, payload } => match (*id, word(payload, 4)) {
                (live_id::HAVE, Some(piece)) => {
                    window.have(piece);
                    if args.follow {
                        out.extend(request_piece(piece, chunks));
                    }
                }
                (live_id::LOST, Some(piece)) => window.lose(piece),
                (live_id::REQUEST | live_id::HP_REQUEST, Some(piece)) => {
                    out.extend(
                        args.answer_requests
                            .map(|answer| piece_message(answer, piece, None)),
                    );
                    if let Some(delay) = args.then_have_ms.filter(|_| refused.insert(piece)) {
                        offers.push_back((Instant::now() + Duration::from_millis(delay), piece));
                    }
                }
                (live_id::PING, Some(padding)) => {
                    if let Some(short) = args.pong_short {
                        let mut payload = payload.clone();
                        let padding = (padding as usize).min(1 << 20).saturating_sub(short);
                        payload.resize(payload.len() + padding, 0);
                        out.push(PeerMessage::Unknown {
                            id: live_id::PONG,
                            payload,
                        });
                    }
                }
                _ => {}
            },
            _ => {}
        }
    }
    println!("node window {}..={}", window.min, window.max);
    for ((dir, kind), count) in counts {
        println!("{dir} {kind}: {count}");
    }
    Ok(())
}

fn parse_claim(claim: &str) -> Result<(u32, u32)> {
    let (min, max) = claim.split_once(',').context("expected FIRST,LAST")?;
    let (min, max) = (min.parse()?, max.parse()?);
    if min > max {
        bail!("the first piece is above the last one");
    }
    Ok((min, max))
}

/// A full status with the letters the engine uses; only the positions are real.
fn myinfo(position: u32, held: Option<u32>) -> Vec<u8> {
    let held = held.map_or(-1, i64::from);
    let position = i64::from(position);
    let fields = [
        ("a", 1),
        ("b", 0),
        ("c", 0),
        ("d", 0),
        ("e", 0),
        ("f", 0),
        ("g", position),
        ("h", 100),
        ("i", held),
        ("j", held),
        ("k", -1),
        ("l", -1),
        ("m", -1),
        ("n", 0),
        ("o", 0),
        ("p", 0),
        ("q", 1),
        ("r", position),
        ("s", position),
        ("t", -1),
    ];
    Bencode::Dict(
        fields
            .into_iter()
            .map(|(key, value)| (key.as_bytes().to_vec(), Bencode::Int(value)))
            .collect(),
    )
    .encode()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_have_ends_the_lost_of_its_piece() {
        let mut window = Window {
            min: 10,
            max: 20,
            ..Window::default()
        };
        window.lose(12);
        window.have(12);
        window.lose(10);
        window.lose(11);
        assert_eq!((window.min, window.max), (12, 20));
        window.have(21);
        assert_eq!((window.min, window.max), (12, 21));
    }

    #[test]
    fn a_bitfield_names_the_held_pieces() {
        let PeerMessage::Bitfield(mut payload) = live_bitfield(7, 10) else {
            unreachable!()
        };
        assert_eq!(held_pieces(&payload), (7..17).collect::<Vec<_>>());
        payload[12] = 0b1010_0000;
        assert_eq!(held_pieces(&payload), [7, 9, 15, 16]);
        // A count beyond the bits sent, and a header cut short.
        payload[8..12].copy_from_slice(&u32::MAX.to_be_bytes());
        assert_eq!(held_pieces(&payload), [7, 9, 15, 16]);
        assert!(held_pieces(&payload[..11]).is_empty());
    }

    #[test]
    fn steps_parse_and_pieces_resolve_against_the_window() {
        let window = Window {
            min: 10,
            max: 20,
            ..Window::default()
        };
        for (step, piece) in [
            ("1:request:min", 10),
            ("1:request:min-3", 7),
            ("1:request:max+2", 22),
            ("1:request:15", 15),
        ] {
            let Step { at, action } = step.parse().unwrap();
            assert_eq!(at, Duration::from_secs(1));
            let Action::Piece(live_id::REQUEST, at) = action else {
                panic!("{action:?}");
            };
            assert_eq!(window.resolve(at), piece, "{step}");
        }
        assert_eq!(
            "0.5:raw:38:0001".parse::<Step>().unwrap().action,
            Action::Raw(38, vec![0, 1])
        );
        assert!("request:1".parse::<Step>().is_err());
        assert!("1:request:minx".parse::<Step>().is_err());
    }

    #[test]
    fn a_lost_piece_moves_the_window_only_from_its_lower_end() {
        let mut window = Window {
            min: 10,
            max: 20,
            ..Window::default()
        };
        window.lose(12);
        assert_eq!(window.min, 10);
        window.lose(10);
        assert_eq!(window.min, 11);
        window.lose(11);
        assert_eq!(window.min, 13);
    }
}
