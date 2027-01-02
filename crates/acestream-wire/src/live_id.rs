//! Message ids as live AceStream peers use them.
//!
//! The low ids are BitTorrent's, but on a live stream HAVE, REQUEST, PIECE and CANCEL carry a
//! stream index before the piece, so [`PeerMessage`](crate::message::PeerMessage) keeps the
//! payloads it does not model as `Unknown { id, .. }`. Match those ids with these names.
//! What each message does, and how that was established, is in
//! `docs/protocol/wire-protocol.md` and note 79.

/// One new piece: `[stream u32][piece u32]`.
pub const HAVE: u8 = 4;
/// Held pieces: `[stream u32][first u32][count u32][MSB-first bits]`.
pub const BITFIELD: u8 = 5;
/// One wanted chunk: `[stream u32][piece u32][chunk u16]`.
pub const REQUEST: u8 = 6;
/// One chunk of media: `[stream u32][piece u32][f64 time][chunk u16][data]`.
pub const PIECE: u8 = 7;
/// Withdraws a [`REQUEST`], same payload.
pub const CANCEL: u8 = 8;
/// The sender does not have this one piece: `[stream u32][piece u32]`.
pub const LOST: u8 = 10;
/// Bencoded status of the sender, about once a second.
pub const MYINFO: u8 = 11;
/// The peers the sender knows.
pub const PEERS: u8 = 12;
/// The sender is about to hang up. Empty.
pub const CLOSE: u8 = 13;
/// A [`REQUEST`] that is served first, same payload.
pub const HP_REQUEST: u8 = 14;
/// `[seq u32][n u32]`, answered by a [`PONG`].
pub const PING: u8 = 34;
/// The 8 bytes of the [`PING`], then `n` bytes of padding.
pub const PONG: u8 = 35;
/// An announcement that peers pass on through the swarm.
pub const BROADCAST: u8 = 36;
/// Asks for a [`PEERS`] message.
pub const GET_PEERS: u8 = 38;
