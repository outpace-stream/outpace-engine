//! Shared fixtures for the VOD download tests: synthetic content, loopback seeder sockets,
//! the seeder side of the BitTorrent handshake, and uniform timeouts.

use super::VodTimeouts;
use crate::types::VodInfo;
use ace_wire::handshake::{Handshake, HANDSHAKE_LEN};
use sha1::{Digest, Sha1};
use std::net::SocketAddrV4;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// `total_len` bytes of deterministic content and a single-file `VodInfo` whose piece hashes
/// cover it, including a short final piece.
pub(super) fn vod_content(
    infohash: [u8; 20],
    piece_length: u64,
    chunk_length: u64,
    total_len: u64,
) -> (Vec<u8>, VodInfo) {
    let content: Vec<u8> = (0..total_len).map(|byte| (byte % 251) as u8).collect();
    let piece_hashes = content
        .chunks(piece_length as usize)
        .map(|piece| <[u8; 20]>::from(Sha1::digest(piece)))
        .collect();
    let info = VodInfo {
        protection: None,
        infohash,
        peer_protocol: Default::default(),
        piece_length,
        chunk_length,
        trackers: Vec::new(),
        piece_hashes,
        total_length: total_len,
        files: None,
    };
    (content, info)
}

/// Bind a loopback listener on an ephemeral port and return it with its IPv4 address.
pub(super) async fn bind_loopback() -> (TcpListener, SocketAddrV4) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = match listener.local_addr().unwrap() {
        std::net::SocketAddr::V4(address) => address,
        _ => unreachable!(),
    };
    (listener, address)
}

/// Read the downloader's handshake and answer it as `peer_id`. Returns `false` when either
/// direction fails, leaving the caller's failure handling unchanged.
pub(super) async fn answer_handshake(
    socket: &mut TcpStream,
    infohash: [u8; 20],
    peer_id: [u8; 20],
) -> bool {
    let mut incoming = [0; HANDSHAKE_LEN];
    if socket.read_exact(&mut incoming).await.is_err() {
        return false;
    }
    socket
        .write_all(&Handshake::new(infohash, peer_id).encode())
        .await
        .is_ok()
}

/// A bitfield advertising every one of `piece_count` pieces, MSB first.
pub(super) fn full_bitfield(piece_count: usize) -> Vec<u8> {
    let mut bits = vec![0u8; piece_count.div_ceil(8)];
    for piece in 0..piece_count {
        bits[piece / 8] |= 0x80 >> (piece % 8);
    }
    bits
}

/// Timeouts with every phase set to `limit`.
pub(super) fn uniform_timeouts(limit: Duration) -> VodTimeouts {
    VodTimeouts {
        connect: limit,
        handshake: limit,
        unchoke: limit,
        block_progress: limit,
        write: limit,
    }
}
