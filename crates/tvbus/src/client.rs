//! Opening a channel and reading its media.

mod schedule;
#[cfg(test)]
mod tests;

use crate::address::Address;
use crate::broker::{self, Reply, Verb};
use crate::datagram::{enet::Enet, Host, Inbound};
use crate::shared::{lock, Counters, Shared, Upload};
use crate::wire::{self, Identity, PeerRecord};
use crate::Transport;
use bytes::Bytes;
use std::fmt;
use std::io;
use std::net::SocketAddrV4;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use std::time::Duration;
use stream_core::{LivePositionStats, PeerChanges, PeerStatsRow, PieceWindowCell};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

const MAX_REDIRECTS: usize = 3;
/// Blocks handed over but not yet read. More wait in the scheduler, which is also bounded.
const OUTPUT_BLOCKS: usize = 2;
const OFFLINE: i32 = -104;

/// Why a channel could not be opened. No variant carries an address.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpenError {
    /// The broker could not be reached.
    Transport(io::ErrorKind),
    HttpStatus(u16),
    MalformedReply,
    /// The broker knows the channel, but nobody is publishing it.
    Offline,
    /// Another broker result code. Most have no known meaning.
    Refused(i32),
    /// The broker redirected too often or to an invalid address.
    Redirect,
}

impl fmt::Display for OpenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Transport(kind) => write!(f, "the TVBus broker is unreachable: {kind}"),
            Self::HttpStatus(status) => write!(f, "the TVBus broker answered HTTP {status}"),
            Self::MalformedReply => f.write_str("the TVBus broker's reply is malformed"),
            Self::Offline => f.write_str("the TVBus channel is offline"),
            Self::Refused(code) => write!(f, "the TVBus broker refused the channel ({code})"),
            Self::Redirect => f.write_str("the TVBus broker's redirect is unusable"),
        }
    }
}

impl std::error::Error for OpenError {}

/// Why an open channel ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamError {
    /// No peer accepted a connection.
    NoPeers,
    /// Peers were found, but media stopped arriving.
    Stalled,
    Offline,
    /// The channel does not carry MPEG-TS.
    UnsupportedMedia,
    /// The stream was shut down, or its task failed.
    Closed,
}

impl fmt::Display for StreamError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::NoPeers => "no TVBus peer accepted a connection",
            Self::Stalled => "TVBus media stopped arriving",
            Self::Offline => "the TVBus channel went offline",
            Self::UnsupportedMedia => "the TVBus channel does not carry MPEG-TS",
            Self::Closed => "the TVBus stream is closed",
        })
    }
}

impl std::error::Error for StreamError {}

/// One block of MPEG-TS. Nothing guarantees that it starts on a packet boundary, although
/// every block seen so far did.
#[derive(Debug, Clone)]
pub struct Block {
    pub media: Bytes,
    /// Media is missing immediately before this block.
    pub discontinuity: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Stats {
    /// Peers that have accepted us.
    pub peers: u32,
    /// Media bytes received in complete blocks.
    pub downloaded: u64,
    /// Media bytes sent to other peers.
    pub uploaded: u64,
    /// Connections that media was sent on.
    pub peers_served: u32,
    /// Complete blocks waiting to be read.
    pub buffered_blocks: u32,
    /// The channel's block interval, or 0 while unknown.
    pub block_ms: u32,
    /// Times playback jumped over unavailable media.
    pub skips: u64,
    /// Times a peer accepted us after all the earlier ones were gone.
    pub reconnects: u64,
}

/// Reads statistics without borrowing the stream.
#[derive(Clone)]
pub struct StatsHandle(Arc<Counters>);

impl StatsHandle {
    pub fn snapshot(&self) -> Stats {
        let counters = &self.0;
        Stats {
            peers: counters.peers.load(Relaxed),
            downloaded: counters.downloaded.load(Relaxed),
            uploaded: counters.uploaded.load(Relaxed),
            peers_served: counters.peers_served.load(Relaxed),
            buffered_blocks: counters.buffered_blocks.load(Relaxed),
            block_ms: counters.block_ms.load(Relaxed),
            skips: counters.skips.load(Relaxed),
            reconnects: counters.reconnects.load(Relaxed),
        }
    }

    /// Where playback is, in blocks. `None` until a start has been chosen. Like
    /// [`peers`](Self::peers), at most a moment old.
    pub fn position(&self) -> Option<LivePositionStats> {
        lock(&self.0.view).position.clone()
    }

    /// The peers that have accepted us, or connected to us, the oldest connection first.
    pub fn peers(&self) -> Vec<PeerStatsRow> {
        let view = lock(&self.0.view);
        let age = view.at.map_or(Duration::ZERO, |at| at.elapsed());
        let mut peers = view.peers.clone();
        drop(view);
        for row in &mut peers {
            row.peer.connected_for += age;
        }
        peers
    }

    /// Move the peers that came and went since the last call into `out`.
    pub fn drain_peer_changes(&self, out: &mut PeerChanges) {
        out.clear();
        std::mem::swap(&mut lock(&self.0.view).changes, out);
    }

    /// Shows the blocks around the next one to output, when asked.
    pub fn block_window(&self) -> PieceWindowCell {
        self.0.window.clone()
    }
}

/// An open channel. Dropping it stops all of its tasks.
pub struct MediaStream {
    blocks: mpsc::Receiver<Block>,
    stats: StatsHandle,
    task: JoinHandle<StreamError>,
    ended: Option<StreamError>,
}

impl MediaStream {
    /// The next block in order. Cancel-safe. Errors are final.
    pub async fn next(&mut self) -> Result<Block, StreamError> {
        if let Some(block) = self.blocks.recv().await {
            return Ok(block);
        }
        if self.ended.is_none() {
            self.ended = Some((&mut self.task).await.unwrap_or(StreamError::Closed));
        }
        Err(self.ended.unwrap_or(StreamError::Closed))
    }

    pub fn stats(&self) -> StatsHandle {
        self.stats.clone()
    }

    /// Say goodbye to the peers and wait for every task to finish. Takes at most a few seconds.
    pub async fn shutdown(&mut self) {
        self.blocks.close();
        while self.blocks.recv().await.is_some() {}
        if self.ended.is_none() {
            let _ = (&mut self.task).await;
            self.ended = Some(StreamError::Closed);
        }
    }
}

impl Drop for MediaStream {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct Registration {
    address: Address,
    peers: Vec<PeerRecord>,
    block_ms: Option<u32>,
}

/// How to play a channel.
#[derive(Debug, Clone)]
pub struct Options {
    /// Playback starts about this far behind the newest block, so that much media can arrive
    /// at once. It starts closer when the channel's window is too short to stay that far back
    /// safely.
    pub behind: Duration,
    /// Upload to other peers, or `None` to only download.
    pub upload: Option<Upload>,
}

/// The sockets of one channel. Any of them may be missing.
struct Sockets {
    /// Connects over the modified ENet.
    enet: Option<Host>,
    /// The port to listen on for TCP, which is that of ENet.
    port: u16,
    /// Connections that peers opened over ENet.
    inbound: mpsc::Receiver<Inbound>,
}

/// Register with the channel's broker and start fetching. Returns once the broker has accepted;
/// media arrives through [`MediaStream::next`]. Must be called within a Tokio runtime.
pub async fn open(
    address: &Address,
    transport: Arc<dyn Transport>,
    options: Options,
) -> Result<MediaStream, OpenError> {
    let mut me = Identity::random();
    let (accepted, inbound) = mpsc::channel(16);
    let mut sockets = Sockets {
        enet: None,
        port: 0,
        inbound,
    };
    if let Ok(socket) = transport.bind_udp().await {
        me.port = socket.local_port();
        // Our address is unknown until a peer tells us, and nobody can reach us before.
        me.external = SocketAddrV4::new([0, 0, 0, 0].into(), 0);
        me.link_type = wire::LINK_SYMMETRIC_NAT;
        sockets.port = me.port;
        // The scheduler raises the limit.
        let protocol = Box::new(Enet::new(0));
        sockets.enet = Some(Host::new(protocol, socket, Some(accepted)));
    }
    let shared = Arc::new(Shared::new(me, options.upload, transport.clone()));
    let registration = register(address.clone(), &*transport, &shared).await?;
    let stats = StatsHandle(shared.counters.clone());
    let (output, blocks) = mpsc::channel(OUTPUT_BLOCKS);
    let scheduler = schedule::Scheduler::new(
        registration,
        transport,
        shared,
        sockets,
        output,
        options.behind,
    );
    Ok(MediaStream {
        blocks,
        stats,
        task: tokio::spawn(scheduler.run()),
        ended: None,
    })
}

async fn register(
    mut address: Address,
    transport: &dyn Transport,
    shared: &Shared,
) -> Result<Registration, OpenError> {
    let mut redirects = 0;
    loop {
        // A proxy may take over at any time, and then we are someone else.
        let (me, direct) = shared.identity();
        let request = broker::request(&address, &me, direct, &Verb::Register);
        let reply = match transport.post(request).await {
            Ok(reply) => reply,
            // At most once, because the next identity is not a direct one.
            Err(_) if direct && !transport.is_direct() => continue,
            Err(error) => return Err(OpenError::Transport(error.kind())),
        };
        if reply.status != 200 {
            return Err(OpenError::HttpStatus(reply.status));
        }
        match broker::parse_reply(reply.body, &me) {
            Reply::Registered { peers, block_ms } => {
                return Ok(Registration {
                    address,
                    peers,
                    block_ms,
                })
            }
            Reply::Redirect(target) => {
                redirects += 1;
                if redirects > MAX_REDIRECTS {
                    return Err(OpenError::Redirect);
                }
                address = target.parse().map_err(|_| OpenError::Redirect)?;
            }
            Reply::Refused(OFFLINE) => return Err(OpenError::Offline),
            Reply::Refused(code) => return Err(OpenError::Refused(code)),
            Reply::Malformed => return Err(OpenError::MalformedReply),
        }
    }
}
