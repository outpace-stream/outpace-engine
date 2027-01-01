use acestream_swarm::{discover::announce_seeder, types::StreamInfo};
use acestream_wire::handshake::random_peer_id;
use std::time::Duration;

/// How often an active session re-announces itself as a seeder to its trackers, so
/// outpace becomes organically discoverable while it's serving (see
/// `docs/protocol/notes/24-seeder-self-announce.md`). Doesn't yet honor a tracker's
/// returned `interval` — a fixed, conservative cadence is a deliberate simplification,
/// not a correctness requirement.
const SEEDER_ANNOUNCE_INTERVAL: Duration = Duration::from_secs(4 * 60);
/// Time budget for each periodic DHT `announce_peer` walk (see `dht_announce_peer`) — bounds
/// how long a self-announce round can take before the next one is due.
const DHT_ANNOUNCE_BUDGET: Duration = Duration::from_secs(15);

/// Periodically re-announce this infohash as a seeder (`left=0`, event=Completed) to its
/// trackers, so outpace becomes organically discoverable to peers looking for this stream
/// while we're serving it; see `docs/protocol/notes/24-seeder-self-announce.md`.
/// A no-op loop (never announces) when `port` is `None` — i.e. no inbound listener backs an
/// advertisable endpoint (`enable_inbound` off, or a one-shot CLI leech): we must not invite
/// peers to dial a port nobody is serving on. The advertised `port` is always the peer
/// endpoint, never the HTTP API port (issue #21).
pub async fn announce_seeder_periodically(
    info: StreamInfo,
    port: tokio::sync::watch::Receiver<Option<u16>>,
) {
    announce_infohash_periodically_dynamic(info.trackers, info.infohash, port).await
}

/// Dynamic form used by daemon announce paths. Port changes or withdrawals interrupt both
/// the interval sleep and any in-flight tracker/DHT announce round so a stale or withdrawn
/// peer port is never published after the runtime changed it (#856).
pub async fn announce_infohash_periodically_dynamic(
    trackers: Vec<String>,
    infohash: [u8; 20],
    port_rx: tokio::sync::watch::Receiver<Option<u16>>,
) {
    let peer_id = random_peer_id();
    let announce_rx = port_rx.clone();
    announce_infohash_periodically_dynamic_with(port_rx, move |port| {
        let trackers = trackers.clone();
        let current_port = announce_rx.clone();
        async move {
            announce_infohash_once_if_current(&trackers, &infohash, &peer_id, port, &current_port)
                .await;
        }
    })
    .await;
}

/// Waits until `port_rx` transitions to a different value than `current`, returning `true` on an
/// actual change or `false` if the watch sender closed. Redundant notifications repeating the
/// same port are ignored so an in-flight announce round or interval sleep is not spuriously
/// interrupted.
async fn wait_for_port_change(
    port_rx: &mut tokio::sync::watch::Receiver<Option<u16>>,
    current: Option<u16>,
) -> bool {
    loop {
        if port_rx.changed().await.is_err() {
            return false;
        }
        if *port_rx.borrow_and_update() != current {
            return true;
        }
    }
}

pub async fn announce_infohash_periodically_dynamic_with<F, Fut>(
    mut port_rx: tokio::sync::watch::Receiver<Option<u16>>,
    mut announce_once: F,
) where
    F: FnMut(u16) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    loop {
        let port = *port_rx.borrow_and_update();
        if let Some(port) = port {
            tokio::select! {
                biased;
                changed = wait_for_port_change(&mut port_rx, Some(port)) => {
                    if !changed {
                        std::future::pending::<()>().await;
                    }
                    continue;
                }
                () = announce_once(port) => {}
            }
        }
        tokio::select! {
            _ = tokio::time::sleep(SEEDER_ANNOUNCE_INTERVAL) => {},
            changed = wait_for_port_change(&mut port_rx, port) => {
                if !changed {
                    std::future::pending::<()>().await;
                }
            }
        }
    }
}

/// The tracker+DHT self-announce loop, decoupled from `StreamInfo` so both the leech path
/// (a followed live stream) and B1 origination (a broadcast we minted ourselves, which has
/// no `StreamInfo` at all — just an infohash and trackers) can reuse the same primitive.
pub async fn announce_infohash_periodically(trackers: Vec<String>, infohash: [u8; 20], port: u16) {
    let peer_id = random_peer_id();
    loop {
        announce_infohash_once(&trackers, &infohash, &peer_id, port).await;
        tokio::time::sleep(SEEDER_ANNOUNCE_INTERVAL).await;
    }
}

async fn announce_infohash_once_if_current(
    trackers: &[String],
    infohash: &[u8; 20],
    peer_id: &[u8; 20],
    port: u16,
    current_port: &tokio::sync::watch::Receiver<Option<u16>>,
) {
    // Peers cannot dial us through the proxy: advertising a port would invite dead dials.
    if net::proxy::skip_self_announce() || *current_port.borrow() != Some(port) {
        return;
    }
    let peers = announce_seeder(trackers, infohash, peer_id, port).await;
    if *current_port.borrow() != Some(port) {
        return;
    }
    // DHT self-announce too, not just tracker: real Acestream swarms are largely
    // DHT-populated (README.md), so tracker-only self-announce under-serves
    // discoverability. `dht_announce_peer` is a separate primitive (not folded into
    // `announce_seeder` itself) because it's a multi-second live network call that
    // would otherwise turn `announce_seeder`'s fast offline unit test into a slow,
    // network-dependent one.
    let dht_announced =
        acestream_swarm::dht::dht_announce_peer_if(infohash, port, DHT_ANNOUNCE_BUDGET, || {
            *current_port.borrow() == Some(port)
        })
        .await;
    crate::alog!(
            "[ace] seeder self-announce for {}: {} tracker peer(s) seen, DHT announce_peer sent to {dht_announced} node(s)",
            hex_preview(infohash),
            peers.len(),
        );
}

async fn announce_infohash_once(
    trackers: &[String],
    infohash: &[u8; 20],
    peer_id: &[u8; 20],
    port: u16,
) {
    let (_tx, rx) = tokio::sync::watch::channel(Some(port));
    announce_infohash_once_if_current(trackers, infohash, peer_id, port, &rx).await;
}

fn hex_preview(bytes: &[u8]) -> String {
    hex::encode(&bytes[..bytes.len().min(24)])
}
