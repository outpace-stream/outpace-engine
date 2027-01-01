//! Metadata-peer lookup for the opted-in raw-hash BEP-9 content-id fallback (#577).
//!
//! Candidates stream in from trackers and the DHT (or from the configured bootstrap/private
//! peers) and are dialed as they arrive, at most [`METADATA_DIAL_CONCURRENCY`] at once. The
//! first verified descriptor wins and every other dial and the discovery run are cancelled.

use acestream_swarm::{
    discover::DiscoveryOptions, live_session::PeerDiscovery, peer_policy::PeerPolicy,
    resolve::ResolveError,
};
use acestream_wire::{handshake::random_peer_id, identity::Identity};
use std::{net::SocketAddrV4, sync::Arc, time::Duration};
use tokio::sync::mpsc;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const RESOLVE_PEER_TIMEOUT: Duration = Duration::from_secs(6);
use futures::stream::{FuturesUnordered, StreamExt};
use std::future::Future;

/// Metadata dials in flight at once: enough that a few dead or silent peers ahead of the
/// broadcaster cost one timeout instead of one each, small enough to stay a bounded burst.
pub const METADATA_DIAL_CONCURRENCY: usize = 4;
/// Candidates buffered between discovery and the dialer; discovery waits when it is full.
const METADATA_CANDIDATE_BUFFER: usize = 16;

#[cfg(any(test, feature = "test-support"))]
tokio::task_local! {
    static METADATA_DISCOVERY: PeerDiscovery;
}

/// Replace public metadata discovery (tracker + DHT) inside `future`. Bootstrap and private
/// peers still take precedence, exactly as in production.
#[cfg(any(test, feature = "test-support"))]
pub async fn with_metadata_discovery_for_test<F>(discovery: PeerDiscovery, future: F) -> F::Output
where
    F: Future,
{
    METADATA_DISCOVERY.scope(discovery, future).await
}

/// The verified result of a metadata lookup, if any, and how many candidates were dialed.
pub struct MetadataLookup<T> {
    pub outcome: Option<T>,
    pub dialed: usize,
}

/// Dial candidates from `discovery` with at most [`METADATA_DIAL_CONCURRENCY`] attempts in
/// flight. An attempt yields `Some` for a verified result and `None` for an unreachable,
/// silent or mismatched peer. The first `Some` wins; dropping the in-flight set and the
/// discovery future cancels everything else. `outcome` is `None` once discovery ends with no
/// winner.
pub async fn first_metadata_peer<T, A, Fut>(
    discovery: PeerDiscovery,
    attempt: A,
) -> MetadataLookup<T>
where
    A: Fn(SocketAddrV4) -> Fut,
    Fut: Future<Output = Option<T>>,
{
    let (sender, mut candidates) = mpsc::channel(METADATA_CANDIDATE_BUFFER);
    let mut discovering = discovery(DiscoveryOptions::default(), sender);
    let mut in_flight = FuturesUnordered::new();
    let mut open = true;
    let mut running = true;
    let mut dialed = 0;
    loop {
        if !open && in_flight.is_empty() {
            return MetadataLookup {
                outcome: None,
                dialed,
            };
        }
        tokio::select! {
            // Completion drops discovery's sender, which closes `candidates` once drained.
            _ = &mut discovering, if running => running = false,
            candidate = candidates.recv(), if open && in_flight.len() < METADATA_DIAL_CONCURRENCY => {
                match candidate {
                    // Never dialable, and a connect to it can take the full timeout.
                    Some(addr) if addr.port() == 0 => {}
                    Some(addr) => {
                        dialed += 1;
                        in_flight.push(attempt(addr));
                    }
                    None => open = false,
                }
            }
            Some(result) = in_flight.next(), if !in_flight.is_empty() => {
                if let Some(value) = result {
                    return MetadataLookup { outcome: Some(value), dialed };
                }
            }
            else => return MetadataLookup { outcome: None, dialed },
        }
    }
}

/// A discovery source that yields a fixed candidate list.
fn fixed_candidates(peers: Vec<SocketAddrV4>) -> PeerDiscovery {
    Arc::new(move |_options, sender| {
        let peers = peers.clone();
        Box::pin(async move {
            for peer in peers {
                if sender.send(peer).await.is_err() {
                    return;
                }
            }
        })
    })
}

pub struct MetadataPeers<'a> {
    pub peer_policy: &'a PeerPolicy,
    pub identity: &'a Identity,
    pub bootstrap_peers: &'a [SocketAddrV4],
    pub default_trackers: &'a [String],
}

impl MetadataPeers<'_> {
    /// Candidate metadata peers for a content-id key. Private mode dials only its configured
    /// endpoints and bootstrap peers replace discovery, as before. Public discovery merges
    /// trackers and the DHT incrementally and never self-announces a listen port: a receiver
    /// does not serve the key it looks up (#577).
    pub fn metadata_discovery(&self, key: [u8; 20]) -> PeerDiscovery {
        if self.peer_policy.is_private() {
            return fixed_candidates(self.peer_policy.endpoints());
        }
        if !self.bootstrap_peers.is_empty() {
            return fixed_candidates(self.bootstrap_peers.to_vec());
        }
        #[cfg(any(test, feature = "test-support"))]
        if let Ok(discovery) = METADATA_DISCOVERY.try_with(Arc::clone) {
            return discovery;
        }
        let trackers = self.default_trackers.to_vec();
        Arc::new(move |options, sender| {
            let trackers = trackers.clone();
            Box::pin(async move {
                acestream_swarm::discover::discover_metadata_peers(
                    &trackers,
                    &key,
                    &random_peer_id(),
                    options,
                    sender,
                )
                .await
            })
        })
    }

    /// Hash-verified transport bytes for `key` from the first metadata peer that serves them,
    /// live and VOD alike. The bytes are SHA-1 bound to the key, so every serving peer returns
    /// the same ones and the caller decodes them once.
    pub async fn metadata_transport_via_peers(&self, key: [u8; 20]) -> MetadataLookup<Vec<u8>> {
        first_metadata_peer(self.metadata_discovery(key), |addr| async move {
            // `None`: unreachable peer; don't waste the log on it.
            match self.metadata_transport_from(addr, key).await? {
                Ok(bytes) => Some(bytes),
                Err(error) => {
                    if self.peer_policy.is_private() {
                        crate::alog!("[ace] private metadata peer failed");
                    } else if let ResolveError::Peer(why) = error {
                        crate::alog!("[ace] metadata peer {addr}: {why}");
                    } else {
                        crate::alog!("[ace] metadata peer {addr}: {error:?}");
                    }
                    None
                }
            }
        })
        .await
    }

    /// Dial one metadata peer and fetch the hash-verified transport bytes for `key`.
    /// `Ok(None)` means the peer was unreachable; nothing is logged for it.
    async fn metadata_transport_from(
        &self,
        addr: SocketAddrV4,
        key: [u8; 20],
    ) -> Option<Result<Vec<u8>, ResolveError>> {
        let Ok(Ok(session)) = tokio::time::timeout(
            CONNECT_TIMEOUT,
            self.peer_policy
                .dial_with(addr, acestream_swarm::proxy::connect_peer),
        )
        .await
        else {
            return None;
        };
        // Bound each peer's reads so a connected-but-silent peer doesn't stall resolution.
        let mut session = session.with_timeout(RESOLVE_PEER_TIMEOUT);
        Some(
            acestream_swarm::resolve::transport_bytes_via_peer_with_policy(
                &mut session,
                key,
                self.identity,
                self.peer_policy,
            )
            .await,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn addr(port: u16) -> SocketAddrV4 {
        SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, port)
    }

    /// Counts attempts in flight and records cancelled ones (dropped before finishing).
    struct InFlight {
        active: Arc<AtomicUsize>,
        cancelled: Arc<AtomicUsize>,
        finished: bool,
    }
    impl Drop for InFlight {
        fn drop(&mut self) {
            self.active.fetch_sub(1, Ordering::SeqCst);
            if !self.finished {
                self.cancelled.fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn dials_stay_bounded_and_the_first_success_cancels_the_rest() {
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let cancelled = Arc::new(AtomicUsize::new(0));
        let candidates: Vec<_> = (1..=12).map(addr).collect();
        let started = tokio::time::Instant::now();
        let lookup = first_metadata_peer(fixed_candidates(candidates), |peer| {
            let now = active.fetch_add(1, Ordering::SeqCst) + 1;
            peak.fetch_max(now, Ordering::SeqCst);
            let guard = InFlight {
                active: active.clone(),
                cancelled: cancelled.clone(),
                finished: false,
            };
            async move {
                // Move the whole guard in (not just the field) so it drops with the attempt.
                let mut guard = guard;
                // Every peer but the sixth stays silent for a full read timeout.
                let wait = if peer.port() == 6 { 1 } else { 6 };
                tokio::time::sleep(Duration::from_secs(wait)).await;
                guard.finished = true;
                (peer.port() == 6).then_some(peer.port())
            }
        })
        .await;
        assert_eq!(lookup.outcome, Some(6));
        assert_eq!(peak.load(Ordering::SeqCst), METADATA_DIAL_CONCURRENCY);
        // Peers 1-4 time out together (6s), then 5-8 start; 6 answers 1s later. Sequential
        // dialing would have spent 30s on the five silent peers first.
        assert_eq!(started.elapsed(), Duration::from_secs(7));
        // 5, 7 and 8 were still in flight when 6 won and must have been dropped.
        assert_eq!(cancelled.load(Ordering::SeqCst), 3);
        assert_eq!(active.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn serving_peer_after_failed_peers_wins() {
        // Fast failures ahead of the server free their slots at once.
        let candidates: Vec<_> = (1..=10).map(addr).collect();
        let lookup = first_metadata_peer(fixed_candidates(candidates), |peer| async move {
            match peer.port() {
                1..=3 => {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                    None
                }
                9 => Some(peer.port()),
                _ => None,
            }
        })
        .await;
        assert_eq!(lookup.outcome, Some(9));
        assert_eq!(lookup.dialed, 9);
    }

    #[tokio::test]
    async fn port_zero_candidates_are_never_dialed() {
        let zero = SocketAddrV4::new(std::net::Ipv4Addr::new(192, 0, 2, 1), 0);
        let candidates = vec![zero, addr(0), zero, addr(5)];
        let lookup = first_metadata_peer(fixed_candidates(candidates), |peer| {
            assert_ne!(peer.port(), 0, "a port-0 candidate was dialed");
            std::future::ready(Some(peer.port()))
        })
        .await;
        assert_eq!(lookup.outcome, Some(5));
        assert_eq!(lookup.dialed, 1);
    }

    #[tokio::test]
    async fn exhausted_discovery_reports_no_winner() {
        let lookup = first_metadata_peer(fixed_candidates((1..=6).map(addr).collect()), |_| {
            std::future::ready(None::<()>)
        })
        .await;
        assert!(lookup.outcome.is_none());
        assert_eq!(lookup.dialed, 6);
    }
}
