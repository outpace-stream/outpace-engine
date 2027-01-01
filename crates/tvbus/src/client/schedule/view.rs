//! What others can see of a playing channel: its peers, position and block window.

use super::{Peer, Scheduler, INBOUND, LOOKAHEAD};
use crate::shared::{lock, Traffic};
use std::net::SocketAddrV4;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use std::time::Duration;
use stream_core::{
    build_piece_window, LivePositionStats, PeerChange, PeerClient, PeerDirection, PeerSnapshot,
    PeerSource, PeerStatsRow, PieceWindow, RateMeter, WindowInputs,
};
use tokio::time::Instant;

/// How often to copy the position and the peers for readers.
const PUBLISH_INTERVAL: Duration = Duration::from_millis(250);

/// What the scheduler notes about one connection only to report it.
pub(super) struct Report {
    /// Unlike the session key, never used again after a reconnect.
    serial: u64,
    source: PeerSource,
    /// Shared with the session.
    traffic: Arc<Traffic>,
    accepted_at: Instant,
    downloaded: u64,
    /// As [`Peer::pace`], but without the assumed start.
    delivery: Option<Duration>,
    /// Down and up.
    rates: [RateMeter; 2],
}

impl Report {
    pub fn new(serial: u64, source: PeerSource, traffic: Arc<Traffic>) -> Self {
        let now = Instant::now();
        Self {
            serial,
            source,
            traffic,
            accepted_at: now,
            downloaded: 0,
            delivery: None,
            rates: [RateMeter::new(now, 0), RateMeter::new(now, 0)],
        }
    }

    pub fn accepted(&mut self, now: Instant) {
        self.accepted_at = now;
        self.rates = [RateMeter::new(now, 0), RateMeter::new(now, 0)];
    }

    /// A block has arrived, `after` its request if that was still waiting.
    pub fn received(&mut self, len: usize, after: Option<Duration>) {
        self.downloaded += len as u64;
        if let Some(after) = after {
            self.delivery = Some(self.delivery.map_or(after, |old| (old * 3 + after) / 4));
        }
    }

    pub fn measure(&mut self, now: Instant) {
        let uploaded = self.traffic.uploaded.load(Relaxed);
        for (rate, total) in self.rates.iter_mut().zip([self.downloaded, uploaded]) {
            rate.observe(now, total);
        }
    }
}

/// Where others reach the peer, or where its connection came from.
fn address(peer: &Peer) -> Option<SocketAddrV4> {
    peer.from.or(peer.record.map(|record| record.external))
}

impl Scheduler {
    /// Note that an accepted peer has come or gone.
    pub(super) fn note_change(&self, peer: &Peer, joined: bool) {
        let addr = address(peer);
        let mut view = lock(&self.shared.counters.view);
        view.changes.record(PeerChange { joined, addr });
    }

    /// The first and last block that accepted peers offer between them, and the
    /// second-highest of their newest ones, which no peer can move alone. With a single peer,
    /// its word has to do.
    fn edges(&self) -> Option<((u32, u32), u32)> {
        let mut first = u32::MAX;
        let (mut last, mut confirmed) = (None, None);
        for peer in self.peers.values() {
            let Some((oldest, newest)) = peer.window.bounds() else {
                continue;
            };
            first = first.min(oldest);
            if Some(newest) > last {
                confirmed = last.replace(newest);
            } else {
                confirmed = confirmed.max(Some(newest));
            }
        }
        let last = last?;
        Some(((first, last), confirmed.unwrap_or(last)))
    }

    /// `None` until a start has been chosen.
    fn window_inputs(&mut self) -> Option<WindowInputs> {
        let next = self.next?;
        let edges = self.edges();
        if let Some((_, head)) = edges {
            self.head = Some(head);
        }
        let head = self.head.unwrap_or(next);
        let offered = edges.map_or(head, |((_, last), _)| last);
        let wide = |(first, last): (u32, u32)| (first.into(), last.into());
        Some(WindowInputs {
            pos: next.into(),
            delivered: self.delivered.map(|delivered| delivered.min(next).into()),
            head: head.into(),
            last: offered.min(next.saturating_add(LOOKAHEAD - 1)).into(),
            coverage: edges.map(|(coverage, _)| wide(coverage)),
        })
    }

    fn block_window(&self, inputs: WindowInputs) -> PieceWindow {
        let has = |map: &dyn Fn(&u32) -> bool, id: u64| u32::try_from(id).is_ok_and(|id| map(&id));
        let assigned = |id| has(&|id| self.assigned.contains_key(id), id);
        build_piece_window(
            inputs,
            |id| has(&|id| self.held.contains_key(id), id),
            assigned,
            |id| assigned(id).into(),
        )
    }

    fn live_position(&self, inputs: &WindowInputs) -> LivePositionStats {
        let from = self.next.unwrap_or_default();
        let ready = self.held.range(from..).zip(from..);
        let ready = ready.take_while(|((id, _), expected)| *id == expected);
        let ready = ready.count() as u64;
        LivePositionStats {
            pos: Some(inputs.pos),
            // The startup buffer ends early when this reaches `last`. TVBus starts have always
            // waited for the buffer to fill or time out.
            delivered: None,
            last: Some(inputs.last),
            head: self.head.map(u64::from),
            live_first: inputs.coverage.map(|(first, _)| first),
            live_last: inputs.coverage.map(|(_, last)| last),
            buffer_pieces: ready,
            buffer_pieces_ms: ready * u64::from(self.block_ms.unwrap_or_default()),
            buffer_complete: self.block_ms.is_some(),
        }
    }

    /// Let readers see the current state, if it is time or somebody is waiting for the window.
    pub(super) fn publish(&mut self, now: Instant) {
        let counters = self.shared.counters.clone();
        let due = now - self.published_at >= PUBLISH_INTERVAL;
        if !due && !counters.window.is_wanted() {
            return;
        }
        let inputs = self.window_inputs();
        if let Some(inputs) = inputs {
            let window = || self.block_window(inputs);
            counters.window.publish_if_wanted(window);
        }
        if !due {
            return;
        }
        self.published_at = now;
        let position = inputs.map(|inputs| self.live_position(&inputs));
        let wanted = inputs.map(|inputs| inputs.pos..=inputs.last);
        let wanted = wanted.filter(|wanted| !wanted.is_empty());
        let am_choking = self.shared.upload.is_none();
        let rows = self.peers.iter().filter_map(|(key, peer)| {
            peer.record?;
            let report = &peer.report;
            let uploaded = report.traffic.uploaded.load(Relaxed);
            let bounds = peer.window.bounds();
            let [down, up] = &report.rates;
            Some(PeerStatsRow {
                peer: PeerSnapshot {
                    key: report.serial,
                    addr: address(peer),
                    direction: if *key >= INBOUND {
                        PeerDirection::Inbound
                    } else {
                        PeerDirection::Outbound
                    },
                    source: Some(report.source),
                    client: PeerClient {
                        version: Some(report.traffic.version.load(Relaxed).into())
                            .filter(|version| *version != 0),
                        platform: None,
                    },
                    distance_from_source: None,
                    window: bounds.map(|(first, last)| (first.into(), last.into())),
                    // Nobody is choked: a peer that accepted us answers every request.
                    peer_choking: false,
                    peer_interested: report.traffic.asked.load(Relaxed),
                    am_choking,
                    downloaded: report.downloaded,
                    uploaded,
                    connected_for: now - report.accepted_at,
                    delivery_ms: report.delivery.map(|delivery| delivery.as_millis() as u64),
                    unanswered_timeouts: peer.timeouts,
                },
                download_rate: down.rate(now, report.downloaded),
                upload_rate: up.rate(now, uploaded),
                has_percent: wanted.clone().map(|wanted| {
                    let len = wanted.end() - wanted.start() + 1;
                    let has = wanted.filter(|id| peer.window.has(*id as u32)).count();
                    has as f64 * 100.0 / len as f64
                }),
            })
        });
        let mut view = lock(&counters.view);
        view.at = Some(now);
        view.position = position;
        view.peers.clear();
        view.peers.extend(rows);
        view.peers.sort_unstable_by_key(|row| row.peer.key);
    }

    /// The channel has ended, and with it every connection.
    pub(super) fn publish_end(&mut self) {
        let keys: Vec<u64> = self.peers.keys().copied().collect();
        keys.into_iter().for_each(|key| self.forget_peer(key));
        lock(&self.shared.counters.view).peers.clear();
    }
}
