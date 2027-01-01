//! Playback against scripted in-memory peers, on Tokio's paused clock.

use super::*;
use crate::testing::{fake, media, record, Fake, Lan, Node, Script, CHANNEL, FIRST};
use serde_json::json;
use std::time::Duration;
use stream_core::{PeerDirection, PeerSource};
use tokio::time::sleep;

const BEHIND: Duration = Duration::from_secs(15);

fn address() -> Address {
    format!("sop://broker.example:80/{CHANNEL}")
        .parse()
        .unwrap()
}

/// Only download.
async fn open(
    address: &Address,
    transport: Arc<dyn Transport>,
    behind: Duration,
) -> Result<MediaStream, OpenError> {
    let options = Options {
        behind,
        upload: None,
    };
    super::open(address, transport, options).await
}

/// Upload, and accept up to `max_inbound` peers.
fn upload(max_inbound: usize) -> Upload {
    Upload {
        retention: Duration::from_secs(45),
        max_bytes: 64 << 20,
        max_inbound: tokio::sync::watch::channel(max_inbound).1,
    }
}

/// A client at `ip` that uploads.
async fn join(
    lan: &Arc<Lan>,
    ip: [u8; 4],
    others: &Arc<Fake>,
    listens: bool,
    upload: Upload,
) -> MediaStream {
    let node = Node {
        lan: lan.clone(),
        ip,
        others: others.clone(),
        listens,
    };
    let options = Options {
        behind: BEHIND,
        upload: Some(upload),
    };
    super::open(&address(), Arc::new(node), options)
        .await
        .unwrap()
}

/// A broker that only knows one client on the network. That client may name the scripted peers.
fn only(lan: &Lan, ip: [u8; 4], link_type: u16, scripted: usize) -> Arc<Fake> {
    let broker = fake(vec![Script::default(); scripted]);
    let at = lan.socket_of(ip);
    broker.replies.lock().unwrap()[0]["peers"] = json!([{"peer_id": "00000000000000aa",
        "external_ip": at.ip(), "external_port": at.port(), "internal_ip": "10.0.0.2",
        "internal_port": at.port(), "link_type": link_type}]);
    broker
}

/// Keep reading in the background.
fn watch(mut stream: MediaStream) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move { while stream.next().await.is_ok() {} })
}

/// Read `count` blocks, returning each one's id and discontinuity mark.
async fn read(stream: &mut MediaStream, count: usize) -> Vec<(u32, bool)> {
    let mut out: Vec<(u32, bool)> = Vec::new();
    for _ in 0..count {
        let block = stream.next().await.unwrap();
        // The first byte is the id's low byte; the window is far shorter than 256 blocks.
        let near = out.last().map_or(FIRST, |(id, _)| *id);
        let id = (near.saturating_sub(100)..near + 156)
            .find(|id| *id as u8 == block.media[0])
            .unwrap();
        assert_eq!(block.media, media(id), "block {id}");
        out.push((id, block.discontinuity));
    }
    out
}

fn assert_consecutive(blocks: &[(u32, bool)]) {
    assert!(blocks.windows(2).all(|pair| pair[1].0 == pair[0].0 + 1));
    assert!(blocks.iter().all(|(_, discontinuity)| !discontinuity));
}

#[tokio::test(start_paused = true)]
async fn plays_consecutive_blocks_from_a_keyframe() {
    let fake = fake(vec![Script::default(); 2]);
    let mut stream = open(&address(), fake.clone(), BEHIND).await.unwrap();
    let blocks = read(&mut stream, 200).await;
    assert_consecutive(&blocks);
    // The newest block is FIRST + 105; 15 s is 30 blocks behind it, then back to a keyframe.
    assert_eq!(blocks[0].0, FIRST + 72);
    let stats = stream.stats().snapshot();
    assert_eq!((stats.peers, stats.block_ms, stats.skips), (2, 500, 0));
    assert!(stats.downloaded > 0 && stats.buffered_blocks <= 16);
    // Nothing is fetched twice, and both peers are used.
    let mut served = fake.served.lock().unwrap().clone();
    assert!((4000..4002).all(|port| served.iter().any(|(by, _)| *by == port)));
    served.sort_by_key(|(_, id)| *id);
    assert!(served.windows(2).all(|pair| pair[0].1 != pair[1].1));
}

#[tokio::test(start_paused = true)]
async fn asks_another_peer_when_a_request_goes_unanswered_or_is_refused() {
    let missing: Vec<u32> = (FIRST + 80..FIRST + 200).step_by(9).collect();
    let broken = Script {
        silent: missing.clone(),
        ..Script::default()
    };
    let refusing = Script {
        denies: missing.iter().map(|id| id + 1).collect(),
        ..Script::default()
    };
    let mut stream = open(&address(), fake(vec![broken, refusing]), BEHIND)
        .await
        .unwrap();
    assert_consecutive(&read(&mut stream, 150).await);
    assert_eq!(stream.stats().snapshot().skips, 0);
}

#[tokio::test(start_paused = true)]
async fn skips_a_block_nobody_has_and_marks_the_gap() {
    for script in [
        Script {
            lacks: vec![FIRST + 80, FIRST + 81],
            ..Script::default()
        },
        Script {
            denies: vec![FIRST + 80, FIRST + 81],
            ..Script::default()
        },
    ] {
        let mut stream = open(&address(), fake(vec![script]), BEHIND).await.unwrap();
        let blocks = read(&mut stream, 60).await;
        let gaps: Vec<_> = blocks.iter().filter(|(_, gap)| *gap).collect();
        assert!(blocks.iter().all(|(id, _)| *id != FIRST + 80));
        assert!(!gaps.is_empty() && gaps.len() <= 2, "{gaps:?}");
        assert!(blocks.contains(&(FIRST + 82, true)));
        assert!(stream.stats().snapshot().skips >= gaps.len() as u64);
    }
}

#[tokio::test(start_paused = true)]
async fn reconnects_to_a_peer_that_keeps_closing() {
    let script = Script {
        close_after: Some(Duration::from_secs(31)),
        ..Script::default()
    };
    let fake = fake(vec![script]);
    let mut stream = open(&address(), fake.clone(), BEHIND).await.unwrap();
    // About five sessions, each followed by a 15 s wait that the start distance absorbs.
    assert_consecutive(&read(&mut stream, 400).await);
    assert!(fake.dials.load(Relaxed) >= 4);
    assert!(stream.stats().snapshot().reconnects >= 3);
}

#[tokio::test(start_paused = true)]
async fn a_slow_reader_skips_instead_of_buffering_without_limit() {
    let fake = fake(vec![Script::default()]);
    let mut stream = open(&address(), fake.clone(), BEHIND).await.unwrap();
    read(&mut stream, 5).await;
    sleep(Duration::from_secs(300)).await;
    let held = stream.stats().snapshot().buffered_blocks;
    assert!(held <= 16, "{held}");
    assert!(fake.served.lock().unwrap().len() <= 5 + 3 + 16);
    // The held blocks are still good; then playback jumps to the current window.
    let mut gaps = 0;
    for _ in 0..60 {
        gaps += usize::from(stream.next().await.unwrap().discontinuity);
    }
    assert_eq!(gaps, 1);
}

#[tokio::test(start_paused = true)]
async fn restarts_when_the_block_clock_wraps() {
    let script = Script {
        jump: Some((Duration::from_secs(60), -900)),
        ..Script::default()
    };
    let mut stream = open(&address(), fake(vec![script]), BEHIND).await.unwrap();
    let mut gaps = 0;
    for _ in 0..300 {
        gaps += usize::from(stream.next().await.unwrap().discontinuity);
    }
    assert_eq!(gaps, 1);
}

#[tokio::test(start_paused = true)]
async fn a_paused_channel_ends_without_replaying_media() {
    let script = Script {
        pause_after: Duration::from_secs(20),
        ..Script::default()
    };
    let mut stream = open(&address(), fake(vec![script]), BEHIND).await.unwrap();
    let mut seen = Vec::new();
    let ended = loop {
        match stream.next().await {
            Ok(block) => seen.push(block),
            Err(ended) => break ended,
        }
    };
    assert_eq!(ended, StreamError::Stalled);
    assert_eq!(stream.next().await.unwrap_err(), StreamError::Stalled);
    // From FIRST + 72 to the last block of the final window.
    assert_eq!(seen.len(), 40 + 105 - 72 + 1);
    assert!(seen.iter().all(|block| !block.discontinuity));
}

#[tokio::test(start_paused = true)]
async fn reports_why_a_channel_did_not_play() {
    let unreachable = fake(vec![]);
    unreachable.replies.lock().unwrap()[0]["peers"] = json!([record(0), record(1)]);
    let mut stream = open(&address(), unreachable.clone(), BEHIND).await.unwrap();
    assert_eq!(stream.next().await.unwrap_err(), StreamError::NoPeers);
    assert!(unreachable.dials.load(Relaxed) >= 4, "retries");

    let not_ts = Script {
        media_type: 2,
        ..Script::default()
    };
    let mut stream = open(&address(), fake(vec![not_ts]), BEHIND).await.unwrap();
    assert_eq!(
        stream.next().await.unwrap_err(),
        StreamError::UnsupportedMedia
    );

    for (reply, expected) in [
        (json!({"result_code": "-104"}), OpenError::Offline),
        (json!({"result_code": "-210"}), OpenError::Refused(-210)),
        (json!([]), OpenError::MalformedReply),
        (
            json!({"result_code": "-111", "redirect_url": "http://x"}),
            OpenError::Redirect,
        ),
        (
            json!({"result_code": "-111", "redirect_url": "sop://b.example:80/1"}),
            OpenError::Redirect,
        ),
    ] {
        let broker = fake(vec![]);
        *broker.replies.lock().unwrap() = vec![reply];
        let error = open(&address(), broker.clone(), BEHIND).await.err();
        assert_eq!(error, Some(expected));
        assert!(broker.posts.load(Relaxed) <= 4);
    }
}

#[tokio::test(start_paused = true)]
async fn follows_a_redirect() {
    let fake = fake(vec![Script::default()]);
    let target = format!("sop://other.example:80/{CHANNEL}");
    let redirect = json!({"result_code": "-111", "redirect_url": target});
    fake.replies.lock().unwrap().insert(0, redirect);
    let elsewhere = "sop://broker.example:80/5".parse().unwrap();
    let mut stream = open(&elsewhere, fake, BEHIND).await.unwrap();
    assert_consecutive(&read(&mut stream, 10).await);
}

#[tokio::test(start_paused = true)]
async fn finds_new_peers_through_the_broker() {
    let fake = fake(vec![Script::default()]);
    let empty = json!({"result_code": "0", "peers": []});
    fake.replies.lock().unwrap().insert(0, empty);
    let mut stream = open(&address(), fake.clone(), BEHIND).await.unwrap();
    assert_consecutive(&read(&mut stream, 10).await);
    assert_eq!(fake.posts.load(Relaxed), 2);
}

#[tokio::test(start_paused = true)]
async fn shutdown_and_drop_stop_every_session() {
    let fake = fake(vec![Script::default(); 3]);
    let mut stream = open(&address(), fake.clone(), BEHIND).await.unwrap();
    read(&mut stream, 5).await;
    assert_eq!(fake.live.load(Relaxed), 3);
    // The goodbye is best effort, so let the transfers in flight finish first.
    sleep(Duration::from_secs(2)).await;
    stream.shutdown().await;
    assert_eq!(stream.next().await.unwrap_err(), StreamError::Closed);
    sleep(Duration::from_secs(1)).await;
    assert_eq!(fake.live.load(Relaxed), 0);
    assert_eq!(fake.quits.load(Relaxed), 3);

    let mut stream = open(&address(), fake.clone(), BEHIND).await.unwrap();
    read(&mut stream, 5).await;
    drop(stream);
    sleep(Duration::from_secs(1)).await;
    assert_eq!(fake.live.load(Relaxed), 0);
}

#[tokio::test(start_paused = true)]
async fn starts_without_waiting_for_a_timer() {
    for upload in [None, Some(upload(2))] {
        let options = Options {
            behind: BEHIND,
            upload,
        };
        let began = tokio::time::Instant::now();
        let fake = fake(vec![Script::default()]);
        let stream = super::open(&address(), fake, options).await;
        stream.unwrap().next().await.unwrap();
        assert!(began.elapsed() < Duration::from_millis(400));
    }
}

#[tokio::test(start_paused = true)]
async fn the_start_distance_is_bounded_by_the_window() {
    // The oldest quarter ends at 26. Its keyframe at 24 is not used, even with none in between.
    for (seconds, expected) in [(0, FIRST + 104), (30, FIRST + 44), (3600, FIRST + 26)] {
        let fake = fake(vec![Script::default()]);
        let behind = Duration::from_secs(seconds);
        let mut stream = open(&address(), fake, behind).await.unwrap();
        assert_eq!(read(&mut stream, 1).await[0].0, expected, "{seconds}");
    }
}

#[tokio::test(start_paused = true)]
async fn viewers_supply_each_other_over_udp() {
    let lan = Arc::new(Lan::default());
    let source = fake(vec![Script::default(); 2]);
    let first = join(&lan, [198, 51, 100, 1], &source, false, upload(2)).await;
    let first_stats = first.stats();
    let first = watch(first);
    sleep(Duration::from_secs(20)).await;

    // The second only knows the first, and the third only the second.
    lan.lose_one_in.store(20, Relaxed);
    let broker = only(&lan, [198, 51, 100, 1], 81, 0);
    let second = join(&lan, [198, 51, 100, 2], &broker, false, upload(2)).await;
    let second_stats = second.stats();
    let second = watch(second);
    sleep(Duration::from_secs(20)).await;
    let last_broker = only(&lan, [198, 51, 100, 2], 81, 0);
    let mut third = join(&lan, [198, 51, 100, 3], &last_broker, false, upload(2)).await;
    assert_consecutive(&read(&mut third, 200).await);
    let third_stats = third.stats().snapshot();
    assert_eq!(third_stats.skips, 0);
    assert!(
        second_stats.snapshot().uploaded + first_stats.snapshot().uploaded > third_stats.downloaded
    );
    // The second passed on the first, so the third uses both.
    assert_eq!(third_stats.peers, 2);

    // The broker hears where the client can be reached, and that it left.
    third.shutdown().await;
    let reports = last_broker.reports.lock().unwrap().clone();
    let (verb, status) = &reports[0];
    assert_eq!(
        (verb.as_str(), &status["link_type"]),
        ("peer_status", &json!("81"))
    );
    assert_eq!(status["external_ip"], "198.51.100.3");
    assert!(reports.iter().any(|(_, status)| status["peers"] == "2"));
    assert_eq!(reports.last().unwrap().0, "del_peer");
    first.abort();
    second.abort();
}

#[tokio::test(start_paused = true)]
async fn uploads_over_inbound_tcp_and_turns_away_the_rest() {
    let lan = Arc::new(Lan::default());
    let source = fake(vec![Script::default(); 2]);
    let first = join(&lan, [198, 51, 100, 1], &source, true, upload(1)).await;
    let first_stats = first.stats();
    let first = watch(first);
    sleep(Duration::from_secs(20)).await;
    let broker = only(&lan, [198, 51, 100, 1], 82, 2);
    let mut second = join(&lan, [198, 51, 100, 2], &broker, false, upload(2)).await;
    assert_consecutive(&read(&mut second, 100).await);
    assert!(first_stats.snapshot().uploaded > 0);
    // The first is now full. It names its other peers, which are enough to play.
    let mut third = join(&lan, [198, 51, 100, 3], &broker, false, upload(2)).await;
    assert_consecutive(&read(&mut third, 50).await);
    first.abort();
}

#[tokio::test(start_paused = true)]
async fn a_client_that_only_downloads_accepts_nobody() {
    let lan = Arc::new(Lan::default());
    let source = fake(vec![Script::default()]);
    let node = |ip| Node {
        lan: lan.clone(),
        ip,
        others: source.clone(),
        listens: true,
    };
    let stream = open(&address(), Arc::new(node([198, 51, 100, 1])), BEHIND).await;
    let first = watch(stream.unwrap());
    sleep(Duration::from_secs(5)).await;
    let broker = only(&lan, [198, 51, 100, 1], 83, 0);
    let mut second = join(&lan, [198, 51, 100, 2], &broker, false, upload(2)).await;
    assert_eq!(second.next().await.unwrap_err(), StreamError::NoPeers);
    first.abort();
}

/// The limit and the proxy may change while a channel plays.
#[tokio::test(start_paused = true)]
async fn follows_the_inbound_limit_and_a_proxy_that_takes_over() {
    let lan = Arc::new(Lan::default());
    let source = fake(vec![Script::default(); 2]);
    let (limit, max_inbound) = tokio::sync::watch::channel(0);
    let policy = Upload {
        max_inbound,
        ..upload(0)
    };
    let first = join(&lan, [198, 51, 100, 1], &source, true, policy).await;
    let first_stats = first.stats();
    let first = watch(first);
    sleep(Duration::from_secs(20)).await;
    let peers = || first_stats.snapshot().peers;
    let broker = only(&lan, [198, 51, 100, 1], 82, 2);
    let second = watch(join(&lan, [198, 51, 100, 2], &broker, false, upload(0)).await);
    sleep(Duration::from_secs(10)).await;
    assert_eq!(peers(), 2, "only the scripted ones");
    limit.send(1).unwrap();
    sleep(Duration::from_secs(120)).await;
    assert_eq!(peers(), 3);
    // Between two ticks of the scheduler, to see that it does not wait for one.
    sleep(Duration::from_millis(100)).await;
    limit.send(0).unwrap();
    sleep(Duration::from_millis(1)).await;
    assert_eq!(peers(), 2);
    limit.send(1).unwrap();
    sleep(Duration::from_secs(600)).await;
    assert_eq!(peers(), 3);

    let status = || source.reports.lock().unwrap().last().unwrap().1.clone();
    let direct = status();
    assert_eq!(direct["external_ip"], "0.0.0.0", "nobody told it over UDP");
    lan.proxied.store(true, Relaxed);
    sleep(Duration::from_secs(61)).await;
    let proxied = status();
    assert_ne!(proxied["peer_id"], direct["peer_id"]);
    assert_eq!(proxied["link_type"], "82");
    assert_eq!(peers(), 2);
    first.abort();
    second.abort();
}

#[tokio::test(start_paused = true)]
async fn a_proxy_that_takes_over_hides_the_learned_address() {
    let lan = Arc::new(Lan::default());
    let source = fake(vec![Script::default()]);
    let first = join(&lan, [198, 51, 100, 1], &source, false, upload(2)).await;
    let first = watch(first);
    sleep(Duration::from_secs(5)).await;
    let broker = only(&lan, [198, 51, 100, 1], 81, 1);
    let second = join(&lan, [198, 51, 100, 2], &broker, false, upload(2)).await;
    let stats = second.stats();
    let second = watch(second);
    sleep(Duration::from_secs(70)).await;
    assert_eq!(stats.snapshot().peers, 2);
    let status = || broker.reports.lock().unwrap().last().unwrap().1.clone();
    assert_eq!(status()["external_ip"], "198.51.100.2");
    let before = status()["peer_id"].clone();
    lan.proxied.store(true, Relaxed);
    sleep(Duration::from_secs(1)).await;
    assert_eq!(stats.snapshot().peers, 1, "the one over UDP is gone");
    sleep(Duration::from_secs(60)).await;
    assert!(!status().to_string().contains("198.51.100.2"));
    assert_ne!(status()["peer_id"], before);
    second.abort();
    first.abort();
}

/// The proxy may take over after a request was written and before it is sent.
#[tokio::test(start_paused = true)]
async fn a_request_for_a_direct_connection_never_uses_the_proxy() {
    // Every request but the last is redirected. The proxy takes over during request `at`, and
    // the repeated request is no redirect, so three of them are still allowed.
    for (redirects, at, identities) in [(1, 1, 1), (1, 2, 2), (3, 4, 2)] {
        let lan = Arc::new(Lan::default());
        lan.proxied_at.store(at, Relaxed);
        let source = fake(vec![Script::default()]);
        let redirect = json!({"result_code": "-111",
            "redirect_url": format!("sop://other.example:80/{CHANNEL}")});
        for _ in 0..redirects {
            let mut replies = source.replies.lock().unwrap();
            replies.insert(0, redirect.clone());
        }
        let mut stream = join(&lan, [198, 51, 100, 1], &source, false, upload(2)).await;
        assert_consecutive(&read(&mut stream, 5).await);
        let sent = source.registrations.lock().unwrap().clone();
        assert_eq!(sent.len(), redirects + 1, "each step was accepted once");
        let mut ids: Vec<_> = sent
            .iter()
            .map(|sent| sent["peer_id"].to_string())
            .collect();
        ids.dedup();
        assert_eq!(ids.len(), identities);
    }
}

#[tokio::test(start_paused = true)]
async fn a_direct_connection_never_shows_the_proxied_identity() {
    let lan = Arc::new(Lan::default());
    lan.proxied_by_dial.store(true, Relaxed);
    let source = fake(vec![Script::default()]);
    let mut stream = join(&lan, [198, 51, 100, 1], &source, false, upload(2)).await;
    sleep(Duration::from_secs(5)).await;
    let count = |count: &std::sync::atomic::AtomicUsize| count.load(Relaxed);
    assert_eq!((count(&source.dials), count(&source.live)), (1, 0));
    // The next attempt goes through the proxy.
    assert_consecutive(&read(&mut stream, 5).await);
    assert_eq!(count(&source.live), 1);
}

const FRESH: Duration = Duration::ZERO;
const WAIT: Duration = Duration::from_millis(300);

#[tokio::test(start_paused = true)]
async fn reports_peers_position_and_the_block_window() {
    let fake = fake(vec![Script::default(); 2]);
    let mut stream = open(&address(), fake, BEHIND).await.unwrap();
    let stats = stream.stats();
    assert!(stats.peers().is_empty() && stats.position().is_none());
    read(&mut stream, 8).await;
    // Nobody reads for a moment, so that the buffer fills.
    sleep(Duration::from_secs(3)).await;

    let peers = stats.peers();
    assert_eq!(peers.len(), 2);
    let position = stats.position().unwrap();
    let (pos, last) = (position.pos.unwrap(), position.last.unwrap());
    for row in &peers {
        let peer = &row.peer;
        assert!(peer.addr.is_some() && peer.connected_for > Duration::from_secs(3));
        assert_eq!(peer.direction, PeerDirection::Outbound);
        assert_eq!(peer.source, Some(PeerSource::Discovery));
        assert!(peer.am_choking && !peer.peer_choking && !peer.peer_interested);
        assert!(peer.downloaded > 0 && peer.uploaded == 0);
        assert!(peer.delivery_ms.is_some() && peer.unanswered_timeouts == 0);
        assert_eq!(row.has_percent, Some(100.0));
        let (first, newest) = peer.window.unwrap();
        assert!(first < pos && newest >= last);
    }
    let downloaded: u64 = peers.iter().map(|row| row.peer.downloaded).sum();
    assert!(downloaded >= stats.snapshot().downloaded);
    assert_eq!(last, pos + 15, "as far as requests may go");
    assert!(position.head.unwrap() > last);
    assert_eq!(position.buffer_pieces, 16);
    assert_eq!(position.buffer_pieces_ms, 16 * 500);
    assert!(
        position.delivered.is_none(),
        "it would end the startup buffer"
    );

    let (_, window) = stats.block_window().read(FRESH, WAIT).await.unwrap();
    assert_eq!((window.pos, window.to), (pos, last));
    assert_eq!(window.delivered, Some(pos));
    assert_eq!(window.states, "p".repeat(16) + &"h".repeat(16));

    let mut changes = PeerChanges::default();
    stats.drain_peer_changes(&mut changes);
    assert_eq!((changes.joined(), changes.dropped()), (2, 0));
    assert!(changes.changes().iter().all(|change| change.addr.is_some()));
    stream.shutdown().await;
    assert!(stats.peers().is_empty());
    stats.drain_peer_changes(&mut changes);
    assert_eq!((changes.joined(), changes.dropped()), (0, 2));
}

#[tokio::test(start_paused = true)]
async fn the_block_window_shows_requests_nobody_answers() {
    let stuck = FIRST + 80;
    let script = Script {
        silent: vec![stuck],
        ..Script::default()
    };
    let fake = fake(vec![script]);
    let mut stream = open(&address(), fake, BEHIND).await.unwrap();
    let stats = stream.stats();
    // The block before the one that never comes.
    read(&mut stream, 8).await;
    sleep(Duration::from_secs(1)).await;
    let (_, window) = stats.block_window().read(FRESH, WAIT).await.unwrap();
    assert_eq!(window.pos, u64::from(stuck));
    assert!(window.states[16..].starts_with("rh"), "{}", window.states);
    assert_eq!(window.in_flight, [(u64::from(stuck), 1)]);
    sleep(Duration::from_secs(3)).await;
    assert!(stats.peers()[0].peer.unanswered_timeouts > 0);
}

#[tokio::test(start_paused = true)]
async fn reports_peers_that_connected_to_us() {
    let lan = Arc::new(Lan::default());
    let source = fake(vec![Script::default(); 2]);
    let first = join(&lan, [198, 51, 100, 1], &source, true, upload(1)).await;
    let first_stats = first.stats();
    let first = watch(first);
    sleep(Duration::from_secs(20)).await;
    let broker = only(&lan, [198, 51, 100, 1], 82, 2);
    let second = join(&lan, [198, 51, 100, 2], &broker, false, upload(2)).await;
    let second_stats = second.stats();
    let second = watch(second);
    sleep(Duration::from_secs(30)).await;

    let peers = first_stats.peers();
    let inbound = |row: &&PeerStatsRow| row.peer.direction == PeerDirection::Inbound;
    let row = peers.iter().find(inbound).unwrap();
    let (peer, rate) = (&row.peer, row.upload_rate);
    assert_eq!(peer.source, Some(PeerSource::Incoming));
    assert_eq!(peer.addr.unwrap().ip().octets(), [198, 51, 100, 2]);
    assert_eq!(peer.client.version, Some(651));
    assert!(peer.peer_interested && !peer.am_choking);
    assert!(peer.uploaded > 0 && rate > 0);
    assert_eq!(peer.uploaded, first_stats.snapshot().uploaded);
    // The second heard of the scripted peers only from the first.
    let sources: Vec<_> = second_stats.peers().iter().map(|r| r.peer.source).collect();
    assert!(sources.contains(&Some(PeerSource::Discovery)));
    assert!(sources.contains(&Some(PeerSource::Pex)));
    first.abort();
    second.abort();
}
