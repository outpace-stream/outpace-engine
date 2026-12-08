//! Synthetic fixtures only: local HTTP origins on loopback (admitted by an explicit
//! non-global test policy) and generated TS packets. No real origin, URL or identifier.
use super::*;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{extract::State, routing::any, Router};
use futures::StreamExt;
use std::sync::atomic::AtomicUsize;
use tokio::net::TcpListener;

type Handler = dyn Fn(&str) -> Response + Send + Sync;
type Agents = Arc<Mutex<Vec<String>>>;

struct Fixture {
    address: std::net::SocketAddr,
    abort: tokio::task::AbortHandle,
    calls: Arc<Mutex<Vec<String>>>,
    agents: Agents,
}

impl Fixture {
    async fn new(handler: impl Fn(&str) -> Response + Send + Sync + 'static) -> Self {
        let calls = Arc::new(Mutex::new(Vec::new()));
        let agents = Arc::new(Mutex::new(Vec::new()));
        let captured = calls.clone();
        let captured_agents = agents.clone();
        let handler: Arc<Handler> = Arc::new(move |path| {
            captured.lock().unwrap().push(path.to_owned());
            handler(path)
        });
        let app = Router::new()
            .fallback(any(
                |State((handler, agents)): State<(Arc<Handler>, Agents)>,
                 request: Request<Body>| async move {
                    let agent = request
                        .headers()
                        .get("user-agent")
                        .map(|value| value.to_str().unwrap().to_owned())
                        .unwrap_or_default();
                    agents.lock().unwrap().push(agent);
                    handler(&request.uri().to_string())
                },
            ))
            .with_state((handler, captured_agents));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        Self {
            address,
            abort: server.abort_handle(),
            calls,
            agents,
        }
    }
    fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.address)
    }
    fn count(&self, path: &str) -> usize {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|p| p.as_str() == path)
            .count()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.abort.abort();
    }
}

fn test_policy() -> FetchPolicy {
    FetchPolicy {
        allow_non_global: true,
    }
}

fn service() -> Arc<HlsAsTs> {
    HlsAsTs::new(test_policy())
}

impl HlsAsTs {
    fn with_idle_timeout(policy: FetchPolicy, idle: Duration) -> Arc<Self> {
        Self::with_timeouts(policy, idle, REQUEST_TIMEOUT)
    }
}

/// `packets` synthetic TS packets whose payload bytes all equal `tag`.
fn segment(tag: u8, packets: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(packets * TS_PACKET);
    for _ in 0..packets {
        out.push(TS_SYNC);
        out.extend_from_slice(&[0x01, 0x00, 0x10]);
        out.extend(std::iter::repeat_n(tag, TS_PACKET - 4));
    }
    out
}

fn playlist(response: String) -> Response {
    (
        [("content-type", "application/vnd.apple.mpegurl")],
        response,
    )
        .into_response()
}

fn media(first: u64, count: u64, ended: bool) -> String {
    let mut text = format!("#EXTM3U\n#EXT-X-TARGETDURATION:1\n#EXT-X-MEDIA-SEQUENCE:{first}\n");
    for sequence in first..first + count {
        text.push_str(&format!("#EXTINF:1.0,\nseg/{sequence}.ts\n"));
    }
    if ended {
        text.push_str("#EXT-X-ENDLIST\n");
    }
    text
}

fn ts(body: Vec<u8>) -> Response {
    ([("content-type", "video/mp2t")], body).into_response()
}

fn segment_response(path: &str) -> Option<Response> {
    let sequence: u8 = path
        .strip_prefix("/live/seg/")?
        .strip_suffix(".ts")?
        .parse()
        .ok()?;
    Some(ts(segment(sequence, 4)))
}

async fn collect(stream: TsStream) -> Result<Vec<u8>, std::io::Error> {
    let mut body = Vec::new();
    let mut stream = Box::pin(stream.into_stream());
    while let Some(piece) = stream.next().await {
        body.extend_from_slice(&piece?);
    }
    Ok(body)
}

fn closed() -> watch::Receiver<bool> {
    watch::channel(false).1
}

async fn wait_idle(service: &HlsAsTs) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while service.active_viewers() != 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("viewer task ended");
}

#[test]
fn aligner_forwards_aligned_runs_zero_copy() {
    let mut aligner = TsAligner::default();
    let frame = Bytes::from(segment(1, 3));
    let pointer = frame.as_ptr();
    let (joined, body) = aligner.push(frame).unwrap();
    assert!(joined.is_none());
    let body = body.unwrap();
    assert_eq!(body.len(), 3 * TS_PACKET);
    assert_eq!(
        body.as_ptr(),
        pointer,
        "aligned runs are slices, not copies"
    );
    assert_eq!(aligner.finish_segment(), 0);
}

#[test]
fn aligner_reassembles_packets_split_across_frames() {
    let source = segment(2, 5);
    for split in [1, 100, TS_PACKET - 1, TS_PACKET + 1, 2 * TS_PACKET + 7] {
        let mut aligner = TsAligner::default();
        let mut out = Vec::new();
        for frame in [
            &source[..split],
            &source[split..split + 3],
            &source[split + 3..],
        ] {
            let (joined, body) = aligner.push(Bytes::copy_from_slice(frame)).unwrap();
            for piece in [joined, body].into_iter().flatten() {
                assert_eq!(piece.len() % TS_PACKET, 0);
                out.extend_from_slice(&piece);
            }
        }
        assert_eq!(aligner.finish_segment(), 0);
        assert_eq!(out, source, "split at {split}");
    }
}

#[test]
fn aligner_drops_a_trailing_partial_packet_and_realigns() {
    let mut aligner = TsAligner::default();
    let mut first = segment(3, 2);
    first.extend_from_slice(&segment(3, 1)[..50]);
    let (_, body) = aligner.push(Bytes::from(first)).unwrap();
    assert_eq!(body.unwrap().len(), 2 * TS_PACKET);
    assert_eq!(aligner.finish_segment(), 50);
    aligner.begin_segment();
    let next = segment(4, 1);
    let (joined, body) = aligner.push(Bytes::from(next.clone())).unwrap();
    assert!(joined.is_none());
    assert_eq!(body.unwrap().as_ref(), next.as_slice());
}

#[test]
fn aligner_refuses_bodies_that_are_not_ts() {
    for body in [
        b"ftypisom........".to_vec(),
        // ID3-tagged raw AAC.
        b"ID3\x04\x00\x00\x00\x00\x00\x00".to_vec(),
        {
            let mut lost = segment(5, 3);
            lost[TS_PACKET * 2] = 0;
            lost
        },
        {
            let mut tail = segment(5, 1);
            tail.push(0);
            tail
        },
    ] {
        assert_eq!(
            TsAligner::default().push(Bytes::from(body)),
            Err(NotTs),
            "non-TS body accepted"
        );
    }
    let mut aligner = TsAligner::default();
    aligner
        .push(Bytes::from(segment(6, 1)[..10].to_vec()))
        .unwrap();
    let mut bad = segment(6, 2)[10..].to_vec();
    bad[TS_PACKET - 10] = 0;
    assert_eq!(aligner.push(Bytes::from(bad)), Err(NotTs));
}

fn parsed(text: &str) -> Playlist {
    Playlist::parse(text.as_bytes(), REQUEST_TIMEOUT).unwrap()
}

#[test]
fn cursor_joins_the_live_edge_and_follows_sequences() {
    let now = Instant::now();
    let mut cursor = Cursor::default();
    let plan = cursor.plan(&parsed(&media(10, 6, false)), now);
    assert_eq!(plan.segments, 3..6, "starts START_BACK segments back");
    cursor.next = Some(16);
    let plan = cursor.plan(&parsed(&media(12, 6, false)), now);
    assert_eq!((plan.segments, plan.skipped, plan.reset), (4..6, 0, false));
    // A stale reload yields nothing new.
    assert_eq!(
        cursor.plan(&parsed(&media(11, 5, false)), now).segments,
        5..5
    );
    // Fell behind the window: continue from its first segment.
    let plan = cursor.plan(&parsed(&media(20, 4, false)), now);
    assert_eq!((plan.segments, plan.skipped), (0..4, 4));
    // Sequence restarted far behind: rejoin the live edge.
    cursor.next = Some(1000);
    let plan = cursor.plan(&parsed(&media(0, 5, false)), now);
    assert_eq!((plan.segments, plan.reset), (2..5, true));
    // A small restart leaves the window wholly behind: wait out a stale reload for three
    // target durations (clamped to BEHIND_MIN), then rejoin.
    cursor.next = Some(6);
    let restarted = parsed(&media(0, 3, false));
    let plan = cursor.plan(&restarted, now);
    assert_eq!((plan.segments, plan.reset), (3..3, false));
    let plan = cursor.plan(&restarted, now + Duration::from_secs(2));
    assert_eq!((plan.segments, plan.reset), (3..3, false));
    // Still frozen after three target durations: a stale cached copy, not a restart.
    let plan = cursor.plan(&restarted, now + Duration::from_secs(3));
    assert_eq!((plan.segments, plan.reset), (3..3, false));
    // Advancing while still behind: a restart.
    let plan = cursor.plan(&parsed(&media(1, 3, false)), now + Duration::from_secs(3));
    assert_eq!((plan.segments, plan.reset), (0..3, true));
    // An empty window plans nothing.
    assert!(cursor
        .plan(&parsed("#EXTM3U\n#EXT-X-TARGETDURATION:1\n"), now)
        .segments
        .is_empty());
}

#[tokio::test]
async fn follows_the_highest_bandwidth_variant_from_the_live_edge_in_order() {
    let reloads = Arc::new(AtomicUsize::new(0));
    let seen = reloads.clone();
    let fixture = Fixture::new(move |path| match path {
        "/master.m3u8" => playlist(
            "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=2\n/live/index.m3u8\n#EXT-X-STREAM-INF:BANDWIDTH=1\nlow/index.m3u8\n"
                .into(),
        ),
        "/live/index.m3u8" => {
            if seen.fetch_add(1, Ordering::SeqCst) == 0 {
                playlist(media(10, 5, false))
            } else {
                playlist(media(11, 5, true))
            }
        }
        _ => segment_response(path).unwrap_or_else(|| StatusCode::NOT_FOUND.into_response()),
    })
    .await;
    let service = service();
    let stream = service
        .open(&fixture.url("/master.m3u8"), closed(), None, None)
        .await
        .unwrap();
    let body = collect(stream).await.unwrap();
    let expected: Vec<u8> = [12, 13, 14, 15]
        .into_iter()
        .flat_map(|tag| segment(tag, 4))
        .collect();
    assert_eq!(body, expected);
    for skipped in ["/live/seg/10.ts", "/live/seg/11.ts", "/low/index.m3u8"] {
        assert_eq!(fixture.count(skipped), 0, "{skipped} must not be fetched");
    }
    for fetched in [12, 13, 14, 15] {
        assert_eq!(fixture.count(&format!("/live/seg/{fetched}.ts")), 1);
    }
    wait_idle(&service).await;
}

#[tokio::test]
async fn redirects_are_followed_for_playlists_and_segments() {
    let fixture = Fixture::new(|path| match path {
        "/start.m3u8" => (StatusCode::FOUND, [("location", "/live/index.m3u8")]).into_response(),
        "/live/index.m3u8" => playlist(
            "#EXTM3U\n#EXT-X-TARGETDURATION:1\n#EXTINF:1,\nhop.ts\n#EXT-X-ENDLIST\n".into(),
        ),
        "/live/hop.ts" => {
            (StatusCode::TEMPORARY_REDIRECT, [("location", "seg/7.ts")]).into_response()
        }
        _ => segment_response(path).unwrap_or_else(|| StatusCode::NOT_FOUND.into_response()),
    })
    .await;
    let stream = service()
        .open(&fixture.url("/start.m3u8"), closed(), None, None)
        .await
        .unwrap();
    // Relative segment references resolve against the final (redirected) playlist URL.
    assert_eq!(collect(stream).await.unwrap(), segment(7, 4));
}

#[tokio::test]
async fn encrypted_fmp4_and_nested_masters_are_refused_before_answering() {
    let fixture = Fixture::new(|path| match path {
        "/aes.m3u8" => playlist(
            "#EXTM3U\n#EXT-X-KEY:METHOD=AES-128,URI=\"key\"\n#EXTINF:1,\na.ts\n".into(),
        ),
        "/sample-aes.m3u8" => playlist(
            "#EXTM3U\n#EXT-X-KEY:METHOD=SAMPLE-AES,URI=\"skd://k\",KEYFORMAT=\"com.apple.streamingkeydelivery\"\n#EXTINF:1,\na.ts\n".into(),
        ),
        "/session-key.m3u8" => playlist(
            "#EXTM3U\n#EXT-X-SESSION-KEY:METHOD=AES-128,URI=\"key\"\n#EXT-X-STREAM-INF:BANDWIDTH=1\naes.m3u8\n".into(),
        ),
        "/fmp4.m3u8" => playlist(
            "#EXTM3U\n#EXT-X-MAP:URI=\"init.mp4\"\n#EXTINF:1,\na.m4s\n".into(),
        ),
        "/long.m3u8" => playlist(
            "#EXTM3U\n#EXT-X-TARGETDURATION:30\n#EXTINF:30,\na.ts\n".into(),
        ),
        "/long-segment.m3u8" => playlist("#EXTM3U\n#EXTINF:25.5,\na.ts\n".into()),
        "/external-audio.m3u8" => playlist(
            "#EXTM3U\n#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"a\",NAME=\"x\",URI=\"a.m3u8\"\n#EXT-X-STREAM-INF:BANDWIDTH=1,AUDIO=\"a\"\nmedia.m3u8\n".into(),
        ),
        "/range.m3u8" => playlist("#EXTM3U\n#EXTINF:1,\n#EXT-X-BYTERANGE:376@0\na.ts\n".into()),
        "/nested.m3u8" => playlist("#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1\nmaster2.m3u8\n".into()),
        "/master2.m3u8" => playlist("#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1\nmedia.m3u8\n".into()),
        "/renditions-only.m3u8" => playlist(
            "#EXTM3U\n#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"a\",NAME=\"x\",URI=\"a.m3u8\"\n".into(),
        ),
        _ => StatusCode::NOT_FOUND.into_response(),
    })
    .await;
    let service = service();
    for path in [
        "/aes.m3u8",
        "/sample-aes.m3u8",
        "/session-key.m3u8",
        "/fmp4.m3u8",
        "/range.m3u8",
        "/long.m3u8",
        "/long-segment.m3u8",
        "/external-audio.m3u8",
        "/nested.m3u8",
        "/renditions-only.m3u8",
    ] {
        let error = service
            .open(&fixture.url(path), closed(), None, None)
            .await
            .err()
            .unwrap_or_else(|| panic!("{path} accepted"));
        assert_eq!(error, OriginError::UnsupportedPlaylist, "{path}");
    }
    assert_eq!(fixture.count("/key"), 0, "keys are never fetched");
    assert_eq!(service.active_viewers(), 0);
}

#[tokio::test]
async fn non_ts_segments_abort_the_body() {
    let fixture = Fixture::new(|path| match path {
        "/live.m3u8" => {
            playlist("#EXTM3U\n#EXT-X-TARGETDURATION:1\n#EXTINF:1,\na.aac\n#EXT-X-ENDLIST\n".into())
        }
        "/a.aac" => (
            [("content-type", "audio/aac")],
            b"ID3\x04\x00 raw audio".to_vec(),
        )
            .into_response(),
        _ => StatusCode::NOT_FOUND.into_response(),
    })
    .await;
    let stream = service()
        .open(&fixture.url("/live.m3u8"), closed(), None, None)
        .await
        .unwrap();
    let error = collect(stream).await.unwrap_err();
    assert_eq!(error.to_string(), "unsupported_origin_segment");
}

#[tokio::test]
async fn origin_errors_and_policy_are_reported_before_streaming() {
    let fixture = Fixture::new(|path| match path {
        "/gone.m3u8" => StatusCode::FORBIDDEN.into_response(),
        "/junk.m3u8" => playlist("not a playlist".into()),
        _ => StatusCode::NOT_FOUND.into_response(),
    })
    .await;
    let service = service();
    let forbidden = service
        .open(&fixture.url("/gone.m3u8"), closed(), None, None)
        .await
        .err()
        .unwrap();
    assert_eq!(forbidden.upstream_status(), Some(403));
    assert_eq!(
        service
            .open(&fixture.url("/junk.m3u8"), closed(), None, None)
            .await
            .err(),
        Some(OriginError::InvalidPlaylist)
    );
    // The production policy refuses non-public destinations without any request.
    let public_only = HlsAsTs::new(FetchPolicy::default());
    assert_eq!(
        public_only
            .open(&fixture.url("/gone.m3u8"), closed(), None, None)
            .await
            .err(),
        Some(OriginError::InvalidSource)
    );
    assert_eq!(
        public_only.mint("ftp://example.test/a.m3u8", LeaseInfo::default()),
        Err(OriginError::InvalidSource)
    );
    assert_eq!(fixture.count("/gone.m3u8"), 1);
}

fn live_fixture_handler(path: &str) -> Response {
    match path {
        // A live window that never advances or ends.
        "/live/index.m3u8" => playlist(media(1, 4, false)),
        _ => segment_response(path).unwrap_or_else(|| StatusCode::NOT_FOUND.into_response()),
    }
}

#[tokio::test]
async fn idle_origins_end_the_viewer_cleanly() {
    let fixture = Fixture::new(live_fixture_handler).await;
    let service = HlsAsTs::with_idle_timeout(test_policy(), Duration::from_millis(200));
    let stream = service
        .open(&fixture.url("/live/index.m3u8"), closed(), None, None)
        .await
        .unwrap();
    let body = tokio::time::timeout(Duration::from_secs(10), collect(stream))
        .await
        .expect("idle viewer ended")
        .unwrap();
    let expected: Vec<u8> = [2, 3, 4].into_iter().flat_map(|t| segment(t, 4)).collect();
    assert_eq!(body, expected);
    assert!(
        fixture.count("/live/index.m3u8") >= 2,
        "the playlist was reloaded"
    );
    wait_idle(&service).await;
}

#[tokio::test]
async fn client_disconnect_and_cancel_end_the_task() {
    let fixture = Fixture::new(live_fixture_handler).await;
    let service = service();
    let stream = service
        .open(&fixture.url("/live/index.m3u8"), closed(), None, None)
        .await
        .unwrap();
    assert_eq!(service.active_viewers(), 1);
    drop(stream);
    wait_idle(&service).await;

    let (cancel, receiver) = watch::channel(false);
    let stream = service
        .open(&fixture.url("/live/index.m3u8"), receiver, None, None)
        .await
        .unwrap();
    cancel.send_replace(true);
    tokio::time::timeout(Duration::from_secs(5), collect(stream))
        .await
        .expect("cancelled viewer ended")
        .unwrap();
    wait_idle(&service).await;

    let past = Instant::now() + Duration::from_millis(50);
    let stream = service
        .open(&fixture.url("/live/index.m3u8"), closed(), Some(past), None)
        .await;
    if let Ok(stream) = stream {
        tokio::time::timeout(Duration::from_secs(5), collect(stream))
            .await
            .expect("deadline ended the viewer")
            .unwrap();
    }
    wait_idle(&service).await;
}

#[tokio::test]
async fn viewer_and_lease_caps_are_enforced() {
    let fixture = Fixture::new(live_fixture_handler).await;
    let service = service();
    let url = fixture.url("/live/index.m3u8");
    let mut viewers = Vec::new();
    for _ in 0..MAX_VIEWERS {
        viewers.push(service.open(&url, closed(), None, None).await.unwrap());
    }
    assert_eq!(
        service.open(&url, closed(), None, None).await.err(),
        Some(OriginError::Busy)
    );
    viewers.pop();
    wait_until(|| service.active_viewers() < MAX_VIEWERS).await;
    viewers.push(service.open(&url, closed(), None, None).await.unwrap());
    drop(viewers);
    wait_idle(&service).await;

    // A full lease table evicts the least recently used lease without a viewer, so
    // minting cannot be locked out, and never evicts a lease that is being watched.
    let tokens: Vec<_> = (0..MAX_LEASES)
        .map(|_| service.mint(&url, LeaseInfo::default()).unwrap())
        .collect();
    let watched = service.open_lease(&tokens[0]).await.unwrap();
    let extra = service.mint(&url, LeaseInfo::default()).unwrap();
    assert!(
        service.status(&tokens[0]).is_some(),
        "a watched lease stays"
    );
    let evicted = tokens[1..]
        .iter()
        .filter(|token| service.status(token).is_none())
        .count();
    assert_eq!(evicted, 1, "exactly one unwatched lease went");
    assert!(service.status(&extra).is_some());
    assert_eq!(service.leases.lock().unwrap().len(), MAX_LEASES);
    drop(watched);
    wait_idle(&service).await;
}

async fn wait_until(mut condition: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("condition reached");
}

#[tokio::test]
async fn leases_count_viewers_and_stop_ends_their_bodies() {
    let fixture = Fixture::new(live_fixture_handler).await;
    let service = service();
    let info = LeaseInfo {
        public_id: "0123456789abcdef0123456789abcdef01234567".into(),
        metadata: StreamMetadata::default(),
    };
    let token = service
        .mint(&fixture.url("/live/index.m3u8"), info.clone())
        .unwrap();
    assert_eq!(
        fixture.count("/live/index.m3u8"),
        0,
        "minting fetches nothing"
    );
    let status = service.status(&token).unwrap();
    assert_eq!((status.viewers, status.info), (0, info));
    let first = service.open_lease(&token).await.unwrap();
    let second = service.open_lease(&token).await.unwrap();
    assert_eq!(service.status(&token).unwrap().viewers, 2);
    drop(second);
    assert_eq!(service.status(&token).unwrap().viewers, 1);
    let reader = tokio::spawn(collect(first));
    wait_until(|| service.status(&token).unwrap().downloaded >= 3 * 4 * TS_PACKET as u64).await;
    assert!(service.stop(&token));
    let body = tokio::time::timeout(Duration::from_secs(5), reader)
        .await
        .expect("stop ended the body")
        .unwrap()
        .unwrap();
    assert_eq!(body.len(), 3 * 4 * TS_PACKET);
    assert!(service.status(&token).is_none());
    assert!(!service.stop(&token));
    assert_eq!(
        service.open_lease(&token).await.err(),
        Some(OriginError::NotFound)
    );
    wait_idle(&service).await;
}

#[tokio::test]
async fn a_failed_lease_open_does_not_leak_a_viewer_count() {
    let fixture = Fixture::new(|_| StatusCode::NOT_FOUND.into_response()).await;
    let service = service();
    let token = service
        .mint(&fixture.url("/missing.m3u8"), LeaseInfo::default())
        .unwrap();
    assert!(service.open_lease(&token).await.is_err());
    assert_eq!(service.status(&token).unwrap().viewers, 0);
}

/// Bounded synthetic measurement of the segment path: a loopback origin serving
/// `SEGMENTS` x `SEGMENT_BYTES` of TS through the guarded fetcher, the aligner and the
/// bounded queue into one body. Run in release mode:
/// `cargo test --release --locked -p ace-engine hls_as_ts_segment_measurement -- --ignored --nocapture`
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "release-mode measurement"]
async fn hls_as_ts_segment_measurement() {
    const SEGMENTS: u64 = 48;
    const SEGMENT_PACKETS: usize = 11_000; // ~2 MiB, about 4 s at 4 Mbit/s
    let body = Bytes::from(segment(9, SEGMENT_PACKETS));
    let served = body.clone();
    let fixture = Fixture::new(move |path| {
        if path == "/live/index.m3u8" {
            // One ended window, joined from its start for a fixed workload.
            let mut text = String::from("#EXTM3U\n#EXT-X-TARGETDURATION:4\n");
            for sequence in 0..SEGMENTS {
                text.push_str(&format!("#EXTINF:4.0,\nseg/{sequence}.ts\n"));
            }
            text.push_str("#EXT-X-ENDLIST\n");
            playlist(text)
        } else {
            ts(served.to_vec())
        }
    })
    .await;
    // Ended playlists start START_BACK from the end like live ones; measure via the
    // cursor directly so the whole window is fetched.
    let service = service();
    let url = FetchUrl::parse_source(&fixture.url("/live/index.m3u8"), test_policy()).unwrap();
    let (media_url, playlist, base, _) = service.resolve_media(&url, closed()).await.unwrap();
    let (tx, mut rx) = mpsc::channel(QUEUE_FRAMES);
    let mut viewer = Viewer {
        service: service.clone(),
        media_url,
        cancel: closed(),
        deadline: None,
        tx,
        downloaded: None,
        delivered: false,
        _permit: service.viewers.clone().try_acquire_owned().unwrap(),
    };
    let started = std::time::Instant::now();
    let task = tokio::spawn(async move {
        let mut aligner = TsAligner::default();
        for index in 0..playlist.segments().len() {
            let reference = &playlist.references()[playlist.segments()[index].reference_index];
            let url = base
                .join_reference(&reference.uri, viewer.service.policy)
                .unwrap();
            viewer.segment(&url, &mut aligner).await.unwrap();
        }
    });
    let (mut bytes, mut pieces, mut largest) = (0_u64, 0_u64, 0_usize);
    while let Some(piece) = rx.recv().await {
        bytes += piece.len() as u64;
        pieces += 1;
        largest = largest.max(piece.len());
    }
    task.await.unwrap();
    let elapsed = started.elapsed();
    assert_eq!(bytes, SEGMENTS * body.len() as u64);
    eprintln!(
        "hls_as_ts_segment_measurement: {} MiB in {:.3} s = {:.0} MiB/s; {} pieces, largest {} KiB, queue {} frames",
        bytes >> 20,
        elapsed.as_secs_f64(),
        (bytes as f64 / (1 << 20) as f64) / elapsed.as_secs_f64(),
        pieces,
        largest >> 10,
        QUEUE_FRAMES,
    );

    // Aligner alone, on deliberately misaligned frames.
    let frames: Vec<Bytes> = (0..body.len())
        .step_by(16_411)
        .map(|start| body.slice(start..(start + 16_411).min(body.len())))
        .collect();
    let rounds = 200;
    let started = std::time::Instant::now();
    let mut copied = 0_u64;
    for _ in 0..rounds {
        let mut aligner = TsAligner::default();
        for frame in &frames {
            let (joined, body) = aligner.push(frame.clone()).unwrap();
            copied += joined.map_or(0, |j| j.len() as u64);
            std::hint::black_box(body);
        }
        assert_eq!(aligner.finish_segment(), 0);
    }
    let elapsed = started.elapsed();
    let total = rounds as f64 * body.len() as f64;
    eprintln!(
        "hls_as_ts_aligner_measurement: {:.0} MiB/s, {:.3}% of bytes copied",
        total / (1 << 20) as f64 / elapsed.as_secs_f64(),
        100.0 * copied as f64 / total,
    );
}

fn with_discontinuity(sequence: u64, text: String) -> String {
    text.replacen(
        "#EXTM3U\n",
        &format!("#EXTM3U\n#EXT-X-DISCONTINUITY-SEQUENCE:{sequence}\n"),
        1,
    )
}

fn tags(tags: &[u8]) -> Vec<u8> {
    tags.iter().flat_map(|&tag| segment(tag, 4)).collect()
}

#[tokio::test]
async fn segments_refused_after_a_good_playlist_are_an_http_error() {
    let fixture = Fixture::new(|path| match path {
        "/live/index.m3u8" => playlist(media(1, 4, false)),
        _ => StatusCode::FORBIDDEN.into_response(),
    })
    .await;
    let service = service();
    let error = service
        .open(&fixture.url("/live/index.m3u8"), closed(), None, None)
        .await
        .err()
        .expect("refused segments are not a 200");
    assert_eq!(error.upstream_status(), Some(403));
    assert_eq!(error.status(), 502);
    for sequence in 2..=4 {
        assert_eq!(
            fixture.count(&format!("/live/seg/{sequence}.ts")),
            1,
            "each planned segment is tried once"
        );
    }
    assert_eq!(service.active_viewers(), 0);
}

#[tokio::test]
async fn a_failed_first_segment_is_skipped_before_answering() {
    let fixture = Fixture::new(|path| match path {
        "/live/index.m3u8" => playlist(media(1, 4, true)),
        "/live/seg/2.ts" => StatusCode::NOT_FOUND.into_response(),
        _ => segment_response(path).unwrap_or_else(|| StatusCode::NOT_FOUND.into_response()),
    })
    .await;
    let service = service();
    let stream = service
        .open(&fixture.url("/live/index.m3u8"), closed(), None, None)
        .await
        .expect("a later planned segment answers");
    assert_eq!(collect(stream).await.unwrap(), tags(&[3, 4]));
    assert_eq!(fixture.count("/live/seg/2.ts"), 1);
    wait_idle(&service).await;
}

/// A raw origin: the media playlist plans segments 2 to 4; paths in `refused` get a 503,
/// and every other segment request is accepted and never answered. With `playlist_hangs`
/// the playlist request is never answered either.
#[cfg(target_os = "linux")]
async fn hanging_origin(
    refused: &'static [&'static str],
    playlist_hangs: bool,
) -> std::net::SocketAddr {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(async move {
                let mut head = Vec::new();
                let mut buf = [0u8; 1024];
                while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                    match socket.read(&mut buf).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => head.extend_from_slice(&buf[..n]),
                    }
                }
                let head = String::from_utf8_lossy(&head).into_owned();
                let path = head.split(' ').nth(1).unwrap_or_default().to_owned();
                let (status, body) = if path == "/live/index.m3u8" && !playlist_hangs {
                    ("200 OK", media(1, 4, true))
                } else if refused.contains(&path.as_str()) {
                    ("503 Service Unavailable", String::new())
                } else {
                    // Accepted, never answered.
                    std::future::pending::<()>().await;
                    unreachable!()
                };
                let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: application/vnd.apple.mpegurl\r\n\
                     Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = socket.write_all(response.as_bytes()).await;
            });
        }
    });
    address
}

// Loopback readiness is synchronous on Linux, so the paused clock only advances once the
// origin really stops answering. Elsewhere it could jump past a pending loopback connect.
#[cfg(target_os = "linux")]
#[tokio::test(start_paused = true)]
async fn the_whole_start_shares_one_request_timeout() {
    // Segment 2 is refused at once, or hangs too; 3 and 4 hang. Each hanging attempt used
    // to wait out its own 30 s (60 s and 90 s here). Now the open fails once the one
    // budget runs out, as the header timeout of the attempt still waiting.
    for refused in [&["/live/seg/2.ts"][..], &[][..]] {
        let address = hanging_origin(refused, false).await;
        let service = service();
        let started = Instant::now();
        let error = service
            .open(
                &format!("http://{address}/live/index.m3u8"),
                closed(),
                None,
                None,
            )
            .await
            .err()
            .expect("no planned segment answers");
        let elapsed = started.elapsed();
        assert_eq!(error.code(), "headers_timeout");
        assert_eq!(error.status(), 504);
        assert!(
            elapsed >= REQUEST_TIMEOUT && elapsed < REQUEST_TIMEOUT + Duration::from_secs(1),
            "{elapsed:?}"
        );
        assert_eq!(service.active_viewers(), 0);
    }
}

#[cfg(target_os = "linux")]
#[tokio::test(start_paused = true)]
async fn a_hanging_playlist_fails_the_start_within_the_budget() {
    let address = hanging_origin(&[], true).await;
    let service = service();
    let started = Instant::now();
    let error = service
        .open(
            &format!("http://{address}/live/index.m3u8"),
            closed(),
            None,
            None,
        )
        .await
        .err()
        .expect("the playlist never answers");
    let elapsed = started.elapsed();
    // The playlist's own header timeout and the start budget end together; either way the
    // open reports a header timeout.
    assert_eq!(error.code(), "headers_timeout");
    assert_eq!(error.status(), 504);
    assert!(
        elapsed >= REQUEST_TIMEOUT && elapsed < REQUEST_TIMEOUT + Duration::from_secs(1),
        "{elapsed:?}"
    );
    assert_eq!(service.active_viewers(), 0);
}

// Loopback readiness is synchronous on Linux, so a paused clock stays put while the
// origin answers. Elsewhere it can jump past a connect that is still pending.
#[cfg(target_os = "linux")]
#[tokio::test(start_paused = true)]
async fn a_realtime_viewer_reloads_from_the_previous_playlist_fetch() {
    // Source frames are at most 256 KiB. `QUEUE_FRAMES` of those is 2 MiB, so delivery
    // blocks until the client reads once the segment is longer than that. 12_550 packets
    // are 2_359_400 bytes: nine frames, which the queue of eight cannot hold.
    const PACKETS: usize = 12_550;
    let target = Duration::from_secs(1);
    let segment_len = PACKETS * TS_PACKET;
    let heavy = segment(1, PACKETS);
    let served = heavy.clone();
    let fetches = Arc::new(Mutex::new(Vec::<Instant>::new()));
    let seen = fetches.clone();
    let fixture = Fixture::new(move |path| match path {
        "/live/index.m3u8" => {
            let n = {
                let mut times = seen.lock().unwrap();
                times.push(Instant::now());
                times.len()
            };
            if n == 1 {
                playlist(media(1, 1, false))
            } else {
                playlist(media(2, 1, true))
            }
        }
        "/live/seg/1.ts" => ts(served.clone()),
        _ => segment_response(path).unwrap_or_else(|| StatusCode::NOT_FOUND.into_response()),
    })
    .await;
    let stream = service()
        .open(&fixture.url("/live/index.m3u8"), closed(), None, None)
        .await
        .unwrap();
    let mut stream = Box::pin(stream.into_stream());
    // A 1x player keeps `deliver` blocked for the target duration. Sleep before reading
    // so that wait is spent inside delivery, not after it.
    tokio::time::sleep(target).await;
    let mut got = Vec::with_capacity(segment_len);
    while got.len() < segment_len {
        let piece = stream
            .next()
            .await
            .expect("segment 1")
            .expect("segment 1 bytes");
        got.extend_from_slice(&piece);
    }
    let delivered_at = Instant::now();
    let mut rest = Vec::new();
    while let Some(piece) = stream.next().await {
        rest.extend_from_slice(&piece.expect("segment 2"));
    }
    let times = fetches.lock().unwrap().clone();
    assert!(
        times.len() >= 2,
        "the playlist was not reloaded ({})",
        times.len()
    );
    let since_fetch = times[1].saturating_duration_since(times[0]);
    let after_delivery = times[1].saturating_duration_since(delivered_at);
    assert!(
        since_fetch >= target,
        "reloaded {since_fetch:?} after the previous playlist fetch, inside the target interval"
    );
    assert!(
        since_fetch < target + target / 2,
        "reload waited {since_fetch:?} from the previous playlist fetch"
    );
    assert!(
        after_delivery < target / 2,
        "stalled {after_delivery:?} after the segment was already delivered"
    );
    assert_eq!(got, heavy);
    assert_eq!(rest, segment(2, 4));
    assert_eq!(fixture.count("/live/seg/1.ts"), 1);
    assert_eq!(fixture.count("/live/seg/2.ts"), 1);
}

// Same clock constraint as the realtime viewer test above.
#[cfg(target_os = "linux")]
#[tokio::test(start_paused = true)]
async fn a_fast_viewer_keeps_the_reload_interval_from_the_playlist_fetch() {
    let target = Duration::from_secs(1);
    let half = (target / 2).clamp(MIN_RELOAD, MAX_RELOAD);
    let fetches = Arc::new(Mutex::new(Vec::<Instant>::new()));
    let seen = fetches.clone();
    let fixture = Fixture::new(move |path| match path {
        "/live/index.m3u8" => {
            let n = {
                let mut times = seen.lock().unwrap();
                times.push(Instant::now());
                times.len()
            };
            match n {
                1 => playlist(media(1, 1, false)),
                // Nothing new: the next reload is half a target later.
                2 => playlist(media(1, 1, false)),
                _ => playlist(media(2, 1, true)),
            }
        }
        _ => segment_response(path).unwrap_or_else(|| StatusCode::NOT_FOUND.into_response()),
    })
    .await;
    let stream = service()
        .open(&fixture.url("/live/index.m3u8"), closed(), None, None)
        .await
        .unwrap();
    assert_eq!(collect(stream).await.unwrap(), tags(&[1, 2]));
    let times = fetches.lock().unwrap().clone();
    assert_eq!(
        times.len(),
        3,
        "first load, unchanged reload, then the new segment"
    );
    let progressed = times[1].saturating_duration_since(times[0]);
    let unchanged = times[2].saturating_duration_since(times[1]);
    assert!(
        (target..target + Duration::from_millis(50)).contains(&progressed),
        "a fast viewer reloaded {progressed:?} after the fetch, not one target later"
    );
    assert!(
        (half..half + Duration::from_millis(50)).contains(&unchanged),
        "an unchanged playlist reloaded {unchanged:?} later, not half a target"
    );
    assert_eq!(
        fixture.count("/live/seg/1.ts"),
        1,
        "segment 1 was not skipped or refetched"
    );
    assert_eq!(fixture.count("/live/seg/2.ts"), 1);
}

#[tokio::test]
async fn a_frozen_stale_playlist_does_not_resend_delivered_segments() {
    // Segments 3 to 5 are delivered, then reloads serve an older cached copy (2 to 4) for
    // well over three target durations, then the origin moves on to segment 6 and ends.
    let started = Instant::now();
    let reloads = Arc::new(AtomicUsize::new(0));
    let fixture = Fixture::new(move |path| match path {
        "/live/index.m3u8" => {
            if reloads.fetch_add(1, Ordering::SeqCst) == 0 {
                playlist(media(3, 3, false))
            } else if started.elapsed() < Duration::from_secs(7) {
                playlist(media(2, 3, false))
            } else {
                playlist(media(4, 3, true))
            }
        }
        _ => segment_response(path).unwrap_or_else(|| StatusCode::NOT_FOUND.into_response()),
    })
    .await;
    let stream = service()
        .open(&fixture.url("/live/index.m3u8"), closed(), None, None)
        .await
        .unwrap();
    let body = tokio::time::timeout(Duration::from_secs(20), collect(stream))
        .await
        .expect("the viewer ended")
        .unwrap();
    assert_eq!(body, tags(&[3, 4, 5, 6]));
    assert_eq!(fixture.count("/live/seg/3.ts"), 1);
}

#[tokio::test]
async fn a_body_that_delivers_nothing_ends_with_an_error() {
    let fixture = Fixture::new(|path| match path {
        "/live/index.m3u8" => playlist(media(1, 1, true)),
        _ => ts(Vec::new()),
    })
    .await;
    let stream = service()
        .open(&fixture.url("/live/index.m3u8"), closed(), None, None)
        .await
        .unwrap();
    let error = collect(stream).await.unwrap_err();
    assert_eq!(error.to_string(), "origin_no_segments");
}

#[tokio::test]
async fn a_client_slower_than_real_time_ends_with_an_error() {
    // 8 MiB in one segment: far more pieces than the queue holds.
    let body = Bytes::from(segment(5, 8 * 1024 * 1024 / TS_PACKET));
    let served = body.clone();
    let fixture = Fixture::new(move |path| match path {
        "/live/index.m3u8" => playlist(media(1, 1, true)),
        _ => ts(served.to_vec()),
    })
    .await;
    let service = HlsAsTs::with_timeouts(test_policy(), IDLE_TIMEOUT, Duration::from_secs(2));
    let stream = service
        .open(&fixture.url("/live/index.m3u8"), closed(), None, None)
        .await
        .unwrap();
    // The client reads nothing until well past the segment's request deadline.
    tokio::time::sleep(Duration::from_millis(3500)).await;
    wait_idle(&service).await;
    let error = collect(stream).await.unwrap_err();
    assert_eq!(error.to_string(), "client_too_slow");
    assert_eq!(fixture.count("/live/seg/1.ts"), 1);
}

#[tokio::test]
async fn a_segment_cut_mid_fetch_ends_on_a_packet_boundary_and_is_never_resent() {
    let fixture = Fixture::new(|path| match path {
        "/live/index.m3u8" => playlist(media(1, 3, true)),
        "/live/seg/2.ts" => {
            // Two and a half packets, then the connection fails.
            let partial = Bytes::from(segment(2, 3)[..2 * TS_PACKET + 94].to_vec());
            let body = futures::stream::unfold(Some(partial), |state| async move {
                match state {
                    Some(partial) => Some((Ok::<_, std::io::Error>(partial), None)),
                    None => {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        Some((Err(std::io::Error::other("cut")), None))
                    }
                }
            });
            ([("content-type", "video/mp2t")], Body::from_stream(body)).into_response()
        }
        _ => segment_response(path).unwrap_or_else(|| StatusCode::NOT_FOUND.into_response()),
    })
    .await;
    let service = service();
    let stream = service
        .open(&fixture.url("/live/index.m3u8"), closed(), None, None)
        .await
        .unwrap();
    let body = collect(stream).await.unwrap();
    let mut expected = segment(1, 4);
    expected.extend_from_slice(&segment(2, 2));
    expected.extend_from_slice(&segment(3, 4));
    assert_eq!(body.len() % TS_PACKET, 0);
    assert_eq!(body, expected);
    assert_eq!(
        fixture.count("/live/seg/2.ts"),
        1,
        "a cut segment is not fetched again"
    );
    wait_idle(&service).await;
}

#[tokio::test]
async fn origin_restarts_rejoin_the_live_edge() {
    // A restart to a nearby, lower media sequence on an ended playlist, and a lower
    // discontinuity sequence on a live one.
    for (first, second, expected) in [
        (
            media(3, 3, false),
            media(0, 3, true),
            tags(&[3, 4, 5, 0, 1, 2]),
        ),
        (
            with_discontinuity(4, media(3, 3, false)),
            with_discontinuity(0, media(4, 3, true)),
            tags(&[3, 4, 5, 4, 5, 6]),
        ),
    ] {
        let reloads = Arc::new(AtomicUsize::new(0));
        let fixture = Fixture::new(move |path| match path {
            "/live/index.m3u8" => {
                if reloads.fetch_add(1, Ordering::SeqCst) == 0 {
                    playlist(first.clone())
                } else {
                    playlist(second.clone())
                }
            }
            _ => segment_response(path).unwrap_or_else(|| StatusCode::NOT_FOUND.into_response()),
        })
        .await;
        let stream = service()
            .open(&fixture.url("/live/index.m3u8"), closed(), None, None)
            .await
            .unwrap();
        let body = tokio::time::timeout(Duration::from_secs(10), collect(stream))
            .await
            .expect("restart rejoined")
            .unwrap();
        assert_eq!(body, expected);
    }
}

#[tokio::test]
async fn origin_requests_carry_the_shared_user_agent() {
    // No identity is installed in tests, so this is `outpace/<version>`. The camouflaged
    // value is covered by `ace_swarm::user_agent`.
    let agent = ace_swarm::user_agent::OUTPACE;
    let fixture = Fixture::new(|path| match path {
        "/master.m3u8" => {
            playlist("#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1\nlive/index.m3u8\n".into())
        }
        "/live/index.m3u8" => playlist(media(1, 1, true)),
        _ => segment_response(path).unwrap_or_else(|| StatusCode::NOT_FOUND.into_response()),
    })
    .await;
    let stream = service()
        .open(&fixture.url("/master.m3u8"), closed(), None, None)
        .await
        .unwrap();
    assert_eq!(collect(stream).await.unwrap(), segment(1, 4));
    let agents = fixture.agents.lock().unwrap().clone();
    assert_eq!(agents.len(), 3, "master, media playlist and segment");
    assert!(agents.iter().all(|seen| seen == agent), "{agents:?}");
}

#[tokio::test]
async fn gzip_playlists_are_decoded() {
    use flate2::{write::GzEncoder, Compression};
    use std::io::Write;
    let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
    encoder.write_all(media(1, 2, true).as_bytes()).unwrap();
    let encoded = encoder.finish().unwrap();
    let fixture = Fixture::new(move |path| match path {
        "/live/index.m3u8" => (
            [
                ("content-type", "application/vnd.apple.mpegurl"),
                ("content-encoding", "gzip"),
            ],
            encoded.clone(),
        )
            .into_response(),
        _ => segment_response(path).unwrap_or_else(|| StatusCode::NOT_FOUND.into_response()),
    })
    .await;
    let stream = service()
        .open(&fixture.url("/live/index.m3u8"), closed(), None, None)
        .await
        .unwrap();
    assert_eq!(collect(stream).await.unwrap(), tags(&[1, 2]));
}
