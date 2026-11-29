use super::*;

struct FakeVod {
    chunks: std::collections::VecDeque<Bytes>,
    total: u64,
}

#[async_trait]
impl VodByteSource for FakeVod {
    fn content_length(&self) -> u64 {
        self.total
    }
    async fn next(&mut self) -> Option<Bytes> {
        self.chunks.pop_front()
    }
}

#[tokio::test]
async fn vod_response_streams_body_with_content_length() {
    let src = FakeVod {
        chunks: [Bytes::from_static(b"abc"), Bytes::from_static(b"de")]
            .into_iter()
            .collect(),
        total: 5,
    };
    let resp = vod_response_from_source(Box::new(src));
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers()[header::CONTENT_LENGTH], "5");
    assert_eq!(resp.headers()[header::ACCEPT_RANGES], "bytes");
    let body = axum::body::to_bytes(resp.into_body(), 64).await.unwrap();
    assert_eq!(&body[..], b"abcde");
}

#[test]
fn parse_byte_range_covers_the_range_header_forms() {
    use RangeOutcome::*;
    // No / non-bytes / unparseable / multi-range specs are ignored -> serve the whole file.
    assert!(matches!(parse_byte_range(None, 10), Full));
    assert!(matches!(parse_byte_range(Some("items=0-1"), 10), Full));
    assert!(matches!(parse_byte_range(Some("bytes=abc"), 10), Full));
    assert!(matches!(parse_byte_range(Some("bytes=-"), 10), Full));
    assert!(matches!(parse_byte_range(Some("bytes=0-1,3-4"), 10), Full));
    // Explicit range, clamped to the last byte.
    assert!(matches!(
        parse_byte_range(Some("bytes=2-4"), 10),
        Satisfiable(2, 4)
    ));
    assert!(matches!(
        parse_byte_range(Some("bytes=8-100"), 10),
        Satisfiable(8, 9)
    ));
    // Open-ended: from N to the end.
    assert!(matches!(
        parse_byte_range(Some("bytes=5-"), 10),
        Satisfiable(5, 9)
    ));
    // Suffix: the last N bytes (and a suffix longer than the file clamps to the whole file).
    assert!(matches!(
        parse_byte_range(Some("bytes=-3"), 10),
        Satisfiable(7, 9)
    ));
    assert!(matches!(
        parse_byte_range(Some("bytes=-100"), 10),
        Satisfiable(0, 9)
    ));
    // Out-of-bounds / inverted / zero-suffix are unsatisfiable -> 416.
    assert!(matches!(
        parse_byte_range(Some("bytes=100-200"), 10),
        Unsatisfiable
    ));
    assert!(matches!(
        parse_byte_range(Some("bytes=5-3"), 10),
        Unsatisfiable
    ));
    assert!(matches!(
        parse_byte_range(Some("bytes=-0"), 10),
        Unsatisfiable
    ));
}

// An in-memory VOD provider for exercising the HTTP `/vod` range contract without a swarm.
// (Real SHA-1 verification of served ranges is covered by the ace-swarm vod tests.)
struct MemVodProvider {
    data: Vec<u8>,
}
struct MemVod {
    data: Vec<u8>,
}
struct MemVodSource {
    chunk: Option<Bytes>,
    len: u64,
}
#[async_trait]
impl VodByteSource for MemVodSource {
    fn content_length(&self) -> u64 {
        self.len
    }
    async fn next(&mut self) -> Option<Bytes> {
        self.chunk.take()
    }
}
#[async_trait]
impl VodContent for MemVod {
    fn content_length(&self) -> u64 {
        self.data.len() as u64
    }
    async fn open_range(
        &self,
        start: u64,
        end: u64,
    ) -> Result<Box<dyn VodByteSource>, ProviderError> {
        let slice = self.data[start as usize..=end as usize].to_vec();
        let len = slice.len() as u64;
        Ok(Box::new(MemVodSource {
            chunk: Some(Bytes::from(slice)),
            len,
        }))
    }
    fn files(&self) -> Option<&[ace_swarm::types::VodFile]> {
        None
    }
    async fn prepare_file(&self, _index: usize) -> Result<(), ProviderError> {
        Ok(())
    }
}
#[async_trait]
impl StreamProvider for MemVodProvider {
    fn network(&self) -> &'static str {
        "memvod"
    }
    async fn open(&self, _id: &str) -> Result<Box<dyn TsSource>, ProviderError> {
        Err(ProviderError::NotFound)
    }
    async fn resolve_vod(&self, _id: &str) -> Result<Box<dyn VodContent>, ProviderError> {
        Ok(Box::new(MemVod {
            data: self.data.clone(),
        }))
    }
}

fn memvod_router(data: Vec<u8>) -> Router {
    let mut r = ProviderRegistry::new();
    r.register(std::sync::Arc::new(MemVodProvider { data }));
    router(AppState {
        peer_policy: Default::default(),
        manager: StreamManager::new(r),
        networks: vec!["memvod".into()],
        resolve_content_ids_in_getstream: false,
        ace_sessions: Arc::new(AceSessionStore::default()),
        experimental_ace_compat: false,
        search: None,
        origin_hls: None,
        hls_as_ts: None,
        broadcasts: None,
    })
}

#[tokio::test]
async fn vod_without_range_serves_200_and_advertises_accept_ranges() {
    let data: Vec<u8> = (0..20u8).collect();
    let resp = memvod_router(data.clone())
        .oneshot(Request::get("/vod/memvod/x").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers()[header::ACCEPT_RANGES], "bytes");
    assert_eq!(resp.headers()[header::CONTENT_LENGTH], "20");
    let body = axum::body::to_bytes(resp.into_body(), 1 << 20)
        .await
        .unwrap();
    assert_eq!(&body[..], &data[..]);
}

#[tokio::test]
async fn vod_range_serves_206_partial_content() {
    let data: Vec<u8> = (0..20u8).collect();
    let resp = memvod_router(data.clone())
        .oneshot(
            Request::get("/vod/memvod/x")
                .header(header::RANGE, "bytes=5-9")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(resp.headers()[header::CONTENT_RANGE], "bytes 5-9/20");
    assert_eq!(resp.headers()[header::CONTENT_LENGTH], "5");
    assert_eq!(resp.headers()[header::ACCEPT_RANGES], "bytes");
    let body = axum::body::to_bytes(resp.into_body(), 1 << 20)
        .await
        .unwrap();
    assert_eq!(&body[..], &data[5..=9]);
}

#[tokio::test]
async fn vod_suffix_range_serves_the_last_bytes() {
    let data: Vec<u8> = (0..20u8).collect();
    let resp = memvod_router(data.clone())
        .oneshot(
            Request::get("/vod/memvod/x")
                .header(header::RANGE, "bytes=-4")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(resp.headers()[header::CONTENT_RANGE], "bytes 16-19/20");
    let body = axum::body::to_bytes(resp.into_body(), 1 << 20)
        .await
        .unwrap();
    assert_eq!(&body[..], &data[16..=19]);
}

#[tokio::test]
async fn vod_unsatisfiable_range_returns_416_with_content_range() {
    let data: Vec<u8> = (0..20u8).collect();
    let resp = memvod_router(data)
        .oneshot(
            Request::get("/vod/memvod/x")
                .header(header::RANGE, "bytes=50-60")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(resp.headers()[header::CONTENT_RANGE], "bytes */20");
}

// A memvod router whose HLS segments are `seg_packets` TS packets (188 bytes each), so small
// fixtures still span several segments.
fn memvod_hls_router(data: Vec<u8>, seg_packets: usize) -> Router {
    let mut r = ProviderRegistry::new();
    r.register(std::sync::Arc::new(MemVodProvider { data }));
    let hls = crate::config::HlsConfig {
        segment_packets: seg_packets,
        window_segments: 6,
        segment_duration_ms: 2000,
        ..crate::config::HlsConfig::default()
    };
    router(AppState {
        peer_policy: Default::default(),
        manager: StreamManager::with_config(r, 256, hls),
        networks: vec!["memvod".into()],
        resolve_content_ids_in_getstream: false,
        ace_sessions: Arc::new(AceSessionStore::default()),
        experimental_ace_compat: false,
        search: None,
        origin_hls: None,
        hls_as_ts: None,
        broadcasts: None,
    })
}

#[tokio::test]
async fn vod_manifest_serves_a_terminated_vod_playlist() {
    // 1500 bytes over 564-byte (3-packet) segments => 3 segments.
    let resp = memvod_hls_router(vec![0u8; 1500], 3)
        .oneshot(
            Request::get("/vod/memvod/x/manifest.m3u8")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers()[header::CONTENT_TYPE],
        "application/vnd.apple.mpegurl"
    );
    let body = axum::body::to_bytes(resp.into_body(), 1 << 20)
        .await
        .unwrap();
    let text = std::str::from_utf8(&body).unwrap();
    assert!(text.contains("#EXT-X-PLAYLIST-TYPE:VOD"));
    assert!(text.contains("/vod/memvod/x/seg/0.ts"));
    assert!(text.contains("/vod/memvod/x/seg/2.ts"));
    assert!(!text.contains("/vod/memvod/x/seg/3.ts"));
    assert!(text.trim_end().ends_with("#EXT-X-ENDLIST"));
}

#[tokio::test]
async fn vod_hls_segment_serves_its_verified_byte_range_as_ts() {
    let data: Vec<u8> = (0..255u8).cycle().take(1500).collect();
    // Segment 1 covers bytes [564, 1128).
    let resp = memvod_hls_router(data.clone(), 3)
        .oneshot(
            Request::get("/vod/memvod/x/seg/1.ts")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers()[header::CONTENT_TYPE], "video/mp2t");
    assert_eq!(resp.headers()[header::CONTENT_LENGTH], "564");
    let body = axum::body::to_bytes(resp.into_body(), 1 << 20)
        .await
        .unwrap();
    assert_eq!(&body[..], &data[564..1128]);
}

#[tokio::test]
async fn vod_hls_final_segment_is_clamped_to_the_last_byte() {
    let data: Vec<u8> = (0..255u8).cycle().take(1500).collect();
    // 1500 bytes => final segment 2 covers [1128, 1500): 372 bytes.
    let resp = memvod_hls_router(data.clone(), 3)
        .oneshot(
            Request::get("/vod/memvod/x/seg/2.ts")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers()[header::CONTENT_LENGTH], "372");
    let body = axum::body::to_bytes(resp.into_body(), 1 << 20)
        .await
        .unwrap();
    assert_eq!(&body[..], &data[1128..1500]);
}

#[tokio::test]
async fn vod_hls_segment_past_the_end_404s() {
    let resp = memvod_hls_router(vec![0u8; 1500], 3)
        .oneshot(
            Request::get("/vod/memvod/x/seg/99.ts")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

/// A VOD provider that refuses resolution with `no_space`, or (when `full_on_open`) resolves
/// and then reports `no_space` from every range open, as after a disk filled mid-download.
struct NoSpaceProvider {
    full_on_open: bool,
    resolutions: Arc<std::sync::atomic::AtomicUsize>,
}
struct NoSpaceVod;
#[async_trait]
impl VodContent for NoSpaceVod {
    fn content_length(&self) -> u64 {
        20
    }
    async fn open_range(&self, _: u64, _: u64) -> Result<Box<dyn VodByteSource>, ProviderError> {
        Err(ProviderError::NoSpace(
            "not enough free disk space: the disk filled during the download".into(),
        ))
    }
    fn files(&self) -> Option<&[ace_swarm::types::VodFile]> {
        None
    }
    async fn prepare_file(&self, _index: usize) -> Result<(), ProviderError> {
        Ok(())
    }
}
#[async_trait]
impl StreamProvider for NoSpaceProvider {
    fn network(&self) -> &'static str {
        "nospace"
    }
    async fn open(&self, _id: &str) -> Result<Box<dyn TsSource>, ProviderError> {
        Err(ProviderError::NotFound)
    }
    async fn resolve_vod(&self, _id: &str) -> Result<Box<dyn VodContent>, ProviderError> {
        self.resolutions
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if self.full_on_open {
            Ok(Box::new(NoSpaceVod))
        } else {
            Err(ProviderError::NoSpace(
                "not enough free disk space: 356 MiB required, 300 MiB available".into(),
            ))
        }
    }
}

fn nospace_router(full_on_open: bool) -> (Router, Arc<std::sync::atomic::AtomicUsize>) {
    let resolutions = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut r = ProviderRegistry::new();
    r.register(Arc::new(NoSpaceProvider {
        full_on_open,
        resolutions: resolutions.clone(),
    }));
    let router = router(AppState {
        peer_policy: Default::default(),
        manager: StreamManager::new(r),
        networks: vec!["nospace".into()],
        resolve_content_ids_in_getstream: false,
        ace_sessions: Arc::new(AceSessionStore::default()),
        experimental_ace_compat: false,
        search: None,
        origin_hls: None,
        hls_as_ts: None,
        broadcasts: None,
    });
    (router, resolutions)
}

async fn json_error(router: &Router, uri: &str) -> (StatusCode, serde_json::Value) {
    let resp = router
        .clone()
        .oneshot(Request::get(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let body = axum::body::to_bytes(resp.into_body(), 1 << 20)
        .await
        .unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}

#[tokio::test]
async fn vod_start_without_disk_space_is_507_no_space_with_sizes() {
    let (router, _) = nospace_router(false);
    for uri in [
        "/vod/nospace/x",
        "/vod/nospace/x/manifest.m3u8",
        "/vod/nospace/x/seg/0.ts",
    ] {
        let (status, body) = json_error(&router, uri).await;
        assert_eq!(status, StatusCode::INSUFFICIENT_STORAGE, "{uri}");
        assert_eq!(body["error"]["code"], "no_space", "{uri}");
        assert_eq!(
            body["error"]["message"],
            "not enough free disk space: 356 MiB required, 300 MiB available"
        );
    }
}

#[tokio::test]
async fn vod_disk_full_mid_download_is_507_and_drops_the_cached_handle() {
    let (router, resolutions) = nospace_router(true);
    for expected_resolutions in [1, 2] {
        let (status, body) = json_error(&router, "/vod/nospace/x").await;
        assert_eq!(status, StatusCode::INSUFFICIENT_STORAGE);
        assert_eq!(body["error"]["code"], "no_space");
        // The failed handle is not reused: the next request resolves (and re-checks) again.
        assert_eq!(
            resolutions.load(std::sync::atomic::Ordering::SeqCst),
            expected_resolutions
        );
    }
}

// A multi-file torrent served from memory. `resolutions` proves every file of it shares the
// one manager-cached handle.
struct MultiVodProvider {
    resolutions: Arc<std::sync::atomic::AtomicUsize>,
}
struct MultiVod {
    data: Vec<u8>,
    files: Vec<ace_swarm::types::VodFile>,
}
#[async_trait]
impl VodContent for MultiVod {
    fn content_length(&self) -> u64 {
        self.data.len() as u64
    }
    async fn open_range(
        &self,
        start: u64,
        end: u64,
    ) -> Result<Box<dyn VodByteSource>, ProviderError> {
        let slice = self.data[start as usize..=end as usize].to_vec();
        let len = slice.len() as u64;
        Ok(Box::new(MemVodSource {
            chunk: Some(Bytes::from(slice)),
            len,
        }))
    }
    fn files(&self) -> Option<&[ace_swarm::types::VodFile]> {
        Some(&self.files)
    }
    async fn prepare_file(&self, _index: usize) -> Result<(), ProviderError> {
        Ok(())
    }
}
#[async_trait]
impl StreamProvider for MultiVodProvider {
    fn network(&self) -> &'static str {
        "multivod"
    }
    async fn open(&self, _id: &str) -> Result<Box<dyn TsSource>, ProviderError> {
        Err(ProviderError::NotFound)
    }
    async fn resolve_vod(&self, _id: &str) -> Result<Box<dyn VodContent>, ProviderError> {
        self.resolutions
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let file = |offset, length, padding| ace_swarm::types::VodFile {
            offset,
            length,
            padding,
        };
        Ok(Box::new(MultiVod {
            data: multi_data(),
            // 0: [0, 700); 1: padding [700, 752); 2: zero-length; 3: [752, 2252); 4: [2252, 3000).
            files: vec![
                file(0, 700, false),
                file(700, 52, true),
                file(752, 0, false),
                file(752, 1500, false),
                file(2252, 748, false),
            ],
        }))
    }
}

fn multi_data() -> Vec<u8> {
    (0..=250u8).cycle().take(3000).collect()
}

fn multivod_router() -> (Router, Arc<std::sync::atomic::AtomicUsize>) {
    let resolutions = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut r = ProviderRegistry::new();
    r.register(std::sync::Arc::new(MultiVodProvider {
        resolutions: resolutions.clone(),
    }));
    let hls = crate::config::HlsConfig {
        segment_packets: 3,
        window_segments: 6,
        segment_duration_ms: 2000,
        ..crate::config::HlsConfig::default()
    };
    let app = router(AppState {
        peer_policy: Default::default(),
        manager: StreamManager::with_config(r, 256, hls),
        networks: vec!["multivod".into()],
        resolve_content_ids_in_getstream: false,
        ace_sessions: Arc::new(AceSessionStore::default()),
        experimental_ace_compat: false,
        search: None,
        origin_hls: None,
        hls_as_ts: None,
        broadcasts: None,
    });
    (app, resolutions)
}

async fn get(app: &Router, uri: &str, range: Option<&str>) -> (StatusCode, HeaderMap, Bytes) {
    let mut request = Request::get(uri);
    if let Some(range) = range {
        request = request.header(header::RANGE, range);
    }
    let resp = app
        .clone()
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let (status, headers) = (resp.status(), resp.headers().clone());
    let body = axum::body::to_bytes(resp.into_body(), 1 << 20)
        .await
        .unwrap();
    (status, headers, body)
}

#[tokio::test]
async fn selected_file_ranges_and_lengths_are_relative_to_that_file() {
    let (app, resolutions) = multivod_router();
    let data = multi_data();

    let (status, headers, body) = get(&app, "/vod/multivod/x?index=3", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers[header::CONTENT_LENGTH], "1500");
    assert_eq!(headers[header::ACCEPT_RANGES], "bytes");
    assert_eq!(&body[..], &data[752..2252]);

    let (status, headers, body) = get(&app, "/vod/multivod/x?index=3", Some("bytes=5-9")).await;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(headers[header::CONTENT_RANGE], "bytes 5-9/1500");
    assert_eq!(headers[header::CONTENT_LENGTH], "5");
    assert_eq!(&body[..], &data[757..=761]);

    let (status, headers, body) = get(&app, "/vod/multivod/x?index=3", Some("bytes=-4")).await;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(headers[header::CONTENT_RANGE], "bytes 1496-1499/1500");
    assert_eq!(&body[..], &data[2248..2252]);

    // A range valid for the torrent but past the file is unsatisfiable for the file.
    let (status, headers, _) = get(&app, "/vod/multivod/x?index=3", Some("bytes=1500-")).await;
    assert_eq!(status, StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(headers[header::CONTENT_RANGE], "bytes */1500");

    let (status, headers, body) = get(&app, "/vod/multivod/x?index=4", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers[header::CONTENT_LENGTH], "748");
    assert_eq!(&body[..], &data[2252..]);

    // A zero-length file keeps the existing empty response, even with a Range header.
    let (status, headers, body) = get(&app, "/vod/multivod/x?index=2", Some("bytes=0-")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers[header::CONTENT_LENGTH], "0");
    assert!(body.is_empty());

    assert_eq!(
        resolutions.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "every file shares one resolved torrent handle"
    );
}

#[tokio::test]
async fn refused_file_selectors_get_typed_errors_and_no_media_bytes() {
    let (app, _) = multivod_router();
    for (uri, status, code) in [
        (
            "/vod/multivod/x",
            StatusCode::BAD_REQUEST,
            "file_index_required",
        ),
        (
            "/vod/multivod/x?index=abc",
            StatusCode::BAD_REQUEST,
            "invalid_file_index",
        ),
        (
            "/vod/multivod/x?index=-1",
            StatusCode::BAD_REQUEST,
            "invalid_file_index",
        ),
        (
            "/vod/multivod/x?index=3&index=3",
            StatusCode::BAD_REQUEST,
            "invalid_file_index",
        ),
        (
            "/vod/multivod/x?index=1",
            StatusCode::NOT_FOUND,
            "padding_file",
        ),
        (
            "/vod/multivod/x?index=5",
            StatusCode::NOT_FOUND,
            "file_index_out_of_range",
        ),
        (
            "/vod/multivod/x/manifest.m3u8",
            StatusCode::BAD_REQUEST,
            "file_index_required",
        ),
        (
            "/vod/multivod/x/manifest.m3u8?index=1",
            StatusCode::NOT_FOUND,
            "padding_file",
        ),
        (
            "/vod/multivod/x/seg/0.ts",
            StatusCode::BAD_REQUEST,
            "file_index_required",
        ),
        (
            "/vod/multivod/x/seg/0.ts?index=9",
            StatusCode::NOT_FOUND,
            "file_index_out_of_range",
        ),
    ] {
        let (got, headers, body) = get(&app, uri, None).await;
        assert_eq!(got, status, "{uri}");
        assert_eq!(headers[header::CONTENT_TYPE], "application/json", "{uri}");
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["error"]["code"], code, "{uri}");
    }
    // Single-file content only has file 0.
    let (status, _, body) = get(
        &memvod_router((0..20u8).collect()),
        "/vod/memvod/x?index=1",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["error"]["code"], "file_index_out_of_range");
}

#[tokio::test]
async fn vod_hls_selector_round_trips_from_manifest_into_every_segment() {
    let (app, _) = multivod_router();
    let (status, _, body) = get(&app, "/vod/multivod/x/manifest.m3u8?index=3", None).await;
    assert_eq!(status, StatusCode::OK);
    let text = std::str::from_utf8(&body).unwrap().to_owned();
    let segments: Vec<&str> = text.lines().filter(|l| l.starts_with("/vod/")).collect();
    // 1500 file bytes over 564-byte segments: 3 segments, all selecting file 3.
    assert_eq!(
        segments,
        [
            "/vod/multivod/x/seg/0.ts?index=3",
            "/vod/multivod/x/seg/1.ts?index=3",
            "/vod/multivod/x/seg/2.ts?index=3",
        ]
    );
    let mut joined = Vec::new();
    for segment in segments {
        let (status, headers, body) = get(&app, segment, None).await;
        assert_eq!(status, StatusCode::OK, "{segment}");
        assert_eq!(headers[header::CONTENT_TYPE], "video/mp2t");
        joined.extend_from_slice(&body);
    }
    assert_eq!(joined, multi_data()[752..2252]);
    assert_eq!(
        get(&app, "/vod/multivod/x/seg/3.ts?index=3", None).await.0,
        StatusCode::NOT_FOUND
    );

    // A zero-length file has an empty, terminated playlist.
    let (status, _, body) = get(&app, "/vod/multivod/x/manifest.m3u8?index=2", None).await;
    assert_eq!(status, StatusCode::OK);
    let text = std::str::from_utf8(&body).unwrap();
    assert!(!text.contains("/seg/"));
    assert!(text.trim_end().ends_with("#EXT-X-ENDLIST"));
}

#[tokio::test]
async fn single_file_hls_without_a_selector_is_unchanged_and_index_zero_is_carried() {
    let data: Vec<u8> = (0..255u8).cycle().take(1500).collect();
    let app = memvod_hls_router(data.clone(), 3);
    let (status, _, body) = get(&app, "/vod/memvod/x/manifest.m3u8", None).await;
    assert_eq!(status, StatusCode::OK);
    let layout = crate::hls::VodHlsLayout::new(
        1500,
        crate::config::HlsConfig {
            segment_packets: 3,
            window_segments: 6,
            segment_duration_ms: 2000,
            ..crate::config::HlsConfig::default()
        },
    );
    assert_eq!(
        std::str::from_utf8(&body).unwrap(),
        layout.playlist("memvod", "x")
    );
    assert!(!layout.playlist("memvod", "x").contains('?'));

    let (_, _, body) = get(&app, "/vod/memvod/x/manifest.m3u8?index=0", None).await;
    let text = std::str::from_utf8(&body).unwrap();
    assert!(text.contains("/vod/memvod/x/seg/1.ts?index=0\n"));
    let (status, _, body) = get(&app, "/vod/memvod/x/seg/1.ts?index=0", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(&body[..], &data[564..1128]);
    let (status, _, body) = get(&app, "/vod/memvod/x?index=0", Some("bytes=5-9")).await;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(&body[..], &data[5..=9]);
}
