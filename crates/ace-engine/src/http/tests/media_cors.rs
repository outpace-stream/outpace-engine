//! `OUTPACE_MEDIA_CORS_ORIGINS` (#707): CORS on the native media routes only, for listed
//! origins only, and nothing at all when unset.

use super::*;
use crate::http::media_cors::{layer, MediaCorsOrigins};

const DASH: &str = "https://dash.example.test";
const OTHER: &str = "https://other.example.test";
const ID: &str = "0123456789abcdef0123456789abcdef01234567";

const CORS_HEADERS: [header::HeaderName; 6] = [
    header::ACCESS_CONTROL_ALLOW_ORIGIN,
    header::ACCESS_CONTROL_EXPOSE_HEADERS,
    header::ACCESS_CONTROL_ALLOW_METHODS,
    header::ACCESS_CONTROL_ALLOW_HEADERS,
    header::ACCESS_CONTROL_ALLOW_CREDENTIALS,
    header::ACCESS_CONTROL_MAX_AGE,
];

fn origins() -> MediaCorsOrigins {
    MediaCorsOrigins::parse(&format!("{DASH},http://192.0.2.10:8080")).unwrap()
}

fn request(method: &str, path: &str, origin: Option<&str>) -> Request<Body> {
    let mut request = Request::builder().method(method).uri(path);
    if let Some(origin) = origin {
        request = request.header(header::ORIGIN, origin);
    }
    request.body(Body::empty()).unwrap()
}

async fn send(app: &Router, request: Request<Body>) -> Response {
    app.clone().oneshot(request).await.unwrap()
}

fn assert_cors(response: &Response, origin: &str, what: &str) {
    let headers = response.headers();
    assert_eq!(
        headers[header::ACCESS_CONTROL_ALLOW_ORIGIN],
        origin,
        "{what}"
    );
    assert_eq!(
        headers[header::ACCESS_CONTROL_EXPOSE_HEADERS],
        "Content-Length, Content-Range, Accept-Ranges",
        "{what}"
    );
    assert!(
        headers.get_all(header::VARY).iter().any(|v| v == "Origin"),
        "{what}"
    );
    assert!(
        !headers.contains_key(header::ACCESS_CONTROL_ALLOW_CREDENTIALS),
        "{what}"
    );
}

/// No CORS headers, but `Vary: Origin` exactly once: with the setting on, every media read
/// carries it so a shared cache never hands the CORS-less copy to a listed origin.
fn assert_vary_only(response: &Response, what: &str) {
    for name in CORS_HEADERS {
        assert!(!response.headers().contains_key(&name), "{what}: {name}");
    }
    let vary: Vec<_> = response.headers().get_all(header::VARY).iter().collect();
    assert_eq!(vary, ["Origin"], "{what}");
}

fn assert_no_cors(response: &Response, what: &str) {
    for name in CORS_HEADERS {
        assert!(!response.headers().contains_key(&name), "{what}: {name}");
    }
    assert!(!response.headers().contains_key(header::VARY), "{what}");
}

/// [`PacedPacketSource`] that stops after a fixed number of packets and then stays open with
/// nothing more to send, so the packager's segment window stops rolling and a segment picked
/// from the playlist stays servable for the rest of the test.
struct FinitePacketProvider;
struct FinitePacketSource {
    inner: PacedPacketSource,
    left: u32,
}

#[async_trait]
impl TsSource for FinitePacketSource {
    async fn next(&mut self) -> Option<Bytes> {
        if self.left == 0 {
            return std::future::pending().await;
        }
        self.left -= 1;
        self.inner.next().await
    }
    fn stats(&self) -> SourceStats {
        self.inner.stats()
    }
    fn metadata(&self) -> StreamMetadata {
        self.inner.metadata()
    }
}

#[async_trait]
impl StreamProvider for FinitePacketProvider {
    fn network(&self) -> &'static str {
        "hlsfix"
    }
    async fn open(&self, _id: &str) -> Result<Box<dyn TsSource>, ProviderError> {
        Ok(Box::new(FinitePacketSource {
            inner: PacedPacketSource { packet_index: 0 },
            // PAT, PMT and enough video for a few completed segments, fewer than would roll
            // the first one out of the three-segment window.
            left: 2 + 10,
        }))
    }
}

#[tokio::test]
async fn listed_origin_gets_cors_on_live_hls_manifest_segment_and_ts() {
    let app = layer(
        router(hls_state_with_provider(
            Arc::new(FinitePacketProvider),
            Duration::from_secs(60),
            8,
        )),
        &origins(),
    );
    let manifest = format!("/streams/hlsfix/{ID}.m3u8");
    let playlist = wait_for_hls_playlist(&app, &manifest).await;
    let segment = resolved_segment_path(&manifest, &playlist);
    assert!(segment.starts_with(&format!("/streams/hlsfix/{ID}/seg/")));

    for (method, path) in [
        ("GET", manifest.as_str()),
        ("HEAD", manifest.as_str()),
        ("GET", segment.as_str()),
        ("HEAD", segment.as_str()),
    ] {
        let response = send(&app, request(method, path, Some(DASH))).await;
        assert_eq!(response.status(), StatusCode::OK, "{method} {path}");
        assert_cors(&response, DASH, path);
        let unlisted = send(&app, request(method, path, Some(OTHER))).await;
        assert_eq!(unlisted.status(), StatusCode::OK, "{method} {path}");
        assert_vary_only(&unlisted, path);
        let native = send(&app, request(method, path, None)).await;
        assert_eq!(native.status(), StatusCode::OK, "{method} {path}");
        assert_vary_only(&native, path);
    }

    let ts = send(
        &app,
        request("GET", &format!("/streams/hlsfix/{ID}.ts"), Some(DASH)),
    )
    .await;
    assert_eq!(ts.status(), StatusCode::OK);
    assert_cors(&ts, DASH, "ts");

    // Error statuses keep the headers, so hls.js can see the status and retry.
    let missing = send(
        &app,
        request(
            "GET",
            &format!("/streams/hlsfix/{ID}/seg/999999.ts"),
            Some(DASH),
        ),
    )
    .await;
    assert!(missing.status().is_client_error(), "{}", missing.status());
    assert_cors(&missing, DASH, "missing segment");
}

#[tokio::test]
async fn listed_origin_gets_cors_on_vod_routes_including_ranges() {
    let app = layer(
        super::vod::memvod_hls_router(vec![0u8; 1500], 3),
        &origins(),
    );
    for path in ["/vod/memvod/x/manifest.m3u8", "/vod/memvod/x/seg/1.ts"] {
        let response = send(&app, request("GET", path, Some(DASH))).await;
        assert_eq!(response.status(), StatusCode::OK, "{path}");
        assert_cors(&response, DASH, path);
    }

    let app = layer(super::vod::memvod_router((0..20u8).collect()), &origins());
    let mut ranged = request("GET", "/vod/memvod/x", Some("http://192.0.2.10:8080"));
    ranged
        .headers_mut()
        .insert(header::RANGE, "bytes=2-5".parse().unwrap());
    let response = send(&app, ranged).await;
    assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
    assert_cors(&response, "http://192.0.2.10:8080", "vod range");
    assert_eq!(response.headers()[header::CONTENT_RANGE], "bytes 2-5/20");
    let unlisted = send(&app, request("GET", "/vod/memvod/x", Some(OTHER))).await;
    assert_vary_only(&unlisted, "vod unlisted");
    let native = send(&app, request("GET", "/vod/memvod/x", None)).await;
    assert_eq!(native.status(), StatusCode::OK);
    assert_vary_only(&native, "vod without Origin");
}

#[tokio::test]
async fn listed_origin_gets_cors_on_origin_hls_resources_and_handoff_redirects() {
    let app = layer(router(state()), &origins());
    // Managed HLS is off in `state()`, so these are 404s; the classification is what counts.
    for path in ["/origin-hls/tok/0.m3u8", "/origin-hls/tok/replay/1/0.m3u8"] {
        let response = send(&app, request("GET", path, Some(DASH))).await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND, "{path}");
        assert_cors(&response, DASH, path);
    }

    // A redirect hop needs the headers too, or the browser drops the whole CORS fetch.
    let (state, _) = super::origin_hls::origin_state(false);
    let app = layer(router(state), &origins());
    let path = format!("/streams/ace/cid:{ID}.m3u8");
    let response = send(&app, request("GET", &path, Some(DASH))).await;
    assert_eq!(response.status(), StatusCode::FOUND);
    assert_cors(&response, DASH, "handoff redirect");
}

#[tokio::test]
async fn json_api_command_and_mutating_routes_never_get_cors() {
    let app = layer(router(state()), &origins());
    for (method, path) in [
        ("GET", "/healthz"),
        ("GET", "/streams"),
        ("GET", "/networks"),
        ("GET", "/network-policy"),
        ("GET", "/streams/test/demo/status"),
        ("GET", "/streams/test/demo/peers"),
        ("GET", "/streams/test/demo/pieces"),
        ("GET", "/origin-hls/status"),
        ("GET", "/origin-hls/tok/cmd?method=stop"),
        ("GET", "/broadcasts"),
        ("GET", "/broadcast/demo"),
        ("GET", "/debug/memstats"),
        ("POST", "/streams/test/demo.m3u8"),
        ("DELETE", "/streams/test/demo"),
        ("DELETE", "/origin-hls/tok"),
        ("PUT", "/broadcast/demo"),
        ("POST", "/broadcast/demo/register"),
        (
            "GET",
            "/ace/getstream?infohash=0123456789abcdef0123456789abcdef01234567",
        ),
        (
            "GET",
            "/ace/manifest.m3u8?infohash=0123456789abcdef0123456789abcdef01234567",
        ),
        ("GET", "/server/api"),
    ] {
        let response = send(&app, request(method, path, Some(DASH))).await;
        assert_no_cors(&response, &format!("{method} {path}"));
    }

    // The compatibility surface stays CORS-free when it is enabled, too.
    let app = layer(
        router(ace_hls_state(Duration::from_secs(60), 8)),
        &origins(),
    );
    for path in [
        format!("/ace/manifest.m3u8?infohash={ID}"),
        format!("/ace/getstream?infohash={ID}"),
        "/ace/c/session/1.ts".to_string(),
        "/server/api?method=get_version".to_string(),
    ] {
        let response = send(&app, request("GET", &path, Some(DASH))).await;
        assert_no_cors(&response, &path);
    }
}

#[tokio::test]
async fn preflight_is_answered_only_for_media_reads_from_listed_origins() {
    let app = layer(router(state()), &origins());
    let preflight = |path: &str, origin: &str, method: &str| {
        Request::builder()
            .method("OPTIONS")
            .uri(path)
            .header(header::ORIGIN, origin)
            .header(header::ACCESS_CONTROL_REQUEST_METHOD, method)
            .header(header::ACCESS_CONTROL_REQUEST_HEADERS, "range")
            .body(Body::empty())
            .unwrap()
    };

    for path in [
        "/streams/test/demo.m3u8",
        "/streams/test/demo/seg/1.ts",
        "/vod/test/demo",
        "/origin-hls/tok/0.m3u8",
    ] {
        for method in ["GET", "HEAD"] {
            let response = send(&app, preflight(path, DASH, method)).await;
            assert_eq!(response.status(), StatusCode::NO_CONTENT, "{path}");
            let headers = response.headers();
            assert_eq!(headers[header::ACCESS_CONTROL_ALLOW_ORIGIN], DASH);
            assert_eq!(headers[header::ACCESS_CONTROL_ALLOW_METHODS], "GET, HEAD");
            assert_eq!(headers[header::ACCESS_CONTROL_ALLOW_HEADERS], "Range");
            assert_eq!(headers[header::ACCESS_CONTROL_MAX_AGE], "600");
            assert!(headers[header::VARY].to_str().unwrap().contains("Origin"));
            assert!(!headers.contains_key(header::ACCESS_CONTROL_ALLOW_CREDENTIALS));
        }
    }

    // Everything else reaches the router, which answers exactly as it does without CORS.
    let bare = router(state());
    for (path, origin, method) in [
        ("/streams/test/demo.m3u8", DASH, "POST"),
        ("/streams/test/demo", DASH, "DELETE"),
        ("/streams/test/demo.m3u8", OTHER, "GET"),
        ("/streams", DASH, "GET"),
        ("/origin-hls/tok/cmd", DASH, "GET"),
    ] {
        let response = send(&app, preflight(path, origin, method)).await;
        let expected = send(&bare, preflight(path, origin, method)).await;
        assert_eq!(response.status(), expected.status(), "{path} {method}");
        assert_eq!(response.headers(), expected.headers(), "{path} {method}");
        assert_no_cors(&response, path);
    }
}

#[tokio::test]
async fn unset_config_leaves_every_response_header_unchanged() {
    let empty = MediaCorsOrigins::parse("").unwrap();
    let app = layer(super::vod::memvod_hls_router(vec![0u8; 1500], 3), &empty);
    let bare = super::vod::memvod_hls_router(vec![0u8; 1500], 3);
    for (method, path) in [
        ("GET", "/vod/memvod/x/manifest.m3u8"),
        ("GET", "/vod/memvod/x/seg/1.ts"),
        ("HEAD", "/vod/memvod/x/seg/1.ts"),
        ("OPTIONS", "/vod/memvod/x/seg/1.ts"),
        ("GET", "/streams"),
    ] {
        let response = send(&app, request(method, path, Some(DASH))).await;
        let expected = send(&bare, request(method, path, Some(DASH))).await;
        assert_eq!(response.status(), expected.status(), "{method} {path}");
        assert_eq!(response.headers(), expected.headers(), "{method} {path}");
        assert_no_cors(&response, path);
    }
}

/// Per-request cost of the media CORS layer on VOD HLS manifest and segment GETs: the unset
/// control (no layer installed, the same stack as without this feature) and the layer with
/// 1 and 16 configured origins, for a listed `Origin` (the last entry, the slowest match), an
/// unlisted one and none. Run in release:
///
/// `cargo test --release --locked -p ace-engine media_cors_request_measurement -- --ignored --nocapture`
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "release-mode measurement"]
async fn media_cors_request_measurement() {
    const REQUESTS: u32 = 20_000;
    const SAMPLES: usize = 5;
    const PATHS: [&str; 2] = ["/vod/memvod/x/manifest.m3u8", "/vod/memvod/x/seg/1.ts"];
    let data = vec![0u8; 188 * 64];
    let one = MediaCorsOrigins::parse(DASH).unwrap();
    let sixteen = MediaCorsOrigins::parse(
        &(0..15)
            .map(|i| format!("https://d{i}.example.test"))
            .chain([DASH.to_string()])
            .collect::<Vec<_>>()
            .join(","),
    )
    .unwrap();
    assert_eq!(sixteen.len(), 16);
    let unset = MediaCorsOrigins::default();

    for (label, origins, origin) in [
        ("unset, no Origin", &unset, None),
        ("unset, Origin", &unset, Some(DASH)),
        ("1 origin, listed", &one, Some(DASH)),
        ("1 origin, unlisted", &one, Some(OTHER)),
        ("1 origin, no Origin", &one, None),
        ("16 origins, listed (last)", &sixteen, Some(DASH)),
        ("16 origins, unlisted", &sixteen, Some(OTHER)),
    ] {
        let app = layer(super::vod::memvod_hls_router(data.clone(), 8), origins);
        for path in PATHS {
            let response = send(&app, request("GET", path, origin)).await;
            assert_eq!(response.status(), StatusCode::OK, "{label} {path}");
        }
        let mut samples = Vec::with_capacity(SAMPLES);
        for _ in 0..SAMPLES {
            let began = Instant::now();
            for n in 0..REQUESTS {
                let path = PATHS[n as usize % PATHS.len()];
                let response = send(&app, request("GET", path, origin)).await;
                assert_eq!(response.status(), StatusCode::OK);
                axum::body::to_bytes(response.into_body(), usize::MAX)
                    .await
                    .unwrap();
            }
            samples.push(began.elapsed().as_nanos() / u128::from(REQUESTS));
        }
        samples.sort_unstable();
        eprintln!(
            "media_cors_request_measurement: {label}: median {} ns/request (samples {samples:?})",
            samples[SAMPLES / 2]
        );
    }
}
