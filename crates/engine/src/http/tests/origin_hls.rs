use super::*;
use crate::ace_provider::ContentIdPreparation;
use acestream_swarm::resolve::HlsOrigin;
use axum::http::header;
use axum::routing::get as route_get;
use net::http_fetch::FetchPolicy;
use serde_json::json;
use std::sync::atomic::AtomicUsize;

const CID: &str = "0123456789abcdef0123456789abcdef01234567";
const URL: &str = "https://cdn.example.test/a%2Fb/master.m3u8?token=a%2Fb%3D&x=1&x=2";

/// Resolves every selector to an origin: lazily on open, and eagerly when asked to prepare.
struct OriginProvider {
    manifest_url: String,
    opens: Arc<AtomicUsize>,
}

impl OriginProvider {
    fn origin(&self) -> ProviderError {
        ProviderError::DirectHls(Box::new(HlsOrigin {
            manifest_url: self.manifest_url.clone(),
            metadata: StreamMetadata {
                title: Some("Synthetic HLS fixture".into()),
                bitrate: None,
                categories: vec!["fixture".into()],
            },
        }))
    }
}

#[async_trait]
impl StreamProvider for OriginProvider {
    fn network(&self) -> &'static str {
        "ace"
    }
    async fn open(&self, _id: &str) -> Result<Box<dyn TsSource>, ProviderError> {
        self.opens.fetch_add(1, Ordering::SeqCst);
        Err(self.origin())
    }
}
#[async_trait]
impl crate::ace_provider::AceCatalog for OriginProvider {
    async fn prepare_live_content_id(
        &self,
        _content_id: &str,
    ) -> Result<ContentIdPreparation, ProviderError> {
        Err(self.origin())
    }
}

pub(super) fn origin_state(resolve_early: bool) -> (AppState, Arc<AtomicUsize>) {
    origin_state_for(URL, resolve_early)
}

fn origin_state_for(manifest_url: &str, resolve_early: bool) -> (AppState, Arc<AtomicUsize>) {
    let opens = Arc::new(AtomicUsize::new(0));
    let mut registry = ProviderRegistry::new();
    registry.register_ace(Arc::new(OriginProvider {
        manifest_url: manifest_url.into(),
        opens: opens.clone(),
    }));
    let state = AppState {
        peer_policy: Default::default(),
        manager: StreamManager::new(registry),
        networks: vec!["ace".into()],
        resolve_content_ids_in_getstream: resolve_early,
        ace_sessions: Arc::new(AceSessionStore::default()),
        experimental_ace_compat: true,
        search: None,
        origin_hls: None,
        hls_as_ts: None,
        broadcasts: None,
    };
    (state, opens)
}

async fn get(state: &AppState, path: &str) -> axum::response::Response {
    router(state.clone())
        .oneshot(get_request(path, None))
        .await
        .unwrap()
}

async fn json(response: axum::response::Response) -> serde_json::Value {
    response_json_limited(response, 64 * 1024).await
}

fn assert_exact_handoff(response: &axum::response::Response, path: &str) {
    assert_eq!(response.status(), StatusCode::FOUND, "{path}");
    assert_eq!(response.headers()[header::LOCATION], URL, "{path}");
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
}

#[tokio::test]
async fn native_routes_hand_off_the_exact_origin_without_a_local_session() {
    let (state, opens) = origin_state(false);
    for suffix in ["", ".ts", ".m3u8"] {
        let path = format!("/streams/ace/cid:{CID}{suffix}");
        let response = get(&state, &path).await;
        assert_exact_handoff(&response, &path);
        assert!(state.manager.list().await.is_empty());
        assert!(state
            .manager
            .get_hls("ace", &format!("cid:{CID}"))
            .await
            .is_none());
    }
    assert_eq!(
        opens.load(Ordering::SeqCst),
        3,
        "signed origin redirects must not become retained sessions"
    );
    for suffix in ["status", "seg/0.ts"] {
        let response = get(&state, &format!("/streams/ace/cid:{CID}/{suffix}")).await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }
    assert_eq!(opens.load(Ordering::SeqCst), 3, "probes never open origins");
}

#[tokio::test]
async fn late_resolution_redirects_compatibility_starts_and_releases_leases() {
    let (state, _) = origin_state(false);
    for path in [
        format!("/ace/getstream?id={CID}"),
        format!("/ace/manifest.m3u8?id={CID}"),
    ] {
        let response = get(&state, &path).await;
        assert_exact_handoff(&response, &path);
        assert_eq!(state.ace_sessions.active_count(), 0, "{path}");
        assert!(state.manager.list().await.is_empty());
    }

    // JSON mode cannot know the transport yet; following its playback URL hands off.
    let started = json(get(&state, &format!("/ace/getstream?id={CID}&format=json")).await).await;
    let playback = started["response"]["playback_url"]
        .as_str()
        .unwrap()
        .strip_prefix("http://127.0.0.1:6878")
        .unwrap()
        .to_owned();
    assert_eq!(state.ace_sessions.active_count(), 1);
    let response = get(&state, &playback).await;
    assert_exact_handoff(&response, &playback);
    assert_eq!(state.ace_sessions.active_count(), 0);
    assert_eq!(
        get(&state, &playback).await.status(),
        StatusCode::NOT_FOUND,
        "a handed-off lease is revoked"
    );
}

#[tokio::test]
async fn early_resolution_returns_direct_json_without_swarm_controls() {
    let (state, opens) = origin_state(true);
    for path in [
        format!("/ace/getstream?content_id={CID}&format=json"),
        format!("/ace/manifest.m3u8?content_id={CID}&format=json"),
    ] {
        let response = get(&state, &path).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        let body = json(response).await;
        assert!(body["error"].is_null(), "{body}");
        let response = &body["response"];
        assert_eq!(response["playback_url"], URL);
        assert_eq!(response["is_direct"], true);
        assert_eq!(response["transport"], "hls");
        assert_eq!(response["content_id"], CID);
        assert_eq!(response["metadata"]["title"], "Synthetic HLS fixture");
        for field in ["stat_url", "command_url", "infohash", "playback_session_id"] {
            assert!(response.get(field).is_none(), "invented {field}");
        }
    }
    for path in [
        format!("/ace/getstream?content_id={CID}"),
        format!("/ace/manifest.m3u8?content_id={CID}"),
    ] {
        assert_exact_handoff(&get(&state, &path).await, &path);
    }
    assert_eq!(state.ace_sessions.active_count(), 0);
    assert!(state.manager.list().await.is_empty());
    assert_eq!(opens.load(Ordering::SeqCst), 0, "no source was opened");
}

#[tokio::test]
async fn unsupported_or_ambiguous_selection_is_rejected_before_anything_starts() {
    for resolve_early in [false, true] {
        let (state, opens) = origin_state(resolve_early);
        for base in [
            "/ace/getstream?format=json",
            "/ace/manifest.m3u8?format=json",
            "/server/api?method=get_media_files",
            "/webui/api/service?method=analyze_content",
        ] {
            for query in [
                "_idx=1",
                "_idx=-1",
                "_idx=",
                "_idx=0&%5fidx=0",
                "index=0",
                "stream_id=1",
                "direct_url=https%3A%2F%2Fexample.test%2Fmedia",
                "transport_file_data=AA",
                "playlist_selected_indexes=0",
                "playlist_start_from=0",
                "next_file_indexes=0",
                &format!("content_id={}", CID.replace('0', "f")),
            ] {
                let path = format!("{base}&content_id={CID}&{query}");
                let response = get(&state, &path).await;
                assert_eq!(response.status(), StatusCode::OK, "{path}");
                let body = json(response).await;
                assert!(body["error"].is_string(), "{path}: {body}");
            }
        }
        assert_eq!(state.ace_sessions.active_count(), 0);
        assert!(state.manager.list().await.is_empty());
        assert_eq!(opens.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn duplicate_command_parameters_do_not_execute() {
    let (state, _) = origin_state(false);
    let started = json(get(&state, &format!("/ace/getstream?id={CID}&format=json")).await).await;
    let command = local_path(&started["response"]["command_url"]);
    let body = json(get(&state, &format!("{command}?method=stop&method=stop")).await).await;
    assert_eq!(body["error"], "duplicate command parameter");
    assert_eq!(state.ace_sessions.active_count(), 1, "the lease survives");
    let body = json(get(&state, &format!("{command}?method=stop")).await).await;
    assert_eq!(body["response"], "ok");
    assert_eq!(state.ace_sessions.active_count(), 0);
}

#[tokio::test]
async fn android_default_selection_is_still_accepted() {
    let (state, _) = origin_state(true);
    let path = format!("/ace/getstream?format=json&content_id={CID}&_idx=0&stream_id=-1");
    let body = json(get(&state, &path).await).await;
    assert!(body["error"].is_null(), "{body}");
    assert_eq!(body["response"]["playback_url"], URL);
}

fn managed(state: &mut AppState, policy: FetchPolicy) -> Arc<crate::origin_hls::OriginHls> {
    let relay = crate::origin_hls::OriginHls::new(policy);
    state.origin_hls = Some(relay.clone());
    relay
}

fn local_path(url: &serde_json::Value) -> String {
    url.as_str()
        .unwrap()
        .strip_prefix("http://127.0.0.1:6878")
        .unwrap()
        .to_owned()
}

async fn relay_status(state: &AppState) -> serde_json::Value {
    let response = get(state, "/origin-hls/status").await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    json(response).await
}

#[tokio::test]
async fn relay_routes_are_inert_unless_managed_hls_is_enabled() {
    let (state, _) = origin_state(true);
    assert_eq!(
        relay_status(&state).await,
        json!({"enabled": false, "active_sessions": 0})
    );
    let token = "0".repeat(64);
    assert_eq!(
        get(&state, &format!("/origin-hls/{token}/0.m3u8"))
            .await
            .status(),
        StatusCode::NOT_FOUND
    );
    let response = router(state.clone())
        .oneshot(
            Request::delete(format!("/origin-hls/{token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn managed_relay_serves_a_rewritten_origin_and_stop_releases_it() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let upstream = axum::Router::new()
        .route(
            "/live/master.m3u8",
            route_get(|| async {
                "#EXTM3U\n#EXT-X-TARGETDURATION:2\n#EXTINF:2,\npart.ts?signature=synthetic\n#EXT-X-ENDLIST\n"
            }),
        )
        .route("/live/part.ts", route_get(|| async { "synthetic segment" }));
    let server = tokio::spawn(async move { axum::serve(listener, upstream).await.unwrap() });
    let (mut state, _) = origin_state_for(&format!("http://{address}/live/master.m3u8"), true);
    // Loopback fixtures need the test-only opt-in; runtime always uses the default policy.
    let relay = managed(
        &mut state,
        FetchPolicy {
            allow_non_global: true,
        },
    );

    let body = json(
        get(
            &state,
            &format!("/ace/getstream?content_id={CID}&format=json"),
        )
        .await,
    )
    .await;
    let response = &body["response"];
    assert_eq!(response["managed_origin"], true, "{body}");
    assert_eq!(response["is_direct"], true);
    assert_eq!(response["transport"], "hls");
    for field in ["stat_url", "infohash", "playback_session_id"] {
        assert!(response.get(field).is_none(), "invented {field}");
    }
    assert!(local_path(&response["command_url"]).ends_with("/cmd"));
    let playlist_path = local_path(&response["playback_url"]);
    let stop_path = local_path(&response["stop_url"]);
    assert!(playlist_path.starts_with("/origin-hls/"));
    assert_eq!(
        relay_status(&state).await,
        json!({"enabled": true, "active_sessions": 1})
    );

    let playlist = get(&state, &playlist_path).await;
    assert_eq!(playlist.status(), StatusCode::OK);
    assert_eq!(
        playlist.headers()[header::CONTENT_TYPE],
        "application/vnd.apple.mpegurl"
    );
    assert_eq!(playlist.headers()[header::CACHE_CONTROL], "no-store");
    assert_eq!(playlist.headers()["x-content-type-options"], "nosniff");
    let bytes = response_bytes_limited(playlist, 8192).await;
    let manifest = std::str::from_utf8(&bytes).unwrap();
    assert!(!manifest.contains("signature"), "{manifest}");
    assert!(!manifest.contains(&address.to_string()), "{manifest}");
    let uri = manifest
        .lines()
        .find(|line| !line.is_empty() && !line.starts_with('#'))
        .unwrap();
    assert!(uri.starts_with("./"), "{uri}");
    let media = crate::test_url::resolve(&playlist_path, uri);
    assert!(media.starts_with("/origin-hls/"));
    let token = playlist_path.split('/').nth(2).unwrap();
    assert_eq!(
        crate::test_url::resolve(&format!("http://proxy.test/e/home{playlist_path}"), uri),
        format!("http://proxy.test/e/home{media}")
    );
    assert!(media.starts_with(&format!("/origin-hls/{token}/")));
    assert_eq!(
        get(&state, &format!("{media}?reload=1")).await.status(),
        StatusCode::UNSUPPORTED_MEDIA_TYPE,
        "query semantics are not relayed"
    );
    let segment = get(&state, &media).await;
    assert_eq!(segment.status(), StatusCode::OK);
    assert_eq!(
        response_bytes_limited(segment, 1024).await,
        "synthetic segment"
    );

    let response = router(state.clone())
        .oneshot(Request::delete(&stop_path).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    for path in [&playlist_path, &media] {
        assert_eq!(get(&state, path).await.status(), StatusCode::NOT_FOUND);
    }
    assert_eq!(relay.active_count(), 0);
    assert_eq!(state.ace_sessions.active_count(), 0);
    assert!(state.manager.list().await.is_empty());
    server.abort();
}

#[tokio::test]
async fn managed_relay_reports_sanitized_upstream_status_for_playlists_and_media() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let upstream = axum::Router::new()
        .route(
            "/status/{code}",
            route_get(|Path(code): Path<u16>| async move {
                (
                    StatusCode::from_u16(code).unwrap(),
                    [
                        (header::SET_COOKIE, "synthetic-origin-cookie"),
                        (header::LOCATION, "https://example.invalid/synthetic-origin"),
                        (header::CONTENT_ENCODING, "br"),
                    ],
                    "synthetic-origin-body",
                )
            }),
        )
        .route(
            "/manifest/{code}",
            route_get(|Path(code): Path<u16>| async move {
                format!(
                    "#EXTM3U\n#EXT-X-TARGETDURATION:1\n#EXTINF:1,\n../status/{code}?token=synthetic-origin-query\n#EXT-X-ENDLIST\n"
                )
            }),
        );
    let server = tokio::spawn(async move { axum::serve(listener, upstream).await.unwrap() });
    for (status, code) in [
        (401, "origin_upstream_unauthorized"),
        (403, "origin_upstream_forbidden"),
        (404, "origin_upstream_not_found"),
        (410, "origin_upstream_gone"),
        (429, "origin_upstream_rate_limited"),
        (503, "origin_upstream_unavailable"),
        (418, "origin_upstream_http_status"),
    ] {
        for media in [false, true] {
            let origin = if media {
                format!("http://{address}/manifest/{status}")
            } else {
                format!("http://{address}/status/{status}?token=synthetic-origin-query")
            };
            let (mut state, _) = origin_state_for(&origin, true);
            let relay = managed(
                &mut state,
                FetchPolicy {
                    allow_non_global: true,
                },
            );
            let started = get(&state, &format!("/ace/getstream?content_id={CID}")).await;
            let playlist = started.headers()[header::LOCATION]
                .to_str()
                .unwrap()
                .to_owned();
            let resource = if media {
                let response = get(&state, &playlist).await;
                assert_eq!(response.status(), StatusCode::OK);
                assert!(!response.headers().contains_key("x-outpace-upstream-status"));
                let bytes = response_bytes_limited(response, 8192).await;
                let uri = std::str::from_utf8(&bytes)
                    .unwrap()
                    .lines()
                    .find(|line| line.starts_with("./"))
                    .unwrap();
                crate::test_url::resolve(&playlist, uri)
            } else {
                playlist
            };
            let response = get(&state, &resource).await;
            assert_eq!(response.status(), StatusCode::BAD_GATEWAY, "{status}");
            assert_eq!(
                response.headers()["x-outpace-upstream-status"],
                status.to_string()
            );
            assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
            assert!(!format!("{:?}", response.headers()).contains("synthetic-origin"));
            assert!(!response.headers().contains_key(header::SET_COOKIE));
            assert!(!response.headers().contains_key(header::LOCATION));
            let body = response_bytes_limited(response, 1024).await;
            assert_eq!(body, code);
            assert_eq!(relay.active_count(), 1);
        }
    }
    server.abort();
}

#[tokio::test]
async fn managed_relay_redirects_late_resolution_to_local_leases() {
    let (mut state, _) = origin_state(false);
    let relay = managed(&mut state, FetchPolicy::default());
    let paths = [
        format!("/ace/getstream?id={CID}"),
        format!("/ace/manifest.m3u8?id={CID}"),
        format!("/streams/ace/cid:{CID}.ts"),
        format!("/streams/ace/cid:{CID}.m3u8"),
    ];
    for path in &paths {
        let response = get(&state, path).await;
        assert_eq!(response.status(), StatusCode::FOUND, "{path}");
        let location = response.headers()[header::LOCATION].to_str().unwrap();
        if path.starts_with("/ace/") {
            // Compatibility routes keep their root-absolute redirect unchanged.
            assert!(location.starts_with("/origin-hls/"), "{location}");
        } else {
            // Native routes redirect relative to the request, so a proxy prefix survives.
            assert!(location.starts_with("../../origin-hls/"), "{location}");
            for prefix in ["", "/e/home"] {
                let target = crate::test_url::resolve(&format!("http://h{prefix}{path}"), location);
                assert!(
                    target.starts_with(&format!("http://h{prefix}/origin-hls/")),
                    "{target}"
                );
                assert!(target.ends_with("/0.m3u8"), "{target}");
            }
        }
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        assert_eq!(state.ace_sessions.active_count(), 0, "{path}");
        assert!(state.manager.list().await.is_empty());
    }
    assert_eq!(relay.active_count(), paths.len());
}

#[tokio::test]
async fn managed_relay_refuses_non_global_origins_by_default() {
    for origin in [
        "http://127.0.0.1:9/live.m3u8",
        "http://10.0.0.1/live.m3u8",
        "http://169.254.169.254/latest/meta-data.m3u8",
        "http://[::1]/live.m3u8",
    ] {
        let (mut state, _) = origin_state_for(origin, true);
        let relay = managed(&mut state, FetchPolicy::default());
        for path in [
            format!("/ace/getstream?content_id={CID}"),
            format!("/ace/getstream?content_id={CID}&format=json"),
        ] {
            let response = get(&state, &path).await;
            assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{origin}");
            assert!(response.headers().get(header::LOCATION).is_none());
            let body = response_bytes_limited(response, 1024).await;
            assert_eq!(body, "invalid_hls_origin");
        }
        assert_eq!(relay.active_count(), 0);
    }
}

// Opt-in HLS-as-TS (`OUTPACE_HLS_AS_TS`). Synthetic loopback origin and TS packets only.

const TS_PACKETS_PER_SEGMENT: usize = 4;
const TS_SEGMENT_BYTES: usize = TS_PACKETS_PER_SEGMENT * 188;

/// Synthetic TS packets whose payload bytes all equal `tag`.
fn ts_segment(tag: u8) -> Vec<u8> {
    let mut out = Vec::with_capacity(TS_SEGMENT_BYTES);
    for _ in 0..TS_PACKETS_PER_SEGMENT {
        out.extend_from_slice(&[0x47, 0x01, 0x00, 0x10]);
        out.extend(std::iter::repeat_n(tag, 184));
    }
    out
}

/// A live origin: a master whose last variant is a six-segment live window (no ENDLIST).
async fn ts_origin() -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let upstream = axum::Router::new()
        .route(
            "/live/master.m3u8",
            route_get(|| async {
                "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1\nlow.m3u8\n#EXT-X-STREAM-INF:BANDWIDTH=2\nhigh.m3u8\n"
            }),
        )
        .route(
            "/live/high.m3u8",
            route_get(|| async {
                let mut text = String::from("#EXTM3U\n#EXT-X-TARGETDURATION:1\n#EXT-X-MEDIA-SEQUENCE:0\n");
                for sequence in 0..6 {
                    text.push_str(&format!("#EXTINF:1.0,\nhigh/{sequence}.ts\n"));
                }
                text
            }),
        )
        .route(
            "/live/high/{name}",
            route_get(|axum::extract::Path(name): axum::extract::Path<String>| async move {
                let tag: u8 = name.trim_end_matches(".ts").parse().unwrap();
                ([(header::CONTENT_TYPE, "video/mp2t")], ts_segment(tag))
            }),
        );
    let server = tokio::spawn(async move { axum::serve(listener, upstream).await.unwrap() });
    (format!("http://{address}/live/master.m3u8"), server)
}

fn enable_ts(state: &mut AppState, policy: FetchPolicy) -> Arc<crate::hls_as_ts::HlsAsTs> {
    let service = crate::hls_as_ts::HlsAsTs::new(policy);
    state.hls_as_ts = Some(service.clone());
    service
}

fn loopback() -> FetchPolicy {
    // Loopback fixtures need the test-only opt-in; runtime always uses the default policy.
    FetchPolicy {
        allow_non_global: true,
    }
}

/// Read at least `len` bytes of a TS body.
async fn read_ts(body: &mut axum::body::BodyDataStream, len: usize) -> Vec<u8> {
    use futures::StreamExt;
    let mut out = Vec::new();
    while out.len() < len {
        let chunk = tokio::time::timeout(Duration::from_secs(5), body.next())
            .await
            .expect("TS body stalled")
            .expect("TS body ended early")
            .unwrap();
        out.extend_from_slice(&chunk);
    }
    out
}

/// Wait for a TS body to end, as it must once its lease is stopped.
async fn ts_ends(body: &mut axum::body::BodyDataStream) {
    use futures::StreamExt;
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(chunk) = body.next().await {
            if chunk.is_err() {
                break;
            }
        }
    })
    .await
    .expect("TS body did not end");
}

fn segment_tags(bytes: &[u8]) -> Vec<u8> {
    bytes
        .chunks(TS_SEGMENT_BYTES)
        .map(|segment| segment[4])
        .collect()
}

fn assert_ts_response(response: &axum::response::Response) {
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[header::CONTENT_TYPE], "video/mp2t");
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
}

#[tokio::test]
async fn hls_as_ts_routes_are_absent_unless_enabled() {
    let (state, _) = origin_state(true);
    let token = "0".repeat(64);
    for path in [
        format!("/ace/hlsts/{token}"),
        format!("/ace/hlsts/{token}/stat"),
        format!("/ace/hlsts/{token}/cmd?method=stop"),
    ] {
        assert_eq!(get(&state, &path).await.status(), StatusCode::NOT_FOUND);
    }
    // Disabled, getstream keeps the exact handoff.
    let path = format!("/ace/getstream?content_id={CID}");
    assert_exact_handoff(&get(&state, &path).await, &path);
}

#[tokio::test]
async fn hls_as_ts_direct_getstream_streams_the_best_variant_from_the_live_edge() {
    let (origin, server) = ts_origin().await;
    for resolve_early in [true, false] {
        let (mut state, _) = origin_state_for(&origin, resolve_early);
        let service = enable_ts(&mut state, loopback());
        let response = get(&state, &format!("/ace/getstream?content_id={CID}")).await;
        assert_ts_response(&response);
        let mut body = response.into_body().into_data_stream();
        let bytes = read_ts(&mut body, 3 * TS_SEGMENT_BYTES).await;
        // Three segments back from the live edge of the last variant, in order.
        assert_eq!(segment_tags(&bytes[..3 * TS_SEGMENT_BYTES]), [3, 4, 5]);
        assert_eq!(service.active_viewers(), 1);
        assert_eq!(state.ace_sessions.active_count(), 0);
        assert!(state.manager.list().await.is_empty());
        drop(body);
        tokio::time::timeout(Duration::from_secs(5), async {
            while service.active_viewers() > 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("a client disconnect ends the viewer");
    }
    server.abort();
}

#[tokio::test]
async fn hls_as_ts_json_lease_has_stat_and_stop() {
    let (origin, server) = ts_origin().await;
    let (mut state, _) = origin_state_for(&origin, true);
    let service = enable_ts(&mut state, loopback());
    let body = json(
        get(
            &state,
            &format!("/ace/getstream?content_id={CID}&format=json"),
        )
        .await,
    )
    .await;
    assert!(body["error"].is_null(), "{body}");
    let response = &body["response"];
    let token = response["playback_session_id"].as_str().unwrap().to_owned();
    assert_eq!(
        local_path(&response["playback_url"]),
        format!("/ace/hlsts/{token}")
    );
    let stat = local_path(&response["stat_url"]);
    let command = local_path(&response["command_url"]);
    assert_eq!(stat, format!("/ace/hlsts/{token}/stat"));
    assert_eq!(command, format!("/ace/hlsts/{token}/cmd"));
    assert_eq!(response["content_id"], CID);
    assert_eq!(response["metadata"]["title"], "Synthetic HLS fixture");
    for field in ["transport", "is_direct", "managed_origin"] {
        assert!(response.get(field).is_none(), "not a handoff: {field}");
    }
    assert_eq!(service.active_viewers(), 0, "minting fetches nothing");

    let polled = json(get(&state, &stat).await).await;
    assert_eq!(polled["response"]["status"], "dl", "{polled}");
    assert_eq!(polled["response"]["downloaded"], 0);
    assert_eq!(polled["response"]["playback_session_id"], token.as_str());

    let response = get(&state, &format!("/ace/hlsts/{token}")).await;
    assert_ts_response(&response);
    let mut playback = response.into_body().into_data_stream();
    read_ts(&mut playback, 3 * TS_SEGMENT_BYTES).await;
    let polled = json(get(&state, &stat).await).await;
    assert!(polled["response"]["downloaded"].as_u64().unwrap() >= 3 * TS_SEGMENT_BYTES as u64);

    let unknown = json(get(&state, &format!("{command}?method=pause")).await).await;
    assert!(unknown["error"].is_string());
    let duplicate = json(get(&state, &format!("{command}?method=stop&method=stop")).await).await;
    assert_eq!(duplicate["error"], "duplicate command parameter");
    let stopped = json(get(&state, &format!("{command}?method=stop")).await).await;
    assert_eq!(stopped["response"], "ok", "{stopped}");
    ts_ends(&mut playback).await;
    let expired = json(get(&state, &stat).await).await;
    assert_eq!(expired["error"], "invalid or expired playback session");
    let response = get(&state, &format!("/ace/hlsts/{token}")).await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    assert_eq!(state.ace_sessions.active_count(), 0);
    server.abort();
}

#[tokio::test]
async fn hls_as_ts_late_resolution_keeps_the_compat_lease() {
    let (origin, server) = ts_origin().await;
    let (mut state, _) = origin_state_for(&origin, false);
    enable_ts(&mut state, loopback());
    let started = json(get(&state, &format!("/ace/getstream?id={CID}&format=json")).await).await;
    let playback = local_path(&started["response"]["playback_url"]);
    let stat = local_path(&started["response"]["stat_url"]);
    let command = local_path(&started["response"]["command_url"]);
    // The first poll starts warm; the origin is then reported playable.
    let polled = json(get(&state, &stat).await).await;
    assert!(polled["error"].is_null(), "{polled}");
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let polled = json(get(&state, &stat).await).await;
            assert!(polled["error"].is_null(), "{polled}");
            if polled["response"]["status"] == "dl" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("stat reports the origin as playable");

    let response = get(&state, &playback).await;
    assert_ts_response(&response);
    let mut body = response.into_body().into_data_stream();
    let bytes = read_ts(&mut body, 3 * TS_SEGMENT_BYTES).await;
    assert_eq!(segment_tags(&bytes[..3 * TS_SEGMENT_BYTES]), [3, 4, 5]);
    assert_eq!(state.ace_sessions.active_count(), 1, "the lease is kept");
    let polled = json(get(&state, &stat).await).await;
    assert_eq!(polled["response"]["status"], "dl", "{polled}");
    assert!(
        polled["response"]["downloaded"].as_u64().unwrap() >= 3 * TS_SEGMENT_BYTES as u64,
        "the lease's stat counts the bytes sent: {polled}"
    );
    let stopped = json(get(&state, &format!("{command}?method=stop")).await).await;
    assert_eq!(stopped["response"], "ok", "{stopped}");
    ts_ends(&mut body).await;
    assert_eq!(state.ace_sessions.active_count(), 0);
    server.abort();
}

#[tokio::test]
async fn hls_as_ts_refused_segments_are_a_relay_error_not_an_empty_200() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let upstream = axum::Router::new()
        .route(
            "/live/index.m3u8",
            route_get(|| async {
                "#EXTM3U\n#EXT-X-TARGETDURATION:1\n#EXTINF:1.0,\na.ts\n#EXTINF:1.0,\nb.ts\n"
            }),
        )
        .fallback(|| async { StatusCode::FORBIDDEN });
    let server = tokio::spawn(async move { axum::serve(listener, upstream).await.unwrap() });
    let (mut state, _) = origin_state_for(&format!("http://{address}/live/index.m3u8"), true);
    let service = enable_ts(&mut state, loopback());
    let response = get(&state, &format!("/ace/getstream?id={CID}")).await;
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(response.headers()["x-outpace-upstream-status"], "403");
    assert_eq!(service.active_viewers(), 0);
    server.abort();
}

#[tokio::test]
async fn hls_as_ts_skips_a_failed_first_segment_and_answers_200() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let upstream = axum::Router::new()
        .route(
            "/live/index.m3u8",
            route_get(|| async {
                "#EXTM3U\n#EXT-X-TARGETDURATION:1\n#EXTINF:1.0,\na.ts\n#EXTINF:1.0,\nb.ts\n#EXT-X-ENDLIST\n"
            }),
        )
        .route("/live/a.ts", route_get(|| async { StatusCode::NOT_FOUND }))
        .route("/live/b.ts", route_get(|| async { ts_segment(7) }));
    let server = tokio::spawn(async move { axum::serve(listener, upstream).await.unwrap() });
    let (mut state, _) = origin_state_for(&format!("http://{address}/live/index.m3u8"), true);
    enable_ts(&mut state, loopback());
    let response = get(&state, &format!("/ace/getstream?id={CID}")).await;
    assert_ts_response(&response);
    let body = response_bytes_limited(response, 2 * TS_SEGMENT_BYTES).await;
    assert_eq!(segment_tags(&body), [7]);
    server.abort();
}

#[tokio::test]
async fn hls_as_ts_only_changes_getstream_when_the_relay_is_also_enabled() {
    let (origin, server) = ts_origin().await;
    let (mut state, _) = origin_state_for(&origin, true);
    let relay = managed(&mut state, loopback());
    enable_ts(&mut state, loopback());
    let response = get(&state, &format!("/ace/getstream?content_id={CID}")).await;
    assert_ts_response(&response);
    drop(response);
    let response = get(&state, &format!("/ace/manifest.m3u8?content_id={CID}")).await;
    assert_eq!(response.status(), StatusCode::FOUND);
    assert!(response.headers()[header::LOCATION]
        .to_str()
        .unwrap()
        .starts_with("/origin-hls/"));
    assert_eq!(relay.active_count(), 1);
    server.abort();
}

#[tokio::test]
async fn hls_as_ts_refuses_non_global_origins_by_default() {
    let (origin, server) = ts_origin().await;
    let (mut state, _) = origin_state_for(&origin, true);
    let service = enable_ts(&mut state, FetchPolicy::default());
    for path in [
        format!("/ace/getstream?content_id={CID}"),
        format!("/ace/getstream?content_id={CID}&format=json"),
    ] {
        let response = get(&state, &path).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{path}");
        let body = response_bytes_limited(response, 1024).await;
        assert_eq!(body, "invalid_hls_origin");
    }
    assert_eq!(service.active_viewers(), 0);
    server.abort();
}

#[tokio::test]
async fn a_relay_lease_outlives_its_switch_while_new_ones_are_refused() {
    let (origin, server) = ts_origin().await;
    let (mut state, _) = origin_state_for(&origin, true);
    let relay = managed(&mut state, loopback());
    let body = json(
        get(
            &state,
            &format!("/ace/getstream?content_id={CID}&format=json"),
        )
        .await,
    )
    .await;
    assert_eq!(body["response"]["managed_origin"], true, "{body}");
    let playlist = local_path(&body["response"]["playback_url"]);
    let stop = local_path(&body["response"]["stop_url"]);

    // `stream.origin_hls.managed` turned off: the running lease keeps serving...
    relay.set_accepting(false);
    assert_eq!(get(&state, &playlist).await.status(), StatusCode::OK);
    assert_eq!(
        relay_status(&state).await,
        json!({"enabled": false, "active_sessions": 1})
    );
    // ...while a new resolution is handed off directly, without a relay lease.
    let body = json(
        get(
            &state,
            &format!("/ace/getstream?content_id={CID}&format=json"),
        )
        .await,
    )
    .await;
    assert!(
        body["response"]
            .get("managed_origin")
            .is_none_or(|m| m == false),
        "{body}"
    );
    assert_eq!(relay.active_count(), 1);
    // The running lease can still be stopped.
    let response = router(state.clone())
        .oneshot(Request::delete(&stop).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    assert_eq!(relay.active_count(), 0);
    server.abort();
}

#[tokio::test]
async fn an_as_ts_lease_outlives_its_switch_while_new_ones_are_refused() {
    let (origin, server) = ts_origin().await;
    let (mut state, _) = origin_state_for(&origin, true);
    let service = enable_ts(&mut state, loopback());
    let body = json(
        get(
            &state,
            &format!("/ace/getstream?content_id={CID}&format=json"),
        )
        .await,
    )
    .await;
    let token = body["response"]["playback_session_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let stat = local_path(&body["response"]["stat_url"]);

    // `stream.origin_hls.as_ts` turned off: the minted lease still plays and answers stat.
    service.set_accepting(false);
    let response = get(&state, &format!("/ace/hlsts/{token}")).await;
    assert_ts_response(&response);
    let mut playback = response.into_body().into_data_stream();
    read_ts(&mut playback, TS_SEGMENT_BYTES).await;
    let polled = json(get(&state, &stat).await).await;
    assert_eq!(polled["response"]["playback_session_id"], token.as_str());
    // A new request gets no TS lease: the origin is handed off as HLS instead.
    let body = json(
        get(
            &state,
            &format!("/ace/getstream?content_id={CID}&format=json"),
        )
        .await,
    )
    .await;
    assert_eq!(body["response"]["transport"], "hls", "{body}");
    // An unknown lease is not served while the switch is off.
    let unknown = "0".repeat(64);
    assert_eq!(
        get(&state, &format!("/ace/hlsts/{unknown}")).await.status(),
        StatusCode::NOT_FOUND
    );
    server.abort();
}

#[tokio::test]
async fn a_late_resolved_ts_lease_stays_ts_after_its_switch_is_turned_off() {
    let (origin, server) = ts_origin().await;
    let (mut state, _) = origin_state_for(&origin, false);
    let service = enable_ts(&mut state, loopback());
    let started = json(get(&state, &format!("/ace/getstream?id={CID}&format=json")).await).await;
    let playback = local_path(&started["response"]["playback_url"]);
    let first = get(&state, &playback).await;
    assert_ts_response(&first);
    let mut first = first.into_body().into_data_stream();
    read_ts(&mut first, TS_SEGMENT_BYTES).await;

    // `stream.origin_hls.as_ts` turned off: reopening the lease still serves TS, and does not
    // revoke the lease under the viewer already playing.
    service.set_accepting(false);
    let second = get(&state, &playback).await;
    assert_ts_response(&second);
    let mut second = second.into_body().into_data_stream();
    read_ts(&mut second, TS_SEGMENT_BYTES).await;
    read_ts(&mut first, TS_SEGMENT_BYTES).await;
    assert_eq!(state.ace_sessions.active_count(), 1, "the lease is kept");

    // A lease minted after the switch was turned off is handed off as HLS, as before.
    let started = json(get(&state, &format!("/ace/getstream?id={CID}&format=json")).await).await;
    let response = get(&state, &local_path(&started["response"]["playback_url"])).await;
    assert_eq!(response.status(), StatusCode::FOUND);
    server.abort();
}
