use super::*;

#[tokio::test]
async fn ace_manifest_redirects_to_stable_authenticated_native_hls_view() {
    let id = "0123456789abcdef0123456789abcdef01234567";
    let state = ace_hls_state(Duration::from_secs(60), 8);
    let manager = state.manager.clone();
    let app = router(state);

    let start = send_get(&app, format!("/ace/manifest.m3u8?infohash={id}")).await;
    assert_eq!(start.status(), StatusCode::FOUND);
    assert_eq!(start.headers()[header::CACHE_CONTROL], "no-store");
    let playback = start.headers()[header::LOCATION]
        .to_str()
        .unwrap()
        .strip_prefix("http://127.0.0.1:6878")
        .unwrap()
        .to_owned();
    assert!(playback.starts_with(&format!("/ace/m/{id}/")));

    let playlist = wait_for_hls_playlist(&app, &playback).await;
    let segment_uri = playlist_segment_uri(&playlist);
    let segment_path = playlist_segment_path(&playlist).to_owned();
    assert!(segment_uri.starts_with("http://127.0.0.1:6878/ace/c/"));
    assert!(segment_path.starts_with("/ace/c/"));
    assert_eq!(segment_path.split('/').nth(3).unwrap().len(), 64);
    assert_eq!(
        manager.get("hlsfix", id).await.unwrap().subscriber_count(),
        1,
        "one HLS lease pins one native session subscriber"
    );

    let compat_segment = send_get(&app, &segment_path).await;
    assert_eq!(compat_segment.status(), StatusCode::OK);
    assert_eq!(compat_segment.headers()[header::CONTENT_TYPE], "video/mp2t");
    assert_eq!(compat_segment.headers()[header::CACHE_CONTROL], "no-store");
}

#[tokio::test]
async fn compatibility_hls_segments_are_absolute_and_survive_proxy_base_rewrite() {
    let id = "0123456789abcdef0123456789abcdef01234567";
    let engine_base = "http://proxy-engine.example:6900";
    let state = ace_hls_state(Duration::from_secs(60), 8);
    let manager = state.manager.clone();
    let app = router(state);

    let redirect = app
        .clone()
        .oneshot(get_request(
            format!("/ace/manifest.m3u8?infohash={id}"),
            Some("proxy-engine.example:6900"),
        ))
        .await
        .unwrap();
    assert_eq!(redirect.status(), StatusCode::FOUND);
    let redirect_playback = redirect.headers()[header::LOCATION]
        .to_str()
        .unwrap()
        .strip_prefix(engine_base)
        .unwrap()
        .to_owned();
    let redirect_playlist =
        wait_for_hls_playlist_with_host(&app, &redirect_playback, "proxy-engine.example:6900")
            .await;
    let absolute_segment = playlist_segment_uri(&redirect_playlist);
    assert!(absolute_segment.starts_with(engine_base));

    // Acestream-Manager replaces its configured engine base with its own origin and
    // forwards the remaining URI through its same-origin catch-all proxy.
    let proxy_base = format!("http://manager.example:8080/stream-proxy/hls/{id}");
    let proxied_segment = absolute_segment.replacen(engine_base, &proxy_base, 1);
    assert!(proxied_segment.starts_with(&proxy_base));
    let catchall_suffix = proxied_segment.strip_prefix(&proxy_base).unwrap();
    let rewritten_path = catchall_suffix;
    let expected_segment = |path: &str, pkg: &crate::hls::HlsPackager| {
        let seq = path
            .rsplit('/')
            .next()
            .unwrap()
            .strip_suffix(".ts")
            .unwrap()
            .parse::<u64>()
            .unwrap();
        pkg.compatibility_segment(seq).unwrap()
    };
    let pkg = manager.get_hls("hlsfix", id).await.unwrap();
    assert!(rewritten_path.starts_with("/ace/c/"));
    let retained = app
        .clone()
        .oneshot(get_request(
            rewritten_path,
            Some("proxy-engine.example:6900"),
        ))
        .await
        .unwrap();
    assert_eq!(retained.status(), StatusCode::OK);
    let retained = response_bytes(retained).await;
    assert_eq!(retained, expected_segment(rewritten_path, &pkg));

    let json_response = app
        .clone()
        .oneshot(get_request(
            format!("/ace/manifest.m3u8?format=json&infohash={id}"),
            Some("proxy-engine.example:6900"),
        ))
        .await
        .unwrap();
    assert_eq!(json_response.status(), StatusCode::OK);
    let envelope: serde_json::Value = response_json(json_response).await;
    let json_playback = envelope["response"]["playback_url"]
        .as_str()
        .unwrap()
        .strip_prefix(engine_base)
        .unwrap();
    let json_playlist =
        wait_for_hls_playlist_with_host(&app, json_playback, "proxy-engine.example:6900").await;
    let json_segment = playlist_segment_uri(&json_playlist);
    assert!(json_segment.starts_with(engine_base));
    let proxied_json_segment = json_segment.replacen(engine_base, &proxy_base, 1);
    assert!(proxied_json_segment.starts_with(&proxy_base));
    let json_catchall_suffix = proxied_json_segment.strip_prefix(&proxy_base).unwrap();
    let rewritten_json_path = json_catchall_suffix;
    let json_retained = app
        .oneshot(get_request(
            rewritten_json_path,
            Some("proxy-engine.example:6900"),
        ))
        .await
        .unwrap();
    assert_eq!(json_retained.status(), StatusCode::OK);
    let json_retained = response_bytes(json_retained).await;
    assert_eq!(json_retained, expected_segment(rewritten_json_path, &pkg));
}

#[tokio::test]
async fn ace_hls_cold_playlist_200_contains_a_segment() {
    let id = "0123456789abcdef0123456789abcdef01234567";
    let app = router(ace_hls_state(Duration::from_secs(60), 8));
    let start = send_get(&app, format!("/ace/manifest.m3u8?infohash={id}")).await;
    let playback = start.headers()[header::LOCATION]
        .to_str()
        .unwrap()
        .strip_prefix("http://127.0.0.1:6878")
        .unwrap();

    let response = app.oneshot(get_request(playback, None)).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "application/vnd.apple.mpegurl"
    );
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    let body = response_text(response).await;
    assert!(body.lines().any(|line| !line.starts_with('#')));
}

#[tokio::test]
async fn ace_hls_stalled_playlist_returns_retryable_503() {
    let id = "0123456789abcdef0123456789abcdef01234567";
    let state = stalled_hls_state();
    let app = router(state.clone());
    let (playback_id, manifest, _) = mint_stalled_hls(&app, id).await;

    let response = ace_hls_playback_with_timeout(
        State(state),
        LinkBase::default(),
        Path((playback_id, manifest)),
        Duration::from_millis(1),
    )
    .await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(response.headers()[header::RETRY_AFTER], "1");
}

#[tokio::test]
async fn normalization_http_compat_terminal_failure_is_retryable_and_private() {
    let id = "0123456789abcdef0123456789abcdef01234567";
    let state = ace_hls_state(Duration::from_secs(60), 8);
    let manager = state.manager.clone();
    let request_state = state.clone();
    let app = router(state);
    let (playback_id, manifest, _) = mint_stalled_hls(&app, id).await;
    // Fail the same media entry returned to the authenticated compatibility route.
    let pkg = manager.get_hls("hlsfix", id).await.unwrap();
    pkg.begin_generation(
        crate::hls::GenerationId(1),
        tokio::time::Instant::now() + Duration::from_secs(5),
        false,
    );
    pkg.fail_generation(
        crate::hls::GenerationId(1),
        crate::hls::HlsFailure::OutputInvalid,
    );

    let response = ace_hls_playback_with_timeout(
        State(request_state),
        LinkBase::default(),
        Path((playback_id, manifest)),
        Duration::from_secs(1),
    )
    .await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(response.headers()[header::RETRY_AFTER], "1");
    let body = response_bytes_limited(response, 4096).await;
    assert!(body.is_empty(), "failure category must not be exposed");
    let retry = manager.get_or_start_hls("hlsfix", id).await.unwrap();
    assert!(
        Arc::ptr_eq(&pkg, &retry),
        "compatibility retry must reuse the failed shared entry"
    );
}

#[tokio::test]
async fn ace_hls_stop_cancels_a_stalled_playlist_wait_with_404() {
    let id = "0123456789abcdef0123456789abcdef01234567";
    let state = stalled_hls_state();
    let app = router(state.clone());
    let (playback_id, manifest, stop_path) = mint_stalled_hls(&app, id).await;
    let manager = state.manager.clone();
    let request = spawn_stalled_hls_request(state.clone(), playback_id, manifest);
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert!(
        !request.is_finished(),
        "playlist request must be waiting for readiness"
    );
    let (_, key, _, _) = manager.list().await.into_iter().next().unwrap();
    let pkg = manager.get_hls("stalled", &key).await.unwrap();
    pkg.begin_generation(
        crate::hls::GenerationId(1),
        tokio::time::Instant::now() + Duration::from_secs(5),
        false,
    );
    pkg.fail_generation(
        crate::hls::GenerationId(1),
        crate::hls::HlsFailure::ChildExit,
    );

    let stopped = app.oneshot(get_request(stop_path, None)).await.unwrap();
    assert_eq!(stopped.status(), StatusCode::OK);
    let response = tokio::time::timeout(Duration::from_millis(100), request)
        .await
        .expect("revocation must wake the playlist wait")
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn ace_hls_expiry_cancels_a_stalled_playlist_wait_with_404() {
    let id = "0123456789abcdef0123456789abcdef01234567";
    let state = stalled_hls_state_with(Duration::from_millis(100), 8);
    let app = router(state.clone());
    let (playback_id, manifest, _) = mint_stalled_hls(&app, id).await;
    let request = spawn_stalled_hls_request(state.clone(), playback_id, manifest);
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert!(
        !request.is_finished(),
        "playlist request must be waiting for readiness"
    );
    let response = tokio::time::timeout(Duration::from_millis(100), request)
        .await
        .expect("expiry must wake the playlist wait")
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test(flavor = "current_thread")]
async fn ace_hls_expiry_wins_when_terminal_failure_is_due_before_waiter_resumes() {
    let id = "2123456789abcdef0123456789abcdef01234567";
    let state = stalled_hls_state_with(Duration::from_millis(30), 8);
    let app = router(state.clone());
    let (playback_id, manifest, _) = mint_stalled_hls(&app, id).await;
    let request = spawn_stalled_hls_request(state.clone(), playback_id, manifest);
    tokio::task::yield_now().await;
    assert!(!request.is_finished(), "playlist request must be pending");

    // Keep the current-thread executor from polling the waiter while both the lease expiry
    // and the failure transition become due. On resumption the request must revalidate its
    // expired authorization before it can expose the packager's 503.
    std::thread::sleep(Duration::from_millis(45));
    let (_, key, _, _) = state.manager.list().await.into_iter().next().unwrap();
    let pkg = state.manager.get_hls("stalled", &key).await.unwrap();
    pkg.begin_generation(
        crate::hls::GenerationId(1),
        tokio::time::Instant::now() + Duration::from_secs(5),
        false,
    );
    pkg.fail_generation(
        crate::hls::GenerationId(1),
        crate::hls::HlsFailure::ChildExit,
    );

    let response = request.await.unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test(flavor = "current_thread")]
async fn ace_hls_manager_removal_wins_over_terminal_failure_with_valid_lease() {
    let id = "3123456789abcdef0123456789abcdef01234567";
    let state = stalled_hls_state_with(Duration::from_secs(60), 8);
    let app = router(state.clone());
    let (playback_id, manifest, _) = mint_stalled_hls(&app, id).await;
    let request = spawn_stalled_hls_request(state.clone(), playback_id, manifest);
    tokio::task::yield_now().await;
    assert!(!request.is_finished(), "playlist waiter must be pending");

    let (_, key, _, _) = state.manager.list().await.into_iter().next().unwrap();
    let pkg = state.manager.get_hls("stalled", &key).await.unwrap();
    pkg.begin_generation(
        crate::hls::GenerationId(1),
        tokio::time::Instant::now() + Duration::from_secs(5),
        false,
    );
    pkg.fail_generation(
        crate::hls::GenerationId(1),
        crate::hls::HlsFailure::ChildExit,
    );
    assert!(state.manager.stop("stalled", &key).await);

    let response = request.await.unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn ace_hls_capacity_eviction_cancels_a_stalled_playlist_wait_with_404() {
    let first_id = "0123456789abcdef0123456789abcdef01234567";
    let second_id = "1123456789abcdef0123456789abcdef01234567";
    let state = stalled_hls_state_with(Duration::from_secs(60), 1);
    let app = router(state.clone());
    let (playback_id, manifest, _) = mint_stalled_hls(&app, first_id).await;
    let request = spawn_stalled_hls_request(state.clone(), playback_id, manifest);
    tokio::time::sleep(Duration::from_millis(5)).await;
    assert!(
        !request.is_finished(),
        "playlist request must be waiting for readiness"
    );
    // Keep readiness pending until lease eviction. Injecting a terminal failure here
    // independently permits a 503 before the second lease has been minted.
    let _newer_lease = mint_stalled_hls(&app, second_id).await;
    let response = tokio::time::timeout(Duration::from_millis(100), request)
        .await
        .expect("capacity eviction must wake the playlist wait")
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn ace_hls_playlist_and_segment_reads_do_not_refresh_native_activity() {
    let id = "0123456789abcdef0123456789abcdef01234567";
    let state = ace_hls_state(Duration::from_secs(60), 8);
    let manager = state.manager.clone();
    let app = router(state);

    let start = send_get(&app, format!("/ace/manifest.m3u8?infohash={id}")).await;
    let playback = start.headers()[header::LOCATION]
        .to_str()
        .unwrap()
        .strip_prefix("http://127.0.0.1:6878")
        .unwrap()
        .to_owned();
    let initial_playlist = wait_for_hls_playlist(&app, &playback).await;
    let segment_path = playlist_segment_path(&initial_playlist).to_owned();
    let pkg = manager.get_hls("hlsfix", id).await.unwrap();
    let stale = Instant::now() - Duration::from_secs(60);

    pkg.set_last_access_for_test(stale);
    let playlist = send_get(&app, &playback).await;
    assert_eq!(playlist.status(), StatusCode::OK);
    assert_eq!(pkg.last_access_for_test(), Some(stale));

    let segment = send_get(&app, &segment_path).await;
    assert_eq!(segment.status(), StatusCode::OK);
    assert_eq!(pkg.last_access_for_test(), Some(stale));
}

#[tokio::test]
async fn live_hls_segment_carries_sdt_service_name() {
    // The `.ts` path is covered by several HTTP round-trip tests asserting the SDT; this is
    // the HLS-path equivalent, driven end-to-end through the actual served segment bytes
    // rather than at the `HlsPackager` unit level.
    let id = "0123456789abcdef0123456789abcdef01234567";
    let state = ace_hls_state(Duration::from_secs(60), 8);
    let manager = state.manager.clone();
    let app = router(state);

    let start = send_get(&app, format!("/ace/manifest.m3u8?infohash={id}")).await;
    let playback = start.headers()[header::LOCATION]
        .to_str()
        .unwrap()
        .strip_prefix("http://127.0.0.1:6878")
        .unwrap()
        .to_owned();
    let playlist = wait_for_hls_playlist(&app, &playback).await;
    let segment_path = playlist_segment_path(&playlist).to_owned();

    let seg = send_get(&app, &segment_path).await;
    assert_eq!(seg.status(), StatusCode::OK);
    let body = response_bytes(seg).await;
    assert_eq!(
        media::mpegts::read_sdt_service_name(&body).as_deref(),
        Some("Synthetic Demo Channel")
    );
    // Keep `app`/`manager` alive through the reads above, mirroring the other live-HLS tests.
    drop((app, manager));
}

#[tokio::test]
async fn ace_manifest_json_returns_documented_hls_control_urls() {
    let id = "0123456789abcdef0123456789abcdef01234567";
    let app = router(ace_hls_state(Duration::from_secs(60), 8));
    let response = app
        .clone()
        .oneshot(get_request(
            format!("/ace/manifest.m3u8?format=json&id={id}&use_api_events=1"),
            Some("localhost:6900"),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let value: serde_json::Value = response_json(response).await;
    assert_eq!(value["error"], serde_json::Value::Null);
    assert_eq!(value["response"]["infohash"], id);
    assert_eq!(value["response"]["is_live"], 1);
    assert_eq!(
        value["response"]["metadata"],
        json!({ "title": "Synthetic Demo Channel", "bitrate": 800_000, "categories": ["sports"] })
    );
    let token = value["response"]["playback_session_id"].as_str().unwrap();
    assert_eq!(token.len(), 64);
    let playback = value["response"]["playback_url"]
        .as_str()
        .unwrap()
        .strip_prefix("http://localhost:6900")
        .unwrap();
    assert!(playback.starts_with(&format!("/ace/m/cid:{id}/")));
    assert!(playback.ends_with(".m3u8"));
    assert_eq!(
        value["response"]["stat_url"],
        format!("http://localhost:6900/ace/stat/cid:{id}/{token}")
    );
    assert_eq!(
        value["response"]["command_url"],
        format!("http://localhost:6900/ace/cmd/cid:{id}/{token}")
    );
    assert!(wait_for_hls_playlist(&app, playback)
        .await
        .contains("/ace/c/"));
}

#[tokio::test]
async fn base_url_reaches_the_control_urls_and_the_segment_links() {
    let id = "0123456789abcdef0123456789abcdef01234567";
    let app = router(ace_hls_state(Duration::from_secs(60), 8));
    let path = format!("/ace/manifest.m3u8?id={id}&base_url=https%3A%2F%2Ftv.lan%2Fx%2F");
    let response = app
        .clone()
        .oneshot(get_request(
            format!("{path}&format=json"),
            Some("localhost:6900"),
        ))
        .await
        .unwrap();
    let value: serde_json::Value = response_json(response).await;
    let response = &value["response"];
    assert!(response["stat_url"]
        .as_str()
        .unwrap()
        .starts_with("https://tv.lan/x/ace/stat/"));
    let playback = response["playback_url"]
        .as_str()
        .unwrap()
        .strip_prefix("https://tv.lan/x")
        .unwrap();
    assert!(wait_for_hls_playlist(&app, playback)
        .await
        .contains("https://tv.lan/x/ace/c/"));

    // A redirect stays on the request's own host, and only carries the choice along.
    let redirect = app
        .clone()
        .oneshot(get_request(path, Some("localhost:6900")))
        .await
        .unwrap();
    assert_eq!(redirect.status(), StatusCode::FOUND);
    let location = redirect.headers()[header::LOCATION].to_str().unwrap();
    assert!(location.starts_with("http://localhost:6900/ace/m/"));
    assert!(location.ends_with("?base_url=https%3A%2F%2Ftv.lan%2Fx"));

    for route in ["manifest.m3u8", "getstream"] {
        let refused = send_get(&app, format!("/ace/{route}?id={id}&base_url=//evil")).await;
        assert_eq!(refused.status(), StatusCode::BAD_REQUEST, "{route}");
    }
}

#[tokio::test]
async fn ace_and_native_hls_return_the_same_retained_segment_bytes() {
    let id = "0123456789abcdef0123456789abcdef01234567";
    let state = ace_hls_state(Duration::from_secs(60), 8);
    let manager = state.manager.clone();
    let app = router(state);

    let start = send_get(&app, format!("/ace/manifest.m3u8?infohash={id}")).await;
    let playback = start.headers()[header::LOCATION]
        .to_str()
        .unwrap()
        .strip_prefix("http://127.0.0.1:6878")
        .unwrap();
    let playlist = wait_for_hls_playlist(&app, playback).await;
    let compat_path = playlist_segment_path(&playlist);
    let compat_packager = manager.get_hls("hlsfix", id).await.unwrap();
    let native_manifest = send_get(&app, format!("/streams/hlsfix/{id}.m3u8")).await;
    assert_eq!(native_manifest.status(), StatusCode::OK);
    let native_playlist = response_text(native_manifest).await;
    assert!(
        resolved_segment_path(&format!("/streams/hlsfix/{id}.m3u8"), &native_playlist)
            .starts_with(&format!("/streams/hlsfix/{id}/seg/"))
    );
    assert!(Arc::ptr_eq(
        &compat_packager,
        &manager.get_hls("hlsfix", id).await.unwrap()
    ));
    let seq = compat_path
        .rsplit('/')
        .next()
        .unwrap()
        .strip_suffix(".ts")
        .unwrap();
    let compat = send_get(&app, compat_path).await;
    let native = send_get(&app, format!("/streams/hlsfix/{id}/seg/{seq}.ts")).await;
    assert_eq!(compat.status(), StatusCode::OK);
    assert_eq!(native.status(), StatusCode::OK);
    let retained = response_bytes(compat).await;
    assert_eq!(retained, response_bytes(native).await);

    // A generation fence suppresses playlist availability while completed segments remain
    // retrievable until normal window eviction or teardown.
    compat_packager.begin_generation(
        crate::hls::GenerationId(1),
        tokio::time::Instant::now() + Duration::from_secs(30),
        true,
    );
    let recovering_segment = send_get(&app, compat_path).await;
    assert_eq!(recovering_segment.status(), StatusCode::OK);
    assert_eq!(response_bytes(recovering_segment).await, retained);
    compat_packager.fail_generation(
        crate::hls::GenerationId(1),
        crate::hls::HlsFailure::ChildExit,
    );
    let failed_segment = send_get(&app, compat_path).await;
    assert_eq!(failed_segment.status(), StatusCode::OK);
    assert_eq!(response_bytes(failed_segment).await, retained);
    assert_eq!(manager.list().await.len(), 1);
    assert!(manager.get_hls("hlsfix", id).await.is_some());
}

#[tokio::test]
async fn ace_manifest_rejects_unknown_format_without_starting_work() {
    let id = "0123456789abcdef0123456789abcdef01234567";
    let state = ace_hls_state(Duration::from_secs(60), 8);
    let manager = state.manager.clone();
    let app = router(state);
    let response = app
        .oneshot(get_request(
            format!("/ace/manifest.m3u8?format=mp4&infohash={id}&transcode_audio=1"),
            None,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let value: serde_json::Value = response_json(response).await;
    assert_eq!(value["response"], serde_json::Value::Null);
    assert_eq!(value["error"], "unsupported format");
    assert!(manager.list().await.is_empty());
    assert!(manager.get_hls("hlsfix", id).await.is_none());
}

#[tokio::test]
async fn ace_hls_stop_revokes_only_one_client_pin() {
    let id = "0123456789abcdef0123456789abcdef01234567";
    let state = ace_hls_state(Duration::from_secs(60), 8);
    let manager = state.manager.clone();
    let app = router(state);

    async fn mint(app: &Router, id: &str) -> serde_json::Value {
        let response = send_get(app, format!("/ace/manifest.m3u8?format=json&infohash={id}")).await;
        response_json(response).await
    }
    let a = mint(&app, id).await;
    let b = mint(&app, id).await;
    assert_eq!(
        manager.get("hlsfix", id).await.unwrap().subscriber_count(),
        2
    );

    let stop_a = a["response"]["command_url"]
        .as_str()
        .unwrap()
        .strip_prefix("http://127.0.0.1:6878")
        .unwrap();
    let stopped = send_get(&app, format!("{stop_a}?method=stop")).await;
    assert_eq!(stopped.status(), StatusCode::OK);
    assert_eq!(
        manager.get("hlsfix", id).await.unwrap().subscriber_count(),
        1
    );

    let a_playback = a["response"]["playback_url"]
        .as_str()
        .unwrap()
        .strip_prefix("http://127.0.0.1:6878")
        .unwrap();
    assert_eq!(
        send_get(&app, a_playback).await.status(),
        StatusCode::NOT_FOUND
    );
    let b_playback = b["response"]["playback_url"]
        .as_str()
        .unwrap()
        .strip_prefix("http://127.0.0.1:6878")
        .unwrap();
    assert!(wait_for_hls_playlist(&app, b_playback)
        .await
        .contains(".ts"));
}

#[tokio::test]
async fn ace_hls_churn_keeps_one_reaper_and_capacity_bounded_pins() {
    let id = "0123456789abcdef0123456789abcdef01234567";
    let state = ace_hls_state(Duration::from_secs(60), 4);
    let manager = state.manager.clone();
    let sessions = state.ace_sessions.clone();
    let workers = sessions.hls_reaper_workers();
    let app = router(state);
    let mut tokens = Vec::new();

    for _ in 0..100 {
        let response = send_get(&app, format!("/ace/manifest.m3u8?infohash={id}")).await;
        assert_eq!(response.status(), StatusCode::FOUND);
        let token = response.headers()[header::LOCATION]
            .to_str()
            .unwrap()
            .rsplit('/')
            .next()
            .unwrap()
            .strip_suffix(".m3u8")
            .unwrap()
            .to_owned();
        tokens.push(token);
    }

    assert_eq!(workers.load(Ordering::SeqCst), 1);
    assert_eq!(sessions.active_count(), 4);
    assert_eq!(
        manager.get("hlsfix", id).await.unwrap().subscriber_count(),
        4
    );
    for token in tokens.iter().rev().take(4) {
        assert!(sessions.revoke(id, token));
    }
    assert_eq!(sessions.active_count(), 0);
    assert_eq!(
        manager.get("hlsfix", id).await.unwrap().subscriber_count(),
        0
    );

    drop(app);
    drop(sessions);
    for _ in 0..20 {
        if workers.load(Ordering::SeqCst) == 0 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(
        workers.load(Ordering::SeqCst),
        0,
        "the weak-reference store reaper must exit when its store is dropped"
    );
}

#[tokio::test]
async fn ace_hls_rejects_forged_future_evicted_and_expired_segments() {
    let id = "0123456789abcdef0123456789abcdef01234567";
    let state = ace_hls_state(Duration::from_millis(30), 1);
    let manager = state.manager.clone();
    let app = router(state);

    let first = send_get(&app, format!("/ace/manifest.m3u8?infohash={id}")).await;
    let first_playback = first.headers()[header::LOCATION]
        .to_str()
        .unwrap()
        .strip_prefix("http://127.0.0.1:6878")
        .unwrap()
        .to_owned();
    let first_playlist = wait_for_hls_playlist(&app, &first_playback).await;
    let first_segment = playlist_segment_path(&first_playlist).to_owned();
    assert_eq!(
        send_get(
            &app,
            "/ace/c/ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff/0.ts"
        )
        .await
        .status(),
        StatusCode::NOT_FOUND
    );
    let token = first_segment.split('/').nth(3).unwrap();
    assert_eq!(
        send_get(&app, format!("/ace/c/{token}/18446744073709551615.ts"))
            .await
            .status(),
        StatusCode::NOT_FOUND
    );

    // Capacity one: a second client evicts and drops the first client's pin.
    let second = send_get(&app, format!("/ace/manifest.m3u8?infohash={id}")).await;
    assert_eq!(second.status(), StatusCode::FOUND);
    assert_eq!(
        manager.get("hlsfix", id).await.unwrap().subscriber_count(),
        1
    );
    assert_eq!(
        send_get(&app, &first_segment).await.status(),
        StatusCode::NOT_FOUND
    );

    let second_playback = second.headers()[header::LOCATION]
        .to_str()
        .unwrap()
        .strip_prefix("http://127.0.0.1:6878")
        .unwrap()
        .to_owned();
    let second_playlist = wait_for_hls_playlist(&app, &second_playback).await;
    let second_segment = playlist_segment_path(&second_playlist).to_owned();

    tokio::time::sleep(Duration::from_millis(40)).await;
    assert_eq!(
        send_get(&app, &second_playback).await.status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        send_get(&app, &second_segment).await.status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        manager.get("hlsfix", id).await.unwrap().subscriber_count(),
        0
    );
}

#[tokio::test]
async fn ace_hls_returns_404_after_a_segment_leaves_the_native_window() {
    let id = "0123456789abcdef0123456789abcdef01234567";
    let app = router(ace_hls_state(Duration::from_secs(60), 8));
    let start = send_get(&app, format!("/ace/manifest.m3u8?infohash={id}")).await;
    let playback = start.headers()[header::LOCATION]
        .to_str()
        .unwrap()
        .strip_prefix("http://127.0.0.1:6878")
        .unwrap();
    let first = wait_for_hls_playlist(&app, playback).await;
    let old_segment = playlist_segment_path(&first).to_owned();
    let old_seq = old_segment
        .rsplit('/')
        .next()
        .unwrap()
        .strip_suffix(".ts")
        .unwrap()
        .parse::<u64>()
        .unwrap();

    for _ in 0..100 {
        let playlist = wait_for_hls_playlist(&app, playback).await;
        let media_seq = playlist
            .lines()
            .find_map(|line| line.strip_prefix("#EXT-X-MEDIA-SEQUENCE:"))
            .unwrap()
            .parse::<u64>()
            .unwrap();
        if media_seq > old_seq {
            break;
        }
        tokio::time::sleep(Duration::from_millis(3)).await;
    }

    assert_eq!(
        app.oneshot(get_request(old_segment, None))
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
}

/// `state` with an HLS lease idle bound short enough for a test to cross.
fn with_hls_idle(mut state: AppState, ttl: Duration, idle: Duration) -> AppState {
    state.ace_sessions = Arc::new(AceSessionStore::new(ttl, 8).with_hls_idle(idle));
    state
}

/// Wait (bounded) until the store holds `count` leases.
async fn wait_for_active_leases(sessions: &AceSessionStore, count: usize) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while sessions.active_count() != count {
        assert!(
            Instant::now() < deadline,
            "expected {count} active lease(s), still {}",
            sessions.active_count()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn redirect_path(response: &Response) -> String {
    response.headers()[header::LOCATION]
        .to_str()
        .unwrap()
        .strip_prefix("http://127.0.0.1:6878")
        .unwrap()
        .to_owned()
}

#[tokio::test]
async fn ace_hls_idle_lease_releases_its_viewer_and_lets_the_stream_tear_down() {
    let id = "0123456789abcdef0123456789abcdef01234567";
    let state = with_hls_idle(
        ace_hls_state(Duration::from_secs(60), 8),
        Duration::from_secs(60 * 60),
        Duration::from_millis(150),
    );
    let manager = state.manager.clone();
    let sessions = state.ace_sessions.clone();
    let app = router(state);

    let start = send_get(&app, format!("/ace/manifest.m3u8?infohash={id}")).await;
    assert_eq!(start.status(), StatusCode::FOUND);
    let playback = redirect_path(&start);
    wait_for_hls_playlist(&app, &playback).await;
    assert_eq!(
        manager.get("hlsfix", id).await.unwrap().subscriber_count(),
        1
    );
    // While the lease holds its viewer, the manager's idle sweep keeps the stream.
    manager
        .reap_idle_at(Instant::now() + Duration::from_secs(120))
        .await;
    assert!(manager.get("hlsfix", id).await.is_some());

    // The player stops: no playlist, segment, stat or command request reaches the lease.
    wait_for_active_leases(&sessions, 0).await;
    assert_eq!(
        manager.get("hlsfix", id).await.unwrap().subscriber_count(),
        0,
        "an idle HLS lease must release its viewer pin"
    );
    let streams = response_json(send_get(&app, "/streams").await).await;
    assert_eq!(streams["streams"][0]["clients"], 0);
    assert_eq!(
        send_get(&app, &playback).await.status(),
        StatusCode::NOT_FOUND,
        "an idled-out lease no longer authorizes its playlist"
    );

    manager
        .reap_idle_at(Instant::now() + Duration::from_secs(120))
        .await;
    assert!(
        manager.get("hlsfix", id).await.is_none(),
        "with no viewer left, the idle sweep tears the stream down"
    );
}

#[tokio::test]
async fn ace_hls_playlist_and_segment_requests_keep_the_lease_alive() {
    let id = "0123456789abcdef0123456789abcdef01234567";
    let idle = Duration::from_millis(150);
    let state = with_hls_idle(
        ace_hls_state(Duration::from_secs(60), 8),
        Duration::from_secs(60 * 60),
        idle,
    );
    let manager = state.manager.clone();
    let sessions = state.ace_sessions.clone();
    let app = router(state);

    let start = send_get(&app, format!("/ace/manifest.m3u8?infohash={id}")).await;
    let playback = redirect_path(&start);
    let playlist = wait_for_hls_playlist(&app, &playback).await;
    let segment_path = playlist_segment_path(&playlist).to_owned();

    // Playlist reloads alone, then segment fetches alone, each for several idle bounds.
    for path in [&playback, &segment_path] {
        let until = Instant::now() + idle * 4;
        while Instant::now() < until {
            send_get(&app, path).await;
            tokio::time::sleep(idle / 4).await;
        }
        assert_eq!(
            sessions.active_count(),
            1,
            "requests on {path} keep the lease"
        );
        assert_eq!(
            manager.get("hlsfix", id).await.unwrap().subscriber_count(),
            1
        );
    }

    wait_for_active_leases(&sessions, 0).await;
    assert_eq!(
        manager.get("hlsfix", id).await.unwrap().subscriber_count(),
        0
    );
}

#[tokio::test]
async fn ace_hls_stat_polls_keep_a_json_lease_alive() {
    let id = "0123456789abcdef0123456789abcdef01234567";
    let idle = Duration::from_millis(150);
    let state = with_hls_idle(
        ace_hls_state(Duration::from_secs(60), 8),
        Duration::from_secs(60 * 60),
        idle,
    );
    let manager = state.manager.clone();
    let sessions = state.ace_sessions.clone();
    let app = router(state);

    let started = response_json(
        send_get(
            &app,
            format!("/ace/manifest.m3u8?format=json&infohash={id}"),
        )
        .await,
    )
    .await;
    let stat = started["response"]["stat_url"]
        .as_str()
        .unwrap()
        .strip_prefix("http://127.0.0.1:6878")
        .unwrap()
        .to_owned();

    let until = Instant::now() + idle * 4;
    while Instant::now() < until {
        let polled = response_json(send_get(&app, &stat).await).await;
        assert!(polled["error"].is_null(), "{polled}");
        tokio::time::sleep(idle / 4).await;
    }
    assert_eq!(sessions.active_count(), 1);
    assert_eq!(
        manager.get("hlsfix", id).await.unwrap().subscriber_count(),
        1
    );

    wait_for_active_leases(&sessions, 0).await;
    let expired = response_json(send_get(&app, &stat).await).await;
    assert_eq!(expired["error"], "invalid or expired playback session");
}

#[tokio::test]
async fn ace_hls_in_flight_playlist_wait_holds_the_lease_until_it_ends() {
    let id = "0123456789abcdef0123456789abcdef01234567";
    let idle = Duration::from_millis(50);
    let state = with_hls_idle(stalled_hls_state(), Duration::from_secs(60 * 60), idle);
    let sessions = state.ace_sessions.clone();
    let app = router(state.clone());
    let (playback_id, manifest, _) = mint_stalled_hls(&app, id).await;

    let request = spawn_stalled_hls_request(state, playback_id, manifest);
    tokio::time::sleep(idle * 4).await;
    assert!(
        !request.is_finished(),
        "the playlist must still be waiting for startup"
    );
    assert_eq!(
        sessions.active_count(),
        1,
        "a request in flight is activity: its lease must not idle out under it"
    );

    // The player gives up. The idle bound now counts from the end of that request.
    request.abort();
    let _ = request.await;
    wait_for_active_leases(&sessions, 0).await;
}

/// Bounded synthetic cost of compatibility HLS request handling: playlist plus segment pairs
/// through the router, with other leases in the store. Run in release mode:
/// `cargo test --release --locked -p engine compat_hls_request_measurement -- --ignored --nocapture`
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "release-mode measurement"]
async fn compat_hls_request_measurement() {
    const PAIRS: u32 = 5_000;
    const OTHER_LEASES: usize = 256;
    let id = "0123456789abcdef0123456789abcdef01234567";
    let mut state = ace_hls_state(Duration::from_secs(60 * 60), OTHER_LEASES + 8);
    state.ace_sessions = Arc::new(AceSessionStore::new(
        Duration::from_secs(60 * 60),
        OTHER_LEASES + 8,
    ));
    for n in 0..OTHER_LEASES {
        state
            .ace_sessions
            .mint(format!("other{n}"), format!("other{n}"));
    }
    let app = router(state);
    let start = send_get(&app, format!("/ace/manifest.m3u8?infohash={id}")).await;
    let playback = start.headers()[header::LOCATION]
        .to_str()
        .unwrap()
        .strip_prefix("http://127.0.0.1:6878")
        .unwrap()
        .to_owned();
    wait_for_hls_playlist(&app, &playback).await;

    let mut samples = Vec::new();
    for _ in 0..5 {
        let (mut ok, mut missing) = (0_u32, 0_u32);
        let began = Instant::now();
        for _ in 0..PAIRS {
            let playlist = send_get(&app, &playback).await;
            assert_eq!(playlist.status(), StatusCode::OK);
            let body = axum::body::to_bytes(playlist.into_body(), usize::MAX)
                .await
                .unwrap();
            let playlist = std::str::from_utf8(&body).unwrap();
            let segment = send_get(&app, playlist_segment_path(playlist)).await;
            if segment.status() == StatusCode::OK {
                ok += 1;
            } else {
                missing += 1;
            }
        }
        let per_pair = began.elapsed() / PAIRS;
        eprintln!("compat_hls_request_measurement: {per_pair:?}/pair (segments ok={ok} missing={missing})");
        samples.push(per_pair);
    }
    samples.sort();
    eprintln!(
        "compat_hls_request_measurement: median {:?}/pair",
        samples[2]
    );
}
