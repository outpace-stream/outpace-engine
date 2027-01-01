use super::leases::{AceHlsView, WarmPoll};
use super::*;
use crate::ace_provider::ContentIdPreparation;
use crate::hls::HlsHistoryError;
use acestream_swarm::resolve::HlsOrigin;

pub(super) async fn ace_getstream(
    State(s): State<AppState>,
    client: ClientAddr,
    method: axum::http::Method,
    headers: HeaderMap,
    Query(params): Query<Vec<(String, String)>>,
) -> Response {
    let params = match checked_source_query(params) {
        Ok(params) => params,
        Err(error) => return Json(json!({ "response": null, "error": error })).into_response(),
    };
    let mode = match params.get("format").map(String::as_str) {
        None | Some("") => AceGetstreamMode::Direct,
        Some("json") => AceGetstreamMode::Json,
        Some(_) => {
            return Json(json!({ "response": null, "error": "unsupported format" }))
                .into_response();
        }
    };
    let selection = match resolve_ace_selection(&s, &params).await {
        Ok(selection) => selection,
        Err(error) => {
            return Json(json!({ "response": null, "error": error })).into_response();
        }
    };
    if let Some(origin) = &selection.hls_origin {
        // Opt-in: getstream is a TS route, so serve the origin as TS instead of handing off.
        let ts = if mode == AceGetstreamMode::Json {
            origin_ts_lease_json(
                &s,
                &headers,
                origin,
                &selection.public_id,
                selection.content_id.as_deref(),
            )
        } else if let Some(service) = s.hls_as_ts_for_new() {
            Some(origin_ts_direct(service, &origin.manifest_url, None).await)
        } else {
            None
        };
        if let Some(response) = ts {
            return response;
        }
        return origin_hls_response(
            &s,
            &headers,
            origin,
            selection.content_id.as_deref(),
            mode == AceGetstreamMode::Json,
        )
        .await;
    }
    let Some(network) = ace_network(&s) else {
        return Json(json!({ "response": null, "error": "no ace network registered" }))
            .into_response();
    };
    let token = s.ace_sessions.mint_with_audio(
        selection.playback_id.clone(),
        selection.session_key.clone(),
        preferred_audio_language(&params),
    );
    let base = request_base(&headers);
    let playback_id = selection.playback_id;
    let public_id = selection.public_id;
    let metadata = selection.metadata;
    if mode == AceGetstreamMode::Json {
        return Json(ts_lease_json(
            &public_id,
            &format!("{base}/ace/r/{playback_id}/{token}"),
            &format!("{base}/ace/stat/{playback_id}/{token}"),
            &format!("{base}/ace/cmd/{playback_id}/{token}"),
            &token,
            &metadata,
        ))
        .into_response();
    }

    // Own the hidden lease before waiting on a provider. The response body takes ownership
    // after opening, so dropping either a pending request or the body detaches only this viewer.
    let direct_lease = AceDirectLeaseGuard {
        sessions: s.ace_sessions.clone(),
        playback_id,
        token,
    };
    let Some((session_key, expires_at, mut cancel)) = s
        .ace_sessions
        .playback(&direct_lease.playback_id, &direct_lease.token)
    else {
        return StatusCode::NOT_FOUND.into_response();
    };

    let Some(opened) = open_for_lease(&s, &network, &session_key, expires_at, &mut cancel).await
    else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let language = s.ace_sessions.ts_audio_language(&direct_lease.token);
    match opened {
        Ok(session) => {
            client.record(&session.1);
            let first_media_timeout = match method {
                axum::http::Method::GET => s.ace_sessions.direct_ts_startup_timeout(),
                _ => None,
            };
            ace_stream_session_response(
                session,
                expires_at,
                cancel,
                Some(direct_lease),
                s.manager.hls_startup_timeout(),
                language,
                first_media_timeout,
            )
            .await
        }

        Err(ProviderError::CapacityExhausted) => super::streams::capacity_error(),
        Err(ProviderError::DirectHls(origin)) => {
            drop(direct_lease);
            match s.hls_as_ts_for_new() {
                Some(service) => origin_ts_direct(service, &origin.manifest_url, None).await,
                None => resolved_origin_redirect(&s, &origin.manifest_url, "/").await,
            }
        }
        Err(_) => StatusCode::NOT_FOUND.into_response(),
    }
}

/// `GET /ace/manifest.m3u8` — start one native live HLS session. The default/`redirect`
/// response points at a stable, token-authenticated playlist URL; `format=json` returns the
/// official documented control-URL shape. Both paths use the same native `HlsPackager`.
pub(super) async fn ace_manifest(
    State(s): State<AppState>,
    client: ClientAddr,
    headers: HeaderMap,
    Query(params): Query<Vec<(String, String)>>,
) -> Response {
    let params = match checked_source_query(params) {
        Ok(params) => params,
        Err(error) => return Json(json!({ "response": null, "error": error })).into_response(),
    };
    let format = params
        .get("format")
        .map(String::as_str)
        .unwrap_or("redirect");
    if !matches!(format, "" | "redirect" | "json") {
        return Json(json!({ "response": null, "error": "unsupported format" })).into_response();
    }
    let selection = match resolve_ace_selection(&s, &params).await {
        Ok(selection) => selection,
        Err(error) => {
            return Json(json!({ "response": null, "error": error })).into_response();
        }
    };
    let json_mode = format == "json";
    if let Some(origin) = &selection.hls_origin {
        return origin_hls_response(
            &s,
            &headers,
            origin,
            selection.content_id.as_deref(),
            json_mode,
        )
        .await;
    }
    let Some(network) = ace_network(&s) else {
        return Json(json!({ "response": null, "error": "no ace network registered" }))
            .into_response();
    };

    let (pkg, session, pin) = match s
        .manager
        .get_or_start_compatibility_hls(&network, &selection.session_key)
        .await
    {
        Ok(started) => started,
        Err(ProviderError::CapacityExhausted) => {
            return if format == "json" {
                Json(json!({"response": null, "error": "session capacity reached"})).into_response()
            } else {
                super::streams::capacity_error()
            };
        }
        Err(ProviderError::DirectHls(origin)) => {
            return origin_hls_response(
                &s,
                &headers,
                &origin,
                selection.content_id.as_deref(),
                json_mode,
            )
            .await;
        }
        Err(_) => return StatusCode::NOT_FOUND.into_response(),
    };
    // The lease's pin is its one client entry: the address of the request that opened it,
    // recorded once here and removed with the pin when the lease ends. Playlist and
    // segment fetches do no client bookkeeping.
    client.record(&pin);
    pin.set_output(crate::session::Output::Hls);
    // A preference resolves once, against the shared session's tables, to a bounded variant.
    let variant = match preferred_audio_language(&params) {
        Some(language) => {
            s.manager
                .compatibility_hls_audio(&network, &selection.session_key, &pkg, &session, language)
                .await
        }
        None => None,
    };
    let token = s.ace_sessions.mint_hls_with_audio(
        selection.playback_id.clone(),
        selection.session_key,
        pin,
        variant,
    );
    let base = request_base(&headers);
    let playback_url = format!("{base}/ace/m/{}/{}.m3u8", selection.playback_id, token);

    if format == "json" {
        return Json(json!({
            "response": {
                "playback_url": playback_url,
                "stat_url": format!("{base}/ace/stat/{}/{token}", selection.playback_id),
                "command_url": format!("{base}/ace/cmd/{}/{token}", selection.playback_id),
                "infohash": selection.public_id,
                "playback_session_id": token,
                "is_live": 1,
                "is_encrypted": 0,
                "client_session_id": -1,
                "metadata": stream_metadata_json(session.metadata()),
                "timeshift": timeshift_status(&s, &selection.playback_id, &token).await
            },
            "error": null
        }))
        .into_response();
    }

    // The documented engine default is a redirect. This also gives media players a stable URL
    // to reload, avoiding a fresh lease on every HLS playlist refresh.
    (
        StatusCode::FOUND,
        [
            (header::LOCATION, playback_url),
            (header::CACHE_CONTROL, "no-store".into()),
        ],
    )
        .into_response()
}

/// Tokenized HLS playlist returned by `/ace/manifest.m3u8` JSON/redirect modes.
pub(super) async fn ace_hls_playback(
    State(s): State<AppState>,
    headers: HeaderMap,
    Path((id, manifest)): Path<(String, String)>,
) -> Response {
    let timeout = s.manager.hls_startup_timeout();
    ace_hls_playback_with_timeout(State(s), headers, Path((id, manifest)), timeout).await
}

pub(super) async fn ace_hls_playback_with_timeout(
    State(s): State<AppState>,
    headers: HeaderMap,
    Path((id, manifest)): Path<(String, String)>,
    timeout: Duration,
) -> Response {
    let Some(token) = manifest.strip_suffix(".m3u8") else {
        return StatusCode::NOT_FOUND.into_response();
    };
    ace_hls_view_playback(s, headers, &id, token, None, timeout).await
}

/// `GET /ace/t/{id}/{token}/{generation}.m3u8` — the generation-specific live or replay view
/// returned by `timeshift_seek`/`timeshift_live`. An Outpace extension, not an engine URL.
pub(super) async fn ace_timeshift_playback(
    State(s): State<AppState>,
    headers: HeaderMap,
    Path((id, token, manifest)): Path<(String, String, String)>,
) -> Response {
    let Some(generation) = manifest
        .strip_suffix(".m3u8")
        .and_then(|value| value.parse::<u64>().ok())
    else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let timeout = s.manager.hls_startup_timeout();
    ace_hls_view_playback(s, headers, &id, &token, Some(generation), timeout).await
}

/// Resolve the view a playlist/segment URL may serve. `generation` is `None` for the
/// original `/ace/m`/`/ace/c` URLs, which are the lease's generation-0 live view. Any
/// committed transition fences them with 410. A non-HLS lease has no view and keeps its
/// pre-timeshift live-only behavior on the original URLs.
fn authorized_view(
    s: &AppState,
    id: &str,
    token: &str,
    generation: Option<u64>,
) -> Result<
    (
        Option<AceHlsView>,
        Option<tokio::sync::watch::Receiver<u64>>,
    ),
    StatusCode,
> {
    match (s.ace_sessions.hls_view(id, token), generation) {
        (Some((view, changed)), requested) => {
            if view.generation != requested.unwrap_or(0) {
                return Err(StatusCode::GONE);
            }
            Ok((Some(view), Some(changed)))
        }
        (None, None) => Ok((None, None)),
        (None, Some(_)) => Err(StatusCode::NOT_FOUND),
    }
}

fn view_still_current(s: &AppState, id: &str, token: &str, view: &Option<AceHlsView>) -> bool {
    view.as_ref()
        .is_none_or(|view| s.ace_sessions.hls_generation_is(id, token, view.generation))
}

async fn ace_hls_view_playback(
    s: AppState,
    headers: HeaderMap,
    id: &str,
    token: &str,
    generation: Option<u64>,
    timeout: Duration,
) -> Response {
    // Held for the whole request: a playlist that waits for startup never idles its lease out.
    let _activity = s.ace_sessions.hls_activity(id, token);
    let (view, mut changed) = match authorized_view(&s, id, token, generation) {
        Ok(view) => view,
        Err(status) => return status.into_response(),
    };
    let Some((session_key, expires_at, mut cancel)) = s.ace_sessions.playback(id, token) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let Some(network) = ace_network(&s) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let Some(pkg) = lease_hls(&s, &network, &session_key, token).await else {
        return StatusCode::NOT_FOUND.into_response();
    };
    // Replay coordinates belong to the packager they were prepared on, never a replacement.
    if view.as_ref().is_some_and(|view| !view.fits(&pkg)) {
        return StatusCode::GONE.into_response();
    }
    // Sampled proxies rewrite absolute engine URLs into their own segment catch-all route.
    // Reuse the playback/control URL policy without trusting additional proxy headers.
    let prefix = match generation {
        None => format!("{}/ace/c/{token}", request_base(&headers)),
        Some(generation) => format!("{}/ace/tc/{token}/{generation}", request_base(&headers)),
    };
    let history = view.as_ref().and_then(|view| view.history.clone());
    let render = async {
        match &history {
            Some(history) => pkg
                .history_playlist(history, &prefix)
                .map_err(|error| Box::new(history_error_response(error))),
            None => await_hls_playlist(&pkg, timeout, &prefix, false).await,
        }
    };
    let view_changed = async {
        match changed.as_mut() {
            Some(changed) => {
                let _ = changed.changed().await;
            }
            None => std::future::pending().await,
        }
    };
    let playlist = tokio::select! {
        biased;
        _ = cancel.changed() => return StatusCode::NOT_FOUND.into_response(),
        _ = view_changed => return StatusCode::GONE.into_response(),
        _ = tokio::time::sleep_until(tokio::time::Instant::from_std(expires_at)) => {
            return StatusCode::NOT_FOUND.into_response();
        }
        playlist = render => playlist,
    };
    // Removal/replacement and authorization take precedence over both snapshots and 503s.
    // Revalidate the lease after the asynchronous manager lookup as well.
    let current = lease_hls(&s, &network, &session_key, token).await;
    if !current.is_some_and(|current| Arc::ptr_eq(&current, &pkg))
        || *cancel.borrow()
        || Instant::now() >= expires_at
        || s.ace_sessions.validate(id, token).as_deref() != Some(session_key.as_str())
    {
        return StatusCode::NOT_FOUND.into_response();
    }
    if !view_still_current(&s, id, token, &view) {
        return StatusCode::GONE.into_response();
    }
    let playlist = match playlist {
        Ok(playlist) => playlist,
        Err(response) => return *response,
    };
    (
        [
            (header::CONTENT_TYPE, "application/vnd.apple.mpegurl"),
            (header::CACHE_CONTROL, "no-store"),
        ],
        playlist,
    )
        .into_response()
}

/// Authenticated view of a retained native live HLS segment. Probes never start work.
pub(super) async fn ace_hls_segment(
    State(s): State<AppState>,
    Path((token, segment)): Path<(String, String)>,
) -> Response {
    ace_hls_view_segment(s, &token, None, &segment).await
}

/// `GET /ace/tc/{token}/{generation}/{seq}.ts` — a segment of a generation-specific view.
pub(super) async fn ace_timeshift_segment(
    State(s): State<AppState>,
    Path((token, generation, segment)): Path<(String, String, String)>,
) -> Response {
    let Ok(generation) = generation.parse::<u64>() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    ace_hls_view_segment(s, &token, Some(generation), &segment).await
}

async fn ace_hls_view_segment(
    s: AppState,
    token: &str,
    generation: Option<u64>,
    segment: &str,
) -> Response {
    let Some(seq) = segment
        .strip_suffix(".ts")
        .and_then(|value| value.parse::<u64>().ok())
    else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let Some((playback_id, session_key)) = s.ace_sessions.validate_token(token) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let view = match authorized_view(&s, &playback_id, token, generation) {
        Ok((view, _)) => view,
        Err(status) => return status.into_response(),
    };
    let Some(network) = ace_network(&s) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let Some(pkg) = lease_hls(&s, &network, &session_key, token).await else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if s.ace_sessions
        .validate_token(token)
        .map(|(_, key)| key)
        .as_deref()
        != Some(session_key.as_str())
    {
        return StatusCode::NOT_FOUND.into_response();
    }
    if !view_still_current(&s, &playback_id, token, &view)
        || view.as_ref().is_some_and(|view| !view.fits(&pkg))
    {
        return StatusCode::GONE.into_response();
    }
    let bytes = match view.as_ref().and_then(|view| view.history.as_ref()) {
        Some(history) => {
            if !(history.first_seq..=history.last_seq).contains(&seq) {
                return StatusCode::NOT_FOUND.into_response();
            }
            // A pruned replay segment is 410: never substitute live media.
            pkg.history_segment(history, seq)
        }
        None => pkg
            .compatibility_segment(seq)
            .ok_or(HlsHistoryError::Unavailable),
    };
    match bytes {
        Ok(bytes) => (
            [
                (header::CONTENT_TYPE, "video/mp2t"),
                (header::CACHE_CONTROL, "no-store"),
            ],
            bytes,
        )
            .into_response(),
        Err(error) => history_error_response(error),
    }
}

/// The packager a lease serves: the exact audio variant entry it pinned (none once that entry
/// is removed or failed, never a later variant for the same track), else the default packager.
async fn lease_hls(
    s: &AppState,
    network: &str,
    session_key: &str,
    token: &str,
) -> Option<Arc<crate::hls::HlsPackager>> {
    match s.ace_sessions.hls_audio_variant(token) {
        Some(variant) => s.manager.get_hls_variant(network, session_key, variant),
        None => s.manager.get_hls(network, session_key).await,
    }
}

/// `preferred_audio_language`: exactly three ASCII letters (ISO 639-2), case-insensitive.
/// Any other value is ignored, like an omitted parameter.
fn preferred_audio_language(
    params: &HashMap<String, String>,
) -> Option<media::audio::AudioLanguage> {
    media::audio::AudioLanguage::parse(params.get("preferred_audio_language")?)
}

fn history_error_response(error: HlsHistoryError) -> Response {
    let status = match error {
        HlsHistoryError::Gone => StatusCode::GONE,
        HlsHistoryError::NotReady => StatusCode::SERVICE_UNAVAILABLE,
        HlsHistoryError::Disabled => StatusCode::CONFLICT,
        HlsHistoryError::Unavailable => return StatusCode::NOT_FOUND.into_response(),
        HlsHistoryError::InvalidTarget => StatusCode::BAD_REQUEST,
    };
    (status, error.to_string()).into_response()
}

/// Acquire a lease's source, unless the lease is stopped or expires first. `None` means the
/// lease ended: dropping this waiter releases a pending open no other viewer is waiting on.
async fn open_for_lease(
    s: &AppState,
    network: &str,
    session_key: &str,
    expires_at: Instant,
    cancel: &mut tokio::sync::watch::Receiver<bool>,
) -> Option<Result<(Arc<StreamSession>, crate::session::Subscription), ProviderError>> {
    if *cancel.borrow_and_update() {
        return None;
    }
    tokio::select! {
        biased;
        _ = cancel.changed() => None,
        _ = tokio::time::sleep_until(tokio::time::Instant::from_std(expires_at)) => None,
        opened = s.manager.get_or_subscribe(network, session_key) => Some(opened),
    }
}

pub(super) async fn ace_playback(
    State(s): State<AppState>,
    client: ClientAddr,
    headers: HeaderMap,
    Path((id, token)): Path<(String, String)>,
) -> Response {
    let Some(network) = ace_network(&s) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let Some((session_key, expires_at, mut cancel)) = s.ace_sessions.playback(&id, &token) else {
        return StatusCode::NOT_FOUND.into_response();
    };

    let Some(opened) = open_for_lease(&s, &network, &session_key, expires_at, &mut cancel).await
    else {
        return StatusCode::NOT_FOUND.into_response();
    };
    match opened {
        Ok(session) => {
            // This response's own subscription now keeps the source; a stat-poll warm hold
            // has done its job.
            s.ace_sessions.release_warm(&id, &token);
            client.record(&session.1);
            ace_stream_session_response(
                session,
                expires_at,
                cancel,
                None,
                s.manager.hls_startup_timeout(),
                s.ace_sessions.ts_audio_language(&token),
                None,
            )
            .await
        }

        Err(error) => {
            // Provider messages may embed identifiers or credentials. Log only the typed
            // category, and keep both logs and response bodies independent of that text.
            let typed = StartError::from_provider(&error);
            let json = accepts_json(&headers);
            let (status, category, reason) = match error {
                ProviderError::CapacityExhausted if json => (
                    StatusCode::SERVICE_UNAVAILABLE,
                    "CapacityExhausted",
                    "session capacity reached",
                ),
                ProviderError::CapacityExhausted => return super::streams::capacity_error(),
                ProviderError::DirectHls(origin) => {
                    // Opt-in HLS-as-TS keeps the lease: its stat reports the origin as
                    // playable, and its stop command or expiry ends this body. A lease already
                    // served as TS stays TS after `stream.origin_hls.as_ts` is turned off, so
                    // reopening it never revokes it and cuts the viewer already playing.
                    let service = s.hls_as_ts.as_ref().filter(|service| {
                        service.accepting() || s.ace_sessions.serves_origin_ts(&id, &token)
                    });
                    if let Some(service) = service {
                        let Some(downloaded) = s.ace_sessions.serve_origin(&id, &token) else {
                            return StatusCode::NOT_FOUND.into_response();
                        };
                        return origin_ts_direct(
                            service,
                            &origin.manifest_url,
                            Some((cancel, expires_at, downloaded)),
                        )
                        .await;
                    }
                    // Late resolution found an origin: this lease never owned a local source.
                    if !s.ace_sessions.revoke(&id, &token) {
                        return StatusCode::NOT_FOUND.into_response();
                    }
                    return resolved_origin_redirect(&s, &origin.manifest_url, "/").await;
                }
                ProviderError::NotFound => (StatusCode::NOT_FOUND, "NotFound", ""),
                ProviderError::ProtectedContent => (
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "ProtectedContent",
                    "encrypted content is not supported",
                ),
                ProviderError::InvalidProtection => (
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "InvalidProtection",
                    "invalid content protection metadata",
                ),
                ProviderError::Backend(_) => {
                    (StatusCode::BAD_GATEWAY, "Backend", "stream start failed")
                }
                // VOD-only today; the compatibility API serves no VOD.
                ProviderError::NoSpace(_) => {
                    (StatusCode::BAD_GATEWAY, "NoSpace", "stream start failed")
                }
                ProviderError::NoPeers(_) => {
                    (StatusCode::BAD_GATEWAY, "NoPeers", "stream start failed")
                }
                ProviderError::Network(_) => {
                    (StatusCode::BAD_GATEWAY, "Network", "stream start failed")
                }
                ProviderError::ResolverBusy(_) => (
                    StatusCode::BAD_GATEWAY,
                    "ResolverBusy",
                    "stream start failed",
                ),
                ProviderError::UnresolvableNetwork(_) => (
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "UnresolvableNetwork",
                    "stream metadata unavailable",
                ),
                ProviderError::Unresolvable(_) => (
                    StatusCode::UNPROCESSABLE_ENTITY,
                    "Unresolvable",
                    "stream metadata unavailable",
                ),
            };
            crate::alog!(
                "[ace-compat] playback start failed: error={category} status={}",
                status.as_u16()
            );
            if json {
                return compat_start_error_json(status, category, &typed);
            }
            if status == StatusCode::NOT_FOUND {
                status.into_response()
            } else {
                (status, reason).into_response()
            }
        }
    }
}

/// Whether the client asked for a JSON error body (`Accept: application/json` with a non-zero
/// quality). Media clients send `*/*` or nothing and keep the plain-text bodies.
fn accepts_json(headers: &HeaderMap) -> bool {
    headers
        .get_all(header::ACCEPT)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .any(|media| {
            let mut parts = media.split(';');
            let is_json = parts
                .next()
                .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("application/json"));
            is_json
                && !parts.any(|param| {
                    let mut kv = param.splitn(2, '=');
                    let key = kv.next().unwrap_or("").trim();
                    let value = kv.next().unwrap_or("").trim();
                    key.eq_ignore_ascii_case("q") && value.parse::<f32>().is_ok_and(|q| q <= 0.0)
                })
        })
}

/// A compat start failure as `{"error": {"code", "message", "category"}}`: the native stable
/// `code` (see [`StartError`]) plus the compat `category` that is otherwise only logged.
fn compat_start_error_json(status: StatusCode, category: &str, error: &StartError) -> Response {
    let mut body = error.to_json();
    body["category"] = json!(category);
    let body = Json(json!({ "error": body }));
    if status == StatusCode::SERVICE_UNAVAILABLE {
        (status, [(header::RETRY_AFTER, "1")], body).into_response()
    } else {
        (status, body).into_response()
    }
}

pub(super) fn live_position_json(
    position: Option<&crate::provider::LivePositionStats>,
) -> serde_json::Value {
    match position {
        Some(pos) => json!({
            "pos": pos.pos, "last": pos.last,
            "live_first": pos.live_first, "live_last": pos.live_last,
            "buffer_pieces": pos.buffer_pieces,
            "first_ts": null, "last_ts": null, "is_live": 1,
        }),
        None => serde_json::Value::Null,
    }
}

/// JSON getstream for a TS lease: its playback, stat and command URLs.
pub(super) fn ts_lease_json(
    public_id: &str,
    playback_url: &str,
    stat_url: &str,
    command_url: &str,
    token: &str,
    metadata: &StreamMetadata,
) -> serde_json::Value {
    json!({
        "response": {
            "infohash": public_id,
            "playback_url": playback_url,
            "stat_url": stat_url,
            "command_url": command_url,
            "playback_session_id": token,
            "client_session_id": -1,
            "is_live": 1,
            "is_encrypted": 0,
            "metadata": stream_metadata_json(metadata)
        },
        "error": null
    })
}

/// The stat envelope of a lease with no local swarm session: one still starting, or an
/// HLS origin that is redirected to or served as TS.
pub(super) fn sourceless_stat(
    status: &str,
    downloaded: u64,
    public_id: &str,
    token: &str,
    metadata: &StreamMetadata,
) -> serde_json::Value {
    json!({
        "response": {
            "status": status,
            "speed_down": 0, "speed_up": 0, "livepos": null,
            "peers": 0,
            "downloaded": downloaded,
            "uploaded": 0,
            "infohash": public_id,
            "is_live": 1,
            "is_encrypted": 0,
            "playback_session_id": token,
            "client_session_id": -1,
            "metadata": stream_metadata_json(metadata)
        },
        "error": null
    })
}

pub(super) async fn ace_stat(
    State(s): State<AppState>,
    Path((id, token)): Path<(String, String)>,
) -> Json<serde_json::Value> {
    let Some(network) = ace_network(&s) else {
        return Json(json!({ "response": null, "error": "no ace network registered" }));
    };
    let Some((session_key, warm)) = s.ace_sessions.poll_for_stat(&id, &token) else {
        return Json(json!({ "response": null, "error": "invalid or expired playback session" }));
    };
    let mut downloaded = 0;
    let (status, failed) = match warm {
        WarmPoll::Begin {
            epoch,
            expires_at,
            cancel,
            idle,
        } => {
            spawn_warm_start(
                &s,
                network.clone(),
                (&id, &token, epoch),
                &session_key,
                expires_at,
                cancel,
                idle,
            );
            ("prebuf", None)
        }
        WarmPoll::Starting => ("prebuf", None),
        // The source is an HLS origin: playback_url redirects to it (or HLS-as-TS serves
        // it), so a client can open it.
        WarmPoll::Origin { downloaded: sent } => {
            downloaded = sent;
            ("dl", None)
        }
        WarmPoll::Failed(error) => ("idle", Some(error)),
        WarmPoll::Settled => ("idle", None),
    };
    let public_id = ace_public_id(&id);
    let Some(session) = s.manager.get(&network, &session_key).await else {
        if let Some(error) = failed {
            return Json(json!({ "response": null, "error": error.message }));
        }
        return Json(sourceless_stat(
            status,
            downloaded,
            public_id,
            &token,
            &StreamMetadata::default(),
        ));
    };

    let stats = session.stats().await;
    let timeshift = timeshift_status(&s, &id, &token).await;
    Json(json!({
        "response": {
            "status": "dl",
            "speed_down": stats.download_rate as f64 / 1024.0,
            "speed_up": stats.upload_rate as f64 / 1024.0,
            "livepos": live_position_json(stats.livepos.as_ref()),
            "peers": stats.peers,
            "downloaded": stats.downloaded,
            "uploaded": stats.uploaded,
            "infohash": public_id,
            "is_live": 1,
            "is_encrypted": 0,
            "playback_session_id": token,
            "client_session_id": -1,
            "metadata": stream_metadata_json(session.metadata()),
            "timeshift": timeshift
        },
        "error": null
    }))
}

/// Run a lease's warm start (see `WarmPoll::Begin`) off the stat request. Stop, expiry,
/// eviction and the poll idle bound cancel it, dropping a pending open that no other viewer
/// is waiting on.
fn spawn_warm_start(
    s: &AppState,
    network: String,
    (id, token, epoch): (&str, &str, u64),
    session_key: &str,
    expires_at: Instant,
    mut cancel: tokio::sync::watch::Receiver<bool>,
    mut idle: tokio::sync::watch::Receiver<()>,
) {
    let manager = s.manager.clone();
    let sessions = s.ace_sessions.clone();
    let (id, token, session_key) = (id.to_owned(), token.to_owned(), session_key.to_owned());
    tokio::spawn(async move {
        if *cancel.borrow_and_update() {
            return;
        }
        let started = tokio::select! {
            biased;
            _ = cancel.changed() => return,
            // Nothing is ever sent: this completes only when the idle bound drops the sender.
            _ = idle.changed() => return,
            _ = tokio::time::sleep_until(tokio::time::Instant::from_std(expires_at)) => return,
            // Reuse the viewer acquisition (also used by cast warm-up) rather than a
            // separate support-pin instantiation. The subscription fences idle retirement
            // until it becomes a pin, so the hold never counts as a viewer.
            started = manager.get_or_subscribe(&network, &session_key) => started,
        };
        let started = match started {
            Ok((session, subscription)) => Ok(manager
                .subscription_to_support(&session, subscription)
                .await),
            Err(error) => Err(error),
        };
        if let Err(error) = &started {
            // Provider messages may embed identifiers; log only the stable code.
            crate::alog!(
                "[ace-compat] stat warm start failed: error={}",
                crate::start_status::StartError::from_provider(error)
                    .code
                    .as_str()
            );
        }
        sessions.settle_warm(&id, &token, epoch, started);
    });
}

pub(super) async fn ace_command(
    State(s): State<AppState>,
    headers: HeaderMap,
    Path((id, token)): Path<(String, String)>,
    Query(pairs): Query<Vec<(String, String)>>,
) -> Response {
    // A map extractor silently keeps one value for a duplicated key. A command must not run
    // a different seek or stop after a proxy or client reorders ambiguous input.
    let mut params = HashMap::with_capacity(pairs.len());
    let body = if pairs
        .into_iter()
        .any(|(key, value)| params.insert(key, value).is_some())
    {
        json!({ "response": null, "error": "duplicate command parameter" })
    } else {
        ace_command_json(&s, &headers, &id, &token, &params).await
    };
    ([(header::CACHE_CONTROL, "no-store")], Json(body)).into_response()
}

fn command_error(error: &str) -> serde_json::Value {
    json!({ "response": null, "error": error })
}

async fn ace_command_json(
    s: &AppState,
    headers: &HeaderMap,
    id: &str,
    token: &str,
    params: &HashMap<String, String>,
) -> serde_json::Value {
    const EXPIRED: &str = "invalid or expired playback session";
    if s.ace_sessions.validate(id, token).is_none() {
        return command_error(EXPIRED);
    }
    let method = params.get("method").map(String::as_str).unwrap_or("");
    match method {
        "stop" => {
            if !s.ace_sessions.revoke(id, token) {
                return command_error(EXPIRED);
            }
            return json!({ "response": "ok", "error": null });
        }
        "timeshift_status" => {
            return json!({ "response": timeshift_status(s, id, token).await, "error": null });
        }
        "timeshift_seek" | "timeshift_live" => {}
        _ => return command_error("unknown or missing method"),
    }
    let Some((view, _)) = s.ace_sessions.hls_view(id, token) else {
        return command_error("timeshift requires an HLS playback session");
    };
    if let Some(expected) = params.get("generation") {
        if parse_unsigned(expected) != Some(view.generation) {
            return command_error("playback generation changed");
        }
    }
    let Some(network) = ace_network(s) else {
        return command_error("no ace network registered");
    };
    let Some(session_key) = s.ace_sessions.validate(id, token) else {
        return command_error(EXPIRED);
    };
    let Some(pkg) = lease_hls(s, &network, &session_key, token).await else {
        return command_error("playback source expired");
    };
    // Preparation never changes the current view; only a successful commit does. A seek is
    // a finite replay of already-completed retained segments, not a peer-network archive.
    let history = if method == "timeshift_seek" {
        let prepared = match (params.get("back"), params.get("position_ms")) {
            (Some(back), None) => {
                let Some(back) = back
                    .parse::<f64>()
                    .ok()
                    .filter(|back| back.is_finite() && *back > 0.0 && *back <= 31_536_000.0)
                else {
                    return command_error("back must be finite positive seconds");
                };
                pkg.prepare_history(Duration::from_secs_f64(back))
            }
            (None, Some(position)) => {
                let Some(position) = parse_unsigned(position) else {
                    return command_error(
                        "position_ms must be unsigned integer media milliseconds",
                    );
                };
                pkg.prepare_history_at(position)
            }
            _ => return command_error("specify exactly one of back or position_ms"),
        };
        match prepared {
            Ok(history) => Some(history),
            Err(error) => return command_error(&error.to_string()),
        }
    } else {
        if params.contains_key("back") || params.contains_key("position_ms") {
            return command_error("seek targets require timeshift_seek");
        }
        if pkg.playlist_snapshot("", false).is_err() {
            return command_error("live playback is not ready");
        }
        None
    };
    let Some(view) = s
        .ace_sessions
        .replace_hls_view(id, token, view.generation, &pkg, history)
    else {
        return command_error("playback generation changed or expired");
    };
    let playback_url = format!(
        "{}/ace/t/{id}/{token}/{}.m3u8",
        request_base(headers),
        view.generation
    );
    json!({
        "response": {
            "playback_url": playback_url,
            "reload_required": true,
            "view": timeshift_view_json(&view),
            "history": pkg.history_status(),
        },
        "error": null
    })
}

/// Strict unsigned decimal: no sign, whitespace, fraction or exponent.
fn parse_unsigned(value: &str) -> Option<u64> {
    (!value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()))
        .then(|| value.parse().ok())
        .flatten()
}

fn timeshift_view_json(view: &AceHlsView) -> serde_json::Value {
    json!({
        "generation": view.generation,
        "mode": if view.history.is_some() { "replay" } else { "live" },
        "snapshot": view.history,
    })
}

async fn timeshift_status(s: &AppState, id: &str, token: &str) -> serde_json::Value {
    if s.ace_sessions.hls_view(id, token).is_none() {
        return json!({ "supported": false, "reason": "requires_hls_session" });
    }
    let Some(network) = ace_network(s) else {
        return json!({ "supported": false, "reason": "no_ace_network" });
    };
    let Some(key) = s.ace_sessions.validate(id, token) else {
        return json!({ "supported": false, "reason": "session_expired" });
    };
    let Some(pkg) = lease_hls(s, &network, &key, token).await else {
        return json!({ "supported": false, "reason": "source_expired" });
    };
    let Some((view, _)) = s.ace_sessions.hls_view(id, token) else {
        return json!({ "supported": false, "reason": "session_expired" });
    };
    json!({
        "supported": true,
        "kind": "finite_memory_replay",
        "persistent": false,
        "peer_archive": false,
        "utc_seek": false,
        "view": timeshift_view_json(&view),
        "history": pkg.history_status(),
    })
}

/// `GET /server/api` — the official-engine JSON control API (compatibility subset). Dispatches on
/// `?method=` and always answers HTTP 200 with a `{ "result", "error" }` envelope (note 10). Only
/// the methods in [`crate::server_api::Method`] are served; see `docs/protocol/compat-matrix.md`.
pub(super) async fn server_api(
    State(s): State<AppState>,
    Query(params): Query<Vec<(String, String)>>,
) -> Response {
    use crate::server_api as api;

    let params = match checked_source_query(params) {
        Ok(params) => params,
        Err(error) => return Json(api::err(error)).into_response(),
    };
    let method = params.get("method").map(String::as_str).unwrap_or("");
    let body = match api::parse_method(method) {
        api::Method::GetVersion => {
            // The sampled Compose healthcheck greps for the literal `"error": null`.
            // Pretty-print only this success envelope; its parsed fields stay identical.
            let body = serde_json::to_string_pretty(&api::ok(api::version_result()))
                .expect("version JSON is serializable");
            return ([(header::CONTENT_TYPE, "application/json")], body).into_response();
        }
        api::Method::GetStatus => {
            let mut result = api::status_result(s.manager.list().await.len());
            let (occupied, max) = s.manager.admission_status();
            result["occupied_sessions"] = json!(occupied);
            result["max_sessions"] = json!(max);
            result["peer_policy"] = crate::private_network::policy_status(&s.peer_policy);
            api::ok(result)
        }
        api::Method::GetNetworkConnectionStatus => api::ok(api::network_status_result(&s.networks)),
        // `get_content_id` only echoes an id the caller already gave; it can't derive one from a
        // bare infohash/url, so it never resolves.
        api::Method::GetContentId => match api::selector(&params) {
            api::Selector::ContentId(cid) => api::ok(api::content_id_result(&cid)),
            api::Selector::Missing => api::err("missing content_id"),
            _ => api::err("content_id unavailable for this selector"),
        },
        method @ (api::Method::AnalyzeContent | api::Method::GetMediaFiles) => {
            match resolve_server_api_selector(&s, api::selector(&params)).await {
                Ok(content) => match method {
                    api::Method::AnalyzeContent => {
                        if content.protection.is_none() {
                            api::err("descriptor metadata is unavailable")
                        } else {
                            api::ok(api::analyze_result(&content))
                        }
                    }
                    api::Method::GetMediaFiles => api::ok(api::media_files_result(&content)),
                    _ => unreachable!("outer match restricts these two variants"),
                },
                Err(e) => api::err(e),
            }
        }
        api::Method::Unknown(name) => api::err(format!("unknown method: {name}")),
    };
    Json(body).into_response()
}

/// Resolve a `/server/api` content [`crate::server_api::Selector`] to its infohash. Direct
/// infohashes and magnets resolve offline; `content_id`/`url` need a catalog/transport fetch,
/// which is gated by the same `resolve_content_ids_in_getstream` switch tests use to stay offline
/// (production enables it). A best-effort failure is reported in-band, never as an HTTP error.
pub(super) async fn resolve_server_api_selector(
    s: &AppState,
    sel: crate::server_api::Selector,
) -> Result<crate::server_api::ResolvedContent, String> {
    use crate::server_api::Selector;
    if s.peer_policy.is_private() {
        match &sel {
            Selector::ContentId(_) => return Err("catalog_disabled_in_private_mode".into()),
            Selector::Url(_) => return Err("remote_descriptor_disabled_in_private_mode".into()),
            _ => {}
        }
    }

    if let Some(resolved) = crate::server_api::resolve_offline(&sel) {
        return resolved;
    }
    match sel {
        Selector::ContentId(cid) => {
            if !s.resolve_content_ids_in_getstream {
                return Err("content-id catalog resolution is disabled".to_string());
            }
            let bytes = acestream_swarm::resolve::catalog_transport_bytes(&cid)
                .await
                .map_err(|e| crate::ace_provider::provider_error(e).to_string())?;
            inspect_server_api_descriptor(&bytes, Some(cid))
        }
        Selector::Url(url) => {
            if !s.resolve_content_ids_in_getstream {
                return Err("transport-url resolution is disabled".to_string());
            }
            let bytes = url_descriptor_bytes(&url)
                .await
                .map_err(|e| crate::ace_provider::provider_error(e).to_string())?;
            inspect_server_api_descriptor(&bytes, None)
        }

        Selector::Missing => Err("missing content_id/infohash/url/magnet".to_string()),
        Selector::Infohash(_) | Selector::Magnet(_) => {
            unreachable!("infohash/magnet selectors resolve offline")
        }
    }
}

/// Inspection alone carries no playback state or catalog authority.
pub(super) fn inspect_server_api_descriptor(
    bytes: &[u8],
    content_id: Option<String>,
) -> Result<crate::server_api::ResolvedContent, String> {
    let inspection = acestream_swarm::resolve::inspect_descriptor(bytes)
        .map_err(|e| crate::ace_provider::provider_error(e).to_string())?;
    Ok(crate::server_api::ResolvedContent {
        protection: Some(inspection.protection),
        infohash: infohash_hex(&inspection.infohash),
        content_id,
        is_live: inspection.is_live,
        total_length: inspection.total_length,
    })
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct AceStreamSelection {
    pub(super) public_id: String,
    pub(super) playback_id: String,
    pub(super) session_key: String,
    pub(super) content_id: Option<String>,
    pub(super) metadata: StreamMetadata,
    /// Set when early resolution classified the selector as an origin HLS source.
    pub(super) hls_origin: Option<HlsOrigin>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AceGetstreamMode {
    Direct,
    Json,
}

impl AceStreamSelection {
    pub(super) fn with_resolved_stream(
        mut self,
        infohash: String,
        metadata: StreamMetadata,
    ) -> Self {
        self.public_id = infohash.clone();
        self.playback_id = infohash;
        self.content_id = None;
        self.metadata = metadata;
        self
    }

    fn with_hls_origin(mut self, origin: HlsOrigin) -> Self {
        self.metadata = origin.metadata.clone();
        self.hls_origin = Some(origin);
        self
    }
}

pub(super) async fn resolve_ace_selection(
    s: &AppState,
    params: &HashMap<String, String>,
) -> Result<AceStreamSelection, String> {
    let mut selection = ace_selected_stream(params)?;
    if s.peer_policy.is_private()
        && crate::transport_url::decode_transport_url(&selection.playback_id).is_some()
    {
        return Err("remote_descriptor_disabled_in_private_mode".into());
    }
    let network = ace_network(s);
    if s.resolve_content_ids_in_getstream {
        if let Some(content_id) = selection.content_id.as_deref() {
            let preparation =
                if let Some(catalog) = network.as_deref().and_then(|n| s.manager.catalog(n)) {
                    match catalog.prepare_live_content_id(content_id).await {
                        Ok(preparation) => preparation,
                        Err(ProviderError::DirectHls(origin)) => {
                            return Ok(selection.with_hls_origin(*origin));
                        }
                        Err(error) => return Err(error.to_string()),
                    }
                } else {
                    ContentIdPreparation::Unsupported
                };
            match preparation {
                ContentIdPreparation::Catalog(info) => {
                    info.ensure_playable()
                        .map_err(|e| crate::ace_provider::provider_error(e).to_string())?;
                    selection =
                        selection.with_resolved_stream(infohash_hex(&info.infohash), info.metadata);
                }
                ContentIdPreparation::ProviderResolved => {}
                ContentIdPreparation::Unsupported => {
                    if s.peer_policy.is_private() {
                        return Err("catalog_disabled_in_private_mode".into());
                    }
                    match crate::ace_provider::CatalogDescriptor::fetch(content_id).await {
                        Ok(descriptor) => {
                            if let Some(catalog) =
                                network.as_deref().and_then(|n| s.manager.catalog(n))
                            {
                                catalog.remember_live_descriptor(&descriptor);
                            }
                            let info = descriptor.into_info();
                            selection = selection
                                .with_resolved_stream(infohash_hex(&info.infohash), info.metadata);
                        }
                        Err(acestream_swarm::resolve::ResolveError::HlsOrigin(origin)) => {
                            return Ok(selection.with_hls_origin(*origin));
                        }
                        Err(
                            e @ (acestream_swarm::resolve::ResolveError::ProtectedContent
                            | acestream_swarm::resolve::ResolveError::InvalidProtection
                            | acestream_swarm::resolve::ResolveError::Transport(_)),
                        ) => return Err(crate::ace_provider::provider_error(e).to_string()),
                        Err(e) => crate::alog!(
                            "[ace] content-id catalog resolution failed, falling back to cid: {e:?}"
                        ),
                    }
                }
            }
        }
    }
    if s.resolve_content_ids_in_getstream {
        if let Some(url) = crate::transport_url::decode_transport_url(&selection.playback_id) {
            let bytes = url_descriptor_bytes(&url)
                .await
                .map_err(|e| crate::ace_provider::provider_error(e).to_string())?;
            let info = match acestream_swarm::resolve::stream_info_from_transport(&bytes) {
                Ok(info) => info,
                Err(acestream_swarm::resolve::ResolveError::HlsOrigin(origin)) => {
                    return Ok(selection.with_hls_origin(*origin));
                }
                Err(e) => return Err(crate::ace_provider::provider_error(e).to_string()),
            };
            info.ensure_playable()
                .map_err(|e| crate::ace_provider::provider_error(e).to_string())?;
            if let Some(catalog) = network.as_deref().and_then(|n| s.manager.catalog(n)) {
                catalog
                    .remember_transport_url(&catalog.canonical_id(&selection.playback_id), &info);
            }
            selection.metadata = info.metadata;
        }
    }
    // The provider may reject a selector synchronously. Cold Ace infohashes proceed to
    // asynchronous authenticated catalog resolution when the playback URL is opened.
    if let Some(network) = network.as_deref() {
        if let Err(
            e @ (ProviderError::ProtectedContent
            | ProviderError::InvalidProtection
            | ProviderError::Unresolvable(_)
            | ProviderError::UnresolvableNetwork(_)),
        ) = s.manager.check_openable(network, &selection.session_key)
        {
            return Err(e.to_string());
        }
    }
    Ok(selection)
}

/// HLS descriptors refer to an existing origin. Do not mint swarm/control leases or relabel
/// an HLS manifest as MPEG-TS. Without the managed relay the player follows the origin URL
/// and owns buffering; with it, the player gets a local lease plus an explicit stop URL.
async fn origin_hls_response(
    s: &AppState,
    headers: &HeaderMap,
    origin: &HlsOrigin,
    content_id: Option<&str>,
    json_mode: bool,
) -> Response {
    let managed = match s.origin_relay_for_new() {
        Some(relay) => match relay.start(&origin.manifest_url).await {
            Ok(playback) => Some(playback),
            Err(error) => return origin_hls_error(error),
        },
        None => None,
    };
    if !json_mode {
        return origin_hls_redirect(
            managed
                .as_ref()
                .map_or(&origin.manifest_url, |p| &p.playback_url),
        );
    }
    let mut response = json!({
        // Clients must not require local status/command URLs for this handoff.
        "playback_url": origin.manifest_url,
        "is_direct": true,
        "content_id": content_id,
        "transport": "hls",
        "metadata": stream_metadata_json(&origin.metadata),
    });
    if let Some(playback) = managed {
        let base = request_base(headers);
        response["playback_url"] = json!(format!("{base}{}", playback.playback_url));
        response["stop_url"] = json!(format!("{base}{}", playback.stop_url));
        response["command_url"] = json!(format!("{base}{}", playback.command_url));
        response["managed_origin"] = json!(true);
    }
    (
        [(header::CACHE_CONTROL, "no-store")],
        Json(json!({ "response": response, "error": null })),
    )
        .into_response()
}

/// Redirect a late-resolved origin: through a fresh relay lease when managed, else directly.
///
/// `engine_root` is how the requested route reaches the engine root: `"/"` keeps the
/// compatibility routes' root-absolute `Location`, while native routes pass a relative path
/// (`"../../"` from `/streams/{network}/{file}`) so the redirect survives a reverse-proxy
/// path prefix.
pub(super) async fn resolved_origin_redirect(
    s: &AppState,
    url: &str,
    engine_root: &str,
) -> Response {
    match s.origin_relay_for_new() {
        Some(relay) => match relay.start(url).await {
            Ok(playback) => origin_hls_redirect(&format!(
                "{engine_root}{}",
                playback.playback_url.trim_start_matches('/')
            )),
            Err(error) => origin_hls_error(error),
        },
        None => origin_hls_redirect(url),
    }
}

fn origin_hls_redirect(url: &str) -> Response {
    (
        StatusCode::FOUND,
        [
            (header::LOCATION, url.to_owned()),
            (header::CACHE_CONTROL, "no-store".to_owned()),
        ],
    )
        .into_response()
}

/// Reject ambiguous keys and unsupported file/stream selection before anything resolves
/// or starts, so a request never silently plays a different selection than it asked for.
fn checked_source_query(
    params: Vec<(String, String)>,
) -> Result<HashMap<String, String>, &'static str> {
    let mut unique = HashMap::with_capacity(params.len());
    for (key, value) in params {
        match unique.get(&key) {
            // The public Android SDK appends its source selector twice when it starts GET
            // playback. Only an identical decoded selector may repeat; options do not.
            Some(previous)
                if previous == &value
                    && matches!(
                        key.as_str(),
                        "content_id" | "infohash" | "url" | "magnet" | "transport_file_cache_key"
                    ) => {}
            Some(_) => return Err("duplicate query parameter"),
            None => {
                unique.insert(key, value);
            }
        }
    }
    validate_source_options(&unique)?;
    Ok(unique)
}

fn validate_source_options(params: &HashMap<String, String>) -> Result<(), &'static str> {
    crate::source_options::validate(params.iter().map(|(k, v)| (k.as_str(), v.as_str())), false)
}

pub(super) fn ace_selected_stream(
    params: &HashMap<String, String>,
) -> Result<AceStreamSelection, &'static str> {
    validate_source_options(params)?;
    // A `key:` name (#616) is accepted wherever a content id or infohash is.
    if let Some(id) = ["content_id", "infohash", "id"]
        .into_iter()
        .filter_map(|key| ace_nonempty_param(params, key))
        .find(|id| crate::key_names::is_key_id(id))
    {
        let route = crate::key_names::engine_id(id).map_err(|_| "invalid key name")?;
        // Another selector naming something else is ambiguous: never silently prefer one.
        let conflicting = ["content_id", "infohash", "id", "url", "magnet"]
            .into_iter()
            .filter_map(|key| ace_nonempty_param(params, key))
            .any(|other| crate::key_names::engine_id(other).as_deref() != Ok(route.as_str()));
        if conflicting {
            return Err("conflicting selectors: a key: name and another stream");
        }
        return Ok(AceStreamSelection {
            public_id: route.clone(),
            playback_id: route.clone(),
            session_key: route,
            content_id: None,
            metadata: StreamMetadata::default(),
            hls_origin: None,
        });
    }
    if let Some(content_id) = ace_nonempty_param(params, "content_id") {
        let content_id = normalize_hex40(content_id).ok_or("invalid content_id")?;
        return Ok(AceStreamSelection {
            public_id: content_id.clone(),
            playback_id: format!("cid:{content_id}"),
            session_key: format!("cid:{content_id}"),
            content_id: Some(content_id),
            metadata: StreamMetadata::default(),
            hls_origin: None,
        });
    }
    if let Some(infohash) = ace_nonempty_param(params, "infohash") {
        let infohash = normalize_hex40(infohash).ok_or("invalid infohash")?;
        return Ok(AceStreamSelection {
            public_id: infohash.clone(),
            playback_id: infohash.clone(),
            session_key: infohash,
            content_id: None,
            metadata: StreamMetadata::default(),
            hls_origin: None,
        });
    }
    // The legacy `id=` spelling denotes an AceStream content id, not a swarm infohash.
    if let Some(id) = ace_nonempty_param(params, "id") {
        if let Some(alias) = id.strip_prefix("local:") {
            if !crate::local_descriptors::alias_valid(alias) {
                return Err("invalid local descriptor alias");
            }
            return Ok(AceStreamSelection {
                public_id: id.to_owned(),
                playback_id: id.to_owned(),
                session_key: id.to_owned(),
                content_id: None,
                metadata: StreamMetadata::default(),
                hls_origin: None,
            });
        }
    }
    if let Some(content_id) = ace_nonempty_param(params, "id") {
        let content_id = normalize_hex40(content_id).ok_or("invalid id")?;
        return Ok(AceStreamSelection {
            public_id: content_id.clone(),
            playback_id: format!("cid:{content_id}"),
            session_key: format!("cid:{content_id}"),
            content_id: Some(content_id),
            metadata: StreamMetadata::default(),
            hls_origin: None,
        });
    }
    if let Some(url) = ace_nonempty_param(params, "url") {
        // The id is a reversible, path-safe encoding of the URL, so it is both the route-safe
        // playback_id and the session_key the provider decodes — no server-side alias table, so
        // playback survives a restart or a direct `/ace/r/{id}` hit.
        let token =
            crate::transport_url::encode_transport_url(url).map_err(|_| "invalid transport url")?;
        return Ok(AceStreamSelection {
            public_id: token.clone(),
            playback_id: token.clone(),
            session_key: token,
            content_id: None,
            metadata: StreamMetadata::default(),
            hls_origin: None,
        });
    }
    if let Some(magnet) = ace_nonempty_param(params, "magnet") {
        let hex = crate::magnet::parse_magnet_infohash(magnet).map_err(|_| "invalid magnet")?;
        return Ok(AceStreamSelection {
            public_id: hex.clone(),
            playback_id: hex.clone(),
            session_key: hex,
            content_id: None,
            metadata: StreamMetadata::default(),
            hls_origin: None,
        });
    }
    Err("missing content_id/infohash/id/url/magnet")
}

fn ace_nonempty_param<'a>(params: &'a HashMap<String, String>, key: &str) -> Option<&'a str> {
    params
        .get(key)
        .map(String::as_str)
        .filter(|id| !id.is_empty())
}

fn ace_public_id(id: &str) -> &str {
    id.strip_prefix("cid:").unwrap_or(id)
}

fn ace_network(s: &AppState) -> Option<String> {
    if s.networks.iter().any(|n| n == "ace") {
        Some("ace".to_string())
    } else {
        s.networks.first().cloned()
    }
}

pub(super) fn request_base(headers: &HeaderMap) -> String {
    let host = headers
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .filter(|h| !h.is_empty())
        .unwrap_or("127.0.0.1:6878");
    format!("http://{host}")
}
