use super::*;

pub(super) async fn networks(State(s): State<AppState>) -> Json<serde_json::Value> {
    Json(json!({ "networks": s.networks }))
}

/// `GET /streams` — active sessions, their client counts and (capped) client lists.
pub(super) async fn list_streams(State(s): State<AppState>) -> Json<serde_json::Value> {
    let streams: Vec<_> = s
        .manager
        .list_clients()
        .await
        .into_iter()
        .map(|(network, id, clients, metadata)| {
            stream_list_entry(&network, &id, &clients, &metadata)
        })
        .collect();
    Json(json!({ "streams": streams }))
}

/// One `/streams` entry; the event feed's snapshot extends the same object.
pub(super) fn stream_list_entry(
    network: &str,
    id: &str,
    clients: &crate::session::ClientSnapshot,
    metadata: &StreamMetadata,
) -> serde_json::Value {
    json!({
        "network": network,
        "id": native_public_stream_id(network, id),
        "clients": clients.count,
        "client_list": client_list_json(clients),
        "metadata": stream_metadata_json(metadata),
    })
}

/// Normalize native Ace selectors once, before any session lookup. Provider-facing bare
/// hashes remain infohash keys so compat and CLI semantics do not change.
pub(super) fn native_stream_id<'a>(
    network: &str,
    id: &'a str,
) -> Result<Cow<'a, str>, &'static str> {
    if network != "ace" {
        return Ok(Cow::Borrowed(id));
    }
    // `key:<hex>/<label>` arrives with its `/` percent-encoded, or as `key:<hex>~<label>`.
    if crate::key_names::is_key_id(id) {
        return crate::key_names::engine_id(id).map(Cow::Owned);
    }
    if let Some(hex) = id.strip_prefix("ih:") {
        return normalize_hex40(hex)
            .map(Cow::Owned)
            .ok_or("ih: requires a 40-character hexadecimal infohash");
    }
    if let Some(hex) = id.strip_prefix("cid:") {
        return normalize_hex40(hex)
            .map(|hex| Cow::Owned(format!("cid:{hex}")))
            .ok_or("cid: requires a 40-character hexadecimal content id");
    }
    Ok(match normalize_hex40(id) {
        Some(hex) => Cow::Owned(format!("cid:{hex}")),
        None => Cow::Borrowed(id),
    })
}

pub(super) use crate::hex_id::native_public_stream_id;

/// `DELETE /streams/{network}/{id}` — force-stop a running session (admin). 204 if it was
/// running, 404 if absent, or 500 when owned cleanup cannot be confirmed. The `{id}` may carry a `.ts`/`.m3u8` suffix (mirroring the GET
/// URL); it's stripped so either form stops the same session.
pub(super) async fn delete_stream(
    State(s): State<AppState>,
    Path((network, file)): Path<(String, String)>,
) -> Response {
    let id = file
        .strip_suffix(".ts")
        .or_else(|| file.strip_suffix(".m3u8"))
        .unwrap_or(&file);
    let id = match native_stream_id(&network, id) {
        Ok(id) => id,
        Err(reason) => return (StatusCode::BAD_REQUEST, reason).into_response(),
    };
    match s.manager.stop_checked(&network, &id).await {
        Ok(true) => StatusCode::NO_CONTENT.into_response(),
        Ok(false) => StatusCode::NOT_FOUND.into_response(),
        Err(_) => (StatusCode::INTERNAL_SERVER_ERROR, "stream cleanup failed").into_response(),
    }
}

/// How long `POST /streams/{network}/{id}` waits for its start to settle before it answers
/// `202`. Fast refusals (capacity, protection, an unknown stream) settle well within it and get
/// their typed error; a start still resolving or connecting answers `202` with its phase.
const START_RESPONSE_WAIT: Duration = Duration::from_millis(500);

/// `POST /streams/{network}/{id}`: start (or keep warm) a stream with no viewer attached
/// (issue #703). Takes the same `{id}` selectors as `GET`, including a `.ts`/`.m3u8` suffix.
/// Answers with the status-route body: `200` when the session is running, `202` while it is
/// still starting, or the typed start failure of a `GET` (`503` capacity with Retry-After,
/// `422`, `404`). A source that turns out to be an HLS origin answers `409 origin_hls`: unlike
/// `GET` it is not redirected and no managed relay lease is opened. The stream stops [`WARM_HOLD`](crate::manager::WARM_HOLD) after it started,
/// or after the latest `POST`, unless a viewer has joined by then. A cross-site browser
/// request (an `Origin` other than the `Host`) gets `403 cross_origin`.
pub(super) async fn start_stream(
    State(s): State<AppState>,
    headers: HeaderMap,
    Path((network, file)): Path<(String, String)>,
) -> Response {
    // POST needs no CORS preflight, so refuse a web page starting streams on this engine.
    if super::cross_site(&headers) {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error": {
                "code": "cross_origin",
                "message": "cross-site requests may not start streams",
            }})),
        )
            .into_response();
    }
    let raw_id = file
        .strip_suffix(".ts")
        .or_else(|| file.strip_suffix(".m3u8"))
        .unwrap_or(&file);
    let id = match native_stream_id(&network, raw_id) {
        Ok(id) => id,
        Err(reason) => return (StatusCode::BAD_REQUEST, reason).into_response(),
    };
    if let crate::manager::WarmStart::Started(outcome) = s.manager.start_warm(&network, &id) {
        let settled = tokio::time::timeout(START_RESPONSE_WAIT, outcome).await;
        if let Ok(Ok(Err(error))) = settled {
            if matches!(error, ProviderError::DirectHls(_)) {
                // GET hands this off with a redirect, possibly through a relay lease; a POST
                // starts nothing of the kind.
                return (
                    StatusCode::CONFLICT,
                    Json(json!({"error": {
                        "code": "origin_hls",
                        "message": "this stream is served by an HLS origin; play it with GET",
                    }})),
                )
                    .into_response();
            }
            return stream_start_error(&s, error).await;
        }
    }
    let running = s.manager.get(&network, &id).await.is_some();
    let mut response = stream_status(State(s), Path((network.clone(), raw_id.to_owned()))).await;
    if response.status() == StatusCode::NOT_FOUND {
        // The start has not recorded its attempt yet.
        response = Json(json!({
            "network": network,
            "id": native_public_stream_id(&network, &id),
            "phase": StartPhase::Resolving.as_str(),
            "error": null,
            "reason": null,
            "idle_ms": null,
            "stalled": false,
            "clients": 0,
            "client_list": [],
            "peers": 0,
            "network_path": net::proxy::path(),
        }))
        .into_response();
    }
    if response.status() == StatusCode::OK && !running {
        *response.status_mut() = StatusCode::ACCEPTED;
    }
    response
}

/// `GET /streams/{network}/{id}/status` — `phase`, output liveness (`idle_ms`, `stalled`) and
/// stats for a running session, or the recorded attempt when no session answers yet or any
/// more: `resolving`/`connecting`, `failed` with a typed `error`, or `ended` with a `reason`.
/// 404 when neither exists.
pub(super) async fn stream_status(
    State(s): State<AppState>,
    Path((network, id)): Path<(String, String)>,
) -> Response {
    let id = match native_stream_id(&network, &id) {
        Ok(id) => id,
        Err(reason) => return (StatusCode::BAD_REQUEST, reason).into_response(),
    };
    match status_body(&s.manager, &network, &id).await {
        Some(body) => Json(body).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

/// The `/status` body of `(network, id)` (a native id), or `None` for a `404`. The event feed
/// sends the same object for each stream a subscriber asked for.
pub(super) async fn status_body(
    manager: &StreamManager,
    network: &str,
    id: &str,
) -> Option<serde_json::Value> {
    // Read the attempt record before the session map: a successful start inserts its session
    // before it removes its record, so this order never misses both mid-handoff.
    let attempt = manager.start_status(network, id);
    let session = manager.get(network, id).await;
    status_of(manager, network, id, attempt, session).await
}

/// [`status_body`] from an attempt record and a session already looked up, in that order.
pub(super) async fn status_of(
    manager: &StreamManager,
    network: &str,
    id: &str,
    attempt: Option<crate::start_status::AttemptStatus>,
    session: Option<Arc<crate::session::StreamSession>>,
) -> Option<serde_json::Value> {
    match session {
        Some(session) => {
            let stats = session.stats().await;
            let (phase, error) = session_phase(&session, &stats);
            let idle = session.output_idle();
            let clients = session.client_snapshot();
            let mut outputs = clients.outputs;
            let hls = manager.hls_window_status(network, id).await;
            if hls.is_some_and(|(in_use, _)| in_use) {
                outputs.insert(crate::session::Output::Hls);
            }
            Some(json!({
                "network": network,
                "id": native_public_stream_id(network, id),
                "phase": phase.as_str(),
                "error": error.as_ref().map(StartError::to_json),
                "reason": (phase == StartPhase::Ended).then_some(EndReason::SourceEnded.as_str()),
                "idle_ms": idle.map(|idle| u64::try_from(idle.as_millis()).unwrap_or(u64::MAX)),
                "stalled": output_stalled(phase, idle),
                "clients": clients.count,
                "client_list": client_list_json(&clients),
                "occupied_sessions": manager.admission_status().0,
                "max_sessions": manager.admission_status().1,
                "peers": stats.peers,
                "network_path": net::proxy::path(),
                "bitrate": stats.bitrate,
                "download_bps": stats.download_rate.saturating_mul(8),
                "upload_bps": stats.upload_rate.saturating_mul(8),
                "outputs": outputs_json(outputs),
                "livepos": native_live_position_json(stats.livepos.as_ref()),
                "lag": live_lag_json(stats.livepos.as_ref(), stats.recent_piece_duration),
                "cushion": {
                    "startup": stats.startup_prebuffer,
                    "reassembler": stats.livepos.as_ref().map(|position| json!({
                        "buffer_pieces": position.buffer_pieces,
                        "buffer_pieces_ms": position.buffer_pieces_ms,
                        "buffer_complete": position.buffer_complete,
                    })),
                    "hls": hls.map(|(_, retained_ms)| json!({ "retained_ms": retained_ms })),
                    "ts_ring": session.ring_stats(),
                },
                "recovery": stats.recovery,
                "normalization": normalization_status_json(session.playback_state()),
                "buffer_ms": stats.buffer_ms,
                "uploaded": stats.uploaded,
                "peers_served": stats.peers_served,
                "metadata": stream_metadata_json(session.metadata()),
                "resolution": session.resolution().map(|resolution| json!({
                    "source": resolution.source,
                    "namespace": resolution.namespace,
                    "saved_age_s": resolution.saved_age_secs,
                })),
            }))
        }
        // Retirement records a session's end under the map lock, so a missed session whose
        // record was not there before the lookup has one now.
        None => attempt
            .or_else(|| manager.start_status(network, id))
            .map(|attempt| {
                json!({
                "network": network,
                "id": native_public_stream_id(network, id),
                "phase": attempt.phase().as_str(),
                "error": attempt.error().map(StartError::to_json),
                "reason": attempt.end_reason().map(EndReason::as_str),
                "idle_ms": null,
                "stalled": false,
                "clients": 0,
                "client_list": [],
                "peers": 0,
                "network_path": net::proxy::path(),
                "download_bps": 0,
                "upload_bps": 0,
                "outputs": [],
                "cushion": null,
                })
            }),
    }
}

/// The outputs in use, in a fixed order.
pub(super) fn outputs_json(outputs: crate::session::Outputs) -> serde_json::Value {
    outputs.iter().map(crate::session::Output::as_str).collect()
}

/// `GET /streams/{network}/{id}/peers`: one row per connected upstream peer of a running
/// session (#700). A separate route, so `/status` pollers never pay for the per-peer copy.
/// A start that has no session yet (or any more) reports no peers; 404 when neither exists.
pub(super) async fn stream_peers(
    State(s): State<AppState>,
    Path((network, id)): Path<(String, String)>,
) -> Response {
    let id = match native_stream_id(&network, &id) {
        Ok(id) => id,
        Err(reason) => return (StatusCode::BAD_REQUEST, reason).into_response(),
    };
    // Same lookup order as the status route.
    let attempt = s.manager.start_status(&network, &id);
    let peers: Vec<_> = match s.manager.get(&network, &id).await {
        Some(session) => session.peers().iter().map(peer_json).collect(),
        None if attempt
            .or_else(|| s.manager.start_status(&network, &id))
            .is_some() =>
        {
            Vec::new()
        }
        None => return StatusCode::NOT_FOUND.into_response(),
    };
    Json(json!({
        "network": network,
        "id": native_public_stream_id(&network, &id),
        "peers": peers,
    }))
    .into_response()
}

/// `GET /streams/{network}/{id}/log`: the stream's bounded event log (#706), oldest first,
/// with `?since=<seq>` for the entries after one already read. A running session serves its
/// log; a stopped one serves the log it left for as long as that log is retained, whether or
/// not `/status` still reports its end; a start with no session yet serves an empty log. 404
/// when there is neither a log, a session nor a start.
pub(super) async fn stream_log(
    State(s): State<AppState>,
    Path((network, id)): Path<(String, String)>,
    axum::extract::Query(query): axum::extract::Query<std::collections::HashMap<String, String>>,
) -> Response {
    let id = match native_stream_id(&network, &id) {
        Ok(id) => id,
        Err(reason) => return (StatusCode::BAD_REQUEST, reason).into_response(),
    };
    let since = match query.get("since").map(|since| since.parse::<u64>()) {
        None => 0,
        Some(Ok(since)) => since,
        Some(Err(_)) => {
            return (
                StatusCode::BAD_REQUEST,
                "since takes a log seq (an integer)",
            )
                .into_response()
        }
    };
    // A retained log is served on its own: the start record behind `/status` can be evicted
    // before the log's retention ends. Otherwise the same lookup order as the status and
    // peers routes.
    let log = s.manager.stream_log(&network, &id, since);
    if log.is_none() {
        let attempt = s.manager.start_status(&network, &id);
        let known = s.manager.get(&network, &id).await.is_some()
            || attempt
                .or_else(|| s.manager.start_status(&network, &id))
                .is_some();
        if !known {
            return StatusCode::NOT_FOUND.into_response();
        }
    }
    Json(json!({
        "network": network,
        "id": native_public_stream_id(&network, &id),
        "capacity": crate::stream_log::LOG_CAPACITY,
        "running": log.as_ref().is_some_and(|log| log.running),
        "last_seq": log.as_ref().map_or(0, |log| log.last_seq),
        "truncated": log.as_ref().is_some_and(|log| log.truncated),
        "entries": log.as_ref().map_or_else(Vec::new, |log| log.entries_json()),
    }))
    .into_response()
}

/// A piece-window snapshot younger than this is served without asking the pool again.
const PIECE_WINDOW_FRESH: Duration = Duration::from_millis(250);
/// How long a request waits for the pool actor to build a new snapshot.
const PIECE_WINDOW_WAIT: Duration = Duration::from_millis(250);

/// `GET /streams/{network}/{id}/pieces`: the bounded live piece window near the edge (#705).
/// The pool actor builds it only on demand; `window` is `null` while the session starts, for
/// sources without one, and until the pool has built a first snapshot. 404 when neither a
/// session nor a start exists.
pub(super) async fn stream_pieces(
    State(s): State<AppState>,
    Path((network, id)): Path<(String, String)>,
) -> Response {
    let id = match native_stream_id(&network, &id) {
        Ok(id) => id,
        Err(reason) => return (StatusCode::BAD_REQUEST, reason).into_response(),
    };
    // Same lookup order as the status and peers routes.
    let attempt = s.manager.start_status(&network, &id);
    let cell = match s.manager.get(&network, &id).await {
        Some(session) => session.piece_window(),
        None if attempt
            .or_else(|| s.manager.start_status(&network, &id))
            .is_some() =>
        {
            None
        }
        None => return StatusCode::NOT_FOUND.into_response(),
    };
    let window = match cell {
        Some(cell) => cell.read(PIECE_WINDOW_FRESH, PIECE_WINDOW_WAIT).await,
        None => None,
    };
    Json(json!({
        "network": network,
        "id": native_public_stream_id(&network, &id),
        "window": window.map(|(age, window)| piece_window_json(&window, age)),
    }))
    .into_response()
}

fn piece_window_json(
    window: &acestream_swarm::live_session::PieceWindow,
    age: Duration,
) -> serde_json::Value {
    let counts = &window.counts;
    json!({
        "from": window.from,
        "to": window.to,
        "pos": window.pos,
        "delivered": window.delivered,
        "head": window.head,
        "last": window.last,
        "live_first": window.live_first,
        "live_last": window.live_last,
        "truncated": window.truncated,
        "states": window.states,
        "counts": {
            "played": counts.played,
            "have": counts.have,
            "requested": counts.requested,
            "evicted": counts.evicted,
            "missing": counts.missing,
        },
        "in_flight": window.in_flight,
        "age_ms": u64::try_from(age.as_millis()).unwrap_or(u64::MAX),
    })
}

pub(super) fn peer_json(row: &crate::provider::PeerStatsRow) -> serde_json::Value {
    use acestream_swarm::live_session::{PeerDirection, PeerSource};
    let peer = &row.peer;
    json!({
        "address": peer.addr.map(|addr| addr.to_string()),
        "direction": match peer.direction {
            PeerDirection::Outbound => "out",
            PeerDirection::Inbound => "in",
        },
        "source": peer.source.map(|source| match source {
            PeerSource::Discovery => "discovery",
            PeerSource::Pex => "pex",
            PeerSource::SourceAnnounce => "source_announce",
            PeerSource::WarmCache => "warm_cache",
            PeerSource::Incoming => "incoming",
        }),
        "client": {
            // Peer-supplied integers can exceed what a JavaScript number holds exactly.
            "version": peer.client.version.map(|v| v.to_string()),
            "platform": peer.client.platform.map(|v| v.to_string()),
        },
        "distance_from_source": peer.distance_from_source,
        "seeder": peer.distance_from_source == Some(0),
        "am_choking": peer.am_choking,
        "am_interested": true,
        "peer_choking": peer.peer_choking,
        "peer_interested": peer.peer_interested,
        "window": peer.window.map(|(min_piece, max_piece)| json!({
            "min_piece": min_piece,
            "max_piece": max_piece,
        })),
        "has_percent": row.has_percent.map(|share| (share * 10.0).round() / 10.0),
        "download_rate": row.download_rate,
        "upload_rate": row.upload_rate,
        "downloaded": peer.downloaded,
        "uploaded": peer.uploaded,
        "connected_ms": u64::try_from(peer.connected_for.as_millis()).unwrap_or(u64::MAX),
        "delivery_ms": peer.delivery_ms,
        "unanswered_timeouts": peer.unanswered_timeouts,
    })
}

pub(super) use crate::stream_log::output_stalled;

/// Phase of a running session (see [`crate::stream_log::session_phase`]).
pub(super) fn session_phase(
    session: &StreamSession,
    stats: &crate::provider::SourceStats,
) -> (StartPhase, Option<StartError>) {
    crate::stream_log::session_phase(session, stats.peers)
}

/// `GET /streams/{network}/{id}/seg/{n}.ts` — a retained HLS segment.
pub(super) async fn stream_segment(
    State(s): State<AppState>,
    Path((network, id, seg)): Path<(String, String, String)>,
) -> Response {
    let Some(seq) = seg.strip_suffix(".ts").and_then(|n| n.parse::<u64>().ok()) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let id = match native_stream_id(&network, &id) {
        Ok(id) => id,
        Err(reason) => return (StatusCode::BAD_REQUEST, reason).into_response(),
    };
    // Segment probes must NOT start a stream: only serve from an already-running packager
    // (started when the playlist was fetched). Unknown streams 404 without any provider work.
    let Some(pkg) = s.manager.get_hls(&network, &id).await else {
        return StatusCode::NOT_FOUND.into_response();
    };
    match pkg.segment(seq) {
        Some(bytes) => ([(header::CONTENT_TYPE, "video/mp2t")], bytes).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

/// Response for a failed stream start on the native routes: a JSON
/// `{"error": {"code", "message"}}` body with a stable code (see [`StartError`]). Status codes
/// are unchanged: `Unresolvable` (a bare infohash without a verified descriptor, #164) and
/// protection policy failures are `422`; capacity is `503` with Retry-After; an origin HLS
/// source is a `302` handoff (to the origin, or to a managed relay lease) without a swarm
/// session; other failures are `404`.
async fn stream_start_error(s: &AppState, e: ProviderError) -> Response {
    let status = match &e {
        ProviderError::DirectHls(origin) => {
            // Native start routes are `/streams/{network}/{file}`: `../../` is the engine
            // root relative to that path, so a managed lease redirect stays prefix-safe.
            return super::compat::resolved_origin_redirect(s, &origin.manifest_url, "../../")
                .await;
        }
        ProviderError::CapacityExhausted => StatusCode::SERVICE_UNAVAILABLE,
        ProviderError::ProtectedContent
        | ProviderError::InvalidProtection
        | ProviderError::Unresolvable(_)
        | ProviderError::UnresolvableNetwork(_) => StatusCode::UNPROCESSABLE_ENTITY,
        _ => StatusCode::NOT_FOUND,
    };
    let error = StartError::from_provider(&e);
    // Provider diagnostics may embed identifiers or URLs: log only the typed code.
    crate::alog!(
        "[streams] start failed: code={} status={}",
        error.code.as_str(),
        status.as_u16()
    );
    start_error_response(status, &error)
}

/// A typed start failure as `application/json`; `503` responses also carry Retry-After.
pub(super) fn start_error_response(status: StatusCode, error: &StartError) -> Response {
    let body = Json(json!({ "error": error.to_json() }));
    if status == StatusCode::SERVICE_UNAVAILABLE {
        (status, [(header::RETRY_AFTER, "1")], body).into_response()
    } else {
        (status, body).into_response()
    }
}

/// `GET /streams/{network}/{id}` or `{id}.ts` (continuous MPEG-TS), or `.m3u8` (live HLS
/// playlist).
pub(super) async fn stream_file(
    State(s): State<AppState>,
    client: ClientAddr,
    Path((network, file)): Path<(String, String)>,
) -> Response {
    let timeout = s.manager.hls_startup_timeout();
    stream_file_with_hls_timeout(State(s), client, Path((network, file)), timeout).await
}

pub(super) async fn stream_file_with_hls_timeout(
    State(s): State<AppState>,
    client: ClientAddr,
    Path((network, file)): Path<(String, String)>,
    timeout: Duration,
) -> Response {
    if let Some(id) = file.strip_suffix(".m3u8") {
        let id = match native_stream_id(&network, id) {
            Ok(id) => id,
            Err(reason) => return (StatusCode::BAD_REQUEST, reason).into_response(),
        };
        return match s.manager.get_or_start_hls(&network, &id).await {
            Ok(pkg) => {
                let prefix =
                    crate::hls::native_live_segment_prefix(&native_public_stream_id(&network, &id));
                let playlist = await_hls_playlist(&pkg, timeout, &prefix, true).await;
                if !s
                    .manager
                    .get_hls(&network, &id)
                    .await
                    .is_some_and(|current| Arc::ptr_eq(&current, &pkg))
                {
                    return StatusCode::NOT_FOUND.into_response();
                }
                let playlist = match playlist {
                    Ok(playlist) => playlist,
                    Err(response) => return *response,
                };
                // Deliberately no `icy-*` header here: on an HLS manifest it makes VLC's HTTP
                // access promote the URL to the `icyx://` (Icecast) scheme and treat the body as
                // a raw audio stream, so the HLS demux never loads and playback busy-loops the
                // playlist without fetching segments. The title reaches clients via the MPEG-TS
                // SDT `service_name` embedded in the segments themselves.
                (
                    [(header::CONTENT_TYPE, "application/vnd.apple.mpegurl")],
                    playlist,
                )
                    .into_response()
            }
            Err(e) => stream_start_error(&s, e).await,
        };
    }
    let id = if let Some(id) = file.strip_suffix(".ts") {
        if id.is_empty() {
            return StatusCode::NOT_FOUND.into_response();
        }
        id
    } else if file.contains('.') {
        return StatusCode::NOT_FOUND.into_response();
    } else {
        &file
    };
    let id = match native_stream_id(&network, id) {
        Ok(id) => id,
        Err(reason) => return (StatusCode::BAD_REQUEST, reason).into_response(),
    };
    let session = match s.manager.get_or_subscribe(&network, &id).await {
        Ok(sess) => sess,
        Err(e) => return stream_start_error(&s, e).await,
    };
    client.record(&session.1);
    stream_session_response(session, s.manager.hls_startup_timeout()).await
}

fn normalization_status_json(
    state: Option<crate::audio_normalize::PlaybackStateHandle>,
) -> serde_json::Value {
    use crate::audio_normalize::PlaybackPhase;
    let Some(handle) = state else {
        return serde_json::Value::Null;
    };
    let snapshot = handle.snapshot();
    let (state, failure) = match snapshot.phase {
        PlaybackPhase::Classifying => ("classifying", None),
        PlaybackPhase::Starting => ("starting", None),
        PlaybackPhase::Ready => ("ready", None),
        PlaybackPhase::Recovering => ("recovering", None),
        PlaybackPhase::Failed(reason) => ("failed", Some(reason.code())),
        PlaybackPhase::Stopped => ("stopped", None),
    };
    json!({"generation":snapshot.generation,"state":state,"failure":failure})
}

/// Status and typed error for an audio normalization failure before the first byte. Conversion
/// admission is `503` (code `capacity`); everything else keeps its status with code `internal`,
/// matching how the status route reports the same failure.
fn normalization_failure(
    error: crate::audio_normalize::PlaybackWaitError,
) -> (StatusCode, StartError) {
    use crate::audio_normalize::{Failure, PlaybackWaitError};
    let internal = |message: &str| StartError {
        code: crate::start_status::StartErrorCode::Internal,
        message: message.to_owned(),
    };
    match error {
        PlaybackWaitError::Failed(reason) => {
            let status = match reason {
                Failure::Admission => StatusCode::SERVICE_UNAVAILABLE,
                Failure::Unsupported => StatusCode::UNPROCESSABLE_ENTITY,
                Failure::Deadline | Failure::OutputStall => StatusCode::GATEWAY_TIMEOUT,
                _ => StatusCode::BAD_GATEWAY,
            };
            (status, StartError::from_normalization(reason))
        }
        PlaybackWaitError::Deadline => (
            StatusCode::GATEWAY_TIMEOUT,
            internal("audio normalization startup timed out"),
        ),
        PlaybackWaitError::Cancelled => (StatusCode::GONE, internal("stream stopped")),
        PlaybackWaitError::Stopped | PlaybackWaitError::Closed => (
            StatusCode::BAD_GATEWAY,
            internal("audio normalization stopped before readiness"),
        ),
    }
}

/// Native routes: a normalization start failure as typed JSON (see [`start_error_response`]).
fn normalization_error(error: crate::audio_normalize::PlaybackWaitError) -> Response {
    let (status, error) = normalization_failure(error);
    start_error_response(status, &error)
}

/// Compatibility routes keep their plain-text body; `503` still carries Retry-After.
fn ace_normalization_error(error: crate::audio_normalize::PlaybackWaitError) -> Response {
    let (status, error) = normalization_failure(error);
    if status == StatusCode::SERVICE_UNAVAILABLE {
        (status, [(header::RETRY_AFTER, "1")], error.message).into_response()
    } else {
        (status, error.message).into_response()
    }
}

enum MediaEvent {
    Event(StreamEvent),
    Lagged,
}

// Source failures must wake an idle body independently of pump cleanup. Raw
// sources have no watch channel and retain their existing media-only wait.
async fn next_media_event(
    sub: &mut crate::session::Subscription,
    state: &mut Option<crate::audio_normalize::PlaybackStateHandle>,
) -> Result<Option<MediaEvent>, crate::audio_normalize::Failure> {
    use crate::audio_normalize::{Failure, PlaybackPhase};
    loop {
        if let Some(state) = state.as_ref() {
            if let PlaybackPhase::Failed(reason) = state.snapshot().phase {
                return Err(reason);
            }
            if state.is_closed() && state.snapshot().phase != PlaybackPhase::Stopped {
                return Err(Failure::Pump);
            }
        }
        let event = tokio::select! {
            biased;
            _ = async {
                match state.as_mut() {
                    Some(state) if !state.is_closed() => { let _ = state.changed().await; },
                    _ => std::future::pending().await,
                }
            } => continue,
            event = sub.rx.recv() => event,
        };
        // Failure wins over queued old media and over a simultaneous EOF.
        if let Some(state) = state.as_ref() {
            if let PlaybackPhase::Failed(reason) = state.snapshot().phase {
                return Err(reason);
            }
        }
        if let (Ok(StreamEvent::NormalizedData { generation, .. }), Some(state)) =
            (&event, state.as_ref())
        {
            if *generation != state.snapshot().generation {
                continue;
            }
        }
        return match event {
            Ok(event) => Ok(Some(MediaEvent::Event(event))),
            Err(RecvError::Lagged(_)) => Ok(Some(MediaEvent::Lagged)),
            Err(RecvError::Closed) => Ok(None),
        };
    }
}
fn normalization_body_error(reason: crate::audio_normalize::Failure) -> std::io::Error {
    std::io::Error::other(format!("audio normalization failed: {}", reason.code()))
}

/// Converter readiness can precede playback by the collection interval. Wait for
/// both under the original request deadline and recheck failure after the gate opens.
async fn wait_normalized_media(
    state: &crate::audio_normalize::PlaybackStateHandle,
    sub: &crate::session::Subscription,
    deadline: tokio::time::Instant,
    cancel: &mut tokio::sync::watch::Receiver<bool>,
) -> Result<(), crate::audio_normalize::PlaybackWaitError> {
    use crate::audio_normalize::{PlaybackPhase, PlaybackWaitError};
    let mut changes = state.clone();
    loop {
        match changes.snapshot().phase {
            PlaybackPhase::Failed(reason) => return Err(PlaybackWaitError::Failed(reason)),
            PlaybackPhase::Stopped => return Err(PlaybackWaitError::Stopped),
            _ => {}
        }
        tokio::select! {
            biased;
            _=cancel.wait_for(|v|*v)=>return Err(PlaybackWaitError::Cancelled),
            _=tokio::time::sleep_until(deadline)=>return Err(PlaybackWaitError::Deadline),
            _=sub.rx.wait_release()=>break,
            result=changes.changed()=>if result.is_err(){break;},
        }
    }
    state.wait_ready(deadline, cancel).await.map(|_| ())
}

pub(super) async fn stream_session_response(
    (session, sub): (Arc<StreamSession>, crate::session::Subscription),
    startup_timeout: std::time::Duration,
) -> Response {
    let state = session.playback_state();
    if let Some(state) = &state {
        let mut cancel = session.cancellation_receiver();
        if let Err(reason) = wait_normalized_media(
            state,
            &sub,
            tokio::time::Instant::now() + startup_timeout,
            &mut cancel,
        )
        .await
        {
            return normalization_error(reason);
        }
    }
    let mut gate = media::mpegts::KeyframeGate::with_service_name(session.metadata().title.clone());
    if state.is_some() {
        gate.preserve_transport_identity();
    }
    let stream = futures::stream::unfold(
        (sub, gate, state, false),
        |(mut sub, mut gate, mut state, ended)| async move {
            if ended {
                return None;
            }
            loop {
                match next_media_event(&mut sub, &mut state).await {
                    Ok(Some(MediaEvent::Event(
                        StreamEvent::Data(chunk) | StreamEvent::NormalizedData { bytes: chunk, .. },
                    ))) => {
                        let out = gate.push(&chunk);
                        if out.is_empty() {
                            continue;
                        }
                        return Some((Ok(Bytes::from(out)), (sub, gate, state, false)));
                    }
                    Ok(Some(MediaEvent::Event(StreamEvent::Discontinuity))) => {
                        gate.rearm_for_discontinuity();
                    }
                    Ok(Some(MediaEvent::Lagged)) => reset_stream_keyframe_gate(&mut gate),
                    Ok(None) => return None,
                    Err(reason) => {
                        return Some((
                            Err(normalization_body_error(reason)),
                            (sub, gate, state, true),
                        ))
                    }
                }
            }
        },
    );
    Response::builder()
        .header(header::CONTENT_TYPE, "video/mp2t")
        .body(Body::from_stream(stream))
        .unwrap()
}

pub(super) async fn ace_stream_session_response(
    (session, sub): (Arc<StreamSession>, crate::session::Subscription),
    expires_at: Instant,
    mut cancel: tokio::sync::watch::Receiver<bool>,
    direct_lease: Option<AceDirectLeaseGuard>,
    startup_timeout: std::time::Duration,
    audio_language: Option<media::audio::AudioLanguage>,
    first_media_timeout: Option<Duration>,
) -> Response {
    let state = session.playback_state();
    let first_media = first_media_timeout
        .filter(|_| state.is_none())
        .map(|timeout| (timeout, cancel.clone()));
    if let Some(state) = &state {
        let deadline = (tokio::time::Instant::now() + startup_timeout)
            .min(tokio::time::Instant::from_std(expires_at));
        if let Err(reason) = wait_normalized_media(state, &sub, deadline, &mut cancel).await {
            return ace_normalization_error(reason);
        }
    }
    let mut gate = media::mpegts::KeyframeGate::with_service_name(session.metadata().title.clone());
    if state.is_some() {
        gate.preserve_transport_identity();
    } else if let Some(language) = audio_language {
        // Shared live normalization already chose this source's audio; otherwise reorder only
        // this viewer's PMT so the requested track is the first audio entry.
        gate.prefer_audio_language(language);
    }
    let stream = futures::stream::unfold(
        (sub, gate, cancel, expires_at, direct_lease, state, false),
        |(mut sub, mut gate, mut cancel, expires_at, direct_lease, mut state, ended)| async move {
            if ended {
                return None;
            }
            loop {
                tokio::select! { biased;
                    _ = tokio::time::sleep_until(tokio::time::Instant::from_std(expires_at)) => return None,
                    changed = cancel.changed() => { if changed.is_err() || *cancel.borrow() { return None; } },
                    event = next_media_event(&mut sub,&mut state) => match event {
                        Ok(Some(MediaEvent::Event(StreamEvent::Data(chunk) | StreamEvent::NormalizedData { bytes: chunk, .. }))) => {
                            let out = gate.push(&chunk);
                            if out.is_empty() { continue; }
                            return Some((Ok(Bytes::from(out)),(sub,gate,cancel,expires_at,direct_lease,state,false)));
                        }
                        Ok(Some(MediaEvent::Event(StreamEvent::Discontinuity))) => gate.rearm_for_discontinuity(),
                        Ok(Some(MediaEvent::Lagged)) => reset_stream_keyframe_gate(&mut gate),
                        Ok(None) => return None,
                        Err(reason) => return Some((Err(normalization_body_error(reason)),(sub,gate,cancel,expires_at,direct_lease,state,true))),
                    }
                }
            }
        },
    );
    let body = if let Some((timeout, mut lease_stop)) = first_media {
        use futures::StreamExt;

        let started = tokio::time::Instant::now();
        let mut session_stop = session.cancellation_receiver();
        let mut stream = Box::pin(stream);
        let first = tokio::select! {
            biased;
            _ = session_stop.wait_for(|stopped| *stopped) => return StatusCode::GONE.into_response(),
            _ = lease_stop.wait_for(|stopped| *stopped) => return StatusCode::GONE.into_response(),
            _ = tokio::time::sleep_until(tokio::time::Instant::from_std(expires_at)) => {
                return StatusCode::GONE.into_response();
            }
            _ = tokio::time::sleep_until(started + timeout) => None,
            chunk = stream.next() => chunk,
        };
        let Some(first) = first else {
            crate::alog!(
                "[streams] direct TS ended before first output after {}ms",
                started.elapsed().as_millis()
            );
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                [(header::RETRY_AFTER, "1")],
                "live TS unavailable before first media",
            )
                .into_response();
        };
        crate::alog!(
            "[streams] direct TS first output after {}ms",
            started.elapsed().as_millis()
        );
        Body::from_stream(futures::stream::once(futures::future::ready(first)).chain(stream))
    } else {
        Body::from_stream(stream)
    };
    Response::builder()
        .header(header::CONTENT_TYPE, "video/mp2t")
        .body(body)
        .unwrap()
}

pub(super) fn reset_stream_keyframe_gate(gate: &mut media::mpegts::KeyframeGate) {
    gate.reset_for_discontinuity();
}

pub(super) fn capacity_error() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        [(header::RETRY_AFTER, "1")],
        "session capacity reached",
    )
        .into_response()
}

fn native_live_position_json(
    position: Option<&crate::provider::LivePositionStats>,
) -> serde_json::Value {
    let mut value = live_position_json(position);
    if let (Some(position), Some(object)) = (position, value.as_object_mut()) {
        object.insert("buffer_complete".into(), json!(position.buffer_complete));
        object.insert("head".into(), json!(position.head));
    }
    value
}

/// How far our cursor trails the live edge, from the position the pool already publishes:
/// `head` is the trusted (corroborated) live head, `request_head` the highest piece any
/// request may target, `cursor` the next piece not yet taken for output. Lags count pieces
/// past the cursor, so 0 means only the head piece is outstanding. When the ready
/// queue drains, a recent measurement from the same continuity epoch can still scale the lag.
/// Null when the source publishes no live position or the pool has not placed its cursor.
fn live_lag_json(
    position: Option<&crate::provider::LivePositionStats>,
    recent: Option<crate::provider::PieceDuration>,
) -> serde_json::Value {
    use crate::provider::PieceDuration;

    let Some((position, cursor, head)) = position.and_then(|p| Some((p, p.pos?, p.head?))) else {
        return serde_json::Value::Null;
    };
    let head_pieces = head.saturating_sub(cursor);
    let timing = if position.buffer_pieces == 0 {
        recent
    } else {
        position.buffer_complete.then_some(PieceDuration {
            duration_ms: position.buffer_pieces_ms,
            pieces: position.buffer_pieces,
        })
    };
    let head_ms = timing
        .filter(|timing| timing.duration_ms > 0 && timing.pieces > 0)
        .map(|timing| {
            u64::try_from(
                u128::from(head_pieces) * u128::from(timing.duration_ms)
                    / u128::from(timing.pieces),
            )
            .unwrap_or(u64::MAX)
        });
    json!({
        "head": head,
        "request_head": position.last,
        "cursor": cursor,
        "head_pieces": head_pieces,
        "request_pieces": position.last.map(|last| last.saturating_sub(cursor)),
        "head_ms": head_ms,
    })
}

#[cfg(test)]
mod liveness_tests {
    use super::*;
    use crate::start_status::OUTPUT_STALL_AFTER;

    #[test]
    fn only_a_playing_session_quiet_for_the_threshold_is_stalled() {
        let quiet = Some(OUTPUT_STALL_AFTER);
        assert!(output_stalled(StartPhase::Playing, quiet));
        assert!(!output_stalled(
            StartPhase::Playing,
            Some(OUTPUT_STALL_AFTER - Duration::from_millis(1))
        ));
        assert!(!output_stalled(StartPhase::Playing, None));
        for phase in [
            StartPhase::Buffering,
            StartPhase::Connecting,
            StartPhase::Ended,
            StartPhase::Failed,
        ] {
            assert!(!output_stalled(phase, quiet), "{phase:?}");
        }
    }
}

#[cfg(test)]
mod buffer_contract_tests {
    use super::*;
    #[test]
    fn native_completion_is_absent_from_compatibility() {
        let p = crate::provider::LivePositionStats {
            pos: Some(1),
            delivered: None,
            last: Some(2),
            head: Some(2),
            live_first: None,
            live_last: None,
            buffer_pieces: 0,
            buffer_pieces_ms: 0,
            buffer_complete: false,
        };
        assert_eq!(
            native_live_position_json(Some(&p))["buffer_complete"],
            false
        );
        assert_eq!(native_live_position_json(Some(&p))["head"], 2);
        let compat = live_position_json(Some(&p));
        assert!(compat.get("buffer_complete").is_none());
        assert!(compat.get("head").is_none());
        assert!(native_live_position_json(None).is_null());
    }

    #[test]
    fn lag_reports_head_and_request_distance_from_the_cursor() {
        let p = crate::provider::LivePositionStats {
            pos: Some(100),
            last: Some(112),
            head: Some(106),
            buffer_pieces: 4,
            buffer_pieces_ms: 2_000,
            buffer_complete: true,
            ..Default::default()
        };
        assert_eq!(
            live_lag_json(Some(&p), None),
            json!({
                "head": 106,
                "request_head": 112,
                "cursor": 100,
                "head_pieces": 6,
                "request_pieces": 12,
                "head_ms": 3_000,
            })
        );
        // No duration until the ready buffer has been measured.
        let unmeasured = crate::provider::LivePositionStats {
            buffer_complete: false,
            ..p.clone()
        };
        assert!(live_lag_json(Some(&unmeasured), None)["head_ms"].is_null());
        let zero_ms = crate::provider::LivePositionStats {
            buffer_pieces_ms: 0,
            ..p.clone()
        };
        assert!(live_lag_json(Some(&zero_ms), None)["head_ms"].is_null());
        // A cursor past the head (the head piece already taken) reports no lag.
        let caught_up = crate::provider::LivePositionStats {
            pos: Some(107),
            last: Some(106),
            ..p.clone()
        };
        let lag = live_lag_json(Some(&caught_up), None);
        assert_eq!(
            (lag["head_pieces"].clone(), lag["request_pieces"].clone()),
            (json!(0), json!(0))
        );
    }

    #[test]
    fn lag_is_null_without_a_live_position_or_head() {
        assert!(live_lag_json(None, None).is_null());
        let no_head = crate::provider::LivePositionStats {
            pos: Some(3),
            last: Some(4),
            ..Default::default()
        };
        assert!(live_lag_json(Some(&no_head), None).is_null());
        let no_cursor = crate::provider::LivePositionStats {
            head: Some(4),
            ..Default::default()
        };
        assert!(live_lag_json(Some(&no_cursor), None).is_null());
    }
}

#[cfg(test)]
mod normalization_tests {
    use super::*;
    use crate::audio_normalize::{Failure, PlaybackPublisher, PlaybackStateHandle};
    use crate::provider::{SourceStats, TsSource};
    use async_trait::async_trait;
    use futures::StreamExt;
    use tokio::sync::{mpsc, watch};
    use tokio::time::{timeout, Duration};

    #[tokio::test]
    async fn retired_subscription_backlog_is_not_returned_after_recovery() {
        struct Generations(u64);
        #[async_trait]
        impl TsSource for Generations {
            async fn next(&mut self) -> Option<Bytes> {
                self.0 += 1;
                match self.0 {
                    1 => Some(Bytes::from_static(b"retired")),
                    2 => Some(Bytes::from_static(b"current")),
                    _ => None,
                }
            }
            fn chunk_generation(&self) -> Option<u64> {
                Some(self.0)
            }
            fn stats(&self) -> SourceStats {
                SourceStats::default()
            }
        }
        let session = StreamSession::start(Box::new(Generations(0)), 4);
        let mut sub = session.subscribe();
        let (publisher, handle) = PlaybackPublisher::new();
        publisher.begin_generation(1);
        publisher.mark_ready(1);
        tokio::task::yield_now().await;
        publisher.begin_generation(2);
        publisher.mark_ready(2);
        let result = next_media_event(&mut sub, &mut Some(handle)).await;
        session.stop().await;
        assert!(matches!(
            result,
            Ok(Some(MediaEvent::Event(StreamEvent::NormalizedData {
                generation: 2,
                ..
            })))
        ));
    }

    async fn body_bytes(response: Response) -> Bytes {
        axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn conversion_capacity_response_names_the_exhausted_resource() {
        let failure = || crate::audio_normalize::PlaybackWaitError::Failed(Failure::Admission);
        let response = normalization_error(failure());
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers()[header::RETRY_AFTER], "1");
        let value: serde_json::Value = serde_json::from_slice(&body_bytes(response).await).unwrap();
        assert_eq!(
            value,
            json!({"error":{"code":"capacity","message":"audio conversion capacity reached"}})
        );
        let response = ace_normalization_error(failure());
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers()[header::RETRY_AFTER], "1");
        assert_eq!(
            body_bytes(response).await.as_ref(),
            b"audio conversion capacity reached"
        );
    }

    /// Native normalization start failures are typed JSON with their status and Retry-After
    /// unchanged; the compatibility API keeps its plain-text bodies.
    #[tokio::test]
    async fn native_normalization_start_failures_are_typed_json_and_compat_stays_plain() {
        use crate::audio_normalize::PlaybackWaitError as W;
        let cases = [
            (
                W::Failed(Failure::Admission),
                StatusCode::SERVICE_UNAVAILABLE,
                "capacity",
                "audio conversion capacity reached",
            ),
            (
                W::Failed(Failure::Unsupported),
                StatusCode::UNPROCESSABLE_ENTITY,
                "internal",
                "audio normalization failed: unsupported",
            ),
            (
                W::Failed(Failure::OutputStall),
                StatusCode::GATEWAY_TIMEOUT,
                "internal",
                "audio normalization failed: output_stall",
            ),
            (
                W::Failed(Failure::ChildExit),
                StatusCode::BAD_GATEWAY,
                "internal",
                "audio normalization failed: child_exit",
            ),
            (
                W::Deadline,
                StatusCode::GATEWAY_TIMEOUT,
                "internal",
                "audio normalization startup timed out",
            ),
            (W::Cancelled, StatusCode::GONE, "internal", "stream stopped"),
            (
                W::Stopped,
                StatusCode::BAD_GATEWAY,
                "internal",
                "audio normalization stopped before readiness",
            ),
            (
                W::Closed,
                StatusCode::BAD_GATEWAY,
                "internal",
                "audio normalization stopped before readiness",
            ),
        ];
        for (failure, status, code, message) in cases {
            let retry = status == StatusCode::SERVICE_UNAVAILABLE;
            let native = normalization_error(failure);
            assert_eq!(native.status(), status, "{message}");
            assert_eq!(native.headers().contains_key(header::RETRY_AFTER), retry);
            assert_eq!(
                native.headers()[header::CONTENT_TYPE],
                "application/json",
                "{message}"
            );
            let value: serde_json::Value =
                serde_json::from_slice(&body_bytes(native).await).unwrap();
            assert_eq!(value, json!({"error":{"code":code,"message":message}}));

            let compat = ace_normalization_error(failure);
            assert_eq!(compat.status(), status, "{message}");
            assert_eq!(compat.headers().contains_key(header::RETRY_AFTER), retry);
            assert!(compat.headers()[header::CONTENT_TYPE]
                .to_str()
                .unwrap()
                .starts_with("text/plain"));
            assert_eq!(body_bytes(compat).await.as_ref(), message.as_bytes());
        }
    }

    struct Controlled {
        rx: mpsc::Receiver<Result<Bytes, Failure>>,
        publisher: PlaybackPublisher,
        handle: PlaybackStateHandle,
    }
    #[async_trait]
    impl TsSource for Controlled {
        async fn next(&mut self) -> Option<Bytes> {
            match self.rx.recv().await? {
                Ok(bytes) => {
                    self.publisher.mark_ready(1);
                    Some(bytes)
                }
                Err(reason) => {
                    self.publisher.fail(1, reason);
                    None
                }
            }
        }
        fn stats(&self) -> SourceStats {
            SourceStats::default()
        }
        fn playback_state(&self) -> Option<PlaybackStateHandle> {
            Some(self.handle.clone())
        }
    }
    fn controlled() -> (mpsc::Sender<Result<Bytes, Failure>>, Arc<StreamSession>) {
        let (publisher, handle) = PlaybackPublisher::new();
        publisher.begin_generation(1);
        let (tx, rx) = mpsc::channel(2);
        (
            tx,
            StreamSession::start(
                Box::new(Controlled {
                    rx,
                    publisher,
                    handle,
                }),
                4,
            ),
        )
    }
    async fn response(
        session: Arc<StreamSession>,
        compat: bool,
    ) -> (Response, Option<watch::Sender<bool>>) {
        let sub = session.subscribe();
        if compat {
            let (owner, cancel) = watch::channel(false);
            let response = ace_stream_session_response(
                (session, sub),
                Instant::now() + Duration::from_secs(30),
                cancel,
                None,
                Duration::from_secs(1),
                None,
                None,
            )
            .await;
            (response, Some(owner))
        } else {
            (
                stream_session_response((session, sub), Duration::from_secs(1)).await,
                None,
            )
        }
    }
    #[test]
    fn native_normalization_status_is_bounded_and_retains_the_terminal_code() {
        assert_eq!(normalization_status_json(None), serde_json::Value::Null);
        let (publisher, handle) = PlaybackPublisher::new();
        publisher.begin_generation(4);
        publisher.fail(4, Failure::ChildExit);
        assert_eq!(
            normalization_status_json(Some(handle)),
            json!({"generation":4,"state":"failed","failure":"child_exit"})
        );
    }

    #[tokio::test(start_paused = true)]
    async fn normalization_capacity_and_startup_deadline_release_their_readiness_subscription() {
        for compat in [false, true] {
            let (tx, session) = controlled();
            tx.send(Err(Failure::Admission)).await.unwrap();
            let (result, _lease) = response(session.clone(), compat).await;
            let subscribers = session.subscriber_count();
            session.stop().await;
            assert_eq!(result.status(), StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(result.headers()[header::RETRY_AFTER], "1");
            assert_eq!(subscribers, 0);

            let (_tx, session) = controlled();
            let start = tokio::time::Instant::now();
            let (result, _lease) = response(session.clone(), compat).await;
            let elapsed = start.elapsed();
            let subscribers = session.subscriber_count();
            session.stop().await;
            assert_eq!(result.status(), StatusCode::GATEWAY_TIMEOUT);
            assert_eq!(elapsed, Duration::from_secs(1));
            assert_eq!(subscribers, 0);
        }
    }

    #[tokio::test]
    async fn cancellation_wins_readiness_and_releases_native_or_compatibility_subscription() {
        for compat in [false, true] {
            let (_tx, session) = controlled();
            let sub = session.subscribe();
            let result = if compat {
                let (_owner, cancel) = watch::channel(true);
                ace_stream_session_response(
                    (session.clone(), sub),
                    Instant::now() + Duration::from_secs(30),
                    cancel,
                    None,
                    Duration::from_secs(1),
                    None,
                    None,
                )
                .await
            } else {
                session.cancel();
                stream_session_response((session.clone(), sub), Duration::from_secs(1)).await
            };
            let subscribers = session.subscriber_count();
            session.stop().await;
            assert_eq!(result.status(), StatusCode::GONE);
            assert_eq!(subscribers, 0);
        }
    }

    #[tokio::test]
    async fn normalization_refusal_before_headers_is_explicit_for_native_and_compat_ts() {
        for compat in [false, true] {
            let (tx, session) = controlled();
            tx.send(Err(Failure::Unsupported)).await.unwrap();
            let result = timeout(Duration::from_secs(2), response(session.clone(), compat)).await;
            session.stop().await;
            let (response, _lease) = result.unwrap();
            assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
            let bytes = body_bytes(response).await;
            if compat {
                assert_eq!(bytes.as_ref(), b"audio normalization failed: unsupported");
            } else {
                let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(value["error"]["code"], "internal");
                assert_eq!(
                    value["error"]["message"],
                    "audio normalization failed: unsupported"
                );
            }
        }
    }
    #[tokio::test]
    async fn normalization_failure_after_headers_yields_one_body_error_and_remains_observable() {
        for compat in [false, true] {
            let (tx, session) = controlled();
            tx.send(Ok(
                crate::hls_audio::process::test_fixtures::transport_prefix().into(),
            ))
            .await
            .unwrap();
            let (response, _lease) = response(session.clone(), compat).await;
            assert_eq!(response.status(), StatusCode::OK);
            let mut body = response.into_body().into_data_stream();
            let first = timeout(Duration::from_secs(1), body.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert!(!first.is_empty());
            tx.send(Err(Failure::ChildExit)).await.unwrap();
            let failure = timeout(Duration::from_secs(1), body.next()).await;
            let end = timeout(Duration::from_secs(1), body.next()).await;
            let retained = session.playback_state().unwrap().snapshot();
            session.stop().await;
            assert!(
                matches!(failure, Ok(Some(Err(_)))),
                "post-header failure must not be silent EOF"
            );
            assert!(
                matches!(end, Ok(None)),
                "body error is terminal, not a repeating error loop"
            );
            assert_eq!(
                retained.phase,
                crate::audio_normalize::PlaybackPhase::Failed(Failure::ChildExit)
            );
        }
    }

    #[tokio::test]
    async fn shared_live_normalization_ignores_a_ts_audio_language_preference() {
        let (tx, session) = controlled();
        tx.send(Ok(crate::test_media::stream(30).into()))
            .await
            .unwrap();
        let (_owner, cancel) = watch::channel(false);
        let response = ace_stream_session_response(
            (session.clone(), session.subscribe()),
            Instant::now() + Duration::from_secs(30),
            cancel,
            None,
            Duration::from_secs(1),
            media::audio::AudioLanguage::parse("rus"),
            None,
        )
        .await;
        let mut body = response.into_body().into_data_stream();
        let first = timeout(Duration::from_secs(1), body.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        session.stop().await;
        assert_eq!(
            crate::test_media::first_pmt_order(&first),
            Some(vec![0x100, 0x101, 0x102, 0x103]),
            "the normalized source's own track order is served unchanged"
        );
    }
}
