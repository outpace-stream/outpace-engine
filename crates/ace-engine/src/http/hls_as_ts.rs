//! Compat HTTP adapter for opt-in HLS-as-TS output (`OUTPACE_HLS_AS_TS`).
use super::*;
use crate::hls_as_ts::{LeaseInfo, TsStream};
use ace_swarm::resolve::HlsOrigin;

const EXPIRED: &str = "invalid or expired playback session";

fn ts_response(stream: TsStream) -> Response {
    Response::builder()
        .header(header::CONTENT_TYPE, "video/mp2t")
        .header(header::CACHE_CONTROL, "no-store")
        .body(Body::from_stream(stream.into_stream()))
        .expect("constant TS response headers")
}

/// Stream an origin as one TS body when HLS-as-TS is enabled. `None` leaves the caller's
/// handoff or relay unchanged. `cancel` and `deadline` come from a compat lease, if any.
pub(super) async fn origin_ts_direct(
    s: &AppState,
    url: &str,
    cancel: Option<tokio::sync::watch::Receiver<bool>>,
    deadline: Option<Instant>,
) -> Option<Response> {
    let service = s.hls_as_ts.as_ref()?;
    // A direct request has no lease: the client leaving is its only stop signal.
    let cancel = cancel.unwrap_or_else(|| tokio::sync::watch::channel(false).1);
    let deadline = deadline.map(tokio::time::Instant::from_std);
    Some(match service.open(url, cancel, deadline).await {
        Ok(stream) => ts_response(stream),
        Err(error) => origin_hls_error(error),
    })
}

/// JSON getstream for an origin: a `/ace/hlsts/{token}` lease with stat and command stubs.
pub(super) fn origin_ts_lease_json(
    s: &AppState,
    headers: &HeaderMap,
    origin: &HlsOrigin,
    public_id: &str,
    content_id: Option<&str>,
) -> Option<Response> {
    let service = s.hls_as_ts.as_ref()?;
    let token = match service.mint(
        &origin.manifest_url,
        LeaseInfo {
            public_id: public_id.to_owned(),
            metadata: origin.metadata.clone(),
        },
    ) {
        Ok(token) => token,
        Err(error) => return Some(origin_hls_error(error)),
    };
    let base = request_base(headers);
    Some(
        (
            [(header::CACHE_CONTROL, "no-store")],
            Json(json!({
                "response": {
                    "infohash": public_id,
                    "content_id": content_id,
                    "playback_url": format!("{base}/ace/hlsts/{token}"),
                    "stat_url": format!("{base}/ace/hlsts/{token}/stat"),
                    "command_url": format!("{base}/ace/hlsts/{token}/cmd"),
                    "playback_session_id": token,
                    "client_session_id": -1,
                    "is_live": 1,
                    "is_encrypted": 0,
                    "metadata": stream_metadata_json(&origin.metadata)
                },
                "error": null
            })),
        )
            .into_response(),
    )
}

/// `GET /ace/hlsts/{token}`: one viewer of a lease, as a continuous TS body.
pub(super) async fn hls_ts_playback(
    State(s): State<AppState>,
    Path(token): Path<String>,
) -> Response {
    let Some(service) = s.hls_as_ts.as_ref() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    match service.open_lease(&token).await {
        Ok(stream) => ts_response(stream),
        Err(error) => origin_hls_error(error),
    }
}

/// `GET /ace/hlsts/{token}/stat` and `/cmd`: the same JSON envelope as swarm compat leases.
/// Stat reports `dl` while the lease is live, since its playback URL can be opened; only
/// `method=stop` is a supported command (an HTTP origin has no timeshift here).
pub(super) async fn hls_ts_control(
    State(s): State<AppState>,
    Path((token, action)): Path<(String, String)>,
    Query(pairs): Query<Vec<(String, String)>>,
) -> Response {
    let Some(service) = s.hls_as_ts.as_ref() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let body = match action.as_str() {
        "stat" => match service.status(&token) {
            Some(status) => json!({
                "response": {
                    "status": "dl",
                    "speed_down": 0, "speed_up": 0, "livepos": null,
                    "peers": 0,
                    "downloaded": status.downloaded,
                    "uploaded": 0,
                    "infohash": status.info.public_id,
                    "is_live": 1,
                    "is_encrypted": 0,
                    "playback_session_id": token,
                    "client_session_id": -1,
                    "metadata": stream_metadata_json(&status.info.metadata)
                },
                "error": null
            }),
            None => json!({ "response": null, "error": EXPIRED }),
        },
        "cmd" => {
            let mut params = HashMap::with_capacity(pairs.len());
            if pairs
                .into_iter()
                .any(|(key, value)| params.insert(key, value).is_some())
            {
                json!({ "response": null, "error": "duplicate command parameter" })
            } else if service.status(&token).is_none() {
                json!({ "response": null, "error": EXPIRED })
            } else {
                match params.get("method").map(String::as_str) {
                    Some("stop") if service.stop(&token) => {
                        json!({ "response": "ok", "error": null })
                    }
                    Some("stop") => json!({ "response": null, "error": EXPIRED }),
                    Some("timeshift_status" | "timeshift_seek" | "timeshift_live") => json!({
                        "response": null,
                        "error": "timeshift requires an HLS playback session"
                    }),
                    _ => json!({ "response": null, "error": "unknown or missing method" }),
                }
            }
        }
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    ([(header::CACHE_CONTROL, "no-store")], Json(body)).into_response()
}
