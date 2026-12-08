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

/// A compat lease that a late-resolved origin is served on: its stop signal, expiry and
/// byte counter.
pub(super) type CompatLease = (
    tokio::sync::watch::Receiver<bool>,
    Instant,
    Arc<std::sync::atomic::AtomicU64>,
);

/// Stream an origin as one TS body through `service`, which the caller selected once for this
/// request ([`AppState::hls_as_ts_for_new`], or the lease's own admission), so turning
/// `stream.origin_hls.as_ts` off between that choice and this call never changes it.
pub(super) async fn origin_ts_direct(
    service: &Arc<crate::hls_as_ts::HlsAsTs>,
    url: &str,
    lease: Option<CompatLease>,
) -> Response {
    let opened = match lease {
        Some((cancel, expires_at, downloaded)) => {
            let deadline = tokio::time::Instant::from_std(expires_at);
            service
                .open(url, cancel, Some(deadline), Some(downloaded))
                .await
        }
        // A direct request has no lease: the client leaving is its only stop signal.
        None => {
            let cancel = tokio::sync::watch::channel(false).1;
            service.open(url, cancel, None, None).await
        }
    };
    match opened {
        Ok(stream) => ts_response(stream),
        Err(error) => origin_hls_error(error),
    }
}

/// JSON getstream for an origin: a `/ace/hlsts/{token}` lease with stat and command stubs.
pub(super) fn origin_ts_lease_json(
    s: &AppState,
    headers: &HeaderMap,
    origin: &HlsOrigin,
    public_id: &str,
    content_id: Option<&str>,
) -> Option<Response> {
    let service = s.hls_as_ts_for_new()?;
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
    let base = format!("{}/ace/hlsts/{token}", request_base(headers));
    let mut body = ts_lease_json(
        public_id,
        &base,
        &format!("{base}/stat"),
        &format!("{base}/cmd"),
        &token,
        &origin.metadata,
    );
    body["response"]["content_id"] = content_id.into();
    Some(([(header::CACHE_CONTROL, "no-store")], Json(body)).into_response())
}

/// `GET /ace/hlsts/{token}`: one viewer of a lease, as a continuous TS body.
pub(super) async fn hls_ts_playback(
    State(s): State<AppState>,
    Path(token): Path<String>,
) -> Response {
    let Some(service) = s.hls_as_ts_for(&token) else {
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
    let Some(service) = s.hls_as_ts_for(&token) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let body = match action.as_str() {
        "stat" => match service.status(&token) {
            Some(status) => sourceless_stat(
                "dl",
                status.downloaded,
                &status.info.public_id,
                &token,
                &status.info.metadata,
            ),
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
