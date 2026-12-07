use super::*;

/// `GET /broadcast/{name}` — the minted broadcast's raw transport-file bytes (the
/// `.acelive`-equivalent), if it's been `PUT` first. Lets any real Acestream node
/// (`--stream-support-node --url http://.../broadcast/{name}`) or our own tooling fetch the
/// descriptor by name instead of needing the infohash out of band. 404 if unminted.
pub(super) async fn broadcast_transport(
    State(s): State<AppState>,
    Path(name): Path<String>,
) -> Response {
    let Some(bs) = &s.broadcasts else {
        return StatusCode::NOT_FOUND.into_response();
    };
    match bs.registry.get(&name).await {
        Some(bc) => (
            [(header::CONTENT_TYPE, "application/octet-stream")],
            (*bc.transport_bytes).clone(),
        )
            .into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

/// `GET /broadcasts`: every broadcast, ordered by name, with the identity fields
/// `PUT /broadcast/{name}` answers plus its state, active ingest kind and how long that producer
/// has been attached, pull source status
/// (as redacted as `GET /broadcast/{name}/source`: no URL), catalog registration, and its traffic:
/// served peers, bytes ingested and uploaded, and their rates.
pub(super) async fn broadcast_list(State(s): State<AppState>) -> Response {
    let Some(bs) = &s.broadcasts else {
        return broadcast_error_code(StatusCode::NOT_FOUND, "broadcasts_disabled");
    };
    let broadcasts: Vec<_> = bs
        .registry
        .list()
        .into_iter()
        .map(|b| {
            let keys = [b.infohash, b.content_id];
            let traffic = b.traffic.read(|| bs.seed_registry.uploaded_total(&keys));
            json!({
                "name": b.name,
                "content_id": infohash_hex(&b.content_id),
                "infohash": infohash_hex(&b.infohash),
                "catalog_content_id": b.catalog_content_id.map(|id| infohash_hex(&id)),
                "key_name": b.key_name,
                "state": if b.ingest.is_some() { "ingesting" } else { "idle" },
                "ingest": b.ingest.map(|kind| kind.code()),
                "ingesting_ms": b.ingest_since.map(|since| since.elapsed().as_millis() as u64),
                "source": b.source,
                "catalog": b.catalog.code(),
                "peers": bs.seed_registry.served_count(&keys),
                "ingested": traffic.ingested,
                "ingest_rate": traffic.ingest_rate,
                "uploaded": traffic.uploaded,
                "upload_rate": traffic.upload_rate,
            })
        })
        .collect();
    Json(json!({ "broadcasts": broadcasts })).into_response()
}

/// Fixed-code mutation failures; never return a storage path, key or error chain.
pub(super) fn broadcast_error(error: crate::broadcast::BroadcastError) -> Response {
    use crate::broadcast::BroadcastError;
    let status = match error {
        BroadcastError::InvalidName => StatusCode::BAD_REQUEST,
        BroadcastError::ProducerConflict
        | BroadcastError::KeyLabelInUse
        | BroadcastError::OptionsConflict
        | BroadcastError::SourceConflict
        | BroadcastError::Stopping => StatusCode::CONFLICT,
        BroadcastError::PersistenceFailed
        | BroadcastError::StateInvalid
        | BroadcastError::PieceIndexExhausted => StatusCode::INTERNAL_SERVER_ERROR,
        BroadcastError::ServiceStopping | BroadcastError::CleanupTimeout => {
            StatusCode::SERVICE_UNAVAILABLE
        }
    };
    broadcast_error_code(status, error.code())
}

/// The `{"error":{"code":..}}` envelope every broadcast JSON route answers with.
pub(super) fn broadcast_error_code(status: StatusCode, code: &str) -> Response {
    (status, Json(json!({"error":{"code":code}}))).into_response()
}

/// The guard every named broadcast JSON route shares, in this order: `400 invalid_name`,
/// then `404 broadcasts_disabled`. The transport route keeps its bare 404 instead.
pub(super) fn broadcast_guard<'a>(
    state: &'a AppState,
    name: &str,
) -> Result<&'a BroadcastState, Box<Response>> {
    use crate::broadcast::{valid_broadcast_name, BroadcastError};
    if !valid_broadcast_name(name) {
        return Err(Box::new(broadcast_error(BroadcastError::InvalidName)));
    }
    state.broadcasts.as_ref().ok_or_else(|| {
        Box::new(broadcast_error_code(
            StatusCode::NOT_FOUND,
            "broadcasts_disabled",
        ))
    })
}

/// Immediate successful admission; the entry owns the streaming body's task independently
/// of the request/response future. Only ordinary body termination flushes a finite tail.
pub(super) async fn broadcast_ingest(
    State(s): State<AppState>,
    Path(name): Path<String>,
    body: Body,
) -> Response {
    use crate::broadcast::{cancelled, ProducerKind};
    let bs = match broadcast_guard(&s, &name) {
        Ok(bs) => bs,
        Err(response) => return *response,
    };
    let (bc, session) = match bs.acquire_producer(&name, ProducerKind::RawPut).await {
        Ok(pair) => pair,
        Err(error) => return broadcast_error(error),
    };
    let infohash = infohash_hex(&bc.infohash);
    let content_id = infohash_hex(&bc.content_id);
    // Null until opt-in catalog registration has succeeded (it runs in the background).
    let catalog_content_id = bs
        .registry
        .catalog_content_id(&bc.content_id)
        .map(|id| infohash_hex(&id));
    let task_name = name.clone();
    let registered = bs
        .registry
        .spawn_ingress(&name, session, move |mut session| async move {
            let mut cancel = session.cancellation();
            let mut ingest = match session.open_ingest() {
                Ok(ingest) => ingest,
                Err(error) => {
                    crate::alog!("[broadcast] {task_name}: {}", error.code());
                    return;
                }
            };
            let mut stream = body.into_data_stream();
            loop {
                let chunk = tokio::select! {
                    biased;
                    () = cancelled(&mut cancel) => return,
                    chunk = stream.next() => chunk,
                };
                let Some(Ok(chunk)) = chunk else {
                    break;
                };
                let result = tokio::select! {
                    biased;
                    () = cancelled(&mut cancel) => return,
                    result = ingest.push_bytes(&chunk) => result,
                };
                if let Err(error) = result {
                    crate::alog!("[broadcast] {task_name}: {}", error.code());
                    return;
                }
            }
            let result = tokio::select! {
                biased;
                () = cancelled(&mut cancel) => return,
                result = ingest.finish() => result,
            };
            if let Err(error) = result {
                crate::alog!("[broadcast] {task_name}: {}", error.code());
            }
        });
    if let Err(error) = registered {
        return broadcast_error(error);
    }
    Json(json!({
        "name": name,
        "content_id": content_id,
        "infohash": infohash,
        "catalog_content_id": catalog_content_id,
        // Null unless the broadcast has a `key:` name (#616).
        "key_name": bs.registry.key_name(&name),
    }))
    .into_response()
}

/// `GET /broadcast/{name}/key-name` — the broadcast's `key:` name (#616) and how publishing
/// it to the DHT goes: the pointer's `seq`, when a put was last acknowledged and by how many
/// nodes, and the last error. `404 broadcast_not_found` for an unknown broadcast, and
/// `404 key_name_not_configured` when it has no key name.
pub(super) async fn broadcast_key_name(
    State(s): State<AppState>,
    Path(name): Path<String>,
) -> Response {
    let bs = match broadcast_guard(&s, &name) {
        Ok(bs) => bs,
        Err(response) => return *response,
    };
    if bs.registry.get(&name).await.is_none() {
        return broadcast_error_code(StatusCode::NOT_FOUND, "broadcast_not_found");
    }
    let Some(key_name) = bs.registry.key_name(&name) else {
        return broadcast_error_code(StatusCode::NOT_FOUND, "key_name_not_configured");
    };
    let status = bs.registry.key_name_status(&name);
    let publishing = status.is_some();
    let status = status.unwrap_or_default();
    Json(json!({
        "name": name,
        "key_name": key_name,
        "route_id": crate::key_names::engine_id(&key_name).ok(),
        "publishing": publishing,
        "seq": status.seq,
        "published_at": status.published_at,
        "acknowledged": status.acknowledged,
        "error": status.error,
    }))
    .into_response()
}

/// `GET /broadcast/{name}/peers`: the inbound peers this daemon serves the broadcast to, under
/// its infohash or content id, oldest first. Addresses are `null` in private peer mode.
pub(super) async fn broadcast_peers(
    State(s): State<AppState>,
    Path(name): Path<String>,
) -> Response {
    let bs = match broadcast_guard(&s, &name) {
        Ok(bs) => bs,
        Err(response) => return *response,
    };
    let Some(broadcast) = bs.registry.get(&name).await else {
        return broadcast_error_code(StatusCode::NOT_FOUND, "broadcast_not_found");
    };
    let private = bs.peer_policy.is_private();
    let peers: Vec<_> = bs
        .seed_registry
        .served_peers(&[broadcast.infohash, broadcast.content_id])
        .into_iter()
        .map(|peer| served_peer_json(&peer, private))
        .collect();
    Json(json!({ "name": name, "peers": peers })).into_response()
}

pub(super) fn served_peer_json(
    peer: &ace_swarm::seed::ServedPeer,
    private: bool,
) -> serde_json::Value {
    json!({
        "address": if private {
            None
        } else {
            peer.ip.map(|ip| std::net::Ipv4Addr::from(ip).to_string())
        },
        "client": {
            // Peer-supplied integers can exceed what a JavaScript number holds exactly.
            "version": peer.client.version.map(|v| v.to_string()),
            "platform": peer.client.platform.map(|v| v.to_string()),
        },
        "peer_interested": peer.interested,
        "am_choking": !peer.unchoked,
        "uploaded": peer.uploaded,
        "upload_rate": peer.upload_rate,
        "connected_ms": u64::try_from(peer.connected_for.as_millis()).unwrap_or(u64::MAX),
    })
}

pub(super) async fn broadcast_delete(
    State(s): State<AppState>,
    Path(name): Path<String>,
) -> Response {
    let bs = match broadcast_guard(&s, &name) {
        Ok(bs) => bs,
        Err(response) => return *response,
    };
    match bs.delete(&name).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(error) => broadcast_error(error),
    }
}

/// `POST /broadcast/{name}/register`: save the broadcast's sticky catalog registration intent
/// and start registering it in the background. Answers at once: `200` with the catalog id
/// when it is known, else `202` with `catalog_content_id: null`. Idempotent; it never mints.
/// A cross-site browser request (an `Origin` other than the `Host`) gets `403 cross_origin`.
pub(super) async fn broadcast_register(
    State(s): State<AppState>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Response {
    use crate::broadcast::CatalogRegistration;
    // POST needs no CORS preflight, so refuse a web page publishing a descriptor irreversibly.
    if super::cross_site(&headers) {
        return broadcast_error_code(StatusCode::FORBIDDEN, "cross_origin");
    }
    let bs = match broadcast_guard(&s, &name) {
        Ok(bs) => bs,
        Err(response) => return *response,
    };
    let (status, catalog_content_id) = match bs.request_registration(&name, true).await {
        Ok(CatalogRegistration::Unknown) => {
            return broadcast_error_code(StatusCode::NOT_FOUND, "broadcast_not_found");
        }
        Ok(CatalogRegistration::Registered(id)) => (StatusCode::OK, Some(infohash_hex(&id))),
        Ok(CatalogRegistration::Pending) => (StatusCode::ACCEPTED, None),
        Err(super::RegistrationRefused::PrivateMode) => {
            return broadcast_error_code(
                StatusCode::UNPROCESSABLE_ENTITY,
                "catalog_disabled_in_private_mode",
            );
        }
        Err(super::RegistrationRefused::Broadcast(error)) => return broadcast_error(error),
    };
    (
        status,
        Json(json!({ "name": name, "catalog_content_id": catalog_content_id })),
    )
        .into_response()
}
