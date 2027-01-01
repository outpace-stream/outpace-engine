//! The relay's `/v1` HTTP surface: routing, `Open-Resolver-Via`, bodies, conditional requests
//! and response encoding. What may be served is decided in [`super::policy`].
use super::*;

/// The `Open-Resolver-Via` of a request: the relays it has passed.
pub(super) struct Via {
    /// The validated list, comma-separated.
    list: String,
    count: usize,
    /// Malformed or at the limit: the relay answers but does not forward.
    exhausted: bool,
}

impl Via {
    /// Every `Open-Resolver-Via` field line counts, as one comma-separated list (RFC 9110
    /// §5.3). A malformed value or too many relays stop forwarding; ids that look valid still
    /// count for loop detection.
    pub(super) fn parse(headers: &HeaderMap) -> Self {
        let mut lines = headers
            .get_all(net::http_fetch::VIA_HEADER)
            .iter()
            .peekable();
        if lines.peek().is_none() {
            return Self {
                list: String::new(),
                count: 0,
                exhausted: false,
            };
        }
        let mut ids: Vec<&str> = Vec::new();
        let mut valid = true;
        let mut length = 0;
        for line in lines {
            let Ok(text) = line.to_str() else {
                valid = false;
                continue;
            };
            length += text.len() + 1;
            for id in text.split(',').map(str::trim) {
                if id.len() == 16 && id.bytes().all(|b| b.is_ascii_hexdigit()) {
                    if ids.len() < MAX_VIA + 1 {
                        ids.push(id);
                    } else {
                        valid = false;
                    }
                } else {
                    valid = false;
                }
            }
        }
        let valid = valid && length <= MAX_VIA * 18 + 1 && ids.len() <= MAX_VIA;
        Self {
            list: ids.join(","),
            count: if valid { ids.len() } else { MAX_VIA },
            exhausted: !valid || ids.len() >= MAX_VIA,
        }
    }

    pub(super) fn names(&self, id: &str) -> bool {
        self.list
            .split(',')
            .any(|seen| seen.eq_ignore_ascii_case(id))
    }

    /// The header to forward with, or `None` when the lookup must not be forwarded.
    pub(super) fn forward(&self, id: &str) -> Option<String> {
        if self.exhausted || self.count >= MAX_VIA {
            return None;
        }
        Some(if self.list.is_empty() {
            id.to_owned()
        } else {
            format!("{},{id}", self.list)
        })
    }
}

pub(super) fn respond(status: StatusCode, cache_control: &'static str, body: String) -> Response {
    let mut response = Response::new(Body::from(body));
    *response.status_mut() = status;
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static(cache_control),
    );
    response
}

pub(super) fn error(
    status: StatusCode,
    code: &str,
    message: &str,
    index: Option<usize>,
) -> Response {
    let mut object = serde_json::json!({ "code": code, "message": message });
    if let Some(index) = index {
        object["index"] = index.into();
    }
    let mut response = respond(
        status,
        "no-store",
        serde_json::json!({ "error": object }).to_string(),
    );
    // A client that sent a bad or unauthorised request gets no keep-alive to hold a slot with.
    if status.is_client_error() && status != StatusCode::TOO_MANY_REQUESTS {
        response
            .headers_mut()
            .insert(header::CONNECTION, HeaderValue::from_static("close"));
    }
    response
}

pub(super) fn unauthorized(denied: Denied) -> Response {
    let mut response = error(
        StatusCode::UNAUTHORIZED,
        "unauthorized",
        "a valid bearer token is required",
        None,
    );
    let challenge = match denied {
        Denied::Missing => r#"Bearer realm="open-resolver""#,
        Denied::Invalid => r#"Bearer realm="open-resolver", error="invalid_token""#,
    };
    response.headers_mut().insert(
        header::WWW_AUTHENTICATE,
        HeaderValue::from_static(challenge),
    );
    response
}

pub(super) fn rate_limited(wait: Duration) -> Response {
    let mut response = error(
        StatusCode::TOO_MANY_REQUESTS,
        "rate_limited",
        "rate limit reached",
        None,
    );
    response
        .headers_mut()
        .insert(header::RETRY_AFTER, HeaderValue::from(wait.as_secs()));
    response
}

/// The single entry point: `/v1` is routed by hand so every reply, including an unknown path,
/// has the protocol's JSON shape.
pub(super) async fn handle(State(relay): State<Arc<Relay>>, request: Request) -> Response {
    let path = request.uri().path();
    if path.len() > MAX_PATH_BYTES {
        return error(StatusCode::NOT_FOUND, "not_found", "unknown path", None);
    }
    let method = request.method().clone();
    enum Route {
        Info,
        Batch,
        Resolve(String),
        Records(String),
    }
    let route = match path {
        "/v1/info" => Route::Info,
        "/v1/resolve" => Route::Batch,
        _ => match (
            path.strip_prefix("/v1/resolve/"),
            path.strip_prefix("/v1/records/"),
        ) {
            (Some(name), _) if !name.is_empty() => Route::Resolve(name.to_owned()),
            (_, Some(name)) if !name.is_empty() => Route::Records(name.to_owned()),
            _ => return error(StatusCode::NOT_FOUND, "not_found", "unknown path", None),
        },
    };
    let allowed = match route {
        Route::Info | Route::Resolve(_) => Method::GET,
        Route::Batch => Method::POST,
        Route::Records(_) => Method::PUT,
    };
    if method != allowed {
        let mut response = error(
            StatusCode::METHOD_NOT_ALLOWED,
            "method_not_allowed",
            "method not allowed",
            None,
        );
        response.headers_mut().insert(
            header::ALLOW,
            HeaderValue::from_str(allowed.as_str()).unwrap(),
        );
        return response;
    }
    // `/v1/info` reveals no names and needs no token (spec §5.6).
    if let Route::Info = route {
        // A downstream relay learns what this one serves here: refresh what the upstreams
        // serve first (throttled), so a namespace an upstream added shows up.
        relay.refresh_info();
        let info = info_document(
            &relay.namespaces(),
            relay.key.as_deref(),
            relay.accepts_records(),
        );
        return respond(StatusCode::OK, "no-cache", info);
    }
    let caller = match relay.gate.authorize(
        request
            .headers()
            .get(header::AUTHORIZATION)
            .map(HeaderValue::as_bytes),
    ) {
        Ok(caller) => caller,
        Err(denied) => return unauthorized(denied),
    };
    let via = Via::parse(request.headers());
    if via.names(&relay.id) {
        return error(
            StatusCode::LOOP_DETECTED,
            "loop_detected",
            "this relay already forwarded the lookup",
            None,
        );
    }
    match route {
        Route::Info => unreachable!("answered above"),
        Route::Records(raw) => {
            let (parts, body) = request.into_parts();
            put_record(&relay, caller, &raw, &parts.headers, body).await
        }
        Route::Resolve(raw) => {
            let parsed =
                parse_path_name(&raw).map_or(Err(NameError::Syntax), |text| Name::parse(&text));
            let name = match relay.check_name(parsed) {
                Ok(name) => name,
                Err(response) => return response(None),
            };
            if let Err(wait) = relay.gate.take(caller, 1) {
                return rate_limited(wait);
            }
            let answer = relay.lookup(&name, &via).await;
            single(&name, answer, request.headers(), (relay.clock)())
        }
        Route::Batch => {
            let (parts, body) = request.into_parts();
            batch(&relay, caller, &via, &parts.headers, body).await
        }
    }
}

/// Percent-decode a path suffix exactly once (spec §5.3). `None` on a bad escape or non-UTF-8.
pub(super) fn parse_path_name(raw: &str) -> Option<String> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while at < bytes.len() {
        if bytes[at] == b'%' {
            let hex = raw.get(at + 1..at + 3)?;
            // `from_str_radix` alone would accept a sign (`%+1`), so check the digits first.
            if !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                return None;
            }
            out.push(u8::from_str_radix(hex, 16).ok()?);
            at += 3;
        } else {
            out.push(bytes[at]);
            at += 1;
        }
    }
    String::from_utf8(out).ok()
}

pub(super) fn found_body(entry: &cache::Entry, ttl: u64, stale: bool) -> String {
    let mut body = String::with_capacity(entry.json.len() + 48);
    let _ = write!(
        body,
        "{{\"status\":\"found\",\"ttl\":{ttl},\"stale\":{stale},"
    );
    body.push_str(&entry.json[1..]);
    body
}

pub(super) fn not_found_body(name: &Name, negative_ttl: u64) -> String {
    serde_json::json!({
        "status": "not_found",
        "name": name.to_string(),
        "negative_ttl": negative_ttl,
    })
    .to_string()
}

pub(super) fn unavailable_body(name: &Name, retry_after: u64) -> String {
    serde_json::json!({
        "status": "unavailable",
        "name": name.to_string(),
        "retry_after": retry_after,
    })
    .to_string()
}

/// An unavailable answer about this lookup only (spec §5.4, §8): `reason` says why, and it is
/// never remembered as the relay being down. Unsupported names carry no retry hint.
pub(super) fn per_lookup_body(name: &Name, reason: &str) -> String {
    let mut body = serde_json::json!({
        "status": "unavailable",
        "name": name.to_string(),
        "reason": reason,
    });
    if reason != "unsupported_namespace" {
        body["retry_after"] = 0.into();
    }
    body.to_string()
}

/// Whether `If-None-Match` matches `etag` (RFC 9110 §13.1.2): a field value that is exactly
/// `*`, or any listed entity tag by weak comparison, so `W/"x"` matches `"x"`. Entity tags are
/// read as quoted strings, so a comma inside one is part of the tag; a malformed list matches
/// nothing.
pub(super) fn none_match(request: &HeaderMap, etag: &str) -> bool {
    let ours = etag.trim().trim_start_matches("W/");
    request
        .get_all(header::IF_NONE_MATCH)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .any(|value| {
            value.trim() == "*" || entity_tags(value).is_some_and(|tags| tags.contains(&ours))
        })
}

/// The opaque tags (quotes included) of an `If-None-Match` list, or `None` when malformed.
pub(super) fn entity_tags(value: &str) -> Option<Vec<&str>> {
    let mut tags = Vec::new();
    let mut rest = value;
    loop {
        rest = rest.trim_start_matches([' ', '\t', ',']);
        if rest.is_empty() {
            return Some(tags);
        }
        rest = rest.strip_prefix("W/").unwrap_or(rest);
        let body = rest.strip_prefix('"')?;
        let end = body.find('"')?;
        tags.push(&rest[..end + 2]);
        rest = &body[end + 1..];
        // Tags are separated by a comma, with optional whitespace.
        let after = rest.trim_start_matches([' ', '\t']);
        if !after.is_empty() && !after.starts_with(',') {
            return None;
        }
        rest = after;
    }
}

pub(super) fn single(name: &Name, answer: Answer, request: &HeaderMap, now: u64) -> Response {
    match answer {
        Answer::Found { entry, ttl, stale } => {
            // A current answer says how long it may serve after errors (spec §7.2); a stale one
            // is used once, so it says nothing more.
            let cache_control = if stale {
                format!("private, max-age={ttl}")
            } else {
                format!(
                    "private, max-age={ttl}, stale-if-error={}",
                    stale_if_error(&entry, ttl, now)
                )
            };
            let cache_control = HeaderValue::from_str(&cache_control).unwrap();
            let etag = HeaderValue::from_str(&entry.etag).unwrap();
            // A stale answer is never confirmed as current with a `304`.
            let revalidated = !stale && none_match(request, &entry.etag);
            let mut response = if revalidated {
                let mut response = Response::new(Body::empty());
                *response.status_mut() = StatusCode::NOT_MODIFIED;
                response
            } else {
                respond(StatusCode::OK, "no-store", found_body(&entry, ttl, stale))
            };
            let headers = response.headers_mut();
            headers.insert(header::CACHE_CONTROL, cache_control);
            headers.insert(header::ETAG, etag);
            response
        }
        Answer::NotFound { negative_ttl } => {
            let mut response = respond(
                StatusCode::NOT_FOUND,
                "no-store",
                not_found_body(name, negative_ttl),
            );
            response.headers_mut().insert(
                header::CACHE_CONTROL,
                HeaderValue::from_str(&format!("private, max-age={negative_ttl}")).unwrap(),
            );
            response
        }
        Answer::Upstream => respond(
            StatusCode::GATEWAY_TIMEOUT,
            "no-store",
            per_lookup_body(name, "upstream_unavailable"),
        ),
        Answer::Busy { retry_after } => {
            let mut response = respond(
                StatusCode::SERVICE_UNAVAILABLE,
                "no-store",
                unavailable_body(name, retry_after),
            );
            response
                .headers_mut()
                .insert(header::RETRY_AFTER, HeaderValue::from(retry_after));
            response
        }
        Answer::HopLimit => error(
            StatusCode::LOOP_DETECTED,
            "hop_limit",
            "the lookup passed too many relays to be forwarded",
            None,
        ),
        Answer::Unsupported => unsupported(None),
    }
}

pub(super) fn unsupported(index: Option<usize>) -> Response {
    error(
        StatusCode::BAD_REQUEST,
        "unsupported_namespace",
        "this resolver does not serve the namespace",
        index,
    )
}

pub(super) async fn batch(
    relay: &Relay,
    caller: gate::Caller,
    via: &Via,
    headers: &HeaderMap,
    body: Body,
) -> Response {
    if !is_json(headers) {
        return error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "the request body must be application/json",
            None,
        );
    }
    let body = match read_body(body, MAX_BATCH_REQUEST_BYTES).await {
        Ok(body) => body,
        Err(refused) => return refused.response("the request body is over 16 KiB"),
    };
    #[derive(serde::Deserialize)]
    struct Request {
        names: Vec<String>,
    }
    let Ok(Request { names }) = resolve::json::decode::<Request>(&body) else {
        return error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "the body is not a batch request",
            None,
        );
    };
    if names.len() > MAX_BATCH_NAMES {
        return error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "too_many_names",
            "a batch holds at most 32 names",
            None,
        );
    }
    if names.is_empty() {
        return error(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "a batch holds at least one name",
            None,
        );
    }
    let mut parsed: Vec<Name> = Vec::with_capacity(names.len());
    for (index, text) in names.iter().enumerate() {
        let name = match relay.check_name(Name::parse(text)) {
            Ok(name) => name,
            Err(response) => return response(Some(index)),
        };
        if parsed.contains(&name) {
            return error(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "a name is repeated",
                Some(index),
            );
        }
        parsed.push(name);
    }
    // Every name counts toward the rate limit (spec §5.4).
    if let Err(wait) = relay.gate.take(caller, parsed.len()) {
        return rate_limited(wait);
    }
    // Owned names: a borrowed one makes the stream's future not `Send` for every lifetime. The
    // whole batch has one deadline; names not answered by then are unavailable for now.
    let deadline = tokio::time::Instant::now() + relay.budget.batch;
    let answers: Vec<(Answer, tokio::time::Instant)> = futures::stream::iter(parsed.clone())
        .map(|name| async move {
            let answer = tokio::time::timeout_at(deadline, relay.lookup(&name, via))
                .await
                .unwrap_or(Answer::Upstream);
            (answer, tokio::time::Instant::now())
        })
        .buffered(BATCH_FANOUT)
        .collect()
        .await;
    let encoded = tokio::time::Instant::now();
    let now = (relay.clock)();
    let rows = parsed
        .iter()
        .zip(answers)
        .map(|(name, (answer, answered))| {
            let full = match answer {
                // An answer whose signature expired while the batch ran is no longer usable.
                Answer::Found { entry, .. } if entry.expires_at.is_some_and(|x| now >= x) => {
                    per_lookup_body(name, "upstream_unavailable")
                }
                Answer::Found { entry, ttl, stale } => {
                    // The ttl counts down while the rest of the batch runs: never present an
                    // answer as reusable for longer than it was when the batch is sent.
                    let waited = encoded
                        .saturating_duration_since(answered)
                        .as_secs_f64()
                        .ceil();
                    found_body(&entry, ttl.saturating_sub(waited as u64), stale)
                }
                Answer::NotFound { negative_ttl } => not_found_body(name, negative_ttl),
                Answer::Busy { retry_after } => unavailable_body(name, retry_after),
                // A batch result is found, not found or unavailable (spec §5.4); per-lookup
                // ones say why.
                Answer::Upstream => per_lookup_body(name, "upstream_unavailable"),
                Answer::HopLimit => per_lookup_body(name, "hop_limit"),
                Answer::Unsupported => per_lookup_body(name, "unsupported_namespace"),
            };
            (full, per_lookup_body(name, "too_large"))
        })
        .collect::<Vec<_>>();
    respond(
        StatusCode::OK,
        "no-store",
        fit_rows(rows, MAX_BATCH_RESPONSE_BYTES),
    )
}

/// Why a request body was not read.
pub(super) enum BodyRefused {
    TooLarge,
    /// The stream broke (a client that went away, bad chunked framing).
    Broken,
    TimedOut,
}

impl BodyRefused {
    fn response(self, too_large: &str) -> Response {
        match self {
            Self::TooLarge => error(StatusCode::PAYLOAD_TOO_LARGE, "too_large", too_large, None),
            Self::Broken => error(
                StatusCode::BAD_REQUEST,
                "invalid_request",
                "the request body could not be read",
                None,
            ),
            Self::TimedOut => error(
                StatusCode::REQUEST_TIMEOUT,
                "invalid_request",
                "the request body did not arrive in time",
                None,
            ),
        }
    }
}

/// Read a request body of at most `limit` bytes within [`BODY_TIMEOUT`], telling an oversize
/// body from a broken one.
pub(super) async fn read_body(body: Body, limit: usize) -> Result<axum::body::Bytes, BodyRefused> {
    let read = async {
        let mut stream = body.into_data_stream();
        let mut out = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|_| BodyRefused::Broken)?;
            if out.len() + chunk.len() > limit {
                return Err(BodyRefused::TooLarge);
            }
            out.extend_from_slice(&chunk);
        }
        Ok(axum::body::Bytes::from(out))
    };
    tokio::time::timeout(BODY_TIMEOUT, read)
        .await
        .unwrap_or(Err(BodyRefused::TimedOut))
}

/// Whether the request body is declared `application/json`.
pub(super) fn is_json(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|media| media.trim().eq_ignore_ascii_case("application/json"))
}

/// `PUT /v1/records/{name}` (spec §5.5): keep a publisher's pointer for a `key:` name, and the
/// content it names, after every check a client runs (spec §7.1).
pub(super) async fn put_record(
    relay: &Relay,
    caller: gate::Caller,
    raw: &str,
    headers: &HeaderMap,
    body: Body,
) -> Response {
    let bad = |message: &str| error(StatusCode::BAD_REQUEST, "invalid_request", message, None);
    let conflict = |code: &str, message: &str| error(StatusCode::CONFLICT, code, message, None);
    if !relay.accepts_records() {
        return error(
            StatusCode::NOT_IMPLEMENTED,
            "not_implemented",
            "this relay keeps no records: its cache is off",
            None,
        );
    }
    let name = match parse_path_name(raw).map_or(Err(NameError::Syntax), |text| Name::parse(&text))
    {
        Ok(name @ Name::Key { .. }) => name,
        Ok(_) => {
            return error(
                StatusCode::FORBIDDEN,
                "not_self_certifying",
                "only key: names can be published",
                None,
            )
        }
        Err(NameError::UnsupportedNamespace) => return unsupported(None),
        Err(_) => {
            return error(
                StatusCode::BAD_REQUEST,
                "invalid_name",
                "the name is not valid",
                None,
            )
        }
    };
    let Name::Key { key, label } = &name else {
        unreachable!("matched above");
    };
    if !is_json(headers) {
        return bad("the request body must be application/json");
    }
    // Writes are bounded per token, and per key whatever the token.
    if let Err(wait) = relay.gate.take(caller, PUT_COST) {
        return rate_limited(wait);
    }
    let body = match read_body(body, MAX_PUT_BYTES).await {
        Ok(body) => body,
        Err(refused) => return refused.response("the request body is over 2 MiB"),
    };
    let Ok(submitted) = Submitted::decode(&body) else {
        return bad("the body is not a record set");
    };
    if submitted.name != name {
        return bad("the record set is for another name");
    }
    let [ChainRecord::Pointer(pointer)] = submitted.chain.as_slice() else {
        return bad("a key: record set holds exactly one pointer");
    };
    let pointer_seq = pointer.seq;
    let now = (relay.clock)();
    let Ok(target) = check_pointer_alone(key, label.as_deref(), pointer, now) else {
        return bad("the pointer failed its checks");
    };
    // A pointer in its skew window may answer the request that fetched it, never be kept; it
    // is refused before it can raise the sequence memory.
    if target.expires <= now {
        return bad("the pointer has expired");
    }
    // Never go back: a lower `seq` than the record held, or another value under the same one.
    let held = relay
        .cache
        .get(&name)
        .and_then(|entry| RecordSet::decode(entry.json.as_bytes()).ok());
    if let Some([ChainRecord::Pointer(kept)]) = held.as_ref().map(|set| set.chain.as_slice()) {
        if kept.seq > pointer.seq || (kept.seq == pointer.seq && kept.value != pointer.value) {
            return conflict(
                "stale_sequence",
                "the relay holds a newer pointer for this name",
            );
        }
    }
    let content = || held_content(relay, held.as_ref(), &target.hash);
    let Some(mut set) = submitted.into_set(content) else {
        return conflict(
            "content_required",
            "the relay does not hold the content the pointer names",
        );
    };
    // Provenance is a claim, never a credential: a published record is the owner's signature.
    set.claim = Claim {
        origin: Origin::Publisher,
        hops: 0,
    };
    let accepted = relay.resolvers.checker().accept(
        &name,
        &set,
        &TransportRules,
        now,
        &SourceTrust::default(),
    );
    let expires = match accepted {
        Ok(accepted) => accepted.checked.expires_at.unwrap_or(target.expires),
        Err(Refused::Replay | Refused::Conflict) => {
            return conflict(
                "stale_sequence",
                "a newer pointer for this name was already accepted",
            )
        }
        Err(_) => return bad("the record set failed its checks"),
    };
    // Only accepted writes count toward the key's limit: junk sent under someone's key costs
    // the sender's token, never the owner's allowance.
    if let Err(wait) = relay.key_writes.take(key) {
        return rate_limited(wait);
    }
    // Kept until its pointer expires, within the cache's bounds; fresh for [`PUT_FRESH`]. Stored
    // in one step against what the cache holds, so a concurrent newer pointer is never
    // overwritten.
    let ttl = (expires - now).min(PUT_FRESH);
    let entry = Arc::new(cache::Entry::new(
        &set,
        now,
        ttl,
        Some(expires),
        PUT_SOURCE,
        0,
    ));
    let held = relay.cache.update(name, |held| match held {
        Some(held)
            if held.expires_at.is_some_and(|x| now < x)
                && held.seq.is_some_and(|seq| seq > pointer_seq) =>
        {
            None
        }
        _ => Some(Arc::clone(&entry)),
    });
    if !held.is_some_and(|held| Arc::ptr_eq(&held, &entry)) {
        return conflict(
            "stale_sequence",
            "the relay holds a newer pointer for this name",
        );
    }
    let mut response = Response::new(Body::empty());
    *response.status_mut() = StatusCode::NO_CONTENT;
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

/// The content record for `hash`, when the relay holds it: in the record it keeps for the name,
/// or as a cached `sha256:` answer.
pub(super) fn held_content(
    relay: &Relay,
    held: Option<&RecordSet>,
    hash: &ContentHash,
) -> Option<ContentRecord> {
    if let Some(set) = held.filter(|set| set.content.hash() == hash) {
        return Some(set.content.clone());
    }
    let entry = relay.cache.get(&hash.name())?;
    RecordSet::decode(entry.json.as_bytes())
        .ok()
        .map(|set| set.content)
        .filter(|content| content.hash() == hash)
}

/// The batch body for `rows` (each a full result and its short `too_large` stand-in) within
/// `limit` bytes. Room for a short row for the current and every later name stays reserved, so
/// a row that does not fit is replaced and the whole body never passes the limit.
pub(super) fn fit_rows(rows: Vec<(String, String)>, limit: usize) -> String {
    const OPEN: &str = "{\"results\":[";
    const CLOSE: &str = "]}";
    let count = rows.len();
    let mut out = String::from(OPEN);
    for (index, (full, short)) in rows.into_iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        let reserve = (count - index) * (MAX_SHORT_ROW + 1) + CLOSE.len();
        let row = if out.len() + full.len() + reserve - MAX_SHORT_ROW > limit {
            short
        } else {
            full
        };
        out.push_str(&row);
    }
    out.push_str(CLOSE);
    out
}

pub(super) fn info_document(
    namespaces: &[Namespace],
    key: Option<&AttestationKey>,
    records_put: bool,
) -> String {
    let namespaces: Vec<&str> = namespaces.iter().map(|ns| ns.token()).collect();
    let keys: Vec<String> = key.iter().map(|key| hex::encode(key.public())).collect();
    serde_json::json!({
        "protocol": "open-resolver",
        "version": 1,
        "namespaces": namespaces,
        "media_types": [ACESTREAM_TRANSPORT],
        "attestation_keys": keys,
        "limits": {
            "max_batch_names": MAX_BATCH_NAMES,
            "max_payload_bytes": resolve::record::MAX_PAYLOAD_BYTES,
            "max_response_bytes": api::MAX_RESPONSE_BYTES,
            "max_batch_response_bytes": MAX_BATCH_RESPONSE_BYTES,
        },
        "features": if records_put { vec!["records-put"] } else { Vec::new() },
    })
    .to_string()
}
