//! Finite JSON API requests to operator-configured services (open resolvers, #613).
//!
//! The guards of the rest of this module apply: one fresh DNS answer per attempt, pinned for
//! the connection and checked against the address policy; no redirects (a `3xx` comes back as
//! a status for the caller to treat as a failure); bounded headers; no content coding (the
//! request asks for `identity` and any other coding fails); a body bounded before it is
//! buffered; one deadline over the whole exchange. URLs, tokens and client errors never appear
//! in diagnostics.
//!
//! With the outbound proxy active (`OUTPACE_PROXY`), the request goes through it with the host
//! name resolved by the proxy, like catalog requests. A loopback target is never proxied: the
//! proxy cannot reach this host's loopback, and a local service needs no proxy.

use super::*;
use reqwest::header::{self, HeaderMap, HeaderValue};

/// One request.
pub struct ApiRequest<'a> {
    pub url: &'a FetchUrl,
    /// Sent as `Authorization: Bearer <token>`, marked sensitive.
    pub bearer: Option<&'a str>,
    /// Sent as `If-None-Match` to revalidate a cached answer.
    pub if_none_match: Option<&'a str>,
    /// The largest body read; a longer one fails with [`FetchError::BodyTooLarge`].
    pub max_body: usize,
    /// The connect (and proxy negotiation) bound.
    pub connect_timeout: Duration,
    /// The whole exchange, from DNS to the last body byte.
    pub deadline: Duration,
    /// The target must be on this host: every resolved address must be loopback, and the
    /// proxy is never used.
    pub loopback_only: bool,
    /// Sent as `Open-Resolver-Via` when a relay forwards a lookup: the relays it has passed,
    /// so a relay that sees itself refuses a loop (spec §8).
    pub via: Option<&'a str>,
}

/// The request header a relay forwards its loop guard in (spec §8).
pub const VIA_HEADER: &str = "open-resolver-via";

/// One reply: the status, the headers the protocol uses, and the whole body.
#[derive(Debug)]
pub struct ApiResponse {
    pub status: u16,
    pub etag: Option<String>,
    pub cache_control: Option<String>,
    pub retry_after: Option<String>,
    pub body: Vec<u8>,
}

/// Send one `GET`. Non-success statuses are replies, not errors: the caller maps them.
pub async fn api_get(request: ApiRequest<'_>) -> Result<ApiResponse, FetchError> {
    let deadline = tokio::time::Instant::now() + request.deadline;
    tokio::time::timeout_at(deadline, exchange(&request, deadline))
        .await
        .unwrap_or(Err(FetchError::BodyTimeout))
}

async fn exchange(
    request: &ApiRequest<'_>,
    deadline: tokio::time::Instant,
) -> Result<ApiResponse, FetchError> {
    let url = &request.url.0;
    let host = normalized_host(url)?;
    let port = url.port_or_known_default().ok_or(FetchError::NoPort)?;
    // Operator-configured: private and loopback addresses are allowed, the rest of the
    // denylist (link-local, multicast, unspecified …) still applies.
    let policy = FetchPolicy {
        allow_non_global: true,
    };
    let client = pinned_client(
        host,
        port,
        policy,
        request.connect_timeout,
        request.loopback_only,
        (!request.loopback_only)
            .then(crate::proxy::active)
            .flatten(),
    )
    .await?;
    let mut headers = HeaderMap::new();
    headers.insert(header::USER_AGENT, crate::user_agent::header());
    headers.insert(header::ACCEPT, HeaderValue::from_static("application/json"));
    headers.insert(
        header::ACCEPT_ENCODING,
        HeaderValue::from_static("identity"),
    );
    if let Some(token) = request.bearer {
        let mut value = HeaderValue::from_str(&format!("Bearer {token}"))
            .map_err(|_| FetchError::InvalidSourceConfig)?;
        value.set_sensitive(true);
        headers.insert(header::AUTHORIZATION, value);
    }
    if let Some(etag) = request.if_none_match {
        let value = HeaderValue::from_str(etag).map_err(|_| FetchError::InvalidSourceConfig)?;
        headers.insert(header::IF_NONE_MATCH, value);
    }
    if let Some(via) = request.via {
        let value = HeaderValue::from_str(via).map_err(|_| FetchError::InvalidSourceConfig)?;
        headers.insert(header::HeaderName::from_static(VIA_HEADER), value);
    }
    let response = client
        .get(url.clone())
        .headers(headers)
        .send()
        .await
        .map_err(classify_open_error)?;
    let status = response.status().as_u16();
    let headers = response.headers();
    if headers.len() > MAX_SOURCE_HEADERS
        || headers
            .iter()
            .map(|(name, value)| name.as_str().len() + value.as_bytes().len())
            .sum::<usize>()
            > MAX_SOURCE_HEADER_BYTES
        || headers
            .get_all(header::CONTENT_ENCODING)
            .iter()
            .any(|value| !value.as_bytes().eq_ignore_ascii_case(b"identity"))
    {
        return Err(FetchError::UnsupportedResponse);
    }
    let text = |name| {
        headers
            .get(name)
            .and_then(|value: &HeaderValue| value.to_str().ok())
            .map(str::to_owned)
    };
    let etag = text(header::ETAG);
    // Several field lines are one comma-separated list (RFC 9110 §5.3).
    let cache_control = headers
        .get_all(header::CACHE_CONTROL)
        .iter()
        .map(|value| value.to_str().ok())
        .collect::<Option<Vec<_>>>()
        .filter(|lines| !lines.is_empty())
        .map(|lines| lines.join(", "));
    let retry_after = text(header::RETRY_AFTER);
    // A busy reply is classified by its status and `Retry-After` alone: its body is never
    // read, so a body that fails cannot turn the server's hint into an ordinary failure.
    if matches!(status, 429 | 503) {
        return Ok(ApiResponse {
            status,
            etag,
            cache_control,
            retry_after,
            body: Vec::new(),
        });
    }
    let body = read_body(response, request.max_body, deadline).await?;
    Ok(ApiResponse {
        status,
        etag,
        cache_control,
        retry_after,
        body,
    })
}

/// One client for one attempt: through `proxy`, or pinned to one checked address.
async fn pinned_client(
    host: &str,
    port: u16,
    policy: FetchPolicy,
    connect_timeout: Duration,
    loopback_only: bool,
    proxy: Option<&crate::proxy::ProxyEndpoint>,
) -> Result<reqwest::Client, FetchError> {
    let builder = guarded_client_builder()
        .no_gzip()
        .no_brotli()
        .no_deflate()
        .no_zstd()
        .pool_max_idle_per_host(0)
        .connect_timeout(connect_timeout)
        .http1_only()
        .http1_max_headers(MAX_SOURCE_HEADERS);
    let builder = match proxy {
        // The proxy resolves the name (`socks5h`); nothing is looked up locally.
        Some(proxy) => builder.proxy(proxy.reqwest_proxy().ok_or(FetchError::ClientBuildFailed)?),
        None => {
            let (_cancel, never) = watch::channel(false);
            let addr = resolve_addr(host, port, policy, never).await?;
            if loopback_only && !addr.ip().is_loopback() {
                return Err(FetchError::AddressBlocked);
            }
            builder
                .no_proxy()
                .dns_resolver(Arc::new(NoFallbackDns))
                .resolve(host, addr)
        }
    };
    builder.build().map_err(|_| FetchError::ClientBuildFailed)
}

async fn read_body(
    mut response: reqwest::Response,
    max_body: usize,
    deadline: tokio::time::Instant,
) -> Result<Vec<u8>, FetchError> {
    if response
        .content_length()
        .is_some_and(|length| length > max_body as u64)
    {
        return Err(FetchError::BodyTooLarge);
    }
    let mut body = Vec::new();
    loop {
        let chunk = tokio::time::timeout_at(deadline, response.chunk())
            .await
            .map_err(|_| FetchError::BodyTimeout)?
            .map_err(|_| FetchError::BodyFailed)?;
        let Some(chunk) = chunk else {
            return Ok(body);
        };
        if body.len() + chunk.len() > max_body {
            return Err(FetchError::BodyTooLarge);
        }
        body.extend_from_slice(&chunk);
    }
}

/// One `POST` to a service named by untrusted input, such as another network's broker.
pub struct PostRequest<'a> {
    pub url: &'a FetchUrl,
    /// Whether loopback and private targets are allowed.
    pub policy: FetchPolicy,
    /// Sent exactly as given; nothing else is added beyond what HTTP needs.
    pub headers: &'a [(&'static str, String)],
    pub body: Vec<u8>,
    /// Fail with [`FetchError::ConnectFailed`] instead of using the outbound proxy.
    pub direct_only: bool,
    /// The largest reply body read; a longer one fails with [`FetchError::BodyTooLarge`].
    pub max_body: usize,
    pub connect_timeout: Duration,
    /// The whole exchange, from DNS to the last body byte.
    pub deadline: Duration,
}

/// Send one `POST` with this module's guards. The reply's status and raw body are returned
/// without content decoding, and non-success statuses are replies, not errors.
pub async fn post(request: PostRequest<'_>) -> Result<(u16, Vec<u8>), FetchError> {
    let deadline = tokio::time::Instant::now() + request.deadline;
    let exchange = async {
        let url = &request.url.0;
        let host = normalized_host(url)?;
        let port = url.port_or_known_default().ok_or(FetchError::NoPort)?;
        // Checked where the route is chosen, so no proxy can take over in between.
        let proxy = crate::proxy::active();
        if request.direct_only && proxy.is_some() {
            return Err(FetchError::ConnectFailed);
        }
        let timeout = request.connect_timeout;
        let client = pinned_client(host, port, request.policy, timeout, false, proxy).await?;
        let mut headers = HeaderMap::new();
        for (name, value) in request.headers {
            let name = header::HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| FetchError::InvalidSourceConfig)?;
            let value =
                HeaderValue::from_str(value).map_err(|_| FetchError::InvalidSourceConfig)?;
            headers.insert(name, value);
        }
        let response = client
            .post(url.clone())
            .headers(headers)
            .body(request.body)
            .send()
            .await
            .map_err(classify_open_error)?;
        let status = response.status().as_u16();
        let body = read_body(response, request.max_body, deadline).await?;
        Ok((status, body))
    };
    tokio::time::timeout_at(deadline, exchange)
        .await
        .unwrap_or(Err(FetchError::BodyTimeout))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// A one-shot server on loopback that answers the first request with `head` and `body`,
    /// then closes the connection.
    async fn serve_once(response: &'static [u8]) -> FetchUrl {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0u8; 4096];
            let _ = stream.read(&mut request).await;
            let _ = stream.write_all(response).await;
        });
        FetchUrl::parse_source(
            &format!("http://{addr}/v1/resolve/x"),
            FetchPolicy {
                allow_non_global: true,
            },
        )
        .unwrap()
    }

    fn post_to<'a>(url: &'a FetchUrl, headers: &'a [(&'static str, String)]) -> PostRequest<'a> {
        PostRequest {
            url,
            policy: FetchPolicy {
                allow_non_global: true,
            },
            headers,
            body: b"synthetic".to_vec(),
            direct_only: false,
            max_body: 8,
            connect_timeout: Duration::from_secs(5),
            deadline: Duration::from_secs(10),
        }
    }

    #[tokio::test]
    async fn post_sends_headers_and_body_and_returns_the_raw_reply() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"synthetic") {
                assert!(stream.read_buf(&mut request).await.unwrap() > 0);
            }
            let reply = b"HTTP/1.1 200 OK\r\nContent-Encoding: deflate\r\nContent-Length: 4\r\n\r\n\x01\x02\x03\x04";
            stream.write_all(reply).await.unwrap();
            String::from_utf8(request).unwrap()
        });
        let policy = FetchPolicy {
            allow_non_global: true,
        };
        let url = FetchUrl::parse_source(&format!("http://{address}/v1/x"), policy).unwrap();
        let headers = [("X-Synthetic", "yes".to_owned())];
        let reply = post(post_to(&url, &headers)).await.unwrap();
        assert_eq!(reply, (200, vec![1, 2, 3, 4]));
        let request = server.await.unwrap();
        assert!(request.starts_with("POST /v1/x HTTP/1.1\r\n"), "{request}");
        assert!(request.contains("x-synthetic: yes\r\n"), "{request}");
    }

    #[tokio::test]
    async fn post_bounds_the_reply_refuses_redirects_and_checks_addresses() {
        let url = serve_once(b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n123456789").await;
        assert_eq!(
            post(post_to(&url, &[])).await.unwrap_err(),
            FetchError::BodyTooLarge
        );
        let url = serve_once(
            b"HTTP/1.1 302 Found\r\nLocation: http://192.0.2.1/\r\nContent-Length: 0\r\n\r\n",
        )
        .await;
        assert_eq!(post(post_to(&url, &[])).await.unwrap().0, 302);
        let request = PostRequest {
            policy: FetchPolicy::default(),
            ..post_to(&url, &[])
        };
        assert_eq!(post(request).await.unwrap_err(), FetchError::AddressBlocked);
    }

    async fn get(url: &FetchUrl) -> Result<ApiResponse, FetchError> {
        api_get(ApiRequest {
            url,
            bearer: None,
            if_none_match: None,
            max_body: 4096,
            connect_timeout: Duration::from_secs(5),
            deadline: Duration::from_secs(5),
            loopback_only: true,
            via: None,
        })
        .await
    }

    #[tokio::test]
    async fn a_busy_reply_keeps_its_retry_after_when_its_body_fails() {
        // The body is cut short: a declared length the server never sends.
        let url = serve_once(
            b"HTTP/1.1 429 Too Many Requests\r\nretry-after: 120\r\ncontent-length: 100\r\n\r\n{\"err",
        )
        .await;
        let reply = get(&url).await.unwrap();
        assert_eq!(reply.status, 429);
        assert_eq!(reply.retry_after.as_deref(), Some("120"));
    }

    #[tokio::test]
    async fn cache_control_field_lines_are_combined() {
        let url = serve_once(
            b"HTTP/1.1 304 Not Modified\r\ncache-control: private\r\ncache-control: max-age=0\r\n\r\n",
        )
        .await;
        let reply = get(&url).await.unwrap();
        assert_eq!(reply.cache_control.as_deref(), Some("private, max-age=0"));
    }

    #[tokio::test]
    async fn a_forwarded_lookup_carries_its_via_header() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = vec![0u8; 4096];
            let read = stream.read(&mut request).await.unwrap();
            let _ = stream
                .write_all(b"HTTP/1.1 204 No Content\r\ncontent-length: 0\r\n\r\n")
                .await;
            String::from_utf8_lossy(&request[..read]).to_ascii_lowercase()
        });
        let url = FetchUrl::parse_source(
            &format!("http://{addr}/v1/resolve/x"),
            FetchPolicy {
                allow_non_global: true,
            },
        )
        .unwrap();
        api_get(ApiRequest {
            url: &url,
            bearer: None,
            if_none_match: None,
            max_body: 4096,
            connect_timeout: Duration::from_secs(5),
            deadline: Duration::from_secs(5),
            loopback_only: true,
            via: Some("0123456789abcdef"),
        })
        .await
        .unwrap();
        let request = seen.await.unwrap();
        assert!(
            request.contains("open-resolver-via: 0123456789abcdef\r\n"),
            "{request}"
        );
    }
}
