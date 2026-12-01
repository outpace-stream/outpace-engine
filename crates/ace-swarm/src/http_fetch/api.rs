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
    let _ = rustls::crypto::ring::default_provider().install_default();
    let roots = webpki_root_certs::TLS_SERVER_ROOT_CERTS.iter().map(|cert| {
        reqwest::Certificate::from_der(cert.as_ref()).expect("bundled TLS root certificate")
    });
    let mut builder = reqwest::Client::builder()
        .tls_certs_only(roots)
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .referer(false)
        .no_gzip()
        .no_brotli()
        .no_deflate()
        .no_zstd()
        .pool_max_idle_per_host(0)
        .connect_timeout(request.connect_timeout)
        .http1_only()
        .http1_max_headers(MAX_SOURCE_HEADERS);
    let proxy = (!request.loopback_only)
        .then(crate::proxy::active)
        .flatten();
    builder = match proxy {
        // The proxy resolves the name (`socks5h`); nothing is looked up locally.
        Some(proxy) => builder.proxy(proxy.reqwest_proxy().ok_or(FetchError::ClientBuildFailed)?),
        None => {
            let (_cancel, never) = watch::channel(false);
            let addr = resolve_addr(host, port, policy, never).await?;
            if request.loopback_only && !addr.ip().is_loopback() {
                return Err(FetchError::AddressBlocked);
            }
            builder
                .no_proxy()
                .dns_resolver(Arc::new(NoFallbackDns))
                .resolve(host, addr)
        }
    };
    let client = builder.build().map_err(|_| FetchError::ClientBuildFailed)?;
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
    if response
        .content_length()
        .is_some_and(|length| length > request.max_body as u64)
    {
        return Err(FetchError::BodyTooLarge);
    }
    let mut response = response;
    let mut body = Vec::new();
    loop {
        let chunk = tokio::time::timeout_at(deadline, response.chunk())
            .await
            .map_err(|_| FetchError::BodyTimeout)?
            .map_err(|_| FetchError::BodyFailed)?;
        let Some(chunk) = chunk else {
            break;
        };
        if body.len() + chunk.len() > request.max_body {
            return Err(FetchError::BodyTooLarge);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(ApiResponse {
        status,
        etag,
        cache_control,
        retry_after,
        body,
    })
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
