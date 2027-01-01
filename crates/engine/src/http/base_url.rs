//! The start of every absolute link the API writes: `http://` plus the request's `Host`, or the
//! client's own `base_url` (#952) when the links are for another network, a proxy or HTTPS.
//!
//! The value is only ever written into responses (and handed to a renderer, for a cast). The
//! engine never connects to it, and never redirects to it, so a crafted link can't turn a
//! redirect route into an open redirect.

use super::*;
use axum::http::Uri;

/// Longest `base_url` accepted.
const MAX_LEN: usize = 512;

/// What a refused `base_url` answers, on every route.
pub(super) const INVALID_BASE_URL: &str = "invalid_base_url";

/// Validate a client's `base_url` and drop its trailing slashes. It is an `http` or `https` URL
/// with a host and optionally a port and a path, and nothing that could end the link early in
/// a playlist line or an attribute.
pub(super) fn parse(raw: &str) -> Result<String, &'static str> {
    let safe = |byte: u8| byte.is_ascii_alphanumeric() || b"-._~:/[]%@!$&()*+,;=".contains(&byte);
    if raw.len() > MAX_LEN || !raw.bytes().all(safe) {
        return Err(INVALID_BASE_URL);
    }
    let uri: Uri = raw.parse().map_err(|_| INVALID_BASE_URL)?;
    let scheme = uri
        .scheme_str()
        .map(str::to_ascii_lowercase)
        .filter(|scheme| scheme == "http" || scheme == "https")
        .ok_or(INVALID_BASE_URL)?;
    let authority = uri.authority().ok_or(INVALID_BASE_URL)?.as_str();
    let host = uri.host().filter(|host| match host.strip_prefix('[') {
        Some(rest) => rest
            .strip_suffix(']')
            .is_some_and(|literal| literal.parse::<std::net::Ipv6Addr>().is_ok()),
        None => !host.is_empty(),
    });
    let port_ok = host
        .and_then(|host| authority.strip_prefix(host))
        .is_some_and(|rest| {
            rest.is_empty()
                || rest
                    .strip_prefix(':')
                    .and_then(|port| port.parse::<u16>().ok())
                    .is_some_and(|port| port != 0)
        });
    // `strip_prefix(host)` also refuses credentials, which come before the host.
    if !port_ok {
        return Err(INVALID_BASE_URL);
    }
    Ok(format!(
        "{scheme}://{authority}{}",
        uri.path().trim_end_matches('/')
    ))
}

/// Extracts the base for the links in this response. Refuses an invalid or repeated `base_url`
/// with `400` before the handler starts anything.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(test, derive(Default))]
pub(super) struct LinkBase {
    /// From the request's `Host`. Redirects use only this one.
    request: String,
    requested: Option<String>,
}

impl LinkBase {
    fn new(headers: &HeaderMap, query: Option<&str>) -> Result<Self, &'static str> {
        let host = headers
            .get(header::HOST)
            .and_then(|h| h.to_str().ok())
            .filter(|h| !h.is_empty())
            .unwrap_or("127.0.0.1:6878");
        let mut values = form_urlencoded::parse(query.unwrap_or_default().as_bytes())
            .filter(|(key, _)| key == "base_url");
        let requested = values.next().map(|(_, value)| parse(&value)).transpose()?;
        if values.next().is_some() {
            return Err(INVALID_BASE_URL);
        }
        Ok(Self {
            request: format!("http://{host}"),
            requested,
        })
    }

    /// The base for links in a body.
    pub(super) fn links(&self) -> &str {
        self.requested.as_deref().unwrap_or(&self.request)
    }

    /// The base for a `Location`.
    pub(super) fn redirect(&self) -> &str {
        &self.request
    }

    /// The query that makes a playlist URL write its own links with the same `base_url`.
    /// Empty without one.
    pub(super) fn playlist_query(&self) -> String {
        self.requested.as_ref().map_or_else(String::new, |base| {
            let query = form_urlencoded::Serializer::new(String::new())
                .append_pair("base_url", base)
                .finish();
            format!("?{query}")
        })
    }
}

impl<S: Send + Sync> axum::extract::FromRequestParts<S> for LinkBase {
    type Rejection = Response;

    async fn from_request_parts(
        parts: &mut axum::http::request::Parts,
        _state: &S,
    ) -> Result<Self, Self::Rejection> {
        Self::new(&parts.headers, parts.uri.query()).map_err(|error| {
            (
                StatusCode::BAD_REQUEST,
                Json(json!({ "response": null, "error": error })),
            )
                .into_response()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_http_urls_with_a_port_and_a_path() {
        for (raw, base) in [
            ("http://192.168.100.25:6878", "http://192.168.100.25:6878"),
            ("http://192.168.100.25:6878/", "http://192.168.100.25:6878"),
            ("HTTPS://tv.example.com", "https://tv.example.com"),
            ("http://[fd00::19]:6878", "http://[fd00::19]:6878"),
            (
                "http://dash.lan:8080/e/home/",
                "http://dash.lan:8080/e/home",
            ),
        ] {
            assert_eq!(parse(raw).as_deref(), Ok(base), "{raw}");
        }
    }

    #[test]
    fn refuses_anything_else() {
        let long = format!("http://a/{}", "b".repeat(MAX_LEN));
        for raw in [
            "",
            "192.168.1.2:6878",
            "/e/home",
            "ftp://a",
            "javascript:alert(1)",
            "http://",
            "http://user:pass@a",
            "http://user@a:1",
            "http://[]:6878/x",
            "http://[not-an-ip]:6878",
            "http://a:",
            "http://a:0",
            "http://a:99999",
            "http://a?x=1",
            "http://a/#x",
            "http://a\n#EXTINF",
            "http://a/\"b",
            "http://a/<b>",
            "http://a b",
            "http://ä",
            &long,
        ] {
            assert_eq!(parse(raw), Err(INVALID_BASE_URL), "{raw:?}");
        }
    }

    #[test]
    fn base_url_replaces_the_host_in_links_but_not_in_redirects() {
        let mut headers = HeaderMap::new();
        headers.insert(header::HOST, "engine:6878".parse().unwrap());
        let plain = LinkBase::new(&headers, Some("id=x")).unwrap();
        assert_eq!(plain.links(), "http://engine:6878");
        assert_eq!(plain.playlist_query(), "");
        let chosen = LinkBase::new(&headers, Some("base_url=https%3A%2F%2Ftv.lan%2Fx")).unwrap();
        assert_eq!(chosen.links(), "https://tv.lan/x");
        assert_eq!(chosen.redirect(), "http://engine:6878");
        assert_eq!(
            chosen.playlist_query(),
            "?base_url=https%3A%2F%2Ftv.lan%2Fx"
        );
        assert!(LinkBase::new(&headers, Some("base_url=http://a&base_url=http://a")).is_err());
    }
}
