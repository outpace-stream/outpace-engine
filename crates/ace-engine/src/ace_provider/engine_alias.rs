//! Catalog HLS descriptors that name the broadcaster's own stock engine on loopback (#569).
//!
//! Such a manifest URL is useless to any player, but its query names the swarm or content id
//! the broadcaster's engine plays. [`classify`] turns a strictly formed one into a typed
//! [`AliasTarget`] for normal resolution. It is pure: it never resolves names or touches the
//! network, and it checks the raw text so that no URL normalisation widens the accepted forms.

use std::net::{Ipv4Addr, Ipv6Addr};

/// The single selector a local engine alias names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum AliasTarget {
    /// `infohash=`: a swarm that still needs a catalog descriptor bound to it.
    Infohash([u8; 20]),
    /// `id=` or `content_id=`: a content id, resolved one hop through the catalog.
    ContentId([u8; 20]),
}

impl AliasTarget {
    pub(super) fn bytes(&self) -> &[u8; 20] {
        match self {
            Self::Infohash(bytes) | Self::ContentId(bytes) => bytes,
        }
    }

    pub(super) fn kind(&self) -> &'static str {
        match self {
            Self::Infohash(_) => "infohash",
            Self::ContentId(_) => "content-id",
        }
    }
}

/// How a catalog HLS manifest URL relates to the local-engine alias form.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Classification {
    /// Not a local engine URL: an ordinary origin, handed off unchanged.
    Origin,
    /// A strictly formed local engine alias.
    Alias(AliasTarget),
    /// A local engine URL that is not a supported alias. The reason is a fixed code that
    /// never contains the URL or its identifiers.
    Refused(&'static str),
}

const SELECTOR_KEYS: [&[u8]; 3] = [b"infohash", b"id", b"content_id"];

/// Classify a validated HLS manifest URL from a catalog descriptor.
///
/// A URL is a local engine candidate when its host is `localhost`, a dotted-digit host
/// starting with `127.`, or a bracketed loopback IPv6 literal, and its path starts with
/// `/ace/`. A candidate is an alias only in
/// this exact shape, and is refused otherwise:
///
/// - scheme `http://`, no userinfo and no `#` fragment anywhere;
/// - host a canonical literal loopback address (`127.0.0.0/8` dotted decimal, or `[::1]`),
///   never a name, with an optional canonical decimal port from 1 to 65535;
/// - path exactly `/ace/manifest.m3u8` or `/ace/getstream`;
/// - a query of `key=value` pairs, each percent-decoded strictly, holding exactly one of
///   `infohash`, `id` or `content_id` with a 40-hex value and no other key.
pub(super) fn classify(url: &str) -> Classification {
    if !is_candidate(url) {
        return Classification::Origin;
    }
    match strict_alias(url) {
        Ok(target) => Classification::Alias(target),
        Err(reason) => Classification::Refused(reason),
    }
}

/// Loose detection only: deciding that a URL is *not* a candidate keeps today's handoff.
fn is_candidate(url: &str) -> bool {
    let Some(rest) = strip_prefix_ignore_case(url, "http://")
        .or_else(|| strip_prefix_ignore_case(url, "https://"))
    else {
        return false;
    };
    let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (authority, after) = rest.split_at(end);
    let host_port = authority
        .rsplit_once('@')
        .map_or(authority, |(_, host)| host);
    let host = if let Some(bracketed) = host_port.strip_prefix('[') {
        let Some((literal, _)) = bracketed.split_once(']') else {
            return false;
        };
        let loopback = literal.parse::<Ipv6Addr>().is_ok_and(|address| {
            address.is_loopback() || address.to_ipv4_mapped().is_some_and(|v4| v4.is_loopback())
        });
        return loopback && after.starts_with("/ace/");
    } else {
        host_port
            .split_once(':')
            .map_or(host_port, |(host, _)| host)
    };
    let loopback_v4 = host.starts_with("127.")
        && host
            .bytes()
            .all(|byte| byte.is_ascii_digit() || byte == b'.');
    (host.eq_ignore_ascii_case("localhost") || loopback_v4) && after.starts_with("/ace/")
}

fn strip_prefix_ignore_case<'a>(value: &'a str, prefix: &str) -> Option<&'a str> {
    let head = value.get(..prefix.len())?;
    head.eq_ignore_ascii_case(prefix)
        .then(|| &value[prefix.len()..])
}

fn strict_alias(url: &str) -> Result<AliasTarget, &'static str> {
    let rest = url.strip_prefix("http://").ok_or("scheme")?;
    if url.contains('#') {
        return Err("fragment");
    }
    let slash = rest.find('/').ok_or("path")?;
    let (authority, path_query) = rest.split_at(slash);
    if authority.contains('@') {
        return Err("userinfo");
    }
    if authority.contains('?') {
        return Err("path");
    }
    check_authority(authority)?;
    let (path, query) = match path_query.split_once('?') {
        Some((path, query)) => (path, Some(query)),
        None => (path_query, None),
    };
    if path != "/ace/manifest.m3u8" && path != "/ace/getstream" {
        return Err("path");
    }
    selector(query.ok_or("selector_missing")?)
}

fn check_authority(authority: &str) -> Result<(), &'static str> {
    let port = if let Some(bracketed) = authority.strip_prefix('[') {
        let (literal, port) = bracketed.split_once(']').ok_or("host")?;
        let address: Ipv6Addr = literal.parse().map_err(|_| "host")?;
        if !address.is_loopback() || address.to_string() != literal {
            return Err("host");
        }
        port
    } else {
        let (literal, port) = match authority.find(':') {
            Some(colon) => authority.split_at(colon),
            None => (authority, ""),
        };
        let address: Ipv4Addr = literal.parse().map_err(|_| "host")?;
        if !address.is_loopback() || address.to_string() != literal {
            return Err("host");
        }
        port
    };
    if port.is_empty() {
        return Ok(());
    }
    let digits = port.strip_prefix(':').ok_or("port")?;
    let value: u16 = digits
        .bytes()
        .all(|byte| byte.is_ascii_digit())
        .then(|| digits.parse().ok())
        .flatten()
        .ok_or("port")?;
    if value == 0 || value.to_string() != digits {
        return Err("port");
    }
    Ok(())
}

fn selector(query: &str) -> Result<AliasTarget, &'static str> {
    let mut found: Option<(usize, [u8; 20])> = None;
    for pair in query.split('&') {
        let (key, value) = pair.split_once('=').ok_or("query")?;
        if key.is_empty() || value.contains('=') {
            return Err("query");
        }
        let key = percent_decode(key).ok_or("query")?;
        let value = percent_decode(value).ok_or("query")?;
        let index = SELECTOR_KEYS
            .iter()
            .position(|known| *known == key.as_slice())
            .ok_or("selector_unsupported")?;
        if let Some((seen, _)) = found {
            return Err(if seen == index {
                "selector_duplicate"
            } else {
                "selector_ambiguous"
            });
        }
        found = Some((index, hex40(&value).ok_or("selector_value")?));
    }
    match found.ok_or("selector_missing")? {
        (0, bytes) => Ok(AliasTarget::Infohash(bytes)),
        (_, bytes) => Ok(AliasTarget::ContentId(bytes)),
    }
}

/// Strict percent-decoding: every `%` must start a two-digit hex escape; `+` stays literal.
fn percent_decode(text: &str) -> Option<Vec<u8>> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            let high = hex_digit(*bytes.get(index + 1)?)?;
            let low = hex_digit(*bytes.get(index + 2)?)?;
            out.push((high << 4) | low);
            index += 3;
        } else {
            out.push(bytes[index]);
            index += 1;
        }
    }
    Some(out)
}

fn hex40(value: &[u8]) -> Option<[u8; 20]> {
    if value.len() != 40 {
        return None;
    }
    let mut bytes = [0; 20];
    for (slot, [high, low]) in bytes.iter_mut().zip(value.as_chunks::<2>().0) {
        *slot = (hex_digit(*high)? << 4) | hex_digit(*low)?;
    }
    Some(bytes)
}

fn hex_digit(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SELECTOR: [u8; 20] = [0x5a; 20];

    fn hex() -> String {
        ace_swarm::resolve::infohash_hex(&SELECTOR)
    }

    #[test]
    fn strict_aliases_name_one_typed_selector() {
        let hex = hex();
        let upper = hex.to_ascii_uppercase();
        let encoded: String = hex.bytes().map(|byte| format!("%{byte:02x}")).collect();
        for (url, target) in [
            (
                format!("http://127.0.0.1:6878/ace/manifest.m3u8?infohash={hex}"),
                AliasTarget::Infohash(SELECTOR),
            ),
            (
                format!("http://127.0.0.1/ace/getstream?id={upper}"),
                AliasTarget::ContentId(SELECTOR),
            ),
            (
                format!("http://127.8.9.10:1/ace/getstream?content_id={hex}"),
                AliasTarget::ContentId(SELECTOR),
            ),
            (
                format!("http://[::1]:6878/ace/getstream?%69d={encoded}"),
                AliasTarget::ContentId(SELECTOR),
            ),
            (
                format!("http://[::1]/ace/manifest.m3u8?infohash={hex}"),
                AliasTarget::Infohash(SELECTOR),
            ),
        ] {
            assert_eq!(classify(&url), Classification::Alias(target), "{url}");
        }
    }

    #[test]
    fn ordinary_origins_are_not_aliases() {
        let hex = hex();
        for url in [
            "https://cdn.example.test/live/master.m3u8?token=synthetic".to_owned(),
            format!("http://origin.example.test/ace/manifest.m3u8?infohash={hex}"),
            format!("http://127.0.0.1:8080/live/index.m3u8?id={hex}"),
            format!("http://127.0.0.1/acestream/manifest.m3u8?id={hex}"),
            format!("http://10.0.0.1/ace/getstream?id={hex}"),
            format!("http://[::2]/ace/getstream?id={hex}"),
            format!("http://[2001:db8::1]/ace/getstream?id={hex}"),
            format!("http://localhost.example.test/ace/getstream?id={hex}"),
            format!("http://127.example.test/ace/getstream?id={hex}"),
        ] {
            assert_eq!(classify(&url), Classification::Origin, "{url}");
        }
    }

    #[test]
    fn local_engine_urls_outside_the_strict_form_are_refused() {
        let hex = hex();
        let short = &hex[..39];
        for (url, reason) in [
            (
                format!("https://127.0.0.1/ace/getstream?id={hex}"),
                "scheme",
            ),
            (format!("HTTP://127.0.0.1/ace/getstream?id={hex}"), "scheme"),
            (
                format!("http://localhost:6878/ace/getstream?id={hex}"),
                "host",
            ),
            (format!("http://LOCALHOST/ace/getstream?id={hex}"), "host"),
            (format!("http://127.1/ace/getstream?id={hex}"), "host"),
            (format!("http://127.0.0.01/ace/getstream?id={hex}"), "host"),
            (
                format!("http://[::ffff:127.0.0.1]/ace/getstream?id={hex}"),
                "host",
            ),
            (
                format!("http://[0:0:0:0:0:0:0:1]/ace/getstream?id={hex}"),
                "host",
            ),
            (
                format!("http://user@127.0.0.1/ace/getstream?id={hex}"),
                "userinfo",
            ),
            (
                format!("http://127.0.0.1/ace/getstream?id={hex}#frag"),
                "fragment",
            ),
            (format!("http://127.0.0.1:/ace/getstream?id={hex}"), "port"),
            (format!("http://127.0.0.1:0/ace/getstream?id={hex}"), "port"),
            (
                format!("http://127.0.0.1:06878/ace/getstream?id={hex}"),
                "port",
            ),
            (
                format!("http://127.0.0.1:65536/ace/getstream?id={hex}"),
                "port",
            ),
            (
                format!("http://127.0.0.1:+80/ace/getstream?id={hex}"),
                "port",
            ),
            (format!("http://127.0.0.1/ace/getstream/?id={hex}"), "path"),
            (format!("http://127.0.0.1/ace/%67etstream?id={hex}"), "path"),
            (
                format!("http://127.0.0.1/ace/x/../getstream?id={hex}"),
                "path",
            ),
            (format!("http://127.0.0.1/ace/r/{hex}/token"), "path"),
            (
                "http://127.0.0.1/ace/getstream".to_owned(),
                "selector_missing",
            ),
            ("http://127.0.0.1/ace/getstream?".to_owned(), "query"),
            (format!("http://127.0.0.1/ace/getstream?id={hex}&"), "query"),
            (format!("http://127.0.0.1/ace/getstream?&id={hex}"), "query"),
            ("http://127.0.0.1/ace/getstream?id".to_owned(), "query"),
            (
                format!("http://127.0.0.1/ace/getstream?=x&id={hex}"),
                "query",
            ),
            (
                format!("http://127.0.0.1/ace/getstream?id={hex}=x"),
                "query",
            ),
            (
                format!("http://127.0.0.1/ace/getstream?id=%zz{hex}"),
                "query",
            ),
            (format!("http://127.0.0.1/ace/getstream?id={hex}%"), "query"),
            (
                format!("http://127.0.0.1/ace/getstream?id={hex}&pid=1"),
                "selector_unsupported",
            ),
            (
                format!("http://127.0.0.1/ace/getstream?ID={hex}"),
                "selector_unsupported",
            ),
            (
                format!("http://127.0.0.1/ace/getstream?id+={hex}"),
                "selector_unsupported",
            ),
            (
                format!("http://127.0.0.1/ace/getstream?id={hex}&id={hex}"),
                "selector_duplicate",
            ),
            (
                format!("http://127.0.0.1/ace/getstream?id={hex}&infohash={hex}"),
                "selector_ambiguous",
            ),
            (
                format!("http://127.0.0.1/ace/getstream?content_id={hex}&id={hex}"),
                "selector_ambiguous",
            ),
            (
                format!("http://127.0.0.1/ace/getstream?id={short}"),
                "selector_value",
            ),
            (
                format!("http://127.0.0.1/ace/getstream?id={hex}0"),
                "selector_value",
            ),
            (
                format!("http://127.0.0.1/ace/getstream?id={short}g"),
                "selector_value",
            ),
            (
                format!("http://127.0.0.1/ace/getstream?id=+{short}"),
                "selector_value",
            ),
            (
                format!("http://127.0.0.1/ace/getstream?id=cid:{hex}"),
                "selector_value",
            ),
        ] {
            assert_eq!(classify(&url), Classification::Refused(reason), "{url}");
        }
    }
}
