//! Bounded HTTP response decoding and catalog document checks shared with registration.

use super::{
    checked_transport_file_hash, decode_hex20, ResolveError, CATALOG_RESPONSE_KEY,
    CATALOG_RESPONSE_LIMIT,
};
use base64ct::{Base64, Encoding};
use sha1::{Digest, Sha1};

pub(super) fn catalog_response_transport(
    body: &[u8],
    request_random: u64,
) -> Result<Vec<u8>, ResolveError> {
    let xml = catalog_response_text(body)?;
    let document = authenticated_catalog_document(xml, request_random)?;
    let root = document.root_element();
    let field = |tag| catalog_field(root, tag)?.ok_or(ResolveError::Catalog("missing catalog tag"));
    let torrent = field("torrent")?.trim();
    let checksum = field("checksum")?.trim();
    let expected = decode_hex20(checksum).ok_or(ResolveError::Catalog("bad checksum"))?;
    let transport = Base64::decode_vec(torrent)
        .map_err(|_| ResolveError::Catalog("bad catalog torrent base64"))?;

    if !checked_transport_file_hash(&transport, expected) {
        return Err(ResolveError::Catalog("checksum mismatch"));
    }
    Ok(transport)
}

/// A catalog response body as text, within the response size bound.
pub(crate) fn catalog_response_text(body: &[u8]) -> Result<&str, ResolveError> {
    if body.len() > CATALOG_RESPONSE_LIMIT {
        return Err(ResolveError::Catalog("catalog response too large"));
    }
    std::str::from_utf8(body).map_err(|_| ResolveError::Catalog("bad catalog utf-8"))
}

/// The text of the single `tag` child of a catalog response root, `None` when absent.
/// Duplicate or nested elements are ambiguous and rejected.
pub(crate) fn catalog_field<'a>(
    root: roxmltree::Node<'a, 'a>,
    tag: &str,
) -> Result<Option<&'a str>, ResolveError> {
    let mut elements = root.children().filter(|child| child.has_tag_name(tag));
    let Some(element) = elements.next() else {
        return Ok(None);
    };
    if elements.next().is_some() || element.children().any(|child| child.is_element()) {
        return Err(ResolveError::Catalog("ambiguous catalog tag"));
    }
    element
        .text()
        .map(Some)
        .ok_or(ResolveError::Catalog("empty catalog tag"))
}

/// Parse a catalog response and authenticate it as the engine does (note 62): a `response`
/// root whose `sig` signs the exact text, and whose `r` echoes this request's nonce.
pub(crate) fn authenticated_catalog_document(
    xml: &str,
    request_random: u64,
) -> Result<roxmltree::Document<'_>, ResolveError> {
    // Parse the whole document: substring searches can mistake comments, nested elements,
    // duplicate attributes or a second root for the response being authenticated.
    let document = roxmltree::Document::parse_with_options(
        xml,
        roxmltree::ParsingOptions {
            allow_dtd: false,
            nodes_limit: 4096,
            ..Default::default()
        },
    )
    .map_err(|_| ResolveError::Catalog("bad catalog xml"))?;
    let root = document.root_element();
    if !root.has_tag_name("response") {
        return Err(ResolveError::Catalog("bad catalog response root"));
    }
    let signature = root
        .attribute_node("sig")
        .ok_or(ResolveError::Catalog("missing catalog signature"))?;
    let expected_signature = signature.value();
    if expected_signature.len() != 40
        || !expected_signature
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    {
        return Err(ResolveError::Catalog("bad catalog signature"));
    }
    // The engine signs the original response text, removing the literal ` sig="..."`.
    // Never reserialize XML or normalize whitespace: those bytes are signed too.
    let attribute = format!(" sig=\"{expected_signature}\"");
    let range = signature.range();
    if range.start == 0 || xml.get(range.start - 1..range.end) != Some(attribute.as_str()) {
        return Err(ResolveError::Catalog("bad catalog signature attribute"));
    }
    let unsigned = xml.replace(&attribute, "");
    let mut hasher = Sha1::new();
    hasher.update(unsigned.as_bytes());
    hasher.update(CATALOG_RESPONSE_KEY);
    if hex::encode(hasher.finalize()) != expected_signature {
        return Err(ResolveError::Catalog("catalog signature mismatch"));
    }
    let response_random = root
        .attribute("r")
        .and_then(|value| value.parse::<u64>().ok())
        .ok_or(ResolveError::Catalog("bad catalog random"))?;
    if response_random != request_random {
        return Err(ResolveError::Catalog("catalog random mismatch"));
    }
    Ok(document)
}

pub(crate) fn http_response_body(response: &[u8]) -> Result<Vec<u8>, ResolveError> {
    let header_end = response
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or(ResolveError::Catalog("bad catalog http response"))?;
    let headers = std::str::from_utf8(&response[..header_end])
        .map_err(|_| ResolveError::Catalog("bad catalog http headers"))?;
    let mut lines = headers.split("\r\n");
    let status = lines
        .next()
        .ok_or(ResolveError::Catalog("missing catalog http status"))?;
    if !status.starts_with("HTTP/") || !status.contains(" 200 ") {
        return Err(ResolveError::Catalog("catalog http status"));
    }
    let (mut chunked, mut gzip) = (false, false);
    for line in lines {
        let lower = line.to_ascii_lowercase();
        chunked |= lower.starts_with("transfer-encoding:") && lower.contains("chunked");
        gzip |= lower.starts_with("content-encoding:") && lower.contains("gzip");
    }
    let body = &response[header_end + 4..];
    let body = if chunked {
        decode_chunked_body(body)?
    } else {
        body.to_vec()
    };
    if gzip {
        gunzip_bounded(&body)
    } else {
        Ok(body)
    }
}

/// Inflate a gzip body (sent when we advertise `Accept-Encoding: gzip` like the engine),
/// refusing anything that expands past the catalog response limit.
fn gunzip_bounded(body: &[u8]) -> Result<Vec<u8>, ResolveError> {
    use std::io::Read;
    let mut out = Vec::new();
    flate2::read::GzDecoder::new(body)
        .take(CATALOG_RESPONSE_LIMIT as u64 + 1)
        .read_to_end(&mut out)
        .map_err(|_| ResolveError::Catalog("bad catalog gzip body"))?;
    if out.len() > CATALOG_RESPONSE_LIMIT {
        return Err(ResolveError::Catalog("catalog response too large"));
    }
    Ok(out)
}

fn decode_chunked_body(mut body: &[u8]) -> Result<Vec<u8>, ResolveError> {
    let mut out = Vec::new();
    loop {
        let line_end = find_crlf(body).ok_or(ResolveError::Catalog("bad chunk size"))?;
        let size_line = std::str::from_utf8(&body[..line_end])
            .map_err(|_| ResolveError::Catalog("bad chunk size"))?;
        let size_hex = size_line.split(';').next().unwrap_or("").trim();
        // `from_str_radix` alone would accept a sign (`+3`), so check the digits first.
        if !size_hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(ResolveError::Catalog("bad chunk size"));
        }
        let size = usize::from_str_radix(size_hex, 16)
            .map_err(|_| ResolveError::Catalog("bad chunk size"))?;
        body = &body[line_end + 2..];

        if size == 0 {
            return Ok(out);
        }
        if body.len() < size + 2 {
            return Err(ResolveError::Catalog("truncated chunk"));
        }
        out.extend_from_slice(&body[..size]);
        if &body[size..size + 2] != b"\r\n" {
            return Err(ResolveError::Catalog("bad chunk terminator"));
        }
        body = &body[size + 2..];
    }
}

fn find_crlf(bytes: &[u8]) -> Option<usize> {
    bytes.windows(2).position(|w| w == b"\r\n")
}
