//! Shape checks for AceStream's 40-hex identifiers: content ids and BitTorrent v1 infohashes.
//!
//! Both are 20 bytes written as case-insensitive hex. Callers own their prefix handling
//! (`cid:`, `ih:`, magnet `urn:btih:`) and their error text; this module only answers whether a
//! string has the shape and produces its canonical lowercase spelling.

/// Whether `id` is exactly 40 ASCII hex digits, in either case. Allocation-free.
#[inline]
pub(crate) fn is_hex40(id: &str) -> bool {
    id.len() == 40 && id.bytes().all(|b| b.is_ascii_hexdigit())
}

/// The canonical lowercase spelling of a 40-hex id, or `None` when `id` is not 40 hex digits.
pub(crate) fn normalize_hex40(id: &str) -> Option<String> {
    is_hex40(id).then(|| id.to_ascii_lowercase())
}

/// Public native identifiers must round-trip through the native selector, including ids
/// originating in compat sessions whose internal infohash key has no prefix.
pub(crate) fn native_public_stream_id<'a>(network: &str, id: &'a str) -> std::borrow::Cow<'a, str> {
    if network == "ace" {
        if let Some(hex) = normalize_hex40(id) {
            return std::borrow::Cow::Owned(format!("ih:{hex}"));
        }
    }
    std::borrow::Cow::Borrowed(id)
}

#[cfg(test)]
mod tests {
    use super::*;

    const LOWER: &str = "0123456789abcdef0123456789abcdef01234567";
    const MIXED: &str = "0123456789ABCDEF0123456789abcdef01234567";

    #[test]
    fn accepts_forty_hex_digits_in_either_case() {
        assert!(is_hex40(LOWER));
        assert!(is_hex40(MIXED));
        assert_eq!(normalize_hex40(MIXED).as_deref(), Some(LOWER));
        assert_eq!(normalize_hex40(LOWER).as_deref(), Some(LOWER));
    }

    #[test]
    fn rejects_wrong_length_non_hex_and_prefixed_ids() {
        for id in [
            "",
            &LOWER[..39],
            &format!("{LOWER}0"),
            "0123456789abcdef0123456789abcdef0123456g",
            &format!("cid:{}", &LOWER[..36]),
            // 40 bytes but not 40 ASCII characters.
            "\u{e9}123456789abcdef0123456789abcdef0123456",
        ] {
            assert!(!is_hex40(id), "{id:?}");
            assert_eq!(normalize_hex40(id), None, "{id:?}");
        }
    }
}
