//! A strict reader for the small bencoded values the protocol signs: a pointer's `v` and an
//! attestation's `a` (spec §3.4, §3.5, §10 "Parsing").
//!
//! Only canonical input is accepted: dictionary keys strictly increasing (so no duplicates),
//! integers without leading zeros or `-0`, string lengths without leading zeros, at most
//! [`MAX_DEPTH`] nested containers, and no trailing bytes. Values borrow from the input.
//! Integers are unbounded (BEP 3): one is kept as its canonical digits and converted only when
//! a known field reads it, so an unknown field with a large integer never rejects the value.

/// Deepest container nesting accepted in `v` and `a` (spec §10).
pub const MAX_DEPTH: usize = 8;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Value<'a> {
    /// The canonical decimal digits, with a leading `-` when negative.
    Int(&'a [u8]),
    Bytes(&'a [u8]),
    List(Vec<Value<'a>>),
    /// Entries in canonical (strictly increasing key) order.
    Dict(Vec<(&'a [u8], Value<'a>)>),
}

impl<'a> Value<'a> {
    pub fn get(&self, key: &[u8]) -> Option<&Value<'a>> {
        match self {
            Self::Dict(entries) => entries
                .binary_search_by(|(k, _)| (*k).cmp(key))
                .ok()
                .map(|index| &entries[index].1),
            _ => None,
        }
    }

    pub fn as_bytes(&self) -> Option<&'a [u8]> {
        match self {
            Self::Bytes(bytes) => Some(bytes),
            _ => None,
        }
    }

    /// The integer, when it fits an `i64`.
    pub fn as_int(&self) -> Option<i64> {
        match self {
            // Canonical digits are ASCII, so the text conversion never fails.
            Self::Int(digits) => std::str::from_utf8(digits).ok()?.parse().ok(),
            _ => None,
        }
    }
}

/// The input is not canonical bencode.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NotCanonical;

/// Parse exactly one canonical value from the whole of `input`.
pub fn parse(input: &[u8]) -> Result<Value<'_>, NotCanonical> {
    let (value, rest) = value(input, 0)?;
    if rest.is_empty() {
        Ok(value)
    } else {
        Err(NotCanonical)
    }
}

fn value(input: &[u8], depth: usize) -> Result<(Value<'_>, &[u8]), NotCanonical> {
    match input.first() {
        Some(b'i') => {
            let end = input.iter().position(|&b| b == b'e').ok_or(NotCanonical)?;
            let digits = &input[1..end];
            let unsigned = digits.strip_prefix(b"-").unwrap_or(digits);
            let canonical = match unsigned {
                [] => false,
                [b'0'] => unsigned.len() == digits.len(),
                [first, ..] => *first != b'0' && unsigned.iter().all(u8::is_ascii_digit),
            };
            if !canonical {
                return Err(NotCanonical);
            }
            Ok((Value::Int(digits), &input[end + 1..]))
        }
        Some(b'l') | Some(b'd') => {
            if depth >= MAX_DEPTH {
                return Err(NotCanonical);
            }
            let dict = input[0] == b'd';
            let mut rest = &input[1..];
            let mut list = Vec::new();
            let mut entries: Vec<(&[u8], Value<'_>)> = Vec::new();
            loop {
                if let Some(after) = rest.strip_prefix(b"e") {
                    let value = if dict {
                        Value::Dict(entries)
                    } else {
                        Value::List(list)
                    };
                    return Ok((value, after));
                }
                if dict {
                    let (key, after) = string(rest)?;
                    if entries.last().is_some_and(|(last, _)| *last >= key) {
                        return Err(NotCanonical);
                    }
                    let (item, after) = value(after, depth + 1)?;
                    entries.push((key, item));
                    rest = after;
                } else {
                    let (item, after) = value(rest, depth + 1)?;
                    list.push(item);
                    rest = after;
                }
            }
        }
        Some(b'0'..=b'9') => {
            let (bytes, rest) = string(input)?;
            Ok((Value::Bytes(bytes), rest))
        }
        _ => Err(NotCanonical),
    }
}

fn string(input: &[u8]) -> Result<(&[u8], &[u8]), NotCanonical> {
    let colon = input.iter().position(|&b| b == b':').ok_or(NotCanonical)?;
    let digits = &input[..colon];
    let canonical = match digits {
        [] => false,
        [b'0'] => true,
        [first, ..] => *first != b'0' && digits.iter().all(u8::is_ascii_digit),
    };
    if !canonical || digits.len() > 9 {
        return Err(NotCanonical);
    }
    let length: usize = std::str::from_utf8(digits)
        .map_err(|_| NotCanonical)?
        .parse()
        .map_err(|_| NotCanonical)?;
    let rest = &input[colon + 1..];
    if rest.len() < length {
        return Err(NotCanonical);
    }
    Ok(rest.split_at(length))
}

/// Append the canonical encoding of a byte string.
pub fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(bytes.len().to_string().as_bytes());
    out.push(b':');
    out.extend_from_slice(bytes);
}

/// Append the canonical encoding of an integer.
pub fn put_int(out: &mut Vec<u8>, value: i64) {
    out.push(b'i');
    out.extend_from_slice(value.to_string().as_bytes());
    out.push(b'e');
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_values_parse() {
        let value = parse(b"d1:ai-3e1:bl0:i0ee1:c3:xyze").unwrap();
        assert_eq!(value.get(b"a").and_then(Value::as_int), Some(-3));
        assert_eq!(value.get(b"c").and_then(Value::as_bytes), Some(&b"xyz"[..]));
        assert_eq!(
            value.get(b"b"),
            Some(&Value::List(vec![Value::Bytes(b""), Value::Int(b"0")]))
        );
        assert_eq!(value.get(b"d"), None);
    }

    #[test]
    fn large_integers_parse_and_read_only_when_they_fit() {
        let value = parse(b"d1:ai9223372036854775808e1:bi-9223372036854775808ee").unwrap();
        assert_eq!(value.get(b"a").and_then(Value::as_int), None);
        assert_eq!(value.get(b"b").and_then(Value::as_int), Some(i64::MIN));
        // Still canonical only.
        assert_eq!(parse(b"i09223372036854775808e"), Err(NotCanonical));
    }

    #[test]
    fn non_canonical_values_are_rejected() {
        for bad in [
            &b"i-0e"[..],
            b"i03e",
            b"ie",
            b"i1",
            b"01:a",
            b"2:a",
            b"d1:bi1e1:ai1ee",
            b"d1:ai1e1:ai2ee",
            b"i1ei2e",
            b"x",
            b"",
            b"d1:ai1e",
        ] {
            assert_eq!(
                parse(bad),
                Err(NotCanonical),
                "{:?}",
                String::from_utf8_lossy(bad)
            );
        }
    }

    #[test]
    fn nesting_is_bounded() {
        let ok = format!("{}{}", "l".repeat(MAX_DEPTH), "e".repeat(MAX_DEPTH));
        assert!(parse(ok.as_bytes()).is_ok());
        let deep = format!("{}{}", "l".repeat(MAX_DEPTH + 1), "e".repeat(MAX_DEPTH + 1));
        assert_eq!(parse(deep.as_bytes()), Err(NotCanonical));
    }
}
