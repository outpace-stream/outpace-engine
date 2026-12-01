//! Names and namespaces (spec §2).
//!
//! A name is `namespace ":" body`. It is normalised once, before any lookup, cache key or
//! comparison: the namespace and hexadecimal bodies are lowercased, nothing else is folded, and
//! a name that does not match its namespace afterwards is rejected, never trimmed or guessed.
//! Hash-bodied names are held as bytes, so building or comparing one never allocates.

use std::fmt;

/// Longest accepted name, in bytes (spec §2.1).
pub const MAX_NAME_BYTES: usize = 256;
/// Longest `key:` label, in bytes (spec §2.5).
pub const MAX_LABEL_BYTES: usize = 64;

/// A registered namespace.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Namespace {
    /// `sha256:<64 hex>`: the SHA-256 of a payload.
    Sha256,
    /// `btih:<40 hex>`: a BitTorrent v1 infohash derived from a live payload.
    Btih,
    /// `key:<64 hex>[/label]`: a name owned by an ed25519 key (reserved for #616).
    Key,
    /// `acestream:<40 hex>`: an AceStream content id (compatibility).
    AceStream,
}

/// How an answer for a namespace earns trust (spec §2.3).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TrustClass {
    /// The client's own hash check makes any source's answer safe.
    SelfChecking,
    /// The name owner's signature makes any source's answer safe.
    SelfCertifying,
    /// Nothing binds the name: the answer is only as good as the source that vouches for it.
    Vouched,
}

impl Namespace {
    /// The namespace token, as written before the colon.
    pub const fn token(self) -> &'static str {
        match self {
            Self::Sha256 => "sha256",
            Self::Btih => "btih",
            Self::Key => "key",
            Self::AceStream => "acestream",
        }
    }

    pub const fn trust_class(self) -> TrustClass {
        match self {
            Self::Sha256 | Self::Btih => TrustClass::SelfChecking,
            Self::Key => TrustClass::SelfCertifying,
            Self::AceStream => TrustClass::Vouched,
        }
    }

    fn from_token(token: &str) -> Option<Self> {
        Some(match token {
            "sha256" => Self::Sha256,
            "btih" => Self::Btih,
            "key" => Self::Key,
            "acestream" => Self::AceStream,
            _ => return None,
        })
    }
}

impl fmt::Display for Namespace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.token())
    }
}

/// A normalised name.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Name {
    Sha256([u8; 32]),
    Btih([u8; 20]),
    /// The owner's public key and the optional label (the BEP 44 salt). Only the syntax is
    /// checked here; that the key is a usable curve point is checked with the pointer (#616).
    Key {
        key: [u8; 32],
        label: Option<Box<str>>,
    },
    AceStream([u8; 20]),
}

/// Why a name was rejected.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NameError {
    /// Not `namespace:body`, too long, or with characters the grammar forbids.
    Syntax,
    /// A well-formed namespace this client does not know, including private `x-` ones.
    UnsupportedNamespace,
    /// The body does not match its namespace.
    Body,
}

impl fmt::Display for NameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Syntax => "invalid name syntax",
            Self::UnsupportedNamespace => "unsupported namespace",
            Self::Body => "name body does not match its namespace",
        })
    }
}

impl std::error::Error for NameError {}

impl Name {
    pub fn namespace(&self) -> Namespace {
        match self {
            Self::Sha256(_) => Namespace::Sha256,
            Self::Btih(_) => Namespace::Btih,
            Self::Key { .. } => Namespace::Key,
            Self::AceStream(_) => Namespace::AceStream,
        }
    }

    /// Normalise and parse `text` (spec §2.1, §2.2).
    pub fn parse(text: &str) -> Result<Self, NameError> {
        if text.is_empty() || text.len() > MAX_NAME_BYTES {
            return Err(NameError::Syntax);
        }
        let (namespace, body) = text.split_once(':').ok_or(NameError::Syntax)?;
        let namespace = namespace.to_ascii_lowercase();
        let mut chars = namespace.bytes();
        let first_ok = chars.next().is_some_and(|b| b.is_ascii_lowercase());
        if !first_ok
            || namespace.len() > 16
            || !chars.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        {
            return Err(NameError::Syntax);
        }
        if body.is_empty()
            || !body
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'/' | b':'))
        {
            return Err(NameError::Syntax);
        }
        let namespace = Namespace::from_token(&namespace).ok_or(NameError::UnsupportedNamespace)?;
        Ok(match namespace {
            Namespace::Sha256 => Self::Sha256(hex_body(body)?),
            Namespace::Btih => Self::Btih(hex_body(body)?),
            Namespace::AceStream => Self::AceStream(hex_body(body)?),
            Namespace::Key => {
                let (key, label) = match body.split_once('/') {
                    Some((key, label)) => (key, Some(label)),
                    None => (body, None),
                };
                let label = match label {
                    None => None,
                    Some(label) if valid_label(label) => Some(label.into()),
                    Some(_) => return Err(NameError::Body),
                };
                Self::Key {
                    key: hex_body(key)?,
                    label,
                }
            }
        })
    }

    /// The 20-byte body of a `btih:` or `acestream:` name.
    pub fn hash20(&self) -> Option<&[u8; 20]> {
        match self {
            Self::Btih(hash) | Self::AceStream(hash) => Some(hash),
            _ => None,
        }
    }
}

/// Whether `label` is a valid `key:` label (spec §2.5): 1 to 64 bytes of lowercase letters,
/// digits, `.`, `_` and `-`, starting with a letter or digit. It becomes the BEP 44 salt.
pub fn valid_label(label: &str) -> bool {
    let bytes = label.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= MAX_LABEL_BYTES
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && bytes[1..].iter().all(|&b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-')
        })
}

fn hex_body<const N: usize>(body: &str) -> Result<[u8; N], NameError> {
    let bytes = body.as_bytes();
    if bytes.len() != N * 2 {
        return Err(NameError::Body);
    }
    let mut out = [0u8; N];
    for (index, [high, low]) in bytes.as_chunks::<2>().0.iter().enumerate() {
        out[index] = (nibble(*high)? << 4) | nibble(*low)?;
    }
    Ok(out)
}

fn nibble(byte: u8) -> Result<u8, NameError> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err(NameError::Body),
    }
}

fn write_hex(f: &mut fmt::Formatter<'_>, bytes: &[u8]) -> fmt::Result {
    for byte in bytes {
        write!(f, "{byte:02x}")?;
    }
    Ok(())
}

/// The normalised spelling.
impl fmt::Display for Name {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:", self.namespace())?;
        match self {
            Self::Sha256(hash) => write_hex(f, hash),
            Self::Btih(hash) | Self::AceStream(hash) => write_hex(f, hash),
            Self::Key { key, label } => {
                write_hex(f, key)?;
                match label {
                    Some(label) => write!(f, "/{label}"),
                    None => Ok(()),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HEX40: &str = "0123456789abcdef0123456789abcdef01234567";

    #[test]
    fn hash_names_normalise_to_lowercase_and_round_trip() {
        let name = Name::parse(&format!("AceStream:{}", HEX40.to_ascii_uppercase())).unwrap();
        assert_eq!(name.namespace(), Namespace::AceStream);
        assert_eq!(name.to_string(), format!("acestream:{HEX40}"));
        let btih = Name::parse(&format!("btih:{HEX40}")).unwrap();
        assert_eq!(btih.hash20(), name.hash20());
        assert_ne!(btih, name, "the namespace is part of the name");
        let sha = format!("sha256:{HEX40}{}", &HEX40[..24]);
        assert_eq!(Name::parse(&sha).unwrap().to_string(), sha);
    }

    #[test]
    fn key_names_keep_labels_exactly() {
        let key = "ab".repeat(32);
        let name = Name::parse(&format!("key:{}/news-2", key.to_ascii_uppercase())).unwrap();
        assert_eq!(name.to_string(), format!("key:{key}/news-2"));
        assert_eq!(name.namespace().trust_class(), TrustClass::SelfCertifying);
        assert_eq!(
            Name::parse(&format!("key:{key}/News")),
            Err(NameError::Body),
            "an uppercase label is invalid, not folded"
        );
        assert_eq!(Name::parse(&format!("key:{key}/")), Err(NameError::Body));
        assert!(Name::parse(&format!("key:{key}")).is_ok());
    }

    #[test]
    fn malformed_and_unknown_names_are_rejected() {
        for bad in [
            "",
            "acestream",
            ":abc",
            "1abc:00",
            "acestream: 00",
            "acestream:%00",
        ] {
            assert_eq!(Name::parse(bad), Err(NameError::Syntax), "{bad:?}");
        }
        assert_eq!(
            Name::parse("x-example:abc"),
            Err(NameError::UnsupportedNamespace)
        );
        assert_eq!(Name::parse("btih:0123"), Err(NameError::Body));
        assert_eq!(
            Name::parse(&format!("btih:{}", "g".repeat(40))),
            Err(NameError::Body)
        );
        assert_eq!(
            Name::parse(&format!("btih:{}", "a".repeat(MAX_NAME_BYTES))),
            Err(NameError::Syntax)
        );
    }

    #[test]
    fn trust_classes_follow_the_spec() {
        assert_eq!(Namespace::Sha256.trust_class(), TrustClass::SelfChecking);
        assert_eq!(Namespace::Btih.trust_class(), TrustClass::SelfChecking);
        assert_eq!(Namespace::AceStream.trust_class(), TrustClass::Vouched);
    }
}
