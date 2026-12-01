//! The client side of the HTTP API `/v1` (spec §5), without the HTTP: what a reply means.
//!
//! A transport hands [`classify`] the status, the few headers the protocol uses and the body,
//! already bounded. The result is one of the spec's outcomes, or "not applicable" (`400
//! unsupported_namespace`) or "not modified" (`304`). Whether a found answer is *usable* is
//! decided afterwards by [`crate::trust::Checker::accept`].

use crate::json::{self, Object};
use crate::name::Name;
use crate::record::{DecodeError, RecordSet, WireContent, WireProvenance, WireRecord, WireSet};
use serde::Deserialize;
use std::fmt;
use std::time::Duration;

/// Largest single response body a client reads (spec §5.6 `max_response_bytes`).
pub const MAX_RESPONSE_BYTES: usize = 2 * 1024 * 1024;
/// Largest `/v1/info` body a client reads. The document is small; this is generous.
pub const MAX_INFO_BYTES: usize = 64 * 1024;
/// Largest reuse time of a found answer (spec §5.3).
pub const MAX_TTL: Duration = Duration::from_secs(86_400);
/// Largest negative TTL; larger values are clamped (spec §5.3).
pub const MAX_NEGATIVE_TTL: Duration = Duration::from_secs(3_600);
/// Longest wait a client honours from `Retry-After` (spec §5.7).
pub const MAX_RETRY_AFTER: Duration = Duration::from_secs(600);
/// Bearer tokens are 16 to 512 characters of the RFC 6750 `b64token` alphabet (spec §5.1).
pub const TOKEN_LENGTH: std::ops::RangeInclusive<usize> = 16..=512;

/// The parts of an HTTP reply the protocol uses.
#[derive(Clone, Copy, Debug, Default)]
pub struct Reply<'a> {
    pub status: u16,
    pub cache_control: Option<&'a str>,
    pub retry_after: Option<&'a str>,
    pub etag: Option<&'a str>,
    pub body: &'a [u8],
}

/// A found answer, decoded but not yet checked.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Found {
    pub set: RecordSet,
    /// The answer's `ttl`, clamped to [`MAX_TTL`]. The checker caps it further by expiry.
    pub ttl: Duration,
    /// A relay served a cached answer after its upstream failed: never stored.
    pub stale: bool,
    /// The strong validator to revalidate with.
    pub etag: Option<String>,
}

/// Why a source gave no definitive answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unavailable {
    /// `503`, `429` or another reply asking to come back later, with its `Retry-After`
    /// (clamped to [`MAX_RETRY_AFTER`]) when it gave one.
    Busy { retry_after: Option<Duration> },
    /// `401` or `403`: the token is missing, invalid or lacks permission. A configuration
    /// error.
    Unauthorized,
    /// Any other status, including redirects and a `404` without a `not_found` body.
    Status(u16),
    /// A reply whose body breaks the protocol.
    Malformed,
    /// `508`: a relay refused to forward this lookup (`loop_detected`, `hop_limit`). It is about
    /// this one lookup, whose `Open-Resolver-Via` a caller may have forged, never about the
    /// source being down: it is never remembered as an outage (spec §8).
    Loop,
    /// `504`: a relay is up, but its own sources gave no answer for this lookup
    /// (`upstream_unavailable`). Never remembered as an outage of the relay (spec §8).
    Upstream,
}

impl Unavailable {
    /// Whether this is about one lookup only, never the source being down (spec §7.2): such
    /// a reply never enters the outage memory.
    pub fn is_per_lookup(&self) -> bool {
        matches!(self, Self::Loop | Self::Upstream)
    }
}

impl fmt::Display for Unavailable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Busy { .. } => f.write_str("busy"),
            Self::Unauthorized => f.write_str("unauthorized"),
            Self::Status(status) => write!(f, "http {status}"),
            Self::Malformed => f.write_str("malformed reply"),
            Self::Loop => f.write_str("relay loop or hop limit"),
            Self::Upstream => f.write_str("the relay's sources gave no answer"),
        }
    }
}

/// What one reply means (spec §5.7 "How a client maps responses").
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    Found(Box<Found>),
    /// Definitive: ask again only after `ttl`.
    NotFound {
        ttl: Duration,
    },
    Unavailable(Unavailable),
    /// `304`: the cached answer still stands, now reusable for `ttl` (from `max-age`).
    NotModified {
        ttl: Option<Duration>,
    },
    /// `400 unsupported_namespace`: the source does not serve the name's namespace.
    NotApplicable,
}

#[derive(Deserialize)]
struct WireAnswer {
    status: Option<String>,
    name: Option<String>,
    negative_ttl: Option<u64>,
    error: Option<Object<WireError>>,
}

#[derive(Deserialize)]
struct WireError {
    code: Option<String>,
}

/// Map a reply to `GET /v1/resolve/{requested}`.
pub fn classify(requested: &Name, reply: Reply<'_>) -> Outcome {
    let busy = || {
        Outcome::Unavailable(Unavailable::Busy {
            retry_after: reply.retry_after.and_then(retry_after),
        })
    };
    match reply.status {
        200 => match found(requested, reply) {
            Ok(found) => Outcome::Found(Box::new(found)),
            Err(_) => Outcome::Unavailable(Unavailable::Malformed),
        },
        304 => Outcome::NotModified {
            ttl: reply.cache_control.and_then(max_age),
        },
        404 => match json::decode::<WireAnswer>(reply.body) {
            Ok(WireAnswer {
                status: Some(status),
                name: Some(name),
                negative_ttl: Some(ttl),
                ..
            }) if status == "not_found" && Name::parse(&name).ok().as_ref() == Some(requested) => {
                Outcome::NotFound {
                    ttl: Duration::from_secs(ttl).min(MAX_NEGATIVE_TTL),
                }
            }
            // An unknown path, or a proxy's own 404: not definitive.
            _ => Outcome::Unavailable(Unavailable::Status(404)),
        },
        400 => match json::decode::<WireAnswer>(reply.body) {
            Ok(WireAnswer {
                error: Some(Object(WireError { code: Some(code) })),
                ..
            }) if code == "unsupported_namespace" => Outcome::NotApplicable,
            _ => Outcome::Unavailable(Unavailable::Status(400)),
        },
        401 | 403 => Outcome::Unavailable(Unavailable::Unauthorized),
        429 | 503 => busy(),
        504 => Outcome::Unavailable(Unavailable::Upstream),
        508 => Outcome::Unavailable(Unavailable::Loop),
        status => Outcome::Unavailable(Unavailable::Status(status)),
    }
}

fn found(requested: &Name, reply: Reply<'_>) -> Result<Found, DecodeError> {
    // The record set's members are listed here rather than flattened in: a flattened struct
    // buffers every unknown member before decoding, while a plain one skips them in place.
    #[derive(Deserialize)]
    struct WireFound {
        status: String,
        name: String,
        // Required even when empty (spec §3.6).
        #[serde(deserialize_with = "crate::record::bounded_chain")]
        chain: Vec<WireRecord>,
        content: Option<Object<WireContent>>,
        provenance: Option<Object<WireProvenance>>,
        ttl: u64,
        stale: Option<bool>,
    }
    let wire: WireFound = json::decode(reply.body).map_err(|_| DecodeError::Json)?;
    if wire.status != "found" {
        return Err(DecodeError::Json);
    }
    let set = RecordSet::from_wire(WireSet {
        name: wire.name,
        chain: wire.chain,
        content: wire.content,
        provenance: wire.provenance,
    })?;
    if set.name != *requested {
        // Checked again by the verifier; rejecting here keeps the outcome a misbehaviour.
        return Err(DecodeError::Name);
    }
    Ok(Found {
        set,
        ttl: Duration::from_secs(wire.ttl).min(MAX_TTL),
        stale: wire.stale.unwrap_or(false),
        etag: reply
            .etag
            .filter(|etag| strong_etag(etag))
            .map(str::to_owned),
    })
}

/// A strong entity tag (`"…"`, no `W/`), short and printable.
fn strong_etag(etag: &str) -> bool {
    etag.len() >= 2
        && etag.len() <= 256
        && etag.starts_with('"')
        && etag.ends_with('"')
        && etag[1..etag.len() - 1]
            .bytes()
            .all(|b| b == 0x21 || (0x23..=0x7e).contains(&b))
}

/// `max-age` from a `Cache-Control` value, clamped to [`MAX_TTL`]. Directives split only at
/// commas outside quoted strings, so a comma inside another directive's quoted value never
/// starts a directive (RFC 9111 §5.2). Several field lines are joined with `,` first.
pub fn max_age(cache_control: &str) -> Option<Duration> {
    seconds_directive(cache_control, "max-age").map(|age| age.min(MAX_TTL))
}

/// `stale-if-error` from a `Cache-Control` value (RFC 5861): how long after its `ttl` an
/// answer may still be used once its source fails. A relay never uses an answer stale for
/// longer than this (spec §7.2).
pub fn stale_if_error(cache_control: &str) -> Option<Duration> {
    seconds_directive(cache_control, "stale-if-error")
}

/// The delta-seconds value of directive `wanted`, split as described at [`max_age`].
fn seconds_directive(cache_control: &str, wanted: &str) -> Option<Duration> {
    let directive = |directive: &str| -> Option<Duration> {
        let (name, value) = directive.trim().split_once('=')?;
        if !name.trim().eq_ignore_ascii_case(wanted) {
            return None;
        }
        let seconds: u64 = value.trim().trim_matches('"').parse().ok()?;
        Some(Duration::from_secs(seconds))
    };
    let (mut quoted, mut escaped, mut start) = (false, false, 0);
    for (at, byte) in cache_control.bytes().enumerate() {
        match byte {
            _ if escaped => escaped = false,
            b'\\' if quoted => escaped = true,
            b'"' => quoted = !quoted,
            b',' if !quoted => {
                if let Some(age) = directive(&cache_control[start..at]) {
                    return Some(age);
                }
                start = at + 1;
            }
            _ => {}
        }
    }
    directive(&cache_control[start..])
}

/// A `Retry-After` in delta seconds, clamped to [`MAX_RETRY_AFTER`]. The protocol sends
/// seconds; an HTTP date is ignored.
pub fn retry_after(value: &str) -> Option<Duration> {
    let seconds: u64 = value.trim().parse().ok()?;
    Some(Duration::from_secs(seconds).min(MAX_RETRY_AFTER))
}

/// Whether `token` is a valid Bearer token (spec §5.1): 16 to 512 characters of the RFC 6750
/// `b64token` alphabet.
pub fn valid_token(token: &str) -> bool {
    TOKEN_LENGTH.contains(&token.len())
        && token.trim_end_matches('=').bytes().all(|b| {
            b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~' | b'+' | b'/')
        })
        && !token.starts_with('=')
}

/// What `GET /v1/info` says about a resolver (spec §5.6).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Info {
    /// The namespaces it answers, as tokens: the first [`MAX_INFO_NAMESPACES`] listed.
    /// Unknown tokens are kept and never matched.
    pub namespaces: Vec<String>,
    /// How many attestation keys it lists. A listed key is never trusted on that basis.
    pub attestation_keys: usize,
}

impl Info {
    /// Whether the resolver says it answers `namespace`.
    pub fn serves(&self, namespace: crate::Namespace) -> bool {
        self.namespaces
            .iter()
            .any(|token| token == namespace.token())
    }
}

/// How many `/v1/info` namespace tokens are kept; the rest are skipped unread. The spec
/// defines four namespaces.
pub const MAX_INFO_NAMESPACES: usize = 16;

/// The first [`MAX_INFO_NAMESPACES`] strings of an array; later elements are skipped
/// without being kept, so a long array costs no memory.
#[derive(Default)]
struct FirstTokens(Vec<String>);

impl<'de> Deserialize<'de> for FirstTokens {
    fn deserialize<D: serde::Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        struct Visit;
        impl<'de> serde::de::Visitor<'de> for Visit {
            type Value = FirstTokens;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("an array of strings")
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<FirstTokens, A::Error> {
                let mut kept = Vec::new();
                while kept.len() < MAX_INFO_NAMESPACES {
                    match seq.next_element::<String>()? {
                        Some(token) => kept.push(token),
                        None => return Ok(FirstTokens(kept)),
                    }
                }
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
                Ok(FirstTokens(kept))
            }
        }
        de.deserialize_seq(Visit)
    }
}

/// The length of an array, counted without keeping its elements.
#[derive(Default)]
struct Count(usize);

impl<'de> Deserialize<'de> for Count {
    fn deserialize<D: serde::Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        struct Visit;
        impl<'de> serde::de::Visitor<'de> for Visit {
            type Value = Count;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("an array")
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<Count, A::Error> {
                let mut n = 0;
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {
                    n += 1;
                }
                Ok(Count(n))
            }
        }
        de.deserialize_seq(Visit)
    }
}

/// Decode a `/v1/info` body. `None` when it is not an open resolver v1 document.
pub fn info(body: &[u8]) -> Option<Info> {
    #[derive(Deserialize)]
    struct WireInfo {
        protocol: String,
        version: u64,
        // Required: a reply that omits it is not a usable info document, so the resolver is
        // asked for every namespace as if `/v1/info` had failed. An explicit `[]` is kept.
        namespaces: FirstTokens,
        #[serde(default)]
        attestation_keys: Count,
    }
    let wire: WireInfo = json::decode(body).ok()?;
    (wire.protocol == "open-resolver" && wire.version == 1).then_some(Info {
        namespaces: wire.namespaces.0,
        attestation_keys: wire.attestation_keys.0,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::tests::{KEY_DEMO, NOW};

    const PLACEHOLDER: &str = "acestream:0123456789abcdef0123456789abcdef01234567";

    fn name(text: &str) -> Name {
        Name::parse(text).unwrap()
    }

    fn reply(status: u16, body: &str) -> Reply<'_> {
        Reply {
            status,
            body: body.as_bytes(),
            ..Reply::default()
        }
    }

    fn found_body(ttl: &str) -> String {
        let set = KEY_DEMO.trim_end();
        format!(
            "{{\"status\":\"found\",{},\"ttl\":{ttl},\"stale\":false}}",
            &set[1..set.len() - 1]
        )
    }

    fn key_name() -> Name {
        RecordSet::decode(KEY_DEMO.trim_end().as_bytes())
            .unwrap()
            .name
    }

    #[test]
    fn found_answers_decode_with_their_ttl_and_validator() {
        let body = found_body("300");
        let outcome = classify(
            &key_name(),
            Reply {
                etag: Some("\"v7\""),
                ..reply(200, &body)
            },
        );
        let Outcome::Found(found) = outcome else {
            panic!("expected found, got {outcome:?}");
        };
        assert_eq!(found.ttl, Duration::from_secs(300));
        assert_eq!(found.etag.as_deref(), Some("\"v7\""));
        assert!(!found.stale);
        let _ = NOW;
        // Over-long ttls are clamped; a found answer for another name is malformed.
        let body = found_body("999999");
        let Outcome::Found(found) = classify(&key_name(), reply(200, &body)) else {
            panic!("expected found");
        };
        assert_eq!(found.ttl, MAX_TTL);
        assert_eq!(
            classify(&name(PLACEHOLDER), reply(200, &found_body("300"))),
            Outcome::Unavailable(Unavailable::Malformed)
        );
        assert_eq!(
            classify(&key_name(), reply(200, "{\"status\":\"found\"}")),
            Outcome::Unavailable(Unavailable::Malformed)
        );
    }

    #[test]
    fn only_a_well_formed_not_found_is_definitive() {
        let body =
            format!("{{\"status\":\"not_found\",\"name\":\"{PLACEHOLDER}\",\"negative_ttl\":300}}");
        assert_eq!(
            classify(&name(PLACEHOLDER), reply(404, &body)),
            Outcome::NotFound {
                ttl: Duration::from_secs(300)
            }
        );
        let long = body.replace("300", "99999");
        assert_eq!(
            classify(&name(PLACEHOLDER), reply(404, &long)),
            Outcome::NotFound {
                ttl: MAX_NEGATIVE_TTL
            }
        );
        for body in [
            "<html>not found</html>",
            "{\"error\":{\"code\":\"not_found\",\"message\":\"no route\"}}",
            &body.replace(
                PLACEHOLDER,
                "acestream:1111111111111111111111111111111111111111",
            ),
        ] {
            assert_eq!(
                classify(&name(PLACEHOLDER), reply(404, body)),
                Outcome::Unavailable(Unavailable::Status(404))
            );
        }
    }

    #[test]
    fn errors_and_busy_replies_are_unavailable() {
        let placeholder = name(PLACEHOLDER);
        let busy = Reply {
            retry_after: Some("30"),
            ..reply(503, "{\"status\":\"unavailable\"}")
        };
        assert_eq!(
            classify(&placeholder, busy),
            Outcome::Unavailable(Unavailable::Busy {
                retry_after: Some(Duration::from_secs(30))
            })
        );
        let limited = Reply {
            retry_after: Some("86400"),
            ..reply(429, "")
        };
        assert_eq!(
            classify(&placeholder, limited),
            Outcome::Unavailable(Unavailable::Busy {
                retry_after: Some(MAX_RETRY_AFTER)
            })
        );
        for status in [401, 403] {
            assert_eq!(
                classify(&placeholder, reply(status, "")),
                Outcome::Unavailable(Unavailable::Unauthorized)
            );
        }
        assert_eq!(
            classify(&placeholder, reply(508, "")),
            Outcome::Unavailable(Unavailable::Loop)
        );
        assert_eq!(
            classify(&placeholder, reply(504, "")),
            Outcome::Unavailable(Unavailable::Upstream)
        );
        assert!(Unavailable::Upstream.is_per_lookup() && Unavailable::Loop.is_per_lookup());
        assert!(!Unavailable::Busy { retry_after: None }.is_per_lookup());
        for status in [301, 302, 500, 502] {
            assert_eq!(
                classify(&placeholder, reply(status, "")),
                Outcome::Unavailable(Unavailable::Status(status))
            );
        }
        assert_eq!(
            classify(
                &placeholder,
                reply(
                    400,
                    "{\"error\":{\"code\":\"unsupported_namespace\",\"message\":\"no\"}}"
                )
            ),
            Outcome::NotApplicable
        );
        assert_eq!(
            classify(
                &placeholder,
                reply(400, "{\"error\":{\"code\":\"invalid_name\"}}")
            ),
            Outcome::Unavailable(Unavailable::Status(400))
        );
    }

    #[test]
    fn not_modified_carries_a_fresh_max_age() {
        let reply = Reply {
            cache_control: Some("private, max-age=120, stale-if-error=60"),
            ..reply(304, "")
        };
        assert_eq!(
            classify(&key_name(), reply),
            Outcome::NotModified {
                ttl: Some(Duration::from_secs(120))
            }
        );
    }

    #[test]
    fn headers_and_tokens_parse_strictly() {
        assert_eq!(max_age("no-store"), None);
        assert_eq!(max_age("Max-Age=5"), Some(Duration::from_secs(5)));
        assert_eq!(retry_after("Wed, 21 Oct 2026 07:28:00 GMT"), None);
        assert!(valid_token("abcdefghijklmnop"));
        assert!(valid_token("abc.def-ghi_jkl~mno+p/q=="));
        assert!(!valid_token("short"));
        assert!(!valid_token("has a space in it ok"));
        assert!(!valid_token("==abcdefghijklmnop"));
        assert!(!valid_token(&"a".repeat(513)));
        assert!(strong_etag("\"abc\""));
        assert!(!strong_etag("W/\"abc\""));
    }

    #[test]
    fn info_documents_decode() {
        let info = info(br#"{"protocol":"open-resolver","version":1,"namespaces":["sha256","acestream"],"media_types":[],"attestation_keys":["00"],"limits":{},"features":[]}"#).unwrap();
        assert!(info.serves(crate::Namespace::AceStream));
        assert!(!info.serves(crate::Namespace::Btih));
        assert_eq!(info.attestation_keys, 1);
        assert_eq!(
            super::info(br#"{"protocol":"open-resolver","version":2}"#),
            None
        );
    }

    #[test]
    fn info_keeps_a_bounded_number_of_tokens() {
        let mut body =
            String::from(r#"{"protocol":"open-resolver","version":1,"namespaces":["acestream""#);
        for _ in 1..1000 {
            body.push_str(r#","x""#);
        }
        body.push_str(r#"],"attestation_keys":["""#);
        for _ in 1..1000 {
            body.push_str(r#","""#);
        }
        body.push_str("]}");
        let info = info(body.as_bytes()).unwrap();
        assert_eq!(info.namespaces.len(), MAX_INFO_NAMESPACES);
        assert!(info.serves(crate::Namespace::AceStream));
        assert_eq!(info.attestation_keys, 1000);
        // Kept elements must still be strings.
        assert_eq!(
            super::info(br#"{"protocol":"open-resolver","version":1,"namespaces":[1]}"#),
            None
        );
    }

    #[test]
    fn max_age_splits_only_at_unquoted_commas() {
        assert_eq!(
            max_age("private, max-age=120"),
            Some(Duration::from_secs(120))
        );
        assert_eq!(
            max_age(r#"private, ext="a,max-age=600,b", max-age=0"#),
            Some(Duration::ZERO)
        );
        assert_eq!(
            max_age(r#"ext="a\",max-age=600", max-age=5"#),
            Some(Duration::from_secs(5))
        );
        assert_eq!(max_age(r#"ext="a,max-age=600""#), None);
        assert_eq!(
            stale_if_error("private, max-age=60, stale-if-error=0"),
            Some(Duration::ZERO)
        );
        assert_eq!(stale_if_error("private, max-age=60"), None);
    }

    #[test]
    fn info_needs_its_namespaces_member() {
        assert_eq!(info(br#"{"protocol":"open-resolver","version":1}"#), None);
        let empty = info(br#"{"protocol":"open-resolver","version":1,"namespaces":[]}"#).unwrap();
        assert!(empty.namespaces.is_empty());
    }

    #[test]
    fn a_found_answer_needs_its_chain_member() {
        let mut set: serde_json::Value = serde_json::from_str(KEY_DEMO.trim_end()).unwrap();
        let requested = name(set["name"].as_str().unwrap());
        set["status"] = "found".into();
        set["ttl"] = 60.into();
        let body = set.to_string();
        assert!(found(&requested, reply(200, &body)).is_ok());
        set.as_object_mut().unwrap().remove("chain");
        let body = set.to_string();
        assert!(found(&requested, reply(200, &body)).is_err());
    }
}
