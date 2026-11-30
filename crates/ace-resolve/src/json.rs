//! The protocol's common JSON rules (spec §3.2), checked before a document is decoded.
//!
//! serde's derived decoders already reject a duplicate *known* member, a fraction, an exponent
//! or a negative number where an integer is expected. This pass adds what they cannot see:
//! duplicate members anywhere (including ignored ones), nesting deeper than [`MAX_DEPTH`], and
//! integers outside `0 ..= 2^53 - 1` or written with a fraction or exponent in any member.
//!
//! The pass allocates only for the member names of the objects it is inside, borrowed from the
//! document unless they contain escapes, and an object may have at most [`MAX_MEMBERS`]
//! members, so a hostile document cannot make the duplicate check large.

use serde::de::{DeserializeSeed, Deserializer, Error as _, MapAccess, SeqAccess, Visitor};
use std::borrow::Cow;
use std::collections::HashSet;
use std::fmt;

/// Deepest nesting of objects and arrays (spec §3.2).
pub const MAX_DEPTH: usize = 8;
/// Largest JSON integer (spec §3.2).
pub const MAX_INTEGER: u64 = (1 << 53) - 1;
/// Most members one object may have. A local limit, far above any object the protocol defines
/// (the largest has seven members); it bounds the duplicate check.
pub const MAX_MEMBERS: usize = 256;

/// Why a document breaks the common rules.
#[derive(Debug)]
pub struct JsonError(serde_json::Error);

impl fmt::Display for JsonError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid JSON document: {}", self.0)
    }
}

impl std::error::Error for JsonError {}

/// Check `document` against the common rules, then decode it as `T`, which must be a JSON
/// object: never a positional array.
pub fn decode<T: serde::de::DeserializeOwned>(document: &[u8]) -> Result<T, JsonError> {
    check(document)?;
    let mut deserializer = serde_json::Deserializer::from_slice(document);
    let Object(value) =
        <Object<T> as serde::Deserialize>::deserialize(&mut deserializer).map_err(JsonError)?;
    deserializer.end().map_err(JsonError)?;
    Ok(value)
}

/// A `T` decoded only from a JSON object. A derived struct decoder also fills its fields by
/// position from an array, which the protocol's object-shaped members never allow.
pub(crate) struct Object<T>(pub(crate) T);

impl<'de, T: serde::Deserialize<'de>> serde::Deserialize<'de> for Object<T> {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        struct Visit<T>(std::marker::PhantomData<T>);
        impl<'de, T: serde::Deserialize<'de>> Visitor<'de> for Visit<T> {
            type Value = Object<T>;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("an object")
            }
            fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Object<T>, A::Error> {
                T::deserialize(serde::de::value::MapAccessDeserializer::new(map)).map(Object)
            }
        }
        de.deserialize_map(Visit(std::marker::PhantomData))
    }
}

/// Check `document` against the common rules without decoding it.
pub fn check(document: &[u8]) -> Result<(), JsonError> {
    let mut deserializer = serde_json::Deserializer::from_slice(document);
    Walk { depth: 0 }
        .deserialize(&mut deserializer)
        .and_then(|()| deserializer.end())
        .map_err(JsonError)
}

#[derive(Clone, Copy)]
struct Walk {
    depth: usize,
}

impl Walk {
    fn nested<E: serde::de::Error>(self) -> Result<Self, E> {
        if self.depth >= MAX_DEPTH {
            return Err(E::custom("nesting too deep"));
        }
        Ok(Self {
            depth: self.depth + 1,
        })
    }
}

impl<'de> DeserializeSeed<'de> for Walk {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Walk {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a JSON value")
    }

    fn visit_bool<E>(self, _: bool) -> Result<(), E> {
        Ok(())
    }

    fn visit_unit<E>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_str<E>(self, _: &str) -> Result<(), E> {
        Ok(())
    }

    fn visit_u64<E: serde::de::Error>(self, value: u64) -> Result<(), E> {
        if value > MAX_INTEGER {
            return Err(E::custom("integer out of range"));
        }
        Ok(())
    }

    fn visit_i64<E: serde::de::Error>(self, value: i64) -> Result<(), E> {
        match u64::try_from(value) {
            Ok(value) => self.visit_u64(value),
            Err(_) => Err(E::custom("negative integer")),
        }
    }

    fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<(), E> {
        Err(E::custom(
            "number with a fraction, an exponent or out of range",
        ))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        let inner = self.nested()?;
        while seq.next_element_seed(inner)?.is_some() {}
        Ok(())
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        let inner = self.nested()?;
        let mut seen = HashSet::new();
        while let Some(key) = map.next_key_seed(Key)? {
            if seen.len() >= MAX_MEMBERS {
                return Err(A::Error::custom("too many members"));
            }
            if !seen.insert(key) {
                return Err(A::Error::custom("duplicate member"));
            }
            map.next_value_seed(inner)?;
        }
        Ok(())
    }
}

/// A member name, borrowed from the document when it has no escapes. (serde's own `Cow`
/// decoder always copies.)
struct Key;

impl<'de> DeserializeSeed<'de> for Key {
    type Value = Cow<'de, str>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_str(self)
    }
}

impl<'de> Visitor<'de> for Key {
    type Value = Cow<'de, str>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a member name")
    }

    fn visit_borrowed_str<E>(self, value: &'de str) -> Result<Self::Value, E> {
        Ok(Cow::Borrowed(value))
    }

    fn visit_str<E>(self, value: &str) -> Result<Self::Value, E> {
        Ok(Cow::Owned(value.to_owned()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn documents_within_the_rules_pass() {
        check(br#"{"a":[1,2,{"b":"c"}],"d":true,"e":null,"f":9007199254740991}"#).unwrap();
    }

    #[test]
    fn rule_breaking_documents_are_rejected() {
        for bad in [
            &br#"{"a":1,"a":2}"#[..],
            br#"{"x":{"u":1,"u":1}}"#,
            br#"{"a":1.0}"#,
            br#"{"a":1e3}"#,
            br#"{"a":-1}"#,
            br#"{"a":9007199254740992}"#,
            br#"{"a":1} x"#,
            b"\xef\xbb\xbf{}",
            br#"[[[[[[[[[]]]]]]]]]"#,
        ] {
            assert!(check(bad).is_err(), "{}", String::from_utf8_lossy(bad));
        }
        check(br#"[[[[[[[[]]]]]]]]"#).unwrap();
    }

    #[test]
    fn objects_have_a_bounded_number_of_members() {
        let object = |members: usize| {
            let body = (0..members)
                .map(|index| format!("\"{index}\":0"))
                .collect::<Vec<_>>()
                .join(",");
            format!("{{\"a\":{{{body}}}}}")
        };
        check(object(MAX_MEMBERS).as_bytes()).unwrap();
        assert!(check(object(MAX_MEMBERS + 1).as_bytes()).is_err());
        // Escaped and plain spellings of one name are the same member.
        assert!(check(br#"{"a":1,"\u0061":2}"#).is_err());
    }
}
