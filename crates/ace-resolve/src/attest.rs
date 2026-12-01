//! Signing resolver attestations (spec §3.5), for a resolver or relay that vouches for the
//! `acestream:` answers it serves with a key of its own (#614).
//!
//! An attestation states "this vouched-for name refers to this content between `i` and `x`". It
//! is signed over `"open-resolver-v1 attestation" 0x00 a`, where `a` is the canonical bencoding
//! of `{h, i, n, o, t, x}`. Clients check it with [`crate::record::verify_set`].

use crate::bencode::{put_bytes, put_int};
use crate::name::Name;
use crate::record::{
    Attestation, ContentRecord, Origin, ATTESTATION_DOMAIN, MAX_ATTESTATION_BYTES, MAX_VALIDITY,
};
use ed25519_dalek::{Signer, SigningKey};
use std::fmt;

/// An ed25519 attestation key pair. `Debug` never shows the secret.
pub struct AttestationKey {
    signing: SigningKey,
}

impl fmt::Debug for AttestationKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AttestationKey")
            .field("public", &crate::record::hex(&self.public()[..4]))
            .finish_non_exhaustive()
    }
}

impl AttestationKey {
    /// The key whose RFC 8032 secret seed is `seed`.
    pub fn from_seed(seed: &[u8; 32]) -> Self {
        Self {
            signing: SigningKey::from_bytes(seed),
        }
    }

    /// The public key, as `/v1/info` lists it and clients configure it.
    pub fn public(&self) -> [u8; 32] {
        self.signing.verifying_key().to_bytes()
    }

    /// Attest that `name` refers to `content` from `issued` until `expires` (Unix seconds),
    /// claiming `origin`. `None` when the window is empty or longer than 30 days, or the name
    /// is too long for an attestation.
    pub fn attest(
        &self,
        name: &Name,
        content: &ContentRecord,
        origin: Origin,
        issued: u64,
        expires: u64,
    ) -> Option<Attestation> {
        if expires <= issued || expires - issued > MAX_VALIDITY {
            return None;
        }
        let issued_int = i64::try_from(issued).ok()?;
        let expires_int = i64::try_from(expires).ok()?;
        let name = name.to_string();
        // Canonical: keys in byte order h, i, n, o, t, x.
        let mut body = Vec::with_capacity(160 + name.len());
        body.push(b'd');
        put_bytes(&mut body, b"h");
        put_bytes(&mut body, &content.hash().0);
        put_bytes(&mut body, b"i");
        put_int(&mut body, issued_int);
        put_bytes(&mut body, b"n");
        put_bytes(&mut body, name.as_bytes());
        put_bytes(&mut body, b"o");
        put_bytes(&mut body, origin.token().as_bytes());
        put_bytes(&mut body, b"t");
        put_bytes(&mut body, content.media_type().as_bytes());
        put_bytes(&mut body, b"x");
        put_int(&mut body, expires_int);
        body.push(b'e');
        if body.len() > MAX_ATTESTATION_BYTES {
            return None;
        }
        let mut message = Vec::with_capacity(ATTESTATION_DOMAIN.len() + body.len());
        message.extend_from_slice(ATTESTATION_DOMAIN);
        message.extend_from_slice(&body);
        Some(Attestation {
            key: self.public(),
            signature: self.signing.sign(&message).to_bytes(),
            body,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::tests::{ACESTREAM_ATTESTED as ATTESTED, NOW};
    use crate::record::{verify_set, ChainRecord, RecordSet};

    struct AnyPayload;

    impl crate::record::PayloadRules for AnyPayload {
        fn accepts(&self, _: &str, _: &[u8]) -> bool {
            true
        }
        fn btih(&self, _: &str, _: &[u8]) -> Option<[u8; 20]> {
            None
        }
        fn locator(&self, _: &str, _: &[u8]) -> Option<[u8; 20]> {
            None
        }
    }

    #[test]
    fn signing_the_vector_inputs_reproduces_the_vector_attestation() {
        let vector = RecordSet::decode(ATTESTED.trim_end().as_bytes()).unwrap();
        let [ChainRecord::Attestation(expected)] = vector.chain.as_slice() else {
            panic!("the vector has one attestation");
        };
        let key = AttestationKey::from_seed(&[2; 32]);
        assert_eq!(key.public(), expected.key);
        let signed = key
            .attest(
                &vector.name,
                &vector.content,
                Origin::Catalog,
                NOW,
                NOW + 86_400,
            )
            .unwrap();
        assert_eq!(&signed, expected);
    }

    #[test]
    fn a_signed_attestation_verifies_and_bad_windows_are_refused() {
        let vector = RecordSet::decode(ATTESTED.trim_end().as_bytes()).unwrap();
        let key = AttestationKey::from_seed(&[9; 32]);
        let attestation = key
            .attest(
                &vector.name,
                &vector.content,
                Origin::Operator,
                NOW,
                NOW + 60,
            )
            .unwrap();
        let set = RecordSet {
            chain: vec![ChainRecord::Attestation(attestation)],
            ..vector.clone()
        };
        let checked = verify_set(&vector.name, &set, &AnyPayload, NOW).unwrap();
        assert_eq!(checked.expires_at, Some(NOW + 60));
        assert_eq!(checked.attested[0].key, key.public());
        let attest = |issued, expires| {
            key.attest(
                &vector.name,
                &vector.content,
                Origin::Catalog,
                issued,
                expires,
            )
        };
        assert!(attest(NOW, NOW).is_none());
        assert!(attest(NOW, NOW + MAX_VALIDITY + 1).is_none());
        assert!(!format!("{key:?}").contains(&crate::record::hex(&[9; 32])));
    }
}
