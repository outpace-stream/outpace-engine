//! Who may ask the relay, and how often (spec §5.1, §5.7): bearer tokens and one bounded token
//! bucket per token.
//!
//! Tokens are kept only as SHA-256 digests and compared without an early exit. With no tokens
//! configured (allowed only on a loopback bind) every caller shares one bucket.

use sha2::{Digest, Sha256};
use std::sync::Mutex;
use std::time::Duration;
use tokio::time::Instant;

/// Who made a request: the index of their token, or anyone when the relay has no tokens.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Caller(usize);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Denied {
    /// No `Authorization: Bearer` header.
    Missing,
    /// A token the relay does not accept, or a malformed header.
    Invalid,
}

struct Bucket {
    level: f64,
    at: Instant,
}

pub(super) struct Gate {
    tokens: Box<[[u8; 32]]>,
    /// One per token, or one shared when there are none. Fixed at startup: bounded.
    buckets: Mutex<Box<[Bucket]>>,
    /// Refill per second, and the bucket size (one minute's worth).
    rate: f64,
    burst: f64,
}

impl Gate {
    pub(super) fn new(tokens: &[[u8; 32]], per_minute: u32) -> Self {
        let burst = f64::from(per_minute);
        let now = Instant::now();
        Self {
            tokens: tokens.into(),
            buckets: Mutex::new(
                (0..tokens.len().max(1))
                    .map(|_| Bucket {
                        level: burst,
                        at: now,
                    })
                    .collect(),
            ),
            rate: burst / 60.0,
            burst,
        }
    }

    pub(super) fn requires_token(&self) -> bool {
        !self.tokens.is_empty()
    }

    /// Check the `Authorization` header value, if any.
    pub(super) fn authorize(&self, authorization: Option<&[u8]>) -> Result<Caller, Denied> {
        if self.tokens.is_empty() {
            return Ok(Caller(0));
        }
        let header = authorization.ok_or(Denied::Missing)?;
        // The scheme name is case-insensitive (RFC 9110 §11.1).
        // One or more spaces separate the scheme from the credential (RFC 6750 §2.1).
        let token = match header.split_at_checked(7) {
            Some((scheme, rest)) if scheme.eq_ignore_ascii_case(b"bearer ") => {
                rest.trim_ascii_start()
            }
            _ => return Err(Denied::Invalid),
        };
        let digest: [u8; 32] = Sha256::digest(token).into();
        let mut found = None;
        for (index, known) in self.tokens.iter().enumerate() {
            let differs = known
                .iter()
                .zip(digest.iter())
                .fold(0u8, |acc, (a, b)| acc | (a ^ b));
            if differs == 0 {
                found = Some(index);
            }
        }
        found.map(Caller).ok_or(Denied::Invalid)
    }

    /// Take `names` lookups from `caller`'s bucket, or say how long until they fit.
    pub(super) fn take(&self, caller: Caller, names: usize) -> Result<(), Duration> {
        let wanted = names as f64;
        let mut buckets = self.buckets.lock().unwrap();
        let bucket = &mut buckets[caller.0];
        let now = Instant::now();
        let elapsed = now.saturating_duration_since(bucket.at).as_secs_f64();
        bucket.level = (bucket.level + elapsed * self.rate).min(self.burst);
        bucket.at = now;
        if bucket.level >= wanted {
            bucket.level -= wanted;
            Ok(())
        } else {
            let wait = (wanted - bucket.level) / self.rate;
            Err(Duration::from_secs(wait.ceil().max(1.0) as u64))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn digest(token: &str) -> [u8; 32] {
        Sha256::digest(token.as_bytes()).into()
    }

    #[test]
    fn tokens_are_matched_by_digest() {
        let gate = Gate::new(
            &[digest("first-token-0123456"), digest("second-token-012345")],
            60,
        );
        assert_eq!(gate.authorize(None), Err(Denied::Missing));
        assert_eq!(
            gate.authorize(Some(b"Bearer second-token-012345")),
            Ok(Caller(1))
        );
        assert_eq!(
            gate.authorize(Some(b"Bearer wrong-token-0123456")),
            Err(Denied::Invalid)
        );
        assert_eq!(
            gate.authorize(Some(b"BEARER second-token-012345")),
            Ok(Caller(1))
        );
        assert_eq!(
            gate.authorize(Some(b"bEaReR   second-token-012345")),
            Ok(Caller(1))
        );
        assert_eq!(
            gate.authorize(Some(b"Basic second-token-012345")),
            Err(Denied::Invalid)
        );
        let open = Gate::new(&[], 60);
        assert!(!open.requires_token());
        assert_eq!(open.authorize(None), Ok(Caller(0)));
    }

    #[tokio::test(start_paused = true)]
    async fn each_token_has_its_own_bounded_bucket() {
        let gate = Gate::new(
            &[digest("first-token-0123456"), digest("second-token-012345")],
            60,
        );
        assert_eq!(gate.take(Caller(0), 60), Ok(()));
        assert_eq!(gate.take(Caller(0), 1), Err(Duration::from_secs(1)));
        assert_eq!(gate.take(Caller(1), 32), Ok(()));
        tokio::time::advance(Duration::from_secs(10)).await;
        assert_eq!(gate.take(Caller(0), 10), Ok(()));
        assert_eq!(gate.take(Caller(0), 32), Err(Duration::from_secs(32)));
        // An idle bucket refills only to its size.
        tokio::time::advance(Duration::from_secs(3600)).await;
        assert_eq!(gate.take(Caller(0), 60), Ok(()));
        assert!(gate.take(Caller(0), 1).is_err());
    }
}
