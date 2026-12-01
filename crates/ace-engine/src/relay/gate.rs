//! Who may ask the relay, and how often (spec §5.1, §5.7): bearer tokens and one bounded token
//! bucket per token, and a bounded write limit per `key:` name owner (spec §5.5).
//!
//! Tokens are kept only as SHA-256 digests and compared without an early exit. With no tokens
//! configured (allowed only on a loopback bind) every caller shares one bucket.

use sha2::{Digest, Sha256};
use std::collections::HashMap;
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

/// Record publishes accepted per name owner (public key) per window, whatever the token.
pub(super) const WRITES_PER_KEY: u32 = 30;
/// The window [`WRITES_PER_KEY`] counts over.
const WRITE_WINDOW: Duration = Duration::from_secs(60);
/// Owners tracked at once. When every slot holds a current window, a new owner waits for one
/// to end: the table never grows past this.
pub(super) const MAX_WRITE_KEYS: usize = 4096;

/// A fixed-window count of record publishes per `key:` owner, bounded in owners.
pub(super) struct KeyWrites {
    windows: Mutex<HashMap<[u8; 32], (Instant, u32)>>,
}

impl KeyWrites {
    pub(super) fn new() -> Self {
        Self {
            windows: Mutex::default(),
        }
    }

    /// Count one publish for `key`, or say how long until it fits.
    pub(super) fn take(&self, key: &[u8; 32]) -> Result<(), Duration> {
        let now = Instant::now();
        let mut windows = self.windows.lock().unwrap();
        let current = |start: &Instant| now.saturating_duration_since(*start) < WRITE_WINDOW;
        if !windows.contains_key(key) && windows.len() >= MAX_WRITE_KEYS {
            windows.retain(|_, (start, _)| current(start));
            if windows.len() >= MAX_WRITE_KEYS {
                return Err(WRITE_WINDOW);
            }
        }
        let (start, count) = windows.entry(*key).or_insert((now, 0));
        if !current(start) {
            *start = now;
            *count = 0;
        }
        if *count >= WRITES_PER_KEY {
            let left = WRITE_WINDOW.saturating_sub(now.saturating_duration_since(*start));
            return Err(Duration::from_secs(
                left.as_secs_f64().ceil().max(1.0) as u64
            ));
        }
        *count += 1;
        Ok(())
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

    #[tokio::test(start_paused = true)]
    async fn record_writes_are_bounded_per_key_and_in_keys() {
        let writes = KeyWrites::new();
        for _ in 0..WRITES_PER_KEY {
            assert_eq!(writes.take(&[1; 32]), Ok(()));
        }
        assert_eq!(writes.take(&[1; 32]), Err(Duration::from_secs(60)));
        // Another owner has its own count.
        assert_eq!(writes.take(&[2; 32]), Ok(()));
        tokio::time::advance(Duration::from_secs(45)).await;
        assert_eq!(writes.take(&[1; 32]), Err(Duration::from_secs(15)));
        tokio::time::advance(Duration::from_secs(15)).await;
        assert_eq!(writes.take(&[1; 32]), Ok(()));
        // A full table of current windows refuses a new owner until one ends.
        let full = KeyWrites::new();
        for index in 0..MAX_WRITE_KEYS {
            let mut key = [0; 32];
            key[..8].copy_from_slice(&(index as u64).to_be_bytes());
            assert_eq!(full.take(&key), Ok(()));
        }
        assert_eq!(full.take(&[0xff; 32]), Err(Duration::from_secs(60)));
        tokio::time::advance(Duration::from_secs(60)).await;
        assert_eq!(full.take(&[0xff; 32]), Ok(()));
        assert!(full.windows.lock().unwrap().len() <= MAX_WRITE_KEYS);
    }
}
