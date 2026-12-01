//! The relay's settings (`OUTPACE_RESOLVER_*`), read once at startup.

use sha2::{Digest, Sha256};
use std::fmt;
use std::net::SocketAddr;

/// Default `OUTPACE_RESOLVER_RATE`: names per minute per token.
pub const DEFAULT_RATE: u32 = 120;
/// The smallest rate: a full batch must fit in the bucket.
pub const MIN_RATE: u32 = super::MAX_BATCH_NAMES as u32;
pub const MAX_RATE: u32 = 100_000;
/// Default `OUTPACE_RESOLVER_CACHE_ENTRIES`.
pub const DEFAULT_CACHE_ENTRIES: usize = 1024;
pub const MAX_CACHE_ENTRIES: usize = 16_384;
/// Most tokens the relay accepts.
pub const MAX_TOKENS: usize = 1024;

/// The 32-byte seed of the relay's attestation key. `Debug` never shows it.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct Seed(pub(crate) [u8; 32]);

impl fmt::Debug for Seed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[redacted]")
    }
}

/// Relay mode: `outpace serve` also answers the open resolver API `/v1` on its own listener.
/// Off unless `OUTPACE_RESOLVER_BIND` is set.
#[derive(Clone, PartialEq, Eq)]
pub struct RelaySettings {
    pub bind: SocketAddr,
    /// SHA-256 of each accepted bearer token; the tokens themselves are not kept.
    pub(crate) tokens: Vec<[u8; 32]>,
    /// Names per minute per token (and for all callers together when there are no tokens).
    pub rate_per_minute: u32,
    /// Cached answers kept, on disk and in memory. 0 disables the cache.
    pub cache_entries: usize,
    pub(crate) attestation_seed: Option<Seed>,
}

impl fmt::Debug for RelaySettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RelaySettings")
            .field("bind", &self.bind)
            .field("tokens", &self.tokens.len())
            .field("rate_per_minute", &self.rate_per_minute)
            .field("cache_entries", &self.cache_entries)
            .field("attestation_key", &self.attestation_seed.is_some())
            .finish()
    }
}

impl RelaySettings {
    /// A relay on `bind` with the defaults and no tokens.
    pub fn new(bind: SocketAddr) -> Self {
        Self {
            bind,
            tokens: Vec::new(),
            rate_per_minute: DEFAULT_RATE,
            cache_entries: DEFAULT_CACHE_ENTRIES,
            attestation_seed: None,
        }
    }

    /// Accept `token` as a bearer token. `Err` when it is not 16 to 512 RFC 6750 characters.
    pub fn with_token(mut self, token: &str) -> Result<Self, String> {
        self.add_token(token, "a token")?;
        Ok(self)
    }

    /// Sign every content-id answer with the attestation key whose seed is `seed`.
    pub fn with_attestation_seed(mut self, seed: [u8; 32]) -> Self {
        self.attestation_seed = Some(Seed(seed));
        self
    }

    pub fn token_count(&self) -> usize {
        self.tokens.len()
    }

    fn add_token(&mut self, token: &str, place: &str) -> Result<(), String> {
        if !ace_resolve::api::valid_token(token) {
            return Err(format!(
                "{place} is not 16 to 512 RFC 6750 bearer-token characters"
            ));
        }
        let digest: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        if self.tokens.contains(&digest) {
            return Err(format!("{place} repeats an earlier token"));
        }
        if self.tokens.len() >= MAX_TOKENS {
            return Err(format!("more than {MAX_TOKENS} relay tokens"));
        }
        self.tokens.push(digest);
        Ok(())
    }

    /// Refuse a relay that faces a network without tokens.
    pub fn validate(&self) -> Result<(), String> {
        if !self.bind.ip().is_loopback() && self.tokens.is_empty() {
            return Err(format!(
                "OUTPACE_RESOLVER_BIND {} is not a loopback address: set OUTPACE_RESOLVER_TOKENS or OUTPACE_RESOLVER_TOKENS_FILE; the relay never faces a network without tokens",
                self.bind
            ));
        }
        if !(MIN_RATE..=MAX_RATE).contains(&self.rate_per_minute) {
            return Err(format!(
                "OUTPACE_RESOLVER_RATE must be {MIN_RATE} to {MAX_RATE} names per minute"
            ));
        }
        if self.cache_entries > MAX_CACHE_ENTRIES {
            return Err(format!(
                "OUTPACE_RESOLVER_CACHE_ENTRIES must be at most {MAX_CACHE_ENTRIES}"
            ));
        }
        Ok(())
    }

    /// Read the settings from the environment. `None` when `OUTPACE_RESOLVER_BIND` is unset or
    /// empty. Diagnostics never show a token or the key.
    pub fn from_env() -> Result<Option<Self>, String> {
        let read = |name: &str| match std::env::var(name) {
            Ok(value) => Ok(Some(value)),
            Err(std::env::VarError::NotPresent) => Ok(None),
            Err(std::env::VarError::NotUnicode(_)) => Err(format!("{name} must be valid UTF-8")),
        };
        Self::parse(&|name| read(name), &|path| {
            std::fs::read_to_string(path).ok()
        })
    }

    /// Parse the settings; `env` reads a variable and `read_file` a file.
    #[allow(clippy::type_complexity)]
    pub fn parse(
        env: &dyn Fn(&str) -> Result<Option<String>, String>,
        read_file: &dyn Fn(&str) -> Option<String>,
    ) -> Result<Option<Self>, String> {
        let others = [
            "OUTPACE_RESOLVER_TOKENS",
            "OUTPACE_RESOLVER_TOKENS_FILE",
            "OUTPACE_RESOLVER_RATE",
            "OUTPACE_RESOLVER_CACHE_ENTRIES",
            "OUTPACE_RESOLVER_ATTESTATION_KEY_FILE",
        ];
        let bind = env("OUTPACE_RESOLVER_BIND")?.filter(|value| !value.trim().is_empty());
        let Some(bind) = bind else {
            for name in others {
                if env(name)?.is_some_and(|value| !value.trim().is_empty()) {
                    return Err(format!("{name} needs OUTPACE_RESOLVER_BIND"));
                }
            }
            return Ok(None);
        };
        let bind: SocketAddr = bind.trim().parse().map_err(|_| {
            "OUTPACE_RESOLVER_BIND must be an address and port, such as 127.0.0.1:8653".to_owned()
        })?;
        let mut settings = Self::new(bind);
        if let Some(raw) = env("OUTPACE_RESOLVER_TOKENS")? {
            for (index, token) in raw.split(',').enumerate() {
                let token = token.trim();
                if !token.is_empty() {
                    settings.add_token(
                        token,
                        &format!("OUTPACE_RESOLVER_TOKENS entry {}", index + 1),
                    )?;
                }
            }
        }
        if let Some(path) = env("OUTPACE_RESOLVER_TOKENS_FILE")? {
            let text = read_file(path.trim())
                .ok_or("cannot read OUTPACE_RESOLVER_TOKENS_FILE".to_owned())?;
            for (index, line) in text.lines().enumerate() {
                let line = line.trim();
                if !line.is_empty() && !line.starts_with('#') {
                    settings.add_token(
                        line,
                        &format!("OUTPACE_RESOLVER_TOKENS_FILE line {}", index + 1),
                    )?;
                }
            }
        }
        if let Some(raw) = env("OUTPACE_RESOLVER_RATE")? {
            settings.rate_per_minute = raw.trim().parse().map_err(|_| {
                format!("OUTPACE_RESOLVER_RATE must be {MIN_RATE} to {MAX_RATE} names per minute")
            })?;
        }
        if let Some(raw) = env("OUTPACE_RESOLVER_CACHE_ENTRIES")? {
            settings.cache_entries = raw.trim().parse().map_err(|_| {
                format!("OUTPACE_RESOLVER_CACHE_ENTRIES must be 0 to {MAX_CACHE_ENTRIES}")
            })?;
        }
        if let Some(path) = env("OUTPACE_RESOLVER_ATTESTATION_KEY_FILE")? {
            let text = read_file(path.trim())
                .ok_or("cannot read OUTPACE_RESOLVER_ATTESTATION_KEY_FILE".to_owned())?;
            let seed = parse_seed(text.trim()).ok_or(
                "OUTPACE_RESOLVER_ATTESTATION_KEY_FILE must hold a 64-hex ed25519 secret seed"
                    .to_owned(),
            )?;
            settings.attestation_seed = Some(Seed(seed));
        }
        settings.validate()?;
        Ok(Some(settings))
    }
}

fn parse_seed(text: &str) -> Option<[u8; 32]> {
    if text.len() != 64 {
        return None;
    }
    hex::decode(text).ok()?.try_into().ok()
}
