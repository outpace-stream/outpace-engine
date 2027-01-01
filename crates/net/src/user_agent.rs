//! The one User-Agent Outpace sends on outbound HTTP.
//!
//! By default every request carries `outpace/<version>`, where the version is the workspace
//! version the daemon also reports from `/server/api?method=get_version`. With engine
//! camouflage on (`OUTPACE_ACESTREAM_IDENTITY=1`) every request carries the identity's
//! User-Agent instead: the official engine's fixed `... AceStream/<version>` value, or
//! `OUTPACE_ACESTREAM_IDENTITY_USER_AGENT`. The AceStream identity sets it with [`install`]
//! when it is installed itself. No request type picks its own.
//!
//! UPnP traffic (SSDP discovery and cast control) sends the same value followed by the UPnP
//! protocol tokens the UPnP Device Architecture asks for ([`upnp`]); the product token is
//! still the one shared value.
//!
//! Requests made by third-party code that exposes no header hook (UPnP-IGD port mapping via
//! `igd-next`, which sends no User-Agent) are not covered.

use std::sync::OnceLock;

/// Outpace's own User-Agent: `outpace/<version>`.
pub const OUTPACE: &str = concat!("outpace/", env!("CARGO_PKG_VERSION"));

/// The protocol tokens UPnP requests append to the product token.
pub const UPNP_SUFFIX: &str = " UPnP/1.1 DLNADOC/1.50";

/// [`OUTPACE`] with [`UPNP_SUFFIX`].
const OUTPACE_UPNP: &str = concat!(
    "outpace/",
    env!("CARGO_PKG_VERSION"),
    " UPnP/1.1 DLNADOC/1.50"
);

static INSTALLED: OnceLock<&'static str> = OnceLock::new();

/// Replace [`OUTPACE`] on every outbound request for the rest of the process. Returns `false`,
/// changing nothing, when a value is already installed or `value` is not printable ASCII.
pub fn install(value: &'static str) -> bool {
    is_header_safe(value) && INSTALLED.set(value).is_ok()
}

/// The User-Agent for an outbound request now: the installed value, else [`OUTPACE`].
pub fn outbound() -> &'static str {
    INSTALLED.get().copied().unwrap_or(OUTPACE)
}

/// The User-Agent for a UPnP request (SSDP `M-SEARCH`, cast control): [`outbound`] followed
/// by [`UPNP_SUFFIX`].
pub fn upnp() -> &'static str {
    match INSTALLED.get() {
        None => OUTPACE_UPNP,
        // A value is installed at most once and never replaced, so one built after it is
        // installed stays right. Before installation the constant above is used and nothing
        // is cached.
        Some(installed) => {
            static WITH_SUFFIX: OnceLock<String> = OnceLock::new();
            WITH_SUFFIX.get_or_init(|| upnp_for(installed))
        }
    }
}

fn upnp_for(product: &str) -> String {
    format!("{product}{UPNP_SUFFIX}")
}

/// [`outbound`] as a header value, without copying it.
pub fn header() -> reqwest::header::HeaderValue {
    let value = outbound();
    // `install` only accepts a printable-ASCII User-Agent, so the fallback is
    // unreachable; it keeps this from ever panicking.
    if is_header_safe(value) {
        reqwest::header::HeaderValue::from_static(value)
    } else {
        reqwest::header::HeaderValue::from_static(OUTPACE)
    }
}

/// Whether `value` is printable ASCII, which every HTTP header value accepts.
pub fn is_header_safe(value: &str) -> bool {
    value.bytes().all(|b| (0x20..0x7f).contains(&b))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_is_outpace_and_the_workspace_version() {
        assert_eq!(outbound(), OUTPACE);
        assert_eq!(OUTPACE, format!("outpace/{}", env!("CARGO_PKG_VERSION")));
        reqwest::header::HeaderValue::from_static(OUTPACE);
        assert_eq!(header(), OUTPACE);
    }

    #[test]
    fn upnp_appends_the_protocol_tokens() {
        assert_eq!(OUTPACE_UPNP, upnp_for(OUTPACE));
        assert_eq!(
            upnp_for("Mozilla/5.0 x AceStream/3.2.11"),
            "Mozilla/5.0 x AceStream/3.2.11 UPnP/1.1 DLNADOC/1.50"
        );
        // Nothing is installed in unit tests.
        assert_eq!(upnp(), OUTPACE_UPNP);
    }

    #[test]
    fn a_value_that_is_no_header_is_refused() {
        assert!(!install("bad\r\nX: y"));
        assert_eq!(outbound(), OUTPACE);
    }
}
