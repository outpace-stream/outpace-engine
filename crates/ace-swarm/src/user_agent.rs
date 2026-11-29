//! The one User-Agent Outpace sends on outbound HTTP.
//!
//! By default every request carries `outpace/<version>`, where the version is the workspace
//! version the daemon also reports from `/server/api?method=get_version`. With engine
//! camouflage on (`OUTPACE_ACESTREAM_IDENTITY=1`) every request carries the identity's
//! User-Agent instead ([`EngineIdentity::user_agent`]): the official engine's fixed
//! `... AceStream/<version>` value, or `OUTPACE_ACESTREAM_IDENTITY_USER_AGENT`. No request
//! type picks its own.
//!
//! UPnP traffic (SSDP discovery and cast control) sends the same value followed by the UPnP
//! protocol tokens the UPnP Device Architecture asks for ([`upnp`]); the product token is
//! still the one shared value.
//!
//! Requests made by third-party code that exposes no header hook (UPnP-IGD port mapping via
//! `igd-next`, which sends no User-Agent) are not covered.

use crate::engine_profile::{self, EngineIdentity};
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

/// The User-Agent for `identity`: Outpace's own without one, else the camouflaged value.
pub fn for_identity(identity: Option<&EngineIdentity>) -> &str {
    identity.map_or(OUTPACE, |identity| identity.user_agent.as_str())
}

/// The User-Agent for an outbound request now, after any identity was installed.
pub fn outbound() -> &'static str {
    for_identity(engine_profile::identity())
}

/// The User-Agent for a UPnP request (SSDP `M-SEARCH`, cast control): [`outbound`] followed
/// by [`UPNP_SUFFIX`].
pub fn upnp() -> &'static str {
    match engine_profile::identity() {
        None => OUTPACE_UPNP,
        // The identity is installed at most once and never replaced, so a value built after
        // it is installed stays right. Before installation the constant above is used and
        // nothing is cached.
        Some(identity) => {
            static CAMOUFLAGED: OnceLock<String> = OnceLock::new();
            CAMOUFLAGED.get_or_init(|| upnp_for(identity.user_agent.as_str()))
        }
    }
}

fn upnp_for(product: &str) -> String {
    format!("{product}{UPNP_SUFFIX}")
}

/// [`outbound`] as a header value, without copying it.
pub(crate) fn header() -> reqwest::header::HeaderValue {
    let value = outbound();
    // `EngineIdentity::new` only keeps a printable-ASCII User-Agent, so the fallback is
    // unreachable; it keeps this from ever panicking.
    if is_header_safe(value) {
        reqwest::header::HeaderValue::from_static(value)
    } else {
        reqwest::header::HeaderValue::from_static(OUTPACE)
    }
}

/// Whether `value` is printable ASCII, which every HTTP header value accepts.
pub(crate) fn is_header_safe(value: &str) -> bool {
    value.bytes().all(|b| (0x20..0x7f).contains(&b))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine_profile::Platform;

    #[test]
    fn default_is_outpace_and_the_workspace_version() {
        assert_eq!(for_identity(None), OUTPACE);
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
        // No identity is installed in unit tests.
        assert_eq!(upnp(), OUTPACE_UPNP);
    }

    #[test]
    fn camouflage_is_the_identity_value() {
        let identity = EngineIdentity::new(
            ("3.2.11".into(), 3_021_100),
            Platform::Linux,
            [0xab; 20],
            [0; 20],
            engine_profile::default_user_agent(Platform::Linux, "3.2.11"),
        );
        let camouflaged = for_identity(Some(&identity));
        assert_eq!(camouflaged, identity.user_agent);
        assert!(camouflaged.ends_with(" AceStream/3.2.11"));
        reqwest::header::HeaderValue::from_str(camouflaged).unwrap();
    }
}
