//! The one User-Agent Outpace sends on outbound HTTP.
//!
//! By default every request carries `outpace/<version>`, where the version is the workspace
//! version the daemon also reports from `/server/api?method=get_version`. With engine
//! camouflage on (`OUTPACE_ACESTREAM_IDENTITY=1`) every request carries the identity's
//! User-Agent instead ([`EngineIdentity::user_agent`]): the official engine's fixed
//! `... AceStream/<version>` value, or `OUTPACE_ACESTREAM_IDENTITY_USER_AGENT`. No request
//! type picks its own.
//!
//! Requests made by third-party code that exposes no header hook (UPnP-IGD port mapping via
//! `igd-next`) are not covered.

use crate::engine_profile::{self, EngineIdentity};

/// Outpace's own User-Agent: `outpace/<version>`.
pub const OUTPACE: &str = concat!("outpace/", env!("CARGO_PKG_VERSION"));

/// The User-Agent for `identity`: Outpace's own without one, else the camouflaged value.
pub fn for_identity(identity: Option<&EngineIdentity>) -> &str {
    identity.map_or(OUTPACE, |identity| identity.user_agent.as_str())
}

/// The User-Agent for an outbound request now, after any identity was installed.
pub fn outbound() -> &'static str {
    for_identity(engine_profile::identity())
}

/// [`outbound`] as a header value, without copying it.
pub(crate) fn header() -> reqwest::header::HeaderValue {
    // `OUTPACE` is printable ASCII and the identity's value is validated as printable ASCII
    // (`engine_profile::parse_user_agent`), so `from_static` cannot panic.
    reqwest::header::HeaderValue::from_static(outbound())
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
