/// Metadata resolved alongside a stream.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StreamMetadata {
    pub title: Option<String>,
    /// Raw descriptor bitrate hint in bytes per second. Public API consumers convert to bits/s.
    pub bitrate: Option<u64>,
    pub categories: Vec<String>,
}

/// One raw metainfo `info.files` entry, positioned inside the torrent-wide byte span.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VodFile {
    /// Offset of the first byte inside the torrent-wide span.
    pub offset: u64,
    /// Byte length; zero is valid.
    pub length: u64,
    /// BEP 47 padding entry: occupies piece space, never selectable content.
    pub padding: bool,
}

/// A validated HTTP(S) HLS origin described by a transport descriptor. It is not a swarm:
/// callers hand the URL to a player (or the opt-in managed relay) and never cache it, because
/// a signed query may expire or rotate.
#[derive(Clone, PartialEq, Eq)]
pub struct HlsOrigin {
    pub manifest_url: String,
    pub metadata: StreamMetadata,
}

impl std::fmt::Debug for HlsOrigin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Signed origin URLs belong only in explicit playback responses.
        f.debug_struct("HlsOrigin").finish_non_exhaustive()
    }
}
