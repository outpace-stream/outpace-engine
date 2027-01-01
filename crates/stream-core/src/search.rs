//! The network-independent contract of a stream-name search backend.
//!
//! A *source* is where a result was found; its *network* is how it plays. They are not
//! one-to-one: one source may return streams of several networks, so every result names its own
//! playable `(network, id)` pair.
use serde::Serialize;
use std::time::Duration;

/// One page request to one source.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceQuery {
    /// What to look for; empty asks the source for whatever it lists by default.
    pub text: String,
    /// Entries wanted. A source that groups its streams counts a group as one entry.
    pub limit: usize,
    /// `None` for the first page, else a cursor this source returned in [`SourcePage::next`].
    pub cursor: Option<String>,
}

/// One page of results, best match first.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SourcePage {
    /// Results of one group must be consecutive.
    pub results: Vec<SearchResult>,
    /// Where the next page starts. Opaque to everyone but the source; `None` when this was the
    /// last page.
    pub next: Option<String>,
}

/// A stream a source found. Discovery data only: nothing here proves that it plays.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct SearchResult {
    /// The provider network that plays it, as in `/streams/{network}/{id}`.
    pub network: String,
    /// The stream id on that network's native routes.
    pub id: String,
    pub name: String,
    /// Shared by results that belong together, such as the variants of one channel.
    pub group: Option<String>,
    pub categories: Vec<String>,
    pub languages: Vec<String>,
    pub countries: Vec<String>,
    /// Bits per second.
    pub bitrate: Option<u64>,
    /// From 0.0 to 1.0.
    pub availability: Option<f64>,
    /// The source lists the stream but says it is switched off.
    pub disabled: bool,
}

/// Why a source returned no page.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SearchFailure {
    /// The source does not accept this query or cursor; asking again cannot help.
    InvalidQuery,
    InvalidResponse,
    TooLarge,
    Upstream,
    Timeout,
    Busy,
    RateLimited,
    Unavailable,
}

/// A failed page, and how long to wait before asking the source again when it knows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SearchSourceError {
    pub failure: SearchFailure,
    pub retry_after: Option<Duration>,
}

impl From<SearchFailure> for SearchSourceError {
    fn from(failure: SearchFailure) -> Self {
        Self {
            failure,
            retry_after: None,
        }
    }
}

/// A search backend. Each one owns whatever protects its upstream (cache, admission, rate limit,
/// deadline), so that one source cooling down never holds back another.
#[async_trait::async_trait]
pub trait SearchSource: Send + Sync {
    /// Stable lowercase id, used in the HTTP API and in choices that clients save.
    fn id(&self) -> &'static str;
    /// The name shown to people.
    fn name(&self) -> &'static str;
    /// Dropping the returned future must cancel the search.
    async fn search(&self, query: &SourceQuery) -> Result<SourcePage, SearchSourceError>;
}
