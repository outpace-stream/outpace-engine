//! The search sources of this engine, and one search across several of them.
//!
//! [`SearchSources`] asks the selected sources at the same time and merges their pages into one.
//! A source that fails is reported next to the results of the others.
use crate::config::Config;
use base64ct::{Base64UrlUnpadded, Encoding};
use serde::Serialize;
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use stream_core::search::{
    SearchFailure, SearchResult, SearchSource, SearchSourceError, SourcePage, SourceQuery,
};

const MAX_QUERY: usize = 256;
const MAX_LIMIT: usize = 50;
const DEFAULT_LIMIT: usize = 10;
const MAX_CURSOR: usize = 2048;
/// Results accepted from one source per page.
const MAX_RESULTS: usize = 200;
/// A backstop above every source's own deadline, so one that hangs cannot hold the others.
const SOURCE_DEADLINE: Duration = Duration::from_secs(12);

/// How one source is configured. The single list of sources this build knows: [`Setting::read`]
/// decides both what runs and what `GET /engine` reports.
struct Setting {
    id: &'static str,
    prop: &'static crate::props::Prop,
    read: fn(&Config) -> bool,
}

static SETTINGS: &[Setting] = &[Setting {
    id: "acestream",
    prop: &crate::props::COMPAT_SEARCH_ENABLED,
    read: |config| config.acestream_services.enabled && !config.peer_policy.is_private(),
}];

fn setting(id: &str) -> Option<&'static Setting> {
    SETTINGS.iter().find(|setting| setting.id == id)
}

/// The ids of the sources `config` turns on, in display order.
pub(crate) fn enabled_sources(config: &Config) -> Vec<&'static str> {
    SETTINGS
        .iter()
        .filter(|setting| (setting.read)(config))
        .map(|setting| setting.id)
        .collect()
}

struct Entry {
    source: Arc<dyn SearchSource>,
    enabled: AtomicBool,
}

/// The registered sources, in display order, each with its own switch.
#[derive(Default)]
pub struct SearchSources {
    entries: Vec<Entry>,
}

/// One item of `GET /search/sources`.
#[derive(Debug, Serialize)]
pub struct SourceInfo {
    pub id: &'static str,
    pub name: &'static str,
    pub enabled: bool,
    /// The property and the environment variable that switch it, when it has any.
    pub property: Option<&'static str>,
    pub env: Option<&'static str>,
}

/// A parsed `GET /search/streams` request.
#[derive(Debug, PartialEq, Eq)]
pub struct SearchRequest {
    text: String,
    limit: usize,
    /// `None` asks every source that is on.
    sources: Option<Vec<String>>,
    cursor: Option<Vec<Position>>,
}

/// Where one source's next page starts; `None` is its first page.
type Position = (String, Option<String>);

/// Why a whole request was refused, as opposed to one source failing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequestError {
    InvalidQuery,
    InvalidCursor,
    UnknownSource,
    /// No source is on, and the request named none.
    Disabled,
}

/// The merged answer of `GET /search/streams`.
#[derive(Debug, Serialize)]
pub struct MergedPage {
    pub results: Vec<MergedResult>,
    /// Every source that was asked, in display order.
    pub sources: Vec<SourceStatus>,
    /// Present while any asked source has more, or failed in a way worth trying again.
    pub next: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct MergedResult {
    pub source: &'static str,
    #[serde(flatten)]
    pub result: SearchResult,
}

#[derive(Debug, Serialize)]
pub struct SourceStatus {
    pub id: &'static str,
    pub name: &'static str,
    /// A `search_*` code, or `null` when the source answered.
    pub error: Option<&'static str>,
    /// Whole seconds to wait before asking this source again.
    pub retry_after: Option<u64>,
    pub more: bool,
}

impl SearchRequest {
    /// Duplicate and unknown parameters are refused, as on `GET /search`.
    pub fn parse(params: Vec<(String, String)>) -> Result<Self, RequestError> {
        let mut request = Self {
            text: String::new(),
            limit: DEFAULT_LIMIT,
            sources: None,
            cursor: None,
        };
        let mut seen = HashSet::new();
        for (name, value) in params {
            match name.as_str() {
                "query" if valid_text(&value, MAX_QUERY) => request.text = value,
                "limit" => {
                    request.limit = value
                        .parse()
                        .ok()
                        .filter(|limit| (1..=MAX_LIMIT).contains(limit))
                        .ok_or(RequestError::InvalidQuery)?;
                }
                "sources" => {
                    let ids: Vec<String> = value.split(',').map(str::to_owned).collect();
                    if !distinct(ids.iter()) {
                        return Err(RequestError::InvalidQuery);
                    }
                    request.sources = Some(ids);
                }
                "cursor" => {
                    request.cursor =
                        Some(decode_cursor(&value).ok_or(RequestError::InvalidCursor)?);
                }
                _ => return Err(RequestError::InvalidQuery),
            }
            if !seen.insert(name) {
                return Err(RequestError::InvalidQuery);
            }
        }
        Ok(request)
    }
}

impl SearchSources {
    pub fn new(sources: Vec<Arc<dyn SearchSource>>) -> Self {
        let entries = sources
            .into_iter()
            .map(|source| Entry {
                source,
                enabled: AtomicBool::new(false),
            })
            .collect();
        Self { entries }
    }

    /// Switch every source as `config` says. Searches already running finish.
    pub fn apply(&self, config: &Config) {
        for entry in &self.entries {
            if let Some(setting) = setting(entry.source.id()) {
                entry
                    .enabled
                    .store((setting.read)(config), Ordering::Relaxed);
            }
        }
    }

    pub fn list(&self) -> Vec<SourceInfo> {
        self.entries
            .iter()
            .map(|entry| {
                let prop = setting(entry.source.id()).map(|setting| setting.prop);
                SourceInfo {
                    id: entry.source.id(),
                    name: entry.source.name(),
                    enabled: entry.enabled.load(Ordering::Relaxed),
                    property: prop.map(|prop| prop.path),
                    env: prop.map(|prop| prop.env),
                }
            })
            .collect()
    }

    /// Ask the selected sources at once and merge what they return.
    pub async fn search(&self, request: SearchRequest) -> Result<MergedPage, RequestError> {
        let plan = self.plan(&request)?;
        let outcomes = futures::future::join_all(plan.iter().map(|(entry, cursor)| async {
            if !entry.enabled.load(Ordering::Relaxed) {
                return Outcome::Disabled;
            }
            let query = SourceQuery {
                text: request.text.clone(),
                limit: request.limit,
                cursor: cursor.clone(),
            };
            let answer = tokio::time::timeout(SOURCE_DEADLINE, entry.source.search(&query))
                .await
                .unwrap_or_else(|_| Err(SearchFailure::Timeout.into()));
            match answer {
                Ok(page) if valid_page(&page) => Outcome::Page(page),
                Ok(_) => Outcome::Failed(SearchFailure::InvalidResponse.into()),
                Err(error) => Outcome::Failed(error),
            }
        }))
        .await;

        let mut next: Vec<Position> = Vec::new();
        let mut statuses = Vec::with_capacity(plan.len());
        let mut pages = Vec::with_capacity(plan.len());
        for ((entry, cursor), outcome) in plan.into_iter().zip(outcomes) {
            let id = entry.source.id();
            let mut status = SourceStatus {
                id,
                name: entry.source.name(),
                error: None,
                retry_after: None,
                more: false,
            };
            match outcome {
                Outcome::Page(page) => {
                    status.more = page.next.is_some();
                    if page.next.is_some() {
                        next.push((id.to_owned(), page.next));
                    }
                    pages.push((id, page.results));
                }
                Outcome::Failed(error) => {
                    status.error = Some(code(error.failure));
                    status.retry_after = error.retry_after.map(whole_seconds);
                    // Keep the source's place, so the next page tries it again instead of
                    // silently leaving it out.
                    if error.failure != SearchFailure::InvalidQuery {
                        next.push((id.to_owned(), cursor));
                    }
                }
                Outcome::Disabled => status.error = Some("search_source_disabled"),
            }
            statuses.push(status);
        }
        Ok(MergedPage {
            results: interleave(pages),
            sources: statuses,
            next: (!next.is_empty()).then(|| encode_cursor(&next)),
        })
    }

    /// Which sources to ask, and from where, in display order.
    fn plan(&self, request: &SearchRequest) -> Result<Vec<(&Entry, Option<String>)>, RequestError> {
        let known = |id: &String| self.entries.iter().any(|entry| entry.source.id() == id);
        if let Some(ids) = &request.sources {
            if !ids.iter().all(known) {
                return Err(RequestError::UnknownSource);
            }
        }
        if let Some(positions) = &request.cursor {
            if !positions.iter().all(|(id, _)| known(id)) {
                return Err(RequestError::InvalidCursor);
            }
        }
        let plan: Vec<_> = self
            .entries
            .iter()
            .filter_map(|entry| {
                let id = entry.source.id();
                if let Some(ids) = &request.sources {
                    if !ids.iter().any(|wanted| wanted == id) {
                        return None;
                    }
                }
                match &request.cursor {
                    Some(positions) => positions
                        .iter()
                        .find(|(at, _)| at == id)
                        .map(|(_, cursor)| (entry, cursor.clone())),
                    None => (request.sources.is_some() || entry.enabled.load(Ordering::Relaxed))
                        .then_some((entry, None)),
                }
            })
            .collect();
        match (plan.is_empty(), &request.cursor) {
            (false, _) => Ok(plan),
            (true, None) => Err(RequestError::Disabled),
            // The cursor continues none of the sources the request names.
            (true, Some(_)) => Err(RequestError::InvalidCursor),
        }
    }
}

enum Outcome {
    Page(SourcePage),
    Failed(SearchSourceError),
    Disabled,
}

/// Take one entry (a group, or a result without one) from each source in turn. Scores are not
/// comparable across backends, so each source's own order is all the ranking there is.
fn interleave(pages: Vec<(&'static str, Vec<SearchResult>)>) -> Vec<MergedResult> {
    let mut merged = Vec::with_capacity(pages.iter().map(|(_, results)| results.len()).sum());
    let mut pages: Vec<_> = pages
        .into_iter()
        .map(|(id, results)| (id, results.into_iter().peekable()))
        .collect();
    while !pages.is_empty() {
        pages.retain_mut(|(source, results)| {
            let Some(first) = results.next() else {
                return false;
            };
            let group = first.group.clone();
            merged.push(MergedResult {
                source,
                result: first,
            });
            while let Some(result) =
                results.next_if(|result| group.is_some() && result.group == group)
            {
                merged.push(MergedResult { source, result });
            }
            true
        });
    }
    merged
}

/// Hold every source to the same bounds before its results reach a client.
fn valid_page(page: &SourcePage) -> bool {
    let list = |values: &[String], limit| {
        values.len() <= 32
            && values
                .iter()
                .all(|value| !value.is_empty() && valid_text(value, limit))
    };
    page.results.len() <= MAX_RESULTS
        && page.next.as_ref().is_none_or(|next| valid_text(next, 512))
        && page.results.iter().all(|result| {
            !result.network.is_empty()
                && result.network.len() <= 32
                && result
                    .network
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"_-".contains(&b))
                && !result.id.is_empty()
                && result.id.len() <= 512
                && result.id.bytes().all(|b| b.is_ascii_graphic())
                && valid_text(&result.name, 256)
                && result.group.as_ref().is_none_or(|g| valid_text(g, 256))
                && list(&result.categories, 64)
                && list(&result.languages, 16)
                && list(&result.countries, 16)
                && result
                    .availability
                    .is_none_or(|value| (0.0..=1.0).contains(&value))
        })
}

fn valid_text(value: &str, limit: usize) -> bool {
    value.len() <= limit && !value.chars().any(char::is_control)
}

fn distinct<'a>(mut ids: impl Iterator<Item = &'a String>) -> bool {
    let mut seen = HashSet::new();
    ids.all(|id| seen.insert(id))
}

fn whole_seconds(wait: Duration) -> u64 {
    wait.as_secs() + u64::from(wait.subsec_nanos() > 0)
}

fn code(failure: SearchFailure) -> &'static str {
    match failure {
        SearchFailure::InvalidQuery => "search_invalid_query",
        SearchFailure::InvalidResponse => "search_invalid_upstream_response",
        SearchFailure::TooLarge => "search_response_too_large",
        SearchFailure::Upstream => "search_upstream_unavailable",
        SearchFailure::Timeout => "search_timeout",
        SearchFailure::Busy => "search_busy",
        SearchFailure::RateLimited => "search_rate_limited",
        SearchFailure::Unavailable => "search_unavailable",
    }
}

fn encode_cursor(positions: &[Position]) -> String {
    let json = serde_json::to_vec(positions).expect("strings always serialize");
    Base64UrlUnpadded::encode_string(&json)
}

fn decode_cursor(cursor: &str) -> Option<Vec<Position>> {
    if cursor.len() > MAX_CURSOR {
        return None;
    }
    let json = Base64UrlUnpadded::decode_vec(cursor).ok()?;
    let positions: Vec<Position> = serde_json::from_slice(&json).ok()?;
    (!positions.is_empty() && distinct(positions.iter().map(|(id, _)| id))).then_some(positions)
}

#[cfg(test)]
mod tests;
