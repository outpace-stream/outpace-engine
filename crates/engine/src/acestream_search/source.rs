//! The AceStream service as one [`SearchSource`]. It reads the same validated, cached pages as
//! the compatibility `GET /search`, so both share one cache, rate limit and cooldown.
use super::{SearchError, SearchQuery, SearchService, MAX_PAGE};
use serde::Deserialize;
use std::time::Duration;
use stream_core::search::{
    SearchFailure, SearchResult, SearchSource, SearchSourceError, SourcePage, SourceQuery,
};

/// The parts of a [`super::normalize_response`] page a result needs.
#[derive(Deserialize)]
struct Envelope {
    result: Page,
}
#[derive(Deserialize)]
struct Page {
    total: u64,
    results: Vec<Group>,
}
#[derive(Deserialize)]
struct Group {
    name: String,
    items: Vec<Item>,
}
#[derive(Deserialize)]
struct Item {
    infohash: String,
    name: String,
    #[serde(default)]
    categories: Vec<String>,
    #[serde(default)]
    languages: Vec<String>,
    #[serde(default)]
    countries: Vec<String>,
    bitrate: Option<u64>,
    availability: Option<f64>,
    #[serde(default)]
    disabled: bool,
}

fn failure(error: SearchError) -> SearchFailure {
    match error {
        SearchError::InvalidQuery => SearchFailure::InvalidQuery,
        SearchError::InvalidResponse => SearchFailure::InvalidResponse,
        SearchError::Upstream => SearchFailure::Upstream,
        SearchError::TooLarge => SearchFailure::TooLarge,
        SearchError::InvalidSettings => SearchFailure::Unavailable,
        SearchError::RateLimited => SearchFailure::RateLimited,
        SearchError::Busy => SearchFailure::Busy,
        SearchError::Timeout => SearchFailure::Timeout,
    }
}

/// `<page>.<page_size>`: a page number means nothing without the size it was counted in.
fn parse_cursor(cursor: &str) -> Option<(u32, usize)> {
    let (page, size) = cursor.split_once('.')?;
    Some((page.parse().ok()?, size.parse().ok()?))
}

#[async_trait::async_trait]
impl SearchSource for SearchService {
    fn id(&self) -> &'static str {
        "acestream"
    }
    fn name(&self) -> &'static str {
        "AceStream"
    }
    async fn search(&self, query: &SourceQuery) -> Result<SourcePage, SearchSourceError> {
        let (page, page_size) = match &query.cursor {
            Some(cursor) => parse_cursor(cursor).ok_or(SearchFailure::InvalidQuery)?,
            None => (0, query.limit),
        };
        let request = SearchQuery {
            query: query.text.clone(),
            page,
            page_size,
            category: None,
        };
        let bytes = self.search(request).await.map_err(|error| {
            let retry_after = match error {
                SearchError::InvalidQuery => None,
                SearchError::Busy => Some(Duration::from_secs(1)),
                _ => Some(self.cooldown()).filter(|left| !left.is_zero()),
            };
            SearchSourceError {
                failure: failure(error),
                retry_after,
            }
        })?;
        let page_data = serde_json::from_slice::<Envelope>(&bytes)
            .map_err(|_| SearchFailure::InvalidResponse)?
            .result;
        // The service counts groups, in `total` and in the page size.
        let seen = (u64::from(page) + 1) * page_size as u64;
        let more =
            page < MAX_PAGE && page_data.results.len() == page_size && seen < page_data.total;
        let results = page_data
            .results
            .into_iter()
            .flat_map(|group| {
                let name = group.name;
                group.items.into_iter().map(move |item| SearchResult {
                    network: "ace".into(),
                    id: format!("ih:{}", item.infohash),
                    name: item.name,
                    group: Some(name.clone()),
                    categories: item.categories,
                    languages: item.languages,
                    countries: item.countries,
                    bitrate: item.bitrate,
                    availability: item.availability,
                    disabled: item.disabled,
                })
            })
            .collect();
        Ok(SourcePage {
            results,
            next: more.then(|| format!("{}.{page_size}", page + 1)),
        })
    }
}

#[cfg(test)]
mod tests;
