//! Stream-name search: `/search/sources` and `/search/streams` over every source, and the older
//! `GET /search`, which is AceStream only and keeps its format.
use super::*;
use crate::acestream_search::{SearchError, SearchQuery, SearchService};
use crate::search::{RequestError, SearchRequest, SearchSources};

/// The engine's search sources, and the AceStream one again for `GET /search`.
#[derive(Clone)]
pub struct Search {
    pub(crate) sources: Arc<SearchSources>,
    pub(super) acestream: Option<Arc<SearchService>>,
}

impl Search {
    /// Register the sources this process can run, switched on as `config` says.
    pub(crate) fn new(
        acestream: Option<Arc<SearchService>>,
        config: &crate::config::Config,
    ) -> Self {
        let sources = acestream
            .iter()
            .map(|service| service.clone() as Arc<dyn stream_core::search::SearchSource>)
            .collect();
        let sources = Arc::new(SearchSources::new(sources));
        sources.apply(config);
        Self { sources, acestream }
    }

    /// AceStream search, switched on.
    #[cfg(test)]
    pub(crate) fn acestream_only(service: Arc<SearchService>) -> Self {
        let config = crate::config::Config {
            acestream_services: crate::acestream_search::SearchSettings { enabled: true },
            ..Default::default()
        };
        Self::new(Some(service), &config)
    }
}

fn no_store(response: impl IntoResponse) -> Response {
    ([(header::CACHE_CONTROL, "no-store")], response).into_response()
}

/// `GET /search/sources`: what can be searched here, including sources that are off.
pub(super) async fn sources(State(state): State<AppState>) -> Response {
    let sources = state.search.map(|search| search.sources.list());
    no_store(Json(json!({"sources": sources.unwrap_or_default()})))
}

/// `GET /search/streams`: one merged page from the selected sources.
pub(super) async fn streams(
    State(state): State<AppState>,
    Query(params): Query<Vec<(String, String)>>,
) -> Response {
    let sources = state.search.map(|search| search.sources);
    let result = match (SearchRequest::parse(params), sources) {
        (Ok(request), Some(sources)) => sources.search(request).await,
        (Ok(_), None) => Err(RequestError::Disabled),
        (Err(error), _) => Err(error),
    };
    match result {
        Ok(page) => no_store(Json(page)),
        Err(error) => {
            let (status, code) = match error {
                RequestError::InvalidQuery => (StatusCode::BAD_REQUEST, "search_invalid_query"),
                RequestError::InvalidCursor => (StatusCode::BAD_REQUEST, "search_invalid_cursor"),
                RequestError::UnknownSource => (StatusCode::BAD_REQUEST, "search_unknown_source"),
                RequestError::Disabled => (StatusCode::NOT_FOUND, "search_disabled"),
            };
            no_store((status, Json(json!({"error": {"code": code}}))))
        }
    }
}

/// `GET /search`, the AceStream-only format.
pub(super) async fn search(
    State(state): State<AppState>,
    Query(params): Query<Vec<(String, String)>>,
) -> Response {
    let Some(service) = state.search.and_then(|search| search.acestream) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let result = match SearchQuery::parse(params) {
        Ok(query) => service.search(query).await,
        Err(error) => Err(error),
    };
    match result {
        Ok(bytes) => (
            [
                (header::CONTENT_TYPE, "application/json"),
                (header::CACHE_CONTROL, "no-store"),
            ],
            bytes,
        )
            .into_response(),
        Err(error) => {
            let (status, code) = match error {
                SearchError::InvalidQuery => (StatusCode::BAD_REQUEST, "search_invalid_query"),
                SearchError::InvalidResponse => {
                    (StatusCode::BAD_GATEWAY, "search_invalid_upstream_response")
                }
                SearchError::TooLarge => (StatusCode::BAD_GATEWAY, "search_response_too_large"),
                SearchError::Upstream => (StatusCode::BAD_GATEWAY, "search_upstream_unavailable"),
                SearchError::Timeout => (StatusCode::GATEWAY_TIMEOUT, "search_timeout"),
                SearchError::Busy => (StatusCode::SERVICE_UNAVAILABLE, "search_busy"),
                SearchError::RateLimited => (StatusCode::TOO_MANY_REQUESTS, "search_rate_limited"),
                SearchError::InvalidSettings => {
                    (StatusCode::SERVICE_UNAVAILABLE, "search_unavailable")
                }
            };
            let mut response = (status, Json(json!({"result":null,"error":code}))).into_response();
            response.headers_mut().insert(
                header::CACHE_CONTROL,
                axum::http::HeaderValue::from_static("no-store"),
            );
            if error == SearchError::RateLimited {
                response.headers_mut().insert(
                    header::RETRY_AFTER,
                    axum::http::HeaderValue::from_static("30"),
                );
            }
            if error == SearchError::Busy {
                response.headers_mut().insert(
                    header::RETRY_AFTER,
                    axum::http::HeaderValue::from_static("1"),
                );
            }
            response
        }
    }
}
