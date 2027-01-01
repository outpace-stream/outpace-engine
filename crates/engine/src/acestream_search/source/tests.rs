use crate::acestream_search::{offline_replies, SearchError};
use serde_json::json;
use std::time::Duration;
use stream_core::search::{SearchFailure, SearchSource, SourceQuery};

const HASH: &str = "0123456789abcdef0123456789abcdef01234567";

fn page(total: u64, groups: usize) -> Result<Vec<u8>, SearchError> {
    let group = json!({"name":"Channel","items":[
        {"n":"Channel A","i":HASH},{"n":"Channel B","i":HASH}
    ]});
    let body = json!({"total":total,"time":0.0,"results":vec![group; groups]});
    Ok(serde_json::to_vec(&body).unwrap())
}
fn query(limit: usize, cursor: Option<&str>) -> SourceQuery {
    SourceQuery {
        text: "synthetic".into(),
        limit,
        cursor: cursor.map(str::to_owned),
    }
}

#[tokio::test(start_paused = true)]
async fn groups_are_flattened_and_paged_to_the_end() {
    let service = offline_replies(vec![page(3, 2), page(3, 1)]);
    let source: &dyn SearchSource = &*service;
    let first = source.search(&query(2, None)).await.unwrap();
    assert_eq!(first.results.len(), 4);
    assert_eq!(first.results[0].network, "ace");
    assert_eq!(first.results[0].id, format!("ih:{HASH}"));
    assert_eq!(first.results[1].name, "Channel B");
    assert_eq!(first.results[1].group.as_deref(), Some("Channel"));
    let next = first.next.unwrap();

    tokio::time::advance(Duration::from_secs(1)).await;
    // The cursor keeps the page size it was made with, whatever the limit says now.
    let second = source.search(&query(50, Some(&next))).await.unwrap();
    assert_eq!(second.results.len(), 2);
    assert_eq!(second.next, None);
}

#[tokio::test(start_paused = true)]
async fn paging_ends_at_the_last_page_the_service_accepts() {
    let service = offline_replies(vec![page(20_000, 1), page(20_000, 1)]);
    let source: &dyn SearchSource = &*service;
    let before = source.search(&query(1, Some("9999.1"))).await.unwrap();
    assert_eq!(before.next.as_deref(), Some("10000.1"));
    tokio::time::advance(Duration::from_secs(1)).await;
    let last = source.search(&query(1, Some("10000.1"))).await.unwrap();
    assert_eq!(last.results.len(), 2);
    assert_eq!(last.next, None);
}

#[tokio::test(start_paused = true)]
async fn failures_say_how_long_to_wait() {
    let service = offline_replies(vec![page(1, 1), Err(SearchError::Upstream)]);
    let source: &dyn SearchSource = &*service;
    source.search(&query(1, None)).await.unwrap();
    // A start too soon after another needs only the rest of that second.
    let error = source.search(&query(2, None)).await.unwrap_err();
    assert_eq!(error.failure, SearchFailure::RateLimited);
    assert_eq!(error.retry_after, Some(Duration::from_secs(1)));

    tokio::time::advance(Duration::from_secs(1)).await;
    let error = source.search(&query(2, None)).await.unwrap_err();
    assert_eq!(error.failure, SearchFailure::Upstream);
    assert_eq!(error.retry_after, Some(Duration::from_secs(30)));

    for cursor in ["", "1", "x.1", "1.0", "20000.1"] {
        let error = source.search(&query(2, Some(cursor))).await.unwrap_err();
        assert_eq!(error.failure, SearchFailure::InvalidQuery, "{cursor}");
    }
}
