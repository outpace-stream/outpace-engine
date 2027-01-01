use super::*;
use std::collections::VecDeque;
use std::sync::Mutex;

type Reply = Result<SourcePage, SearchSourceError>;

/// A source that plays back scripted replies and records what it was asked.
struct Scripted {
    id: &'static str,
    replies: Mutex<VecDeque<Reply>>,
    asked: Mutex<Vec<SourceQuery>>,
    delay: Duration,
}

#[async_trait::async_trait]
impl SearchSource for Scripted {
    fn id(&self) -> &'static str {
        self.id
    }
    fn name(&self) -> &'static str {
        self.id
    }
    async fn search(&self, query: &SourceQuery) -> Reply {
        self.asked.lock().unwrap().push(query.clone());
        tokio::time::sleep(self.delay).await;
        self.replies.lock().unwrap().pop_front().unwrap()
    }
}

fn slow(id: &'static str, delay: Duration, replies: Vec<Reply>) -> Arc<Scripted> {
    Arc::new(Scripted {
        id,
        replies: Mutex::new(replies.into()),
        asked: Mutex::default(),
        delay,
    })
}
fn scripted(id: &'static str, replies: Vec<Reply>) -> Arc<Scripted> {
    slow(id, Duration::ZERO, replies)
}
fn result(name: &str, group: Option<&str>) -> SearchResult {
    SearchResult {
        network: "tvbus".into(),
        id: name.into(),
        name: name.into(),
        group: group.map(str::to_owned),
        ..SearchResult::default()
    }
}
fn page(names: &[&str], next: Option<&str>) -> Reply {
    Ok(SourcePage {
        results: names.iter().map(|name| result(name, None)).collect(),
        next: next.map(str::to_owned),
    })
}
fn failed(failure: SearchFailure) -> Reply {
    Err(SearchSourceError {
        failure,
        retry_after: Some(Duration::from_millis(1500)),
    })
}
fn sources(list: &[&Arc<Scripted>]) -> SearchSources {
    let sources = SearchSources::new(
        list.iter()
            .map(|source| (*source).clone() as Arc<dyn SearchSource>)
            .collect(),
    );
    for entry in &sources.entries {
        entry.enabled.store(true, Ordering::Relaxed);
    }
    sources
}
fn request(params: &[(&str, &str)]) -> SearchRequest {
    SearchRequest::parse(
        params
            .iter()
            .map(|(k, v)| ((*k).into(), (*v).into()))
            .collect(),
    )
    .unwrap()
}
fn names(page: &MergedPage) -> Vec<String> {
    page.results
        .iter()
        .map(|row| format!("{}:{}", row.source, row.result.name))
        .collect()
}

#[tokio::test]
async fn results_alternate_by_entry_and_keep_groups_together() {
    let a = scripted(
        "a",
        vec![Ok(SourcePage {
            results: vec![
                result("1", Some("g")),
                result("2", Some("g")),
                result("3", Some("h")),
            ],
            next: None,
        })],
    );
    let b = scripted("b", vec![page(&["x", "y", "z"], None)]);
    let merged = sources(&[&a, &b])
        .search(request(&[("query", "q")]))
        .await
        .unwrap();
    assert_eq!(names(&merged), ["a:1", "a:2", "b:x", "a:3", "b:y", "b:z"]);
    assert_eq!(merged.next, None);
}

#[tokio::test]
async fn each_source_pages_on_its_own_and_a_failed_one_keeps_its_place() {
    let a = scripted("a", vec![page(&["1"], Some("a2")), page(&["2"], None)]);
    let b = scripted(
        "b",
        vec![failed(SearchFailure::Upstream), page(&["x"], Some("b2"))],
    );
    let c = scripted("c", vec![page(&["only"], None)]);
    let all = sources(&[&a, &b, &c]);

    let first = all.search(request(&[("query", "q")])).await.unwrap();
    assert_eq!(names(&first), ["a:1", "c:only"]);
    let b_status = &first.sources[1];
    assert_eq!(b_status.error, Some("search_upstream_unavailable"));
    assert_eq!(b_status.retry_after, Some(2));
    assert!(first.sources[0].more && !first.sources[2].more);

    let cursor = first.next.unwrap();
    let second = all
        .search(request(&[("query", "q"), ("cursor", &cursor)]))
        .await
        .unwrap();
    assert_eq!(names(&second), ["a:2", "b:x"]);
    assert_eq!(a.asked.lock().unwrap()[1].cursor.as_deref(), Some("a2"));
    assert_eq!(b.asked.lock().unwrap()[1].cursor, None);
    assert_eq!(c.asked.lock().unwrap().len(), 1);

    // Naming sources with a cursor narrows it.
    let cursor = second.next.unwrap();
    let narrowed = all
        .search(request(&[("sources", "a"), ("cursor", &cursor)]))
        .await;
    assert_eq!(narrowed.unwrap_err(), RequestError::InvalidCursor);
}

#[tokio::test]
async fn only_the_selected_sources_are_asked() {
    let a = scripted("a", vec![]);
    let b = scripted("b", vec![page(&["x"], None), page(&["x"], None)]);
    let all = sources(&[&a, &b]);
    let merged = all.search(request(&[("sources", "b")])).await.unwrap();
    assert_eq!(names(&merged), ["b:x"]);
    assert_eq!(
        all.search(request(&[("sources", "b,nope")]))
            .await
            .unwrap_err(),
        RequestError::UnknownSource
    );

    // Off: left out by default, and reported when it is named.
    all.entries[0].enabled.store(false, Ordering::Relaxed);
    let merged = all.search(request(&[])).await.unwrap();
    assert_eq!(merged.sources.len(), 1);
    let merged = all.search(request(&[("sources", "a")])).await.unwrap();
    assert_eq!(merged.sources[0].error, Some("search_source_disabled"));
    assert_eq!(merged.next, None);
    assert!(a.asked.lock().unwrap().is_empty());

    all.entries[1].enabled.store(false, Ordering::Relaxed);
    assert_eq!(
        all.search(request(&[])).await.unwrap_err(),
        RequestError::Disabled
    );
}

#[tokio::test(start_paused = true)]
async fn sources_run_together_and_a_hung_one_is_cut_off() {
    let a = slow("a", Duration::from_secs(5), vec![page(&["1"], None)]);
    let b = slow("b", Duration::from_secs(5), vec![page(&["x"], None)]);
    let start = tokio::time::Instant::now();
    sources(&[&a, &b]).search(request(&[])).await.unwrap();
    assert_eq!(start.elapsed(), Duration::from_secs(5));

    let a = slow("a", Duration::from_secs(600), vec![page(&["1"], None)]);
    let b = scripted("b", vec![page(&["x"], None)]);
    let start = tokio::time::Instant::now();
    let merged = sources(&[&a, &b]).search(request(&[])).await.unwrap();
    assert_eq!(start.elapsed(), SOURCE_DEADLINE);
    assert_eq!(names(&merged), ["b:x"]);
    assert_eq!(merged.sources[0].error, Some("search_timeout"));
}

#[tokio::test]
async fn a_source_that_breaks_the_bounds_fails_alone() {
    let bad = |change: fn(&mut SearchResult)| {
        let mut row = result("1", None);
        change(&mut row);
        Ok(SourcePage {
            results: vec![row],
            next: None,
        })
    };
    for reply in [
        bad(|row| row.network = "Ace/..".into()),
        bad(|row| row.id = "a b".into()),
        bad(|row| row.id.clear()),
        bad(|row| row.name = "x\n".into()),
        bad(|row| row.group = Some("g".repeat(257))),
        bad(|row| row.categories = vec![String::new()]),
        bad(|row| row.availability = Some(f64::NAN)),
        Ok(SourcePage {
            results: vec![result("1", None); MAX_RESULTS + 1],
            next: None,
        }),
    ] {
        let a = scripted("a", vec![reply]);
        let b = scripted("b", vec![page(&["x"], None)]);
        let merged = sources(&[&a, &b]).search(request(&[])).await.unwrap();
        assert_eq!(names(&merged), ["b:x"]);
        assert_eq!(
            merged.sources[0].error,
            Some("search_invalid_upstream_response")
        );
    }
}

#[test]
fn bad_requests_are_refused_before_any_source_is_asked() {
    let parse = |params: &[(&str, &str)]| {
        SearchRequest::parse(
            params
                .iter()
                .map(|(k, v)| ((*k).into(), (*v).into()))
                .collect(),
        )
    };
    for params in [
        &[("limit", "0")][..],
        &[("limit", "51")],
        &[("limit", "x")],
        &[("query", "a\nb")],
        &[("query", "a"), ("query", "b")],
        &[("sources", "a,a")],
        &[("page", "1")],
    ] {
        assert_eq!(parse(params), Err(RequestError::InvalidQuery), "{params:?}");
    }
    let twice = encode_cursor(&[("a".into(), None), ("a".into(), None)]);
    let empty = encode_cursor(&[]);
    let long = "A".repeat(MAX_CURSOR + 1);
    for cursor in ["", "%%", "AAAA", &twice, &empty, &long] {
        assert_eq!(
            parse(&[("cursor", cursor)]),
            Err(RequestError::InvalidCursor)
        );
    }
}

#[test]
fn every_configured_source_is_switched_by_its_own_property() {
    let mut config = Config::default();
    assert!(enabled_sources(&config).is_empty());
    config.acestream_services.enabled = true;
    assert_eq!(enabled_sources(&config), ["acestream"]);
}
