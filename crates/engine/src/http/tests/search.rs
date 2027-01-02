use super::*;
use crate::acestream_search::{offline_service, SearchError};

async fn request(app: Router, path: &str) -> Response {
    app.oneshot(get_request(path, None)).await.unwrap()
}
#[tokio::test]
async fn services_and_legacy_http_flags_are_independent() {
    for compat in [false, true] {
        for services in [false, true] {
            let mut state = state();
            state.experimental_ace_compat = compat;
            if services {
                state.search = Some(Search::acestream_only(offline_service(Ok(
                    br#"{"total":0,"time":0.0,"results":[]}"#.to_vec(),
                ))));
            }
            let app = router(state);
            let response = request(app.clone(), "/search").await;
            assert_eq!(
                response.status(),
                if services {
                    StatusCode::OK
                } else {
                    StatusCode::NOT_FOUND
                }
            );
            if services {
                let body: serde_json::Value = response_json(response).await;
                assert_eq!(
                    body,
                    json!({"result":{"total":0,"results":[]},"error":null})
                );
            }
            assert_eq!(
                request(app.clone(), "/server/api?method=get_version")
                    .await
                    .status(),
                if compat {
                    StatusCode::OK
                } else {
                    StatusCode::NOT_FOUND
                }
            );
            assert_eq!(request(app, "/healthz").await.status(), StatusCode::OK);
        }
    }
}
#[tokio::test]
async fn malformed_queries_fail_before_consuming_the_upstream_reply() {
    let mut state = state();
    state.search = Some(Search::acestream_only(offline_service(Ok(
        br#"{"total":0,"time":0.0,"results":[]}"#.to_vec(),
    ))));
    let app = router(state);
    for path in [
        "/search?page_size=0",
        "/search?page=-1",
        "/search?query=a&query=b",
        "/search?api_key=client_key",
    ] {
        assert_eq!(
            request(app.clone(), path).await.status(),
            StatusCode::BAD_REQUEST
        );
    }
    assert_eq!(request(app, "/search").await.status(), StatusCode::OK);
}
#[tokio::test]
async fn search_failure_is_distinct_from_empty_and_does_not_break_known_inputs() {
    let mut state = state();
    state.search = Some(Search::acestream_only(offline_service(Err(
        SearchError::Upstream,
    ))));
    let app = router(state);
    let response = request(app.clone(), "/search").await;
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    let body: serde_json::Value = response_json(response).await;
    assert!(body["result"].is_null());
    assert_eq!(body["error"], "search_upstream_unavailable");
    assert_eq!(
        request(app.clone(), "/search").await.status(),
        StatusCode::TOO_MANY_REQUESTS
    );
    let response = request(app, "/streams/test/synthetic-known-source").await;
    assert_eq!(response.status(), StatusCode::OK);
}
#[tokio::test]
async fn private_peer_mode_does_not_expose_external_search_even_for_rust_callers() {
    let mut state = state();
    state.search = Some(Search::acestream_only(offline_service(Err(
        SearchError::Upstream,
    ))));
    state.peer_policy =
        acestream_swarm::peer_policy::PeerPolicy::from_private_peers(Some("127.0.0.1:8621"))
            .unwrap();
    let app = router(state);
    for path in ["/search", "/search/streams"] {
        assert_eq!(
            request(app.clone(), path).await.status(),
            StatusCode::NOT_FOUND
        );
    }
    let body: serde_json::Value = response_json(request(app, "/search/sources").await).await;
    assert_eq!(body, json!({"sources": []}));
}

const HASH: &str = "0123456789abcdef0123456789abcdef01234567";

fn one_channel() -> Result<Vec<u8>, SearchError> {
    Ok(serde_json::to_vec(&json!({"total":1,"time":0.0,"results":[
        {"name":"Synthetic","items":[{"n":"Synthetic One","i":HASH}]}
    ]}))
    .unwrap())
}

#[tokio::test]
async fn streams_name_their_source_and_share_the_cache_of_the_old_route() {
    let mut state = state();
    // One upstream reply answers both routes; a second request would fail.
    state.search = Some(Search::acestream_only(offline_service(one_channel())));
    let app = router(state);
    let old = request(app.clone(), "/search?query=synthetic").await;
    assert_eq!(old.status(), StatusCode::OK);
    let response = request(
        app.clone(),
        "/search/streams?query=synthetic&sources=acestream",
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    let body: serde_json::Value = response_json(response).await;
    assert_eq!(
        body,
        json!({
            "results": [{
                "source": "acestream", "network": "ace", "id": format!("ih:{HASH}"),
                "name": "Synthetic One", "group": "Synthetic", "categories": [],
                "languages": [], "countries": [], "bitrate": null, "availability": null,
                "disabled": false,
            }],
            "sources": [{
                "id": "acestream", "name": "AceStream", "error": null, "retry_after": null,
                "more": false,
            }],
            "next": null,
        })
    );
    let body: serde_json::Value = response_json(request(app, "/search/sources").await).await;
    assert_eq!(
        body,
        json!({"sources": [{
            "id": "acestream", "name": "AceStream", "enabled": true,
            "property": "compat.search.enabled", "env": "OUTPACE_COMPAT_ACESTREAM_SERVICES",
        }]})
    );
}

#[tokio::test]
async fn a_failed_source_is_reported_in_the_page_and_a_bad_request_is_not() {
    let mut state = state();
    state.search = Some(Search::acestream_only(offline_service(Err(
        SearchError::Upstream,
    ))));
    let search = state.search.clone().unwrap();
    let app = router(state);
    for (path, code) in [
        ("/search/streams?limit=0", "search_invalid_query"),
        ("/search/streams?page=1", "search_invalid_query"),
        ("/search/streams?sources=other", "search_unknown_source"),
        ("/search/streams?cursor=x", "search_invalid_cursor"),
    ] {
        let response = request(app.clone(), path).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{path}");
        let body: serde_json::Value = response_json(response).await;
        assert_eq!(body, json!({"error": {"code": code}}));
    }
    let response = request(app.clone(), "/search/streams").await;
    assert_eq!(response.status(), StatusCode::OK);
    let body: serde_json::Value = response_json(response).await;
    assert_eq!(body["results"], json!([]));
    assert_eq!(body["sources"][0]["error"], "search_upstream_unavailable");
    assert_eq!(body["sources"][0]["retry_after"], 30);

    // Turned off while serving, as `PATCH /properties` does.
    search.sources.apply(&crate::config::Config::default());
    let response = request(app.clone(), "/search/streams").await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let body: serde_json::Value = response_json(response).await;
    assert_eq!(body["error"]["code"], "search_disabled");
    let body: serde_json::Value = response_json(request(app, "/search/sources").await).await;
    assert_eq!(body["sources"][0]["enabled"], false);
}
