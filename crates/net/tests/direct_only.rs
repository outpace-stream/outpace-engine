//! A request that may only leave from our own address. In its own test binary, because the
//! outbound proxy is installed for the whole process.

use net::http_fetch::{post, FetchError, FetchPolicy, FetchUrl, PostRequest};
use net::proxy::{self, ProxySettings};
use std::time::Duration;

#[tokio::test]
async fn never_goes_through_the_proxy() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("socks5://{}", listener.local_addr().unwrap());
    proxy::install(&ProxySettings::from_values(Some(&endpoint), Some("on")).unwrap());
    assert!(proxy::active().is_some());

    let policy = FetchPolicy {
        allow_non_global: true,
    };
    let url = FetchUrl::parse_source("http://127.0.0.1:9/v1/x", policy).unwrap();
    let request = |direct_only| PostRequest {
        url: &url,
        policy,
        headers: &[],
        body: Vec::new(),
        direct_only,
        max_body: 8,
        connect_timeout: Duration::from_secs(5),
        deadline: Duration::from_secs(5),
    };
    let quiet = tokio::time::timeout(Duration::from_millis(200), listener.accept());
    let (reply, contacted) = tokio::join!(post(request(true)), quiet);
    assert_eq!(reply.unwrap_err(), FetchError::ConnectFailed);
    assert!(contacted.is_err(), "the proxy heard of it");

    // Any other request does use it.
    let proxied = async { drop(listener.accept().await.unwrap()) };
    let (reply, ()) = tokio::join!(post(request(false)), proxied);
    assert!(reply.is_err());
}
