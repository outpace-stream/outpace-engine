//! Installing the AceStream identity changes what every outbound request presents. In its own
//! test binary, because the identity and the User-Agent are installed for the whole process.

use acestream_swarm::engine_profile::{self, EngineIdentity, Platform};
use net::http_fetch::{api_get, ApiRequest, FetchPolicy, FetchUrl};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn identity(user_agent: &str) -> EngineIdentity {
    EngineIdentity::new(
        ("3.2.11".into(), 3_021_100),
        Platform::Linux,
        [0xab; 20],
        [0; 20],
        user_agent.into(),
    )
}

#[tokio::test]
async fn an_installed_identity_sets_the_shared_user_agent_and_mapping_label() {
    assert_eq!(net::user_agent::outbound(), net::user_agent::OUTPACE);
    assert_eq!(
        engine_profile::port_mapping_description(),
        net::portmap::DEFAULT_DESCRIPTION
    );

    assert!(engine_profile::install(identity("Camouflage/1")));
    // A second identity is dropped whole: its User-Agent must not leak into requests.
    assert!(!engine_profile::install(identity("Other/2")));
    assert_eq!(net::user_agent::outbound(), "Camouflage/1");
    assert_eq!(
        net::user_agent::upnp(),
        "Camouflage/1 UPnP/1.1 DLNADOC/1.50"
    );
    assert_eq!(engine_profile::port_mapping_description(), "AS abab");

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = async {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(socket.read_u8().await.unwrap());
        }
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        String::from_utf8(head).unwrap().to_ascii_lowercase()
    };
    let policy = FetchPolicy {
        allow_non_global: true,
    };
    let url = FetchUrl::parse_source(&format!("http://127.0.0.1:{port}/x"), policy).unwrap();
    let request = api_get(ApiRequest {
        url: &url,
        bearer: None,
        if_none_match: None,
        max_body: 8,
        connect_timeout: Duration::from_secs(5),
        deadline: Duration::from_secs(5),
        loopback_only: true,
        via: None,
    });
    let (reply, head) = tokio::join!(request, server);
    reply.unwrap();
    assert!(head.contains("\r\nuser-agent: camouflage/1\r\n"), "{head}");
}
