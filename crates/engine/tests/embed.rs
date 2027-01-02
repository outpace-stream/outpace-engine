//! An engine that runs inside another program: what a stop and a second start in the same
//! process must do. One test, because the settings it checks belong to the whole process.

use acestream_swarm::{catalog_hosts, discover::TrackerPolicy, resolve, seed};
use engine::embed::Engine;
use std::io::{Read as _, Write as _};
use std::net::{TcpListener, TcpStream};
use std::time::{Duration, Instant};

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

struct Directory(std::path::PathBuf);

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn start(directory: &Directory, port: u16, extra: &[&str]) -> Engine {
    let directory = directory.0.display();
    let mut settings = vec![
        format!("http.bind=127.0.0.1:{port}"),
        format!("broadcast.ingest.rtmp.bind=127.0.0.1:{}", free_port()),
        format!("engine.data_dir={directory}/data"),
        format!("store.cache.dir={directory}/cache"),
        "peer.inbound.enabled=false".into(),
        "peer.seeding.enabled=false".into(),
        "peer.port_mapping.enabled=false".into(),
    ];
    settings.extend(extra.iter().map(|&setting| setting.into()));
    Engine::start(None, settings).unwrap()
}

/// A request whose body never comes, already being handled when this returns.
fn stalled_request(port: u16) -> TcpStream {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    write!(
        stream,
        "PATCH /properties HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\n\
         Expect: 100-continue\r\nContent-Length: 100\r\n\r\n"
    )
    .unwrap();
    // The server sends this once the handler reads the body.
    let mut reply = [0; 12];
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    stream.read_exact(&mut reply).unwrap();
    assert_eq!(&reply, b"HTTP/1.1 100");
    stream.write_all(b"{").unwrap();
    stream
}

#[test]
fn a_stop_is_bounded_and_a_second_start_keeps_no_opt_in() {
    let directory = Directory(std::env::temp_dir().join(format!(
        "outpace-embed-{}-{}",
        std::process::id(),
        free_port()
    )));
    std::fs::create_dir(&directory.0).unwrap();
    let port = free_port();

    let engine = start(
        &directory,
        port,
        &[
            "discovery.tracker_allow_non_global=true",
            "discovery.transport_allow_non_global=true",
            "discovery.catalog_hosts=192.0.2.10",
        ],
    );
    assert!(TrackerPolicy::current().allow_non_global);
    assert!(resolve::allow_non_global_transport());
    assert!(!catalog_hosts::current().is_built_in());

    let stalled = stalled_request(port);
    let (done, stopped) = std::sync::mpsc::channel();
    let began = Instant::now();
    std::thread::spawn(move || done.send(engine.stop()));
    stopped
        .recv_timeout(Duration::from_secs(20))
        .expect("a stalled request held the stop")
        .unwrap();
    assert!(
        began.elapsed() >= Duration::from_secs(2),
        "the request did not reach the drain, so this proved nothing"
    );
    drop(stalled);

    // One setting says no, the others are left at their defaults.
    let engine = start(
        &directory,
        port,
        &["discovery.tracker_allow_non_global=false"],
    );
    assert!(!TrackerPolicy::current().allow_non_global);
    assert!(!resolve::allow_non_global_transport());
    assert!(catalog_hosts::current().is_built_in());
    assert!(!seed::seed_debug());
    engine.stop().unwrap();
}
