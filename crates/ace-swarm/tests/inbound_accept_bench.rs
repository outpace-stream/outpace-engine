//! Bounded synthetic benchmark of the inbound accept path (#589): loopback TCP peers accepted
//! by `PeerListener`, handshaken in `handle_inbound`, then served by the seeder until they
//! close. Times each connection and counts heap allocations (process-wide, single-threaded
//! runtime) with this binary's own counting allocator, so no other test binary is affected.
use ace_swarm::listen::{InboundPolicy, PeerListener, SeedRegistry};
use ace_swarm::store::PieceStore;
use ace_wire::handshake::{random_peer_id, Handshake};
use ace_wire::identity::Identity;
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

struct Counting;

static ALLOCS: AtomicU64 = AtomicU64::new(0);
static BYTES: AtomicU64 = AtomicU64::new(0);

// SAFETY: forwards every call to `System` unchanged; the counters are plain atomics.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCS.fetch_add(1, Ordering::Relaxed);
        BYTES.fetch_add(layout.size() as u64, Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        ALLOCS.fetch_add(1, Ordering::Relaxed);
        BYTES.fetch_add(layout.size() as u64, Ordering::Relaxed);
        unsafe { System.alloc_zeroed(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        ALLOCS.fetch_add(1, Ordering::Relaxed);
        BYTES.fetch_add(new_size as u64, Ordering::Relaxed);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

const INFOHASH: [u8; 20] = [0x6b; 20];
const CONNECTIONS: u64 = 1_000;

/// One peer: send the AceStream handshake and close our write half, then read everything the
/// listener sends (its handshake and the seeder's opening frames) until it closes.
async fn connect_once(addr: std::net::SocketAddr, hello: &[u8]) -> usize {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(hello).await.unwrap();
    stream.shutdown().await.unwrap();
    let mut got = Vec::with_capacity(4096);
    stream.read_to_end(&mut got).await.unwrap();
    got.len()
}

#[tokio::test]
#[ignore = "bounded synthetic inbound accept benchmark; run explicitly in release mode"]
async fn inbound_accept_measurement() {
    let hello = Handshake::new(INFOHASH, random_peer_id()).encode();
    for adoption in ["off", "on_no_pool"] {
        let registry = SeedRegistry::new();
        if adoption != "off" {
            registry.enable_inbound_adoption();
        }
        let store = Arc::new(tokio::sync::Mutex::new(PieceStore::new(4, 4, 1024)));
        store.lock().await.put_chunk(9, 0, &[5; 4]);
        registry.register(INFOHASH, store);
        let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = socket.local_addr().unwrap();
        let listener = tokio::spawn(PeerListener::serve_with_policy(
            socket,
            registry,
            random_peer_id(),
            [0; 8],
            InboundPolicy {
                max_inbound: 64,
                max_per_stream: 64,
                max_unchoked: 8,
            }
            .admission(),
            Arc::new(Identity::generate()),
            None,
        ));
        // Warm the listener, the runtime and the allocator before measuring.
        for _ in 0..50 {
            assert!(connect_once(addr, &hello).await > hello.len());
        }
        for trial in 1..=5 {
            let allocs = ALLOCS.load(Ordering::Relaxed);
            let bytes = BYTES.load(Ordering::Relaxed);
            let start = Instant::now();
            for _ in 0..CONNECTIONS {
                assert!(connect_once(addr, &hello).await > hello.len());
            }
            let seconds = start.elapsed().as_secs_f64();
            let allocs = ALLOCS.load(Ordering::Relaxed) - allocs;
            let bytes = BYTES.load(Ordering::Relaxed) - bytes;
            println!(
                "{{\"adoption\":\"{adoption}\",\"trial\":{trial},\"connections\":{CONNECTIONS},\"us_per_conn\":{:.3},\"allocs_per_conn\":{:.3},\"alloc_bytes_per_conn\":{:.1}}}",
                seconds * 1e6 / CONNECTIONS as f64,
                allocs as f64 / CONNECTIONS as f64,
                bytes as f64 / CONNECTIONS as f64,
            );
        }
        listener.abort();
    }
}
