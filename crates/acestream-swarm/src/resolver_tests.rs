//! Tracker and DHT bootstrap lookups sharing one bounded [`net::resolver::Resolver`].

use net::resolver::Resolver;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_tracker_and_dht_generations_keep_native_resolver_capacity() {
    let gate = Arc::new((Mutex::new(false), Condvar::new()));
    let started = Arc::new(AtomicUsize::new(0));
    let completed = Arc::new(AtomicUsize::new(0));
    let resolver = Resolver::controlled({
        let gate = gate.clone();
        let started = started.clone();
        let completed = completed.clone();
        move |_| {
            started.fetch_add(1, Ordering::SeqCst);
            let mut released = gate.0.lock().unwrap();
            while !*released {
                released = gate.1.wait(released).unwrap();
            }
            completed.fetch_add(1, Ordering::SeqCst);
            Ok(vec!["127.0.0.1:1".parse().unwrap()])
        }
    });
    // Successive short-lived caller generations share the same actual resolver boundary.
    // Half use tracker policy resolution and half the production DHT bootstrap helper.
    for _ in 0..3 {
        let mut callers = tokio::task::JoinSet::new();
        for i in 0..8 {
            let resolver = resolver.clone();
            callers.spawn(async move {
                let deadline = tokio::time::Instant::now() + Duration::from_millis(50);
                if i % 2 == 0 {
                    let urls = vec!["udp://controlled.invalid:1".to_owned()];
                    let _ = tokio::time::timeout_at(
                        deadline,
                        crate::discover::resolve_trackers_with_resolver(
                            &urls,
                            crate::discover::TrackerPolicy {
                                allow_non_global: true,
                            },
                            &resolver,
                        ),
                    )
                    .await;
                } else {
                    crate::dht::resolve_bootstrap(
                        "controlled.invalid:1".into(),
                        resolver,
                        deadline,
                    )
                    .await;
                }
            });
        }
        while let Some(result) = callers.join_next().await {
            result.unwrap();
        }
    }
    let still_owned = started.load(Ordering::SeqCst);
    let no_native_completion = completed.load(Ordering::SeqCst) == 0;
    // Literal endpoints remain usable even with every native operation held.
    let literal = resolver.lookup("127.0.0.1:9").await.unwrap();
    *gate.0.lock().unwrap() = true;
    gate.1.notify_all();
    tokio::time::timeout(Duration::from_secs(2), async {
        while completed.load(Ordering::SeqCst) < still_owned {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    resolver.finish_controlled().await;
    assert!(
        no_native_completion,
        "controlled native operation escaped its hold"
    );
    assert_eq!(literal, vec!["127.0.0.1:9".parse::<SocketAddr>().unwrap()]);
    assert!(still_owned <= 4, "cancelled generations started {still_owned} native resolver operations while prior calls still owned capacity");
}
