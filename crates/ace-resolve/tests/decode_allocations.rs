//! Peak heap use while decoding hostile API bodies (#613 review): a reply is bounded to
//! [`api::MAX_RESPONSE_BYTES`], and decoding it must not amplify that into tens of megabytes.
//!
//! A counting global allocator tracks live and peak bytes. Its own binary and one test keep
//! other tests' allocations out of the peak.

use ace_resolve::api::{self, Outcome, Reply, MAX_RESPONSE_BYTES};
use ace_resolve::Name;
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

struct Counting;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let pointer = System.alloc(layout);
        if !pointer.is_null() {
            let live = LIVE.fetch_add(layout.size(), Ordering::Relaxed) + layout.size();
            PEAK.fetch_max(live, Ordering::Relaxed);
        }
        pointer
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        System.dealloc(pointer, layout);
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// Peak bytes allocated above the starting point while classifying `body` as a `200` reply.
fn peak_while_classifying(name: &Name, body: &[u8]) -> (usize, Outcome) {
    let before = LIVE.load(Ordering::Relaxed);
    PEAK.store(before, Ordering::Relaxed);
    let outcome = api::classify(
        name,
        Reply {
            status: 200,
            body,
            ..Reply::default()
        },
    );
    (PEAK.load(Ordering::Relaxed) - before, outcome)
}

/// A found answer for the spec's `key:` vector with `extra` spliced in before `ttl`, padded by
/// repeating `unit` until the body is just under the response limit.
fn padded(prefix: &str, unit: &str, suffix: &str) -> Vec<u8> {
    let room = MAX_RESPONSE_BYTES - prefix.len() - suffix.len();
    let mut body = String::with_capacity(MAX_RESPONSE_BYTES);
    body.push_str(prefix);
    let count = room / (unit.len() + 1);
    for index in 0..count {
        if index > 0 {
            body.push(',');
        }
        body.push_str(unit);
    }
    body.push_str(suffix);
    assert!(body.len() <= MAX_RESPONSE_BYTES);
    body.into_bytes()
}

const KEY_DEMO: &str = include_str!("../../../tests/vectors/open-resolver/key-demo.json");
/// Peak a hostile 2 MiB body may cost. Unknown members are skipped in place, objects have at
/// most `json::MAX_MEMBERS` members and chains decode at most five records, so each case
/// needs a few KiB; before those bounds they took 25 to 72 MB.
const LIMIT: usize = 256 * 1024;

#[test]
fn hostile_bodies_decode_within_a_small_multiple_of_their_size() {
    let set = KEY_DEMO.trim_end();
    let members = &set[1..set.len() - 1];
    let name = Name::parse(
        &serde_json::from_str::<serde_json::Value>(set).unwrap()["name"]
            .as_str()
            .unwrap()
            .to_owned(),
    )
    .unwrap();
    let mut report = Vec::new();

    // An unknown member holding a long array of numbers.
    let junk = padded(
        &format!("{{\"status\":\"found\",{members},\"ttl\":300,\"junk\":["),
        "0",
        "]}",
    );
    let (peak, outcome) = peak_while_classifying(&name, &junk);
    assert!(matches!(outcome, Outcome::Found(_)), "{outcome:?}");
    report.push(("unknown array member", peak));

    // An unknown object with as many members as fit.
    let mut index = 0;
    let wide = {
        let prefix = format!("{{\"status\":\"found\",{members},\"ttl\":300,\"junk\":{{");
        let mut body = prefix.clone();
        while body.len() + 16 < MAX_RESPONSE_BYTES {
            if index > 0 {
                body.push(',');
            }
            body.push_str(&format!("\"{index:x}\":0"));
            index += 1;
        }
        body.push_str("}}");
        body.into_bytes()
    };
    let (peak, _) = peak_while_classifying(&name, &wide);
    report.push(("object with many members", peak));

    // A chain longer than any valid one (§3.6 allows at most four records).
    let flood = padded(
        "{\"status\":\"found\",\"name\":\"btih:0123456789abcdef0123456789abcdef01234567\",\"ttl\":300,\"chain\":[",
        "{\"type\":\"\"}",
        "]}",
    );
    let btih = Name::parse("btih:0123456789abcdef0123456789abcdef01234567").unwrap();
    let (peak, outcome) = peak_while_classifying(&btih, &flood);
    assert!(matches!(outcome, Outcome::Unavailable(_)), "{outcome:?}");
    report.push(("chain flood", peak));

    for (case, peak) in &report {
        eprintln!("decode peak: {case}: {peak} bytes for a {MAX_RESPONSE_BYTES}-byte body");
    }
    for (case, peak) in report {
        assert!(peak <= LIMIT, "{case}: peak {peak} bytes over {LIMIT}");
    }
}
