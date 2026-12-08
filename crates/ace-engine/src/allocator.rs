//! Which global allocator this build links, and its counters.
//!
//! The allocator is chosen at build time with the `allocator-jemalloc` or `allocator-mimalloc`
//! feature (see `main.rs`); with neither, the binary uses Rust's system allocator. The library
//! only reports on the choice: the `#[global_allocator]` lives in the binary.

#[cfg(all(feature = "allocator-jemalloc", feature = "allocator-mimalloc"))]
compile_error!("enable at most one of the `allocator-jemalloc` and `allocator-mimalloc` features");

/// The allocator this build links: `jemalloc`, `mimalloc` or `system`.
pub const NAME: &str = if cfg!(feature = "allocator-jemalloc") {
    "jemalloc"
} else if cfg!(feature = "allocator-mimalloc") {
    "mimalloc"
} else {
    "system"
};

/// One read of the allocator's byte counters.
pub(crate) struct Counters {
    /// jemalloc only: refreshing its cached statistics failed, so `values` may be stale.
    pub epoch_error: Option<String>,
    /// Counter name and bytes. A counter that could not be read is `None`, never a misleading 0.
    pub values: Vec<(&'static str, Option<u64>)>,
}

/// The counters `GET /debug/memstats`, `GET /engine` and `/metrics` report. Empty for the
/// system allocator, which exposes none.
#[cfg(feature = "allocator-jemalloc")]
pub(crate) fn counters() -> Counters {
    use tikv_jemalloc_ctl::{epoch, stats};
    let epoch_error = epoch::advance().err().map(|e| e.to_string());
    let read = |r: Result<usize, tikv_jemalloc_ctl::Error>| r.ok().map(|v| v as u64);
    Counters {
        epoch_error,
        values: vec![
            ("allocated", read(stats::allocated::read())),
            ("active", read(stats::active::read())),
            ("resident", read(stats::resident::read())),
            ("retained", read(stats::retained::read())),
            ("mapped", read(stats::mapped::read())),
        ],
    }
}

/// mimalloc keeps its detailed statistics only in `MI_STAT` builds; the OS-level commit counters
/// are always tracked. Its own `current_rss` is the commit figure on Linux, so it is not
/// reported as a separate resident count.
#[cfg(all(feature = "allocator-mimalloc", not(feature = "allocator-jemalloc")))]
pub(crate) fn counters() -> Counters {
    let (mut committed, mut peak_committed) = (0usize, 0usize);
    // SAFETY: `mi_process_info` accepts null for every output it should skip and writes plain
    // `size_t` values through the others, which point at live locals.
    unsafe {
        libmimalloc_sys::mi_process_info(
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            &mut committed,
            &mut peak_committed,
            std::ptr::null_mut(),
        );
    }
    Counters {
        epoch_error: None,
        values: vec![
            ("committed", Some(committed as u64)),
            ("peak_committed", Some(peak_committed as u64)),
        ],
    }
}

#[cfg(not(any(feature = "allocator-jemalloc", feature = "allocator-mimalloc")))]
pub(crate) fn counters() -> Counters {
    Counters {
        epoch_error: None,
        values: Vec::new(),
    }
}
