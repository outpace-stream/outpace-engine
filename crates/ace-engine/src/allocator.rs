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

/// The counters `GET /debug/memstats`, `GET /engine` and `/metrics` report.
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

/// The system allocator exposes no counters, and neither does mimalloc usefully: its detailed
/// statistics need an `MI_STAT` build, and its OS-level `committed` figure counts whole arenas as
/// committed on Linux, where it overcommits (256 MiB with RSS near 70 MiB in a live soak).
#[cfg(not(feature = "allocator-jemalloc"))]
pub(crate) fn counters() -> Counters {
    Counters {
        epoch_error: None,
        values: Vec::new(),
    }
}
