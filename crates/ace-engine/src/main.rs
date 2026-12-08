//! outpace daemon entry point.

// The global allocator is a build-time choice. With neither allocator feature the binary uses
// Rust's system allocator; release builds pick one per target (see
// `tools/release/allocator-features.sh`), and `ace_engine::allocator` reports which.
//
// `allocator-jemalloc`: glibc's allocator never returns the pages freed after a stream ends to the
// OS, so RSS climbs to the playback high-water mark and stays there even with zero clients, the
// "memory leak" symptom that is really allocator retention. jemalloc with a background purge
// thread and short decay hands freed pages back, so idle RSS falls after teardown. It does not
// link on 32-bit musl (its 64-bit `ffs` helper needs a `__ffsdi2` builtin), MSVC or current
// Android NDKs (tikv-jemalloc-sys links libgcc, which they no longer ship).
//
// `allocator-mimalloc`: mimalloc v3, which builds on every target Outpace ships. It purges freed
// memory 1 s after it goes idle by default (`MIMALLOC_PURGE_DELAY`), driven by allocator activity
// rather than a background thread.
#[cfg(feature = "allocator-jemalloc")]
#[global_allocator]
static ALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[cfg(all(feature = "allocator-mimalloc", not(feature = "allocator-jemalloc")))]
#[global_allocator]
static ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[cfg(all(
    test,
    feature = "allocator-mimalloc",
    not(feature = "allocator-jemalloc")
))]
mod mimalloc_tests {
    #[test]
    fn rust_allocations_come_from_mimalloc() {
        let block = vec![0u8; 4096];
        // SAFETY: the query only compares the address against mimalloc's arenas.
        let owned = unsafe { libmimalloc_sys::mi_is_in_heap_region(block.as_ptr().cast()) };
        assert!(owned, "the global allocator is not mimalloc");
        assert_eq!(ace_engine::allocator::NAME, "mimalloc");
    }
}

// Purge dirty pages ~1s after they go idle and return muzzy pages immediately. On Linux a
// background thread does it even while the process is otherwise idle, which is what makes RSS drop
// back toward the live set after a stream tears down.
#[cfg(feature = "allocator-jemalloc")]
mod allocator_config {
    // jemalloc excludes Mach-O from its background-thread implementation, so asking for one on
    // Apple only prints `option background_thread currently supports pthread only` at startup.
    // Decay there is driven by allocator activity instead of an idle worker.
    #[cfg(not(target_vendor = "apple"))]
    const CONFIG: &std::ffi::CStr = c"background_thread:true,dirty_decay_ms:1000,muzzy_decay_ms:0";
    #[cfg(target_vendor = "apple")]
    const CONFIG: &std::ffi::CStr = c"background_thread:false,dirty_decay_ms:1000,muzzy_decay_ms:0";

    // jemalloc declares `extern const char *malloc_conf`: this must be a thin C pointer. A Rust
    // `&[u8]` is a (pointer, length) pair that only worked by accident of field order.
    #[repr(transparent)]
    struct MallocConf(*const std::ffi::c_char);

    // SAFETY: the pointer refers to immutable, NUL-terminated static bytes for the process lifetime.
    unsafe impl Sync for MallocConf {}

    // tikv-jemalloc-sys keeps prefixed (`_rjem_`) symbols on these targets (its
    // NO_UNPREFIXED_MALLOC_TARGETS), so jemalloc reads `_rjem_malloc_conf` there; exporting plain
    // `malloc_conf` would be silently ignored.
    #[used]
    #[cfg_attr(
        any(
            target_vendor = "apple",
            target_os = "android",
            target_os = "dragonfly"
        ),
        export_name = "_rjem_malloc_conf"
    )]
    #[cfg_attr(
        not(any(
            target_vendor = "apple",
            target_os = "android",
            target_os = "dragonfly"
        )),
        export_name = "malloc_conf"
    )]
    static MALLOC_CONF: MallocConf = MallocConf(CONFIG.as_ptr());

    #[cfg(test)]
    mod tests {
        // These read the allocator's effective options, not the Rust string, so a wrong symbol
        // name or ABI (which leaves jemalloc on its defaults) fails here. They assume no
        // MALLOC_CONF / _RJEM_MALLOC_CONF override in the test environment.
        #[test]
        fn background_thread_matches_platform_support() {
            let expected = cfg!(not(target_vendor = "apple"));
            assert_eq!(
                tikv_jemalloc_ctl::opt::background_thread::read().unwrap(),
                expected
            );
        }

        #[test]
        fn decay_settings_come_from_the_exported_configuration() {
            // SAFETY: both mallctl options are documented as `ssize_t`; the keys are NUL-terminated.
            let (dirty, muzzy) = unsafe {
                (
                    tikv_jemalloc_ctl::raw::read::<isize>(b"opt.dirty_decay_ms\0").unwrap(),
                    tikv_jemalloc_ctl::raw::read::<isize>(b"opt.muzzy_decay_ms\0").unwrap(),
                )
            };
            assert_eq!((dirty, muzzy), (1000, 0));
        }
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Before the runtime is built, so a panic on any thread, including during runtime
    // construction, reaches the log (#526).
    ace_engine::panic_log::install();
    // Same runtime `#[tokio::main]` builds, and the same panic if it cannot. An `Err` from `run` prints `Error: ...` and exits
    // with code 1; a main-thread panic exits 101.
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("Failed building the Runtime")
        .block_on(ace_engine::cli::run())
}
