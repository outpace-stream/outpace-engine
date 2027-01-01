//! Disk cache preflight and memory budget checks. Only prepare and reset mutate storage.
use crate::config::{safe_in_memory_pool_limit, CacheType, Config};

/// Marker that `OUTPACE_CACHE_DIR` is a dedicated Outpace disk cache and may be wiped at startup.
pub(super) const DISK_CACHE_SENTINEL: &str = ".outpace-cache";

// Resolve existing ancestors without creating a directory. Missing suffixes can be
// projected lexically; existing symlinks must be resolved before processing `..`.
fn projected_directory(path: &std::path::Path) -> std::io::Result<std::path::PathBuf> {
    use std::path::Component;
    if path.as_os_str().is_empty() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "empty cache directory",
        ));
    }
    let absolute = if path.is_absolute() {
        path.to_owned()
    } else {
        std::env::current_dir()?.join(path)
    };
    let mut resolved = std::path::PathBuf::new();
    for component in absolute.components() {
        match component {
            Component::CurDir => continue,
            Component::ParentDir => {
                resolved.pop();
            }
            other => resolved.push(other.as_os_str()),
        }
        match std::fs::canonicalize(&resolved) {
            Ok(path) => {
                if !std::fs::metadata(&path)?.is_dir() {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::NotADirectory,
                        "invalid cache directory",
                    ));
                }
                resolved = path;
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                match std::fs::symlink_metadata(&resolved) {
                    Err(missing) if missing.kind() == std::io::ErrorKind::NotFound => {}
                    _ => return Err(error), // Includes dangling symlinks.
                }
            }
            Err(error) => return Err(error),
        }
    }
    match std::fs::metadata(&resolved) {
        Ok(metadata) if !metadata.is_dir() => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::NotADirectory,
                "invalid cache directory",
            ))
        }
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => return Err(error),
        _ => {}
    }
    Ok(resolved)
}

pub(super) fn preflight_disk_cache_paths(
    config: &Config,
) -> Result<(), Box<dyn std::error::Error>> {
    if config.cache_type != CacheType::Disk {
        return Ok(());
    }
    let cache = projected_directory(&config.cache_dir)?;
    let data = projected_directory(&config.data_dir)?;
    if data.starts_with(&cache) {
        return Err("OUTPACE_CACHE_DIR must not equal or contain OUTPACE_DATA_DIR".into());
    }
    if cache.starts_with(data.join(crate::config::DESCRIPTOR_FALLBACK_SUBDIR)) {
        return Err(
            "OUTPACE_CACHE_DIR must not be inside the descriptor store <OUTPACE_DATA_DIR>/descriptors"
                .into(),
        );
    }
    if cache.starts_with(crate::relay::cache_dir(&data)) {
        return Err(
            "OUTPACE_CACHE_DIR must not be inside the resolver relay's cache <OUTPACE_DATA_DIR>/resolver-relay"
                .into(),
        );
    }
    ensure_disk_cache_is_dedicated(&cache)
}

/// Startup wipe is safe only for a dedicated cache: an empty directory (first run) or one that
/// already contains a regular [`DISK_CACHE_SENTINEL`] file. An operator path such as `/tmp` or
/// a home directory is not dedicated merely because it is not an ancestor of `data_dir`.
fn ensure_disk_cache_is_dedicated(
    cache_dir: &std::path::Path,
) -> Result<(), Box<dyn std::error::Error>> {
    if !cache_dir.exists() {
        return Ok(());
    }
    let sentinel = cache_dir.join(DISK_CACHE_SENTINEL);
    // A symlink to an unrelated file is not a marker owned by this cache directory.
    if std::fs::symlink_metadata(sentinel).is_ok_and(|metadata| metadata.file_type().is_file()) {
        return Ok(());
    }
    let mut entries = std::fs::read_dir(cache_dir).map_err(|e| {
        format!(
            "cannot inspect OUTPACE_CACHE_DIR {}: {e}",
            cache_dir.display()
        )
    })?;
    if entries.next().is_none() {
        return Ok(());
    }
    Err(format!(
        "OUTPACE_CACHE_DIR {} is not a dedicated Outpace cache (missing regular {DISK_CACHE_SENTINEL} file); refusing to wipe it. Use an empty directory or create a regular {DISK_CACHE_SENTINEL} file only if all contents may be deleted",
        cache_dir.display()
    )
    .into())
}

/// Reject an in-memory retention budget that leaves insufficient target-relative address space
/// for allocator overhead, store indexes, runtime buffers, and other active sessions. Disk cache
/// accounting remains `u64` and is not constrained by the process's maximum object size.
pub(super) fn validate_cache_budget(config: &Config) -> Result<(), String> {
    validate_cache_budget_for_object_limit(config, isize::MAX as u64)
}

pub(super) fn validate_cache_budget_for_object_limit(
    config: &Config,
    max_object_bytes: u64,
) -> Result<(), String> {
    let safe_limit = safe_in_memory_pool_limit(max_object_bytes);
    if config.cache_type == CacheType::Memory && config.seed_store_bytes > safe_limit {
        return Err(format!(
            "OUTPACE_SEED_STORE_BYTES={} exceeds this target's conservative {}-byte memory-cache limit; reduce it or set OUTPACE_CACHE_TYPE=disk",
            config.seed_store_bytes, safe_limit
        ));
    }
    Ok(())
}

/// Create and resolve the disk/data roots before any persistent state is loaded or cache cleanup
/// runs. Validation and later deletion must use this exact canonical cache path: lexically
/// collapsing `..` first is unsafe because `symlink/..` is resolved by the filesystem relative to
/// the symlink target, not its lexical parent.
///
/// A cache nested under the data directory is safe and remains the documented default. A cache
/// equal to or containing the data directory is rejected because startup wipes the cache root.
pub(super) fn prepare_disk_cache_paths(
    config: &mut Config,
) -> Result<(), Box<dyn std::error::Error>> {
    if config.cache_type != CacheType::Disk {
        return Ok(());
    }

    // Directory creation is non-destructive and lets canonicalize apply the same symlink/`..`
    // semantics that remove_dir_all will use. Do this before identity creation so a rejected
    // relationship cannot overwrite or delete persistent state.
    std::fs::create_dir_all(&config.cache_dir).map_err(|e| {
        format!(
            "cannot create OUTPACE_CACHE_DIR {}: {e}",
            config.cache_dir.display()
        )
    })?;
    std::fs::create_dir_all(&config.data_dir).map_err(|e| {
        format!(
            "cannot create OUTPACE_DATA_DIR {}: {e}",
            config.data_dir.display()
        )
    })?;

    let cache_dir = config.cache_dir.canonicalize()?;
    let data_dir = config.data_dir.canonicalize()?;
    if data_dir.starts_with(&cache_dir) {
        return Err(format!(
            "OUTPACE_CACHE_DIR {} must not equal or contain OUTPACE_DATA_DIR {}; use a cache directory nested inside the data directory or a separate path",
            config.cache_dir.display(),
            config.data_dir.display()
        )
        .into());
    }
    // The wiped cache must not swallow the descriptor fallback store either (#562).
    let descriptors = data_dir.join(crate::config::DESCRIPTOR_FALLBACK_SUBDIR);
    if cache_dir.starts_with(&descriptors) {
        return Err(format!(
            "OUTPACE_CACHE_DIR {} must not be inside {}, which keeps last-known-good descriptors",
            config.cache_dir.display(),
            descriptors.display()
        )
        .into());
    }
    // Nor the resolver relay's saved answers (#614).
    let relay = crate::relay::cache_dir(&data_dir);
    if cache_dir.starts_with(&relay) {
        return Err(format!(
            "OUTPACE_CACHE_DIR {} must not be inside {}, which keeps the resolver relay's answers",
            config.cache_dir.display(),
            relay.display()
        )
        .into());
    }
    config.cache_dir = cache_dir;
    config.data_dir = data_dir;
    Ok(())
}

fn mark_disk_cache_dir(cache_dir: &std::path::Path) -> Result<(), Box<dyn std::error::Error>> {
    std::fs::write(cache_dir.join(DISK_CACHE_SENTINEL), b"outpace disk cache\n").map_err(|e| {
        format!(
            "cannot mark OUTPACE_CACHE_DIR {} as a dedicated cache: {e}",
            cache_dir.display()
        )
        .into()
    })
}

pub(super) fn reset_disk_cache(config: &Config) -> Result<(), Box<dyn std::error::Error>> {
    // Fail fast on a misconfigured disk cache, and start from a clean slate: wipe the cache root
    // so per-infohash dirs orphaned by a hard crash (no `Drop` ran) don't survive a restart. The
    // cache is ephemeral (piece data goes stale; broadcasts rebuild theirs from live ingest), so
    // wiping a dedicated cache is safe. An unmarked operator path is not wiped.
    if config.cache_type == CacheType::Disk {
        if config.cache_dir.exists() {
            ensure_disk_cache_is_dedicated(&config.cache_dir)?;
            std::fs::remove_dir_all(&config.cache_dir).map_err(|e| {
                format!(
                    "cannot clear OUTPACE_CACHE_DIR {}: {e}",
                    config.cache_dir.display()
                )
            })?;
        }
        std::fs::create_dir_all(&config.cache_dir).map_err(|e| {
            format!(
                "cannot create OUTPACE_CACHE_DIR {}: {e}",
                config.cache_dir.display()
            )
        })?;
        mark_disk_cache_dir(&config.cache_dir)?;
    }
    Ok(())
}
