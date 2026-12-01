//! Directory flush shared by the private-file writers that propagate its errors.

use std::io;
use std::path::Path;

/// Make renames into `path` durable: fsync on Unix (plain `fsync` on macOS, where
/// `sync_all` requests `F_FULLFSYNC`), and no directory flush on other targets.
pub(crate) fn sync_directory(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        let dir = std::fs::File::open(path)?;
        #[cfg(target_os = "macos")]
        {
            use std::os::fd::AsRawFd;
            // File::sync_all on macOS requests F_FULLFSYNC; directories need fsync.
            if unsafe { libc::fsync(dir.as_raw_fd()) } != 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        }
        #[cfg(not(target_os = "macos"))]
        dir.sync_all()
    }
    #[cfg(not(unix))]
    {
        // Approved Windows boundary: process restart with surviving filesystem state.
        // No unsupported directory flush, elevation or power-loss promise.
        let _ = path;
        Ok(())
    }
}
