//! Scoped temporary directories for engine tests.
//!
//! A [`TestDir`] owns a unique path under [`std::env::temp_dir`] and removes it, with
//! everything below it, when dropped, so a failing or early-returning test does not leak
//! its fixture. Declare it before any runtime, manager or task that uses the path so it
//! drops after them.
use std::ops::Deref;
use std::path::{Path, PathBuf};

pub(crate) struct TestDir(PathBuf);

impl TestDir {
    /// Creates a fresh, empty directory labelled `label`.
    pub(crate) fn new(label: &str) -> Self {
        let dir = Self::absent(label);
        std::fs::create_dir_all(&dir.0).unwrap();
        dir
    }

    /// Reserves a unique path labelled `label` without creating it, for code under test
    /// that must observe an initially absent directory. Whatever is created there is
    /// still removed on drop.
    pub(crate) fn absent(label: &str) -> Self {
        Self(std::env::temp_dir().join(format!(
            "outpace-{label}-{}-{}",
            std::process::id(),
            rand::random::<u64>()
        )))
    }
}

impl Deref for TestDir {
    type Target = Path;

    fn deref(&self) -> &Path {
        &self.0
    }
}

impl AsRef<Path> for TestDir {
    fn as_ref(&self) -> &Path {
        &self.0
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
