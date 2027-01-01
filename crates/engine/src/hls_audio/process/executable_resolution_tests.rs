#[cfg(windows)]
use super::preflight::resolve_executable;
use super::preflight::resolve_executable_with;
#[cfg(windows)]
use super::smoke::smoke_input;
#[cfg(windows)]
use super::{build_command, PreparedNormalizer};
use std::path::PathBuf;

// Parallel tests can read the same clock value, so the sequence number is
// what keeps directories apart within a process. `create_dir` fails on an
// existing directory instead of silently sharing it.
fn temp_dir() -> PathBuf {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let unique = format!(
        "outpace-executable-resolution-{}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    );
    let path = std::env::temp_dir().join(unique);
    std::fs::create_dir(&path).unwrap();
    path
}

fn make_executable(path: &std::path::Path) {
    std::fs::write(path, b"synthetic executable placeholder").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }
}

#[test]
fn windows_bare_name_finds_exe_from_search_path() {
    let root = temp_dir();
    let binary = root.join("ffmpeg.exe");
    make_executable(&binary);

    assert_eq!(
        resolve_executable_with(std::path::Path::new("ffmpeg"), Some(root.as_os_str()), true,),
        Some(binary)
    );

    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn windows_explicit_path_accepts_missing_exe_suffix_and_preserves_existing_suffix() {
    let root = temp_dir();
    let binary = root.join("ffmpeg.exe");
    make_executable(&binary);

    assert_eq!(
        resolve_executable_with(&root.join("ffmpeg"), None, true),
        Some(binary.clone())
    );
    assert_eq!(resolve_executable_with(&binary, None, true), Some(binary));

    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn windows_bare_exe_name_matches_without_appending_another_suffix() {
    let root = temp_dir();
    let binary = root.join("ffmpeg.exe");
    make_executable(&binary);
    let search_path = root.as_os_str().to_owned();

    assert_eq!(
        resolve_executable_with(std::path::Path::new("ffmpeg.exe"), Some(&search_path), true,),
        Some(binary)
    );

    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn windows_bare_dotted_name_is_exact_and_extensionless_file_does_not_beat_exe() {
    let root = temp_dir();
    let dotted_exact = root.join("ffmpeg.custom");
    let dotted_exe = root.join("ffmpeg.custom.exe");
    make_executable(&dotted_exact);
    make_executable(&dotted_exe);
    let dotted_search_path = root.as_os_str().to_owned();
    assert_eq!(
        resolve_executable_with(
            std::path::Path::new("ffmpeg.custom"),
            Some(&dotted_search_path),
            true,
        ),
        Some(dotted_exact),
        "a dotted bare name must resolve the exact file, not its .exe sibling"
    );

    let extensionless = root.join("ffmpeg");
    make_executable(&extensionless);
    let binary = root.join("ffmpeg.exe");
    make_executable(&binary);
    assert_eq!(
        resolve_executable_with(
            std::path::Path::new("ffmpeg"),
            Some(&dotted_search_path),
            true,
        ),
        Some(binary),
        "Windows bare names must choose .exe, never an extensionless file"
    );

    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn windows_explicit_path_prefers_appended_exe_then_falls_back_to_original() {
    let root = temp_dir();
    let original = root.join("ffmpeg.bin");
    let appended = root.join("ffmpeg.bin.exe");
    make_executable(&original);
    make_executable(&appended);
    assert_eq!(
        resolve_executable_with(&original, None, true),
        Some(appended)
    );

    std::fs::remove_file(root.join("ffmpeg.bin.exe")).unwrap();
    assert_eq!(
        resolve_executable_with(&original, None, true),
        Some(original)
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn unix_explicit_path_does_not_add_exe() {
    let root = temp_dir();
    let original = root.join("ffmpeg");
    let appended = root.join("ffmpeg.exe");
    make_executable(&appended);
    assert_eq!(resolve_executable_with(&original, None, false), None);

    make_executable(&original);
    assert_eq!(
        resolve_executable_with(&original, None, false),
        Some(original)
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn missing_search_path_does_not_search_the_current_directory() {
    let name = format!(
        "outpace-executable-resolution-cwd-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let binary = std::env::current_dir().unwrap().join(&name);
    make_executable(&binary);
    assert_eq!(
        resolve_executable_with(std::path::Path::new(&name), None, false),
        None,
        "a missing PATH must not cause an implicit cwd search"
    );
    std::fs::remove_file(binary).unwrap();
}

#[test]
fn windows_empty_search_path_entries_are_skipped() {
    let root = temp_dir();
    let name = format!(
        "outpace-empty-path-{}-{}.exe",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let binary = root.join(&name);
    make_executable(&binary);
    let cwd_binary = std::env::current_dir().unwrap().join(&name);
    make_executable(&cwd_binary);
    let paths = std::env::join_paths([std::ffi::OsStr::new(""), root.as_os_str()]).unwrap();
    assert_eq!(
        resolve_executable_with(std::path::Path::new(&name), Some(&paths), true),
        Some(binary)
    );
    std::fs::remove_file(cwd_binary).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(windows)]
#[test]
fn native_windows_explicit_path_is_canonical_and_retained_for_children() {
    let root = temp_dir();
    let binary = root.join("ffmpeg-test.exe");
    make_executable(&binary);

    let prepared = PreparedNormalizer {
        executable: resolve_executable(&binary).unwrap(),
    };
    assert_eq!(prepared.executable, binary.canonicalize().unwrap());
    let command = build_command(&prepared, &smoke_input().1);
    assert_eq!(
        command.as_std().get_program(),
        prepared.executable.as_os_str()
    );

    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn unix_name_resolution_does_not_add_exe() {
    let root = temp_dir();
    let exe_only = root.join("ffmpeg.exe");
    make_executable(&exe_only);
    let search_path = root.as_os_str().to_owned();

    assert_eq!(
        resolve_executable_with(std::path::Path::new("ffmpeg"), Some(&search_path), false,),
        None
    );

    let extensionless = root.join("ffmpeg");
    make_executable(&extensionless);
    assert_eq!(
        resolve_executable_with(std::path::Path::new("ffmpeg"), Some(&search_path), false,),
        Some(extensionless)
    );

    std::fs::remove_dir_all(root).unwrap();
}
