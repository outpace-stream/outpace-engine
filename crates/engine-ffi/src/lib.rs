//! The engine as a shared library, for programs that cannot run the `outpace` binary.
//!
//! This is only the C boundary of [`engine::embed`]: it converts strings, keeps the one engine a
//! process can run, and turns panics into errors. `include/outpace_engine.h` documents the
//! interface for callers.

use engine::embed::Engine;
use std::ffi::{c_char, c_int, c_uint, CStr};
use std::panic::{catch_unwind, UnwindSafe};
use std::sync::{Mutex, MutexGuard, Once};

const ABI_VERSION: c_uint = 1;

const OK: c_int = 0;
const ERROR: c_int = 1;
const ALREADY_RUNNING: c_int = 2;
const NOT_RUNNING: c_int = 3;

static ENGINE: Mutex<Option<Engine>> = Mutex::new(None);

fn engine() -> MutexGuard<'static, Option<Engine>> {
    ENGINE.lock().unwrap_or_else(|poison| poison.into_inner())
}

type Failure = (c_int, String);

fn failure(message: impl std::fmt::Display) -> Failure {
    (ERROR, message.to_string())
}

#[no_mangle]
pub extern "C" fn outpace_abi_version() -> c_uint {
    ABI_VERSION
}

#[no_mangle]
pub extern "C" fn outpace_version() -> *const c_char {
    concat!(env!("CARGO_PKG_VERSION"), "\0").as_ptr().cast()
}

/// # Safety
///
/// Each string is null or NUL-terminated, and `error` is null or has room for `error_size` bytes.
#[no_mangle]
pub unsafe extern "C" fn outpace_start(
    config_path: *const c_char,
    settings: *const c_char,
    log_path: *const c_char,
    error: *mut c_char,
    error_size: usize,
) -> c_int {
    // SAFETY: the caller's contract above.
    let arguments = unsafe {
        (
            text(config_path, "config_path"),
            text(settings, "settings"),
            text(log_path, "log_path"),
        )
    };
    let result = guard(move || {
        let (config, settings, log) = (arguments.0?, arguments.1?, arguments.2?);
        start(config, settings, log)
    });
    // SAFETY: the caller's contract above.
    unsafe { report(result, error, error_size) }
}

/// # Safety
///
/// `error` is null or has room for `error_size` bytes.
#[no_mangle]
pub unsafe extern "C" fn outpace_stop(error: *mut c_char, error_size: usize) -> c_int {
    let result = guard(|| {
        // Held until the engine is gone, so that a start meanwhile waits for its ports.
        let mut running = engine();
        match running.take() {
            Some(engine) => engine.stop().map_err(failure),
            None => Err((NOT_RUNNING, "the engine is not running".into())),
        }
    });
    // SAFETY: the caller's contract above.
    unsafe { report(result, error, error_size) }
}

#[no_mangle]
pub extern "C" fn outpace_running() -> c_int {
    engine().as_ref().is_some_and(Engine::is_running).into()
}

fn start(
    config: Option<String>,
    settings: Option<String>,
    log: Option<String>,
) -> Result<(), Failure> {
    let mut running = engine();
    if running.as_ref().is_some_and(Engine::is_running) {
        return Err((ALREADY_RUNNING, "the engine is already running".into()));
    }
    // One that ended by itself and was never stopped.
    *running = None;

    let log = log
        .map(|path| {
            std::fs::File::create(&path)
                .map_err(|error| failure(format!("cannot create the log file {path}: {error}")))
        })
        .transpose()?;
    logging::set_file(log);
    // The hook belongs to this library's copy of the standard library, not to the host.
    static PANIC_LOG: Once = Once::new();
    PANIC_LOG.call_once(engine::panic_log::install);

    let settings = settings
        .iter()
        .flat_map(|settings| settings.lines())
        .filter(|line| !line.trim().is_empty())
        .map(str::to_owned)
        .collect();
    *running = Some(Engine::start(config.map(Into::into), settings).map_err(failure)?);
    Ok(())
}

/// Run `call` without letting a panic cross into the caller.
fn guard(call: impl FnOnce() -> Result<(), Failure> + UnwindSafe) -> Result<(), Failure> {
    catch_unwind(call).unwrap_or_else(|_| Err(failure("internal error; see the engine log")))
}

/// # Safety
///
/// `value` is null or NUL-terminated.
unsafe fn text(value: *const c_char, name: &str) -> Result<Option<String>, Failure> {
    if value.is_null() {
        return Ok(None);
    }
    // SAFETY: not null, and NUL-terminated by the contract above.
    match unsafe { CStr::from_ptr(value) }.to_str() {
        Ok(value) => Ok(Some(value.to_owned())),
        Err(_) => Err(failure(format!("{name} is not valid UTF-8"))),
    }
}

/// Return the code of `result` and write its message to `error`, cut to fit.
///
/// # Safety
///
/// `error` is null or has room for `error_size` bytes.
unsafe fn report(result: Result<(), Failure>, error: *mut c_char, error_size: usize) -> c_int {
    let (code, message) = result.err().unwrap_or((OK, String::new()));
    if !error.is_null() && error_size > 0 {
        let end = message.floor_char_boundary(error_size - 1);
        // SAFETY: `end` plus the NUL fit in `error_size`, and a fresh String does not overlap it.
        unsafe {
            std::ptr::copy_nonoverlapping(message.as_ptr().cast(), error, end);
            *error.add(end) = 0;
        }
    }
    code
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reported(result: Result<(), Failure>, size: usize) -> (c_int, String) {
        let mut buffer = vec![0x7f; size + 1];
        // SAFETY: the buffer has more than `size` bytes.
        let code = unsafe { report(result, buffer.as_mut_ptr(), size) };
        assert_eq!(buffer[size], 0x7f, "wrote past the buffer");
        // SAFETY: report always terminates a non-empty buffer.
        let text = unsafe { CStr::from_ptr(buffer.as_ptr()) };
        (code, text.to_str().unwrap().to_owned())
    }

    #[test]
    fn messages_are_cut_to_the_buffer_on_a_character_boundary() {
        assert_eq!(reported(Ok(()), 8), (OK, String::new()));
        assert_eq!(
            reported(Err(failure("abcdef")), 7),
            (ERROR, "abcdef".into())
        );
        assert_eq!(reported(Err(failure("abcdef")), 4), (ERROR, "abc".into()));
        assert_eq!(reported(Err(failure("aé")), 3), (ERROR, "a".into()));
        assert_eq!(reported(Err(failure("a")), 1), (ERROR, String::new()));
        // SAFETY: a null buffer is allowed.
        let code = unsafe { report(Err(failure("a")), std::ptr::null_mut(), 9) };
        assert_eq!(code, ERROR);
    }

    #[test]
    fn a_panic_becomes_an_error() {
        assert_eq!(guard(|| panic!("test")).unwrap_err().0, ERROR);
    }

    #[test]
    fn strings_must_be_utf8() {
        // SAFETY: null or NUL-terminated literals.
        unsafe {
            assert_eq!(text(std::ptr::null(), "x"), Ok(None));
            assert_eq!(text(c"a".as_ptr(), "x"), Ok(Some("a".into())));
            assert!(text(c"\xff".as_ptr(), "x").is_err());
        }
    }
}
