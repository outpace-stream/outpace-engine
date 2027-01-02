# Shared Library

`liboutpace_engine.so` is the Outpace engine as a library with a small C interface. It is for
authors of Android apps and add-ons that run inside another app, such as a Kodi add-on. It serves
the same [HTTP API](Playing-Streams) as `outpace serve`.

Available from the first release after v1.9.0.

## Use the program if you can

The ordinary `outpace` program is the better choice when your code can start one. It runs in its
own process, so a crash cannot take the host app down, and every setting can change on a restart.

Android 10 and newer refuse to execute a downloaded file directly, but the system loader runs it:

| Android | Command |
| --- | --- |
| 10 and newer, 64-bit engine | `/system/bin/linker64 <path>/outpace serve` |
| 10 and newer, 32-bit engine | `/system/bin/linker <path>/outpace serve` |
| 5 to 9 | `<path>/outpace serve` |

Keep the file in the app's private storage. The first command was tested from a Kodi 21.3 add-on
on Android 15.

## Download

Releases have one best-effort archive per Android target, each with a `.sha256` file:

- `liboutpace-engine-<version>-aarch64-linux-android.tar.gz` (`arm64-v8a`)
- `liboutpace-engine-<version>-armv7-linux-androideabi.tar.gz` (`armeabi-v7a`)
- `liboutpace-engine-<version>-x86_64-linux-android.tar.gz` (`x86_64`)

Each holds the library, the header `outpace_engine.h` and the license. Load the library that
matches the **app's** architecture, which can be 32-bit on a 64-bit device. To build it for your own
machine, run `cargo build --release -p engine-ffi`.

Outpace is licensed under AGPL-3.0-or-later. Read the license before you distribute the library
with your own software.

## Interface

| Function | Does |
| --- | --- |
| `outpace_start(config_path, settings, log_path, error, error_size)` | Starts the engine and returns once it accepts connections |
| `outpace_stop(error, error_size)` | Stops it and waits for cleanup. Open requests get 3 seconds to finish |
| `outpace_running()` | `1` while it runs |
| `outpace_version()` | The engine version |
| `outpace_abi_version()` | The interface version, now `1` |

Start and stop return `0` on success, `1` on an error, `2` when the engine is already running and
`3` when it is not. `error` receives the message.

`settings` holds one `property=value` per line, written as for
[`outpace --set`](Command-Line). See the [Property Reference](Property-Reference). They outrank
the config file and the environment. `config_path` and `log_path` can be null: no config file is
read, and the log goes to standard error, which Android discards.

```python
import ctypes

# A directory in the app's private storage that holds the library.
private_dir = "/data/user/0/org.xbmc.kodi/files/outpace"

lib = ctypes.CDLL(private_dir + "/liboutpace_engine.so")
assert lib.outpace_abi_version() == 1
lib.outpace_start.argtypes = [ctypes.c_char_p] * 4 + [ctypes.c_size_t]
lib.outpace_stop.argtypes = [ctypes.c_char_p, ctypes.c_size_t]

settings = "\n".join([
    "http.bind=127.0.0.1:6878",
    f"engine.data_dir={private_dir}/data",
    f"store.cache.dir={private_dir}/cache",
])
error = ctypes.create_string_buffer(512)
if lib.outpace_start(None, settings.encode(), f"{private_dir}/engine.log".encode(),
                     error, len(error)) != 0:
    raise RuntimeError(error.value.decode())

# ... play http://127.0.0.1:6878/streams/ace/<id> ...

lib.outpace_stop(error, len(error))
```

## Limits

- One engine runs per process. It can stop and start again, with new settings.
- `proxy.*` and `identity.acestream.*` keep the values of the first start until the host process
  ends. A start that changes them fails.
- The data and cache directories must be in private storage, not on shared storage.
- The log file is emptied at each start and has no size limit.
- Always stop the engine before the host exits, so that it can clean up.
- The library adds no signal handlers at start. With
  [audio normalization](Environment-Variables) on, running FFmpeg may add one for `SIGCHLD`.
