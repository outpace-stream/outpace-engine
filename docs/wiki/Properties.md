# Properties

(edge) Every Outpace setting is a **property** with a dotted name, such as
`stream.hls.window_segments`, grouped by the part of the engine it belongs to. Each property is
also an `OUTPACE_*` environment variable, which keeps working exactly as before. You can set
properties in four places:

- a **config file** in TOML;
- **environment variables** (`OUTPACE_*`);
- **`--set path=value`** on the command line;
- for container images and the Windows service, an **image defaults file** that the
  distribution ships.

The daemon still reads them once at startup: restart it after a change. You can read every
property over the HTTP API ([below](#reading-properties-over-http)); changing properties while
the daemon runs is planned, not available yet.

## Where a value comes from

From lowest to highest precedence:

| Layer | Shown as | Where it comes from |
| --- | --- | --- |
| Built-in default | `default` | The engine itself. |
| Image defaults | `image` | The file named by `OUTPACE_DEFAULTS_FILE`. The container image ships one (see [Installation](Installation#container-image)), and the Windows service uses it for its data directory. |
| Config file | `file` | The engine config file, below. |
| Environment | `env:OUTPACE_X` | The `OUTPACE_*` variable for the property. |
| Command line | `cli` | `--set path=value`. |

The highest layer that sets a property wins, and each property is decided on its own. So an
environment variable overrides the config file for that property only, and the file still
applies to every other property it sets.

Validation runs on the merged result, exactly as it always has for environment variables. A
value in the config file is checked by the same rules as its variable, and an invalid
combination stops startup before any listener opens. When the property at fault came from the
config file, the error says so, with the file and line:

```text
Error: "stream.hls.startup_segments (OUTPACE_HLS_STARTUP_SEGMENTS) must be <= stream.hls.window_segments (OUTPACE_HLS_WINDOW_SEGMENTS); stream.hls.window_segments is set in /etc/outpace/outpace.toml, line 2; stream.hls.startup_segments is set in /etc/outpace/outpace.toml, line 3"
```

Run `outpace config show` to see each property's value and the layer it comes from.

For the Windows service, its own data directory default (`%ProgramData%\outpace`) is an image
value, and an error caused by it says `engine.data_dir comes from the service default`.

## The config file

```toml
# ~/.config/outpace/outpace.toml

[http]
bind = "0.0.0.0:6878"
allowed_hosts = ["tv.example"]

[stream.hls]
window_segments = 10          # a longer playlist for the living-room box

[peer.inbound]
max_connections = 128

[broadcast.sources.sports]
url = "https://origin.example/live.ts"
```

### Which file

1. `--config PATH`, accepted by every command except `outpace service`;
2. else the `OUTPACE_CONFIG` environment variable;
3. else the platform default, `<config dir>/outpace/outpace.toml`:
   - Linux and the BSDs: `$XDG_CONFIG_HOME/outpace/outpace.toml`, or
     `~/.config/outpace/outpace.toml`;
   - macOS: `~/Library/Application Support/outpace/outpace.toml`;
   - Windows: `%APPDATA%\outpace\outpace.toml`, and for the
     [Windows service](Deployment#windows-service) `%ProgramData%\outpace\outpace.toml`.

The container image sets `OUTPACE_CONFIG=/var/lib/outpace/outpace.toml`, on the data volume.

A missing file is not an error: it just sets nothing. The exception is the
[Windows service](Deployment#windows-service), which refuses to start when the file
`OUTPACE_CONFIG` names is missing. A file that exists but can't be read,
isn't valid UTF-8 or isn't valid TOML stops startup. `--no-config` reads no file at all, which
is handy for one-off `outpace play` runs and for tests.

### Format

- Property names map onto TOML tables and dotted keys. `[stream.hls]` followed by
  `window_segments = 10`, `stream.hls.window_segments = 10` and
  `stream = { hls = { window_segments = 10 } }` all mean the same thing.
- **Unknown keys are errors**, with the key and its line, so a typo never silently turns a
  feature off.
- **Types are strict.** Booleans are `true` or `false`; numbers are plain non-negative
  integers (`134217728`, not `"128MiB"`); addresses, paths, names and URLs are strings.
- **Units are in the name:** `_ms` is milliseconds, `_secs` and `max_seconds` are seconds,
  `_bytes` is bytes.
- **Lists** are arrays of strings, for example `allowed_hosts = ["a.example", "*.lan"]`. An
  entry can't contain a comma, because the variable form separates entries with commas. An
  empty list, `[]`, is an error ("empty list; remove the key to use the default"): leave the
  key out instead.
- **Maps** (`broadcast.sources`, `broadcast.options`, `private.descriptors`,
  `support.sources`) are tables whose keys are your names, written the same way as the JSON the
  variable takes:

  ```toml
  [broadcast.options.my-channel]
  title = "My channel"

  [private.descriptors]
  my-feed = "/srv/outpace/my-feed.acelive"
  ```

- The three "exact `1`" switches (`discovery.tracker_allow_non_global`,
  `discovery.transport_allow_non_global`, `broadcast.sources_allow_non_global`) and
  `diagnostics.seed_debug` are plain booleans in the file.
- To leave an optional property (such as `relay.bind`) unset, leave it out.

### Secrets in the file

Some properties are secrets: `proxy.url`, `relay.tokens`, `discovery.resolvers`,
`broadcast.sources`, `support.sources`, the [private peer mode](Private-Peer-Mode) settings
`private.peers` and `private.descriptors`, and the AceStream identity's `device_id`,
`hardware_key` and `user_agent`. The engine never prints their values, in `outpace config` or in
errors. On Linux, macOS and the BSDs, if the config file sets one and other users can read the
file, the daemon logs a `[props] WARNING` at startup and keeps running; make the file private
with `chmod 600`. Windows has no such warning: there the
[Windows service](Deployment#windows-service) refuses a config file that accounts other than
SYSTEM and Administrators can change, and you restrict reading with the file's access list.

## `--set`

`--set path=value` sets one property for this run, above the environment and the file. Repeat
it for several; a later one for the same property wins.

```bash
outpace serve --set stream.hls.window_segments=10 --set compat.enabled=false
outpace --no-config play --set stream.prebuffer.duration_ms=5000 acestream://0123456789abcdef0123456789abcdef01234567
```

Booleans take `true`, `false`, `1` or `0`. Every other value is written the way its environment
variable takes it: lists comma-separated, maps as JSON. A malformed `--set` is reported without
its value, which may be a secret: the error names at most the property.

## Checking the configuration

```bash
outpace config show                     # every property, its value and where it comes from
outpace config show --prefix stream.hls # only the properties under stream.hls
outpace config show --layers            # also every layer that sets each property
outpace config check                    # validate as serve would, then exit 0 or 1
outpace config schema --format markdown # the full property list
```

`outpace config show` prints TOML, with the source as a comment. Every value it prints from the
config file, the environment or `--set` is valid in the config file: copy a line into the file
and it means the same thing. Environment values are shown as the engine reads them, so
`OUTPACE_ALLOWED_HOSTS=a.example,b.example` shows as `["a.example", "b.example"]`, a JSON map as
an inline table, and an exact-`1` switch as `true` only when it is `1`. Secrets show as `(set)`,
and a default the engine works out at startup is described in parentheses.

```text
# config file: /home/me/.config/outpace/outpace.toml
http.bind = "127.0.0.1:6878"  # default
stream.hls.window_segments = 12  # env:OUTPACE_HLS_WINDOW_SEGMENTS
#   default  8
#   file     10 (line 7)
#   env      12  (OUTPACE_HLS_WINDOW_SEGMENTS)
proxy.url = (set)  # file
```

These commands start nothing and use no network. See [Command Line](Command-Line#outpace-config)
for every option.

## Reading properties over HTTP

(edge) The daemon reports its properties on the normal HTTP API, read-only. Like every route,
these sit behind the [`Host` check](Configuration#allowed-host-names), and they never get the
cross-origin headers of `OUTPACE_MEDIA_CORS_ORIGINS`, so a web page on another origin can't read
them.

`GET /properties` shows every setting that isn't a secret to anyone who can reach the HTTP API,
including addresses, paths and host names from your configuration. Only the secrets listed
[above](#secrets-in-the-file) are hidden. Keep the API on a trusted network, as you would for
the rest of it (see [Configuration](Configuration#allowed-host-names)).

| Route | Returns |
| --- | --- |
| `GET /properties` | Every property: its value and the layer it comes from. |
| `GET /properties/<path>` | One property, such as `GET /properties/stream.hls.window_segments`. |
| `GET /properties/defaults` | The built-in default of every property, and the image default where the image defaults file sets one. |

```bash
curl 'http://127.0.0.1:6878/properties?prefix=stream.hls,proxy.url'
```

```json
{
  "revision": 0,
  "config_file": {"path": "/home/me/.config/outpace/outpace.toml", "exists": true, "changed_on_disk": false},
  "pending": {"reload": [], "restart": []},
  "properties": {
    "stream.hls.window_segments": {"value": 12, "source": "env:OUTPACE_HLS_WINDOW_SEGMENTS", "pending": null},
    "stream.hls.segment_duration_ms": {"value": 5000, "source": "default", "pending": null},
    "proxy.url": {"value": null, "set": true, "source": "file", "pending": null}
  }
}
```

- `source` is `default`, `image`, `file`, `env:OUTPACE_X` (the variable that set it, which can
  be a deprecated alias) or `cli`: `--set`, and what `outpace broadcast` changes itself
  (`--public-host` adds to `http.allowed_hosts`, `peer.inbound.enabled` is always on, and
  `--key-name` or `--key-label` change `broadcast.options`).
- An enum value is reported in its listed spelling: `OUTPACE_HOST_CHECK=STRICT` shows as
  `strict`, which is what the engine runs.
- `value` is in JSON: numbers, booleans, strings, arrays and objects. An unset optional
  property is `null`.
- **Secrets** (listed [above](#secrets-in-the-file)) are never returned: `value` is `null` and
  `set` says whether one is configured (an empty value, such as `OUTPACE_PROXY=`, is not set).
  `broadcast.sources`, `support.sources` and `private.descriptors` also list their `keys` (the
  names, not the URLs or paths). `private.peers` shows only whether it is set; `GET /network-policy` gives the number of
  allowed peers. The same applies everywhere below,
  including `GET /properties/defaults`, where a secret's `default` and `image` are
  `{"value": null, "set": ...}` objects instead of values.
- `config_file` is the file the daemon read, `null` with `--no-config`. `changed_on_disk` is
  `true` once the file's size or modification time differs from when the daemon read it: the
  running engine doesn't have those changes until you restart it.
- `revision` is `0`, every `pending` is `null` and the `pending` lists are empty. They become
  useful once properties can change while the daemon runs.

Query parameters:

- `prefix=stream.hls,peer.inbound`: only the properties under these prefixes. A prefix matches
  whole name segments, so `stream.hls` matches `stream.hls.window_segments` but not a
  `stream.hlsx`. Up to 16 prefixes, comma-separated or repeated. Works on `/properties` and
  `/properties/defaults`.
- `meta=true`: add each property's registry entry under `meta`: `type` (with the allowed
  `values` of an enum or the `items` of a list), `unit`, `default`, `env` and any deprecated
  `aliases`, `apply` (`live`, `reload` or `restart`) with its `effect` or `reload_unit`,
  `secret`, `local_access`, `api_writable` and `doc`. The same data as
  `outpace config schema`.
- `layers=true`: add `layers`, every layer that sets the property, lowest first, so the last one
  is the layer `source` names. A file value has its `line`. When both a variable and its
  deprecated alias are set, the alias comes first because the variable wins. This answers "why is my file setting ignored": a later layer shadows it.

```bash
curl 'http://127.0.0.1:6878/properties/stream.hls.window_segments?layers=true'
```

```json
{
  "revision": 0,
  "value": 12,
  "source": "env:OUTPACE_HLS_WINDOW_SEGMENTS",
  "pending": null,
  "layers": [
    {"source": "default", "value": 8},
    {"source": "file", "value": 10, "line": 7},
    {"source": "env:OUTPACE_HLS_WINDOW_SEGMENTS", "value": 12}
  ]
}
```

Errors are JSON, as on every native route, and never repeat a value:

| Status | Code | When |
| --- | --- | --- |
| `400` | `invalid_request` | An unknown query parameter, or `meta` or `layers` not `true`, `false`, `1` or `0`. |
| `400` | `too_many_prefixes` | More than 16 prefixes. |
| `404` | `unknown_property` | A path or prefix no property has. `errors` lists each one, in request order; something that doesn't look like a property name is listed as `{"code": "invalid_path"}` without repeating it. |

`GET /engine` also has a `properties` object with the same `revision` and `pending` lists (see
[Engine summary](Support-Sources-and-Operations#engine-summary)).

## Property names

`outpace config schema` lists every property with its variable, type, unit, default and flags,
as JSON (the default) or as a Markdown table. Each variable on the
[Environment Variables](Environment-Variables) page has a property; the scopes are:

| Scope | What it covers |
| --- | --- |
| `engine.*` | Data directory and session admission. |
| `http.*` | The HTTP API listener and its request guards. |
| `compat.*` | The AceStream-compatible HTTP subset and external search. |
| `identity.*` | [Engine camouflage](Engine-Camouflage). |
| `stream.*` | Playback: buffering, live recovery, HLS, timeshift, audio conversion, origin HLS. |
| `peer.*` | The peer listener, seeding, inbound peers and port mapping. |
| `store.*` | Seed stores, the disk cache and the VOD free-space reserve. |
| `discovery.*` | Trackers, bootstrap peers, catalog hosts, resolvers. |
| `relay.*` | The [resolver relay](Resolvers). |
| `broadcast.*` | Broadcast ingest, pull sources, profiles, catalog registration, key names. |
| `support.*` | [Support sources](Support-Sources-and-Operations). |
| `cast.*` | [Casting](Casting). |
| `proxy.*` | The [outbound proxy](Outbound-Proxy). |
| `private.*` | [Private peer mode](Private-Peer-Mode). |
| `diagnostics.*` | Metrics and debug logging. |

## Related pages

- [Configuration](Configuration)
- [Environment Variables](Environment-Variables)
- [Command Line](Command-Line)
- [Installation](Installation#container-image)
- [Deployment](Deployment)
