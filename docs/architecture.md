# Architecture

How Outpace is put together: what each crate is for, how media moves through them, and who owns what at runtime. It describes the code on `main`.

For commands, the local gate and the dependency checker, see [development.md](development.md). For wire formats, see [the protocol notes](protocol/wire-protocol.md). Module-level `//!` comments hold the detail this page leaves out.

## The short version

Outpace is one process, `outpace serve`. It turns an identifier into a stream of MPEG-TS bytes and serves those bytes to any number of players.

1. An HTTP request names a network and an id, such as `ace` and `cid:<content-id>`.
2. That network's **provider** resolves the id, finds peers and returns a **source** of MPEG-TS chunks.
3. One shared **session** reads the source and fans the chunks out to every viewer of that stream.
4. The engine serves the chunks as continuous TS or packages them as HLS.

Most of the code follows from two rules:

- **Everything above the provider is network-independent.** AceStream and TVBus implement the same trait.
- **One stream is downloaded once,** however many players watch it.

## Crates

An arrow means "depends on". `logging` and the developer tools are left out.

```mermaid
graph TD
  engine --> acestream-provider
  engine --> tvbus
  engine --> streaming
  engine --> resolve
  engine --> lists
  engine --> media
  engine --> net
  engine -.-> acestream-swarm
  engine -.-> acestream-wire
  acestream-provider --> acestream-swarm
  acestream-provider --> acestream-wire
  acestream-provider --> net
  acestream-provider --> stream-core
  streaming --> stream-core
  engine --> stream-core
  tvbus --> stream-core
  acestream-swarm --> acestream-peer
  acestream-swarm --> acestream-tracker
  acestream-swarm --> acestream-wire
  acestream-swarm --> media
  acestream-swarm --> net
  acestream-swarm --> stream-core
  acestream-peer --> acestream-wire
```

The dotted arrows are the engine using AceStream directly rather than through the provider. Broadcasting, seeding, identity and configuration still need swarm and wire types.

### Shared crates

These know nothing about any network. CI rejects a shared crate that reaches `acestream-*` or `tvbus`, even through another package.

| Crate | Purpose | Does I/O |
| --- | --- | --- |
| `stream-core` | The contracts: `StreamProvider`, `TsSource`, `VodContent`, `SearchSource`, plus metadata, statistics and errors | No |
| `streaming` | `Session` (one source, many subscribers), admission permits and owned worker cleanup | Spawns tasks |
| `media` | MPEG-TS alignment, PCR timing, keyframe detection, HLS segmentation and playlist helpers | No |
| `net` | Guarded HTTP fetching, the outbound proxy, DNS, the User-Agent and port mapping | Yes |
| `resolve` | Names, records, verification, trust and the policy for asking several sources | Through its caller |
| `lists` | Parsing channel lists offline | No |
| `logging` | The `alog!` macro | stderr |

`net` owns the only process-wide copy of the active proxy, the User-Agent and the resolver. Import it directly, never through a network's crate.

### Network crates

| Crate | Purpose | Does I/O |
| --- | --- | --- |
| `acestream-wire` | Codecs: messages, handshakes, identity, transport files, live pieces and their signatures, reassembly | No |
| `acestream-tracker` | UDP tracker client | Yes |
| `acestream-peer` | One peer connection over the wire codecs | Yes |
| `acestream-swarm` | Discovery, DHT, descriptor lookup, the live downloader, VOD download, the piece store and seeding | Yes |
| `acestream-provider` | Adapts the swarm to `stream-core`: live and VOD opening, statistics and the catalog cache | Yes |
| `tvbus` | TVBus client. Opens no sockets itself: the engine supplies a `Transport`, so proxy and address rules stay in one place | Through its caller |

### Integration crates

- **`engine`** is the daemon: configuration, CLI, HTTP API, HLS, broadcasting, and the code that connects everything else.
- **`fuzz-invariants`** holds parser invariants shared by `cargo test` and the libFuzzer targets in `fuzz/`.

### Where new code goes

| You are adding | Put it in |
| --- | --- |
| A message or file format | `acestream-wire`, or the network's own crate |
| Peer selection, scheduling or discovery | `acestream-swarm` |
| Something every network's playback needs | `stream-core` for a contract, `streaming` for behavior |
| Parsing or timing of MPEG-TS | `media` |
| An outbound connection rule | `net` |
| A route, setting or output format | `engine` |
| A new network | Its own crate, plus a provider registered in `engine` |
| A new place to search for streams | A `SearchSource`, registered in `engine` |

## Playing a live stream

```mermaid
flowchart LR
  peers[Peers] --> workers[Peer workers]
  workers --> actor[Pool actor]
  actor --> store[(Piece store)]
  actor --> source[AceSource]
  source --> buffer[Startup buffer]
  buffer --> session[Session]
  session --> ts[TS viewers]
  session --> hls[HLS packager]
  hls --> players[HLS viewers]
  store --> inbound[Inbound peers]
```

### 1. Start, or join

The HTTP layer asks `StreamManager` ([manager.rs](../crates/engine/src/manager.rs)) for a session keyed by `(network, id)`. If one is running, the request joins it. Otherwise a per-key lock makes sure simultaneous requests cause one start, while other streams start independently. The start takes an admission permit, which enforces the session limit and is held until the source has been destroyed.

The start runs in a task the manager owns, so a client that disconnects does not leave it half finished.

### 2. Resolve the identifier

`AceProvider` ([ace_provider.rs](../crates/engine/src/ace_provider.rs)) turns the id into a `StreamInfo`: infohash, piece geometry, trackers and the source's public key.

| Id given to the provider | Where the descriptor comes from |
| --- | --- |
| `local:…` | Descriptors the operator installed |
| `cid:…` | The catalog cache, this daemon's own broadcasts, then the signed catalog alongside any configured resolvers and bundles |
| A transport-file URL | That URL, unless private peer mode is on |
| `key:…` | A signed pointer, through the configured resolvers or the DHT |
| A bare 40-hex infohash | A descriptor already verified for that infohash, then the catalog alongside any configured resolvers |

These are the provider's ids, not the HTTP syntax. On native `/streams/ace/` routes a bare 40-hex id is a **content id**, and an infohash needs the `ih:` prefix. The HTTP layer translates both before calling the manager: the first becomes `cid:…`, and the second loses its prefix.

An infohash on its own says nothing about piece sizes or signing keys. Without a verified descriptor the start fails; Outpace never guesses. The answering source travels with the stream as its provenance.

A descriptor can also name an ordinary HLS URL. That is not a swarm, so the provider returns `DirectHls` and the HTTP layer hands the player that URL or uses the optional relay.

### 3. Find peers and download

`LiveOpen` ([live.rs](../crates/acestream-provider/src/live.rs)) gathers first candidates from configured peers, recently useful peers, trackers and the DHT. It then starts `follow_live`, the only production entry point for live download.

- **Each connected peer has a worker task.** It owns the socket and exchanges messages with the pool over bounded channels.
- **One pool actor makes every decision.** It schedules requests, reassembles pieces, replaces lagging peers and orders the output ([pool/actor.rs](../crates/acestream-swarm/src/live_session/pool/actor.rs)). Its jobs are split into child modules, but they all run in one event loop.
- **The scheduler is pure code** with no I/O ([scheduler.rs](../crates/acestream-swarm/src/scheduler.rs)), so it is tested without a network.

If a descriptor carries a source key, each completed piece must pass its signature check before it is used. If one fails, the piece is normally fetched again from a single peer, so a second failure identifies who sent bad data. At most 64 pieces are tracked this way; past that, a failed piece is retried from the whole pool and nobody is blamed.

A completed piece goes to the piece store before it is sent to the viewer. Storing it is not a condition for playback: if the write fails, the stream continues.

### 4. Buffer once

Providers return unbuffered media. Optional TS audio conversion runs before the shared
ring. The session holds back delivery until the startup target, byte threshold, deadline,
exhausted history or end of stream releases it. Writing to the ring alone does not mean
the session is playing.

### 5. Fan out

[`Session`](../crates/streaming/src/session.rs) runs one source pump. Readers advance
independent cursors through shared media. Retention aims for the startup target plus
five seconds of headroom, subject to payload and entry limits. A slow reader cannot
hold up the pump. If eviction overtakes its cursor, the reader gets a discontinuity
and resumes at a usable position. Converter recovery discards all unread media from the old generation, even if a viewer still has a full startup cushion. Readers wait for fresh media to avoid mixing generations.

Cold starts and new native HLS packagers use up to seven eighths of the byte budget
(rounded down to a whole TS packet, minimum one) and three quarters of the entry
limit. Initial native HLS replay looks back up to the target plus four seconds. After
lag, the packager rebases on its next read using half the byte and entry budgets
and at most the target duration. HLS converters use this smaller budget on their
first read too, since the child process may take time to drain its pipe. This leaves space for arrivals during recovery.

The reserve absorbs a bounded burst. A reader cannot pin startup data beyond the
hard limits. In the [paced-reader test](../crates/streaming/tests/pump.rs), an 8 MiB
ring receives ten nearly 1 MB chunks before the second read. The reader consumes
chunk one, gets one lag notification and resumes at chunk five, leaving room for
incoming media. The next ten reads keep pace. This uses simulated time and synthetic
chunks. A decoder may need to skip further to reach a keyframe.

The startup collector transfers its queue to the ring on release. Standalone
`outpace play` uses the collector in pull mode. With converted audio, exhausting
provider history only means the converter received its input. The collector ignores
that signal and uses the other release conditions. A session held only for support
trims to the newest chunk on publication. Idle grace keeps history for reconnects.

Direct TS selection aims to leave a quarter of the byte budget free for incoming
media while a reader catches up. A direct TS join needs program tables and a usable random access point. HLS can use
older retained history to build its first playlist. The replay boundary is fixed at
subscription or startup release, whichever comes later. Incoming media cannot move
that boundary. A replay timeout leaves the normal segment readiness check in force.

#### Accounting for live memory

Budget separately for provider storage, shared session media, and each HLS packager.
A viewer cursor is cheap, but a response can keep an allocation alive after eviction.
A slice of a reference-counted buffer can retain its entire backing allocation. Counting
payload bytes alone therefore cannot establish a process memory bound. For HLS include
the segment under construction, completed segments and responses still in flight.

For a sizing estimate, multiply the observed transport bitrate in bits per second by
the retained seconds and divide by eight. Use actual segment durations for HLS. Count
distinct sessions and packagers, including language variants, separately. Compare the
estimate with peak and steady resident memory using [memsoak](../tools/memsoak/README.md).
Measure a single reader, several readers of one session, a paused reader and independent
sessions. Record the device, allocator, storage mode, output and byte limits alongside
the results. Test reconnects while the session remains alive separately from session churn.

### 6. Serve it

- **TS:** each response holds a subscription, which counts as a viewer.
- **HLS:** one `HlsPackager` per session cuts segments, preferably at keyframes, and keeps a sliding window ([hls.rs](../crates/engine/src/hls.rs)). It uses a receiver that does not count as a viewer. Another audio language adds a packager on the same session, not another download.
- **FFmpeg** is used only for audio conversion. It is a supervised child process with bounded input and output.

A session with no viewers or other holds is closed after a 30-second grace period. The cleanup sweep runs at the same interval, so closing can take longer.

## Playing a file (VOD)

VOD does not use sessions. A file has a known length and players seek, so the provider returns a `VodContent` handle that opens verified byte ranges.

The manager caches the handle ([vod_cache.rs](../crates/engine/src/manager/vod_cache.rs)). Each range request reads pieces from the store when it can and downloads the rest, checking every piece against its SHA-1. Queues and batches are limited by bytes as well as by count. The HTTP layer maps `Range` headers and HLS segments onto those ranges.

## Seeding

`SeedRegistry` ([listen.rs](../crates/acestream-swarm/src/listen.rs)) maps each infohash to its piece store. Downloads and broadcasts hold a lease on their entry, and the entry goes away when the last lease drops. A periodic reaper is the backstop for idle entries.

Inbound peers reach one listener, which checks the requested infohash against the registry and serves from the same store playback fills. Stores are bounded by bytes, optionally by age, and keep data in memory or on disk.

Peers the pool dialed can also request pieces over that connection. Settings exist to accept an inbound peer as a download source too.

## Broadcasting

Broadcasting runs the path in reverse:

```mermaid
flowchart LR
  input[HTTP, RTMP, SRT or a pulled URL] --> align[Align MPEG-TS]
  align --> sign[Cut and sign pieces]
  sign --> store[(Piece store)]
  store --> peers[Inbound peers]
  store --> local[Local playback]
```

`BroadcastRegistry` ([broadcast.rs](../crates/engine/src/broadcast.rs)) is the entry point. A broadcast accepts one producer at a time. RTMP is converted to MPEG-TS first; HTTP and SRT already carry it. All of them then use the same signing path. SRT needs a build with the `srt` feature.

Signing keys and piece numbers are saved, so a restarted broadcast keeps its identity and does not reuse a piece number. Playing your own broadcast reads the local store instead of joining the swarm.

## TVBus

`TvbusProvider` ([tvbus_provider.rs](../crates/engine/src/tvbus_provider.rs)) is off by default. It implements the same trait as AceStream, so everything from session buffering onward is shared. Use it as the example when adding a network.

## Resolver relay

With `OUTPACE_RESOLVER_BIND` set, the daemon also answers name lookups for other clients on a separate listener. The HTTP surface, the caching rules and the sources are separate modules under [relay/](../crates/engine/src/relay). The protocol is in [open-resolver-v1.md](protocol/open-resolver-v1.md).

## Startup, configuration and shutdown

**Startup** ([runtime.rs](../crates/engine/src/runtime.rs)) validates the whole configuration before it changes anything on disk. `build_runtime` then loads the identity, installs process-wide network policy, registers providers and restores broadcasts. Serving starts after that.

**Configuration** comes from layers, lowest to highest: built-in defaults, an image defaults file, the config file, `OUTPACE_*` variables, `--set`, then changes made through the API. Each property is declared once in [props.rs](../crates/engine/src/props.rs), including whether a change applies live, on reload or after a restart.

Sessions copy their settings when they are created. A change that applies to new sessions never alters a running one, and no per-chunk code reads configuration.

**Shutdown** stops new work first, then support sources, sessions and broadcasts. Sessions close before HTTP finishes draining, because a live response never ends by itself.

## Ownership rules

These are easy to break by accident:

- **Every task has an owner that joins it.** Dropping a `WorkerControl` cancels the task and passes its join to a cleanup coordinator ([worker.rs](../crates/streaming/src/worker.rs)). `TsSource::shutdown` must finish before the source is destroyed.
- **Do not hold lifecycle locks across slow work.** Opening a provider or joining a worker happens outside them. The lock order is at the top of [manager.rs](../crates/engine/src/manager.rs).
- **Stop wins over a late start.** Starts carry a generation number. A start that finishes after a stop disposes of its source instead of publishing it.
- **Keep queues bounded.** New channels, caches and buffers need a deliberate limit. The cleanup coordinator's queue is a deliberate exception, so that a cleanup is never dropped.
- **Errors go up, logs stay at the top.** The codec, media and resolution crates return errors and never log.

## Adding a network

1. Create a crate named after the network. Keep parsing separate from I/O.
2. Implement `StreamProvider`. Only `network` and `open` are required; [minimal.rs](../crates/stream-core/tests/minimal.rs) is the smallest working example.
3. Return a `TsSource` that reports discontinuities and finishes its work in `shutdown`.
4. Route all outbound connections through `net`, so the proxy and address rules apply.
5. Register the provider in [runtime/providers.rs](../crates/engine/src/runtime/providers.rs) and return unbuffered live sources to the session.
6. Add the crate to `role()` in [check_dependencies.py](../tools/ci/check_dependencies.py).

## Adding a search source

A search source finds streams by name. It is separate from a network: one source may return streams of several networks, and each result carries its own `(network, id)` pair.

1. Implement `SearchSource` from [stream-core](../crates/stream-core/src/search.rs). Keep the cache, rate limit and deadline inside the source, so that it cannot hold back the others.
2. Add its off-by-default property, and its entry in `SETTINGS` in [search.rs](../crates/engine/src/search.rs), which also decides whether it may run in private peer mode.
3. Register it in `Search::new` in [http/search.rs](../crates/engine/src/http/search.rs).

`SearchSources` asks the selected sources together, checks what they return, and merges the pages. [acestream_search/source.rs](../crates/engine/src/acestream_search/source.rs) is the example to follow.
