# Releases and Versions

## How versions work

- Outpace uses `MAJOR.MINOR.PATCH` version numbers. Read the release notes before upgrading;
  the supported compatibility subset and optional features are documented explicitly.
- A release is a git tag `vX.Y.Z`. Publishing one builds the binaries, the `SHA256SUMS` file and
  the container images, and creates a GitHub Release.
- The version a binary reports is the version in the source it was built from. The tag must
  match it.
- **1.0.0 is the first stable release.** The 0.x tags (up to v0.9.0) were development builds.
  They are still listed on the releases page for history, but they aren't supported and the
  wiki doesn't describe them: run 1.0.0 or later. Version notes in the wiki only name releases
  newer than 1.0.0.

The latest published release is **v1.9.0**. See the
[GitHub Release](https://github.com/outpace-stream/outpace-engine/releases/tag/v1.9.0) for downloads,
the [1.9.0 notes](https://github.com/outpace-stream/outpace-engine/blob/main/docs/releases/1.9.0.md)
for recent changes, and the
[1.0.0 notes](https://github.com/outpace-stream/outpace-engine/blob/main/docs/releases/1.0.0.md)
for scope, upgrades and validation limits.

## Where to find release notes

- **GitHub Releases:** <https://github.com/outpace-stream/outpace-engine/releases>. Each release lists
  its downloads and generated change notes.
- **Curated notes:** for releases that have them, in
  [`docs/releases/`](https://github.com/outpace-stream/outpace-engine/tree/main/docs/releases)
  (including `1.0.0.md`, `1.0.1.md`, `1.0.2.md`, `1.0.3.md`, `1.1.0.md`, `1.2.0.md`, `1.2.1.md`,
  `1.3.0.md`, `1.4.0.md`, `1.5.0.md`, `1.5.1.md`, `1.6.0.md`, `1.7.0.md`, `1.8.0.md` and `1.9.0.md`).
- **Milestones:** <https://github.com/outpace-stream/outpace-engine/milestones> track what each
  version covers.

## Which version am I running?

```bash
outpace --version
docker run --rm ghcr.io/outpace-stream/outpace-engine:1.9.0 --version
curl "http://127.0.0.1:6878/server/api?method=get_version"   # v1.2.1 and earlier need OUTPACE_ACE_COMPAT=1 on the daemon
```

`get_version` returns `version`, a numeric `code` (`MAJOR*10000 + MINOR*100 + PATCH`) and the
`platform`. It identifies Outpace, not an AceStream engine build.

**`edge` builds report the workspace version at their source commit.** During release
preparation this can be the upcoming version before that release is published. To find out exactly which commit an `edge` image contains:

```bash
docker image inspect ghcr.io/outpace-stream/outpace-engine:edge \
  --format '{{ index .Config.Labels "org.opencontainers.image.revision" }}'
```

Every `edge` build is also tagged `sha-<full commit hash>`. Pin that tag if you need a specific
build.

## Image tags

| Tag | Moves? | Architectures | Use for |
| --- | --- | --- | --- |
| `X.Y.Z` (e.g. `1.9.0`) | No | amd64, arm64, arm/v7 | Production. Pin this. |
| `latest` | With each release | amd64, arm64, arm/v7 | Trying the newest release. |
| `X.Y.Z-minimal`, `minimal` | Like `X.Y.Z` and `latest` | amd64, arm64, arm/v7 | Smaller `scratch` image. |
| `edge` | With every merge to `main` | amd64 | Testing unreleased features. |
| `sha-<commit>` | No | amd64 | Pinning one specific `main` build. |

## v1.9.0 changes

A minor release with one new setting, off by default, and smaller startup buffers. See the
[1.9.0 notes](https://github.com/outpace-stream/outpace-engine/blob/main/docs/releases/1.9.0.md):

- Playback starts with [20 seconds of media](Configuration#playback-and-startup-buffering) instead of
  30, after waiting at most 5 seconds instead of 15, and HLS with three segments instead of six
  (#951).
- [TVBus](TVBus) is no longer experimental. It stays off until you set `OUTPACE_ENABLE_TVBUS=1`.
- TVBus channels have a [peer list, piece window, live position](TVBus#what-the-status-shows) and
  recovery counters, like Ace Stream (#947). A peer's `window` can now be `null`.
- A TVBus channel whose peers keep less media than the startup buffer asks for starts once all of it
  has arrived (#949).
- [Channel lists](Channel-Lists): import M3U, W3U, CSV or text lists, and serve them as one M3U
  playlist, with `OUTPACE_ENABLE_LISTS=1` (#925).
- [`base_url`](Channel-Lists#links-for-another-address) chooses the address at the start of generated
  playlist, compatibility and casting links, and `GET /engine` lists the addresses the API listens on
  in `http_addresses` (#953).
- [Search sources](Stream-Search#search-sources): `GET /search/streams` searches several sources at
  once and `GET /search/sources` lists them. AceStream is the only one so far, and `GET /search` is
  unchanged (#956).
- When several peers that were just delivering drop together, Ace Stream playback
  [reconnects to them first](Troubleshooting) (#927).

## v1.8.0 changes

A minor release with one new setting, off by default, and no changed defaults. See the
[1.8.0 notes](https://github.com/outpace-stream/outpace-engine/blob/main/docs/releases/1.8.0.md):

- Experimental support for public [TVBus](TVBus) channels, turned on with `OUTPACE_ENABLE_TVBUS=1`
  (#912, #913, #919, #920).
- H.264 channels whose encoder never sends an IDR frame start much sooner, and play over HLS (#910).
- `recovery.skipped_behind_live` counts the jumps forward made after falling too far
  [behind the live edge](Troubleshooting) (#907).
- A forward jump in a stream's clock no longer counts as media in the
  [startup buffer](Configuration#playback-and-startup-buffering) (#905, #913).
- The workspace crates were renamed, which only matters if you build from source: the engine package
  is now `engine` (#918).

## v1.7.0 changes

A minor release with no new settings and no changed defaults. See the
[1.7.0 notes](https://github.com/outpace-stream/outpace-engine/blob/main/docs/releases/1.7.0.md):

- Stream status and the event feed show how much media the server holds at each stage, in
  [`cushion`](Playing-Streams#watching-a-streams-status) (#820), and each
  [peer](Playing-Streams#connected-peers) has `delivery_ms` and `unanswered_timeouts` (#897).
- An [idle stream](Deployment#idle-streams) usually ends 30 to 60 seconds after its last viewer,
  HLS client or [lease](Playing-Streams#leases) is gone, instead of 0 to 30 (#885).
- With [automatic port mapping](NAT-and-Port-Mapping), Outpace announces the external port the
  router assigned, and on Linux it finds gateways that don't end in `.1` (#881, #883).
- Live retries ask only for the missing part of a piece, and peers that keep failing are dialled
  less often (#893, #895).
- VOD requests more data ahead and asks another peer when the next piece stalls (#891).
- UDP tracker requests survive a lost packet, and tracker and DNS answers are reused for a short
  time (#887, #889).
- [Traffic totals](Support-Sources-and-Operations#traffic-totals) count each upload once (#878).

## v1.6.0 changes

A minor release. Read the [upgrade and rollback notes](https://github.com/outpace-stream/outpace-engine/blob/main/docs/releases/1.6.0.md#upgrade-and-rollback)
first if the HTTP API is reachable beyond loopback, or if you run Outpace from your own service
script:

- **Anyone who can reach the HTTP API can change settings**, and save them for the next start. The
  API has no authentication, so keep it on loopback or behind an authenticating proxy. See
  [Security notes](Configuration#security-notes) (#774, #775).
- Every setting is a [property](Properties) that can also come from a TOML config file or
  `--set`; `outpace config` shows and checks them. Many can be changed while the engine runs, and
  listeners and declared sources apply with a [reload](Properties#reloading) (#758, #817, #818,
  #819, #829, #839). An `outpace.toml` that can't be read or is invalid stops startup.
- New read-only routes: [`GET /engine`](Support-Sources-and-Operations#engine-summary), the
  [event feed](Event-Feed), a stream's [peers](Playing-Streams#connected-peers), pieces and log,
  and the [broadcast list](Broadcasting#listing-broadcasts) with its peers and traffic (#711, #713,
  #715, #719, #720, #724, #743, #748).
- Live playback is steadier on slow and high-latency links: a piece that is still arriving isn't
  requested again, peers that never deliver or stop answering are replaced, and backup requests
  adapt to each peer (#822, #837, #847, #850, #852, #869).
- [Scenes a broadcaster sends twice](Troubleshooting#the-same-scene-plays-twice) are left out.
  On by default; `OUTPACE_SKIP_REPEATS=0` turns it off (#827, #854).
- Native HLS plays AAC-only streams, raw MPEG-TS starts on MPEG-2 and audio-only streams, and
  [audio conversion](HLS-Output#what-conversion-does) handles E-AC-3 and LATM-AAC (#801, #807, #809).
- The daemon plays [its own broadcasts](Broadcasting#watching-a-broadcast) from its store, and RTMP
  broadcasts can be joined over HLS at any time (#740, #804).
- VOD serves several readers of one file at once, with memory limited by bytes (#805, #865).
- `POST /streams/ace/<id>` [starts a stream without a viewer](Playing-Streams#starting-a-stream-without-a-viewer)
  (#716), and `OUTPACE_MEDIA_CORS_ORIGINS` lets listed web origins
  [read media](Configuration#media-cors-for-direct-video) (#723).
- Private and reserved addresses handed out by public peers, trackers and DHT nodes are ignored. A
  private tracker on a `100.64.x.x` address now needs `OUTPACE_TRACKER_ALLOW_NON_GLOBAL=1`
  (#849, #872).

## v1.5.1 fixes

A patch release with no new features or default changes:

- A stream opened through `/ace/manifest.m3u8` now stops when its player stops. Its lease ends
  after 60 seconds with no playlist, segment, `stat_url` or timeshift request, instead of holding
  the stream for six hours (#686, #687). A player paused for longer than that has to request
  `/ace/manifest.m3u8` again. See [Leases](Playing-Streams#leases).

## v1.5.0 changes

A minor release. Read the [upgrade and rollback notes](https://github.com/outpace-stream/outpace-engine/blob/main/docs/releases/1.5.0.md#upgrade-and-rollback)
first if anything reaches the HTTP API by a DNS name, or if you upload on a metered link:

- **The HTTP API refuses unknown public host names** to block DNS rebinding. IP addresses,
  `localhost`, single-label and `.local`/`.lan` names keep working; add other names to
  `OUTPACE_ALLOWED_HOSTS`. See [Allowed host names](Configuration#allowed-host-names) (#593).
- A non-UTF-8 value in an `OUTPACE_*` variable stops startup instead of being ignored; path
  variables accept any bytes (#682).
- Live playback replaces peers that lag behind the live edge, probing fresher ones first, and
  looks for new peers when its only one stalls (#605, #609, #631, #634). With seeding on, live
  peers are told about each stored piece and can download from you (#591). Opt-in
  `OUTPACE_ADOPT_INBOUND` lets an inbound peer become a download source; see
  [Inbound peers as download sources](Seeding-and-Peers#inbound-peers-as-download-sources) (#594).
- HLS-origin catalog entries hand off by infohash and magnet too, and local-engine aliases are
  followed (#580, #590). Opt-in `OUTPACE_HLS_AS_TS` serves them from `/ace/getstream` as
  MPEG-TS; see [HLS-as-TS output](Managed-HLS-Origins#hls-as-ts-output) (#595, #603).
- [Catalog hosts](Configuration#catalog-hosts) are configurable with `OUTPACE_CATALOG_HOSTS`,
  lookups are staggered, and a catalog outage is remembered for every saved id (#576, #619, #629).
- Opt-in [open resolvers](Resolvers), descriptor bundles (`outpace descriptors`) and relay mode
  (`OUTPACE_RESOLVER_BIND`) find descriptors when the catalog is blocked (#622, #624, #630, #632).
- Broadcasts can opt into [key names](Broadcasting#key-names) published in the DHT (#633, #668)
  and into [catalog registration](Broadcasting#registering-with-the-acestream-catalog) one at a
  time with `--register` (#583).
- Stream status adds `idle_ms`, `stalled`, the `ended` phase with a `reason`, `lag` and
  `resolution`; see [Watching a stream's status](Playing-Streams#watching-a-streams-status)
  (#588, #607, #622).
- Native VOD routes play one file of a multi-file torrent with `?index=N`; see
  [Multi-file VOD](Playing-Streams#multi-file-vod) (#581).
- Windows binaries no longer need the Visual C++ Redistributable (#587).

## v1.4.0 changes

A minor release. Read the [upgrade and rollback notes](https://github.com/outpace-stream/outpace-engine/blob/main/docs/releases/1.4.0.md#upgrade-and-rollback)
first if you use the disk cache or expose the HTTP API beyond loopback:

- [Last-known-good descriptors](Configuration#last-known-good-descriptors): a live content id
  that resolved before can start while the catalog is unreachable. On by default;
  `OUTPACE_DESCRIPTOR_FALLBACK_ENTRIES` sets how many are kept (#563). With
  `OUTPACE_CACHE_TYPE=disk`, startup is refused if `OUTPACE_CACHE_DIR` is
  `<data dir>/descriptors` or inside it.
- `/ace/getstream` and `/ace/manifest.m3u8` accept `preferred_audio_language=<code>`; see
  [Audio language](Playing-Streams#audio-language) (#555).
- Stream status adds `client_list` with viewer IP addresses, readable by anyone who can reach
  the HTTP API; see [Who is watching](Playing-Streams#who-is-watching) (#551).
- The first `stat_url` read of a `format=json` TS session starts the stream, so clients that wait
  for `dl`, such as [Horus](Kodi#horus), can start a stream that isn't running yet (#558).
- Peers that send pieces failing the source signature are identified and avoided (#564), one
  peer can no longer move the live position (#565), the startup buffer waits for delivered
  media (#549), and one DHT lookup sends at most 264 queries (#554).
- The best-effort Android archives use the size-optimised `dist` profile. Names and layout are
  unchanged (#547).
- Known limit: an [HLS-origin](Managed-HLS-Origins#default-direct-handoff) entry in the AceStream
  catalog plays only through its content ID, not its infohash or a magnet (#569). A compat
  `url=` selector that points directly at an HLS-origin transport descriptor can still be
  handed off. 1.5.0 lifts this limit; see
  [Managed HLS Origins](Managed-HLS-Origins#default-direct-handoff).

## v1.3.0 changes

A minor release with one default change; see the
[1.3.0 notes](https://github.com/outpace-stream/outpace-engine/blob/main/docs/releases/1.3.0.md):

- **The [AceStream-compatible API](Playing-Streams#acestream-compatible-api) is on by default.**
  Set `OUTPACE_ACE_COMPAT=0` to turn it off. Through v1.2.1 it was off unless you set
  `OUTPACE_ACE_COMPAT=1`. [Stream-name search](Stream-Search) remains opt-in (#535).
- Opt-in [catalog registration](Broadcasting#registering-with-the-acestream-catalog) of
  broadcasts (`OUTPACE_BROADCAST_CATALOG_REGISTER`, #511), and the Bouncecast test-signal
  generator in the repository (#512).
- The best-effort `x86_64-linux-android` archive is built with each release (#506).
- DHT lookups recover after a bootstrap that dead-ends (#520, #527), and live startup prefetches
  while it corroborates the live position (#528).
- Panics and fatal exits are logged, and catalog outages are reported as `network` (#530).

## v1.2.1 fixes

A patch release with no new features or default changes:

- [Casting](Casting): a `play` that fails after the TV may already have acted on it is followed
  by one `Stop`, and the stream the TV has open ends when its cast is stopped, fails or is
  replaced, so a failed cast no longer leaves the TV playing (#497, #498). A failed `play` can
  take up to 5 seconds longer to answer.
- A best-effort `x86_64-linux-android` archive was attached after publication, for x86_64
  emulator images, ChromeOS and Intel or AMD Android TV boxes (#505). See
  [Installation](Installation#android-with-termux-best-effort) and [Android App](Android-App).

## v1.2.0 changes

A minor release with two opt-in features and no default changes:

- [Casting](Casting): with `OUTPACE_ENABLE_CAST=1`, the engine finds DLNA/UPnP renderers on
  the LAN and tells one to play a live stream (`/cast/*` routes) (#488).
- An optional SOCKS5 [outbound proxy](Outbound-Proxy) for peer, tracker and catalog
  connections (`OUTPACE_PROXY`, `OUTPACE_PROXY_MODE`) (#492). Stream status reports the active
  path as `network_path`, and `/network-policy` gains a `proxy` object.
- Stream status reports a start `phase` and, on failure, an `error` code. Native start routes
  and `/vod/...` errors return a JSON `{"error":{"code","message"}}` body instead of plain text or
  no body; status codes are unchanged (#487, #493). See
  [Playing Streams](Playing-Streams).
- A disk-cached VOD download that would not fit is refused with `507` and code `no_space`;
  `OUTPACE_VOD_DISK_RESERVE_BYTES` sets the space to leave free (#489).
- DHT lookups send the next query as soon as a reply frees a slot, instead of waiting out fixed
  1.5-second rounds (#490).

## v1.1.0 changes

A minor release with one opt-in feature and no default changes:

- Opt-in [engine camouflage](Engine-Camouflage) (`OUTPACE_ACESTREAM_IDENTITY`, default off)
  presents one official Linux engine profile to peers, search, the catalog, UPnP and broadcast
  descriptors (#476).
- With it off, DHT messages carry the engine's version tag, use one node id per process and send
  no `implied_port`; handshakes advertise the real listen port and host uptime.

## v1.0.3 fixes

A patch release with no new features or default changes:

- Live streams whose peers hold less history than `OUTPACE_PREBUFFER_MS` now start as soon as
  everything up to the live edge has arrived, instead of waiting for the 15-second startup
  deadline. The `[prebuffer]` log line reports `reason=BacklogExhausted` (#474).

## v1.0.2 fixes

A patch release with no new features or default changes, and the first one built and published
from the organization:

- The warm peer cache now opens when the data directory sits under an execute-only parent, as on
  Android and Termux. Before, every start there was cold (#456).
- With `OUTPACE_METRICS=1`, at most two `/metrics` scrapes collect at once, each within two
  seconds. A scrape over either limit gets `503` with `Retry-After: 1` (#466).
- A best-effort `armv7-linux-androideabi` archive is published for 32-bit Android (#459).
- Archives, packages and images are attested by `outpace-stream/outpace-engine` and verify with
  `--repo outpace-stream/outpace-engine`. The best-effort Android archives are not attested; check
  them against their `.sha256` file.

## v1.0.1 fixes

A patch release with no new features or default changes. It fixes live audio normalization:

- Normalization no longer ends live streams when a generation starts mid-GOP on a high-bitrate
  source, when a source chunk is larger than 1 MiB, or when the upstream reconnects every few
  seconds (#447). Failures and recoveries are logged under `[audio]`.
- AC3 signalled as ATSC stream type `0x81`, which FFmpeg writes by default, is now converted
  instead of refused with `422` (#448). With normalization off, HLS now drops `0x81`/`0x87`
  tracks when the stream has AAC, as it already did for DVB-signalled AC3.

## v1.0.0: first stable release

1.0.0 is the baseline the rest of this wiki describes. Compared with the 0.x development builds
it adds:

**New features**

- [Timeshift](Timeshift): per-viewer rewind of live HLS (`OUTPACE_HISTORY_*`).
- [Managed HLS origins](Managed-HLS-Origins): HLS-origin descriptors, the opt-in relay
  (`OUTPACE_MANAGED_HLS`), gzip playlists, connection reuse, `X-Outpace-Upstream-Status`, and
  origin replay.
- [SRT ingest](Broadcasting#srt-ingest), in builds with the `srt` feature
  (`OUTPACE_SRT_*`).
- [Shared live audio normalisation](HLS-Output#audio-normalisation) for TS and HLS
  (`OUTPACE_LIVE_AUDIO_NORMALIZE`).
- [Private peer mode](Private-Peer-Mode) and local descriptors (`OUTPACE_PRIVATE_PEERS`,
  `OUTPACE_PRIVATE_DESCRIPTORS`, `/network-policy`).
- [Support sources](Support-Sources-and-Operations#support-sources) (`OUTPACE_SUPPORT_SOURCES`,
  `/support`).
- A Windows service (`outpace service install`) and a macOS LaunchAgent; see
  [Deployment](Deployment#windows-service).
- A best-effort Android (`aarch64-linux-android`) binary for Termux; see
  [Installation](Installation#android-with-termux-best-effort).
- An OpenWrt procd service and installer; see [Routers and Small Devices](Routers-and-Small-Devices#openwrt).
- `.deb` and `.rpm` packages with a systemd unit; see
  [Installation](Installation#debian-ubuntu-and-fedora-packages).
- A minimal `scratch` image (`X.Y.Z-minimal`) and the
  [`outpace healthcheck`](Command-Line#outpace-healthcheck) command.
- A FreeBSD x86_64 release binary; see
  [Installation](Installation#freebsd-and-other-bsds).
- Signed build provenance for release archives and images, checked with
  `gh attestation verify` (see [Installation](Installation#verify-where-a-release-came-from)).
- Release binaries for ARMv6 hard-float (`arm-unknown-linux-musleabihf`) and RISC-V 64
  (`riscv64gc-unknown-linux-musl`); see [Installation](Installation#release-binaries).
- [Stream-name search](Stream-Search), behind the separate default-off
  `OUTPACE_COMPAT_ACESTREAM_SERVICES` setting; client integration limits still apply.
- Opt-in [Prometheus metrics](Support-Sources-and-Operations#prometheus-metrics),
  enabled with `OUTPACE_METRICS=1`.

**Fixes you'll notice**

- An HLS stream whose source ends now returns its segments with `#EXT-X-ENDLIST` instead of
  `503` for ever.
- `get_media_files` reports `mime: video/mp2t` and a display filename for live streams, which the
  Android SDK needs.
- `OUTPACE_PREBUFFER_TIMEOUT_MS` is counted from the first media byte, and source gaps no longer
  restart it.
- Stopping the daemon no longer waits for connected viewers to disconnect.
- One stuck stream cleanup no longer stops later idle streams from being cleaned up.
- The compatibility API rejects duplicated query parameters and file or stream selections it
  can't honour, while still accepting the Android SDK's duplicated descriptor parameters.

**Validation**

Before 1.0.0, the reviewed 7,500-second matched comparison against the original engine completed
with more than 7,200 sampled active seconds per player, and the maintainer recorded [production-replacement acceptance in #210](https://github.com/outpace-stream/outpace-engine/issues/210#issuecomment-6827431678).
That acceptance is not a new passing soak of every later commit. Latency to live against the
reference remains unmeasured; the historical reconnect stall was closed as inconclusive,
not as causally fixed. See the 1.0.0 notes for the remaining limits.

## Development versions (0.x)

Tags v0.1.0 to v0.9.0 were development builds published while the engine was being built.
They lack most of the features above, have no build provenance, and get no fixes. If you still
run one, upgrade to the latest release; see [Upgrading](#upgrading). Their notes, such as the
[0.9.0 notes](https://github.com/outpace-stream/outpace-engine/blob/main/docs/releases/0.9.0.md),
stay in the repository for history.

## Deferred scope

Original-engine multi-file VOD parity (#79), optional broadcast discovery and metadata fields
(#269), and original-engine HLS transport origination/support parity (#272) are explicitly
deferred. Native VOD routes select one file of a multi-file torrent by raw metainfo index,
tested only against synthetic descriptors; the compatibility API stays single-file. Native VOD
HLS has approximate byte-based segmentation,
and PCR/keyframe seeking (#128) remains conditional on a demonstrated player failure.
Managed HLS relay support does not establish original-engine HLS origination parity.
These limitations do not disable supported live playback, native HLS or the documented
broadcast subset. See the linked release notes for issue references and evidence requirements.

## Updating the Homebrew formula and Scoop manifest

The [Homebrew tap](https://github.com/outpace-stream/homebrew-outpace) and
[Scoop bucket](https://github.com/outpace-stream/scoop-outpace) contain the catalogs, pinned to
published release checksums. `packaging/` stays in the engine repository because it builds
release packages and provides platform service/install files.

After publishing a release, clone both catalog repositories next to the engine checkout,
create a topic branch in each, generate the manifests, and open a PR in each catalog:

```bash
gh repo clone outpace-stream/homebrew-outpace ../homebrew-outpace
gh repo clone outpace-stream/scoop-outpace ../scoop-outpace
git -C ../homebrew-outpace switch -c chore/update-outpace
git -C ../scoop-outpace switch -c chore/update-outpace
gh release download vX.Y.Z --repo outpace-stream/outpace-engine --pattern SHA256SUMS --dir /tmp/sums
python3 tools/release/package_manifests.py vX.Y.Z /tmp/sums/SHA256SUMS \
  --homebrew-root ../homebrew-outpace --scoop-root ../scoop-outpace
```

The generator requires explicit destination directories; it does not create `Formula/` or
`bucket/` inside the engine. Each catalog runs its own real-platform install checks.

## Organization migration

The engine repository moved from `jamezrin/outpace-stream` to
`outpace-stream/outpace-engine`. GitHub redirects old repository links and Git remotes;
update local remotes with `git remote set-url origin git@github.com:outpace-stream/outpace-engine.git`.
The [Android app](Android-App) is developed independently in
[outpace-stream/outpace-android](https://github.com/outpace-stream/outpace-android), with its own
version numbers. Its APK releases belong there; engine binaries remain in engine releases.

Container publication now targets `ghcr.io/outpace-stream/outpace-engine`. Existing personal-
namespace images at `ghcr.io/jamezrin/outpace` remain available for rollback. The initial
organization image is v1.0.1, and v1.0.2 is the first release published only there; older image
tags remain in the previous namespace. The binary
name, configuration, data paths and release archive names have not changed. Before switching
a deployment, verify the desired tag exists in the new namespace. See
[Installation](Installation#verify-where-a-release-came-from) for historical attestation identity.

## Upgrading

See [Deployment](Deployment#upgrades-and-rollback). In short:

1. Back up the data directory.
2. Pin the new tag.
3. Recreate the container (or restart the service).
4. Check `/healthz` and the logs.

Take extra care with active broadcasts when you roll back.
