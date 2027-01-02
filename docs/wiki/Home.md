<!--
  This wiki is generated from docs/wiki/ in the main repository
  (https://github.com/outpace-stream/outpace-engine/tree/main/docs/wiki).
  Edit the files there through a pull request. Every merge to main that
  touches docs/wiki/ republishes the wiki (.github/workflows/wiki.yml) and the
  documentation site (.github/workflows/site.yml), so edits made in the
  GitHub wiki web UI are overwritten.
-->

# Outpace: the open-source P2P streaming engine

Outpace is a modern, open-source alternative to the Ace Stream engine, written from scratch in
Rust. It joins public, unencrypted Ace Stream (AceStream) peer-to-peer swarms, verifies the
live media, and serves it to your players over HTTP:

- as a continuous MPEG-TS stream;
- as HLS;
- through an optional Ace Stream-compatible HTTP API that existing apps and add-ons already
  understand.

It's a single self-contained, headless binary (or container image) for Linux, macOS,
Windows and FreeBSD, with an [Android app](Android-App) for phones and TV boxes. Performance
and efficiency are core goals: Outpace aims to start quickly, play smoothly and stay light on
CPU and memory, and the project treats performance regressions as bugs. It never downloads or
runs the proprietary Ace Stream engine. Ace Stream is the main network it supports, and it also
plays public [TVBus](TVBus) channels once you turn that on. Outpace is an independent project,
not affiliated with or endorsed by Ace Stream.

The web [Dashboard](Dashboard) plays streams in the browser and manages your engines:

![Outpace Dashboard on its Overview page, with traffic totals, the active stream and its details, while the project's test broadcast plays in a pop-out player](images/dashboard/overview.jpg)

New here? Start with the [FAQ](FAQ) or [Getting Started](Getting-Started).

## Lawful use and content responsibility

The Outpace project provides open-source software for fast, efficient peer-to-peer streaming.
Users and operators are responsible for the content they access, stream, broadcast, or share
using Outpace. Seeding is enabled by default, so playback can upload stream data to other
peers. Follow applicable law and obtain any permissions required for your use, including
any redistribution to peers.

The Outpace project does not encourage or condone piracy or copyright infringement. To the
extent permitted by applicable law, the maintainers disclaim responsibility for third-party
content streamed, broadcast, or shared using Outpace.

## What Outpace does

- **Plays public AceStream content.** Give it a content id, a transport-file URL, an infohash or
  a magnet link and it streams the result to VLC, mpv, ffmpeg, Jellyfin, Dispatcharr and similar
  tools.
- **Plays public [TVBus](TVBus) channels**, from v1.8.0. Off until you set `OUTPACE_ENABLE_TVBUS=1`.
- **Casts to TVs.** It can find DLNA/UPnP renderers on your network and tell one to play a
  live stream, with no app on the TV.
- **Serves HLS.** It packages live streams into HLS itself, with optional audio normalisation
  for players that only handle AAC.
- **Takes part in the swarm.** By default it uploads to other peers and accepts inbound peer
  connections, as the original engine does. You can turn this off for a download-only node.
- **[Channel lists and M3U export](Channel-Lists)**, from v1.9.0. Import your own lists and serve a combined playlist to IPTV clients.
- **Broadcasts.** You can publish your own MPEG-TS feed into a new signed swarm over HTTP, RTMP,
  an HTTP pull source or (in builds that include it) encrypted SRT.
- **Replaces the engine for most clients.** An optional compatibility layer serves the common
  `/ace/getstream`, `/ace/manifest.m3u8` and `/server/api` routes.

## What Outpace is not

- It does **not** play premium, encrypted or protected content. That is a permanent non-goal.
- It is **not** a full clone of the closed engine. There are no accounts, paid subscriptions, EPG or
  general channel catalogues. The compatibility API is a documented subset.
- The engine itself stays headless. The web [Dashboard](Dashboard), outpace-dash, is a separate
  container that talks to it.
- [Stream-name search](Stream-Search) is a separate, default-off external services adapter.
  It needs no operator API key and uses external HTTP services; it does
  not bundle a UI or catalog.
- It is not a recorder or DVR. The optional [Timeshift](Timeshift) buffer lives in memory and
  disappears on restart.

## Where to start

| If you want to... | Read |
| --- | --- |
| Get quick answers | [FAQ](FAQ) |
| Play a stream in five minutes | [Getting Started](Getting-Started) |
| Pick a binary, container or source build | [Installation](Installation) |
| Look up a setting | [Configuration](Configuration) (by topic) · [Environment Variables](Environment-Variables) (A–Z) |
| Use a config file, `--set` or `outpace config`, or read and change properties over HTTP | [Properties](Properties) |
| See every property, its default and whether a change applies at once | [Property Reference](Property-Reference) |
| Use `outpace play`, `broadcast` or other commands | [Command Line](Command-Line) |
| Point a player or app at Outpace | [Playing Streams](Playing-Streams) |
| Add Outpace channels to Jellyfin, Dispatcharr or Kodi | [Jellyfin](Jellyfin) · [Dispatcharr](Dispatcharr) · [Kodi](Kodi) |
| Send a live stream to a smart TV or other DLNA renderer | [Casting](Casting) |
| Tune HLS or fix audio for a player | [HLS Output](HLS-Output) |
| Rewind a live stream | [Timeshift](Timeshift) |
| Play descriptors that point at an HLS origin | [Managed HLS Origins](Managed-HLS-Origins) |
| Resolve content ids through your own resolver, or a bundle copied from another machine, when the catalog is blocked | [Resolvers](Resolvers) |
| Publish your own stream | [Broadcasting](Broadcasting) |
| Understand upload and inbound peers | [Seeding and Peers](Seeding-and-Peers) |
| Present the official engine's identity on the network | [Engine Camouflage](Engine-Camouflage) |
| Open your peer port through a router | [NAT and Port Mapping](NAT-and-Port-Mapping) |
| Restrict peers to an allowlist | [Private Peer Mode](Private-Peer-Mode) |
| Get peers on a network that blocks peer-to-peer | [Outbound Proxy](Outbound-Proxy) |
| Run it as a service, in Docker or behind a proxy | [Deployment](Deployment) |
| Run the engine inside an Android app or add-on | [Shared Library](Shared-Library) |
| Run it on a router, NAS or Raspberry Pi | [Routers and Small Devices](Routers-and-Small-Devices) |
| Replace an existing AceStream engine | [Migrating from AceStream Engine](Migrating-from-AceStream-Engine) |
| Keep sources warm and monitor the daemon | [Support Sources and Operations](Support-Sources-and-Operations) |
| Follow streams and peers live from your own tool | [Event Feed](Event-Feed) |
| Monitor and manage engines from a browser | [Dashboard](Dashboard) |
| Fix a problem or read the logs | [Troubleshooting](Troubleshooting) |
| Check what version has which feature | [Releases and Versions](Releases-and-Versions) |
| Run it on an Android phone, tablet or TV box | [Android App](Android-App) |
| Run the Android app on a television | [Android TV](Android-TV) |
| See where others run Outpace, or share your setup | [Success Stories](Success-Stories) |

## Release availability

This wiki describes the current stable release, **v1.9.0**. Outpace 1.0.0 was the first
stable release. Optional SRT ingest requires a feature build. See the
[Configuration](Configuration) reference for setting availability and
[Releases and Versions](Releases-and-Versions) for changes in each release.

## Placeholder ids

Examples in this wiki use the obviously fake content id
`0123456789abcdef0123456789abcdef01234567`. It does not play anything. Replace it with the id of
a current public stream you are allowed to watch. When you report a problem, please don't paste
real content ids, infohashes or stream names; see
[Troubleshooting](Troubleshooting#reporting-a-bug).

## License

Outpace is licensed under AGPL-3.0-or-later.

The [Android app](Android-App) has its own repository and release schedule.
