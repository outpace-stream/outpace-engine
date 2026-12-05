# outpace-dash: web dashboard for Outpace engines

Date: 2026-12-05. Status: draft for maintainer approval. Supersedes the "web GUI" line of the
permanent non-goals in #212 (product decision 2026-10-09: "no UI").

## Intent

Outpace is managed today with curl, the CLI, Prometheus and the Android app. There is no place to
see, at a glance, which streams an engine is running, how each swarm is doing peer by peer, or to
act on them (kill, play, cast, broadcast) from a phone. `outpace-dash` is a modern, sleek,
phone-first web dashboard for one or more Outpace engines, in the spirit of qBittorrent's
torrent-list-plus-peer-detail view, but our own design (not a copy of the AceStream engine UI).

Typical deployment: the maintainer's home server, or the same laptop that runs the engine,
opened from a desktop browser or a phone on the LAN.

## Goals

1. **Monitor everything useful.** Every stream on an engine, whoever started it (dashboard, CLI,
   player, Dispatcharr, cast), with all useful stats, and per stream: peers, viewers, history
   charts, piece window, event log.
2. **Manage everything the native API offers.** Kill any stream, start/play/cast a stream, search,
   broadcasts, support sources, cast renderers, origin HLS, network and engine info. Uses only
   native routes; the Ace compat routes (`/ace/*`, `/server/api`, `/webui/api/service`) are not
   used.
3. **Play in the browser.** The engine's native HLS, played with hls.js (Safari: native HLS).
4. **Many engines.** Engines are listed in the dashboard's config file. An "All engines" view
   merges streams and totals across engines; a switcher scopes the whole UI to one engine.
5. **Sleek and responsive.** Phone-first; no horizontal page scroll at any width.

## Non-goals (this epic)

- Authentication or authorization of any kind. Anyone who can reach the dashboard can do
  everything on every engine it knows. Auth is a later epic (see "Leave room for auth").
- Editing engine configuration from the UI. Config stays in env/config files; the Engine page shows
  it read-only.
- Adding, editing or removing engines from the UI. Engines live only in the dashboard's config
  file (maintainer decision; revisit with the auth epic).
- Ace compat API usage or parity with the closed engine's web UI.
- Shipping the UI inside the `outpace` binary.
- Proxying external players. VLC, Kodi, Dispatcharr and DLNA renderers keep using the engine
  directly; only the dashboard's own browser traffic goes through the dashboard.

## Anti-goals (failure even if it works)

- Loosening any existing engine default. `OUTPACE_BIND` stays loopback by default, the host guard
  (`OUTPACE_ALLOWED_HOSTS` / `OUTPACE_HOST_CHECK`) and the existing cross-site refusal are
  unchanged. The engine gains no CORS and no new exposure for the dashboard to work.
- The dashboard becoming an open proxy. It forwards only to engines in its config file, only to
  native engine route prefixes, and never follows redirects to other hosts.
- Buffering video in the dashboard. Proxied media is streamed through with bounded memory per
  connection.
- Hot-path regressions in the engine. Per-peer stats and the event feed must not add per-chunk
  allocations, locks on the receive path, or unbounded buffers. Follow CLAUDE.md "Performance &
  Efficiency": before/after numbers for any change touching peer session, swarm or serving code.
- Horizontal scrolling on a phone, or a desktop table squeezed onto a phone.
- Real content ids, infohashes or stream names anywhere in either repo (identifier hygiene
  applies to the new repo too, including fixtures, screenshots and demo data).

## Decisions (made with the maintainer)

### Repository and packaging

- New repo **`outpace-stream/outpace-dash`**, own container image
  `ghcr.io/outpace-stream/outpace-dash`. Not bundled into the engine. A compose example runs it
  next to the engine container, but it works against any engine its server can reach, like the
  Android app.
- The dashboard listens on its own dedicated port; who can reach it is the operator's choice
  (bind address / published port).

### The dashboard proxies to engines

The browser talks only to the dashboard's own origin. The dashboard container runs a small
server that serves the built SPA and forwards requests to engines:

- **Request flow.** The browser loads the app from `http://host:8080` and never contacts anything
  else. `GET /e/home/streams` (prefix shape left to the builder) is looked up by engine id and
  forwarded as `GET http://outpace:6878/streams`; method and body pass through, so Kill is
  `DELETE /e/home/streams/ace/<id>`. The proxy drops cookies, hop-by-hop headers and `Origin`,
  and adds `X-Forwarded-For`. Only configured engines, only native route prefixes (`/streams`, `/vod`, `/search`,
  `/support`, `/broadcast`, `/broadcasts`, `/cast`, `/origin-hls`, `/networks`, `/network-policy`,
  `/engine`, `/events`, `/healthz`, `/metrics`, and new native routes this epic adds).
- **Always proxied:** the API.
- **Event feed merged on the server (my call).** The dash server holds one SSE subscription to
  each engine's `/events` and re-emits everything on a single dashboard `/events` stream, tagged
  by engine id. Browsers allow about 6 connections per origin over HTTP/1.1, so one feed per
  engine plus video would exhaust them in the All-engines view. Engine subscriptions reconnect
  with backoff; an unreachable engine shows as such without affecting the others.
- **Proxied by default:** browser video (HLS manifests and segments). Streamed chunk by chunk,
  never buffered whole. With the dashboard on the engine's host this is a loopback copy of roughly
  0.5 to 1 MB/s per browser viewer. When the browser disconnects, the proxy drops the upstream
  connection so the engine sees the viewer leave.
- **Redirects.** The proxy never follows redirects. A `Location` pointing into the same engine
  (for example managed HLS's `/origin-hls/{token}/0.m3u8`) is rewritten into the engine's proxy
  prefix. A `Location` to any other host is not followed or passed to the browser: for a stream
  backed by an external HLS origin on an engine without `OUTPACE_MANAGED_HLS` (the default), the
  player shows "external HLS source" with Copy URL / Open in VLC / Cast and a hint to enable
  managed HLS (my call: keeps the no-open-proxy rule and does not leak viewer IPs to third
  parties).
- **Direct video, per engine, opt-in:** for an engine far from the dashboard host, a per-engine
  "direct video" setting makes the browser fetch HLS straight from the engine's public URL. This
  needs the engine to send CORS on its read-only media routes for the dashboard's origin, which is
  a later, optional engine issue (see engine item 9). Until it lands, the setting is absent.
- **Consequences:**
  - Engine URLs can be Docker service names (`http://outpace:6878`): the container resolves them,
    not the phone. The engine can stay on a private Docker network, unpublished.
  - No engine CORS or origin allowlist is needed for the default path.
  - **Cross-site protection moves to the dashboard.** The proxy drops the browser's `Origin`
    header before forwarding, so the engine's `cross_site()` check no longer sees it. The
    dashboard server must refuse state-changing requests (`POST`, `PUT`, `DELETE`) whose `Origin`
    is not its own (or is absent and the request looks browser-originated), and apply its own
    Host-header DNS-rebinding guard modelled on the engine's `host_guard.rs`.
  - **Viewer addresses.** Engine-side, proxied browser playback shows the dashboard container as
    the viewer. The dashboard labels its own proxied sessions in the Viewers tab. Having the engine
    trust `X-Forwarded-For` from configured proxies is out of scope (possible follow-up).
  - Proxied playback occupies an engine session like any other viewer.

### Engine list: config file only (maintainer decision)

Engines are defined only in the dashboard's config file. The UI lists them read-only with their
status. This is the safest option without auth: only whoever controls the host decides where the
proxy may connect, so a visitor cannot point the dashboard server at arbitrary URLs. No data
volume is needed.

```toml
# /config/dash.toml (path settable by env)
listen = "0.0.0.0:8080"

[[engine]]
id   = "home"                              # used in proxy paths, [a-z0-9-]
name = "Home server"
url  = "http://outpace:6878"               # what the dash server connects to (Docker names fine)
public_url = "http://192.168.1.10:6878"    # optional: for Copy URL / Open in VLC
```

- A single-engine env shortcut (proposed `OUTPACE_DASH_ENGINE=http://outpace:6878`) replaces the
  file for the common compose setup.
- The server watches the file and reloads on change, no restart. An invalid file keeps the last
  good config and is reported in the UI and logs.
- Format (TOML vs JSON), exact keys and env names are left to the builder.

### Stack

- **Frontend:** React + TypeScript + Vite, Tailwind CSS, shadcn/ui (on Radix or Base UI
  primitives), TanStack Query, shadcn charts (Recharts) by default, hls.js.
- **Dashboard server:** Rust (axum + a streaming HTTP client), matching the org's language. One
  small binary that serves the embedded SPA, reads the config file, proxies, and merges event
  feeds. Bounded connection counts and per-connection buffers; no full-body buffering on media or
  SSE.
- **Live updates:** the merged SSE feed above. For an engine that predates `/events`, the server
  polls its JSON endpoints and emits equivalent snapshots on the same feed.

### Browser playback and codecs (my call)

The engine's HLS copies the source codecs. Chrome and Firefox cannot play AC3/MPEG audio or (in
most cases) HEVC, and audio normalization needs FFmpeg, which the stock images do not ship and
which the maintainer has declined adding for the Android app. So this epic adds no FFmpeg and
changes no engine defaults: the player detects unsupported codecs (from stream metadata or
`MediaSource.isTypeSupported`) and offers Copy URL / Open in VLC / Cast instead of failing
silently. Copy URL and Open in VLC give the engine's own URL (from the engine record's optional
public URL), not the proxied one. If an engine has audio normalization enabled, its streams play.

### Security posture for this stage

No auth. The dashboard wiki/README states plainly: anyone who can reach the dashboard can kill
streams, start broadcasts, cast, and see viewer IPs on every configured engine. They cannot add
engines or change where the proxy connects.

**Leave room for auth.** The dashboard server is the single place auth will plug in later. Engine
entries accept an optional `token` (unused now) that the proxy would send as `Authorization` once
engines support it. File the auth epic as a follow-up; adding engines from the UI can be revisited
there.

## The UI

A clickable mockup was reviewed with the maintainer (desktop split view and phone views; phone KPI
tiles in a 2x2 grid, no sideways scroll). Key structure:

**Shell.** Sidebar (desktop) or bottom tab bar (phone: Streams, Play, Broadcast, More). Engine
switcher at the top: "All engines" (default) or one engine. Status dot per engine
(reachable/unreachable/version).

**Totals strip.** Download and upload rates with sparklines, peers (and peers served), sessions
vs admission limit, viewers, memory. Summed in the All-engines view.

**Streams view** (the monitor). Top: table of every stream with name/id, engine (All view),
state/phase, viewers, peers (connected and served), down, up, bitrate, buffer, behind-live,
output kinds, and row actions Play, Cast, Kill. Bottom: detail of the selected stream with tabs:

| Tab | Content | Data today? |
| --- | --- | --- |
| Overview | start phase and typed failure code, resolution path, bitrate, buffer, live position and lag, stalls, recovery, upstream reconnects, signature rejects, evicted gaps, audio normalization, outputs | yes, `/streams/{n}/{id}/status`, `/streams`, `/metrics` |
| Viewers | each viewer: address, output, since, bytes sent | yes, `client_list` in `/streams` |
| Peers | one row per peer: address:port, direction (in/out), discovery source (DHT, tracker, PEX, incoming, warm cache), flags (choked/interested both ways, seeder), client/version, has %, down/up rate, downloaded/uploaded, connected duration | **new** |
| Charts | ~10 min of down/up, peers, buffer, lag; history kept client-side from the event feed | feed is **new** |
| Pieces | live-window strip: have / requested / missing near the live edge | **new** |
| Log | recent per-stream events: peer joined/dropped, stall, recovery, reconnect, phase changes | **new** |

On phone, the stream list is cards; tapping opens a stream page with the player on top, Cast and
Copy URL buttons, and the tabs in a bottom sheet. Wide tables become stacked rows.

**Other sections**

| Section | Actions | Engine routes | Gap |
| --- | --- | --- | --- |
| Play / Search | paste id, `acestream://`, magnet or infohash; search by name; play in browser, cast, copy URL | `/search`, `/streams/{n}/{id}[.m3u8]`, `/vod/*` | start a stream with no viewer attached |
| Broadcasts | create, set/stop pull source, register in catalog, key name, delete; show RTMP/SRT ingest URLs | `/broadcast/{name}`, `/source`, `/register`, `/key-name` | list broadcasts |
| Support sources | list, start, stop | `/support`, `/support/{name}/start\|stop` | none |
| Cast | list renderers, play, stop, status | `/cast/targets/*` (when cast enabled) | none |
| Origin HLS | status, stop | `/origin-hls/status`, `DELETE` | none |
| Network & peers | network policy, NAT/port-mapping state, DHT health, listen ports | `/networks`, `/network-policy` | NAT/DHT state |
| Engine | version, build, uptime, memory, sessions/admission, enabled features, read-only config summary | `/healthz`, `/metrics` (Prometheus text) | JSON engine summary |

Sections for features an engine has turned off (cast, search, broadcasts, SRT) are hidden for that
engine, driven by the engine summary.

## Engine work (outpace-engine repo)

Each item updates the wiki in the same PR (CLAUDE.md "Wiki Maintenance").

1. **Scope change.** Amend #212's non-goals table, `docs/wiki/FAQ.md` and `docs/wiki/Home.md`
   ("no web UI"). Add a `Dashboard` wiki page (deployment with compose, exposure note) linked
   from `_Sidebar.md` and `Home.md`.
2. **Prefix-safe HLS URLs.** Manifests currently emit root-absolute segment paths (for example
   `/vod/{network}/{id}/seg/{i}.ts` in `crates/ace-engine/src/hls.rs`), which break under any
   path-prefixed reverse proxy, the dashboard included. Emit relative URLs (my call: preferred
   over trusting an `X-Forwarded-Prefix` header). Covers live (`crates/ace-engine/src/http/streams.rs`
   segment prefix used by `hls.rs`), VOD (`hls.rs`), and origin HLS (`origin_hls.rs`,
   `origin_hls/history.rs`), plus the managed-HLS redirect `Location`. Native ids contain `:`
   (`cid:…`, `ih:…`, `key:…~label`), so relative URLs must start with `./` or a browser parses
   them as a URL scheme. Players that already work must keep working.
3. **Engine summary** `GET /engine` (name proposed): version, build, uptime, enabled features,
   admission, memory, read-only config summary. No secrets (tokens, passphrases, file contents).
4. **Per-peer stats** per stream (in `/streams/{n}/{id}/status` or a sibling `.../peers`).
   Counters must be cheap: reuse existing per-session counters, sample at read time, no per-chunk
   work added. Benchmark with `receive_buffer_measurement` / `shared_serving_measurement`.
5. **Event feed** `GET /events` (SSE): periodic snapshots (engine totals, stream list, a
   subscribed stream's status/peers) plus discrete events (stream started/stopped, phase change,
   stall, recovery, peer joined/dropped). Bounded per-subscriber buffer; slow clients are dropped,
   never block the engine. Bounded number of subscribers.
6. **List broadcasts** `GET /broadcasts`.
7. **Start without a viewer** (e.g. `POST /streams/{n}/{id}`), with an idle timeout so a
   warmed-up stream with no viewers is not kept forever.
8. **NAT / port-mapping / DHT state** in the engine summary or `/networks`.
9. **(Optional, later) Media CORS for direct video**: a default-off engine setting allowing CORS
   on read-only media routes (`GET` of manifests and segments) for listed origins. Enables the
   per-engine "direct video" option. Never applies to state-changing routes.
10. **Piece window** data for the Pieces tab (bounded window near the live edge).
11. **Per-stream event log** (bounded ring buffer per stream) for the Log tab, served from the
    status route or the event feed.

Separate security issue, outside the epic (my call): `POST /support/{name}/start|stop` takes no
body and has no `Origin` check, so any web page a local browser opens can trigger it today. The
cross-site check (`cross_site()`) currently covers only `POST /broadcast/{name}/register` and
cast `play`/`stop`.

## Dashboard work (outpace-dash repo)

1. Bootstrap (precondition: the maintainer creates `outpace-stream/outpace-dash` and grants
   package-publish permission): Vite/React/TS/Tailwind/shadcn frontend, Rust server crate,
   lint/format/typecheck/test CI, container image, compose example with an engine,
   identifier-hygiene action.
2. Server: config file + env shortcut with hot reload, proxy with route-prefix allowlist,
   streaming without buffering, redirect handling, cross-site and Host guards, merged event feed
   (polling fallback for engines without `/events`).
3. Shell: layout, engine switcher with All engines, reachability, theme (dark by default, light
   supported).
4. Streams monitor: table, totals, Overview and Viewers tabs (existing data), Kill. Polling first.
5. Live updates over SSE (engine item 5), Charts tab.
6. Peers tab (engine item 4).
7. Play / Search and in-browser player (hls.js, codec detection), Copy URL / Open in VLC
   (engine item 2 for proxied HLS).
8. Cast.
9. Broadcasts (engine item 6).
10. Support sources, Origin HLS, Network, Engine pages.
11. Pieces and Log tabs (engine items 10 and 11).
12. Per-engine direct video (engine item 9), if still wanted.

## Order

Engine 1-3 and dashboard 1-4 first (in parallel), then engine 4-5 with dashboard 5-7, then the
rest. Pieces, Log and direct video last.

## Left to the builder

- Exact endpoint names and JSON shapes (keep them consistent with existing native routes and the
  `{"error":{"code":...}}` error shape).
- Snapshot interval and SSE message schema.
- Proxy URL layout, HTTP client crate, visual design details, chart library if Recharts falls
  short.
- Whether per-peer stats live in the status route or a separate route.
