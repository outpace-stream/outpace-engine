# outpace-dash Epic Breakdown

> **For agentic workers:** this is an epic breakdown, not a task-level plan. Each issue below gets
> its own implementation plan (superpowers:writing-plans) when it is picked up, written against the
> spec and the issue's acceptance criteria.

**Goal:** a phone-first web dashboard (`outpace-dash`) that monitors and manages one or more
Outpace engines, plus the engine API it needs.

**Architecture:** a separate repo and container. A small Rust server serves the React SPA, reads
engines from its own config file, proxies the native engine API and browser video, and merges the
engines' event feeds into one SSE stream. The engine gains read APIs (summary, peers, events,
broadcasts list, NAT/DHT, pieces, log), a start-without-viewer route, and prefix-safe HLS URLs. No
engine defaults change.

**Tech Stack:** engine: Rust/axum (existing). Dashboard: React + TypeScript + Vite, Tailwind,
shadcn/ui, TanStack Query, shadcn charts (Recharts), hls.js; server: Rust/axum with a streaming
HTTP client.

**Spec:** `docs/superpowers/specs/2026-12-05-outpace-dash-design.md`

## Global Constraints

- No auth in this epic; no engine default loosened (`OUTPACE_BIND`, host guard, `cross_site()`).
- Dashboard proxies only to engines in its config file, only native route prefixes, never follows
  off-engine redirects, never buffers whole media or SSE bodies.
- Engine hot-path changes need same-machine release before/after numbers (CLAUDE.md).
- Every engine change a user can observe updates `docs/wiki/` in the same PR.
- No horizontal page scroll at any width; phone-first.
- Identifier hygiene in both repos; no em dashes in docs, issues or PR text.

## Review Focus

- Engine unreachable or restarting mid-session: dashboard marks it down, keeps the other engines
  live, reconnects without a page reload (D4, D5).
- Slow or stalled browser on proxied video or SSE: engine and proxy memory stay bounded, the
  engine sees the viewer leave on disconnect (D3, E5).
- Stream ids with `:` and `~` (`cid:`, `ih:`, `key:…~label`) through the proxy and in relative
  HLS URLs (E2, D3).
- Kill on a stream started outside the dashboard (CLI, player, cast) while it is being viewed
  (D6).
- Config file edited to an invalid state while running: last good config stays, error is shown
  (D2).

## Issues

Labels in the engine repo use its existing set. Dashboard issues get matching labels once the
repo has them. All are native sub-issues of the epic.

### Epic (outpace-engine)

`[Epic] outpace-dash web dashboard` (labels: `epic`, `enhancement`, `priority: medium`). Links
the spec, lists sub-issues in both repos, states the global constraints above.

### Engine (outpace-stream/outpace-engine)

| # | Title | Labels | Depends on | Acceptance |
| --- | --- | --- | --- | --- |
| E1 | Lift the web UI non-goal and document outpace-dash | `documentation`, `scope` | none | #212 table amended with the 2026-12-05 decision; FAQ.md and Home.md updated; `Dashboard` wiki page (compose example, config, exposure note) linked from `_Sidebar.md` and `Home.md`; link checker passes |
| E2 | Emit prefix-safe relative URLs in native HLS manifests | `hls`, `enhancement` | none | live, VOD and origin HLS manifests and the managed-HLS redirect `Location` use `./`-prefixed relative URLs; ids with `:`/`~` resolve correctly; existing player/compat tests pass; vectors or tests cover each manifest kind |
| E3 | Add a JSON engine summary route (`GET /engine`) | `ops`, `enhancement` | none | version, build, uptime, enabled features, admission, memory, read-only config summary; never includes secrets; documented in wiki |
| E4 | Expose per-peer stats for each stream | `enhancement` | none | per peer: address:port, direction, discovery source, choke/interest flags, seeder, client, has %, down/up rate, totals, connected duration; no per-chunk work added; before/after `receive_buffer_measurement` and `shared_serving_measurement` in PR |
| E5 | Add a live event feed (`GET /events`, SSE) | `enhancement`, `ops` | E3, E4 | snapshots plus discrete events (start/stop, phase, stall, recovery, peer join/drop); bounded per-subscriber buffer, slow subscriber dropped, bounded subscriber count; test proves a stalled subscriber cannot grow memory |
| E6 | List broadcasts (`GET /broadcasts`) | `broadcast`, `enhancement` | none | lists names, state, source, catalog registration; wiki Broadcasting.md updated |
| E7 | Start a stream without a viewer | `enhancement` | none | `POST /streams/{n}/{id}` starts and warms; idle timeout stops it with no viewers; respects admission; wiki updated |
| E8 | Report NAT, port-mapping and DHT state | `ops`, `enhancement` | E3 | state visible via summary or `/networks`; wiki updated |
| E9 | Expose the live piece window | `enhancement` | E4 | bounded have/requested/missing window near the live edge; no hot-path cost (measured) |
| E10 | Keep a bounded per-stream event log | `enhancement`, `ops` | E5 | ring buffer per stream, served by status or feed; bounded memory |
| E11 | Optional CORS on read-only media routes | `enhancement`, `priority: low` | E2 | default off; `GET` manifests/segments only, never state-changing routes; listed origins only; wiki updated |

Outside the epic, linked from it:

| # | Title | Labels |
| --- | --- | --- |
| S1 | Refuse cross-site `POST /support/{name}/start\|stop` | `security`, `bug` |

### Dashboard (outpace-stream/outpace-dash)

| # | Title | Depends on | Acceptance |
| --- | --- | --- | --- |
| D1 | Bootstrap repo: SPA, Rust server, CI, image, compose | none | Vite/React/TS/Tailwind/shadcn app builds; Rust server serves it; CI runs lint, typecheck, tests, clippy, fmt, identifier hygiene; `ghcr.io/outpace-stream/outpace-dash` image; compose example with an engine |
| D2 | Engine config file with hot reload | D1 | TOML file + `OUTPACE_DASH_ENGINE` shortcut; reload on change; invalid file keeps last good config and reports it; `/api/engines` lists engines read-only |
| D3 | Engine proxy | D2 | forwards configured engines' native prefixes only; streams bodies; drops cookies/Origin/hop-by-hop, adds X-Forwarded-For; same-origin check on state-changing requests; Host guard; rewrites same-engine redirects, refuses off-engine ones; upstream closed on client disconnect; tests for each |
| D4 | Merged event feed | D3, E5 | one browser SSE stream tagged by engine; per-engine reconnect with backoff; polling fallback for engines without `/events`; bounded buffers |
| D5 | App shell, engine switcher, All engines view | D2 | sidebar/bottom tabs, engine status, All vs single scope, dark/light, no sideways scroll at 360px |
| D6 | Streams monitor: list, totals, Overview, Viewers, Kill | D3, D5 | matches the approved mockup; stream cards on phone; Kill works on any stream; dashboard's own proxied viewers labelled |
| D7 | Live updates and Charts tab | D4, D6 | ~10 min client-side history of down/up, peers, buffer, lag |
| D8 | Peers tab | D6, E4 | table on desktop, stacked rows on phone |
| D9 | Play / Search and in-browser player | D3, E2, E7 | id/link/magnet/infohash input, search; hls.js/Safari playback; codec and external-origin fallbacks (Copy URL / Open in VLC / Cast) using `public_url` |
| D10 | Cast | D6 | targets, play, stop, status; hidden when cast disabled |
| D11 | Broadcasts | E6 | create, source set/stop, register, key name, delete, ingest URLs |
| D12 | Support sources, Origin HLS, Network, Engine pages | E3, E8 | sections hidden per engine features |
| D13 | Pieces and Log tabs | E9, E10, D6 | as spec |
| D14 | Per-engine direct video | E11, D9 | opt-in per engine; browser fetches HLS from `public_url` |
| D15 | Authentication (future epic placeholder) | none | records the deferred auth scope, including adding engines from the UI; not scheduled |

## Order

1. E1, E2, E3, D1 (parallel).
2. D2, D3, D5, D6 with E4, E6, E7.
3. E5, D4, D7, D8, D9, D10, D11.
4. E8, D12; then E9, E10, D13; then E11, D14 if still wanted.
