# Managed HLS Origins

Some AceStream descriptors don't point at a peer-to-peer swarm. Instead they name an ordinary
HTTP(S) HLS stream (an "origin"). Outpace recognises these and never tries to open a swarm for
them. What it does next depends on `OUTPACE_MANAGED_HLS` and, for `/ace/getstream` only,
`OUTPACE_HLS_AS_TS`.

This is HTTP playback handoff or relay, not original-engine HLS transport origination or
peer-to-peer HLS support-node parity. That protocol scope (#272) is explicitly deferred.
Native MPEG-TS-to-HLS packaging is also a separate supported feature; see
[Releases and Versions](Releases-and-Versions#deferred-scope).

## Default: direct handoff

When a content ID, infohash or magnet resolves to an HLS origin and `OUTPACE_MANAGED_HLS` is
unset or `0`,
direct playback answers **`302`** with the origin's URL and `Cache-Control: no-store`. The
player then talks to the origin directly. This applies to `/streams/...`, `/ace/getstream`,
`/ace/manifest.m3u8` and an existing compat lease's `playback_url`, unless
[HLS-as-TS output](#hls-as-ts-output) is on for `/ace/getstream`.

An HLS-origin entry in the AceStream catalog is handed off whether you ask for it by content
ID, infohash or magnet ([#569](https://github.com/outpace-stream/outpace-engine/issues/569)).
For an infohash or magnet, Outpace only learns that the entry is an origin when the stream
opens, so a compat `format=json` start returns an ordinary lease and its `playback_url`
redirects to the origin. Asking for it costs no extra catalog lookup: an infohash Outpace has
already verified as a swarm never asks the catalog at all. Outside private peer mode, a compat
`url=` selector that points directly at a transport descriptor for an HLS origin is handed off
the same way. A catalog entry whose "origin" is the broadcaster's own local engine is not
handed off at all; see [Local engine aliases](#local-engine-aliases).

- Outpace makes **no** request to the origin.
- Compat `format=json` returns `playback_url` (the origin URL), `is_direct: true` and
  `transport: "hls"`, with no stat or command URL.
- `get_media_files` returns an error telling the client to use an HTTP playback route.

This is the safe default. Its drawbacks:

- the player sees the origin URL, including any signature in it;
- the player needs direct internet access to the origin;
- there is no timeshift.

## Local engine aliases

Some catalog entries name the broadcaster's own local engine instead of a public origin, for
example `http://127.0.0.1:6878/ace/manifest.m3u8?infohash=<swarm>`. No player can use that
URL. When the catalog entry for a content ID, infohash or magnet names one, Outpace reads the
swarm or content ID out of the URL and plays that instead, as if you had asked for it, with the
usual verification. This
happens with and without `OUTPACE_MANAGED_HLS`.

- Outpace makes **no** request to the alias URL, and never hands it to the player.
- The URL must be `http://` to a literal loopback address written in its canonical form
  (`127.0.0.1` to `127.255.255.255`, or `[::1]`), with an optional port, no user name and no
  `#` fragment. The path must be exactly `/ace/manifest.m3u8` or `/ace/getstream`.
- The query must hold exactly one selector, `infohash=`, `id=` or `content_id=`, whose value is
  40 hexadecimal characters. Any other parameter, a repeated parameter, two selectors, or a
  malformed value refuses the entry.
- An `infohash=` target plays only when the catalog confirms a descriptor for that exact
  infohash, as for any [infohash](Playing-Streams#what-you-can-play). An `id=` or
  `content_id=` target is resolved as a content ID; if its own entry is an ordinary HLS origin,
  that origin is handed off or relayed as described on this page.
- Only one hop is followed. A target that is itself a local engine alias, or that names the
  requested content ID or infohash again, is refused.
- The stream keeps the content ID or infohash you asked for: `/streams` status, compat leases
  and stop requests use it, as for any other selector.
- Outpace checks URLs under `/ace/` on `localhost`, dotted-decimal `127.` hosts and bracketed
  IPv6 loopback addresses as possible aliases. A URL in that group fails the start if it
  breaks the rules above. Native routes return `422` (`unresolvable`) and compat starts
  return their usual in-band error (`200` with `response: null`). Neither error includes the
  URL or identifier.

Only catalog entries are treated this way. Compat `url=` descriptors and
[private peer mode](Private-Peer-Mode), which does not use the catalog, are unchanged, and any
other HLS origin URL is still handed off as before.

An alias costs extra catalog lookups, because Outpace doesn't cache an HLS-origin answer. A
native start looks up the entry and then its target. A compat content ID start looks the entry
up when it answers and again when playback opens, so a cold compat start makes three lookups instead of
one. An infohash or magnet start looks the entry up only when playback opens, then its
target, so a cold start makes two lookups. The verified target is remembered, so later starts
skip its lookup, but every start still looks the entry up. For an infohash or magnet start, a
refused alias (or one whose target fails) counts as a failed infohash lookup and is not retried
for a short while; an ordinary origin handoff is not a
failure and is looked up again on the next start.

## Managed relay

Set `OUTPACE_MANAGED_HLS=1` (and restart, or from v1.6.0 set `stream.origin_hls.managed` with
[`PATCH /properties`](Properties#changing-properties-over-http), which applies to new
resolutions at once) to have Outpace fetch the origin itself and serve it
through a local relay:

- Playback routes redirect to a per-viewer relay URL, `/origin-hls/<token>/0.m3u8`. The
  compatibility routes (`/ace/...`) send that root-relative path; the native
  `/streams/<network>/<id>` routes send the relative `../../origin-hls/<token>/0.m3u8`, so the
  redirect also works behind a reverse proxy sub-path.
- Outpace rewrites the playlists, so variants, alternate renditions, I-frame playlists, segments
  and init maps all point back at the relay, as relative `./<n>.<ext>` URLs. **Origin URLs and their signatures never reach the
  player.**
- Media sequence numbers, discontinuities, programme date-time, byte ranges and `ENDLIST` pass
  through unchanged.
- It doesn't transcode or buffer ahead. The player still picks variants and pulls segments, and
  each request is fetched from the origin, or served from a short cache when the origin allows
  caching.
- Compat JSON keeps `is_direct: true` and adds `managed_origin: true` and a `stop_url`
  (`DELETE` it to end that viewer: `204`, then `404`). With [timeshift](Timeshift) on, it also
  adds a `command_url`.

Use the relay when:

- players are on a network that can reach Outpace but not the internet;
- you don't want origin tokens exposed to players;
- you want [managed-origin replay](Timeshift#managed-origin-replay);
- you need a single egress point for origin traffic.

With Compose, `OUTPACE_MANAGED_HLS` must go in `compose.override.yml`; see
[Deployment](Deployment#passing-other-settings).

## HLS-as-TS output

Some clients only accept MPEG-TS from `/ace/getstream`: gateways, aceproxy-style relays and
IPTV players fed from AceStream playlists. A handoff or a relay playlist is no use to them.
Set `OUTPACE_HLS_AS_TS=1` (and restart, or from v1.6.0 set `stream.origin_hls.as_ts` with
[`PATCH /properties`](Properties#changing-properties-over-http)) to have `/ace/getstream` serve the origin as one
continuous MPEG-TS body instead, as the original engine does
([#592](https://github.com/outpace-stream/outpace-engine/issues/592)). It is off by default,
and off, nothing changes.

- **Only `/ace/getstream` changes.** `/ace/manifest.m3u8`, native `/streams/...` routes and
  `get_media_files` keep the handoff or the [managed relay](#managed-relay). With both
  `OUTPACE_HLS_AS_TS` and `OUTPACE_MANAGED_HLS` set, `getstream` serves TS and
  `manifest.m3u8` uses the relay.
- **Direct `getstream`** answers `200 video/mp2t` with the TS body. Outpace fetches the first
  playlist and opens the first segment before answering, so an unusable origin gets an error
  status (see [Errors](#errors)) instead of an empty body. A starting segment that fails with
  an HTTP error, a connection failure or a timeout is skipped and the next one is tried, up to
  the three starting segments. When all three fail, for example an origin that serves the
  playlist but refuses every segment with `403`, the answer is `502` with
  [`X-Outpace-Upstream-Status`](#x-outpace-upstream-status) set to the last segment's status.
- **Start budget.** Everything before the answer, the playlists and every starting-segment
  attempt together, has **30 seconds** in total. An origin that accepts connections but never
  answers gets `504` with `headers_timeout` after 30 seconds, not 30 seconds per attempt,
  whether a playlist or a segment never answers.
- **Compat `format=json`** returns a local `playback_url`, `/ace/hlsts/<token>`, with a
  `stat_url` (`/ace/hlsts/<token>/stat`) and a `command_url` (`/ace/hlsts/<token>/cmd`) in the
  usual compat envelope. Stat reports `status: "dl"` and the bytes delivered so far, and keeps
  the lease alive. The only command is `method=stop`, which ends the lease and every viewer
  on it. There is no timeshift, so the `timeshift_*` methods return an error. Minting a lease
  fetches nothing; each open of `playback_url` is one viewer.
- **Late resolution.** For an infohash or magnet, Outpace learns that the entry is an origin
  only when playback opens. A compat lease's `playback_url` then plays the origin as TS
  instead of redirecting, and the lease is kept, so its stat, stop and expiry work as for a
  swarm.

How the body is made:

- A master playlist is followed one level only, to the variant with the highest `BANDWIDTH`
  (the later one on a tie). Variants whose `AUDIO` group is a separate rendition with its own
  URI are skipped, since their segments may carry no audio; a master with only such variants
  is refused with `415 unsupported_origin_playlist`.
- The media playlist must be plain MPEG-TS segments. Encryption (`EXT-X-KEY` AES-128 or
  SAMPLE-AES), fMP4 (`EXT-X-MAP`), byte-range segments, and a segment or target duration
  over **20 seconds** are refused with `415 unsupported_origin_playlist`. The duration limit
  exists because each segment must arrive within the 30-second request deadline while the
  client reads it in real time.
- A viewer starts **three segments back** from the live edge and then fetches each new
  segment in order, one at a time. The next playlist reload is due one target duration after
  the previous playlist fetch began, or half a target duration when that fetch brought nothing
  new. The interval is clamped between 500 ms and 10 s. Time already spent delivering
  segments counts toward it, so a player reading at real time is not held for another full
  target duration after the segment has finished. A viewer that falls out of the window skips
  ahead.
- An origin restart is rejoined at the live edge. Outpace treats it as a restart when the
  media sequence falls more than 8 behind the viewer, when the discontinuity sequence goes
  down on a playlist that moved forward, or when the whole playlist stays behind the viewer
  and keeps advancing for three target durations (2 to 20 seconds), or at once if that
  playlist has ended. A behind playlist that does not advance is treated as a stale cached
  copy: nothing is sent again, and the 45-second idle limit ends the viewer if the origin
  never recovers. `EXT-X-DISCONTINUITY` tags are otherwise
  passed through as plain segment boundaries, which TS demuxers handle.
- Segment bodies are forwarded as received, cut on 188-byte packet boundaries. An origin
  error on one segment skips that segment, and a segment cut off mid-transfer ends on a
  packet boundary and is never fetched again.
- A viewer ends when the client disconnects, the lease is stopped or expires, the playlist
  ends (`EXT-X-ENDLIST`, so a finished playlist plays only its last three segments), or no new
  segment arrives for **45 seconds**.
- The body ends with an error, not a clean end, when a segment is not MPEG-TS, the playlist
  becomes unsupported, no data could be delivered at all, or the client reads slower than
  real time (it is still waiting to take a segment when that segment's 30-second deadline
  passes).

Every request follows the [security posture](#security-posture) below, including redirects
(at most three, each re-checked). A segment response may be up to 32 MiB.

Origin requests, from the managed relay and from HLS-as-TS, send Outpace's shared
User-Agent: `outpace/<version>`, or the engine's User-Agent when
[engine camouflage](Engine-Camouflage#user-agent) is on.

| Limit | Value |
| --- | --- |
| Concurrent viewers | 16, each with one task and at most one origin request at a time |
| Outstanding JSON leases | 256. When full, a new lease replaces the least recently used one that has no viewer |
| Data held per viewer | About 10 pieces of at most 256 KiB (8 queued, one waiting for queue space, one being written to the client), each holding at most one 408 KiB HTTP read buffer: about 4 MiB per viewer. A playlist reload adds up to 1 MiB, or 2 MiB when gzip-compressed. About 96 MiB at most across 16 viewers |
| Idle end | 45 seconds without a new segment |
| Unopened lease expiry | 60 seconds without a stat poll or viewer |

When the viewer limit is reached, new viewers get `503 origin_capacity`. HLS-as-TS
viewers are not stream sessions or relay viewers, so they don't appear in `/streams` or
`/origin-hls/status`.

With Compose, `OUTPACE_HLS_AS_TS` must go in `compose.override.yml`; see
[Deployment](Deployment#passing-other-settings).

## Security posture

Turning the relay or HLS-as-TS on makes the daemon fetch URLs that come from descriptors, so
every fetch is locked down. These rules can't be relaxed:

- **Public destinations only.** Every request and every redirect is resolved, and the resulting
  address is checked. Loopback, private, link-local (including cloud metadata endpoints),
  CGNAT, IPv6 unique-local, multicast and unspecified addresses are refused.
  `OUTPACE_ALLOW_NON_GLOBAL_*` switches don't affect this.
- **Pinned connections.** The connection goes to the address that was checked. System proxies,
  cookies and stored credentials aren't used, and URLs with credentials are rejected.
- **Redirects:** at most three, each re-checked. An HTTPS-to-HTTP redirect fails.
- **Deadline:** 30 seconds per request, including time spent queueing.
- **Size limits:**
  - playlists 1 MiB, 16 KiB per line and 512 references;
  - media responses 16 MiB;
  - per viewer, at most 1024 URL entries and 512 KiB of URL text.
- **Connection reuse** is bounded:
  - at most 16 HTTP/1 clients, keyed by origin and checked address, each with one idle
    connection;
  - idle connections close after 15 seconds, and clients retire after 60;
  - a changed DNS answer retires the client for the old address.

## Gzip playlists

Some origins compress their playlists. The relay accepts that, within limits:

- Only playlist requests send `Accept-Encoding: gzip, identity`. Segments, init maps and byte
  ranges ask for `identity`, and any other encoding is refused.
- A gzip playlist may be at most 1 MiB compressed **and** 1 MiB decompressed.
- Every gzip member's checksum and length are verified, and at most 16 concatenated members are
  accepted. Trailing or malformed data fails.
- Decompression is subject to the same 30-second deadline and per-viewer stop.

## Capacity

| Limit | Value |
| --- | --- |
| Concurrent viewers | 64 |
| Client requests being handled | 16 |
| Concurrent fetches to origins | 4 |
| Viewer idle expiry | 60 seconds without requests |
| Viewer maximum lifetime | 6 hours |
| Media cache | Only when the origin allows it, at most 30 seconds per entry, 16 MiB and 1024 entries in total |

When the limits are reached, new viewers get `503 origin_capacity`.

## Errors

Relay errors are short plain-text codes with `Cache-Control: no-store`:

| Status | Codes | Meaning |
| --- | --- | --- |
| `400` | `invalid_hls_origin`, `invalid_origin_range` | Refused origin URL or destination, or a bad `Range` |
| `404` | `origin_not_found`, `origin_cancelled` | Unknown, expired or stopped viewer or resource |
| `415` | `unsupported_origin_playlist` | An unsupported HLS feature, or a query string on a relay URL |
| `502` | `invalid_origin_playlist`, `origin_resource_limit`, fetch codes, `origin_upstream_*` | The origin's response was invalid, too large, failed, or was an HTTP error |
| `503` | `origin_capacity` | Viewer or request limit reached |
| `504` | `origin_timeout` and timeout fetch codes | The 30-second deadline expired |

### X-Outpace-Upstream-Status

When the origin itself returns an HTTP error, the relay still answers `502`, but adds the
origin's status in **`X-Outpace-Upstream-Status`** with a stable body code:

| Origin status | Body |
| --- | --- |
| 401 | `origin_upstream_unauthorized` |
| 403 | `origin_upstream_forbidden` |
| 404 | `origin_upstream_not_found` |
| 410 | `origin_upstream_gone` |
| 429 | `origin_upstream_rate_limited` |
| 503 | `origin_upstream_unavailable` |
| anything else | `origin_upstream_http_status` |

```bash
# TOKEN is the viewer token from the relay URL /origin-hls/<token>/0.m3u8
curl -si "http://127.0.0.1:6878/origin-hls/${TOKEN:?set the viewer token}/0.m3u8" \
  | grep -i '^x-outpace-upstream-status'
```

Nothing else from the origin's error is passed on: no cookies, no `Location` and no error page.
A `403` or `410` usually means the origin's signed URL expired. Restart playback from the
playback route to get a fresh one.

## Not supported

- Encrypted HLS (`EXT-X-KEY`)
- Low-latency HLS (partial segments, preload hints, delta updates)
- Content steering and variable substitution
- `If-Range` and query-string playlist reloads
- Multi-file selection: only the single default file is played
- Swarm statistics, peer controls and audio normalisation, since none of these apply to an HTTP
  origin

## Monitoring

```bash
curl http://127.0.0.1:6878/origin-hls/status
# {"enabled":true,"active_sessions":2}
```

It never shows tokens or origin URLs. Relay viewers aren't stream sessions, so they don't appear
in `/streams`. When you decide whether the daemon is idle (for example before a restart), check
both.

## Related pages

- [Timeshift](Timeshift#managed-origin-replay): replay for managed origins.
- [Playing Streams](Playing-Streams)
- [Configuration](Configuration#managed-hls-origins)
