# Channel lists and M3U export

Use one Outpace library for [Jellyfin](Jellyfin), [Dispatcharr](Dispatcharr), [Kodi](Kodi)
and other IPTV clients. Adding or browsing a list starts no playback sessions.

Available from v1.9.0.

## Quick start

Set `OUTPACE_ENABLE_LISTS=1` (property `lists.enabled`) and restart Outpace.
The routes are off by default. Keep the API on a trusted network. Anyone with access can
read the library, change subscriptions and cause outbound requests. Private peer mode
rejects this setting.

Add a UTF-8 file from the machine running curl with jq, or subscribe by public URL.

```bash
base=http://127.0.0.1:6878
jq -Rs '{name:"Local",content:.}' < channels.m3u | curl --json @- "$base/lists"
curl --json '{"name":"Remote","url":"https://example.org/list.m3u"}' "$base/lists"
curl "$base/playlist.m3u"
```

Set the IPTV client's M3U source to `http://outpace:6878/playlist.m3u`, replacing
`outpace:6878` with an address the client can reach. Outpace uses the request's Host
and HTTP scheme for absolute MPEG-TS URLs. A TLS-only reverse proxy needs to rewrite those
URLs, or the client can choose them with `base_url` (see
[Links for another address](#links-for-another-address)). Preserve the client-facing Host. Each player fetches any listed logos independently.

## Formats

- Extended M3U with quoted `group-title`, `tvg-logo` and `tvg-id` attributes and the
  display name after the comma.
- W3U JSON with `stations` and nested `groups`. Remote child lists are skipped.
- CSV with name and URL in either order, then optional group and logo. Use commas or semicolons.
- Plain text with one link or content ID per line.

Supported targets are AceStream content IDs, `acestream://` links and
`/ace/getstream?id=…` or `/ace/manifest.m3u8?id=…` links.
Enable [TVBus](TVBus) before importing `tvbus://` entries. Turning TVBus off hides cached TVBus channels from counts, groups, search and export.
Turning it back on restores those entries. Other targets are skipped.
No arbitrary IPTV URL is proxied. Use only sources you trust.

## API

| Method and route | Behaviour |
| --- | --- |
| `GET /lists` | List IDs, names, remote flag, channel and unsupported counts, last successful update and attempt in Unix seconds, and failure flag. |
| `POST /lists` | JSON with a name and either url or content. Returns the new list's summary. |
| `PATCH /lists/{id}` | Rename with name or replace the source with url or content. |
| `DELETE /lists/{id}` | Remove the subscription and its cached channels. |
| `POST /lists/{id}/refresh` | Download a remote list immediately. |
| `GET /lists/{id}/groups` | Group names in source order. The empty string means ungrouped. |
| `GET /lists/{id}/channels` | Channels in source order, including duplicates. |
| `GET /channels` | Combined channels with the first match per network and ID. |
| `GET /lists/{id}/playlist.m3u` | Export a single list. |
| `GET /playlist.m3u` | Export the combined library. |

Both channel and playlist routes accept `?group=…` for exact group selection and
`?q=…` for a case- and accent-insensitive name search. Filtering happens before deduplication.

### Links for another address

(from v1.9.0) Add `base_url` when the links must use a different address than the one you request the
playlist from: for a player on another network (a VPN, Tailscale or a NAT address), behind
HTTPS, or through a proxy with a path prefix.

```bash
curl "$base/playlist.m3u?base_url=http://192.168.100.25:6878"
curl "$base/playlist.m3u?base_url=https://tv.example.com/outpace"
```

Every link then starts with that URL, for example
`https://tv.example.com/outpace/streams/ace/0123456789abcdef0123456789abcdef01234567`.

- It must be an `http` or `https` URL with a host, and may have a port and a path. Credentials,
  a query and a fragment are refused with `422` and `invalid_base_url`. Percent-encode it if it
  has special characters.
- It only changes the links. Outpace never connects to it, and it doesn't make the address
  reachable: that still depends on `OUTPACE_BIND` and your network.
- The [compatibility API](Deployment#behind-a-reverse-proxy) and [casting](Casting) take
  it too.

## Refresh and storage

Reads serve the cached snapshot and trigger background refresh for subscriptions older
than 24 hours. A failed refresh keeps the last good copy. Reads can retry after 15 minutes.
Manual updates may return `409` while a write is in progress. A new source needs at least
one supported entry. Invalid sources return `422` and download failures return `502`.

Only public HTTP(S) destinations are allowed. Redirects, embedded credentials and compressed
responses are refused. Downloads have a 20-second deadline. Limits are 20 lists, 5,000
channels per list, 2 MiB per download or JSON request and 8 MiB for the saved library.
Protect `lists.json` in the data directory and its backups. It includes subscription URLs
and any query tokens in plaintext. The API omits subscription URLs from summaries.
