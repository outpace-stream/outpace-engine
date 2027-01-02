# TVBus

From v1.8.0, Outpace can play public [TVBus](https://github.com/outpace-stream/outpace-engine/issues/877)
channels, a second peer-to-peer network next to Ace Stream. It is **off by default**, because
playing a channel contacts that network's brokers and peers: see
[Network and privacy](#network-and-privacy). It was marked experimental in v1.8.0 and is fully
supported from v1.9.0.

Only public, unencrypted channels are supported. Accounts, access codes and partner channels are
not.

## Turn it on

```bash
OUTPACE_ENABLE_TVBUS=1 outpace serve
curl http://127.0.0.1:6878/networks
# {"networks":["ace","tvbus"]}
```

The [property](Properties) is `tvbus.enabled`. A change applies at the next start.

## Play a channel

Take the text after `tvbus://` and use it as the stream id. It is case-sensitive.

| URL | Returns |
| --- | --- |
| `/streams/tvbus/<id>` or `/streams/tvbus/<id>.ts` | Continuous MPEG-TS |
| `/streams/tvbus/<id>.m3u8` | A live HLS playlist |

For example, with the placeholder address
`tvbus://12R813tVL89596Gs7ZZzu69PJGfA1ayFy9S9nbRBXKtr5iJpZGo`:

```bash
mpv http://127.0.0.1:6878/streams/tvbus/12R813tVL89596Gs7ZZzu69PJGfA1ayFy9S9nbRBXKtr5iJpZGo.ts
```

Viewers of one channel share one download. [Status, peer counts and stopping](Playing-Streams#watching-a-streams-status)
work as they do for Ace Stream. From v1.9.0, so do the peer list, piece window and live position:
see [What the status shows](#what-the-status-shows).
[Casting](Casting) accepts `{"network":"tvbus","id":"<id>"}`.
TVBus uses the same [session ring](Configuration#playback-and-startup-buffering) as AceStream. A late viewer can reuse retained media. A small byte limit can shorten that history even when the network has more blocks available.
From v1.9.0, a channel whose peers keep less media than the buffer asks for starts as soon as all of
it has arrived. Before, it waited for the whole `OUTPACE_PREBUFFER_TIMEOUT_MS`.

To play without a server, give [`outpace play`](Command-Line#outpace-play) the whole address:

```bash
OUTPACE_ENABLE_TVBUS=1 outpace play tvbus://12R813tVL89596Gs7ZZzu69PJGfA1ayFy9S9nbRBXKtr5iJpZGo | mpv -
```

The AceStream-compatible API, VOD and support sources don't accept TVBus channels.

## When a channel doesn't start

| `code` | Usual cause |
| --- | --- |
| `no_peers` | The channel is offline, or none of its peers accepted a connection within 30 seconds. |
| `network` | The channel's broker couldn't be reached. |
| `unresolvable` | The address is malformed, or the channel doesn't carry MPEG-TS. |
| `internal` | The broker refused the request. The log has its result code, under the `[tvbus]` tag. |

## What the status shows

From v1.9.0, the [peer list](Playing-Streams#connected-peers),
[piece window](Playing-Streams#piece-window), [stream log](Playing-Streams#stream-log) and
[event feed](Event-Feed) cover TVBus channels, and `/status` has `livepos`, `lag` and `recovery`.
TVBus sends media in blocks of a fixed duration, usually around half a second, and each block counts
as one piece. Some values mean something slightly different:

| Value | For TVBus |
| --- | --- |
| Peers listed | Every peer that accepted Outpace or was accepted by it. Outpace downloads from both kinds. |
| `source` | `discovery` (the broker), `pex` (another peer's list) or `incoming`. |
| `client` | `version` is the peer's TVBus player version. `platform` is always `null`. |
| `distance_from_source` | Always `null`. TVBus peers don't say how far they are from the broadcaster. |
| `peer_choking` | Always `false`. TVBus has no choking. |
| `am_choking` | `true` only when seeding is off, because Outpace then declines every request. |
| `peer_interested` | `true` once the peer has asked Outpace for media on this connection. |
| `window` | The oldest and newest block the peer offers, or `null` when it offers none. Blocks can be missing in between; `has_percent` counts only those it has. |
| `livepos.head`, `lag` | The second-highest of the peers' newest blocks, so one peer alone cannot move it, or the only peer's newest block. It is an estimate: two peers need not both hold that block. |
| `recovery.skipped_evicted_gaps` | Every jump over blocks that no peer could supply in time. |
| `recovery.upstream_reconnects` | How often Outpace found a peer again after losing all of them. |

The other `recovery` counters stay `0`, except `active_upstreams`, which equals `peers`.

## Peers and uploading

Outpace reaches TVBus peers over TCP and over the network's two UDP protocols, with the help of
other peers when one is behind a NAT. Like the original player, it also uploads what it plays
and accepts connections. The [seeding settings](Seeding-and-Peers) control that:

| Setting | Effect on TVBus |
| --- | --- |
| `OUTPACE_ENABLE_SEEDING=0` | Only download. Peers get nothing and can't connect. |
| `OUTPACE_ENABLE_INBOUND=0` | Don't accept connections. Peers you connect to can still request media. `outpace play` always works this way. |
| `OUTPACE_MAX_INBOUND_PER_STREAM` | Most peers that may connect to you per channel: 16 by default, and at most 64. `OUTPACE_MAX_INBOUND` caps each channel too, but TVBus connections don't count towards its total. |
| `OUTPACE_SEED_RETENTION_SECS`, `OUTPACE_SEED_STORE_BYTES` | How much recent media to keep for others, per channel. It always stays in memory, even with a disk cache. |
| `OUTPACE_PEER_LISTEN` | Only its address applies, not its port. With an IPv6 address other than `[::]`, TVBus uses outgoing TCP only. |

Each channel uses its own **random UDP port**, and the same TCP port when it accepts connections.
It opens a second random UDP port when it first meets a peer that needs the other UDP protocol.
There is nothing to forward, and Outpace doesn't ask your router to map these ports. Peers behind
most home routers can still connect over UDP. A firewall that blocks outgoing UDP leaves only the
TCP peers, which are often just a few cache servers.

Uploading has no bandwidth cap.

## Network and privacy

With TVBus on, playing a channel sends a request to the broker named in its address, usually over
plain HTTP, then connects to peers that the broker and other peers name. All of them see your
public IP address, unless you use a proxy or VPN. While a channel plays, Outpace tells the broker
about once a minute how others can reach it, and peers pass that address on. Outpace uses a new
random peer id for each start and never sends your local address.

Private, loopback and other special addresses are refused. With an
[outbound proxy](Outbound-Proxy) active, broker requests and peer connections go through it, UDP
is off and no connections are accepted. Fewer channels play that way. When a `fallback` proxy takes
over, Outpace also changes its peer id and stops giving out your public address. The proxy also looks up the broker's host name, so Outpace can't check which address it leads to. If
your proxy can reach private services, block those destinations on the proxy.
[Private peer mode](Private-Peer-Mode) refuses to start with TVBus on.
