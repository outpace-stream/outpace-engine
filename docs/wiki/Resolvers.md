# Resolvers

From `edge` (not yet in a numbered release), Outpace can ask **open resolvers** that you
configure for a stream's descriptor, alongside the AceStream catalog. A resolver is an HTTP
service speaking the
[open resolver protocol](https://github.com/outpace-stream/outpace-engine/blob/main/docs/protocol/open-resolver-v1.md):
you give it a content id or an infohash and it answers with a descriptor that Outpace checks
before playing.

This helps when the catalog is blocked or down on your network: a resolver you can reach
answers instead, about a second after the start.

**The Outpace project runs no resolver, no public relay and no catalog of names, and
publishes none.** Nothing is asked unless you list a resolver. Run your own (any Outpace
daemon can be one: see [Running a relay](#running-a-relay)), or use one run by someone you
trust: every lookup tells the resolver which stream you are starting.

## Turning it on

List up to four resolvers in `OUTPACE_RESOLVERS`, comma-separated, in the order to ask them:

```dotenv
OUTPACE_RESOLVERS=https://resolver.example.net token-file=/run/secrets/resolver-token
```

Each entry is a URL followed by optional space-separated options:

| Option | Meaning |
| --- | --- |
| `token-file=PATH` | Send the token in this file (trailing newline ignored) as `Authorization: Bearer …`. Works with Docker and systemd secrets. |
| `token-env=NAME` | Send the token in the environment variable `NAME`. Use one of `token-file` and `token-env`. |
| `trust=acestream` | The default. Trust this resolver to say which stream a content id is. |
| `trust=none` | Use it only for answers that check themselves (infohashes), or that carry an attestation by a key in `OUTPACE_RESOLVER_ATTESTERS`. For relays you don't fully trust. Without `OUTPACE_RESOLVER_ATTESTERS`, it is never asked for content ids, since none of its answers could be used. |
| `attesters=KEY[+KEY…]` | With the default trust: also require each content-id answer to carry an attestation by one of these 64-hex ed25519 keys, or by a key in `OUTPACE_RESOLVER_ATTESTERS`. |

- **URLs.** `https://` with a host name or address, an optional port and an optional base path
  (requests go to `<URL>/v1/...`). No user name, query or fragment.
- **Plain `http://`** is accepted only to this machine: `localhost`, `127.0.0.0/8` or `[::1]`.
  A resolver on this machine, over `http://` or `https://`, is always reached directly, never
  through the [outbound proxy](Outbound-Proxy).
  Anything else must use HTTPS, so a token never crosses a network in clear text. Resolvers on
  your LAN need HTTPS with a certificate from a public authority; Outpace uses its bundled
  root certificates.
- **Tokens** are 16 to 512 characters of the RFC 6750 bearer-token alphabet. Each token goes
  only to the resolver it is listed with, never to another one or across a redirect (Outpace
  follows no redirects). Tokens never appear in logs, errors or `/server/api` output.
- `OUTPACE_RESOLVER_ATTESTERS` lists trusted attestation keys for all resolvers,
  comma-separated 64-hex ed25519 public keys. An answer carrying a valid attestation by one of
  them is accepted from any resolver you list, whatever its `trust=` or `attesters=`. A key a
  resolver advertises in its `/v1/info` is **not** trusted unless you list it here or in
  `attesters=`.
- A malformed entry, an unreadable token file or more than four resolvers stops the daemon at
  startup with a message naming the entry's position. Resolvers can't be used in
  [private peer mode](Private-Peer-Mode).

## What is asked, and when

- **Content ids and infohashes.** `cid:<id>` / `acestream://<id>` starts (live and VOD) and
  bare-infohash starts. A resolver's `/v1/info` is read once in the background; a resolver
  that says it doesn't serve content ids or infohashes isn't asked for them. An info reply
  without a `namespaces` list is ignored, and the resolver is asked for both.
- **The catalog first.** A start whose descriptor isn't already cached asks the catalog at
  once and the first resolver one second later, the next resolver a second after that, and so
  on. A healthy catalog answers in well under a second, so resolvers normally aren't asked at
  all. If the catalog fails at once (connection refused, name not resolvable), the first
  resolver is asked at once. Each later resolver still waits for its own second, unless every
  source before it has already ended without an answer. The first acceptable answer wins and
  the others are cancelled.
- **Catalog outage with a saved descriptor.** While the catalog is remembered as down, a start
  whose id has a [last-known-good descriptor](Configuration#last-known-good-descriptors)
  asks the resolvers at once and waits at most 2 seconds for a fresh answer. Then it plays the
  saved descriptor and cancels the resolvers still running.
- **Not found.** When no source gives an acceptable answer, the start fails with the
  catalog's reason, as it would without resolvers. The id is refused only when every
  applicable source said "not found". For a bare infohash, every resolver that serves
  `btih` applies. For a content id, only resolvers trusted for content ids apply. A
  `trust=none` resolver, asked only because attester keys are set, can still answer with a
  trusted attestation, but its "not found" or outage does not count toward the result. If
  the catalog said "not found" but an applicable resolver was down or gave an unusable answer,
  the start fails as a network error, and a bare infohash is not held back from an immediate
  retry. A resolver's "not found" is remembered for the time it gives (at most an
  hour).
- **Down resolvers.** A resolver that times out, refuses, answers `503` or `429`, or rejects
  its token is skipped for 5 seconds, then for longer while it stays down (up to a minute), or
  for as long as its `Retry-After` asks (up to 10 minutes). The first request after that wait
  gets 2 seconds instead of the usual 8, so a resolver that is still down costs little.
- **Caching.** An answer is reused for the `ttl` the resolver gives (at most a day), then
  revalidated with its `ETag`. Answers are kept in memory only, at most 64 per resolver.

## What is checked

Every answer is checked before use, whatever the resolver:

- the descriptor's SHA-256 matches its content hash, and it is for the name that was asked;
- it is a live or VOD AceStream transport that passes the protocol's acceptance rules. A live
  descriptor must carry an RSA source key that parses, so every piece is signature-checked.
  HLS-origin, multi-file and protected descriptors are rejected;
- an infohash answer must derive that infohash;
- attestations, when present, must be valid and unexpired (with 5 minutes of clock skew), and
  never older than one already seen for the same id and key.

A content id can't be checked from the descriptor alone: the answer is as good as whoever
vouches for it. With the default `trust=acestream`, that is the resolver. With pinned
`attesters`, it must carry an attestation by one of those keys or by a key in
`OUTPACE_RESOLVER_ATTESTERS`. With `trust=none`, it must carry an attestation by a key in
`OUTPACE_RESOLVER_ATTESTERS`; with none listed, the resolver isn't asked for content ids at
all, so it is never told the content ids you start. It still sees your infohash lookups.

An answer that fails a check is ignored and logged as `[resolver] resolver=N gave an answer
that failed its checks: …`.

## Where answers go

A resolver's answer plays like any other, and the session's
[`resolution`](Playing-Streams#watching-a-streams-status) reports `source: "resolver"`. It never enters
the stores that hold only catalog answers: it isn't saved as a
[last-known-good descriptor](Configuration#last-known-good-descriptors), and it doesn't make
the stream's infohash playable on its own.

With the [outbound proxy](Outbound-Proxy) active, resolver requests go through it, with host
names resolved by the proxy. Resolvers on `localhost` or a loopback address, over `http://`
or `https://`, are always reached directly. A proxy URL the HTTP client can't use as given
(for example one with a non-ASCII host name) makes resolver requests fail; they never fall
back to a direct connection.

## Logs

Logs name a resolver by its position in `OUTPACE_RESOLVERS` (`resolver=1`), never by URL, and
never show ids or tokens:

```text
[resolver] resolver=1 transport=https token=yes acestream_trust=source pinned_attesters=0
[resolver] resolver=1 info: namespaces=acestream+btih attestation_keys=1 (listed keys are not trusted unless configured)
[resolver] resolver=1 answered: vouched_by=resolver claimed_origin=catalog hops=0
[resolver] resolver=2 has trust=none and OUTPACE_RESOLVER_ATTESTERS is unset: no content-id answer from it could be accepted, so it is asked for infohashes only
[resolver] resolver=1 unavailable: unauthorized (token missing, invalid or not permitted: check its token); skipping it for a while
```

The startup line's `transport` is `https`, `https-loopback` or `http-loopback`; the loopback
ones are reached directly, never through the proxy.

## Running a relay

From `edge`, any `outpace serve` can also be a resolver for your other devices: a **relay**.
Run it somewhere the catalog isn't blocked (a VPS, a friend's connection, a home server on
another ISP) and point your devices' `OUTPACE_RESOLVERS` at it. It answers from its own
sources: the AceStream catalog for content ids, and the resolvers in its own
`OUTPACE_RESOLVERS`, which can be other relays, for everything they serve.

It is **off by default**. Turn it on with a listener of its own:

```dotenv
OUTPACE_RESOLVER_BIND=127.0.0.1:8653
OUTPACE_RESOLVER_TOKENS_FILE=/etc/outpace/relay-tokens
```

- **A separate listener.** The relay serves only `/v1` on `OUTPACE_RESOLVER_BIND`; playback
  stays on `OUTPACE_BIND`, which can stay on loopback.
- **Tokens.** On any address other than loopback (including `0.0.0.0`), the daemon refuses to
  start without `OUTPACE_RESOLVER_TOKENS` or `OUTPACE_RESOLVER_TOKENS_FILE`. Once tokens are
  set, every lookup needs one (`401` otherwise), on loopback too. Give each user their own, so
  you can revoke one. Behind a reverse proxy the relay binds loopback but faces the internet:
  set tokens there too.
- **HTTPS** comes from a reverse proxy: the relay speaks plain HTTP. See
  [the Caddy example](Deployment#a-resolver-relay-behind-caddy). Clients only send tokens over
  `https://`, except to loopback.
- **Limits.** Each token may look up `OUTPACE_RESOLVER_RATE` names a minute (default 120);
  every name in a batch counts, and over the limit the relay answers `429` with
  `Retry-After`. Batches hold at most 32 names in at most 16 KiB.
- **Nothing to browse.** The relay answers lookups of names a client already has
  (`GET /v1/resolve/{name}`, `POST /v1/resolve`) and `GET /v1/info`. There is no list, search
  or view of its cache. `PUT /v1/records/…` is reserved and answers `501`.
- **No names in logs.** The relay logs counts and modes, never names, tokens, content hashes
  or client addresses.
- Relays can't run in [private peer mode](Private-Peer-Mode).

### What a relay answers

- **Catalog answers** are the relay's own: the descriptor with an empty chain and the origin
  `catalog`. A client trusts them as much as it trusts the relay (the default
  `trust=acestream`). The relay reuses a catalog answer for 5 minutes.
- **Answers from its resolvers** are passed on with their signatures and claimed origin
  unchanged, and `hops` one higher. They are checked exactly as a client checks them before
  they are served; an answer that fails is never passed on.
- **With an attestation key** (`OUTPACE_RESOLVER_ATTESTATION_KEY_FILE`, a 64-hex ed25519
  secret seed), the relay also signs a 24-hour attestation onto every content-id answer it
  serves and lists the public key in its `/v1/info`. A client that lists that key in
  `OUTPACE_RESOLVER_ATTESTERS` then accepts the relay's answers even through a relay or
  resolver it doesn't trust (`trust=none`). A key in `/v1/info` is never trusted on its own.
  To make a seed: `openssl rand -hex 32 > /etc/outpace/relay-attestation.key`.
- **Outcomes.** Found; not found (`404`) only when every source it asked said so; or
  unavailable (`503`, `Retry-After: 30`) when a source it needed couldn't answer.

### Cache

- The relay keeps up to `OUTPACE_RESOLVER_CACHE_ENTRIES` answers (default 1024, at most
  16 MiB), in memory and in `<OUTPACE_DATA_DIR>/resolver-relay`, a directory only the daemon's
  user can read. Kept answers survive a restart, but only while the source that gave them is
  still configured and still trusted for them.
- A kept answer is served while its `ttl` lasts. After that, it is served **stale**
  (`"stale": true`, `ttl` 0) only when the source that gave it is unavailable, for at most 7
  days after its `ttl` ran out, and never once a signature in it has expired.
- Answers with `ttl` 0 and stale answers from upstream relays are passed on once and never
  kept, so a chain of relays can't extend how long an answer lives.
- The cache is shared by everyone with a token: response times and stale answers can show
  that someone else looked a name up recently. Give tokens only to people who may know that
  about each other.

### Relays of relays

A relay's `OUTPACE_RESOLVERS` can list other relays. Each relay names itself in an
`Open-Resolver-Via` header when it forwards a lookup: a relay that sees its own name answers
`508 loop_detected` (so pointing a relay at itself fails fast), and one that sees four relays
already answers without forwarding.

```text
[relay] serving the open resolver API: tokens=required catalog=yes upstream_resolvers=1 attestation_key=none namespaces=sha256+btih+key+acestream
[relay] catalog unreachable; answering from upstream resolvers and cached answers for a while
[resolver] resolver=1 unavailable: http 508 (a relay loop: it forwards lookups back to this relay); skipping it for a while
```

## Related pages

- [Configuration](Configuration#discovery-trackers-and-resolution)
- [Playing Streams](Playing-Streams)
- [Outbound Proxy](Outbound-Proxy)
- [Private Peer Mode](Private-Peer-Mode)
- [Deployment: a resolver relay behind Caddy](Deployment#a-resolver-relay-behind-caddy)
