# Transport File & Identifier Math (spec)

Status: infohash derivation **VALIDATED** against engine ground truth; inner body
layout and content_id derivation PARTIAL/OPEN.

## File container
An Acestream transport file (`*.torrent` in the engine's
`~/.ACEStream/collected_torrent_files/`) is **not** a raw bencoded BitTorrent
torrent. It is:

```
"AceStreamTransport"   (18-byte ASCII magic)
<2-byte version>        00 02
<body>                  AES-128-CBC(fixed key/IV) of PKCS#7( bencode(descriptor) )
```

### Body decoding — RESOLVED (validated, see `notes/13-transport-descriptor.md`)
```
plaintext = PKCS7_unpad( AES128_CBC_decrypt(body, KEY, IV) )
descriptor = bencode_parse(plaintext)          # a single dict
```
- **KEY/IV** are 16-byte **fixed global constants** embedded in the engine
  (`core/src/Crypto.pyx`: `m2_AES_decrypt`/`block_decrypt`). The same pair decrypts
  all transports → they are effectively protocol constants required for interop.
  Captured value lives git-ignored at `re/captures/transport_keys.txt` (not committed
  as raw bytes); it must be embedded in `acestream-wire`'s transport decoder to interoperate.
- Validated: decoding both committed vectors yields well-formed bencode with valid
  PKCS#7 padding and sensible fields (below).

### Descriptor fields (bencode dict)
| key | meaning |
|---|---|
| `name` | channel/content name |
| `piece_length` | bytes per piece (e.g. 1048576 or 131072) |
| `chunk_length` | bytes per chunk (16384 = 16 KiB) |
| `bitrate` | advertised media rate in bytes per second |
| `quality` | media quality hint |
| `authmethod` | `RSA` (live integrity via source signature) |
| `pubkey` | 124-byte RSA DER public key of the broadcaster |
| `trackers` | list of `udp://…/announce` tracker URLs; real descriptors often pack every URL into one space-separated entry, so each entry is split on whitespace when decoded |
| `categories`, `allow_public_trackers`, `permanent` | metadata/flags |
| `pieces` | **VOD only (legacy synthetic root schema)** — concatenated 20-byte SHA1 piece hashes |

The bitrate unit is bytes per second, matching the original engine 3.2.11. Its torrent
metadata duration fallback computes media byte length divided by seconds: a synthetic
10,000,000-byte file with a 10-second duration reports 1,000,000. The transport descriptor
getter returns the raw `bitrate` value. Outpace keeps that unit internally and converts it
to bits per second for public API rate fields.


Validated decode:
- `transport-01.bin` → name "Synthetic Live Channel 1080 …", `piece_length=1048576`, RSA, 2 trackers, **live (no `pieces`)**.
- `transport-02.bin` → name "Synthetic Demo Channel", `piece_length=131072`, tracker `udp://t1.torrentstream.org:2710/announce`, **live (no `pieces`)**.

## Infohash derivation — VALIDATED, corrected 2026-07-01

The complete live-BT selector, recovered in issue #253, is ordered as follows:

```text
keys = [name, authmethod, pubkey, piece_length, chunk_length, bitrate,
        premium, commerce, provider_key, provider_sid, access,
        sharing, private, license]
pairs = [[key, descriptor[key]] for key in keys if key in descriptor]
infohash = SHA1(bencode(pairs))
```

Selection uses raw decoded Bencode values and exact key membership. Present zero
or empty values are included; absent suffix fields supply no defaults. The pair
list follows selector order, not dictionary order, and excludes unlisted metadata.
Outpace retains its existing error when any of the first six fields is missing.

This suffix extension applies only to live transports. Transport consumers use
the decoder's existing `is_live` classification; legacy wrapped VOD retains the
required six-field selector, even when selected suffix keys are present. Bare or
disk-enveloped torrent metainfo retains its standard encoded-`info` identity.
The raw `infohash_of_descriptor` helper remains a live-BT entrypoint.

The selector list in the engine also names `tns`, but a `tns` key in a descriptor does not
change the engine's infohash, and neither does `cmeter`, the key behind its "tns enabled"
property. This was measured on engine 3.2.11 (#970); see
[note 29](notes/29-infohash-formula-cracked.md).

Static recovery of the original BT selector and hash consumer established the
order; running the engine's code confirmed the eight optional keys. An offline, wholly synthetic BT descriptor with invented
`provider_key` and `provider_sid` strings reproduced eight original pairs versus
the previous six-field implementation; all six shared values and encoded spans
agreed. This does not identify discarded production fields or establish historical
playback causality. Issue #253 remains open pending validation and review.

The earlier ground-truth vectors cover the six-field case, with no selected suffix
fields. It was confirmed by importing the official `Transport.so` in the sandbox and calling
`load_transport_file_from_string(...).get_infohash()` while wrapping `hashlib.sha1`.
Ground-truth vectors:
- `tests/vectors/transport-01.bin` → official infohash =
  `50e93529d3eb46a50506b14464185a15292d6e47`
- `tests/vectors/transport-02.bin` → official infohash =
  `685edf209ccfdf88977c0d317e1407baca486067`

The engine also computes `SHA1(entire wrapped transport-file bytes)`, but that is a
separate transport-file hash/cache identifier, not the swarm infohash used in peer
handshakes:
- `tests/vectors/transport-01.bin` → transport-file hash =
  `34df422b80a4bd94ac1e51be9ede60364ec7a7dd`
- `tests/vectors/transport-02.bin` → transport-file hash =
  `ed2c05b3b022e9cc7b7c1ca46d20f10839dc4108`

## content_id — server-assigned

Public catalog content ids are neither the swarm infohash nor `SHA1` of the wrapped
transport. Engine 3.2.11 does not derive them from the broadcaster key. The candidate
key hashes in note 35 remain unmatched, and no local derivation algorithm was recovered.

Two client paths assign or recover an id, and they are not the same protocol:

- **HLS publish and `get-file-info-with-id`.** Confirmed on this build with a local mock
  and no production catalog. The engine `POST`s base64 of the wrapped transport to
  `http://api.torrentstream.net/upload/raw`. A publish adds `publish=1` and the swarm
  infohash. The id is whatever string the JSON response puts in `content_id`. The engine
  copies that field through. `player_id` and `id` in the same object are ignored. With
  the network blocked, the same file reports an infohash and no content id. The id is
  not stored in the transport bytes. See [note 75](notes/75-public-content-id-lifecycle.md).
- **Live BT registration.** `create_transport_file_wrapper(..., create_content_id=...)`
  calls `_update_torrent`, which calls `TSService.send_torrent` (`puttorrent`). The
  response id is the XML tag `id`, saved as `player_id` in the local `ts_players` table
  keyed by checksum or infohash plus developer, affiliate, and zone ids. That path is
  recovered from the 3.2.11 binary and its Python bytecode. It was not executed against
  a mock in note 75, because the live source node exited before it opened a socket.

An offline synthetic probe of the same build found that `TransportFile.dump()` preserves
the raw wrapped bytes, while `get_hash()`, `get_infohash()` and `get_def().get_hash()`
agree on a value different from SHA-1 of those bytes. A live `TransportDescriptorBT` has
no `get_content_id` method. `TorrentDef.get_content_id()` starts as `None`; an explicitly
set synthetic id roundtrips. That stored value is not evidence that the engine computed it.

A provider content id passed to `TorrentDef.create_live` is a third identifier. The
stream-node parser accepts `[A-Za-z0-9_-]+` and requires a 32-hex provider key. It is
not the 40-hex catalog id.

Whether the production catalog accepts an anonymous `upload/raw` or `puttorrent`, and
whether it will later resolve that id through `/gettorrent`, was not tested. Note 75
records the client behavior and the remaining server-side gap.

Outpace-originated broadcasts deliberately use `SHA1(raw wrapped transport bytes)` as
their content id. This convention must not be imposed on public catalog responses.
Content-id resolution is catalog-only by default (plus the daemon's trusted local broadcast
registry); raw-hash BEP-9 fallback requires `OUTPACE_BEP9_CONTENT_ID_FALLBACK=1`.
See [note 63](notes/63-bep9-content-id-policy.md) for the evidence and trust boundaries.

## Single-file VOD metainfo (#80)

The original engine can **export** ordinary bencoded torrent metainfo. Outpace's VOD
resolver accepts that complete exported file, starting at its root dictionary, through
`outpace play <http(s)-metainfo-url> --vod` and the native `/vod/{network}/{id}` routes
with a transport-URL id. URL fetches keep the existing SSRF guard and size cap. Catalog
responses still pass authentication before decoding; a caller-supplied metainfo file
does not acquire catalog provenance or enter the live infohash index.

The supported single-file `info` dictionary contains positive `length` and `piece length`
integers and a nonempty binary `pieces` string of concatenated 20-byte SHA-1 digests. A
multi-file `info` replaces `length` with `files` (see the next section); one carrying both,
or neither, is rejected. Piece length must
be a multiple of the existing 16 KiB request block size and at most 8 MiB. Digest count
must equal `ceil(length / piece length)`; the final piece may be short. Length is bounded
by the signed 64-bit bencode integer range and, together with the digest list and piece
limit, by exact piece geometry. Every downloaded piece is SHA-1 verified before emission.

Swarm identity is **SHA1 of the original encoded `info` byte span**, including its original
key ordering and unknown fields. It never uses dictionary reserialization or the live
transport identity formula. The dedicated decoder accepts unique out-of-order dictionary
keys, rejects duplicate keys at every depth, malformed/noncanonical integers and byte-string
lengths, and trailing data. Input is limited to 1 MiB, nesting to 32 containers, and parsed
values (including dictionary keys) to 65,536.

Optional `announce` and `announce-list` tracker fields are decoded as UTF-8 byte strings
and lists of tiers respectively, with ordered deduplication. At most 128 entries are
accepted, each at most 2,048 bytes, with a nonempty authority, an `http`, `https`, or `udp`
scheme and no ASCII whitespace/control characters. Existing tracker policy still applies
after extraction; decoding does not contact trackers or authorize new network targets.

Encrypted `AceStreamTransport` decoding and live identity remain unchanged. The earlier
synthetic ASCII-wrapped VOD schema (`pieces`, `length`, and geometry at the descriptor
root) remains a historical compatibility path, not a verified original-engine schema.
Original-engine VOD uses the ordinary `info` dictionary described above, implemented
in `metainfo` and `disk_envelope`.
The VOD resolver also accepts the original-disk envelope with the exact eight-byte
marker `01 02 03 04 11 02 65 2e`. Its suffix is AES-128-CBC using a distinct fixed
disk key (raw MD5 of the compiled 59-byte loader argument in engine 3.2.11) and a
zero IV. Total input is capped at 1 MiB before decryption allocation; the suffix
must contain at least one complete 16-byte block. Every PKCS#7 padding byte is
validated, with padding lengths limited to 1 through 16. The unchanged unpadded
bytes pass directly to the strict metainfo decoder above, preserving its limits,
single-file and multi-file rules, original-info identity, and standard BitTorrent handshakes.
Only one envelope layer is accepted. A recognized marker makes any framing,
padding, or metainfo error terminal; alternate markers, nesting, and prefix
scanning are unsupported. Live decoding does not accept this envelope. CBC is
unauthenticated: padding and metainfo validation do not detect every ciphertext
change or establish catalog authenticity. Catalog authentication, URL/tracker
policy, and network defaults are unchanged.

Tracked metainfo vectors are synthetic and carry no content ids or recorded infohashes.
Original-engine exported metainfo and production download/range validation artifacts
remain private; decoder tests alone do not establish original-engine peer interoperability.

### Empirical acceptance (2026-10-22)

The operator validation for #80 used legally unencumbered generated synthetic media.
Engine 3.2.11 created a 1,944-byte original disk descriptor and exported ordinary
metainfo. An independent cold official-engine consumer and the production cold Outpace
CLI each recovered all 2,767,449 source bytes, with all 85 piece hashes matching and
exact source byte equality. Both exported metainfo and the original disk envelope were
validated in production ([PR #260](https://github.com/outpace-stream/outpace-engine/pull/260),
[PR #261](https://github.com/outpace-stream/outpace-engine/pull/261)); the original-disk CLI exited 0
in about six seconds.

A fresh production daemon served a full 200 response, a cross-piece 206 range, a suffix
206 covering the final short piece, and an invalid-range 416, with exact expected
headers and bodies. The full request started cold; the suffix reused downloaded data.
Runs used normal mode, `max_cache_size=0`, internal Docker networking, an explicit
private peer, and process-scoped non-global transport-URL opt-in. Cleanup of run-owned
processes, listeners, containers, and networks was verified.

These results establish single-file schema, download, and byte-range interoperability
with the original engine. Public swarm discovery was not exercised; no public-catalog
or multi-file ground-truth claim is made.

## Multi-file VOD metainfo (#79, native selection stage)

Outpace decodes a multi-file `info.files` list from bare exported metainfo and from the
original disk envelope, through the same strict parser. This follows the ordinary
BitTorrent v1 layout and has been tested with synthetic descriptors. The stock-engine
comparison below covers raw metainfo metadata and session startup.

- `files` is a nonempty list of at most 8,192 dictionaries, in raw order. Each has an
  integer `length` of zero or more and a `path` list of 1 to 64 components.
- Path components are display-only: strict UTF-8, 1 to 255 bytes, no `/`, `\`, NUL or
  other control characters, and never `.` or `..`. They never name anything on disk and
  are not logged or exposed by the native API.
- An optional BEP 47 `attr` byte string marks a padding entry when it contains `p`.
  Padding lengths stay in the byte span.
- Each file's offset is the checked running sum of the lengths before it. The torrent-wide
  length is the sum of every entry, padding included; it must be positive, and the digest
  count must equal `ceil(total / piece length)`.
- Identity is still SHA1 of the original `info` byte span.

The legacy wrapped-descriptor root `files` key stays rejected. Inspection
(`get_media_files`, `analyze_content`) and live entry points keep refusing multi-file
metainfo, so no torrent-wide aggregate is reported as a file size.

The native VOD routes and `outpace play --vod` take an explicit zero-based raw `info.files`
index (`?index=N`, or the `index` URI option). A multi-file torrent without one, a padding
entry, or an index past the end gets a typed refusal; a single-file VOD accepts no index or
`index=0`. One resolved torrent handle serves every file: one admission, one range lock and
one torrent-sized piece store. Selecting a file adds its offset once per opened range; whole
covering pieces are SHA-1 verified before the file's bytes are sliced out of them, and only
those bytes are emitted. With the disk cache, the free-space preflight counts the selected
file's covering pieces minus those already held, once per file.

### Stock-engine observations (2026-11-29)

An offline run of stock Ace Stream 3.2.11 loaded generated BitTorrent v1 torrents through
the `url=` selector, with a loopback file server in the same network-isolated container.
The fixture mixed synthetic media, non-media files and padding. The stock engine reported
SHA-1 of the original `info` bytes and used the zero-based position in `info.files` for
`get_media_files` indexes, counting earlier padding and non-media entries. For the cases
repeated with a community image of the 3.2.17 Android build, the results agreed.

- The listing keeps raw file order and identifies media by final extension, ignoring case.
  A padding entry with a media extension can appear in the stock listing. The native
  Outpace routes refuse padding selections.
- The default listing included `filename` and `index` per file. Full mode also returned
  `infohash`, `type`, `mime`, `transport_type` and `size`. Filenames joined the metainfo path
  components without the torrent root name.
- With several media entries and no `_idx`, the stock playback endpoints returned an M3U
  playlist sorted by filename with raw indexes in the links. An explicit MP4 index started
  a session reporting that index. With one media entry and no index, the session reported
  `selected_file_index: -1`.
- `get_media_files&dump_transport_file=1` added a `transport_file_data` string in the result.
  Standard base64 decoding recovered exactly the supplied single- and multi-file torrent
  bytes. With the flag omitted or set to `0`, the field was absent. The tests used only
  `url=` requests. [Ace Stream API reference](https://docs.acestream.net/developers/api-reference/#get_media_files)

The offline stock sessions yielded no media bytes. Byte-range and playback interoperability,
catalog lookups, and original-engine multi-file disk envelopes remain unverified.

## Implementation note
`acestream-wire` can: (1) compute the official descriptor-derived swarm infohash and the
separate raw transport-file hash; (2) **decode the descriptor**
via AES-128-CBC(fixed key/IV) → PKCS#7 → bencode, exposing `piece_length`,
`chunk_length`, `trackers`, `pubkey`, and (VOD) `pieces`. The AES key/IV must be
embedded as protocol constants. Live integrity uses the RSA `pubkey` + per-piece
source signatures; live piece selection uses the peer `mi` window (see
`notes/11-live-extended-handshake.md`).
