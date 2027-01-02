# 29 — Transport infohash formula cracked

Follow-up to note 28. The precisely scoped blocker was correct: the official engine and
outpace computed different infohashes for the same transport bytes. Root cause: we were
using the engine's **raw transport-file hash**, not its peer-wire **swarm infohash**.

## What cracked it

`pyghidra` is available on this machine, but the faster path was to import the official
`Transport.so` directly inside the Docker sandbox's Python 3.10 runtime. `Transport.so`
normally expects the engine's embedded `ACEStream.*` package namespace, so
`re/harness/import_transport_stub.py` provides permissive stub modules plus real bencode and
utility helpers. With that, this call path works outside the launcher:

```python
Transport.load_transport_file_from_string(raw_transport).get_infohash()
```

Wrapping `Transport.hashlib.sha1` captured both hashes the official module computes:

- `SHA1(raw wrapped transport bytes)` — the cache/transport-file identifier.
- `SHA1(selected descriptor preimage)` — the actual swarm infohash returned by
  `get_infohash()` and used in peer handshakes.

## Actual formula

The originally observed live-BT descriptors had no selected optional suffix fields,
so their official swarm infohash was the following six-field case:

```text
SHA1(bencode([
  ["name",         descriptor["name"]],
  ["authmethod",   descriptor["authmethod"]],
  ["pubkey",       descriptor["pubkey"]],
  ["piece_length", descriptor["piece_length"]],
  ["chunk_length", descriptor["chunk_length"]],
  ["bitrate",      descriptor["bitrate"]],
]))
```

Issue #253 recovered the complete ordered selector through static analysis and a
genuine offline synthetic eight-versus-six reproduction. After the six fields
above, append present `premium`, `commerce`, `provider_key`, `provider_sid`, `access`,
`sharing`, `private`, `license` in that order, preserving raw values even
when zero or empty. (This list used to include `tns`; see the correction below.) Skip absent suffix fields and all unlisted metadata; retain
Outpace's required-six errors. See [the complete contract](../transport-file.md).
The extension is live-only: decoded transport classification keeps legacy wrapped
VOD on its required six-field identity; ordinary metainfo hashing is unchanged.
The synthetic provider fields do not identify discarded production fields or
establish a historical playback cause; #253 remains open.

The order above is engine order, not lexicographic dict order. Example captured preimage for
`transport-02.bin`:

```text
ll4:name13:Synthetic Demo Channelel10:authmethod3:RSAel6:pubkey124:<124 bytes>el12:piece_lengthi131072eel12:chunk_lengthi16384eel7:bitratei100000eee
```

Ground truth:

| Transport | Official swarm infohash | Raw transport-file hash |
|---|---|---|
| `tests/vectors/transport-01.bin` | `50e93529d3eb46a50506b14464185a15292d6e47` | `34df422b80a4bd94ac1e51be9ede60364ec7a7dd` |
| `tests/vectors/transport-02.bin` | `685edf209ccfdf88977c0d317e1407baca486067` | `ed2c05b3b022e9cc7b7c1ca46d20f10839dc4108` |

This also explains the old confusion: the raw hashes were real engine-computed values, but
they identify/cache the transport file. They are not the infohash a peer handshakes,
announces, or discovers under.

## Correction: `tns` is not hashed (#970)

Issue #253 read the selector list from the engine and took every entry as a key that counts.
The list does contain `tns`, between `private` and `license`, but that entry never matches.

Method: the `Transport.so` of engine 3.2.11 was imported in a container with no network,
with stubs for the `ACEStream.*` modules it expects. The stubs supply plain bencode and string
helpers; the descriptor parsing and the hash selection are the engine's. Every input was the
synthetic `synthetic-live-512k.bin` descriptor with keys added. The harness first reproduced
both infohashes in the table above, and the outpace infohash of the unmodified descriptor.

Measured, both through `load_transport_file_from_string` on wrapped bytes and through
`TransportDescriptorBT(0, dict)`, reading the pairs the engine passed to SHA-1:

| Keys added | Result |
|---|---|
| `premium`, `commerce`, `provider_key`, `provider_sid`, `access`, `sharing`, `private` or `license`, one at a time | infohash changes, the key is in the pair list, value kept even when zero or empty |
| `tns` as an integer, string, list or dict | infohash unchanged |
| `tns` with each of the eight keys above, and with all of them | same infohash as without `tns` |
| `cmeter`, with or without `tns` | infohash unchanged, but `get_tns_enabled()` returns the `cmeter` value |
| `tns` with each other key the constructor looks up | infohash unchanged |

The constructor looks up a fixed set of 33 keys and stores only those. `tns` is not one of
them; the engine reads its "tns enabled" property from a key named `cmeter`. In the loaded
module the selector list still says `tns`. Inferred from these two facts: the
selector tests its names against the stored keys, so `tns` is never there and `cmeter` is never
selected. The constructor's numeric first argument (0 to 3) and `set_extra_data` do not
change this, and the loader accepts only container version 2 for this format.

Not tested: `create_transport_file`, the engine's own writer, which needs more of the engine than
the stubs provide, and the DASH and multi-stream descriptor classes.

`synthetic-live-tns.bin` and `synthetic-live-all-optional.bin` in `tests/vectors/transport/`
pin the engine's answers.

## Code changes

- `ace_wire::infohash::infohash_of_transport` now returns the official descriptor-derived
  swarm infohash.
- `ace_wire::infohash::transport_file_hash` preserves `SHA1(raw transport bytes)` for the
  separate cache/transport-file identity.
- `ace_swarm::resolve::stream_info_from_transport` now computes the stream infohash from the
  decoded descriptor, so content-id/`ut_metadata` resolution returns the peer-wire infohash.
- `ace_engine::broadcast::BroadcastRegistry::start_or_resume` now mints B1 broadcasts under
  the official descriptor hash rather than `SHA1(raw transport bytes)`.
- Regression coverage:
  - `ace-wire` vectors assert both official infohashes and raw transport-file hashes.
  - `ace-swarm` resolver fixtures include the six selected fields.
  - B1 broadcast tests assert the minted transport bytes decode and hash consistently under
    the official formula.

## Follow-up

Done in note 30. The official engine now returns outpace's exact infohash for a freshly
minted `url=http://.../broadcast/{name}` transport, so the formula fix is live-verified.
Playback still stays at `prebuf` with `peers=0`; the next blocker is peer discovery / direct
peer injection, not transport hashing.
