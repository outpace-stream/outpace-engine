# Open Resolver Protocol, version 1 (spec)

Status: **draft specification**, issue #613 (epic #610). No implementation ships with
this document. Outpace's client source (#613), relay mode (#614), bundles (#615) and
`key:` names (#616) are built on it.

The protocol turns a **name** into a **descriptor** that the client can check. It is
designed by Outpace but does not depend on it: any project can run a resolver, write a
client, or produce bundles from this document alone. AceStream appears only as one
compatibility namespace (`acestream:`) and one payload media type
(`application/x-acestream-transport`). Nothing in the design rests on AceStream's
catalog.

The key words MUST, MUST NOT, SHOULD, SHOULD NOT and MAY are used as in RFC 2119 and
RFC 8174.

## Contents

1. [Goals and non-goals](#1-goals-and-non-goals)
2. [Names and namespaces](#2-names-and-namespaces)
3. [Records and their encoding](#3-records-and-their-encoding)
4. [Payload media types](#4-payload-media-types)
5. [HTTP API `/v1`](#5-http-api-v1)
6. [Bundle files](#6-bundle-files)
7. [Client behaviour](#7-client-behaviour)
8. [Relay behaviour](#8-relay-behaviour)
9. [Privacy considerations](#9-privacy-considerations)
10. [Security considerations](#10-security-considerations)
11. [Test vectors](#11-test-vectors)
12. [Limits summary](#12-limits-summary)
13. [References](#13-references)

## 1. Goals and non-goals

Goals:

- **Checkable answers.** Each answer carries enough to check it. The check is a hash,
  a publisher signature, or (for compatibility names only) the explicit trust a user
  places in a resolver.
- **One record format everywhere.** The HTTP API, relay caches and bundle files carry
  the same records and run the same checks.
- **Small pointers.** The signed name-to-content pointer fits in a BitTorrent DHT
  mutable item (BEP 44), so a self-certifying name needs no resolver at all.
- **Stream integrity is never delegated.** A resolver chooses which descriptor a client
  receives. It can never weaken how the stream data is checked: every accepted payload
  has an end-to-end integrity anchor ([§4](#4-payload-media-types)).

Non-goals:

- **No directory.** The protocol has no list, search, browse, enumerate, "recent" or
  "popular" operation, in v1 or as an extension. [§5.9](#59-no-enumeration) explains
  why.
- **No project-run service.** The Outpace project publishes no resolver, relay, feed or
  catalog of names. Users run their own, or use one they choose to trust.
- **No content ids in the specification.** Examples and vectors use synthetic keys and
  the placeholder id `0123456789abcdef0123456789abcdef01234567`.
- **No access control on content.** Premium or encrypted AceStream content is out of
  scope; a payload marked protected is rejected ([§4.2](#42-applicationx-acestream-transport)).

Terminology:

| term | meaning |
|---|---|
| name | A string `namespace:body` identifying something a client wants to play ([§2](#2-names-and-namespaces)). |
| payload | The descriptor bytes a player needs to join a stream, for example a wrapped AceStream transport file. |
| content hash | `sha256:<hex>` of the payload bytes. It identifies a content record. |
| record | A content record, pointer record or attestation ([§3](#3-records-and-their-encoding)). |
| record set | A name, the chain of records that binds it to a content hash, and the content record ([§3.6](#36-record-sets-and-chains)). |
| source | Anything a client asks: a resolver URL, a bundle file, the DHT, a local store. |
| resolver | A server implementing [§5](#5-http-api-v1). |
| relay | A resolver whose answers come from its own sources, including other resolvers ([§8](#8-relay-behaviour)). |
| provenance | Which source produced an answer, plus the origin that source claims ([§7.3](#73-provenance)). |

## 2. Names and namespaces

### 2.1 Grammar

```abnf
name       = namespace ":" body
namespace  = ALPHA-LC *15( ALPHA-LC / DIGIT / "-" )
body       = 1*( ALPHA / DIGIT / "-" / "_" / "." / "/" / ":" )
ALPHA-LC   = %x61-7A
HEXDIG-LC  = DIGIT / %x61-66
```

A name is ASCII, at most **256 bytes**, and contains no whitespace, control characters
or percent signs. Each namespace further restricts its body. Names are not URIs:
a client that receives an `acestream://<id>` link or a magnet URI converts it to a
name before resolving.

### 2.2 Normalisation

Normalisation happens once, before any lookup, cache key, comparison or signature
check. Afterwards names are compared byte for byte.

1. The namespace is converted to lowercase ASCII.
2. Bodies defined as hexadecimal are converted to lowercase ASCII.
3. Nothing else is folded. A `key:` label, for example, is never case-folded: an
   uppercase label is invalid, not rewritten ([§2.5](#25-key-self-certifying-names)).
4. A name that does not match its namespace's syntax after steps 1 and 2 is invalid.
   It is rejected, never truncated, trimmed or guessed.

Resolvers return the normalised name in every answer. A client compares that name
with its own normalised name and rejects an answer for any other name.

### 2.3 Trust levels

| namespace | trust level | an answer is checked by | accepted from |
|---|---|---|---|
| `sha256:` | self-checking | SHA-256 of the payload | any source |
| `btih:` | self-checking | swarm identity derived from the payload | any source |
| `key:` | self-certifying | the name owner's ed25519 signature, sequence number and expiry, then SHA-256 of the payload | any source |
| `acestream:` | vouched | nothing in the record binds the name; the answer is as trustworthy as the source that vouches for it | only sources the user configured as trusted for `acestream:` |

Self-checking and self-certifying answers can come from untrusted relays, bundles of
unknown origin, or the DHT. The client's own checks make them safe. A vouched answer
is never made safe by a check: it is only as good as the resolver, attestation key or
bundle signer the user chose ([§7.2](#72-source-chain)).

### 2.4 Content-hash namespaces

#### `sha256:`

- Body: exactly 64 lowercase hex digits (after normalisation), the SHA-256 digest of
  the payload bytes.
- Check: `SHA-256(payload) == body`. The payload must also pass its media type's
  acceptance rules ([§4](#4-payload-media-types)).
- Use: fetching a payload after a pointer or attestation has named its hash, and
  addressing content in caches and bundles. Every content record's `hash` is a
  `sha256:` name.

#### `btih:`

- Body: exactly 40 lowercase hex digits, a BitTorrent v1 infohash of the swarm the
  payload describes.
- Check: the payload's media type must define a `btih` derivation. The client derives
  the infohash from the payload and compares it with the body. A media type with no
  derivation cannot answer a `btih:` name.
- Limits of the binding: the derivation covers only what the swarm identity covers.
  For `application/x-acestream-transport` that is the selected descriptor fields
  (name, auth method, source public key, geometry, bitrate and the optional selector
  fields), not the trackers or other metadata. Two payloads can share an infohash
  and differ in their trackers. Clients treat such unbound fields as hints and apply
  their normal tracker and network policy to them.
- SHA-1 is not collision resistant. A party able to craft colliding descriptors can
  publish two descriptors under one infohash. It cannot alter stream data: the source
  public key is inside the selector, and stream data is checked against it.

#### Adding a content-hash namespace

A new content-hash namespace is added by revising this document. The entry states:

1. the namespace token and its body syntax (fixed length, lowercase hex unless there is
   a strong reason otherwise);
2. what the digest covers: the payload bytes (like `sha256:`), or an identity derived
   from the payload, with the derivation given per media type (like `btih:`);
3. the hash function, which for a namespace that binds payload bytes MUST offer at
   least 128-bit collision resistance;
4. synthetic test vectors.

A namespace whose check is not a deterministic function of the payload is not a
content-hash namespace. Until a namespace is registered here, private experiments
use the `x-` prefix (`x-example:`), and clients reject `x-` names they do not know.

### 2.5 `key:` self-certifying names

```abnf
key-name = "key:" 64HEXDIG-LC [ "/" label ]
label    = ( ALPHA-LC / DIGIT ) *63( ALPHA-LC / DIGIT / "." / "_" / "-" )
```

- The 64 hex digits are the 32-byte ed25519 public key (RFC 8032) of the name owner.
  The key MUST decode to a valid curve point that is not of small order; otherwise the
  name is invalid.
- The label is optional, 1 to 64 bytes, and becomes the BEP 44 `salt` byte for byte.
  A name without a label has an empty salt (the `salt` field is absent from the
  BEP 44 signing input). One key can therefore own many names: `key:<k>`,
  `key:<k>/news`, `key:<k>/sports-2`.
- Only the 64 hex digits are normalised. Labels contain no uppercase letters, so a
  label written with uppercase letters is invalid rather than a second spelling of
  the same name.
- The DHT target for the name is `SHA-1(public key || salt)`, as in BEP 44.
- A name answers with exactly one pointer record ([§3.4](#34-pointer-record)) followed
  by the content record the pointer names. The checking rules are in
  [§7.1](#71-checking-an-answer).

A `key:` name changes owner only if the private key leaks. Key rotation means
publishing under a new name; v1 has no in-band rotation or revocation
([§10](#10-security-considerations)).

### 2.6 `acestream:` compatibility names

```abnf
acestream-name = "acestream:" 40HEXDIG-LC
```

- The body is an AceStream content id, normalised to lowercase hex.
- AceStream content ids are assigned by the AceStream catalog. They are not a hash of
  the transport file, the swarm infohash or the broadcaster key
  ([transport file](transport-file.md#content_id--server-assigned),
  [note 75](notes/75-public-content-id-lifecycle.md)). No check can prove that a
  payload belongs to an `acestream:` name. The namespace is therefore **vouched for**:
  an answer is trusted exactly as much as its source.
- The payload must be `application/x-acestream-transport` and must pass that type's
  acceptance rules, including the source public key requirement
  ([§4.2](#42-applicationx-acestream-transport)). The resolver chooses which stream a
  client joins; it cannot weaken how that stream's data is checked.
- An answer's chain holds zero to four attestations ([§3.5](#35-resolver-attestation)).
  They let an answer stay vouched for when it travels through relays or bundles that
  the client does not trust.
- Some publishers, including Outpace broadcasts, choose content ids equal to SHA-1 of
  the wrapped transport bytes. A client MAY note that such an answer is
  hash-consistent. It MUST NOT treat that as a general rule or require it, because
  catalog ids do not follow it ([note 63](notes/63-bep9-content-id-policy.md)).

### 2.7 Registering a namespace

New namespaces of any trust level are added by revising this document. Each entry
gives its syntax, normalisation, trust level, chain shape (which records may appear
between the name and the content record) and exact checking rules, with synthetic
vectors. A namespace whose name contains a URL or host is never registered: a
resolver never fetches anything a name points to ([§10](#10-security-considerations)).

## 3. Records and their encoding

### 3.1 Encoding choice

Records travel as **JSON objects** (RFC 8259). Every byte string inside them is
**base64**. Every signed or hashed input is a **byte string defined independently of
JSON**:

- a content hash covers the raw payload bytes;
- a pointer signature covers the exact BEP 44 signing input, built from the salt,
  `seq` and the bencoded value `v`;
- an attestation signature covers a domain string and a bencoded dictionary, carried
  as bytes.

The rationale:

- **BEP 44 fixes the pointer's signed form.** A pointer that can live in the DHT must
  be signed over BEP 44's bencode input. Any other signed form would need a second
  signature and a second set of checking rules.
- **No JSON canonicalisation.** Nothing signed is JSON, so implementations never
  canonicalise JSON. Approaches such as JCS are known sources of interoperability bugs
  around numbers, Unicode escapes and key order. A relay may re-serialise JSON freely
  without breaking any signature.
- **Friendly to third parties.** JSON with base64 can be read with `curl` and `jq`, and
  every language has parsers for both. Bencode appears only inside opaque byte strings,
  and only signers and verifiers have to build or parse it.
- **One codec in Outpace.** The workspace already has a bencode encoder and decoder
  (`ace-wire::bencode`), ed25519 (`ed25519-dalek` in `ace-wire`), SHA-256 (`sha2`),
  base64 (`base64ct`) and JSON (`serde_json`). No new dependency is needed. The same
  JSON objects are API answers, relay cache entries and bundle lines.

Costs: base64 adds about 33 % to payload size. Payloads are small: a live AceStream
transport is usually under 2 KiB.

Alternatives considered: bencode everywhere (compact, but awkward for third parties
and for HTTP tooling); CBOR (a new dependency, and still needing canonical encoding
for signatures); canonical JSON (canonicalisation risk, as above).

### 3.2 Common JSON rules

These rules apply to every JSON document in the protocol: API requests and responses,
and bundle lines.

- UTF-8 without a byte order mark. Duplicate member names make the document invalid.
- Nesting depth is at most 8.
- Integers are JSON numbers without fraction or exponent, in the range
  `0 ..= 2^53 - 1`. Other numbers make the document invalid.
- **base64** means RFC 4648 §4 (standard alphabet, `=` padding), with no whitespace or
  line breaks. Decoders reject non-canonical input, such as padding bits that are not
  zero.
- **hex** means lowercase hexadecimal.
- Members not defined here are ignored, so later revisions can add them
  ([§5.8](#58-versioning-and-extensions)). An unknown `type` value for a record is not
  an ignorable member: it makes the chain invalid ([§3.6](#36-record-sets-and-chains)).
- Times are integer Unix seconds (UTC). Checks allow a clock skew of **S = 300
  seconds**.

### 3.3 Content record

```json
{
  "type": "content",
  "hash": "sha256:<64 hex>",
  "media_type": "application/x-acestream-transport",
  "payload": "<base64 payload bytes>"
}
```

| member | rule |
|---|---|
| `type` | `"content"`. |
| `hash` | `sha256:` followed by the hex SHA-256 of the decoded payload. Verifiers recompute it and reject a mismatch. It is present so that caches and bundle readers can index records without hashing every payload. |
| `media_type` | A registered payload media type ([§4](#4-payload-media-types)), compared byte for byte. Parameters (`;…`) are not allowed. |
| `payload` | base64 of the payload bytes, at most **1 MiB** (1,048,576 bytes) decoded. |

A content record is immutable: its identity is its hash. The hash covers the payload
bytes only, so that it matches the hash of the plain file. The media type is bound by
the pointer or attestation that names the content, or by the namespace check
(`btih:`).

### 3.4 Pointer record

A pointer is a signed statement by the owner of a `key:` name: "this name currently
refers to content `h`, version `seq`, until `x`". It follows BEP 44 mutable-item
semantics exactly, so the same bytes can be stored in the BitTorrent DHT.

```json
{
  "type": "pointer",
  "seq": 7,
  "v": "<base64 of the bencoded value>",
  "sig": "<base64 of the 64-byte ed25519 signature>"
}
```

The public key and salt are not repeated in the record. They come from the name
([§2.5](#25-key-self-certifying-names)).

**`v`**, the BEP 44 value, is a canonical bencoded dictionary (keys sorted, no
duplicates, minimal integers, no trailing bytes). It is at most **1000 bytes** encoded,
the BEP 44 limit. A typical value is about 120 bytes.

| key | type | required | meaning |
|---|---|---|---|
| `h` | 32-byte string | yes | SHA-256 of the target payload. The pointer refers to content `sha256:<hex(h)>`. |
| `t` | string, 1–64 bytes | yes | The target's media type. It must equal the content record's `media_type`. |
| `x` | integer | yes | Expiry, in Unix seconds. |
| `b` | 20-byte string | no | A BEP 9 metadata locator: SHA-1 of the payload bytes, for fetching the payload from peers. |
| `i` | 20-byte string | no | A swarm hint: the payload's `btih` infohash, so a client can start peer discovery early. |

Single-letter keys keep the value small. Unknown keys are ignored but remain signed.
Hints (`b`, `i`) are checked when present: once the payload is known, a hint that does
not match it makes the pointer invalid. Note that `ih` is not used: BEP 46 gives that
key a different meaning (a torrent infohash to fetch with BEP 9), and BEP 46 clients
must not mistake these pointers for mutable torrents.

**`seq`** is the BEP 44 sequence number, an integer in `0 ..= 2^53 - 1`. JSON limits
the range; DHT items with a larger `seq` are rejected.

**Signing input**, byte for byte as in BEP 44:

```text
[ "4:salt" <len(salt)> ":" <salt> ]  "3:seqi" <seq> "e1:v" <v>
```

The salt part is omitted when the label is empty. `<len>` and `<seq>` are decimal
ASCII without leading zeros. `<v>` is the bencoded value itself, not a length-prefixed
copy of it. The signature is ed25519 (RFC 8032) over that input, under the name's
public key.

**Replacement.** A publisher replaces a pointer by signing one with a higher `seq`, for
example when a broadcast restarts with a new descriptor and infohash. The name stays
the same. The rules for ordering and expiry are in [§7.1](#71-checking-an-answer).

**In the DHT.** A pointer is stored as a BEP 44 mutable item with `k` = public key,
`salt` = label, `seq`, `v` and `sig` as above. The DHT holds the pointer only: the
payload is fetched by its hash from a resolver (`GET /v1/resolve/sha256:<hex>`), a
bundle, or peers over BEP 9 using the `b` locator. BEP 44 items expire from DHT nodes
after about two hours, so publishers re-put them while the name is in use.

### 3.5 Resolver attestation

An attestation is a resolver's signed statement: "I vouch that vouched-for name `n`
refers to content `h` of type `t` between `i` and `x`". It is optional in v1. It lets
a vouched answer keep its voucher's signature when it travels through untrusted
relays or bundles.

```json
{
  "type": "attestation",
  "key": "<64 hex ed25519 public key>",
  "a": "<base64 of the bencoded attestation>",
  "sig": "<base64 of the 64-byte ed25519 signature>"
}
```

**`a`** is a canonical bencoded dictionary of at most **1024 bytes**:

| key | type | required | meaning |
|---|---|---|---|
| `n` | string | yes | The normalised vouched-for name, for example `acestream:<id>`. |
| `h` | 32-byte string | yes | SHA-256 of the payload. |
| `t` | string | yes | The payload's media type. |
| `i` | integer | yes | Issue time, in Unix seconds. |
| `x` | integer | yes | Expiry, in Unix seconds. `i < x <= i + 2,592,000` (30 days). |
| `o` | string | no | The origin the attester claims for the mapping ([§7.3](#73-provenance)), for example `catalog`. Informational only. |

**Signing input:**

```text
"open-resolver-v1 attestation" 0x00 <a>
```

The domain string keeps an attestation signature from ever being valid as a BEP 44
pointer signature or a bundle signature, and the other way round. Resolvers SHOULD
still use separate keys for attestations and for any `key:` names they own.

A resolver that attests answers lists its keys in `GET /v1/info`
([§5.6](#56-get-v1info)). A key from `/v1/info` is only as trustworthy as the
connection that delivered it. A client that wants attestations to carry trust through
untrusted relays pins the key in its own configuration.

### 3.6 Record sets and chains

A **record set** is the unit that every API answer, cache entry and bundle line carries:

```json
{
  "name": "<normalised name>",
  "chain": [ <pointer or attestation records> ],
  "content": <content record>,
  "provenance": { "origin": "<token>", "hops": 0 }
}
```

The **chain** is the ordered list of records that binds `name` to `content.hash`.
Each namespace fixes the shape of its chain:

| namespace | chain |
|---|---|
| `sha256:`, `btih:` | empty |
| `key:` | exactly one pointer |
| `acestream:` | zero to four attestations, each with a different `key` |

A chain of any other shape, or containing a record with an unknown `type`, makes the
record set invalid. In v1 a pointer always targets a content hash, never another name,
so there is no multi-hop resolution and no possibility of loops. A later revision may
define name-to-name pointers. It would bound their depth to at most 4, and it would
need a new namespace or a new protocol version, because v1 clients reject such chains.

`provenance` is described in [§7.3](#73-provenance). It is not signed, and it never
raises trust.

## 4. Payload media types

### 4.1 Registry and acceptance

Every payload has a media type from this registry. A client accepts a payload only if
it supports the media type and the payload passes **all** of that type's acceptance
rules. An unknown or unsupported media type makes the answer unusable from that source
(it is not a not-found answer). Each entry defines:

1. the exact payload bytes, so that hashes are reproducible;
2. a maximum size, at most 1 MiB;
3. the content-hash derivations it supports (`sha256` always; `btih` and others
   optionally);
4. acceptance rules, including the **end-to-end integrity anchor**: what stream data
   is checked against, independent of the resolver. A format without such an anchor
   cannot be registered;
5. synthetic test vectors.

| media type | status | integrity anchor | derivations |
|---|---|---|---|
| `application/x-acestream-transport` | registered (v1) | live: per-piece source signatures under the descriptor's public key; VOD: SHA-1 piece hashes | `sha256`, `btih` |

New open descriptor formats, for example a future Outpace descriptor that is neither
encrypted nor AceStream-specific, are registered by revising this document with a new
row and section, preferably under a `application/vnd.<project>.<format>` name.
Unregistered experiments use `application/x-<project>-<format>` or `vnd.` names
privately. Clients treat those as unknown unless explicitly configured.

### 4.2 `application/x-acestream-transport`

**Payload bytes.** The complete wrapped transport file, exactly as the AceStream
catalog's `torrent` field carries it after base64 decoding: the 18-byte
`AceStreamTransport` magic, the 2-byte version, then the AES-128-CBC body. It is not the
decrypted descriptor. The format is in [transport file](transport-file.md). The AES
layer uses a fixed public key and IV; it is obfuscation, not confidentiality.

**Maximum size.** 1 MiB, which matches Outpace's existing catalog and transport-URL
limits.

**Derivations.**

- `sha256`: SHA-256 of the payload bytes.
- `btih`: the swarm infohash derived from the decoded descriptor, by the selector rules
  in [transport file § Infohash derivation](transport-file.md#infohash-derivation--validated-corrected-2026-07-01)
  (live descriptors use the fifteen-key selector; legacy wrapped VOD uses the six-field
  selector).
- BEP 9 locator (`b` in pointers): SHA-1 of the payload bytes.

**Acceptance rules.** A payload is accepted only if all of the following hold:

1. it decodes as a transport file (magic, version, valid PKCS#7 padding, one bencoded
   dictionary with no trailing data);
2. its protection field classifies as public; a protected (premium) descriptor is
   rejected;
3. piece and chunk geometry are valid: a chunk length of 16,384 bytes (the AceStream
   wire constant) and a positive piece length that is a multiple of it and at most
   8 MiB;
4. **a live descriptor carries a source public key**: `authmethod` is the byte string
   `RSA`, and `pubkey` is a non-empty byte string of at most 2048 bytes. Live stream
   data is checked against this key piece by piece, so the descriptor alone decides
   which source a client trusts. A live descriptor without one is **never** accepted
   from any source defined by this protocol. Only the AceStream catalog compatibility
   path, which is outside this protocol, has its own rules;
5. a VOD descriptor carries its piece hashes, consistent with its length and piece
   length.

The tracker list and other metadata that the infohash does not cover are hints
([§2.4](#24-content-hash-namespaces)).

## 5. HTTP API `/v1`

### 5.1 Transport and authentication

- Resolvers are reached over **HTTPS**. Plain HTTP is acceptable only to a loopback
  address. Clients MUST NOT send a token over plain HTTP to any other address.
  Terminating TLS in a reverse proxy is fine.
- **Bearer tokens** (RFC 6750): `Authorization: Bearer <token>`, where `<token>` is 16
  to 512 characters of the RFC 6750 `b64token` alphabet. A resolver decides whether to
  require a token; one exposed beyond loopback SHOULD require one.
  - No token, when one is required: `401` with
    `WWW-Authenticate: Bearer realm="open-resolver"`.
  - A token that is invalid or expired: `401` with `error="invalid_token"`.
  - A valid token without permission for the request: `403`.
- Tokens belong to one resolver origin. Clients MUST NOT follow redirects (any `3xx`
  except `304` counts as unavailable), so a token is never sent to another origin.
- Requests and responses use `Content-Type: application/json`. Resolvers MAY compress
  responses when the client sends `Accept-Encoding`. All size limits apply to the
  decoded body, and clients MUST bound decompression.
- Resolvers MUST NOT log names, tokens or payload hashes at default verbosity.

### 5.2 Outcomes

For a valid request about a supported name, a resolver gives **exactly one** of three
outcomes:

| outcome | HTTP | body `status` | meaning |
|---|---|---|---|
| found | `200` | `found` | A record set that passed the resolver's own checks. |
| not found | `404` | `not_found` | **Definitive**: every source the resolver consults answered and none has the name. Includes `negative_ttl`. |
| unavailable | `503` | `unavailable` | The resolver cannot answer definitively now, for example because an upstream timed out or failed. Includes `Retry-After`. |

A resolver that has no answer while one of its sources is unreachable answers `503`,
not `404`. A not-found answer is a promise that asking again before `negative_ttl`
expires will not help.

A resolver never returns a record set that fails the checks a client would run. Data
that fails them (a bad hash, a live descriptor without a source key, an expired
pointer) is treated as absent, and the answer is `404` only if the not-found condition
above holds.

### 5.3 `GET /v1/resolve/{name}`

The path suffix after `/v1/resolve/` is the name. Clients send it unencoded: every
character a name may contain is valid in a path, including `:` and the `/` before a
`key:` label. Resolvers percent-decode the suffix exactly once, then normalise it
([§2.2](#22-normalisation)). v1 defines no query parameters, and resolvers ignore
unknown ones.

**Found (`200`):**

```json
{
  "status": "found",
  "name": "key:<64 hex>/demo",
  "chain": [ { "type": "pointer", "seq": 7, "v": "…", "sig": "…" } ],
  "content": { "type": "content", "hash": "sha256:…", "media_type": "…", "payload": "…" },
  "provenance": { "origin": "publisher", "hops": 1 },
  "ttl": 300,
  "stale": false
}
```

This is a record set ([§3.6](#36-record-sets-and-chains)) plus:

- `status`;
- `ttl`, in `0 ..= 86,400`, how long the answer may be reused;
- `stale` (optional, default `false`): `true` when a relay serves a cached answer because
  its upstream sources failed ([§8](#8-relay-behaviour)).

For a `key:` name, `ttl` MUST NOT exceed the pointer's `x - now`; for an attested
answer, it MUST NOT exceed the earliest attestation `x - now`.

**Not found (`404`):**

```json
{ "status": "not_found", "name": "acestream:0123456789abcdef0123456789abcdef01234567", "negative_ttl": 300 }
```

`negative_ttl` is in `0 ..= 3600`. Clients clamp values outside that range.

**Unavailable (`503`):**

```json
{ "status": "unavailable", "name": "…", "retry_after": 30 }
```

The response also carries a `Retry-After` header with the same number of seconds.

**Headers:**

| outcome | `Cache-Control` | other |
|---|---|---|
| found | `private, max-age=<ttl>`; MAY add `stale-if-error=<seconds>` | `ETag` |
| not found | `private, max-age=<negative_ttl>` | — |
| unavailable | `no-store` | `Retry-After` |
| errors ([§5.7](#57-errors-and-rate-limits)) | `no-store` | as given there |

Answers are `private` because they may depend on the token. The `ETag` is a strong,
opaque validator for the record set, for example a hash of the body. A client
revalidates with `If-None-Match` and the resolver replies `304 Not Modified` with fresh
`Cache-Control`. On a `304`, the client still re-checks pointer and attestation expiry
against the current time.

A `404` or `503` without the JSON body above, such as one produced by a misconfigured
proxy, counts as **unavailable**. Only a well-formed `not_found` body is definitive.

### 5.4 `POST /v1/resolve` (batch)

For starting a playlist and pre-warming a client cache.

Request (at most **16 KiB**):

```json
{ "names": [ "acestream:0123456789abcdef0123456789abcdef01234567", "key:<64 hex>/demo" ] }
```

- 1 to **32** names. Duplicate names after normalisation, invalid names or unsupported
  namespaces reject the whole request with `400`. Clients check `/v1/info` first.
- Response `200`, at most **4 MiB**:

  ```json
  { "results": [ <answer>, <answer> ] }
  ```

  The results are in request order, one per name. Each is a `found`, `not_found` or
  `unavailable` object, exactly as in [§5.3](#53-get-v1resolvename), with
  `retry_after` in place of the header.
- When the body would otherwise exceed 4 MiB, a resolver MAY omit `content` from
  `found` results and give `"content_ref": "sha256:<hex>"` instead. The client fetches
  that hash with `GET /v1/resolve/sha256:<hex>` and checks it as usual.
- Batch answers carry no HTTP caching headers (`Cache-Control: no-store`). Each result's
  `ttl` or `negative_ttl` governs reuse.
- A resolver counts every name in a batch towards its rate limits.

### 5.5 `PUT /v1/records/{name}` (reserved)

Reserved for publishing self-certifying records. It is **not part of v1 conformance**;
#616 implements it. The shape is fixed now so that it never changes the v1 API:

- Only names whose checks need no trust in the sender are accepted, which in v1 means
  only `key:` names. Any other namespace gets `403` with `not_self_certifying`.
- The body is a record set for the name. `content` MAY be omitted when the resolver
  already holds that content hash; otherwise it is required (`409` with
  `content_required`).
- The resolver runs every check in [§7.1](#71-checking-an-answer) on arrival. A
  pointer whose `seq` is lower than the stored one, or equal to it with a different
  `v`, gets `409` with `stale_sequence`. Success is `204`.
- A token is required, and resolvers SHOULD rate-limit writes per token and per key.
- A resolver that does not implement it answers `501` with `not_implemented`, and does
  not list `records-put` in `/v1/info` `features`.

### 5.6 `GET /v1/info`

```json
{
  "protocol": "open-resolver",
  "version": 1,
  "namespaces": ["sha256", "btih", "key", "acestream"],
  "media_types": ["application/x-acestream-transport"],
  "attestation_keys": ["<64 hex ed25519 public key>"],
  "limits": {
    "max_batch_names": 32,
    "max_payload_bytes": 1048576,
    "max_response_bytes": 2097152,
    "max_batch_response_bytes": 4194304
  },
  "features": []
}
```

- `namespaces` and `media_types` list what this resolver answers. A client does not
  send it names in other namespaces.
- `attestation_keys` is empty when the resolver does not attest. It may list more than
  one key during a key rollover.
- `limits` lists this resolver's limits. A resolver MAY lower any limit, but never
  below one batch name, and never raise one above this specification.
- `features` lists optional capabilities by token. v1 defines `records-put`
  ([§5.5](#55-put-v1recordsname-reserved)).
- A resolver MAY serve `/v1/info` without a token. It reveals no names.

### 5.7 Errors and rate limits

Errors have the form `{ "error": { "code": "<token>", "message": "<text>" } }`.
Messages are for humans, and MUST NOT echo tokens. Errors are not outcomes: they mean
the request could not be considered.

| HTTP | `code` | when |
|---|---|---|
| `400` | `invalid_name` | a name fails [§2](#2-names-and-namespaces) |
| `400` | `unsupported_namespace` | valid syntax, but the resolver does not serve the namespace |
| `400` | `invalid_request` | malformed JSON, duplicate batch names, wrong content type |
| `401` | `unauthorized` | missing or invalid token ([§5.1](#51-transport-and-authentication)) |
| `403` | `forbidden`, `not_self_certifying` | token lacks permission; reserved `PUT` on a vouched name |
| `404` | `not_found` (no `status` member) | unknown path; the client treats it as unavailable |
| `409` | `stale_sequence`, `content_required` | reserved `PUT` only |
| `413` | `too_large`, `too_many_names` | request body or batch over the limits |
| `429` | `rate_limited` | rate limit reached |
| `501` | `not_implemented` | reserved endpoint not implemented |

Rate limiting is signalled with `429` and `Retry-After`. Resolvers MAY add the IETF
`RateLimit-Policy` and `RateLimit` headers. Clients treat `429` as **unavailable** for
that source, wait for `Retry-After` (clamped to at most 600 seconds) before asking that
source again, and keep using other sources in the meantime.

How a client maps responses:

| response | the client treats it as |
|---|---|
| `200` `found` that passes [§7.1](#71-checking-an-answer) | found |
| `200` `found` that fails a check | **rejected**: unavailable for the outcome, and reported as a misbehaving source |
| `304` | the cached answer, re-checked for expiry |
| `404` with a valid `not_found` body | not found |
| `400` `unsupported_namespace` | this source does not apply to the name |
| `401`, `403` | unavailable; reported as a configuration error |
| `429`, `503`, any other status, timeouts, TLS or parse errors | unavailable |

### 5.8 Versioning and extensions

- The major version is the path prefix `/v1`, and `version` in `/v1/info`. A
  breaking change uses `/v2`. A resolver may serve several versions side by side.
- Within v1, revisions add only:
  - optional JSON members, which old clients ignore;
  - `features` tokens and the endpoints they announce under `/v1`;
  - namespaces, media types, origin tokens and error codes, through this document's
    registries.

  A v1 client treats an unknown error code by its HTTP status, and an unknown
  namespace or media type as unsupported.
- Private extensions use JSON members, feature tokens and namespaces prefixed with
  `x-`. They MUST NOT change the meaning of any defined member or outcome.
- **Any list, search or enumerate operation is not an allowed extension**, in any
  version ([§5.9](#59-no-enumeration)).

### 5.9 No enumeration

The protocol answers questions about names the client already has. It never offers a
way to discover names: no listing, search, prefix or range queries, "recent",
"popular", sitemaps, or `ETag`s and errors that reveal neighbouring names. Resolvers
MUST NOT expose such an operation under `/v1`, and a client implementation MUST NOT
use one. The reasons:

- **A directory is a catalog.** The point of the design is to remove the single
  catalog, not to create new ones. A resolver that can be enumerated becomes a channel
  list: a target for takedowns and blocking, and a liability for whoever runs it.
  The Outpace project does not run one and does not define one.
- **Privacy.** Enumeration combined with logs would show what a resolver's users watch.
- **Abuse.** Scraping a resolver would turn every private relay into a public mirror,
  with bandwidth costs the operator never agreed to.
- **It is not needed.** Names come from wherever users already get them: a link, a
  playlist, a broadcaster's page. Content hashes and `key:` names are unguessable
  (160 to 256 bits), and an `acestream:` id is a 160-bit server-assigned string, so
  guessing names is not a practical way to enumerate either.

The batch endpoint is bounded (32 names) and counted for rate limits, so it is not an
enumeration channel.

## 6. Bundle files

A bundle is a file of record sets: the same objects the API returns, for offline,
serverless sharing (#615). For example, a user copies a bundle from a machine that
resolved the channels yesterday to one behind a block today.

### 6.1 Layout

A bundle is UTF-8 text made of JSON Lines. Each line ends with a single LF (`0x0A`),
including the last; there are no CRs and no blank lines.

1. **Header**, first line, at most 4 KiB:

   ```json
   {"format":"open-resolver-bundle","version":1,"created":1796083200}
   ```

   `format` and `version` are required. `created` (Unix seconds) is optional and
   informational.
2. **Entries**, zero to 16,384 lines, each a record set ([§3.6](#36-record-sets-and-chains))
   of at most 2 MiB, in any order.
3. **Signature**, optional, and the last line if present:

   ```json
   {"bundle_signature":{"key":"<64 hex ed25519 public key>","sig":"<base64 signature>"}}
   ```

The whole file is at most **64 MiB**. Recommended file extension: `.resolver-bundle`.

### 6.2 Signature

The signature covers every byte before the signature line (the header and all entries,
including their LFs):

```text
message   = "open-resolver-v1 bundle" 0x00 SHA-256(<all bytes before the signature line>)
signature = ed25519_sign(bundle key, message)
```

Hashing first lets a reader verify a large bundle in one streaming pass. Because the
signature line must be last, truncating a signed bundle removes the signature. An
importer that expects a key then rejects the file instead of accepting a prefix of it.

What a signature means: the signer vouches for the bundle's vouched-for entries
(`acestream:` names). Signed or not, self-checking and self-certifying entries are
checked on their own. A signature never makes an entry pass a check it would otherwise
fail.

### 6.3 Reading rules

- A bundle that is malformed in any way is rejected **as a whole**:
  - a bad header, unknown `format` or `version`;
  - a line over its limit, or a file over 64 MiB, or too many entries;
  - invalid JSON or an invalid record set;
  - a duplicate entry name;
  - anything after the signature line;
  - a signature line that fails to verify.

  An importer reports the first problem and stores nothing. A reader that serves
  lookups from the file without importing it (Outpace's `file://` sources) validates the
  whole file in one streaming pass when it opens the file and whenever the file changes.
  It keeps at most an index of entry offsets in memory, and parses only the matching
  entry for each lookup.
- An entry that is well-formed but no longer usable, such as a pointer past its expiry
  or an attestation past `x`, does not invalidate the bundle. That entry simply does
  not answer.
- Each entry is checked exactly as an API answer for its namespace would be
  ([§7.1](#71-checking-an-answer)), at import time and again when it answers.
- Unsigned bundles MAY be accepted. Their vouched entries then carry the provenance
  "unsigned bundle", and implementations SHOULD warn. An importer configured with an
  expected key requires a valid signature by that key.
- Bundles are user data. They are never committed to a repository and never contain
  real identifiers in public fixtures.

## 7. Client behaviour

### 7.1 Checking an answer

A client checks every found answer, whatever its source, before using it. Let `now` be
the current time and `S = 300`.

**All namespaces:**

1. The answer's `name` equals the normalised requested name.
2. `content.payload` decodes, is within the size limit, and
   `content.hash == "sha256:" + hex(SHA-256(payload))`.
3. `content.media_type` is supported, and the payload passes its acceptance rules
   ([§4](#4-payload-media-types)), including the source public key rule for live
   descriptors.
4. The chain has the shape its namespace allows ([§3.6](#36-record-sets-and-chains)).

**`sha256:<d>`:** `content.hash == "sha256:" + d`.

**`btih:<d>`:** the media type defines `btih`, and the infohash derived from the payload
equals `d`.

**`key:<k>[/<label>]`:**

1. Decode `v`: at most 1000 bytes, a canonical bencoded dictionary, with `h` (32 bytes),
   `t` (1–64 bytes) and `x` (integer); `b` and `i`, when present, are 20 bytes.
2. `0 <= seq <= 2^53 - 1`.
3. Build the BEP 44 signing input from salt = label, `seq` and `v`
   ([§3.4](#34-pointer-record)), and verify `sig` under `k`. Use strict verification:
   reject non-canonical encodings and small-order keys, as `verify_strict` does in
   `ed25519-dalek`.
4. `now <= x + S`; otherwise the pointer has expired.
5. `content.hash == "sha256:" + hex(h)` and `content.media_type == t`.
6. If `b` is present, it equals SHA-1 of the payload. If `i` is present, it equals the
   payload's derived `btih`.
7. **Sequence memory.** The client remembers the highest `seq` it has accepted for each
   `key:` name, at least for the life of the process; it SHOULD persist this in a
   bounded store. It rejects a pointer with a lower `seq`. A pointer with an equal `seq`
   but a different `v` is a conflict: the client keeps the one it already holds and
   reports the conflict, which is evidence of key misuse.

**`acestream:<id>`:**

1. Every attestation in the chain must be valid, even when none is required. The client
   decodes `a` (at most 1024 bytes, canonical bencode, the required keys present) and
   checks:
   - `n` equals the name, `h` equals the content hash and `t` equals `media_type`;
   - `i <= now + S`, `now <= x + S` and `i < x <= i + 2,592,000`;
   - the signature verifies over `"open-resolver-v1 attestation" 0x00 a` under `key`.

   An invalid attestation rejects the whole answer.
2. If the user configured attestation keys for this source, at least one attestation
   must be signed by one of those keys. Without configured keys, the answer is vouched
   for by the source itself: the HTTPS resolver, or the bundle signer or importer.
3. The source must be one the user trusts for `acestream:` ([§7.2](#72-source-chain)).

### 7.2 Source chain

A client usually has several sources: resolvers, bundles, the DHT, local stores and,
in AceStream-compatible clients, the AceStream catalog. This section is the
interoperable core of Outpace's chain policy (#612); details such as timings are local
choices.

- **Trust per namespace.** Each source has a trust level for each namespace it serves.
  Any source may answer self-checking and self-certifying names. Only sources the user
  explicitly configured as trusted for a vouched namespace may answer it. A `key:`
  pointer found in the DHT, for example, needs no trust in the DHT; an `acestream:`
  answer from a bundle needs the user to have accepted that bundle as a voucher.
- **Parallel and staggered.** Clients MAY ask sources in parallel with staggered starts,
  in their configured order. The first **acceptable** answer wins: one that passes
  [§7.1](#71-checking-an-answer) and comes from a source trusted for the namespace.
  For `key:` names, a client that already holds a pointer with a higher `seq` keeps
  using it.
- **Combined outcome.** Found if any source gives an acceptable answer. Not found only
  if every applicable source gave a definitive not-found (or does not apply to the
  name). Otherwise unavailable. The combined negative TTL is the smallest negative TTL
  among the sources.
- **Outage memory.** A client remembers, for the whole process, that a source is down
  and for how long (honouring `Retry-After`). It skips or delays that source instead of
  waiting through its timeout on every lookup.
- **Saved copies only after errors.** Cached answers past their `ttl` may be used only
  when every fresh attempt is unavailable ("stale-if-error"). A stale answer never
  outlives its pointer's or attestation's `x`. Content records are immutable, so they
  may be kept longer in a bounded cache, but they answer a name only through a valid
  chain.

### 7.3 Provenance

Every accepted answer is labelled with its provenance:

- the **source** that delivered it: a resolver URL, a bundle file and its signer, the
  DHT, the catalog or a local store;
- the **origin** that source claims, from the record set's `provenance.origin`;
- `hops`, the number of relays the answer passed through, as claimed.

Registered origin tokens:

| token | meaning |
|---|---|
| `catalog` | The mapping came from the AceStream catalog. |
| `publisher` | The name owner's own signature (a `key:` pointer). |
| `operator` | The resolver's operator entered or confirmed the mapping. |
| `bundle` | The answer was imported from a bundle. |
| `dht` | A pointer fetched from the BitTorrent DHT. |
| `peer` | A payload fetched from peers over BEP 9. |
| `unknown` | No claim. |

Clients ignore unknown tokens and treat them as `unknown`.

**Provenance is never promoted.** An answer is stored and used only with the trust of
the source that delivered it. A claimed origin is a label, not a credential. In
particular:

- an `acestream:` answer from a resolver, relay or bundle never enters a store that
  holds only catalog-sourced answers, even when it claims `origin: catalog`. In Outpace
  those are the catalog-only `descriptor_fallback` store and the catalog-provenance
  infohash index ([note 63](notes/63-bep9-content-id-policy.md));
- an answer verified by hash (`btih:`, `sha256:`) does not become a vouched answer for
  any `acestream:` name;
- resolving a name never enables playback by another name. A verified `btih:` answer
  does not, for example, make bare-infohash playback succeed through a catalog-only
  path;
- an imported bundle is its own source, with its own provenance. It is not merged into
  the stores it was exported from.

## 8. Relay behaviour

A relay is a resolver whose answers come from its own source chain, which can include
other relays.

- **Untrusted caches for self-checking and self-certifying names.** A relay passes
  pointers and content records through byte for byte, because it cannot re-sign them.
  It runs the same checks as a client ([§7.1](#71-checking-an-answer)) before caching
  or serving, so it does not spread bad data. Clients still check everything end to
  end and never rely on that.
- **Sequence and expiry.** A relay never serves a pointer older than the highest `seq`
  it has seen for the name, and never serves an expired pointer or attestation, even
  from a stale cache.
- **Vouched names.** A relay vouches for what it serves. It passes upstream
  attestations through unchanged, MAY add its own (up to the chain limit of four), and
  keeps the upstream's `provenance.origin` unchanged, adding 1 to `hops`. It never
  claims an origin its own source did not claim.
- **Outcomes.** Found if any upstream gives an acceptable answer. Not found only if
  every upstream answered definitively (its `negative_ttl` is at most the smallest
  upstream one). Otherwise unavailable, unless a stale cached answer is still within
  every expiry; it is then served with `"stale": true`.
- **Bounded.** The cache is bounded in entries and bytes, and batch fan-out to
  upstreams is bounded and rate-limited.
- **No logs of names.** A relay does not log names, tokens or content hashes at default
  verbosity.
- **No enumeration.** A relay exposes nothing beyond [§5](#5-http-api-v1), and in
  particular no view of its cache.

## 9. Privacy considerations

- **A resolver learns what users want to watch.** Each lookup reveals a name, a time
  and a token, and so a viewing history. Users SHOULD use resolvers they run or trust.
  Clients have **no default resolver** and send names only to sources the user
  configured.
- **Batch and pre-warming reveal more.** A batch exposes a whole playlist at once.
  Clients SHOULD pre-warm only names the user has asked for.
- **Tokens identify users.** Resolvers SHOULD give each user their own token, so that
  one can be revoked, and SHOULD NOT keep per-token lookup logs.
- **DHT lookups are public.** Looking up a `key:` name in the DHT exposes its target
  (`SHA-1(key || salt)`) to the DHT nodes that hold it, along with the client's
  address. The key itself is public, and the target links lookups for the same name.
- **No names in logs.** This applies to resolvers, relays and clients at default
  verbosity.
- **Bundles are personal data.** A bundle shows what its creator watched. Sharing one
  shares that.

## 10. Security considerations

- **What a malicious resolver can do.** For a vouched name, a resolver can point a
  client at a different stream than the name's owner intended. It cannot make the
  client accept forged data inside a stream: payload acceptance requires a source
  public key or piece hashes, and stream data is checked against them. For
  self-checking and self-certifying names, a resolver can only withhold answers, or
  serve an older valid pointer that has not expired and whose `seq` the client has not
  yet seen.
- **Denial.** Any source can lie with "not found" or stay silent. Several independent
  sources and the definitive-not-found rules limit the damage. Clients never cache a
  not-found answer longer than its clamped `negative_ttl`.
- **Rollback.** Sequence memory and pointer expiry bound replay of old pointers. A
  fresh client has no memory, so it can be rolled back to any pointer that has not
  expired. Publishers SHOULD keep expiries short, for example at most a few days for
  live streams.
- **Key compromise.** v1 has no revocation. An attacker holding a `key:` private key
  can publish a pointer with the maximum `seq`. The owner then moves to a new name. A
  future revision may add a signed revocation record.
- **Attestation keys** are trust anchors only when the client pins them. A key learned
  from `/v1/info` over an untrusted relay proves nothing.
- **SHA-1.** It is used only where BitTorrent requires it: `btih` names, BEP 44 DHT
  targets and BEP 9 locators. Every binding between a pointer and content uses
  SHA-256. The limits of `btih` are in [§2.4](#24-content-hash-namespaces).
- **Signature domains.** Pointers, attestations and bundles use distinct signing
  inputs: the BEP 44 buffer starts with `3:seq` or `4:salt`, and the others start with
  their `open-resolver-v1 …` domain strings and a NUL byte. A signature valid in one
  role cannot be replayed in another.
- **Parsing.** Every input is bounded before it is parsed: names, JSON depth, base64
  and bencode lengths, payloads, bodies, batch sizes, bundle lines and files. Bencode
  values must be canonical, and duplicate JSON members or bencode keys are rejected.
  Decompression is bounded.
- **No server-side fetching.** Names never contain URLs, and no namespace makes a
  resolver fetch an address taken from a request. A resolver contacts only its
  configured upstreams, which removes the request-forgery surface that URL-based
  resolution would add.
- **Transport.** HTTPS with Bearer tokens, no redirects, and tokens bound to one origin
  ([§5.1](#51-transport-and-authentication)).
- **The AceStream transport layer.** Its AES encryption uses a fixed public key and
  provides no confidentiality or authenticity. Integrity comes from the content hash,
  the pointer or attestation, and the payload's own source key.

## 11. Test vectors

Every value below is synthetic. Keys come from fixed, obviously synthetic seeds. The
payload is the synthetic transport committed at
[`tests/vectors/catalog/response.xml`](../../tests/vectors/catalog/response.xml)
(name `Synthetic`, pubkey `synthetic-key`, tracker under `example.invalid`). The only
content id is the placeholder. The vectors were computed with a throwaway script. The
BEP 44 signing input it uses reproduces both signatures published in BEP 44's own test
vectors.

### 11.1 Keys

| role | ed25519 seed (32 bytes) | public key |
|---|---|---|
| publisher (`key:` owner) | `01` × 32 | `8a88e3dd7409f195fd52db2d3cba5d72ca6709bf1d94121bf3748801b40f6f5c` |
| resolver (attestations) | `02` × 32 | `8139770ea87d175f56a35466c34c7ecccb8d8a91b4ee37a25df60f5b8fc9b394` |
| bundle signer | `03` × 32 | `ed4928c628d1c2c6eae90338905995612959273a5c63f93636c14614ac8737d1` |

### 11.2 Content record

Payload: 212 bytes.

```text
QWNlU3RyZWFtVHJhbnNwb3J0AAJJPutWVYcu6KpFqotiPEFP0CZtujyCUV/CpGmf8qA6mS6IjO05ydZsUocGWYd7G8ow8gu8YlVHYdKyPFFsCLYNLDipZ0X+NyA0BpKOdYzwlVc5U676ilV4yiI70nr6NSGXugNVcygwvbDxzSRzPuatGChOP/6cISVemkbwA8/z7wDq0jv+Nd3Wstev7V0jrxFMeYonmCcmiAX3x9QUTKSMCi8agTozXTZ9roETqbfDZs7P1cob2OvRbvzPHt0RRfc=
```

| value | result |
|---|---|
| decoded descriptor | `authmethod=RSA`, `bitrate=1000000`, `chunk_length=16384`, `name=Synthetic`, `piece_length=65536`, `pubkey=synthetic-key`, one tracker; live; passes [§4.2](#42-applicationx-acestream-transport) |
| content hash | `sha256:3dbd6d475f06c759de54db58dacd7952f96cdc29287b11367c4a60784e32a079` |
| `btih` derivation | `3fcaa32b32a75d1b1524bdd5bb9120a0f48e534f` |
| BEP 9 locator (SHA-1 of payload) | `6f6c6a3de5d65944cf8328f0ae2059a200d99192`, the fixture's existing `checksum` |

So `GET /v1/resolve/sha256:3dbd6d475f06c759de54db58dacd7952f96cdc29287b11367c4a60784e32a079`
and `GET /v1/resolve/btih:3fcaa32b32a75d1b1524bdd5bb9120a0f48e534f` both answer with
an empty chain and this content record. Uppercase forms of either name normalise to
these.

### 11.3 Pointer record

Name: `key:8a88e3dd7409f195fd52db2d3cba5d72ca6709bf1d94121bf3748801b40f6f5c/demo`,
salt `demo`, `seq` 7, expiry `x` = 1798761600 (2027-01-01T00:00:00Z).

`v` (120 bytes) is the canonical bencoding of
`{b: <20-byte locator>, h: <32-byte hash>, t: "application/x-acestream-transport", x: 1798761600}`:

```text
v (base64)  ZDE6YjIwOm9saj3l1llEz4Mo8K4gWaIA2ZGSMTpoMzI6Pb1tR18Gx1neVNtY2s15Uvls3CkoexE2fEpgeE4yoHkxOnQzMzphcHBsaWNhdGlvbi94LWFjZXN0cmVhbS10cmFuc3BvcnQxOnhpMTc5ODc2MTYwMGVl
signed      "4:salt4:demo3:seqi7e1:v" || v
sig         C58EDP/qZ4b688N58t/R6pIWckiUTmkEo88FuvpPlNuU87Fzfj1xC1LmI1CfZK2yodCkZH+FME8S8YK7K3ndBw==
DHT target  SHA-1(public key || "demo") = 23c824b3a4531d0f2fe8910063fa37ab741a93b1
```

The same `v` signed with other inputs, for the replacement and negative cases:

| case | signature (base64) | expected result |
|---|---|---|
| `seq` 8, salt `demo` | `k6sSb3Kg+Ghcw5Dy/7VZ4I1woodavkXwCfhOBitxGs9oQ0Ti3q1pj4BuJuFThuc8MBqjkrNzLS/SOR7WwOzFBg==` | valid; replaces `seq` 7 |
| `seq` 6, salt `demo` | `AEAJHbX2+PGICxtV5uKPxvFZ1T1v1rs3lO4786j7bYXZ5sE+F5o7oe6LI5msuUo0hJjgLEJRx0i6sHwBaBxVAg==` | valid signature; rejected as stale by a client that has seen `seq` 7 |
| `seq` 7, no salt | `xkH8K/l0TO4ZJd6nAfPohVRcZY3QiINee3Lo2kvaSGfwLnAsqphLZhQzW4TB3T2PRQ7U02TTHTqpfzYh4csIAA==` | valid for `key:8a88…6f5c` (no label) only |

Negative checks against the `seq` 7 record:

- the `seq` 7 signature presented for the unlabelled name, or with `seq` changed to 8
  without re-signing, fails verification;
- evaluated at `now` = 1798761901 (`x + S + 1`), the pointer has expired;
- the same pointer with any payload byte changed fails at the content hash;
- the same pointer with a payload whose SHA-1 differs from `b` (even if a fresh pointer
  were signed for its SHA-256) fails the locator check.

### 11.4 Attestation

Name `acestream:0123456789abcdef0123456789abcdef01234567` (the placeholder), resolver
key from [§11.1](#111-keys), `i` = 1796083200, `x` = 1796688000 (7 days later), `o`
= `catalog`.

`a` (177 bytes) is the canonical bencoding of `{h, i, n, o, t, x}`:

```text
a (base64)  ZDE6aDMyOj29bUdfBsdZ3lTbWNrNeVL5bNwpKHsRNnxKYHhOMqB5MTppaTE3OTYwODMyMDBlMTpuNTA6YWNlc3RyZWFtOjAxMjM0NTY3ODlhYmNkZWYwMTIzNDU2Nzg5YWJjZGVmMDEyMzQ1NjcxOm83OmNhdGFsb2cxOnQzMzphcHBsaWNhdGlvbi94LWFjZXN0cmVhbS10cmFuc3BvcnQxOnhpMTc5NjY4ODAwMGVl
signed      "open-resolver-v1 attestation" 0x00 || a
sig         qBZ6eem3Y4AVp0Atw6kRducFWHAbwQxUSToZVSqqMvjKs40ij6kL0eBUdXD/VdsuN7yODBTkM22yn5fZIFvOCA==
```

Negative checks: the signature fails over `a` without the domain prefix; a client
pinned to a different attestation key rejects the answer; the attestation presented for
any other name fails the `n` check; at `now` = 1796688301 it has expired.

### 11.5 Outcomes

```text
GET /v1/resolve/key:8a88e3dd7409f195fd52db2d3cba5d72ca6709bf1d94121bf3748801b40f6f5c/demo
→ 200, the record set in the bundle below plus "status":"found","ttl":300

GET /v1/resolve/acestream:0123456789abcdef0123456789abcdef01234567   (resolver has no mapping)
→ 404, {"status":"not_found","name":"acestream:0123456789abcdef0123456789abcdef01234567","negative_ttl":300}

GET /v1/resolve/acestream:0123456789abcdef0123456789abcdef01234567   (upstream timed out)
→ 503, Retry-After: 30, {"status":"unavailable","name":"acestream:0123456789abcdef0123456789abcdef01234567","retry_after":30}

GET /v1/resolve/acestream:0123
→ 400, {"error":{"code":"invalid_name","message":"…"}}
```

### 11.6 Bundle

A signed bundle with the two record sets above. Each line ends with LF.

```text
{"format":"open-resolver-bundle","version":1,"created":1796083200}
{"name":"key:8a88e3dd7409f195fd52db2d3cba5d72ca6709bf1d94121bf3748801b40f6f5c/demo","chain":[{"type":"pointer","seq":7,"v":"ZDE6YjIwOm9saj3l1llEz4Mo8K4gWaIA2ZGSMTpoMzI6Pb1tR18Gx1neVNtY2s15Uvls3CkoexE2fEpgeE4yoHkxOnQzMzphcHBsaWNhdGlvbi94LWFjZXN0cmVhbS10cmFuc3BvcnQxOnhpMTc5ODc2MTYwMGVl","sig":"C58EDP/qZ4b688N58t/R6pIWckiUTmkEo88FuvpPlNuU87Fzfj1xC1LmI1CfZK2yodCkZH+FME8S8YK7K3ndBw=="}],"content":{"type":"content","hash":"sha256:3dbd6d475f06c759de54db58dacd7952f96cdc29287b11367c4a60784e32a079","media_type":"application/x-acestream-transport","payload":"QWNlU3RyZWFtVHJhbnNwb3J0AAJJPutWVYcu6KpFqotiPEFP0CZtujyCUV/CpGmf8qA6mS6IjO05ydZsUocGWYd7G8ow8gu8YlVHYdKyPFFsCLYNLDipZ0X+NyA0BpKOdYzwlVc5U676ilV4yiI70nr6NSGXugNVcygwvbDxzSRzPuatGChOP/6cISVemkbwA8/z7wDq0jv+Nd3Wstev7V0jrxFMeYonmCcmiAX3x9QUTKSMCi8agTozXTZ9roETqbfDZs7P1cob2OvRbvzPHt0RRfc="},"provenance":{"origin":"publisher"}}
{"name":"acestream:0123456789abcdef0123456789abcdef01234567","chain":[{"type":"attestation","key":"8139770ea87d175f56a35466c34c7ecccb8d8a91b4ee37a25df60f5b8fc9b394","a":"ZDE6aDMyOj29bUdfBsdZ3lTbWNrNeVL5bNwpKHsRNnxKYHhOMqB5MTppaTE3OTYwODMyMDBlMTpuNTA6YWNlc3RyZWFtOjAxMjM0NTY3ODlhYmNkZWYwMTIzNDU2Nzg5YWJjZGVmMDEyMzQ1NjcxOm83OmNhdGFsb2cxOnQzMzphcHBsaWNhdGlvbi94LWFjZXN0cmVhbS10cmFuc3BvcnQxOnhpMTc5NjY4ODAwMGVl","sig":"qBZ6eem3Y4AVp0Atw6kRducFWHAbwQxUSToZVSqqMvjKs40ij6kL0eBUdXD/VdsuN7yODBTkM22yn5fZIFvOCA=="}],"content":{"type":"content","hash":"sha256:3dbd6d475f06c759de54db58dacd7952f96cdc29287b11367c4a60784e32a079","media_type":"application/x-acestream-transport","payload":"QWNlU3RyZWFtVHJhbnNwb3J0AAJJPutWVYcu6KpFqotiPEFP0CZtujyCUV/CpGmf8qA6mS6IjO05ydZsUocGWYd7G8ow8gu8YlVHYdKyPFFsCLYNLDipZ0X+NyA0BpKOdYzwlVc5U676ilV4yiI70nr6NSGXugNVcygwvbDxzSRzPuatGChOP/6cISVemkbwA8/z7wDq0jv+Nd3Wstev7V0jrxFMeYonmCcmiAX3x9QUTKSMCi8agTozXTZ9roETqbfDZs7P1cob2OvRbvzPHt0RRfc="},"provenance":{"origin":"catalog"}}
{"bundle_signature":{"key":"ed4928c628d1c2c6eae90338905995612959273a5c63f93636c14614ac8737d1","sig":"2DXmgJe/oPAR0qBDp//1Kk9ab4fRmZC59i6DJRSvYnMftsp8Cec7HoPQsuBHIVwTRzJDJe72Fit+DUssq5pSDA=="}}
```

```text
SHA-256(first three lines)  4be2209f38c1cf1705ef7c89be137fcb33a0d9fba9f1379a1395fb12fecd2c7a
```

Negative checks: removing the last entry leaves the signature over different bytes, and
verification fails. Removing the signature line yields an unsigned bundle, which an
importer expecting the bundle key rejects. Any byte after the signature line, or a
second entry named `acestream:0123456789abcdef0123456789abcdef01234567`, rejects the
whole bundle.

Implementations SHOULD turn these vectors into tests (#613, #615, #616). Test fixtures
built from them stay synthetic, and generated bundles are committed only when they
contain nothing but these synthetic values.

## 12. Limits summary

| item | limit |
|---|---|
| name | 256 bytes |
| `key:` label (BEP 44 salt) | 1–64 bytes |
| pointer `v` | 1000 bytes (BEP 44) |
| pointer `seq` | `0 ..= 2^53 - 1` |
| attestation `a` | 1024 bytes; validity at most 30 days |
| attestations per chain | 4 |
| payload | 1 MiB decoded |
| JSON nesting | 8 |
| single response body | 2 MiB |
| batch request | 32 names, 16 KiB |
| batch response | 4 MiB (content may be elided via `content_ref`) |
| `ttl` | `0 ..= 86,400` s |
| `negative_ttl` | `0 ..= 3600` s |
| client wait on `Retry-After` | at most 600 s |
| clock skew `S` | 300 s |
| bundle header line | 4 KiB |
| bundle entry line | 2 MiB |
| bundle entries | 16,384 |
| bundle file | 64 MiB |

## 13. References

- [BEP 5](https://www.bittorrent.org/beps/bep_0005.html): the DHT protocol.
- [BEP 9](https://www.bittorrent.org/beps/bep_0009.html): metadata exchange.
- [BEP 44](https://www.bittorrent.org/beps/bep_0044.html): storing arbitrary data in the DHT (mutable items, `seq`, `salt`, signing input).
- [BEP 46](https://www.bittorrent.org/beps/bep_0046.html): updating torrents through DHT mutable items.
- RFC 2119 and RFC 8174 (requirement keywords), RFC 4648 (base64), RFC 6750 (Bearer tokens), RFC 8032 (ed25519), RFC 8259 (JSON), RFC 9110 and RFC 9111 (HTTP semantics and caching).
- Outpace: [transport file](transport-file.md), notes [45](notes/45-content-id-catalog-resolver.md), [62](notes/62-catalog-response-authentication.md), [63](notes/63-bep9-content-id-policy.md) and [75](notes/75-public-content-id-lifecycle.md).
