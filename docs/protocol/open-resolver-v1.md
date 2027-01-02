# Open Resolver Protocol, version 1 (spec)

Status: **draft specification**, issue #613 (epic #610). Outpace implements the client
side of the HTTP API (`GET /v1/resolve/{name}`, `GET /v1/info`), the record codec and the
checks of §7.1 in its `resolve` crate (#613); bundle files (§6) as a streaming
validator, an index and a writer (#615), with `outpace descriptors export|import` and
`file://` sources; and the server side as a relay (§8) in `outpace serve` (#614). `key:`
names (#616) are built on the same code; the relay publishes them through `PUT` (§5.5) and
looks them up in the DHT itself (#667).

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
7. [Client behaviour](#7-client-behaviour) (7.4: [`key:` names in the DHT](#74-key-names-in-the-dht))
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

The grammar applies to the **normalised** name ([§2.2](#22-normalisation)): a client or
resolver normalises its input first, then checks it against the grammar. A name is ASCII,
at most **256 bytes**, and contains no whitespace, control characters or percent signs. Each namespace further restricts its body. Names are not URIs:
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
| `btih:` | self-checking | swarm identity derived from a live payload | any source |
| `key:` | self-certifying | the name owner's ed25519 signature, sequence number and expiry, then SHA-256 of the payload | any source |
| `acestream:` | vouched | nothing in the record binds the name; the answer is as trustworthy as whoever vouches for it | a source the user trusts for `acestream:`, or any source when the answer carries an attestation by a key the user trusts ([§7.2](#72-source-chain)) |

Self-checking and self-certifying answers can come from untrusted relays, bundles of
unknown origin, or the DHT. The client's own checks make them safe. A vouched answer
is never made safe by a check: it is only as good as the resolver, attestation key or
bundle signer the user chose. [§7.2](#72-source-chain) defines the two ways a user can
trust a voucher: trusting a source, or trusting an attestation key.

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
- Check: the payload's media type must define a `btih` derivation for that payload.
  The client derives the infohash from the payload and compares it with the body. A
  payload with no derivation cannot answer a `btih:` name.
- **Only where the identity covers the integrity anchor.** A media type defines `btih`
  only for payloads whose swarm identity covers everything stream data is checked
  against. For `application/x-acestream-transport` that holds for **live** payloads
  only: the live selector covers the source public key, and every piece is checked
  against that key. It does not hold for wrapped VOD: the legacy VOD selector covers
  name, auth method, public key, geometry and bitrate, but not `pieces`, `length` or
  `premium`, so a source could keep a genuine infohash and substitute its own piece
  hashes. **A VOD payload never answers a `btih:` name.** VOD stays reachable through
  `sha256:`, `key:` and `acestream:` names.
- Limits of the binding: even for live payloads, the identity does not cover trackers
  or other metadata outside the selector. Two payloads can share an infohash and differ
  in their trackers. Clients treat such unbound fields as hints and apply their normal
  tracker and network policy to them.
- SHA-1 is not collision resistant. For a descriptor an honest publisher made, finding
  a second descriptor with the same infohash needs a second preimage, which is not
  feasible. A party that crafts **both** colliding descriptors (a chosen-prefix
  collision) can make one infohash refer to either of them, and so choose which source
  key the stream is checked against. It cannot forge data under a key it does not hold.
  Clients that need a stronger binding use `sha256:` or `key:` names.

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
  an answer is trusted exactly as much as its voucher, either a source the user trusts
  or an attestation key the user trusts ([§7.2](#72-source-chain)).
- The payload must be `application/x-acestream-transport` and must pass that type's
  acceptance rules, including the source public key requirement
  ([§4.2](#42-applicationx-acestream-transport)). The resolver chooses which stream a
  client joins; it cannot weaken how that stream's data is checked.
- An answer's chain holds zero to four attestations ([§3.5](#35-resolver-attestation)).
  When the client trusts one of the attestation keys, the answer stays vouched for even
  when it travels through relays or bundles that the client does not trust. An
  attestation by a key the client does not trust adds nothing.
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
  (`acestream-wire::bencode`), ed25519 (`ed25519-dalek` in `acestream-wire`), SHA-256 (`sha2`),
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
- An object has at most 256 members. Decoders reject a larger object, so unknown
  members cost a client a bounded amount of work.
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
- **Expiry.** A pointer or attestation with expiry `x` is **valid** while
  `now <= x`. It is in the **skew window** while `x < now <= x + S`: it is still
  accepted, but any answer relying on it has `ttl` 0 and is never stored
  ([§5.3](#53-get-v1resolvename)). It has **expired** once `now > x + S`, and is then
  never accepted, served or used, from any source or cache. Every expiry rule in this
  document uses these three terms.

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
| `x` | integer | yes | Expiry, in Unix seconds, at most 30 days ahead ([§7.1](#71-checking-an-answer)). |
| `b` | 20-byte string | no | A peer locator: SHA-1 of the payload bytes. Defined only for media types with a peer retrieval convention; for `application/x-acestream-transport` it is the key of the non-standard AceStream-compatible convention in [§4.2](#42-applicationx-acestream-transport). |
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
`salt` = label, `seq`, `v` and `sig` as above. The DHT holds the pointer only. The
payload is fetched by its hash from a resolver (`GET /v1/resolve/sha256:<hex>`) or a
bundle. For media types that define a peer retrieval convention, it can also come from
peers using the `b` locator; that retrieval is optional and specific to the payload type.
Standard BEP 9 transfers a torrent's info dictionary, not arbitrary payloads, so standard
BEP 9 peers cannot serve a payload. A generic peer protocol for payloads is future work.
BEP 44 items expire from DHT nodes after about two hours, so publishers re-put them
while the name is in use.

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
| `x` | integer | yes | Expiry, in Unix seconds. `i < x <= i + 2,592,000` (30 days). Attestations for live mappings SHOULD use at most 24 hours, which limits replay ([§10](#10-security-considerations)). |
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
connection that delivered it, and a client never trusts a key just because it was
listed there. For attestations to carry trust through untrusted relays and bundles, the
user configures the key as a trusted attester ([§7.2](#72-source-chain)).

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

`provenance` is optional and described in [§7.3](#73-provenance). Its `origin` defaults
to `unknown` and its `hops` to `0`. It is not signed, and it never raises trust.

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
5. optionally, a peer retrieval convention, stated as standard or not;
6. synthetic test vectors.

| media type | status | integrity anchor | derivations |
|---|---|---|---|
| `application/x-acestream-transport` | registered (v1) | live: per-piece RSA source signatures under the descriptor's public key; VOD: SHA-1 piece hashes | `sha256`; `btih` for live payloads only |

New open descriptor formats, for example a future Outpace descriptor that is neither
encrypted nor AceStream-specific, are registered by revising this document with a new
row and section, preferably under a `application/vnd.<project>.<format>` name.
Unregistered experiments use `application/x-<project>-<format>` or `vnd.` names
privately. Clients treat those as unknown unless explicitly configured.

### 4.2 `application/x-acestream-transport`

**Payload bytes.** The complete wrapped transport file, exactly as the AceStream
catalog's `torrent` field carries it after base64 decoding. It is not the decrypted
descriptor. The format is in [transport file](transport-file.md):

1. the 18-byte ASCII magic `AceStreamTransport`;
2. the 2-byte version, which must be `00 02`;
3. a body of one or more 16-byte blocks: AES-128-CBC under the fixed protocol key and
   IV, with PKCS#7 padding (every padding byte checked). The AES layer uses a fixed
   public key; it is obfuscation, not confidentiality;
4. the plaintext is exactly one bencoded dictionary with no trailing bytes: the
   **descriptor**.

**Maximum size.** 1 MiB, which matches Outpace's existing catalog and transport-URL
limits.

**Classification.** The descriptor is classified before any other rule:

| condition | result |
|---|---|
| `type` is the byte string `hls` | **rejected**. An HLS origin descriptor carries a `manifest_url` and no piece geometry. It has no integrity anchor, and accepting it would redirect players to an arbitrary URL. |
| a `files` key is present (any value) | **rejected**: multi-file descriptors are not supported. |
| an `info` key is present (any value) | **rejected**: ordinary metainfo geometry is not carried by this media type (see the VOD note below). |
| no `pieces` key | **live** |
| `pieces` is a non-empty byte string whose length is a multiple of 20 | **VOD** |
| `pieces` is anything else | **invalid** |

**Acceptance rules.** A payload is accepted only if all the rules for its class hold.

For every descriptor:

1. **Protection.** `premium` absent, or the integer `0`, means public. The integer `1`
   means protected, and the payload is rejected (premium content is out of scope). Any
   other value is invalid.
2. **Geometry.** `piece_length` and `chunk_length` are present positive integers.
   `chunk_length` is exactly 16,384 (the AceStream wire constant). `piece_length` is a
   multiple of it and at most 8 MiB (8,388,608).
3. **Swarm identity fields.** `name` is present as a byte string and `bitrate` as an
   integer, and `authmethod` and `pubkey` are present. Together with the geometry these
   are the six fields every swarm identity hashes, live or VOD; a payload without them
   has no infohash and cannot join a swarm, so it is rejected.

For a **live** descriptor, it must carry a **source public key that can verify pieces**:

4. `authmethod` is the byte string `RSA`.
5. `pubkey` is at most 2048 bytes and is a DER-encoded (not BER) X.509
   `SubjectPublicKeyInfo` with no trailing bytes, where:
   - the algorithm OID is `rsaEncryption` (1.2.840.113549.1.1.1);
   - the `subjectPublicKey` bit string holds a DER PKCS#1 `RSAPublicKey`;
   - the modulus `n` is odd and 512 to 8192 bits long;
   - the public exponent `e` is odd, `3 <= e <= 2^33 - 1`, and `e < n`.

   Each piece's source signature is as long as the modulus in bytes. A `pubkey` that
   fails any of these checks is **rejected**, never treated as absent: a player that
   cannot parse the key would otherwise play the stream unsigned, so a junk key would
   silently turn verification off. A live descriptor that fails these rules is never
   accepted from any source defined by this protocol; only the catalog compatibility
   path, which is outside this protocol, has its own rules.

For a **VOD** descriptor:

6. `length` is a positive integer, and the number of 20-byte piece hashes in `pieces`
   equals `ceil(length / piece_length)`.

This root-level `pieces`/`length` layout is the historical synthetic compatibility
schema that Outpace's decoder accepts (`acestream-wire/src/transport.rs`); it is not a
verified original-engine schema. Real engine VOD keeps its geometry in an ordinary
`info` dictionary (`info.length`, `info.pieces`, exported metainfo or the disk envelope
in [transport file](transport-file.md)). This media type does not carry that form: a
descriptor with an `info` key is rejected, so real engine VOD currently fails closed.
A later revision may register exported metainfo as its own media type.

The tracker list and other metadata outside the infohash selector are hints
([§2.4](#24-content-hash-namespaces)).

**Derivations.**

- `sha256`: SHA-256 of the payload bytes.
- `btih`: **live payloads only**. It is the swarm infohash derived from the decoded
  descriptor by the live fourteen-key selector in
  [transport file § Infohash derivation](transport-file.md#infohash-derivation--validated-corrected-2026-07-01).
  A VOD payload has no `btih` derivation in this protocol ([§2.4](#24-content-hash-namespaces)).

**Peer retrieval (non-standard, optional).** AceStream-compatible peers, Outpace
broadcasts among them, use their own convention to serve a wrapped transport.
The key is `SHA-1(payload)`, the pointer's `b` locator. A peer that holds the payload
announces that key on trackers and the DHT as if it were an infohash. On a peer
connection for that key, it sends the payload bytes through the `ut_metadata`
extension message format. The receiver checks `SHA-1` against the key, then the
content hash. This is **not standard BEP 9**: BEP 9 transfers a torrent info
dictionary whose SHA-1 is the infohash, and ordinary BitTorrent peers do not serve
payloads this way. Outpace implements it as its raw-hash metadata path
([note 63](notes/63-bep9-content-id-policy.md)). Clients MAY use it; resolvers and
bundles remain the portable ways to fetch a payload.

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
| unavailable | `503` | `unavailable` | The resolver cannot answer definitively now because it is itself overloaded or shutting down. Includes `Retry-After`. |
| unavailable (relay) | `504` | `unavailable` | A relay works, but its sources gave no answer for this lookup (they failed or timed out). Includes `"reason": "upstream_unavailable"` and `retry_after` 0, no `Retry-After` ([§8](#8-relay-behaviour)). |

A resolver that has no answer while one of its sources is unreachable answers `503`
(`504` for a relay, whose sources are its upstreams), not `404`. A not-found answer is a promise that asking again before `negative_ttl`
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
- `ttl`, in `0 ..= 86,400`, how long the answer may be reused. Clients clamp a larger
  value to 86,400;
- `stale` (optional, default `false`): `true` when a relay serves a cached answer because
  its upstream sources failed ([§8](#8-relay-behaviour)).

For a `key:` name, `ttl` MUST NOT exceed `max(0, x - now)` for the pointer's `x`. For
an attested answer, it MUST NOT exceed `max(0, x - now)` for the earliest attestation
`x`. An answer inside the clock-skew window (`x < now <= x + S`) is still acceptable
([§7.1](#71-checking-an-answer)) but carries `ttl` 0: it may be used for the request
that fetched it and is not cached. Every answer with `ttl` 0 or `"stale": true` follows
the same rule ([§7.2](#72-source-chain)). Past `x + S` it is not served at all.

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

A `503` with `Retry-After` says the resolver itself is overloaded or going away, and a
client remembers it as an outage ([§7.2](#72-source-chain)). A relay that works but whose own
sources gave no answer for this one lookup answers `504` instead, with the same body plus
`"reason": "upstream_unavailable"`, `retry_after` 0 and no `Retry-After` header
([§8](#8-relay-behaviour)). Clients treat a `504` as unavailable for that lookup only.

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
  namespaces reject the whole request with `400`. The error body gives the zero-based
  `index` of the first offending name ([§5.7](#57-errors-and-rate-limits)). Clients
  check `/v1/info` first.
- Response `200`, at most **4 MiB**:

  ```json
  { "results": [ <answer>, <answer> ] }
  ```

  The results are in request order, one per name. Each is a `found`, `not_found` or
  `unavailable` object, exactly as in [§5.3](#53-get-v1resolvename), with
  `retry_after` in place of the header. An `unavailable` result about that name's lookup
  only carries a `reason`: `upstream_unavailable` (as a single `504`), `hop_limit` (as a
  single `508`), `unsupported_namespace` (no source applied to that name, as a single
  `400`; it has no `retry_after`) or `too_large` (left out to keep within the response
  limit; ask for it singly). Such results are never remembered as the resolver being down.
- When the body would otherwise exceed 4 MiB, a resolver MAY omit `content` from
  `found` results and give `"content_ref": "sha256:<hex>"` instead. The client fetches
  that hash with `GET /v1/resolve/sha256:<hex>` and checks it as usual. Only a resolver
  that serves and advertises the `sha256` namespace in `/v1/info` may elide content; one
  that does not must stay within the limit by answering fewer names per request (it
  lowers `max_batch_names`).
- Batch answers carry no HTTP caching headers (`Cache-Control: no-store`). Each result's
  `ttl` or `negative_ttl` governs reuse.
- A resolver counts every name in a batch towards its rate limits.

### 5.5 `PUT /v1/records/{name}`

Publishes a self-certifying record set to a resolver. It is optional: a resolver that
implements it lists `records-put` in `/v1/info` `features` ([§5.6](#56-get-v1info)). One
that does not answers `501` with `not_implemented`.

- The path suffix is the name, sent and decoded as in [§5.3](#53-get-v1resolvename).
  Only names whose checks need no trust in the sender are accepted, which in v1 means only
  `key:` names. Any other supported namespace gets `403` with `not_self_certifying`; an
  invalid name or an unknown namespace gets the `400` of [§5.7](#57-errors-and-rate-limits).
- The body is a record set for that name ([§3.6](#36-record-sets-and-chains)), with
  `Content-Type: application/json`, at most **2 MiB** (the single response limit). A body
  for another name, or that is not a record set, gets `400` with `invalid_request`; a larger
  body gets `413` with `too_large`.
- `content` MAY be omitted when the resolver already holds that content hash, for example
  when the publisher re-signs a pointer to the same content. Otherwise it is required:
  `409` with `content_required`.
- The resolver runs every check in [§7.1](#71-checking-an-answer) on arrival. A record set
  that fails one gets `400` with `invalid_request`. So does a pointer whose `x` is not after
  the resolver's current time: a pointer in its skew window may answer the lookup that
  fetched it, but is never stored.
- A pointer whose `seq` is lower than the one the resolver holds or has accepted for the
  name, or equal to it with a different `v`, gets `409` with `stale_sequence`. Sending the
  pointer it holds again is a refresh, not a conflict.
- Success is `204` with `Cache-Control: no-store`. The resolver then serves the record set
  for the name, with `provenance.origin` `publisher` and `hops` 0, whatever provenance the
  body claimed (provenance is never a credential, [§7.3](#73-provenance)). It keeps it at
  most until the pointer's `x`, in a bounded store from which it MAY evict it earlier, and
  serves it with a `ttl` capped as for any `key:` answer ([§5.3](#53-get-v1resolvename)).
- Writes need the same authentication as lookups ([§5.1](#51-transport-and-authentication)),
  and a resolver that accepts them from beyond loopback MUST require a token. Resolvers
  SHOULD rate-limit writes per token and per key, and answer `429` with `Retry-After` past
  the limit.

A resolver is still an untrusted cache for `key:` names: a client checks a published record
set like any other answer, and the publisher keeps writing its pointers to the DHT
([§7.4](#74-key-names-in-the-dht)), which holds the newest `seq`.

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
  send it names in other namespaces. A resolver that uses `content_ref` lists `sha256`.
  A relay may list `acestream` and still answer `400 unsupported_namespace` for a
  particular lookup, when its only sources for content ids are ones whose answers count
  only with an attestation by a trusted key, and none came with one.
- `attestation_keys` is empty when the resolver does not attest. It may list more than
  one key during a key rollover.
- `limits` lists this resolver's limits. A resolver MAY lower any limit, but never
  below one batch name, and never raise one above this specification.
- `features` lists optional capabilities by token. v1 defines `records-put`
  ([§5.5](#55-put-v1recordsname)).
- A resolver MAY serve `/v1/info` without a token. It reveals no names.

### 5.7 Errors and rate limits

Errors have the form `{ "error": { "code": "<token>", "message": "<text>" } }`.
Messages are for humans, and MUST NOT echo tokens. For a batch request rejected because
of one name, the error object also has `"index": <n>`, the zero-based position of the
first offending name. Errors are not outcomes: they mean the request could not be
considered.

| HTTP | `code` | when |
|---|---|---|
| `400` | `invalid_name` | a name fails [§2](#2-names-and-namespaces) |
| `400` | `unsupported_namespace` | valid syntax, but the resolver does not serve the namespace |
| `400` | `invalid_request` | malformed JSON, duplicate batch names, wrong content type |
| `401` | `unauthorized` | missing or invalid token ([§5.1](#51-transport-and-authentication)) |
| `403` | `forbidden`, `not_self_certifying` | token lacks permission; `PUT` ([§5.5](#55-put-v1recordsname)) of a name that is not self-certifying |
| `404` | `not_found` (no `status` member) | unknown path; the client treats it as unavailable |
| `409` | `stale_sequence`, `content_required` | `PUT` only ([§5.5](#55-put-v1recordsname)) |
| `413` | `too_large`, `too_many_names` | request body or batch over the limits |
| `429` | `rate_limited` | rate limit reached |
| `501` | `not_implemented` | an optional endpoint (`PUT`) not implemented |
| `504` | `upstream_unavailable` (in an `unavailable` body) | a relay's own sources gave no answer for this lookup ([§8](#8-relay-behaviour)) |
| `508` | `loop_detected`, `hop_limit` | a relay received a lookup it had already forwarded, or refuses to forward one that passed too many relays ([§8](#8-relay-behaviour)) |

Rate limiting is signalled with `429` and `Retry-After`. Resolvers MAY add the IETF
`RateLimit-Policy` and `RateLimit` headers. Clients treat `429` as **unavailable** for
that source, wait for `Retry-After` (clamped to at most 600 seconds) before asking that
source again, and keep using other sources in the meantime.

How a client maps responses:

| response | the client treats it as |
|---|---|
| `200` `found` that passes [§7.1](#71-checking-an-answer) | found |
| `200` `found` that fails a check | **rejected**: unavailable for the outcome, and reported as a misbehaving source |
| `200` `found` for a vouched name from a source that does not apply ([§7.2](#72-source-chain)) | ignored; not reported as misbehaviour |
| `304` | the cached answer, re-checked for expiry |
| `404` with a valid `not_found` body | not found |
| `400` `unsupported_namespace` | this source does not apply to the name |
| any answer for a vouched name from a source that does not apply | does not count toward the combined outcome |
| `401`, `403` | unavailable; reported as a configuration error |
| `504`, `508` | unavailable for this lookup only; never remembered as the source being down ([§8](#8-relay-behaviour)) |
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

   `format` and `version` are required. `created` (Unix seconds) is optional, but a
   bundle without it never vouches on its own for an `acestream:` entry (§6.3). A writer
   sets `created` no later than the time any `acestream:` entry it vouches for was
   resolved: re-exporting an entry keeps its original time, never the export time.
2. **Entries**, zero to 16,384 lines, each a record set ([§3.6](#36-record-sets-and-chains))
   of at most 2 MiB, in any order.
3. **Signature**, optional, and the last line if present:

   ```json
   {"bundle_signature":{"key":"<64 hex ed25519 public key>","sig":"<base64 signature>"}}
   ```

   The line is an object whose **only** member is `bundle_signature`, whose value has
   exactly the members `key` and `sig`. Any other member makes the bundle invalid. A
   line with a `bundle_signature` member is never read as an entry.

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

Verification is strict ed25519, as for pointers ([§7.1](#71-checking-an-answer)): the
key must be a canonical encoding of a point that is not of small order.

What a signature means depends on the reader's configuration:

- **With an expected key configured** for the import or file source, the signature must
  verify under that key. The signer then vouches for the bundle's vouched-for entries
  (`acestream:` names), and those entries carry the provenance "bundle signed by
  `<key>`".
- **Without an expected key**, a valid signature proves only that the file is intact.
  Anyone can sign a bundle with a key of their own, so the signature says nothing about
  who made the mappings. The entries carry "unsigned bundle" provenance, exactly as if
  the signature line were absent.

Signed or not, self-checking and self-certifying entries are checked on their own. A
signature never makes an entry pass a check it would otherwise fail. Attestations inside
entries are evaluated independently of the bundle signature ([§7.2](#72-source-chain)).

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
- An entry that is well-formed but no longer usable, such as one whose pointer or
  attestation has expired ([§3.2](#32-common-json-rules)), does not invalidate the
  bundle. That entry simply does not answer. An entry in the skew window still answers,
  with `ttl` 0, and is not copied into any cache.
- Each entry is checked exactly as an API answer for its namespace would be
  ([§7.1](#71-checking-an-answer)), at import time and again when it answers.
- Unsigned bundles, and signed bundles read without an expected key, MAY be accepted.
  Their vouched entries then carry the provenance "unsigned bundle", and implementations
  SHOULD warn. Such entries are usable only if the user trusts that bundle as a source
  for `acestream:`, or if an entry carries an attestation by a key the user trusts.
  Implementations SHOULD NOT trust such a bundle as a source by default: the user opts in
  explicitly (in Outpace, `--trust acestream` or `trust=acestream`).
- A bundle vouches on its own for an `acestream:` entry only while
  `created` ≤ now + 300 s and now ≤ `created` + 30 days (2,592,000 s), the age limit of a
  saved catalog descriptor. Outside that window, or without `created`, the entry is
  treated as expired unless an attestation by a trusted key vouches for it. Self-checking
  and self-certifying entries are unaffected. A writer leaves out entries it could no
  longer vouch for.
- An entry whose checks fail for any reason other than time rejects the bundle, even when
  the entry has also expired: an implementation evaluates every check of every pointer and
  attestation and reports `Expired` only when nothing else is wrong.
- An entry carrying an expired attestation is expired, even from a bundle the user trusts
  for `acestream:` on its own: an attestation states its own validity, and a client never
  serves a set whose attestation it can see has lapsed. Such an entry does not answer; the
  bundle stays valid. A writer that wants the mapping to rest on the bundle alone leaves
  the chain empty.
- Re-importing: an import of a file with the same bytes as an earlier import replaces it,
  in whatever trust mode. Under an expected key, an import replaces the earlier import by
  the same key, and SHOULD refuse one whose `created` is older than the stored bundle's
  unless the user forces it, so a replayed old bundle cannot roll mappings back.
  An importer configured with an expected key requires a valid signature by that key.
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
4. `now <= x + S`, otherwise the pointer has expired; and `x <= now + 2,592,000 + S`,
   otherwise its expiry is too far ahead (at most 30 days, as for attestations). A
   pointer inside the skew window (`x < now <= x + S`) is accepted with `ttl` 0
   ([§5.3](#53-get-v1resolvename)).
5. `content.hash == "sha256:" + hex(h)` and `content.media_type == t`.
6. If `b` is present, the media type defines a peer locator and `b` equals it (SHA-1 of
   the payload for `application/x-acestream-transport`). If `i` is present, the payload
   has a `btih` derivation (for AceStream transports, it is live) and `i` equals it.
7. **Sequence memory.** The client remembers the highest `seq` it has accepted for each
   `key:` name, at least for the life of the process; it SHOULD persist this in a
   bounded store. It rejects a pointer with a lower `seq`. A pointer with an equal `seq`
   but a different `v` is a conflict: the client keeps the one it already holds and
   reports the conflict, which is evidence of key misuse.

**`acestream:<id>`:**

1. Every attestation in the chain must be valid, even one by a key the client does not
   trust. The client decodes `a` (at most 1024 bytes, canonical bencode, the required
   keys present) and checks:
   - `n` equals the name, `h` equals the content hash and `t` equals `media_type`;
   - `i <= now + S`, `now <= x + S` (in the skew window the answer is accepted with
     `ttl` 0, as for pointers) and `i < x <= i + 2,592,000`;
   - `key` is a canonical encoding of a point that is not of small order, and the
     signature verifies strictly over `"open-resolver-v1 attestation" 0x00 a` under it.

   An invalid attestation rejects the whole answer.
2. The answer is vouched for under one of the two trust modes in
   [§7.2](#72-source-chain): it comes from a source trusted for `acestream:` (meeting
   that source's pinned keys, if any), or it carries a valid attestation by a key in the
   client's trusted attester set.
3. **Replay.** For each attestation by a trusted key, whether in the client-wide set
   `K` or in a source's pinned set `K_S`, the client remembers the highest `i` it has
   accepted for the pair (name, attester key). It keeps this at least for the life of
   the process, in a bounded store. An attestation by that key for that name with a
   lower `i` is a replay, and like an invalid attestation (step 1) it rejects the whole
   answer. When several acceptable answers for a name are at hand at once, the client
   prefers the one whose trusted attestation has the highest `i`.

### 7.2 Source chain

A client usually has several sources: resolvers, bundles, the DHT, local stores and,
in AceStream-compatible clients, the AceStream catalog. This section is the
interoperable core of Outpace's chain policy (#612); details such as timings are local
choices.

- **Trust per namespace.** Any source may answer self-checking and self-certifying
  names: a `key:` pointer found in the DHT, for example, needs no trust in the DHT. A
  vouched namespace (`acestream:`) is accepted under one of two trust modes, both
  configured by the user:
  - **Source trust.** The user marks a source (a resolver, or a bundle with or without
    an expected signer key) as trusted for `acestream:`. Its answers are accepted with
    or without attestations. The user MAY also pin a key set `K_S` **for that source**;
    each answer from it must then carry a valid attestation by a key in `K_S`.
  - **Attester trust.** The user configures one **client-wide** set `K` of trusted
    attestation keys. An answer from **any** source, including untrusted relays,
    bundles of unknown origin and sources not trusted for `acestream:`, is accepted
    when it carries a valid attestation by a key in `K`.

  An answer that meets neither mode is not acceptable. Provenance records the delivering
  source and, when an attestation made the answer acceptable, the attester key.
- **Parallel and staggered.** Clients MAY ask sources in parallel with staggered starts,
  in their configured order. The first **acceptable** answer wins: one that passes
  [§7.1](#71-checking-an-answer) and is acceptable under one of the trust modes above.
  For `key:` names, a client that already holds a pointer with a higher `seq` keeps
  using it.
- **Applicable sources.** For a vouched name, a source that is neither trusted for the
  namespace nor delivering an answer with a valid attestation by a trusted key does not
  apply. Its found answer is ignored, not reported as misbehaviour, and its not-found or
  unavailable answer does not count toward the combined outcome. A source that answers
  `400 unsupported_namespace` does not apply either.
- **Combined outcome.** Found if any source gives an acceptable answer. Not found only
  if every applicable source gave a definitive not-found. Otherwise unavailable. With no
  applicable source at all, the outcome is unavailable. The combined negative TTL is the
  smallest negative TTL among the applicable sources.
- **Outage memory.** A client remembers, for the whole process, that a source is down
  and for how long (honouring `Retry-After`). It skips or delays that source instead of
  waiting through its timeout on every lookup. A `504` or `508` is not an outage: a `504`
  says a relay's sources failed for one lookup, and a `508` refuses one lookup whose
  `Open-Resolver-Via` ([§8](#8-relay-behaviour)) its sender controls. Neither is remembered;
  each still counts as unavailable for that lookup.
- **Saved copies only after errors.** A source's cached answers past their `ttl` may be
  used only when no fresh attempt gave an acceptable answer and that source's own fresh
  attempt was unavailable ("stale-if-error"). A definitive not-found from a *different*
  source does not withhold them: it speaks only for that source, and letting it would let
  any one source deny a name that another source vouched for ([§10](#10-security-considerations)). Every cached answer
  records when it was fetched. A stale answer is never used once its pointer or
  attestation has expired ([§3.2](#32-common-json-rules)). A stale vouched answer (`acestream:`) is also limited to the
  smaller of the source's `stale-if-error` value and **7 days** (604,800 seconds) after
  its `ttl` ran out, counted from the fetch time; with no `stale-if-error` value, the
  limit is 7 days. Content records are immutable, so they may be kept longer in a
  bounded cache, but they answer a name only through a valid chain.
- **Never re-store an uncacheable answer.** An answer with `ttl` 0 or `"stale": true` is
  never stored, and never later used as a stale copy, by a client or a relay. Otherwise
  each hop of a relay chain could restart the stale clock. Only a fresh answer with a
  positive `ttl` starts a cache entry, and its fetch time is when that fresh answer
  arrived.

### 7.3 Provenance

Every accepted answer is labelled with its provenance:

- the **source** that delivered it: a resolver URL, a bundle file and its signer, the
  DHT, the catalog or a local store;
- the **attester key**, when an attestation made the answer acceptable
  ([§7.2](#72-source-chain));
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
| `peer` | A payload fetched from peers, through a payload type's peer retrieval convention ([§4.2](#42-applicationx-acestream-transport)). |
| `unknown` | No claim. |

Clients ignore unknown tokens and treat them as `unknown`.

**Provenance is never promoted.** An answer is stored and used only with the trust of
the source that delivered it, or of a trusted attester whose valid attestation it
carries. A claimed origin is a label, not a credential. In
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

### 7.4 `key:` names in the DHT

This section fixes how a pointer travels through the BitTorrent DHT (BEP 44). The record rules
are in [§3.4](#34-pointer-record) and the checks in [§7.1](#71-checking-an-answer); nothing
here relaxes them.

**Lookup.** A client looks the name up with a BEP 44 `get` for the mutable item at
`SHA-1(public key || salt)`, salt = label ([§2.5](#25-key-self-certifying-names)).

1. Every reply is checked as a BEP 44 item first: `k` equals the name's key, `v` is at most
   1000 bytes of canonical bencode, `seq` is not negative, and `sig` verifies strictly over
   the BEP 44 signing input. Replies that fail are ignored (and counted, so a client can tell
   an empty DHT from one serving only bad items).
2. The client keeps the verified item with the highest `seq`. A `seq` above `2^53 - 1` makes
   the pointer invalid ([§3.4](#34-pointer-record)).
3. Lookups are bounded: a time budget, a cap on queries sent and in flight, and an early stop
   once enough nodes returned a verified item at the highest `seq` seen. A client MUST NOT
   send the `get` with a `seq` floor equal to the `seq` it holds when it needs the value
   again: nodes then omit `v`.
4. The pointer alone is then checked (§7.1 `key:` steps 1 to 4). An expired pointer means the
   name is not published now: it is a not-found answer from the DHT, not misbehaviour, unless
   the client still holds an earlier accepted answer for the name that has not expired (step
   5), which it MAY use instead.
5. If the client already accepted a higher `seq` for the name, it keeps using that answer
   while it has not expired ([§7.2](#72-source-chain)), and fetches nothing. Such a held
   answer is a saved copy, not a fresh one: its provenance says so (Outpace reports
   `saved_age_s`), and it is never stored again as fresh.
6. Otherwise the client fetches the content `h` names, within a bounded time (Outpace: 10 s,
   asking every remote source at once), from any source: its own stores, a
   resolver (`GET /v1/resolve/sha256:<hex(h)>`), a bundle, or, for media types with a peer
   retrieval convention, peers under the `b` locator. Each candidate payload is checked
   against `h` before use.
7. The pointer and the content form a record set with origin `dht`
   ([§7.3](#73-provenance)), which passes every §7.1 check, sequence memory included, before
   it is used.

A DHT lookup that finds nothing among nodes that answered is a not-found answer, with no
negative TTL. A DHT the client cannot use at all (no socket, no network path, an outbound proxy
without UDP, no node answering) is unavailable, never not-found.

**Where the DHT sits in a chain.** The publisher writes pointers to the DHT, so it holds the
newest `seq`; resolvers and relays are caches that may lag, and a bundle is a snapshot.
Clients SHOULD therefore start the DHT first, start resolvers after a short stagger (Outpace
uses 3 s, and starts them at once when the DHT lookup ends without an answer), and ask bundles
only once every other source ended without an answer. Sequence memory is shared by every
source, so an older pointer is never used, whichever source delivered it.

**Publishing.** A publisher stores its pointer with a BEP 44 `put` on the nodes closest to the
target that handed out write tokens.

- `seq` MUST increase with every new `v`. Unix time in seconds at signing is RECOMMENDED, as
  BEP 44 suggests, and a publisher SHOULD also store the last `seq` it signed and use
  `max(now, stored + 1)`, so a clock that went back across a restart cannot repeat or lower
  it. If a `put` walk finds a higher `seq` in the DHT, it signs above it and puts again at
  once. A publisher MUST NOT sign while its clock is obviously unset (Outpace refuses any time
  before 2026): the pointer's `x` would already have passed. A label whose `seq` reached
  `2^53 - 1` cannot be published again under that key.
- A `put` walk that finds a different `v` under the `seq` about to be written does not write:
  that is a conflict ([§7.1](#71-checking-an-answer) step 7), and the publisher signs a new
  pointer with a higher `seq` instead.
- BEP 44 nodes drop items after about two hours. A publisher re-puts the same item (the same
  `seq`, `v` and `sig`, which nodes accept as a refresh) well within that, and signs a new
  pointer (new `x`, higher `seq`) before `x` comes close. For live streams, `x` SHOULD be at
  most a few days ahead ([§10](#10-security-considerations)). Outpace re-puts every 45 minutes,
  uses `x` = signing time + 2 days and re-signs once less than a day remains.
- A restarted publisher whose content changed (a new descriptor) signs a pointer to the new
  hash with a higher `seq` at once; the name does not change.
- The publisher's private key is its name: it is stored owner-only and never leaves the
  publisher.

## 8. Relay behaviour

A relay is a resolver whose answers come from its own source chain, which can include
other relays.

- **Untrusted caches for self-checking and self-certifying names.** A relay passes
  pointers and content records through byte for byte, because it cannot re-sign them.
  It runs the same checks as a client ([§7.1](#71-checking-an-answer)) before caching
  or serving, so it does not spread bad data. Clients still check everything end to
  end and never rely on that.
- **`key:` names from the DHT.** A relay MAY look `key:` names up in the DHT itself, as a
  client does ([§7.4](#74-key-names-in-the-dht)), so it answers them with no upstream. Such
  an answer is the relay's own lookup: origin `dht` and `hops` 0. The relay fetches the
  content the pointer names from the same sources a client would, and asks its upstream
  resolvers for it only when the loop guard below lets it forward. A DHT lookup that found
  nothing among nodes that answered counts as a definitive not-found from that source.
  Because a publisher re-signs its pointer when its content changes, a relay SHOULD keep
  such answers only briefly (Outpace: 5 minutes, and 60 seconds for a not-found).
- **Published records.** A relay that implements `PUT` ([§5.5](#55-put-v1recordsname))
  serves a published record set from its cache. Since the DHT may already hold a newer
  pointer, a relay SHOULD treat a published record as fresh only briefly (Outpace: 5
  minutes), then ask its sources again: a higher `seq` from any of them replaces the
  record, and when none has one, the published record answers again until its pointer
  expires. It never answers not-found while it holds an unexpired published record.
- **Sequence and expiry.** A relay never serves a pointer older than the highest `seq`
  it has seen for the name, and never serves an expired pointer or attestation, even
  from a stale cache.
- **Vouched names.** A relay vouches for what it serves. It passes upstream
  attestations through unchanged, MAY add its own (up to the chain limit of four), and
  keeps the upstream's `provenance.origin` unchanged, adding 1 to `hops`. It never
  claims an origin its own source did not claim.
- **Answers from a source outside this protocol.** When the relay's source is not a
  resolver or bundle, for example the AceStream catalog, the relay itself is the voucher.
  It serves a record set with `provenance.origin` naming that source (`catalog`) and
  `hops` 0, and either an empty chain, which a client accepts only under source trust in
  the relay, or an attestation of its own with `o` set to the same origin, which a client
  that trusts the relay's attestation key accepts from any source. It never wraps such an
  answer in another origin. Outpace serves an empty chain by default, and attests every
  `acestream:` answer it serves (whatever its source, for 24 hours) when its operator
  configures an attestation key, except an upstream answer that already carries four
  attestations (the chain limit, [§3.6](#36-record-sets-and-chains)): that one is passed on as
  it came, without the relay's own.
- **Loop prevention.** A relay that forwards a lookup to a resolver sends the request
  header `Open-Resolver-Via` with the comma-separated relay ids it received in that header
  (if any) followed by its own. A relay id is 16 lowercase hex digits chosen at random when
  the relay starts; it identifies nothing beyond that process. A relay that receives a
  lookup whose `Open-Resolver-Via` lists its own id answers `508` with `loop_detected`
  without looking the name up. A relay that receives 4 or more ids, or a malformed value,
  answers from its other sources and its cache without forwarding; when it has no answer
  that way, it answers `508` with `hop_limit` rather than `404` or `503`, because the
  resolvers it skipped might have had the name. A relay whose own lookup ended without an
  answer because an upstream answered `508` answers `508` with `hop_limit` too, so the
  refusal travels back to whoever sent the ids.
- **Loop refusals are not outages.** Whoever sends a lookup chooses its
  `Open-Resolver-Via`, and can forge ids to make any relay down the chain refuse it. So an
  unavailable answer caused by the loop guard or the hop limit, whether a `508` received or
  one given, concerns only that lookup: it counts as that source being unavailable for this
  lookup's stale-if-error, so a saved copy from that source may answer, and no client or
  relay ever records it in its outage memory ([§7.2](#72-source-chain)). A relay treats a
  `508` as a sign of its own misconfiguration only when the header it sent held its own id
  alone, that is when the lookup started with it. A client that is not a relay does not
  send the header, and a resolver that does not forward ignores it.
- **Outcomes.** Found if any upstream gives an acceptable answer. Not found only if
  every upstream answered definitively (its `negative_ttl` is at most the smallest
  upstream one). Otherwise unavailable, unless a stale cached answer is still within
  every expiry and the stale limits of [§7.2](#72-source-chain); it is then served with
  `"stale": true` and `ttl` 0. A relay never caches such an answer from its own
  upstream ([§7.2](#72-source-chain)), so a relay chain cannot extend the stale limit.
- **Whose failure.** An unavailable answer caused by the relay's sources (they failed,
  timed out, refused, rate-limited the relay, or gave answers it could not use) is a
  `504` with `"reason": "upstream_unavailable"` and no `Retry-After`: the relay works, and
  one user's lookup must not make clients skip it for everyone. A relay keeps `503` with
  `Retry-After`, and `429`, for its own overload: its own queue, its rate limit for the
  caller, its own shutdown. It never passes an upstream's `429` or `Retry-After` on; it
  backs off that upstream itself. A relay answers within a bounded time, shorter than a
  client's own request deadline, so its `504` arrives before the client gives up on it.
  A current answer's `Cache-Control` carries the relay's effective `stale-if-error`: the
  delivering source's window, at most 7 days, never past the answer's signed expiry.
- **Fetch times.** A relay records when it fetched each cached answer and measures its
  stale limits from that time, never from when it last served the answer.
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
- **Relay chains.** `Open-Resolver-Via` ([§8](#8-relay-behaviour)) tells an upstream how many
  relays a lookup passed. Its ids are random per relay process and carry no address or
  name, but they do link the lookups one relay forwards while it runs.
- **Cache probes.** A relay's cache is shared by its users. Response time, `ttl`,
  `stale` and found versus not-found can reveal whether another user recently resolved
  a name. Relays SHOULD give tokens only to users who may learn this about each other.
  They MAY add jitter or answer from the cache only for names the same token asked for
  before.
- **Write probes.** On a resolver that implements `PUT`, a `content_required` error
  reveals that the resolver does not hold a content hash, and its absence reveals that it
  does. `PUT` therefore requires a token beyond loopback (a resolver MAY grant write
  permission to only some tokens), and its answers are rate-limited like lookups.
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
- **Rollback.** Sequence memory and pointer expiry bound replay of old pointers. Pointer
  expiry is at most 30 days ahead. A fresh client has no memory, so it can be rolled
  back to any pointer that has not expired. Publishers SHOULD keep expiries short, for
  example at most a few days for live streams.
- **Attestation replay.** Within its validity, an older attestation can be replayed to a
  client that has not yet seen a newer one by the same key, for example after a mapping
  changed. Clients remember the highest `i` per name and attester key and prefer the
  newest attestation, and live mappings SHOULD use an `x` of at most 24 hours. A fresh
  client is still exposed for the remaining validity of any attestation it is shown.
- **DHT rollback.** A lookup stops after a few agreeing replies, so a handful of Sybil nodes
  placed near a name's target (about four in Outpace's case) can end a walk early with an older,
  validly signed pointer. That is a rollback like any other replay: bounded by the old
  pointer's expiry, and by sequence memory for a client that has seen a newer one.
- **Key compromise.** v1 has no revocation. An attacker holding a `key:` private key
  can publish a pointer with the maximum `seq`. The owner then moves to a new name. A
  future revision may add a signed revocation record.
- **Attestation keys** are trust anchors only when the user configures them
  ([§7.2](#72-source-chain)). A key learned from `/v1/info` over an untrusted relay, or a
  key that signs a bundle read without an expected key, proves nothing. Attestation and
  bundle signatures use the same strict ed25519 verification as pointers.
- **SHA-1.** It is used only where BitTorrent or AceStream requires it: `btih` names,
  BEP 44 DHT targets and the AceStream peer locator. Every binding between a pointer or
  attestation and content uses SHA-256. The limits of `btih` are in
  [§2.4](#24-content-hash-namespaces); it is defined only for live payloads, because the
  wrapped VOD identity does not cover piece hashes.
- **Source keys.** A live payload's RSA key must parse and be usable for per-piece
  signature checks ([§4.2](#42-applicationx-acestream-transport)). A key a player cannot
  parse would make it play the stream unsigned, so such payloads are rejected.
- **Peer retrieval.** The AceStream peer convention is optional and non-standard. A
  payload fetched that way passes the same checks as one from any other source.
- **Signature domains.** Pointers, attestations and bundles use distinct signing
  inputs: the BEP 44 buffer starts with `3:seq` or `4:salt`, and the others start with
  their `open-resolver-v1 …` domain strings and a NUL byte. A signature valid in one
  role cannot be replayed in another.
- **Parsing.** Every input is bounded before it is parsed: names, JSON depth, base64
  and bencode lengths, payloads, bodies, batch sizes, bundle lines and files. Bencode
  values must be canonical, and duplicate JSON members or bencode keys are rejected.
  Bencoded `v` and `a` values, unknown keys included, nest at most 8 containers deep.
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

Every value below is synthetic. The ed25519 keys come from fixed, obviously synthetic
seeds. The payload is a synthetic live transport generated for this document: name
`Synthetic`, a 1024-bit RSA source key generated for it, and a tracker under
`example.invalid`. The only content id is the placeholder. The vectors were computed
with a throwaway script. Its BEP 44 signing input reproduces both signatures published
in BEP 44's own test vectors. Outpace's live transport decoder accepts the payload with
a 128-byte piece signature length and derives the same infohash.

Unless a vector says otherwise, it is evaluated at **`now` = 1796083200**
(2026-12-01T00:00:00Z).

### 11.1 Keys

| role | ed25519 seed (32 bytes) | public key |
|---|---|---|
| publisher (`key:` owner) | `01` × 32 | `8a88e3dd7409f195fd52db2d3cba5d72ca6709bf1d94121bf3748801b40f6f5c` |
| resolver (attestations) | `02` × 32 | `8139770ea87d175f56a35466c34c7ecccb8d8a91b4ee37a25df60f5b8fc9b394` |
| bundle signer | `03` × 32 | `ed4928c628d1c2c6eae90338905995612959273a5c63f93636c14614ac8737d1` |

### 11.2 Content record

Payload: 356 bytes.

```text
QWNlU3RyZWFtVHJhbnNwb3J0AAJJPutWVYcu6KpFqotiPEFP0CZtujyCUV/CpGmf8qA6mS6IjO05ydZsUocGWYd7G8ow8gu8YlVHYdKyPFFsCLYNLDipZ0X+NyA0BpKOdYzwlVc5U676ilV4yiI70nr6NSEQR+pRT8QONJiD0rk35XyENYubamu+vBJHyyCBEN3Udyqne2jHH1o3YvlAGP5jd65iQgPY54Shz293ZaBVCsyesFUDFgZM6mpmKIAQPkw/cSWOJYGbWIVNW6eu7spRlF35olRX0FY2gTRm/q/AsitNVoiFK7EGt7KruQEudT9pQUU3dm8zmZKHO5azy2i2/HdhXIRNOhVdBglbPujnUm/hlF0bFWJ/NAh7XAhP/tip5vCe0Y3XG1CILDm53MtR1dibMKNb6KV1m/HIjkQzRwnfjRWe04x88qd2hlR0UxI14YHi3dMB+TZhjkn0SV7T2fI=
```

| value | result |
|---|---|
| decoded descriptor | `authmethod=RSA`, `bitrate=1000000`, `chunk_length=16384`, `name=Synthetic`, `piece_length=65536`, `pubkey` = 162-byte RSA `SubjectPublicKeyInfo` (1024-bit modulus, `e` = 65537), one tracker; no `pieces`, so live; passes [§4.2](#42-applicationx-acestream-transport) |
| content hash | `sha256:a8a2475904ff54d7046d19f6b979dff32654611c5fe425bc8c1a3bfbc4b489ab` |
| `btih` derivation (live) | `428c4ef147d86acbdcc1950c152190a31b023c49` |
| AceStream peer locator (SHA-1 of payload) | `87c82ff192d0bc8f82be57a91ad4765562cbd6fb` |

So `GET /v1/resolve/sha256:a8a2475904ff54d7046d19f6b979dff32654611c5fe425bc8c1a3bfbc4b489ab`
and `GET /v1/resolve/btih:428c4ef147d86acbdcc1950c152190a31b023c49` both answer with
an empty chain and this content record. Uppercase forms of either name normalise to
these.

**Negative: a source key that does not parse.** The synthetic transport in
[`tests/vectors/catalog/response.xml`](../../tests/vectors/catalog/response.xml) has the
same shape, but its `pubkey` is the 13-byte string `synthetic-key`. Its content hash is
`sha256:3dbd6d475f06c759de54db58dacd7952f96cdc29287b11367c4a60784e32a079`. It **fails**
acceptance rule 5 and is rejected for every name, including that `sha256:` name. A
player that ignored rule 5 would treat the stream as unsigned: Outpace's decoder reports
no signature length for it.

### 11.3 Pointer record

Name: `key:8a88e3dd7409f195fd52db2d3cba5d72ca6709bf1d94121bf3748801b40f6f5c/demo`,
salt `demo`, `seq` 7, expiry `x` = 1796688000 (`now` + 7 days).

`v` (120 bytes) is the canonical bencoding of
`{b: <20-byte locator>, h: <32-byte hash>, t: "application/x-acestream-transport", x: 1796688000}`:

```text
v (base64)  ZDE6YjIwOofIL/GS0LyPgr5XqRrUdlViy9b7MTpoMzI6qKJHWQT/VNcEbRn2uXnf8yZUYRxf5CW8jBo7+8S0iasxOnQzMzphcHBsaWNhdGlvbi94LWFjZXN0cmVhbS10cmFuc3BvcnQxOnhpMTc5NjY4ODAwMGVl
signed      "4:salt4:demo3:seqi7e1:v" || v
sig         C468BJQa1i7l8XP6ArHDgVmpvERer56bS2Ra7z2baqxbLHbL2dQOKShbHETSAEwc7GtOpAfamPf7u1sKxe18AA==
DHT target  SHA-1(public key || "demo") = 23c824b3a4531d0f2fe8910063fa37ab741a93b1
```

The same `v` signed with other inputs, for the replacement and negative cases:

| case | signature (base64) | expected result |
|---|---|---|
| `seq` 8, salt `demo` | `8ctxtF969Fr7AIVshSj/qb6eQmr2Z2fhgkGFB9jBFeHKN+2ZbWgFj65TfHZ52Y4zKOgx3UK0siKkmOYAobuoBg==` | valid; replaces `seq` 7 |
| `seq` 6, salt `demo` | `bnuFq64WiqqhxNf2B6RTXSFlww7/aWY8nW6nvCggoWw/pzRywJYrqsjjZWpoBaUde7sM1ubZX7s95Jnsjs1RDA==` | valid signature; rejected as stale by a client that has seen `seq` 7 |
| `seq` 7, no salt | `togdKTzPO5EkMIxl5dRCAY50R4hADlC9p2u8/jYVdiTsSmmbI5XxU6OOSgJsgGPSeB0Kn1ubgCrg+Bqw70S5Dg==` | valid for `key:8a88…6f5c` (no label) only |

**Expiry too far ahead.** `seq` 9 with `x` = 1798761600 (`now` + 31 days):

```text
v (base64)  ZDE6YjIwOofIL/GS0LyPgr5XqRrUdlViy9b7MTpoMzI6qKJHWQT/VNcEbRn2uXnf8yZUYRxf5CW8jBo7+8S0iasxOnQzMzphcHBsaWNhdGlvbi94LWFjZXN0cmVhbS10cmFuc3BvcnQxOnhpMTc5ODc2MTYwMGVl
signed      "4:salt4:demo3:seqi9e1:v" || v
sig         flnNdpAb85IdIBsXMKiWkYXWI+1XOcgZf3QtmC1mmUeV+zd31UPIFuwzoJyJNFJKCQItb/Up8I6qk3JUJevtDA==
```

The signature is valid, but `x > now + 2,592,000 + S`, so the pointer is rejected.

Other checks against the `seq` 7 record:

- the `seq` 7 signature presented for the unlabelled name, or with `seq` changed to 8
  without re-signing, fails verification;
- at `now` = 1796688001 (`x + 1`, inside the skew window) the pointer is accepted with
  `ttl` 0; at `now` = 1796688301 (`x + S + 1`) it has expired;
- the same pointer with any payload byte changed fails at the content hash;
- the same pointer with a payload whose SHA-1 differs from `b` (even if a fresh pointer
  were signed for its SHA-256) fails the locator check.

### 11.4 Attestation

Name `acestream:0123456789abcdef0123456789abcdef01234567` (the placeholder), resolver
key from [§11.1](#111-keys), `i` = 1796083200, `x` = 1796169600 (24 hours later), `o`
= `catalog`.

`a` (177 bytes) is the canonical bencoding of `{h, i, n, o, t, x}`:

```text
a (base64)  ZDE6aDMyOqiiR1kE/1TXBG0Z9rl53/MmVGEcX+QlvIwaO/vEtImrMTppaTE3OTYwODMyMDBlMTpuNTA6YWNlc3RyZWFtOjAxMjM0NTY3ODlhYmNkZWYwMTIzNDU2Nzg5YWJjZGVmMDEyMzQ1NjcxOm83OmNhdGFsb2cxOnQzMzphcHBsaWNhdGlvbi94LWFjZXN0cmVhbS10cmFuc3BvcnQxOnhpMTc5NjE2OTYwMGVl
signed      "open-resolver-v1 attestation" 0x00 || a
sig         GB066+6dgfBdQyTRqrjZgofIS0SIFIbIPIr7MBfJsmN/VU6i6q8GJneVVCbrXKw1joKrKCOdqCcxN/kPjVEtCw==
```

**Replay.** An older attestation by the same key for the same name and content, with
`i` = 1796079600 (an hour earlier) and `x` = 1796166000:

```text
a (base64)  ZDE6aDMyOqiiR1kE/1TXBG0Z9rl53/MmVGEcX+QlvIwaO/vEtImrMTppaTE3OTYwNzk2MDBlMTpuNTA6YWNlc3RyZWFtOjAxMjM0NTY3ODlhYmNkZWYwMTIzNDU2Nzg5YWJjZGVmMDEyMzQ1NjcxOm83OmNhdGFsb2cxOnQzMzphcHBsaWNhdGlvbi94LWFjZXN0cmVhbS10cmFuc3BvcnQxOnhpMTc5NjE2NjAwMGVl
sig         Rp63dLxULV5pzb3CU3ndcvGVGKdGm+DQ+0XOZoVVQF0VFDdNvQHb2BMyJuevqVWt1C+TD+HYdOzV84274bghCQ==
```

It is valid on its own. A client that trusts the resolver key and has already accepted
the `i` = 1796083200 attestation rejects it as older.

Other checks:

- the signature fails over `a` without the domain prefix;
- a client whose trusted attester set holds a different key accepts the answer only
  from a source it trusts for `acestream:` (source trust), and rejects it from an
  untrusted relay;
- the attestation presented for any other name fails the `n` check;
- at `now` = 1796169601 (`x + 1`, inside the skew window) the answer is accepted with
  `ttl` 0; at `now` = 1796169901 (`x + S + 1`) it has expired.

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

POST /v1/resolve  {"names":["sha256:a8a2475904ff54d7046d19f6b979dff32654611c5fe425bc8c1a3bfbc4b489ab","x-example:1"]}
→ 400, {"error":{"code":"unsupported_namespace","message":"…","index":1}}
```

### 11.6 Bundle

A signed bundle with the two record sets above. Each line ends with LF.

```text
{"format":"open-resolver-bundle","version":1,"created":1796083200}
{"name":"key:8a88e3dd7409f195fd52db2d3cba5d72ca6709bf1d94121bf3748801b40f6f5c/demo","chain":[{"type":"pointer","seq":7,"v":"ZDE6YjIwOofIL/GS0LyPgr5XqRrUdlViy9b7MTpoMzI6qKJHWQT/VNcEbRn2uXnf8yZUYRxf5CW8jBo7+8S0iasxOnQzMzphcHBsaWNhdGlvbi94LWFjZXN0cmVhbS10cmFuc3BvcnQxOnhpMTc5NjY4ODAwMGVl","sig":"C468BJQa1i7l8XP6ArHDgVmpvERer56bS2Ra7z2baqxbLHbL2dQOKShbHETSAEwc7GtOpAfamPf7u1sKxe18AA=="}],"content":{"type":"content","hash":"sha256:a8a2475904ff54d7046d19f6b979dff32654611c5fe425bc8c1a3bfbc4b489ab","media_type":"application/x-acestream-transport","payload":"QWNlU3RyZWFtVHJhbnNwb3J0AAJJPutWVYcu6KpFqotiPEFP0CZtujyCUV/CpGmf8qA6mS6IjO05ydZsUocGWYd7G8ow8gu8YlVHYdKyPFFsCLYNLDipZ0X+NyA0BpKOdYzwlVc5U676ilV4yiI70nr6NSEQR+pRT8QONJiD0rk35XyENYubamu+vBJHyyCBEN3Udyqne2jHH1o3YvlAGP5jd65iQgPY54Shz293ZaBVCsyesFUDFgZM6mpmKIAQPkw/cSWOJYGbWIVNW6eu7spRlF35olRX0FY2gTRm/q/AsitNVoiFK7EGt7KruQEudT9pQUU3dm8zmZKHO5azy2i2/HdhXIRNOhVdBglbPujnUm/hlF0bFWJ/NAh7XAhP/tip5vCe0Y3XG1CILDm53MtR1dibMKNb6KV1m/HIjkQzRwnfjRWe04x88qd2hlR0UxI14YHi3dMB+TZhjkn0SV7T2fI="},"provenance":{"origin":"publisher","hops":0}}
{"name":"acestream:0123456789abcdef0123456789abcdef01234567","chain":[{"type":"attestation","key":"8139770ea87d175f56a35466c34c7ecccb8d8a91b4ee37a25df60f5b8fc9b394","a":"ZDE6aDMyOqiiR1kE/1TXBG0Z9rl53/MmVGEcX+QlvIwaO/vEtImrMTppaTE3OTYwODMyMDBlMTpuNTA6YWNlc3RyZWFtOjAxMjM0NTY3ODlhYmNkZWYwMTIzNDU2Nzg5YWJjZGVmMDEyMzQ1NjcxOm83OmNhdGFsb2cxOnQzMzphcHBsaWNhdGlvbi94LWFjZXN0cmVhbS10cmFuc3BvcnQxOnhpMTc5NjE2OTYwMGVl","sig":"GB066+6dgfBdQyTRqrjZgofIS0SIFIbIPIr7MBfJsmN/VU6i6q8GJneVVCbrXKw1joKrKCOdqCcxN/kPjVEtCw=="}],"content":{"type":"content","hash":"sha256:a8a2475904ff54d7046d19f6b979dff32654611c5fe425bc8c1a3bfbc4b489ab","media_type":"application/x-acestream-transport","payload":"QWNlU3RyZWFtVHJhbnNwb3J0AAJJPutWVYcu6KpFqotiPEFP0CZtujyCUV/CpGmf8qA6mS6IjO05ydZsUocGWYd7G8ow8gu8YlVHYdKyPFFsCLYNLDipZ0X+NyA0BpKOdYzwlVc5U676ilV4yiI70nr6NSEQR+pRT8QONJiD0rk35XyENYubamu+vBJHyyCBEN3Udyqne2jHH1o3YvlAGP5jd65iQgPY54Shz293ZaBVCsyesFUDFgZM6mpmKIAQPkw/cSWOJYGbWIVNW6eu7spRlF35olRX0FY2gTRm/q/AsitNVoiFK7EGt7KruQEudT9pQUU3dm8zmZKHO5azy2i2/HdhXIRNOhVdBglbPujnUm/hlF0bFWJ/NAh7XAhP/tip5vCe0Y3XG1CILDm53MtR1dibMKNb6KV1m/HIjkQzRwnfjRWe04x88qd2hlR0UxI14YHi3dMB+TZhjkn0SV7T2fI="},"provenance":{"origin":"catalog","hops":0}}
{"bundle_signature":{"key":"ed4928c628d1c2c6eae90338905995612959273a5c63f93636c14614ac8737d1","sig":"vk8B7Ar5zSDYCvVA6aIDvFCokDey9bOwwkjpwVnobXvRuPvqVnzOn9oOUr+SCmXs1ETR1mhk0xMvrpVXNKH1Cw=="}}
```

```text
SHA-256(first three lines)  07f29b872a3a2ab59ad63eb30262e9cccbd9584159bf8232cf1bb310f9f0fc4d
```

Read with the bundle signer's key configured as the expected key, the `acestream:`
entry is vouched for as "bundle signed by `ed4928c6…37d1`". Read without an expected
key, the signature still verifies but proves only integrity, and the entry has
"unsigned bundle" provenance ([§6.2](#62-signature)). The header's `created` is the
vector `now`, so the bundle vouches on its own for that entry until `now` + 30 days
([§6.3](#63-reading-rules)); the entry's attestation expires sooner, a day after `now`.

Negative checks: removing the last entry leaves the signature over different bytes, and
verification fails. Removing the signature line yields an unsigned bundle, which an
importer expecting the bundle key rejects. Any byte after the signature line, an extra
member in the signature line, or a second entry named
`acestream:0123456789abcdef0123456789abcdef01234567` rejects the whole bundle.

**Sequence files.** `tests/vectors/open-resolver/key-demo-seq6.json` and `key-demo-seq8.json`
are the [§11.3](#113-pointer-record) record set with the `seq` 6 and `seq` 8 signatures. Each
verifies on its own. Checked in the order 7, 6, 8, 7 by one client: 7 is accepted, 6 is
rejected as older, 8 replaces 7, and 7 is then rejected as older. A different `v` signed under
`seq` 8 by the same key is then a conflict, and the `seq` 8 pointer stays in use. Signing the
§11.3 `v` with the publisher seed reproduces each signature byte for byte (ed25519 is
deterministic), so the vectors also test a signer.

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
| pointer expiry `x` | at most 30 days (2,592,000 s) ahead, plus `S` |
| DHT `get` for a `key:` name | bounded in time and queries (Outpace: 8 s for the pointer, the walk's query cap, stop after 4 agreeing replies) |
| fetching the content a DHT pointer names | bounded (Outpace: 10 s, all remote sources at once) |
| DHT republish | well within the ~2 h BEP 44 item lifetime (Outpace: every 45 min) |
| `PUT` body | 2 MiB (one record set) |
| `PUT` writes | rate-limited per token and per key (Outpace: 4 lookups' worth of the token's budget each, and 30 per minute per key) |
| a published record | kept at most until its pointer's `x`, in the relay's bounded cache (Outpace: fresh for 5 min, then the relay asks its sources again) |
| attestation `a` | 1024 bytes; validity at most 30 days; SHOULD be at most 24 hours for live mappings |
| attestations per chain | 4 |
| bencode nesting in `v` and `a` | 8 |
| payload | 1 MiB decoded |
| live source key (`pubkey`) | 2048 bytes; RSA modulus 512–8192 bits |
| JSON nesting | 8 |
| JSON object members | 256 |
| single response body | 2 MiB |
| batch request | 32 names, 16 KiB |
| batch response | 4 MiB (only a resolver that serves `sha256` may elide content via `content_ref`) |
| `ttl` | `0 ..= 86,400` s, and at most `max(0, x - now)` for pointers and attestations |
| `negative_ttl` | `0 ..= 3600` s |
| stale use of an `acestream:` answer | the smaller of `stale-if-error` and 7 days after `ttl` ran out, never once expired (`now > x + S`) |
| client wait on `Retry-After` | at most 600 s |
| clock skew `S` | 300 s |
| bundle header line | 4 KiB |
| bundle entry line | 2 MiB |
| bundle entries | 16,384 |
| bundle file | 64 MiB |
| bundle vouching on its own for `acestream:` | 30 days after `created`, plus `S` before it |

## 13. References

- [BEP 5](https://www.bittorrent.org/beps/bep_0005.html): the DHT protocol.
- [BEP 9](https://www.bittorrent.org/beps/bep_0009.html): metadata exchange.
- [BEP 44](https://www.bittorrent.org/beps/bep_0044.html): storing arbitrary data in the DHT (mutable items, `seq`, `salt`, signing input).
- [BEP 46](https://www.bittorrent.org/beps/bep_0046.html): updating torrents through DHT mutable items.
- RFC 2119 and RFC 8174 (requirement keywords), RFC 4648 (base64), RFC 6750 (Bearer tokens), RFC 8032 (ed25519), RFC 8259 (JSON), RFC 9110 and RFC 9111 (HTTP semantics and caching).
- Outpace: [transport file](transport-file.md), notes [45](notes/45-content-id-catalog-resolver.md), [62](notes/62-catalog-response-authentication.md), [63](notes/63-bep9-content-id-policy.md) and [75](notes/75-public-content-id-lifecycle.md).
