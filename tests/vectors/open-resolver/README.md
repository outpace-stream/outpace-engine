# Open resolver protocol vectors

Synthetic vectors from `docs/protocol/open-resolver-v1.md` §11, copied byte for byte so tests
read the same values the specification publishes. Evaluate them at `now` = 1796083200
(2026-12-01T00:00:00Z) unless a test says otherwise.

| file | spec | content |
|---|---|---|
| `key-demo.json` | §11.3, §11.6 | the `key:<publisher>/demo` record set: one `seq` 7 pointer and the synthetic live content record |
| `key-demo-seq8.json` | §11.3, §11.6 sequence files | the same record set with the `seq` 8 signature: replaces `seq` 7 |
| `key-demo-seq6.json` | §11.3, §11.6 sequence files | the same record set with the `seq` 6 signature: rejected once `seq` 7 was seen |
| `acestream-attested.json` | §11.4, §11.6 | the record set for the placeholder `acestream:` id, attested by the resolver key |
| `signed.resolver-bundle` | §11.6 | the signed bundle holding both record sets (for #615) |
| `unsigned.resolver-bundle` | §11.6 | the same bundle without its signature line: valid unsigned, rejected by an importer expecting the signer |

Every key comes from a fixed synthetic seed (`01`, `02` or `03` repeated 32 times), the only
content id is the placeholder `0123456789abcdef0123456789abcdef01234567`, and the payload is a
synthetic live transport whose tracker is under `example.invalid`. Nothing here identifies a
real stream.
