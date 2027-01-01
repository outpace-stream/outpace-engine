# Note 78 (draft): Official client behaviour from a redroid capture

Status: draft from two captures on 2026-12-31, a 180-second run and a separate 600-second run described in the second-capture section. Captures kept private; no addresses, channel identifiers or peer IPs in this note. Only protocol behaviour is described.

## Setup

- Oracle: redroid (Android 11, x86_64) on a dedicated host, official libtvcore v651 in a minimal wrapper using the official demo package name.
- Host notes: the cloud kernel had no binder module; a generic kernel was required. Binder device nodes also needed permissive mode before servicemanager would start.
- The official client played the public channel for the full capture: buffer at 100 throughout, download roughly 200-330 KB/s, upload total 0 for the whole window.

## Transport mix

- UDP dominates: about 82k unique UDP packets after de-duplication versus roughly half as many TCP packets in the raw capture (interface duplication affects the TCP count; the UDP figure is de-duplicated).
- UDP payload sizes cluster tightly: data packets at 1330/1320 bytes; small control packets at 28 (most common), 52, 48, 82, 68, 56, 76 and 20 bytes.

## Peer behaviour

- 97 distinct UDP peers in 180 seconds.
- One dominant peer supplied most media: a single flow lasting the full 180 s, about 68 MB inbound. That averages about 377 KB/s from this peer alone, somewhat above the library-reported download range; the difference is not resolved by this capture (protocol overhead and counting differences are both possible), so the 68 MB figure should be read as wire bytes, not media bitrate. A few further large flows lasted 13-150 s.
- Many peers never replied to the client's UDP probes/requests. That alone does not show that ordinary viewers do not accept direct UDP: unanswered probes are also consistent with NAT/firewall filtering, peers having left, or role-based filtering, and this capture has no role information to separate those cases.
- Flow durations cluster at repeatable values (many at 9.3 s, several at 12, 17 and 18 s), suggesting fixed probe/retry budgets rather than random timeouts. One flow lasted 31.3 s; a single sample does not confirm the roughly-31-second close seen on a role 40 cache node over TCP, and no flow showed a hard universal 31 s cutoff.
- Upload was zero throughout: in this window the official client did not seed.

## Packet headers (first bytes only)

- Outbound small packets commonly start `000a0107`, `000a0207`, `000a0307`, `000a0407`. Per the maintainer's reading of the framing, `000a` is the recipient peer index, the third byte (`01`–`04`) is a command count rather than a sequence number, and `07` is a session byte. The per-peer constant prefixes seen in the 600 s capture are consistent with a per-connection peer index in the first bytes. Other forms include `000001a4` and `ffff01..`. A recurring `c9f7` field appears in handshake-like packets.
- Inbound packets containing a `52000002 .... 21f7c9` pattern are KCP acknowledgement packets, not ENet. The capture therefore contains both transports side by side: ENet-framed packets and KCP acks. Field semantics for the ENet-framed packets still need correlation with the UDP transport notes in note 77; the KCP traffic should not be read as ENet framing.

## Open items

- Broker `peer_status` is a broker verb sent every 60 seconds and on address or link-type changes (see note 77); the per-peer UDP packet gaps measured here neither establish its cadence nor isolate that message type.
- Whether any inbound UDP came from ordinary viewers versus cache/relay nodes cannot be decided from this capture alone without role information from the broker reply.
- Longer than 10 minutes stability and dropped-block recovery behaviour remain open; the 600-second second capture and repeatability confirmation are complete.

## Second capture (600 s)

- Repeatability confirmed: 390,110 packets captured, zero kernel drops, buffer at 100 throughout, download roughly 180-300 KB/s.
- 99 distinct UDP peers (versus 97 in the 180 s run); about 320k unique UDP packets after de-duplication.
- Unlike the short run, upload became non-zero over the longer window: upload_rate frequently 70-230 KB/s in bursts, upload_total reaching about 10 by the end (units as reported by the library; the demo API does not document the unit, so no conversion is attempted here). The official client does seed, after a warm-up period.
- Per-peer small outbound packets: the busiest peers received 1,000-2,300 small packets over 600 s, dominated by 28-byte packets, with 82/56/92-byte classes also common. Median inter-packet gaps per peer were 0.16-0.44 s with no single clean period; this UDP pacing is separate from broker `peer_status` (every 60 seconds and on address or link-type changes, note 77) and does not isolate that message type. Isolating a pure peer_status message type still needs message-type decoding against note 77.
- Header patterns repeat: per-peer constant prefixes such as `000e01..`, `001101..` dominate small outbound packets to a given peer, consistent with a per-connection identifier in the first bytes.

## ENet/KCP split (third capture, 2027-01-01)

A third 180-second capture of the same setup, classified by the KCP CRC-32 prefix test, splits the UDP traffic cleanly. KCP carried almost all media: 31,717 packets and about 41.1 MB inbound from only 4 peers, with 2,200 packets and about 0.8 MB outbound. ENet involved far more peers for far less data: 4,768 packets and about 1.4 MB inbound across 82 peers, with 5,537 packets and about 1.7 MB outbound. Of 84 peers total, 82 used ENet, 4 used KCP and 2 used both. Relay markers were rare: 117 ENet packets of the 76-byte relay length and a single KCP relay-marker datagram, so this session was mostly direct. Uploading also started within this 180-second window, with upload_rate bursts up to about 400 KB/s. The picture is ENet probing widely while KCP pulls media from a few peers.
