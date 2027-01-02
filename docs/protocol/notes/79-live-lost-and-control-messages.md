# 79: `LOST` (id 10) and the other live control messages

Status: measured on 2027-01-02 against the official engine 3.2.11. Corrects note 22 on id 10
(issue #962). Engine output and captures stay private.

## Setup

An official source node on an isolated Docker network, with a 30 s window (`--timeshift 30`),
64 KiB pieces and a new piece about every 0.37 s, so about 80 pieces are held and one is evicted for
each new one. The engine's own peer log was on. The other side was either an official consumer or
`swarmtest probe`, a scripted peer built on our codecs (see
[interop-swarm](../../testing/interop-swarm.md#scripted-peer-probe)).

Each section says what was **measured**. Anything else is marked **inferred** or **not measured**.

## Id 10 is `LOST(piece)`

Payload `[stream u32][piece u32]`: "I do not have this piece". It names exactly one piece. It is not
a pointer to the edge of the window.

**Measured, eviction.** The source sends one `LOST` for each piece it evicts, with that piece's
number, in order. With a handshake `min_piece` of 278 the first ones were 278, 279, 280. In 75 s it
sent 203 HAVE and 203 `LOST`. After `LOST(P)`, a request for P is answered with `LOST(P)` and a
request for P+1 with data.

**Measured, requests it cannot serve.** To an unchoked peer the source answers a request for a piece
it lacks with `LOST` for the same piece, 0 to 9 ms later:

| Requested | Answer |
| --- | --- |
| a piece in the window | PIECE |
| evicted long ago (20 below the window) | `LOST`, same piece |
| just evicted | `LOST`, same piece |
| 5 ahead of the head | `LOST`, same piece |
| 1000 ahead of the head | `LOST`, same piece |
| anything, while the peer is choked | nothing, also not after a later unchoke |

**Measured, receiving it.** A consumer that gets `LOST` for a piece it asked for drops that request
at once, never asks that peer for that piece again (two peers that answered everything with `LOST`,
20 s, no repeated request), keeps the connection, and goes on with other pieces. `LOST` for a piece
nobody asked for does no harm.

**Measured, HAVE after it.** A later HAVE(P) lifts `LOST(P)`. Four consumers, each with the probe as
its only provider, got `LOST` for everything they requested for 40 s:

| After `LOST(P)` the probe sent | Pieces refused | Requested again |
| --- | --- | --- |
| nothing more | 28 | 0 |
| HAVE(P) 300 ms later | 28 | 28 |
| HAVE(P) 2 s later | 28 | 28 |

Most requests came within 2 ms of the HAVE, and no piece was requested a third time without another
HAVE. The fourth run, with a growing head as well, agrees. Whether a second HAVE after a second
`LOST` works too was not measured. In all runs the pieces were refused in order and then announced; a
seeder that gets pieces out of order was not tested.

**Not measured.** Whether the consumer immediately asks another peer for the same piece: in the lab
both peers refused, each for different chunks.

**Inferred.** Note 22 read the value as `min_piece + 1` from one capture. It compared a live `LOST`
with the older minimum of the handshake. The last evicted piece fits that capture as well, and only
that reading fits the measurements above.

## What Outpace does with it

- **Receiving.** Only the named piece stops being requested from that peer. A request held for the
  piece goes to another peer at once, also when a silent peer still holds a slot for it from before a
  timeout. Chunks already received are kept, except for a piece that is
  being fetched from one peer alone after a failed signature: that fetch starts again elsewhere. The
  peer's window moves only when the piece was its oldest one.
- **Bound.** At most 64 such pieces are remembered per peer. A peer with more is not asked for
  anything up to the oldest of them. A later HAVE for the piece allows one more request for it; after
  a second `LOST` its HAVEs for that piece are ignored, so alternating the two messages cannot make
  a request loop. The bound also hits an honest peer that is still filling
  its window: after more than 64 refused pieces it is not used up to the oldest one we remember,
  even if it gets those pieces and sends HAVE for them.
- **Ranking.** A refused request counts like an unanswered one: at most once per request timeout,
  until the peer delivers a new chunk. After three in a row it is the first to be replaced and the
  last to be asked for urgent pieces. Two things do not count: `LOST` for a piece we did not ask for,
  and `LOST` for the peer's oldest piece while it still has later ones, which is an eviction.
- **Recovery.** If no unchoked peer offers the next piece, a full pool looks for a replacement after
  two request timeouts, as it does when that piece is requested and does not arrive. A replacement
  that answers its test request with `LOST` fails at once.
- **Sending.** An accepted connection gets one `LOST` for each piece we advertised on it and then
  evicted.
- **Serving.** A request from an unchoked peer for a piece that our store has evicted, or that is older
  than one it evicted, gets `LOST`, on accepted connections and on the ones we download from. Any
  other request we cannot serve stays unanswered, as before: a wrong chunk number in a piece we hold,
  a piece ahead of the head, and one that is still arriving.
  This is narrower than the engine, which answers all of those pieces with `LOST`. It has to be,
  because `LOST` hides a piece until its HAVE, and we send HAVE only above the highest piece
  announced so far. Pieces can complete out of order: if 8 completes after 9, no HAVE names 8. A
  `LOST` for 8 would then hide it from that peer for the rest of the connection.

**Measured.** An official consumer played an Outpace broadcast for 75 s with a 4 MiB store: 202
pieces evicted and announced, no gap in the output, no disconnect.

## Mixed Outpace versions

Outpace up to 1.9.0 sends the first piece it still holds plus one, and reads `LOST(P)` as
`min_piece = P - 1`. A 1.9.0 viewer and a newer seeder, or the reverse, therefore disagree about the
oldest end of the window. This matters when the seeder's window is shorter than the viewer's
prefetch, so that the next piece to play is often among the ones just evicted:

- **1.9.0 viewer, newer seeder.** The viewer believes that the piece just evicted is still there. It
  keeps asking for it and skips to pieces that are gone, so playback can stall again and again.
  Official seeders do the same to it already (read from code).
- **Newer viewer, 1.9.0 seeder.** The seeder never names the pieces it evicted and ignores requests
  for them. The viewer can wait up to the stale upstream timeout (12 s by default) each time. In the
  model test `a_short_seeder_window_is_followed_through_its_evictions`, with a window of 15 pieces and
  a prefetch of 200, playback advances in 56 of 120 steps, against over 100 with a seeder that sends
  `LOST`.

There is no version detection. A general fix for the second case would be to give up the oldest
piece of a lone peer that stays silent on it for a few request timeouts, and move on to its next one.
That does not depend on the version. It is not implemented.

## Other control messages

Measured in the same lab, for the follow-up issues. Outpace does not act on these yet.

- **Id 13, CLOSE** (#963). Empty. With the source's only peer slot taken, a new peer got PEERS
  (id 12, one record) after 2 ms and CLOSE after 43 ms, never an Unchoke, and the engine closed the
  TCP connection at 10 s.
- **Ids 34 and 35, PING and PONG** (#963). PING is `[seq u32][n u32]`, about every 10 s, with `n`
  between about 35,000 and 126,000. PONG repeats those 8 bytes and adds `n` bytes of padding, from
  which the engine computes a rate. A PONG one byte short is logged as an error, without a disconnect
  in 30 s. Never answering was tolerated for the 75 s we watched. The engine answers our PING too.
- **Id 14, HP_REQUEST** (#963). Same payload as a request, and answered the same way. When the
  engine itself sends it was not observed.
- **Position and HAVE** (#964). To a peer that advertises position P and a window of W pieces, the
  source sends HAVE up to P+W-1 and then stops (W=115: exactly 114). MYINFO (id 11) with a moving
  position keeps them coming. A peer that advertises no position gets HAVEs without limit (203 in
  75 s).
- **Id 38, GET_PEERS** (#965). Payload `[id u32][max u32][u8 x3]`. The engine parses it at once but
  leaves out local addresses, and with nothing to offer it stays silent. A reply with peers was not
  observed, since every lab address is local.
