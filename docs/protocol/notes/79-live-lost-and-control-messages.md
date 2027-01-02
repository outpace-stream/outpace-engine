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

**Not measured.** Whether the consumer immediately asks another peer for the same piece: in the lab
both peers refused, each for different chunks.

**Inferred.** Note 22 read the value as `min_piece + 1` from one capture. It compared a live `LOST`
with the older minimum of the handshake. The last evicted piece fits that capture as well, and only
that reading fits the measurements above.

## What Outpace does with it

- **Receiving.** Only the named piece stops being requested from that peer. A request held for the
  piece goes to another peer at once. Chunks already received are kept, except for a piece that is
  being fetched from one peer alone after a failed signature: that fetch starts again elsewhere. The
  peer's window moves only when the piece was its oldest one.
- **Bound.** At most 64 such pieces are remembered per peer. A peer with more is not asked for
  anything up to the oldest of them. A later HAVE for the piece allows one more request for it; after
  a second `LOST` its HAVEs for that piece are ignored, so alternating the two messages cannot make
  a request loop.
- **Sending.** An accepted connection gets one `LOST` for each piece we advertised on it and then
  evicted.
- **Serving.** A request from an unchoked peer for a piece we do not hold gets `LOST`, on accepted
  connections and on the ones we download from. A wrong chunk number in a piece we do hold stays
  unanswered, because `LOST` would disown the whole piece.

**Measured.** An official consumer played an Outpace broadcast for 75 s with a 4 MiB store: 202
pieces evicted and announced, no gap in the output, no disconnect.

Outpace up to 1.9.0 sends the first piece it still holds plus one, and reads `LOST(P)` as
`min_piece = P - 1`. Against such a seeder the minimum that we track stays behind until the cursor
passes it. That only matters at the oldest end of the window.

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
