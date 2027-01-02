# Selecting a live start from window evidence

A fresh pool with one advertised window processes peer messages immediately and
withholds output for up to one second. It can connect source announcements, PEX
candidates and existing background candidates during this interval. Since #521 it
also requests the provisional window's pieces during the interval, so a fallback
start has its media ready at the deadline instead of beginning to download then.
That prefetch is bounded by the provisional window and discarded if newer evidence
raises the live floor. Before the first byte is published, the floor is re-applied
even to prefetched pieces whose cache publication was still pending; otherwise a
pending publication defers it. The scheduler remembers completed pieces until the
cursor passes them, so pieces completed while output is held are not requested
again. An independently connected current window releases the decision early.
Source announcements contain addresses; PEX ranges rank connection candidates.
Neither alone establishes a new authoritative live head.

The deadline uses monotonic time and does not restart on hints or receipts. It
wakes independently of the configured request-check interval. A stale refill's
bootstrap gossip harvest shares the remaining deadline; ordinary reconnect
harvesting keeps its existing 750 ms bound. If no independent current evidence
arrives, the provider starts from the best known window. That fallback keeps
single-peer streams usable but cannot prove freshness when the only available
peer is stale. Several independently connected initial windows already supply
comparison evidence and require no additional decision interval.

During this initial decision, a strictly newer connected window can replace the
provisional transport even with one active slot. Candidate handshake/interest
writes must succeed before the old runtime closes. Retiring the nonproducing,
older transport applies its existing bounded retry cooldown once, without an
additional exploration count or a fabricated physical-loss event. An independent
matching window releases the decision while retaining a full existing pool.
Productive established pools retain their existing admission/recovery policy.
The session's bounded learned tasks, queued receipts and producer ownership stay
in effect; a consumer close cancels owned work.

Before assignments, retries and piece publication, the cursor advances to at
least `known_head - configured_prefetch`. The provider drops older buffered
partials/completions, releases their request slots and ignores late stale blocks
before caching or publishing them. Workers share a monotonic session-local floor
and check it before each queued chunk write. A write already underway when new
evidence arrives cannot be recalled; no subsequent stale queued chunk is issued.
Already published bytes cannot be retroactively removed when a future window
reveals a newer head.

## Correcting the distance from measured media

`configured_prefetch` is derived from the descriptor's advertised bitrate, which may be wrong. Since
#959 a start with a duration target also measures the PCR clock of each piece whose source signature
is valid, before the first byte is published (`live_session/start_position.rs`). The clock handles the
33-bit wrap; steps above 5 s, steps backward, declared discontinuities and lost sync are left out.

- One second of media within 10% of the advertised depth accepts the start.
- Two seconds that call for at least twice the depth move it back; at least three times too deep moves
  it forward, or 1.5 times once the evidence covers half the target.
- Once every piece from the cursor to live is held, the exact shortage moves it back.

There are at most two moves. Output waits up to 500 ms from the first held cursor piece, within
the corroboration interval above when that is longer, and up to 2 s for the first earlier piece after
a move back; without one it returns to the previous start. Until half a second of media roughly agrees
with the advertised bitrate, and after a move back until the first earlier piece arrives, each peer
is asked for at most 512 KiB (at least one piece) beyond what is held, for at most 2 s. A request
cannot be withdrawn, so this keeps a slow link free for the pieces a corrected start needs.

The piece signature does not cover the piece index. A peer can therefore replay genuine media under
another index and distort the measurement, but not choose a start outside the pieces that connected
peers offer, nor further back than the startup byte limit and reassembly window allow.

After the first byte the start is final. The deeper of the advertised and measured distances then
sets how far playback may fall behind live before it skips forward.

A forward skip after published output retains the fresh unknown-loss transport
gate. Initial provisional positioning has no published prefix to interrupt.
The existing startup reservoir policy and transport-loss metadata recovery are
unchanged. Zero-prebuffer validation therefore observes provider output directly.

Windows use the existing absolute unsigned 32-bit wire piece domain. Negative,
inverted or out-of-domain handshake windows are rejected. Arithmetic near its
upper boundary is saturating; a low counter observation never moves the cursor
backward. This does not implement modular epochs for a genuine counter wrap or
source reset. Broader discovery latency, startup reservoir timing and SDT
continuity remain separate work.
