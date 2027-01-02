# Live scheduler simulator

The simulator plays a live stream from made-up peers through the real live pool, on a virtual
clock. Three minutes of playback take a fraction of a second, and the same seed always gives the
same run, so a small change in the scheduler shows up instead of being lost in network noise.

It supports live measurements and does not replace them. See [Limits](#limits).

## Run it

The short version is part of `cargo test --workspace`. The sweep runs every scenario for 180 s of
playback with twenty seeds, and prints a table with the mean and the range of each figure:

```sh
cargo test --release --locked -p acestream-swarm --lib \
  simulated_scheduler_baseline -- --ignored --nocapture 2>/dev/null
```

`SIM_SEEDS=50` runs more seeds. To judge a change, run the sweep before and after it and compare
the tables. The last lines print a `trace` hash of every request, arrival and output: if it has not
changed, the scheduler did exactly the same things.

## What is real and what is modelled

| Real code | Modelled |
|---|---|
| The pool actor, `Continuity` and `Scheduler` | The emitter and the peers |
| Reassembly, the output gate and stale handling | Upload speeds, the shared link and round trip times |
| The peer workers and the wire codec | Dialling again after the pool ends |
| The table that decides which peers to dial, and when | The player |

The code is in `crates/acestream-swarm/src/live_session/pool/actor/simulator.rs` and the directory
beside it, and is compiled only for tests. The live session reads `tokio::time::Instant`, which is
the standard clock in a release build and can be paused in a test.

The model:

- **Bytes flow as a fluid.** A sending peer gets its own upload speed or a fair share of the
  viewer's link, whichever is lower. What it cannot use goes to the others. A speed is fixed, or
  switches between two values at random times.
- **Each connection is one ordered queue.** Chunks go out in the order they were requested. Eight
  of them sit in the peer's socket buffer, where `Cancel` no longer reaches them, and a HAVE waits
  behind them. Requests and answers each take half a round trip.
- **The live edge moves in real time.** Each peer has a piece a fixed time after the emitter made
  it, and then announces it.
- **The player** uses the engine defaults: it starts with 20 s of media, or 5 s after the first
  media. After a stall it goes on with 1 s in hand.

The model is checked against cases that can be worked out by hand: start time and throughput of one
peer with a fixed speed, delivery at the live edge, fair sharing, `Cancel`, and the player.

Each fault is checked at the real pool as well, through the events that it reports about itself. The
pool must drop a lost peer half a round trip after it left. A silent peer must be asked again, given
up as stale, dialled after the real backoff, and deliver again once it recovers.

## Figures

| Column | Meaning |
|---|---|
| Startup | Seconds until the player starts. 180 means that it never did. |
| Stalled | Seconds the player waited after it had started. A run that never starts counts none. |
| Skipped | Seconds of media that were never played because the cursor jumped forward. |
| Pieces re-requested | Requests for a piece with a chunk that had been requested before, from any peer. |
| Duplicate | Chunks that arrived more than once. |
| Late | Chunks that arrived for the first time after playback had passed their piece. |
| Peak outstanding at one peer | The most one peer owed us at once, counting repeated requests, in pieces. |
| Pool rebuilds | Times all peers were given up and dialled again. |

## Compared with the lab

@albersg measured `main` and a change to it in a network-shaping lab, with one broadcaster, three
relays and one 4 Mbit/s stream
([#841](https://github.com/outpace-stream/outpace-engine/issues/841#issuecomment-8193085240)).
The `lab:` scenarios use the link speeds, piece sizes and run length given there. Round trip time,
the pattern of the dips, the relays' own speed and the piece size of the first row were not
given, so they are guesses, made once and not adjusted afterwards. The lab also ran a slightly
older `main`.

| Scenario | Pieces re-requested, lab / here | Waste (MB), lab / here | Stalled (s), lab / here |
|---|---|---|---|
| 20 Mbit/s, one relay at 600 kbit/s | 34 / 37 | 34 / 32 | 0 / 0 |
| 4.8 Mbit/s, 1 MiB pieces | 942 / 1080 | 60 / 80 | 94 / 117 |
| 8 Mbit/s with dips to 2.5, 1 MiB pieces | 671 / 836 | 79 / 89 | 50 / 108 |
| 8 Mbit/s with dips to 2.5, 256 KiB pieces | 2649 / 2940 | 84 / 88 | 61 / 97 |
| 6.4 Mbit/s with dips to 3.5, 1 MiB pieces | 846 / 961 | 76 / 88 | 85 / 127 |

These are the means of 3 to 7 lab runs and of 20 seeds here. Both are of `main` before each peer got
its own request limit (#824), which lowers the "here" figures for re-requests by 44 to 86%.

Waste is duplicate plus late data.

**Reproduced:**

- No stalls on a 20 Mbit/s link with one slow relay, with about the same re-requests and waste.
- Every saturated link stalls for a large part of the run. Re-requests are 11 to 25% above the lab.
- 256 KiB pieces cause about 3.5 times the re-requests of 1 MiB pieces.
- The change proposed in #841 brings no gain on saturated links.
- When any chunk from a peer counts as activity, re-requests on those links fall by 75 to 88%
  (82 to 84% in the lab), and stalls do not fall with them.

Both variants were rebuilt roughly from their description for this comparison, and are not in the
repository.

**Not reproduced:**

- Stalls and waste on saturated links are too high: stalls by 25% to more than double, waste
  by 5 to 33%.
- With one slow relay, the #841 change halved re-requests and waste in the lab. Here they fall by
  6% and 4%.
- The one 20 Mbit/s run that never recovered with that change did not appear in 20 seeds.

So trust the direction of a large difference between two builds. Do not read the seconds as a
forecast, and confirm a small gain in the lab.

## Limits

- No TCP congestion control, loss or queueing delay. Round trip times do not grow on a full link.
- Peers never choke us, send bad data or evict pieces, and the emitter never pauses.
- The pool cannot replace a lost or slow peer while it runs, because that needs real sockets. Peers
  come back only after a rebuild. The real backoffs decide when the first one may be dialled, and
  the others join with it. The real pool would add them up to 8 s later, as their own backoffs run
  out. Dialling takes three round trips of the slowest peer. Nothing new is discovered.
- Seeding back to peers, disk cache and signatures are off.
- Computation takes no time, so CPU limits do not show.
- Timers have a resolution of 1 ms.
- The live `Cancel` is modelled with the fields of a live request. Outpace does not send it yet
  (#824), so check the format when it does.
