# Cold-start decoder trials (#960)

[Issue #960](https://github.com/outpace-stream/outpace-engine/issues/960)
asks whether the startup defaults adopted in #951 improve startup without
hurting weak sources. Use `playback_trial.py` for one **video** trial at a time.
It starts a fresh Outpace for each candidate and uses the same paced FFmpeg
decoder for direct TS, native HLS and a separately started original engine.
It does not change daemon defaults. See [measurements](#measurements) below.

## Reproduce the local control

Use Linux, Python 3.11+ and FFmpeg with libx264, lavfi, the realtime and
showinfo filters, HLS `prefer_x_start`, and per-frame `duration_time` logging
(tested with n9.1). Check disk and cache use as in the repository guidelines.
Use a dedicated target when another worktree is building concurrently.

```sh
export CARGO_TARGET_DIR="${XDG_CACHE_HOME:-$HOME/.cache}/outpace/cargo-target"
export CARGO_INCREMENTAL=0
cargo build --locked --release -p engine --bin outpace
binary="$CARGO_TARGET_DIR/release/outpace"
git rev-parse --short=12 HEAD
sha256sum "$binary"
ffmpeg -version | head -1
for pair in 'current ts' 'prior ts' 'prior hls' 'current hls'; do
    set -- $pair
    python3 tools/abcompare/playback_trial.py --outpace "$binary" \
      --profile "$1" --output "$2" --seconds 60
done
```

Local trials start a fresh testsrc2 broadcast over HTTP PUT on loopback.
The source is 320×180 H.264, video only, 25 fps, GOP 25, 1 Mbit/s TS,
advertised 125,000 bytes/s, 64 KiB pieces. Playback starts after the first
piece has arrived. There is no other viewer or warm packager. No Docker,
registered content, external broadcaster or media file is needed. The
broadcast starts near its head and cannot supply a long backlog. This tests
the full local playback paths and HLS segment collection. It cannot reproduce
a peer's history, swarm contention or an inaccurate bitrate estimate.

Both candidate profiles use `--no-config`, new temporary data/cache directories,
loopback HTTP and RTMP ports, no inbound peer serving, no seeding and no
inherited `OUTPACE_*` or proxy variables. The latter network choices apply
to candidate live trials too. Record any reference-network differences.
The current profile uses the binary's defaults. On the measured build they
are 20,000 ms prebuffer, 5,000 ms deadline and three HLS startup segments.
The prior profile sets only these playback overrides on that same binary.

```sh
OUTPACE_PREBUFFER_MS=30000
OUTPACE_PREBUFFER_TIMEOUT_MS=15000
OUTPACE_HLS_STARTUP_SEGMENTS=6
```

## Live protocol

1. Use one fixed release binary. Record the commit and presence of #813 and
   #959, FFmpeg version, date/time, route, WARP state on client and server,
   existing viewers and cold state in private notes. Verify direct routing
   with WARP off. `--warp-off` records operator intent by requiring explicit
   confirmation. It does not inspect or reconfigure a VPN. Choose a current
   public unencrypted video source. Supply its value privately through
   `ACE_CONTENT_ID` as described in the [README](README.md). Never automate
   access to the registry. Keep process environments and all raw evidence private.
2. Repeat the matrix separately for a stable public control, the weakest
   source in #814 if available, and a source with measured bitrate above
   advertised bitrate. For any substitute document why, with redacted peer
   availability, prior interruptions or bitrate evidence. For the latter
   compare descriptor bits/s with eight times TS bytes divided by elapsed
   PCR seconds over a continuous interval, checking for jumps and VBR. Do
   this separately from scored playback. Don't select on candidate outcomes.
3. Establish **three valid reference trials per source**. Start a fresh,
   verified reference engine on loopback port 6878 before each invocation.
   Use the [image recipe](../swarmtest/assets/engine.Dockerfile), check
   6878/8621 are free and keep engine output private. For example, on a
   host where exposing the reference engine's host-network listeners is safe,
   the following starts and removes only a new container. Confirm the
   version returned by the service and record the immutable image digest.
   A tag or readiness response alone cannot establish version.

   ```sh
   (
     set -eu
     ref=$(docker run -d --rm --network host swarmtest-engine:latest)
     trap 'docker stop --time 5 "$ref" >/dev/null' EXIT
     curl --noproxy '*' -fsS --retry 20 --retry-connrefused --retry-delay 1 \
       --max-time 2 'http://127.0.0.1:6878/webui/api/service?method=get_version'
     python3 tools/abcompare/playback_trial.py --source live --warp-off \
       --profile reference --output ts
   )
   ```

   The harness uses the original engine's direct `/ace/getstream` endpoint.
   It never starts or stops that engine. Optionally add `--reference-pid PID`
   for read-only Linux peak RSS sampling of a verified host engine process.
   A container's init PID may be a wrapper. Leave this unset if unsure.
4. Take the largest `max_gap_s` from the three matched, complete 600 s
   reference windows (`outcome` is `complete`) with at least 599 s decoded and
   no terminal freeze. A forced decoder shutdown after the window does not
   disqualify a trial. Dropping those would bias the allowance downward,
   because they come from sources that pause. Keep all failed, interrupted
   and excluded rows with reasons. Do not silently drop bad playback or label an unverified source
   outage. If three valid reference trials are unavailable, leave the
   allowance unknown. Set `reference_max` to that maximum in seconds.

   ```sh
   python3 tools/abcompare/playback_trial.py --source live --warp-off \
     --profile current --output ts --outpace "$binary" \
     --reference-max-gap "$reference_max"
   ```

5. Run three rounds of the four candidate combinations per source, interleaving
   current and prior and reversing order in alternate rounds. Use the same
   player settings, equal 600 s post-start windows and the same route within
   each output. No simultaneous competitors on a weak source. These are
   interleaved observations, so record wall times and possible source drift.
   Compare each output and source individually, especially the weakest one.
   Keep the short local control separate from these 15 live trials per source.

## Reading a row

The tool emits a single JSON object per attempted trial. It suppresses raw
FFmpeg, producer and daemon output, reduces the first startup release log
to fixed fields, and gives FFmpeg an opaque loopback redirect URL so the
identifier is absent from its arguments. The redirect is local and is
included in startup. The daemon state is removed on normal cleanup.
Review even numeric summaries before sharing.

- `first_frame_s` runs from just before launching FFmpeg to receipt of the
  first decoded video frame's showinfo line. The filter graph is
  `realtime,showinfo=checksum=0`, video stream zero to a null sink, with
  passthrough timestamps and [fixed probing](#player-buffering). HLS prefers
  `EXT-X-START`. Realtime paces filter output and may rebase after large
  delays. This is a decoder observation, not display, audio, player buffer
  depth or first-playlist latency. Pipe batching and scheduling affect timing.
- The playback window starts at that first observation. `decoded_s` sums
  non-overlapping advancing frame durations from integer ticks and the
  filter time base, including the final observed frame. It can exceed the window slightly. Duplicate/backwards PTS are
  counted separately. Forward jumps never credit the missing interval.
  Unusable durations (including missing or over one second) make the total
  unknown. Inspect timestamp resets and missing data before comparing.
- `max_gap_s` includes final silence (`tail_s`) and excludes startup.
  A 120 s startup timeout and a 30 s post-start no-progress watchdog bound
  the run. `terminal_freeze` means at least 30 s without advancing video at
  the end. It is null when a trial ended early without such a freeze, since the
  rest of the window was never observed. Shorter terminal pauses still affect
  the gap and duration checks.
  Equal pictures with advancing timestamps can evade this measure.
- `ffmpeg_error_lines` counts error/fatal/panic log lines during observation,
  including demux and network errors. FFmpeg logs damage that it still plays
  only as warnings, so `corrupt_packets` and `corrupt_frames` count those
  separately. Packets can belong to any stream, including audio. Packets lost
  upstream without a detectable gap are not counted. Corrupt frames still
  advance `decoded_s`. Zero error lines alone do not mean clean media.
  `startup_damage` holds the same three counts up to the first frame, where
  joining between keyframes normally causes errors. Subtract it for playback.
  It is null without a first frame. None of these attribute a stall to source,
  engine or decoder. Linux `VmHWM` is sampled about every half second for
  decoder and server separately, in KiB. It can miss the final interval and
  excludes children. Unknowns are null. `startup_release` records Outpace's
  reason, buffered media milliseconds and bytes independently of the player.
- `outcome` describes the scored window only. `complete` means it was observed
  to its end. An earlier decoder exit, including a clean end of stream, is
  `early_exit`. The tool then asks the decoder to quit and waits 3 s.
  `decoder_shutdown` is `self` (it had already exited), `requested` or `forced`.
  FFmpeg cannot answer while blocked on a silent input, so `forced` with a null
  `decoder_exit` usually means the source was pausing after the window.
- Exit 0 means a complete window and successful cleanup, whatever the decoder
  shutdown. Exit 2 covers setup failure, early exit, watchdog or
  `cleanup_failed`, which leaves the observed outcome in place and asks for a
  check for leftover processes. Exit 130 means interrupted. No automatic
  retries. SIGINT, SIGTERM and SIGHUP cancel setup or playback and trigger
  owned-process cleanup. SIGHUP stays ignored under `nohup`. SIGKILL bypasses
  cleanup and can leave the daemon, producer and temporary directory behind.
- `criteria` is populated only for 600 s windows. The gap ceiling is the
  supplied reference maximum plus 0.5 s. Freeze and gap passes need a complete
  window. A breach already seen in a partial window still fails. Validate the
  reference selection separately. Playable lead and its early/middle/late depletion trend are
  unobservable with this decoder interface. They remain null. Server
  retention and PTS minus elapsed wall time cannot establish player lead.
  No row alone establishes a full #814 pass.

## Player buffering

The decoder runs with `-analyzeduration 500000 -probesize 5000000`, recorded in
each row. This applies to every profile and output, including the reference.
FFmpeg's default reads about five seconds of a real-time TS input before the
first frame and keeps that media as a cushion. Serving the same 1 Mbit/s fixture
from a plain HTTP server, with no Outpace and 64 KiB of initial backlog:

| Probing | First frame (s) | Max gap (s) | Max gap with a 4 s source stall (s) |
| --- | ---: | ---: | ---: |
| FFmpeg default | 4.709 | 0.040 | 0.046 |
| 0.5 s (used here) | 0.281 | 0.094 | 4.057 |

The result is close to a player without a buffer. Gaps therefore show delivery
jitter that a real player with its own cache could absorb. Compare them with
the reference under the same settings, not with a viewer's experience. Do not
compare rows with different `analyzeduration_us` or `probesize`.

## Measurements

On 2027-01-02, x86-64 Linux, release build of the `e3c5492111ba` engine source
(includes #951, before #813 and #959), FFmpeg n9.1, WARP state not rechecked
(loopback only). Two fresh trials per cell, run one at a time as current TS,
prior TS, prior HLS, current HLS, then the reverse. Other work on the machine
kept the one-minute load average between 4 and 10. Values are first / second trial.

| Profile | Output | First frame (s) | Decoded (s) | Max gap (ms) | Peak Outpace (KiB) | Peak decoder (KiB) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Current | TS | 0.414 / 0.393 | 60.000 / 60.000 | 348 / 353 | 25,464 / 26,164 | 73,952 / 73,948 |
| Prior | TS | 0.396 / 0.427 | 60.000 / 60.000 | 352 / 342 | 25,968 / 25,604 | 73,960 / 74,176 |
| Prior | HLS | 33.388 / 33.406 | 60.000 / 60.000 | 47 / 42 | 36,936 / 37,672 | 75,280 / 75,456 |
| Current | HLS | 16.666 / 16.703 | 60.000 / 60.000 | 71 / 57 | 34,700 / 34,452 | 74,812 / 77,452 |

All eight windows completed with 1,500 advancing frames, no terminal freeze,
no error lines and no corrupt packets or frames. Every decoder exited 0 on
request. All servers released with `BacklogExhausted`, 515 ms and 65,236 bytes.

- **HLS:** three startup segments started about 16.7 s sooner than six.
- **Direct TS: this control cannot separate the profiles.** The source has only
  515 ms of history, so neither the prebuffer target nor its deadline is
  exercised. The differences are within the spread between trials. The 0.35 s gap
  is consistent with 64 KiB pieces, each about 0.52 s of media, reaching a decoder
  that has almost no buffer.

These rows replace an earlier set taken with FFmpeg's default probing. Its TS
starts of 4.727 and 4.721 s measured the decoder's own probing, and its 41 ms TS
gaps were hidden by the same cushion. Its HLS starts, 16.765 and 33.491 s, agree
with the rows above. Two trials per cell give little information on variability.

Live trials were skipped. The reference container image and a WARP-off
route were available, but no current public source was supplied through
`ACE_CONTENT_ID`. The image was not started or version-verified. There is
no matched reference allowance, 600 s window, weak-source or understated-rate
evidence here. Keep the current defaults pending that evidence. These short
runs cannot settle #960 or establish steady-state lead.
