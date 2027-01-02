# Cold-start decoder trials (#960)

[Issue #960](https://github.com/outpace-stream/outpace-engine/issues/960)
asks whether the startup defaults adopted in #951 improve startup without
hurting weak sources. Use `playback_trial.py` for one **video** trial at a time.
It starts a fresh Outpace for each candidate and uses the same paced FFmpeg
decoder for direct TS, native HLS and a separately started original engine.
It does not change daemon defaults. See [measurements](#measurements) below.

## Reproduce the local control

Use Linux, Python 3.10+ and FFmpeg with libx264, lavfi, the realtime and
showinfo filters, HLS `prefer_x_start`, and per-frame `duration_time` logging
(tested with n9.1). Check disk and cache use as in the repository guidelines.
Use a dedicated target when another worktree is building concurrently.

```sh
export CARGO_TARGET_DIR="${XDG_CACHE_HOME:-$HOME/.cache}/outpace/cargo-target"
export CARGO_INCREMENTAL=0
cargo build --locked --release -p engine --bin outpace
binary="$CARGO_TARGET_DIR/release/outpace"
git rev-parse --short=12 HEAD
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
   reference windows with normal decoder exit, at least 599 s decoded and
   no terminal freeze. Keep all failed, interrupted and excluded rows with
   reasons. Do not silently drop bad playback or label an unverified source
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
  passthrough timestamps and default FFmpeg probing. HLS prefers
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
  the end. Shorter terminal pauses still affect the gap and duration checks.
  Equal pictures with advancing timestamps can evade this measure.
- `ffmpeg_error_lines` counts error/fatal/panic log lines during observation,
  including demux and network errors. It cannot attribute a stall to source,
  engine or decoder. Linux `VmHWM` is sampled about every half second for
  decoder and server separately, in KiB. It can miss the final interval and
  excludes children. Unknowns are null. `startup_release` records Outpace's
  reason, buffered media milliseconds and bytes independently of the player.
- The tool requests graceful decoder exit after observation. Exit 0 means
  a complete window and decoder exit 0. Exit 2 covers setup failure, early
  exit, watchdog, or abnormal/missing decoder exit. Exit 130 means interrupted.
  Inspect both `outcome` and `decoder_exit`. No automatic retries. SIGINT
  and SIGTERM trigger owned-process cleanup. A forced kill can bypass it.
- `criteria` is populated only for 600 s windows. The gap ceiling is the
  supplied reference maximum plus 0.5 s. Validate the reference selection
  separately. Playable lead and its early/middle/late depletion trend are
  unobservable with this decoder interface. They remain null. Server
  retention and PTS minus elapsed wall time cannot establish player lead.
  No row alone establishes a full #814 pass.

## Measurements

On 2027-01-02, x86-64 Linux, release `e3c5492111ba` (includes #951, before
#813 and #959), FFmpeg n9.1, WARP off, one fresh loopback trial per cell
in the order shown. Each window began with the first observed frame.

| Profile | Output | First frame (s) | Decoded (s) | Max gap (ms) | Terminal freeze | Error lines | Peak Outpace / decoder (KiB) |
| --- | --- | ---: | ---: | ---: | --- | ---: | ---: |
| Current | TS | 4.727 | 60.000 | 41.15 | No | 0 | 27,524 / 78,540 |
| Prior | TS | 4.721 | 60.000 | 41.18 | No | 0 | 27,420 / 78,220 |
| Prior | HLS | 33.491 | 60.000 | 41.16 | No | 0 | 38,336 / 79,540 |
| Current | HLS | 16.765 | 60.000 | 43.08 | No | 0 | 35,840 / 79,876 |

All four decoders exited normally after 1,500 advancing frames. All four
servers released with `BacklogExhausted`, 515 ms and 65,236 bytes. The local
HLS run started 16.73 s sooner with three segments. Direct TS starts were
within 7 ms of each other. Neither prebuffer target nor deadline was exercised.
One observation per cell gives no estimate of variability. An earlier fixed-port
attempt failed setup four times before any playback because of TCP TIME_WAIT.
Those attempts are excluded. The runner now selects fresh ports.

These measurements used FFmpeg's decimal frame times. The final harness
uses integer timestamps to avoid rounding losses at fractional frame rates.
The 25 fps control has exact 40 ms spacing. A three-second check with the
final parser decoded 75 frames on each current output, with no error lines.

Live trials were skipped. The reference container image and a WARP-off
route were available, but no current public source was supplied through
`ACE_CONTENT_ID`. The image was not started or version-verified. There is
no matched reference allowance, 600 s window, weak-source or understated-rate
evidence here. Keep the current defaults pending that evidence. These short
runs cannot settle #960 or establish steady-state lead.
