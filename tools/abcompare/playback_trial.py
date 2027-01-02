#!/usr/bin/env python3
"""Run one cold, wall-clock bounded, paced video decoder trial for #960."""
import argparse
from contextlib import contextmanager, ExitStack
from http.client import HTTPException
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import math
import os
from pathlib import Path
import re
import secrets
import selectors
import signal
import socket
import subprocess
import tempfile
import threading
import time
import urllib.request

from run import stop_process

PRIOR = dict(OUTPACE_PREBUFFER_MS='30000', OUTPACE_PREBUFFER_TIMEOUT_MS='15000',
             OUTPACE_HLS_STARTUP_SEGMENTS='6')
STARTUP_TIMEOUT = 120
WATCHDOG = 30
STOP_GRACE = 3
# FFmpeg's defaults hold back about five seconds of a real-time TS input. That
# hides the startup under test and cushions later stalls, so bound it explicitly.
ANALYZE_US = 500_000
PROBE_BYTES = 5_000_000
SHOWINFO = rb'^\[Parsed_showinfo_\d+ @ [^]]+\] \[info\]\s+'
TIME_BASE = re.compile(SHOWINFO + rb'config in time_base: (\d{1,10})/(\d{1,10}),')
FRAME = re.compile(SHOWINFO + rb'n:\s*\d+\s+pts:\s*(-?\d{1,20})\s+pts_time:\S+'
                   rb'(?:\s+duration:\s*(-?\d{1,20})\s+duration_time:\S+)?')
RELEASE = re.compile(rb'\[prebuffer\] startup buffer released: reason='
                     rb'(TargetDuration|ByteLimit|Deadline|BacklogExhausted|EndOfStream|Disabled)'
                     rb' duration_ms=(\d+) queued_bytes=(\d+)')
ERROR = re.compile(rb'\[(?:error|fatal|panic)\]')
# FFmpeg reports damaged media that it still plays as warnings. It repeats each
# packet warning as 'corrupt input packet', so count only the first form.
DAMAGE = dict(ffmpeg_error_lines=ERROR,
              corrupt_packets=re.compile(rb'\[warning\] Packet corrupt \('),
              corrupt_frames=re.compile(rb'\[warning\] corrupt decoded frame\b'))
FAILURES = (OSError, ValueError, RuntimeError, HTTPException, subprocess.SubprocessError)
HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}))


class Progress:
    """Credit only observed advancing frames, never missing time across a PTS jump."""
    def __init__(self):
        self.first = self.last = self.pts = self.end = None
        self.time_base = None
        self.frames = self.nonadvancing = 0
        self.damage = dict.fromkeys(DAMAGE, 0)
        self.startup_damage = None
        self.duration = self.gap = 0.0
        self.durations_known = True

    def line(self, line, now):
        # Printed pts_time loses precision over a long trial, particularly
        # at fractional frame rates. Use integer ticks and the filter clock.
        base = TIME_BASE.match(line)
        if base:
            num, den = int(base[1]), int(base[2])
            self.time_base = num / den if num and den else None
            return
        match = FRAME.match(line)
        if not match:
            for key, pattern in DAMAGE.items():
                self.damage[key] += bool(pattern.search(line))
            return
        if self.time_base is None:
            self.durations_known = False
            return
        pts = int(match[1]) * self.time_base
        duration = int(match[2] or 0) * self.time_base
        if self.pts is not None and pts <= self.pts:
            self.nonadvancing += 1
            return
        if self.first is None:
            self.first = now
            self.startup_damage = dict(self.damage)
        else:
            self.gap = max(self.gap, now - self.last)
        self.frames += 1
        self.pts = pts
        self.last = now
        if not 0 < duration <= 1:
            self.durations_known = False
        else:
            start = pts if self.end is None else max(self.end, pts)
            self.end = max(start, pts + duration)
            self.duration += self.end - start

    def deadline(self, seconds):
        if self.first is None:
            return STARTUP_TIMEOUT, 'startup_timeout'
        if self.last + WATCHDOG <= self.first + seconds:
            return self.last + WATCHDOG, 'watchdog'
        return self.first + seconds, 'complete'

    def report(self, elapsed, outcome):
        tail = None if self.last is None else elapsed - self.last
        # Ending before the window does not show whether playback would have frozen.
        freeze = None
        if tail is not None and (outcome == 'watchdog' or tail >= WATCHDOG):
            freeze = True
        elif tail is not None and outcome == 'complete':
            freeze = False
        return dict(outcome=outcome, first_frame_s=self.first, observed_s=elapsed,
                    advancing_frames=self.frames, nonadvancing_frames=self.nonadvancing,
                    decoded_s=self.duration if self.durations_known else None,
                    max_gap_s=None if tail is None else max(self.gap, tail),
                    tail_s=tail, terminal_freeze=freeze,
                    startup_damage=self.startup_damage, playable_lead_s=None, **self.damage)


def criteria(report, reference_max_gap):
    """Report each observable #814 criterion separately. No inferred lead or overall pass."""
    if report['window_s'] != 600:
        return None
    duration = report['decoded_s']
    gap = report['max_gap_s']
    freeze = report['terminal_freeze']
    # A failure seen in a partial window stands, but a pass needs a scored end.
    within = None
    if gap is not None and reference_max_gap is not None:
        within = gap <= reference_max_gap + .5
        if within and report['outcome'] not in ('complete', 'watchdog'):
            within = None
    return dict(
        # Shutdown happens after the scored window and cannot invalidate it.
        completed_normally=report['outcome'] == 'complete',
        decoded_599s=None if duration is None else round(duration, 6) >= 599,
        no_terminal_freeze=None if freeze is None else not freeze,
        gap_within_allowance=within,
        no_progressive_depletion=None,
    )


def release(line):
    match = RELEASE.search(line)
    if match:
        return dict(reason=match[1].decode(), duration_ms=int(match[2]), queued_bytes=int(match[3]))


@contextmanager
def private_input(url, output):
    # Expose only an opaque loopback URL in argv. FFmpeg follows the redirect
    # itself, including relative HLS segments. No proxy on the media path.
    path = '/' + secrets.token_urlsafe(24) + ('.m3u8' if output == 'hls' else '.ts')

    class Redirect(BaseHTTPRequestHandler):
        timeout = 1

        def do_GET(self):
            if self.path != path:
                self.send_error(404)
                return
            self.send_response(302)
            self.send_header('Location', url)
            self.end_headers()

        def log_message(self, *_):
            pass

    with HTTPServer(('127.0.0.1', 0), Redirect) as server:
        thread = threading.Thread(target=server.serve_forever, args=(.1,), daemon=True)
        thread.start()
        try:
            yield f'http://127.0.0.1:{server.server_port}{path}'
        finally:
            server.shutdown()
            thread.join()


def child(stack, argv, env, **kwargs):
    # Unbuffered pipes: a quit request to an exited decoder must not fail again on close.
    process = subprocess.Popen(argv, env=env, stdout=subprocess.DEVNULL, bufsize=0, **kwargs)
    stack.enter_context(process)
    stack.callback(stop_process, process)
    return process


def high_water(pid):
    try:
        for line in Path(f'/proc/{pid}/status').read_text().splitlines():
            if line.startswith('VmHWM:'):
                return int(line.split()[1])
    except OSError:
        pass
    return None


def wait_json(url, process, key, cancelled):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline and process.poll() is None and not cancelled():
        try:
            with HTTP.open(url, timeout=1) as response:
                if key is None:
                    return
                rows = json.loads(response.read(65536))[key]
                if rows and rows[0]['ingested'] >= 65536:
                    return rows[0]['content_id']
        except (OSError, ValueError, HTTPException):
            pass
        time.sleep(.1)
    raise RuntimeError('setup failed')


def local_feed(stack, env, base, cancelled):
    # One fresh, non-announced, CBR broadcast. No registry or captured media.
    producer = child(stack, ['ffmpeg', '-nostdin', '-loglevel', 'error', '-re',
        '-f', 'lavfi', '-i', 'testsrc2=size=320x180:rate=25',
        '-c:v', 'libx264', '-threads', '1', '-preset', 'veryfast', '-g', '25',
        '-keyint_min', '25', '-sc_threshold', '0', '-b:v', '600k',
        '-maxrate', '600k', '-bufsize', '1200k', '-muxrate', '1000000',
        '-f', 'mpegts', '-method', 'PUT', base + '/broadcast/fixture'],
        env, stderr=subprocess.DEVNULL)
    return wait_json(base + '/broadcasts', producer, 'broadcasts', cancelled), producer


def setup(stack, args, env, cancelled):
    if args.profile == 'reference':
        return 'http://127.0.0.1:6878/ace/getstream?id=' + os.environ['ACE_CONTENT_ID'], None, None
    with socket.socket() as http, socket.socket() as rtmp:
        http.bind(('127.0.0.1', 0))
        rtmp.bind(('127.0.0.1', 0))
        bind = f'127.0.0.1:{http.getsockname()[1]}'
        rtmp_bind = f'127.0.0.1:{rtmp.getsockname()[1]}'
    base = 'http://' + bind
    data = stack.enter_context(tempfile.TemporaryDirectory(prefix='outpace-trial-'))
    settings = dict(env, OUTPACE_BIND=bind, OUTPACE_RTMP_BIND=rtmp_bind,
                    OUTPACE_PEER_LISTEN='127.0.0.1:18622', OUTPACE_DATA_DIR=data,
                    OUTPACE_CACHE_DIR=data + '/cache', OUTPACE_ENABLE_INBOUND='0',
                    OUTPACE_ENABLE_SEEDING='0')
    if args.profile == 'prior':
        settings.update(PRIOR)
    if args.source == 'local':
        settings['OUTPACE_BROADCAST_OPTIONS'] = json.dumps(
            {'fixture': {'bitrate_bytes_per_sec': 125000, 'piece_length': 65536}})
    server = child(stack, [args.outpace, '--no-config', 'serve'], settings, stderr=subprocess.PIPE)
    wait_json(base + '/healthz', server, None, cancelled)
    if args.source == 'local':
        cid, producer = local_feed(stack, env, base, cancelled)
    else:
        cid, producer = os.environ['ACE_CONTENT_ID'], None
    suffix = '.m3u8' if args.output == 'hls' else ''
    return base + '/streams/ace/cid:' + cid + suffix, server, producer


def observe(stack, args, env, url, server, producer, report, cancelled):
    url = stack.enter_context(private_input(url, args.output))
    command = ['ffmpeg', '-hide_banner', '-nostats', '-loglevel', 'repeat+level+info',
               '-analyzeduration', str(ANALYZE_US), '-probesize', str(PROBE_BYTES)]
    if args.output == 'hls':
        command += ['-prefer_x_start', '1']
    command += ['-i', url, '-map', '0:v:0', '-vf', 'realtime,showinfo=checksum=0',
                '-fps_mode', 'passthrough', '-f', 'null', '-']
    clock = time.monotonic
    start = clock()
    player = child(stack, command, env, stdin=subprocess.PIPE, stderr=subprocess.PIPE)
    progress = Progress()
    sel = stack.enter_context(selectors.DefaultSelector())
    sel.register(player.stderr, selectors.EVENT_READ)
    if server:
        sel.register(server.stderr, selectors.EVENT_READ)
    partial = {}
    server_pid = server.pid if server else args.reference_pid
    next_sample = 0
    while True:
        now = clock() - start
        if cancelled():
            outcome = 'interrupted'
            break
        if now >= next_sample:
            for role, pid in [('decoder', player.pid), ('server', server_pid)]:
                if pid:
                    peak = high_water(pid)
                    if peak:
                        key = role + '_peak_kib'
                        report[key] = max(report[key] or 0, peak)
            next_sample = now + .5
        if server and server.poll() is not None:
            outcome = 'server_exit'
            break
        if producer and producer.poll() is not None:
            outcome = 'producer_exit'
            break
        # Drain the final pipe contents before classifying a decoder exit.
        if player.poll() is not None and player.stderr.fileno() not in sel.get_map():
            outcome = 'early_exit'
            break
        end, outcome = progress.deadline(args.seconds)
        if now >= end:
            now = end
            break
        for key, _ in sel.select(min(.25, end - now)):
            data = os.read(key.fd, 65536)
            if not data:
                sel.unregister(key.fileobj)
                continue
            received = clock() - start
            if received > end:
                continue
            lines = (partial.get(key.fd, b'') + data).split(b'\n')
            partial[key.fd] = lines.pop()[-65536:]
            for line in lines:
                if key.fileobj is player.stderr:
                    progress.line(line, received)
                elif report['startup_release'] is None:
                    report['startup_release'] = release(line)
    if outcome == 'complete' and player.poll() is not None:
        outcome = 'early_exit'
    report.update(progress.report(now, outcome))
    if player.poll() is not None:
        report['decoder_shutdown'] = 'self'
    else:
        try:
            player.stdin.write(b'q\n')
            player.stdin.flush()
            # Keep draining during graceful shutdown, without counting cleanup messages.
            deadline = clock() + STOP_GRACE
            while player.poll() is None and clock() < deadline:
                for key, _ in sel.select(.05):
                    if not os.read(key.fd, 65536):
                        sel.unregister(key.fileobj)
        except OSError:
            pass
        # FFmpeg cannot act on the request while blocked on a silent input. Cleanup
        # then kills it, which says nothing about the window already scored.
        report['decoder_shutdown'] = 'forced' if player.poll() is None else 'requested'
    report['decoder_exit'] = player.poll()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--profile', required=True, choices=('current', 'prior', 'reference'))
    parser.add_argument('--source', choices=('local', 'live'), default='local')
    parser.add_argument('--output', choices=('ts', 'hls'), required=True)
    parser.add_argument('--seconds', type=int, default=600, choices=range(1, 601), metavar='1..600')
    parser.add_argument('--outpace', type=Path, help='release binary for current/prior')
    parser.add_argument('--warp-off', action='store_true', help='attest WARP is off for live trials')
    parser.add_argument('--reference-pid', type=int,
                        help='host PID for read-only reference VmHWM sampling on Linux')
    parser.add_argument('--reference-max-gap', type=float, metavar='SECONDS',
                        help='maximum post-start gap over three valid matched reference trials')
    args = parser.parse_args()
    if args.reference_pid is not None and (args.profile != 'reference' or args.reference_pid <= 0):
        parser.error('reference PID must be positive and applies only to the reference')
    if args.reference_max_gap is not None and (
            not math.isfinite(args.reference_max_gap) or not 0 <= args.reference_max_gap <= 600
            or args.source != 'live' or args.profile == 'reference' or args.seconds != 600):
        parser.error('reference maximum must be in 0..600 for a 600 s live candidate trial')
    if args.source == 'live' and (not args.warp_off or not re.fullmatch(
            r'[0-9a-fA-F]{40}', os.environ.get('ACE_CONTENT_ID', ''))):
        parser.error('live trials require --warp-off and a private ACE_CONTENT_ID')
    if args.profile == 'reference':
        if args.source != 'live' or args.output != 'ts':
            parser.error('reference requires --source live --output ts and a fresh engine on 6878')
    elif args.outpace is None or not args.outpace.is_file() or not os.access(args.outpace, os.X_OK):
        parser.error('supply the release executable with --outpace')
    else:
        args.outpace = args.outpace.resolve()
    interrupted = False

    def cancel(*_):
        nonlocal interrupted
        interrupted = True

    signal.signal(signal.SIGTERM, cancel)
    signal.signal(signal.SIGINT, cancel)
    # Leave SIGHUP ignored under nohup.
    if signal.getsignal(signal.SIGHUP) != signal.SIG_IGN:
        signal.signal(signal.SIGHUP, cancel)
    env = {k: v for k, v in os.environ.items() if not k.startswith('OUTPACE_')
           and not k.lower().endswith('_proxy')
           and k not in ('ACE_CONTENT_ID', 'FFREPORT', 'AV_LOG_FORCE_COLOR')}
    report = dict(source=args.source, profile=args.profile, output=args.output,
                  window_s=args.seconds, decoder_peak_kib=None, server_peak_kib=None,
                  startup_release=None, decoder_exit=None, decoder_shutdown=None,
                  cleanup_failed=False, analyzeduration_us=ANALYZE_US, probesize=PROBE_BYTES,
                  **Progress().report(0, 'setup_failed'))
    try:
        with ExitStack() as stack:
            try:
                url, server, producer = setup(stack, args, env, lambda: interrupted)
                observe(stack, args, env, url, server, producer, report, lambda: interrupted)
            except FAILURES:
                if interrupted:
                    report['outcome'] = 'interrupted'
    except FAILURES:
        # Keep the observed outcome. Owned processes or files may remain.
        report['cleanup_failed'] = True
    report['reference_max_gap_s'] = args.reference_max_gap
    report['criteria'] = criteria(report, args.reference_max_gap)
    print(json.dumps(report, allow_nan=False, sort_keys=True))
    if interrupted:
        return 130
    return 0 if report['outcome'] == 'complete' and not report['cleanup_failed'] else 2


if __name__ == '__main__':
    raise SystemExit(main())
