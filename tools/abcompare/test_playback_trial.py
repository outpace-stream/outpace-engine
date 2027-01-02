"""Offline tests with synthetic decoder messages and owned loopback processes."""
from contextlib import ExitStack
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import playback_trial as trial


BASE = b'[Parsed_showinfo_1 @ 0x1234] [info] config in time_base: 1/1000, frame_rate: 25/1'


def frame(pts, duration=.04):
    ticks = 'N/A' if duration == 'N/A' else round(duration * 1000)
    return (f'[Parsed_showinfo_1 @ 0x1234] [info] n:   3 pts: {round(pts * 1000)} pts_time:{pts} '
            f'duration: {ticks} duration_time:{duration} fmt:yuv420p').encode()


class PlaybackTests(unittest.TestCase):
    def test_scoring_starts_at_first_frame_and_includes_terminal_silence(self):
        progress = trial.Progress()
        progress.line(BASE, 0)
        self.assertEqual(progress.deadline(600), (120, 'startup_timeout'))
        self.assertIsNone(progress.report(120, 'startup_timeout')['max_gap_s'])
        progress.line(frame(0), 55)
        progress.line(frame(.04), 55.25)
        progress.line(frame(.04), 56)
        progress.line(frame(0), 57)
        progress.line(frame(100), 58)
        self.assertEqual(progress.deadline(600), (88, 'watchdog'))
        self.assertEqual(progress.deadline(5), (60, 'complete'))
        report = progress.report(60, 'complete')
        self.assertEqual(report['first_frame_s'], 55)
        self.assertEqual(report['max_gap_s'], 2.75)
        self.assertAlmostEqual(report['decoded_s'], .12)
        self.assertEqual(report['nonadvancing_frames'], 2)
        frozen = progress.report(88, 'watchdog')
        self.assertEqual(frozen['max_gap_s'], 30)
        self.assertTrue(frozen['terminal_freeze'])

    def test_variable_duration_overlap_and_unknown_frame_duration(self):
        progress = trial.Progress()
        progress.line(BASE, 0)
        progress.line(frame(-.02), 0)
        progress.line(frame(0, .06), .02)
        self.assertAlmostEqual(progress.report(1, 'complete')['decoded_s'], .08)
        progress.line(frame(.06, 'N/A'), .08)
        self.assertIsNone(progress.report(1, 'complete')['decoded_s'])
        self.assertEqual(progress.frames, 3)

    def test_rounded_pts_time_does_not_accumulate_false_losses(self):
        progress = trial.Progress()
        progress.line(BASE.replace(b'1/1000', b'1001/30000'), 0)
        for i in range(17982):
            elapsed = i * 1001 / 30000
            progress.line((f'[Parsed_showinfo_1 @ 0x1] [info] n: {i} pts: {i} '
                           f'pts_time:{elapsed:g} duration: 1 duration_time:0.0333667').encode(),
                          elapsed)
        self.assertAlmostEqual(progress.report(600, 'complete')['decoded_s'], 599.9994)

    def test_release_and_errors_do_not_copy_untrusted_fields(self):
        line = (b'01:02:03.456 [prebuffer] startup buffer released: reason=BacklogExhausted '
                b'duration_ms=1300 queued_bytes=4321 private metadata')
        self.assertEqual(trial.release(line), dict(reason='BacklogExhausted',
                                                  duration_ms=1300, queued_bytes=4321))
        self.assertIsNone(trial.release(line.replace(b'BacklogExhausted', b'private')))
        progress = trial.Progress()
        progress.line(BASE, 0)
        progress.line(b'[h264 @ 0x1234] [error] private data', 1)
        progress.line(b'[info] private data', 2)
        report = progress.report(3, 'early_exit')
        self.assertEqual(report['ffmpeg_error_lines'], 1)
        self.assertIsNone(report['startup_damage'])
        self.assertNotIn('private', json.dumps(report))
        self.assertIsNone(report['terminal_freeze'])

    def test_damage_is_counted_without_errors_and_split_at_the_first_frame(self):
        # Shapes logged by FFmpeg n9.1 for TS packets with the transport error bit set.
        packet = (b'[in#0/mpegts @ 0x1234] [warning] Packet corrupt (stream = 0, dts = 7).',
                  b'[in#0/mpegts @ 0x1234] [warning] corrupt input packet in stream 0')
        picture = b'[vist#0:0/h264 @ 0x1] [dec:h264 @ 0x2] [warning] corrupt decoded frame'
        progress = trial.Progress()
        progress.line(BASE, 0)
        for line in packet:
            progress.line(line, 0)
        progress.line(frame(0), 1)
        for line in packet + (picture, picture):
            progress.line(line, 1.01)
        report = progress.report(1.02, 'complete')
        self.assertEqual(report['startup_damage'],
                         dict(ffmpeg_error_lines=0, corrupt_packets=1, corrupt_frames=0))
        self.assertEqual((report['ffmpeg_error_lines'], report['corrupt_packets'],
                          report['corrupt_frames']), (0, 2, 2))

    def test_criteria_do_not_infer_lead_or_invent_reference_allowance(self):
        report = dict(window_s=600, decoded_s=599, max_gap_s=1.5, terminal_freeze=False,
                      outcome='complete', decoder_exit=0)
        checks = trial.criteria(report, 1)
        self.assertTrue(checks['gap_within_allowance'])
        self.assertTrue(checks['decoded_599s'])
        self.assertIsNone(checks['no_progressive_depletion'])
        self.assertIsNone(trial.criteria(report, None)['gap_within_allowance'])
        report.update(decoded_s=598.9, decoder_exit=None)
        checks = trial.criteria(report, .99)
        self.assertFalse(checks['gap_within_allowance'])
        self.assertFalse(checks['decoded_599s'])
        self.assertTrue(checks['completed_normally'])
        self.assertIsNone(trial.criteria(dict(report, window_s=60), 1))

    def test_partial_window_keeps_failures_but_grants_no_passes(self):
        progress = trial.Progress()
        progress.line(BASE, 0)
        progress.line(frame(0), 1)
        for outcome in ('early_exit', 'server_exit', 'producer_exit', 'interrupted'):
            report = dict(progress.report(1.1, outcome), window_s=600)
            checks = trial.criteria(report, 1)
            self.assertIs(checks['completed_normally'], False)
            self.assertIsNone(checks['no_terminal_freeze'])
            self.assertIsNone(checks['gap_within_allowance'])
            # The gap itself was observed, so a breach does not depend on the ending.
            self.assertIs(trial.criteria(dict(report, max_gap_s=2), 1)['gap_within_allowance'], False)
        checks = trial.criteria(dict(progress.report(31, 'watchdog'), window_s=600), 1)
        self.assertIs(checks['no_terminal_freeze'], False)
        self.assertIs(checks['gap_within_allowance'], False)

    def test_fresh_configuration_and_routes(self):
        cid = '0123456789abcdef0123456789abcdef01234567'
        with patch.dict(os.environ, ACE_CONTENT_ID=cid), patch.object(trial, 'child') as child, \
                patch.object(trial, 'wait_json'), ExitStack() as stack:
            args = SimpleNamespace(profile='current', output='hls', source='live', outpace='bin')
            url, _, _ = trial.setup(stack, args, {}, lambda: False)
            self.assertTrue(url.endswith('/streams/ace/cid:' + cid + '.m3u8'))
            _, command, settings = child.call_args.args
            self.assertIn('--no-config', command)
            self.assertTrue(trial.PRIOR.keys().isdisjoint(settings))
            self.assertEqual(settings['OUTPACE_ENABLE_INBOUND'], '0')
            args.profile = 'prior'
            args.output = 'ts'
            url, _, _ = trial.setup(stack, args, {}, lambda: False)
            prior = child.call_args.args[2]
            self.assertNotEqual(prior['OUTPACE_DATA_DIR'], settings['OUTPACE_DATA_DIR'])
            self.assertEqual({key: prior[key] for key in trial.PRIOR},
                             dict(OUTPACE_PREBUFFER_MS='30000', OUTPACE_PREBUFFER_TIMEOUT_MS='15000',
                                  OUTPACE_HLS_STARTUP_SEGMENTS='6'))
            self.assertTrue(url.endswith('/streams/ace/cid:' + cid))
            args.profile = 'reference'
            self.assertEqual(trial.setup(stack, args, {}, lambda: False),
                             ('http://127.0.0.1:6878/ace/getstream?id=' + cid, None, None))
            self.assertEqual(child.call_count, 2)

    def test_live_requires_explicit_prerequisites(self):
        command = [sys.executable, trial.__file__, '--source', 'live', '--profile',
                   'reference', '--output', 'ts']
        for extra, cid in [([], '0123456789abcdef0123456789abcdef01234567'), (['--warp-off'], '')]:
            result = subprocess.run(command + extra, capture_output=True, timeout=5,
                                    env=dict(os.environ, ACE_CONTENT_ID=cid))
            self.assertEqual(result.returncode, 2)
            self.assertIn(b'--warp-off', result.stderr)

    def test_decoder_is_drained_and_reaped_on_silence_or_early_exit(self):
        for mode, expected in [('silent', 'startup_timeout'), ('stuck', 'watchdog'),
                               ('exit', 'early_exit'), ('cancel', 'interrupted')]:
            with self.subTest(mode), ExitStack() as stack:
                directory = stack.enter_context(tempfile.TemporaryDirectory())
                script = Path(directory) / 'ffmpeg'
                script.write_text(f'''#!{sys.executable}
import sys
assert 'private' not in ' '.join(sys.argv)
if {mode!r} == 'exit':
    sys.exit(1)
if {mode!r} == 'stuck':
    print('x' * 200000, file=sys.stderr)
    print({BASE.decode()!r}, file=sys.stderr)
    print({frame(0).decode()!r}, file=sys.stderr, flush=True)
sys.stdin.readline()
''')
                script.chmod(0o700)
                args = SimpleNamespace(output='ts', seconds=600, reference_pid=None)
                report = dict(decoder_peak_kib=None)
                before = time.monotonic()
                with patch.object(trial, 'STARTUP_TIMEOUT', 1), patch.object(trial, 'WATCHDOG', .2):
                    trial.observe(stack, args, {'PATH': directory}, 'http://127.0.0.1/private',
                                  None, None, report, lambda: mode == 'cancel')
                self.assertEqual(report['outcome'], expected)
                self.assertEqual(report['decoder_exit'], 1 if mode == 'exit' else 0)
                self.assertEqual(report['decoder_shutdown'],
                                 'self' if mode == 'exit' else 'requested')
                self.assertLess(time.monotonic() - before, 5)


CID = '0123456789abcdef0123456789abcdef01234567'
# Both stand-ins append what they saw to LOG, so the tests can check children from outside.
PRELUDE = f"""#!{sys.executable}
import json, os, signal, sys, time
def log(**row):
    with open(os.environ['LOG'], 'a') as out:
        out.write(json.dumps(dict(row, pid=os.getpid(), argv=sys.argv,
                                  env=' '.join(os.environ.values()))) + chr(10))
mode = os.environ['MODE']
"""
OUTPACE = PRELUDE + f"""
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
log(role='server', data=os.environ['OUTPACE_DATA_DIR'])
class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        log(role='request', path=self.path)
        if mode == 'malformed':
            self.wfile.write(b'not http' + bytes([13, 10]))
            return
        self.send_response(503 if mode == 'unready' else 200)
        self.end_headers()
        if self.path == '/broadcasts':
            self.wfile.write(json.dumps(dict(broadcasts=[dict(
                ingested=0 if mode == 'starved' else 65536, content_id='{CID}')])).encode())
        elif self.path.startswith('/streams/'):
            print('[prebuffer] startup buffer released: reason=BacklogExhausted '
                  'duration_ms=515 queued_bytes=65236', file=sys.stderr, flush=True)
            if mode == 'server_exit':
                threading.Timer(.3, os._exit, (1,)).start()
    def log_message(self, *_):
        pass
host, port = os.environ['OUTPACE_BIND'].split(':')
ThreadingHTTPServer((host, int(port)), Handler).serve_forever()
"""
FFMPEG = PRELUDE + f"""
import select, urllib.request
if '-method' in sys.argv:
    log(role='producer')
    time.sleep(1.5 if mode == 'producer_exit' else 60)
    sys.exit(1)
log(role='decoder')
with urllib.request.urlopen(sys.argv[sys.argv.index('-i') + 1]) as response:
    response.read()
print({BASE.decode()!r}, file=sys.stderr)
start = time.monotonic()
n = 0
while True:
    pts = n * 40
    print('[Parsed_showinfo_1 @ 0x1] [info] n:', n, 'pts:', pts, 'pts_time:0 duration: 40 '
          'duration_time:0.04', file=sys.stderr, flush=True)
    n += 1
    if mode == 'eof' and n == 5:
        sys.exit(0)
    wait = max(0, start + n * .04 - time.monotonic())
    if mode == 'blocked':
        time.sleep(wait)
    elif select.select([sys.stdin], [], [], wait)[0]:
        sys.exit(0)
"""


class CommandTests(unittest.TestCase):
    """Run the real command against stand-in binaries on loopback."""
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.log = self.root / 'log'
        (self.root / 'tmp').mkdir()
        for name, text in [('outpace', OUTPACE), ('ffmpeg', FFMPEG)]:
            (self.root / name).write_text(text)
            (self.root / name).chmod(0o700)

    def start(self, mode, output='ts', seconds=1, extra=(), **env):
        self.log.write_text('')
        process = subprocess.Popen(
            [sys.executable, trial.__file__, '--profile', 'current', '--output', output,
             '--seconds', str(seconds), '--outpace', str(self.root / 'outpace'), *extra],
            env=dict(os.environ, PATH=f"{self.root}:{os.environ['PATH']}", MODE=mode,
                     LOG=str(self.log), TMPDIR=str(self.root / 'tmp'), **env),
            stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        self.addCleanup(process.communicate)
        self.addCleanup(process.kill)
        return process

    def rows(self, role):
        # The last line can be half written while children are running.
        lines = self.log.read_text().split('\n')[:-1]
        return [row for row in map(json.loads, lines) if row['role'] == role]

    def finish(self, process, code):
        out, err = process.communicate(timeout=20)
        self.assertEqual(process.returncode, code, err)
        self.assertEqual(err, b'')
        self.assertEqual(out.count(b'\n'), 1)
        self.assertNotIn(CID.encode(), out)
        for role in ('server', 'producer', 'decoder'):
            for row in self.rows(role):
                with self.assertRaises(ProcessLookupError, msg=role):
                    os.kill(row['pid'], 0)
                self.assertNotIn(CID, ' '.join(row['argv']) + row['env'])
        self.assertEqual(list((self.root / 'tmp').iterdir()), [])
        report = json.loads(out)
        self.assertFalse(report['cleanup_failed'])
        return report

    def test_complete_window_follows_the_redirect_and_cleans_up(self):
        for output, suffix in [('ts', ''), ('hls', '.m3u8')]:
            with self.subTest(output):
                report = self.finish(self.start('ok', output), 0)
                self.assertEqual((report['outcome'], report['decoder_shutdown'],
                                  report['decoder_exit']), ('complete', 'requested', 0))
                self.assertGreater(report['decoded_s'], .5)
                self.assertEqual(report['startup_release'], dict(
                    reason='BacklogExhausted', duration_ms=515, queued_bytes=65236))
                self.assertIn('/streams/ace/cid:' + CID + suffix,
                              [row['path'] for row in self.rows('request')])
                argv = self.rows('decoder')[0]['argv']
                for option, value in [('-analyzeduration', trial.ANALYZE_US),
                                      ('-probesize', trial.PROBE_BYTES)]:
                    self.assertEqual(argv[argv.index(option) + 1], str(value))
                    self.assertLess(argv.index(option), argv.index('-i'))
                self.assertEqual('-prefer_x_start' in argv, output == 'hls')

    def test_live_identifier_stays_out_of_children_and_output(self):
        report = self.finish(self.start('ok', extra=('--source', 'live', '--warp-off'),
                                        ACE_CONTENT_ID=CID), 0)
        self.assertEqual(report['source'], 'live')
        self.assertEqual(self.rows('producer'), [])
        self.assertIn('/streams/ace/cid:' + CID, [row['path'] for row in self.rows('request')])

    def test_forced_teardown_does_not_invalidate_a_complete_window(self):
        report = self.finish(self.start('blocked'), 0)
        self.assertEqual((report['outcome'], report['decoder_shutdown'], report['decoder_exit']),
                         ('complete', 'forced', None))
        self.assertIs(report['terminal_freeze'], False)

    def test_exits_before_the_window_ends_are_not_complete(self):
        for mode, outcome in [('eof', 'early_exit'), ('server_exit', 'server_exit'),
                              ('producer_exit', 'producer_exit')]:
            with self.subTest(mode):
                report = self.finish(self.start(mode, seconds=10), 2)
                self.assertEqual(report['outcome'], outcome)
                self.assertGreater(report['advancing_frames'], 0)
                self.assertIsNone(report['terminal_freeze'])
                if mode == 'eof':
                    self.assertEqual((report['decoder_shutdown'], report['decoder_exit']),
                                     ('self', 0))

    def test_signals_cancel_setup_and_playback_promptly(self):
        cases = [('unready', 'request', signal.SIGTERM), ('malformed', 'request', signal.SIGINT),
                 ('starved', 'producer', signal.SIGHUP), ('ok', 'decoder', signal.SIGHUP)]
        for mode, role, signum in cases:
            with self.subTest(mode, signum=signum):
                process = self.start(mode, seconds=30)
                deadline = time.monotonic() + 10
                while not self.rows(role) and time.monotonic() < deadline:
                    time.sleep(.02)
                self.assertTrue(self.rows(role))
                before = time.monotonic()
                process.send_signal(signum)
                report = self.finish(process, 130)
                self.assertLess(time.monotonic() - before, 8)
                self.assertEqual(report['outcome'], 'interrupted')


@unittest.skipUnless(shutil.which('ffmpeg'), 'needs FFmpeg with libx264')
class DecoderTests(unittest.TestCase):
    def test_probing_does_not_hide_startup_or_a_source_stall(self):
        # Real-time source, no Outpace: 0.5 s of backlog, then a 2 s stall at 2 s.
        made = subprocess.run(
            ['ffmpeg', '-v', 'error', '-nostdin', '-f', 'lavfi', '-i', 'testsrc2=size=320x180:rate=25',
             '-t', '12', '-c:v', 'libx264', '-threads', '1', '-preset', 'veryfast', '-g', '25',
             '-b:v', '600k', '-maxrate', '600k', '-bufsize', '1200k', '-muxrate', '1000000',
             '-f', 'mpegts', '-'], capture_output=True)
        if made.returncode:
            self.skipTest('FFmpeg cannot encode the fixture')
        media = made.stdout

        def serve(listener):
            connection, _ = listener.accept()
            with connection:
                connection.recv(65536)
                connection.sendall(b'HTTP/1.0 200 OK\r\nContent-Type: video/mp2t\r\n\r\n')
                start, sent = time.monotonic(), 0
                try:
                    while sent < len(media):
                        elapsed = time.monotonic() - start
                        played = min(elapsed, 2) + max(0, elapsed - 4)
                        end = min(len(media), 65536 + int(played * 125000))
                        connection.sendall(media[sent:end])
                        sent = end
                        time.sleep(.02)
                except OSError:
                    pass

        with socket.create_server(('127.0.0.1', 0)) as listener, ExitStack() as stack:
            thread = threading.Thread(target=serve, args=(listener,), daemon=True)
            thread.start()
            args = SimpleNamespace(output='ts', seconds=6, reference_pid=None)
            report = dict(decoder_peak_kib=None)
            trial.observe(stack, args, dict(os.environ),
                          f'http://127.0.0.1:{listener.getsockname()[1]}/', None, None, report,
                          lambda: False)
        thread.join(5)
        self.assertEqual(report['outcome'], 'complete')
        self.assertLess(report['first_frame_s'], 2)
        self.assertGreater(report['max_gap_s'], 1.2)
