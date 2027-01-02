"""Offline tests with synthetic decoder messages and owned loopback processes."""
from contextlib import ExitStack
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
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
        self.assertNotIn('private', json.dumps(report))
        self.assertIsNone(report['terminal_freeze'])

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
        self.assertFalse(checks['completed_normally'])
        self.assertIsNone(trial.criteria(dict(report, window_s=60), 1))

    def test_fresh_configuration_and_routes(self):
        cid = '0123456789abcdef0123456789abcdef01234567'
        with patch.dict(os.environ, ACE_CONTENT_ID=cid), patch.object(trial, 'child') as child, \
                patch.object(trial, 'wait_json'), ExitStack() as stack:
            args = SimpleNamespace(profile='current', output='hls', source='live', outpace='bin')
            url, _, _ = trial.setup(stack, args, {})
            self.assertTrue(url.endswith('/streams/ace/cid:' + cid + '.m3u8'))
            _, command, settings = child.call_args.args
            self.assertIn('--no-config', command)
            self.assertTrue(trial.PRIOR.keys().isdisjoint(settings))
            self.assertEqual(settings['OUTPACE_ENABLE_INBOUND'], '0')
            args.profile = 'prior'
            args.output = 'ts'
            url, _, _ = trial.setup(stack, args, {})
            prior = child.call_args.args[2]
            self.assertNotEqual(prior['OUTPACE_DATA_DIR'], settings['OUTPACE_DATA_DIR'])
            self.assertEqual({key: prior[key] for key in trial.PRIOR},
                             dict(OUTPACE_PREBUFFER_MS='30000', OUTPACE_PREBUFFER_TIMEOUT_MS='15000',
                                  OUTPACE_HLS_STARTUP_SEGMENTS='6'))
            self.assertTrue(url.endswith('/streams/ace/cid:' + cid))
            args.profile = 'reference'
            self.assertEqual(trial.setup(stack, args, {}),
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
                self.assertLess(time.monotonic() - before, 5)
