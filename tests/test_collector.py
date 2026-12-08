import importlib.util
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
import threading

from plugin.activity.collector import Collector


class CollectorTests(unittest.TestCase):
    def setUp(self):
        self.procs = []
        self.c = Collector(snapshot=lambda keys: {k: sum(p["status"] == "running" and p["session_key"] == k
                                                          for p in self.procs) for k in keys})

    def start(self, sid="parent", turn="turn", key="route", guild="123", thread="456"):
        self.c.start(sid, turn, key, guild, thread)

    def test_foreground_generation_and_wire_shape(self):
        self.start()
        self.start(turn="next")
        self.c.end(session_id="parent", turn_id="turn")
        self.assertEqual(self.c.get_rows(), [dict(guild_id="123", thread_id="456", main=True,
                                                  workers=None, processes=0, needs_input=False)])
        self.c.end(session_id="parent", turn_id="next")
        self.assertEqual(self.c.get_rows(), [])

    def test_nested_workers_survive_parent_and_clear_requests(self):
        self.start()
        for parent, child in [('parent', 'child'), ('child', 'grand'), ('child', 'grand')]:
            self.c.child_start(parent, child)
        self.c.end('parent', 'turn')
        self.c.request('grand', 'A')
        self.c.request('grand', 'B')
        self.c.resolved('grand', 'A')
        self.c.child_stop('parent', 'child')
        row, = self.c.get_rows()
        self.assertEqual((row['main'], row['workers'], row['needs_input']), (False, None, True))
        self.c.child_stop('child', 'grand')
        self.assertEqual(self.c.get_rows(), [])

    def test_reader_aggregates_only_authorized_keys_and_preserves_unknown(self):
        values = {'route': dict(main=None, workers=2, processes=1),
                  'second': dict(main=1, workers=0, processes=None), 'denied': None}
        self.c = Collector(lambda keys: values, authoritative=True)
        for key in values:
            self.start(sid=key, key=key)
        self.c.request('denied', 'private')
        row, = self.c.get_rows()
        self.assertEqual(row, dict(guild_id='123', thread_id='456', main=True,
                                   workers=2, processes=None, needs_input=False))
        values['second']['main'] = 0
        self.assertIsNone(self.c.get_rows()[0]['main'])
        values['route']['main'] = 0
        values['second']['workers'] = None
        row, = self.c.get_rows()
        self.assertIs(row['main'], False)  # current reader beats observed foreground hooks
        self.assertIsNone(row['workers'])
        values.clear()
        self.assertEqual(self.c.get_rows(), [])  # no fallback on refusal or unavailable sample

    def test_child_lifecycle_is_not_an_execution_bracket(self):
        self.start()
        self.c.child_start('parent', 'queued-or-finishing')
        self.c.end('parent', 'turn')
        row, = self.c.get_rows()
        self.assertIsNone(row['workers'])
        self.c.child_stop('parent', 'queued-or-finishing')
        self.assertEqual(self.c.get_rows(), [])

    def test_process_only_rows_join_exact_route_across_profile_and_exit(self):
        self.start(key="alpha:route")
        self.start(sid="other", key="alpha:other")
        for sid in ("parent", "other"):
            self.c.end(sid, "turn")
        self.procs.extend(dict(session_key=key, status=status, command="private") for key, status in
                          [("alpha:route", "running"), ("alpha:other", "running"),
                           ("beta:route", "running"), ("alpha:route", "exited")])
        row, = self.c.get_rows()
        self.assertEqual((row['processes'], row['main']), (2, False))
        self.procs.clear()
        self.assertEqual(self.c.get_rows(), [])

    def test_missing_snapshot_or_lifecycle_pair_is_not_idle(self):
        self.c = Collector(lambda keys: {}, main=False, inputs=False)
        self.c.route('route', '123', '456')
        self.assertEqual(self.c.get_rows(), [dict(guild_id='123', thread_id='456', main=None,
                                                  workers=None, processes=None, needs_input=None)])

    def test_reset_removes_only_old_root_and_its_descendants(self):
        self.start()
        self.c.child_start('parent', 'child')
        self.c.request('child', 'prompt')
        self.start(sid='replacement', turn='second')
        self.c.finalize('parent')
        self.assertEqual(self.c.get_rows(), [dict(guild_id='123', thread_id='456', main=True,
                                                  workers=None, processes=0, needs_input=False)])
        self.c.close()
        self.assertEqual(self.c.get_rows(), [])


    def test_compression_moves_live_owners_before_turn_end(self):
        self.start()
        self.c.child_start('parent', 'child')
        self.c.compacted(old_session_id='parent', session_id='next')
        self.c.end('next', 'turn')
        self.c.child_stop('next', 'child')
        self.assertEqual(self.c.get_rows(), [])

    def test_invalid_thread_identity_creates_no_route(self):
        for guild, thread in [('abc', '123'), ('1', None), ('1', '0'), ('1', '１２')]:
            self.start(guild=guild, thread=thread)
        self.assertEqual(self.c.get_rows(), [])


    def test_key_only_human_wait_needs_no_session_id(self):
        self.start()
        self.c.request('', 'one', session_key='unrelated')
        self.assertFalse(self.c.get_rows()[0]['needs_input'])
        self.c.request('', 'one', session_key='route')
        self.assertTrue(self.c.get_rows()[0]['needs_input'])
        self.c.resolved('', 'one', session_key='route')
        self.assertFalse(self.c.get_rows()[0]['needs_input'])


    def test_unload_cannot_republish_a_late_start(self):
        self.c.close()
        self.start()
        self.assertEqual(self.c.get_rows(), [])


class SamplingTests(unittest.TestCase):
    def test_slow_source_does_not_block_reader_or_claim_zero(self):
        from plugin.activity.collector import ActivitySampler
        entered = threading.Event()
        release = threading.Event()

        def read(key):
            self.assertEqual(key, 'route')
            entered.set()
            release.wait(3)
            return 0

        sampler = ActivitySampler(read)
        try:
            self.assertEqual(sampler.counts({'route'}), {})
            self.assertTrue(entered.wait(1))
            self.assertEqual(sampler.counts({'route'}), {})
        finally:
            release.set()
            sampler.close()


class NativePluginTests(unittest.TestCase):
    def test_discover_register_mount_and_observe_real_process(self):
        mode = os.environ.get('HERMES_ACTIVITY_TEST_MODE')
        if mode is not None:
            self.assertIn(mode, ('reader', 'legacy'))
        elif not importlib.util.find_spec('hermes_cli'):
            self.skipTest('requires Hermes runtime')
        # Run core imports under a fresh profile in a subprocess, never the operator's home.
        root = Path(__file__).resolve().parents[1]
        with tempfile.TemporaryDirectory() as scratch:
            home = Path(scratch) / '.hermes'
            plugin = home / 'plugins' / 'hermes-agents-activity-for-discord'
            shutil.copytree(root / 'plugin', plugin, ignore=shutil.ignore_patterns('__pycache__'))
            (home / 'config.yaml').write_text(
                'plugins:\n  entries:\n    hermes-agents-activity-for-discord:\n      settings:\n'
                '        allowed_origins: ["chrome-extension://' + 'a' * 32 + '"]\n')
            env = dict(PATH=os.environ['PATH'], HOME=scratch, HERMES_HOME=str(home), TMPDIR=scratch,
                       PYTHONPATH=os.environ.get('PYTHONPATH', ''), PYTHONDONTWRITEBYTECODE='1',
                       DISCORD_ACTIVITY_TOKEN='fixture-token')
            result = subprocess.run([sys.executable, '-B', str(root / 'tests/native_fixture.py')], cwd=scratch,
                                    env=env, timeout=45, text=True, capture_output=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            if mode:
                self.assertIn(f'PASS {mode}:', result.stdout)
