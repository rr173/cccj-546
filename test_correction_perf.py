#!/usr/bin/env python
"""Runs the full correction-order resource scenario as a test.

Drives scripts/correction_perf.py through its three phases, each in a
separate process:

* init:  create the compacted database: three single-byte keys, each
         with an independent 128 KiB body, one subscriber that has
         confirmed every change,
* run:   two correction orders on the first key (both left in place) and
         160 correction orders on the second key, each withdrawn right
         after submission; the subscriber confirms everything and the
         database is compacted,
* check: reopen and verify the disk budget, the reverse-order
         withdrawal of the first key's orders and the second key's
         untouched original body.

The run process must stay within 8 MiB of disk growth (relative to the
initial compacted state, counting deleted files still held open).
"""

import os
import shutil
import subprocess
import sys
import tempfile
try:
    import unittest2 as unittest
except ImportError:
    import unittest


SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                      'scripts', 'correction_perf.py')
PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


@unittest.skipUnless(sys.platform.startswith('linux'),
                     'resource accounting is Linux specific')
class TestCorrectionResourceUsage(unittest.TestCase):
    def setUp(self):
        self.tempdir = tempfile.mkdtemp(prefix='semidbm_corr_perf_ut')
        self.dbdir = os.path.join(self.tempdir, 'perf.db')
        self.manifest = os.path.join(self.tempdir, 'manifest.json')
        self.report = os.path.join(self.tempdir, 'report.json')

    def tearDown(self):
        shutil.rmtree(self.tempdir)

    def run_phase(self, *args):
        env = dict(os.environ)
        env['PYTHONPATH'] = PROJECT_DIR + os.pathsep + env.get(
            'PYTHONPATH', '')
        proc = subprocess.run(
            [sys.executable, SCRIPT] + list(args),
            env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        output = proc.stdout.decode('utf-8', 'replace')
        self.assertEqual(proc.returncode, 0,
                         'phase %s failed:\n%s' % (args[0], output))
        return output

    def test_disk_budget_and_reopen_withdrawal_sequence(self):
        self.run_phase('init', self.dbdir, self.manifest)
        self.run_phase('run', self.dbdir, self.manifest, self.report)
        self.run_phase('check', self.dbdir, self.manifest, self.report)
        import json
        with open(self.report) as f:
            report = json.load(f)
        self.assertTrue(report['disk_ok'], report)
        self.assertLessEqual(report['disk_growth_bytes'],
                             report['disk_budget_bytes'])
        self.assertEqual(report['trial_order_count'], 160)


if __name__ == '__main__':
    unittest.main()
