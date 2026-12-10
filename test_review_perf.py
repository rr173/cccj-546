#!/usr/bin/env python
"""Runs the full range-review resource scenario as a test.

This drives scripts/review_perf.py through its three phases, each in a
separate process as required:

* init:  create the compacted database (2000 cold records of 32 KiB,
         2 hot records of 128 KiB),
* run:   the measured database process: open a review, replace the two
         hot records for 96 rounds, open a second review after round
         48, compact, and read both review views back record by record,
* check: independently verify the final database contents.

The run process must stay within 24 MiB of peak RSS growth (relative to
the peak before the first review was opened) and within 8 MiB of disk
growth (relative to the initial compacted state, counting deleted files
still held open).
"""

import json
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
                      'scripts', 'review_perf.py')
PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


@unittest.skipUnless(sys.platform.startswith('linux'),
                     'resource accounting is Linux specific')
class TestReviewResourceUsage(unittest.TestCase):
    def setUp(self):
        self.tempdir = tempfile.mkdtemp(prefix='semidbm_perf_ut')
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

    def test_review_resource_limits(self):
        self.run_phase('init', self.dbdir, self.manifest)
        self.run_phase('run', self.dbdir, self.manifest, self.report)
        self.run_phase('check', self.dbdir, self.manifest)
        with open(self.report) as f:
            report = json.load(f)
        self.assertLessEqual(report['rss_growth_bytes'],
                             24 * 1024 * 1024, report)
        self.assertLessEqual(report['disk_growth_bytes'],
                             8 * 1024 * 1024, report)


if __name__ == '__main__':
    unittest.main()
