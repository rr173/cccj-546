#!/usr/bin/env python
"""End to end test for the retention capacity scenario.

Drives ``scripts/retention_perf.py`` in two separate processes (run and
check) so the final disk accounting cannot include a deleted-but-open
file left over from the writing process.  After 144 replacements of one
key with independent 192 KiB incompressible values -- each version
expiry-registered and watermark-taken-down, with only the first and last
version held as investigation evidence and no read transactions open --
one compaction must leave the whole database directory within 7 MiB of
actually allocated disk.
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
                      'scripts', 'retention_perf.py')
PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


@unittest.skipUnless(sys.platform.startswith('linux'),
                     'allocated-block disk accounting is Linux specific')
class TestRetentionCapacity(unittest.TestCase):
    def setUp(self):
        self.tempdir = tempfile.mkdtemp(prefix='semidbm_retention_perf_')
        self.dbdir = os.path.join(self.tempdir, 'capacity.db')
        self.report = os.path.join(self.tempdir, 'report.json')

    def tearDown(self):
        shutil.rmtree(self.tempdir)

    def run_phase(self, *args):
        env = dict(os.environ)
        env['PYTHONPATH'] = PROJECT_DIR + os.pathsep + env.get(
            'PYTHONPATH', '')
        proc = subprocess.run(
            [sys.executable, '-E', SCRIPT] + list(args),
            env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        output = proc.stdout.decode('utf-8', 'replace')
        self.assertEqual(proc.returncode, 0,
                         'phase %s failed:\n%s' % (args[0], output))
        return output

    def test_capacity_scenario_stays_within_seven_mib(self):
        self.run_phase('run', self.dbdir, self.report)
        self.run_phase('check', self.dbdir)
        with open(self.report) as f:
            report = json.load(f)
        self.assertEqual(report['version_count'], 144)
        self.assertEqual(report['value_size'], 192 * 1024)
        self.assertLessEqual(report['disk_usage_bytes'],
                             7 * 1024 * 1024, report)


if __name__ == '__main__':
    unittest.main()
