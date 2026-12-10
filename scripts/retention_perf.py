#!/usr/bin/env python
"""The retention capacity scenario, driven in three phases.

This is the executable behind ``test_retention_perf.py``.  Each phase
runs in its own process so disk accounting never counts a deleted-but-
still-open file from an earlier phase:

* run:   open a fresh database and repeatedly replace one key, writing
         144 independently generated, hard to compress 192 KiB values.
         For every version an expiry is registered and the cleanup
         watermark advanced past it, so only the current/previous
         version transitions are ever business visible and each version
         is taken down in the same batch.  Only the first and the last
         version are preserved as investigation evidence; no business
         read transaction is opened.  The database is compacted once at
         the end and the on-disk footprint (including deleted files
         still held open) is reported.
* check: reopen the database independently and verify that the business
         key is gone, both investigation ids still read their own
         preserved values, and closing one investigation leaves the
         other readable.
"""

import json
import os
import sys
from binascii import crc32

# The script always runs with the project on sys.path (the test sets
# PYTHONPATH), but make direct invocation work too.
_PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _PROJECT_DIR not in sys.path:
    sys.path.insert(0, _PROJECT_DIR)

import semidbm   # noqa: E402


VALUE_SIZE = 192 * 1024
VERSION_COUNT = 144
LIMIT_BYTES = 7 * 1024 * 1024
HOT_KEY = b'station/hot'
FIRST_HOLD = 'investigation/first'
LAST_HOLD = 'investigation/last'


def hard_to_compress_value(seed):
    """Deterministic, independently generated incompressible bytes."""
    out = bytearray(VALUE_SIZE)
    x = (seed * 2654435761 + 12345) & 0xffffffff
    for i in range(VALUE_SIZE):
        x = (1103515245 * x + 12345) & 0x7fffffff
        out[i] = x & 0xff
    return bytes(out)


def directory_disk_usage(dbdir):
    """Sum allocated blocks of every file in ``dbdir`` (Linux)."""
    total = 0
    for name in os.listdir(dbdir):
        st = os.stat(os.path.join(dbdir, name))
        total += st.st_blocks * 512
    return total


def phase_run(dbdir, report_path):
    db = semidbm.open(dbdir, 'c')
    first_value = None
    last_value = None
    try:
        for i in range(VERSION_COUNT):
            value = hard_to_compress_value(i)
            if i == 0:
                first_value = value
            if i == VERSION_COUNT - 1:
                last_value = value
            db[HOT_KEY] = value
            db.set_expiry(HOT_KEY, i + 1)
            if i == 0:
                db.preserve_evidence(FIRST_HOLD, HOT_KEY)
            elif i == VERSION_COUNT - 1:
                db.preserve_evidence(LAST_HOLD, HOT_KEY)
            # Advance past the expiry: the version disappears from
            # ordinary reads and key listings in the same batch.
            db.advance_watermark(i + 1)
            assert HOT_KEY not in db
        # Only the two boundary versions are kept as evidence.
        assert db.read_evidence(FIRST_HOLD) == first_value
        assert db.read_evidence(LAST_HOLD) == last_value
        db.compact()
        disk_bytes = directory_disk_usage(dbdir)
    finally:
        db.close()
    report = {
        'version_count': VERSION_COUNT,
        'value_size': VALUE_SIZE,
        'limit_bytes': LIMIT_BYTES,
        'disk_usage_bytes': disk_bytes,
        'first_value_crc': crc32(first_value) & 0xffffffff,
        'last_value_crc': crc32(last_value) & 0xffffffff,
    }
    with open(report_path, 'w') as f:
        json.dump(report, f)
    print('disk usage: %.2f MiB (limit 7 MiB)' %
          (disk_bytes / (1024 * 1024)))


def phase_check(dbdir):
    db = semidbm.open(dbdir, 'c')
    try:
        # The business library no longer carries the hot key.
        assert HOT_KEY not in db
        assert list(db.keys()) == []
        assert db.watermark == VERSION_COUNT
        first_value = hard_to_compress_value(0)
        last_value = hard_to_compress_value(VERSION_COUNT - 1)
        assert db.read_evidence(FIRST_HOLD) == first_value
        assert db.read_evidence(LAST_HOLD) == last_value
        # Close one investigation; the other stays readable.
        db.close_hold(FIRST_HOLD)
        try:
            db.read_evidence(FIRST_HOLD)
        except semidbm.HoldClosed:
            pass
        else:
            raise AssertionError('closed hold still exposes its body')
        assert db.read_evidence(LAST_HOLD) == last_value
    finally:
        db.close()
    print('check ok')


def main(argv):
    if len(argv) < 3:
        sys.stderr.write(
            'usage: retention_perf.py run DBDIR REPORT | check DBDIR\n')
        return 2
    phase = argv[1]
    dbdir = argv[2]
    if phase == 'run':
        if len(argv) != 4:
            sys.stderr.write('run requires DBDIR REPORT\n')
            return 2
        phase_run(dbdir, argv[3])
    elif phase == 'check':
        phase_check(dbdir)
    else:
        sys.stderr.write('unknown phase %r\n' % phase)
        return 2
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv))
