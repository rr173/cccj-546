#!/usr/bin/env python3
"""Resource validation for semidbm range reviews.

This exercises the scenario where two reviews are held open over a
range covering 2000 cold records of 32 KiB each and two hot records of
128 KiB each, while the hot records are replaced for 96 rounds and the
database is compacted.  It verifies:

* the peak RSS of the database process grows by at most 24 MiB
  relative to the peak before the first review was opened,
* the actual disk usage of the database (all managed files plus
  deleted-but-still-open files) grows by at most 8 MiB relative to the
  initial compacted state, and
* both historical review views and the current key/values remain fully
  readable.

Usage (each step is a separate process, as required):

    review_perf.py init  <dbdir> <manifest>
    review_perf.py run   <dbdir> <manifest> <report>
    review_perf.py check <dbdir> <manifest>

`init` creates the compacted initial database, `run` is the measured
database process, and `check` independently verifies the final
contents.  The memory and disk budgets only apply to `run`.
"""

import json
import os
import random
import resource
import sys

COLD_COUNT = 2000
COLD_SIZE = 32 * 1024
HOT_COUNT = 2
HOT_SIZE = 128 * 1024
ROUNDS = 96
SECOND_REVIEW_AFTER_ROUND = 48

COLD_SEED_BASE = 1000000
HOT_SEED_BASE = 2000000

MAX_RSS_GROWTH_BYTES = 24 * 1024 * 1024
MAX_DISK_GROWTH_BYTES = 8 * 1024 * 1024

# A review range covering every key: [b'', b'\xff').
RANGE_START = b''
RANGE_END = b'\xff'


def cold_key(i):
    return b'cold/%04d' % i


def hot_key(j):
    return b'hot/%d' % j


def cold_value(i):
    # Independently generated, hard to compress.
    return random.Random(COLD_SEED_BASE + i).randbytes(COLD_SIZE)


def hot_value(j, round_number):
    return random.Random(HOT_SEED_BASE + j * 1000 +
                         round_number).randbytes(HOT_SIZE)


def peak_rss_bytes():
    # ru_maxrss is in KiB on Linux.
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024


def disk_usage_bytes(dbdir):
    """Actual disk usage of the db: managed files + deleted open files."""
    total = 0
    for name in os.listdir(dbdir):
        path = os.path.join(dbdir, name)
        if os.path.isfile(path):
            total += os.stat(path).st_blocks * 512
    # Deleted files still held open by this process also count.
    seen_inodes = set()
    proc_fd = '/proc/self/fd'
    if os.path.isdir(proc_fd):
        for fd in os.listdir(proc_fd):
            fd_path = os.path.join(proc_fd, fd)
            try:
                target = os.readlink(fd_path)
                if not target.endswith(' (deleted)'):
                    continue
                st = os.stat(fd_path)
            except OSError:
                continue
            if st.st_ino in seen_inodes:
                continue
            seen_inodes.add(st.st_ino)
            total += st.st_blocks * 512
    return total


def cmd_init(dbdir, manifest_path):
    import semidbm
    if os.path.exists(dbdir):
        import shutil
        shutil.rmtree(dbdir)
    db = semidbm.open(dbdir, 'n')
    for i in range(COLD_COUNT):
        db[cold_key(i)] = cold_value(i)
    for j in range(HOT_COUNT):
        db[hot_key(j)] = hot_value(j, 0)
    db.sync()
    db.compact()
    db.close()
    manifest = {
        'initial_disk_bytes': disk_usage_bytes(dbdir),
        'initial_files': sorted(os.listdir(dbdir)),
    }
    with open(manifest_path, 'w') as f:
        json.dump(manifest, f, indent=2)
    print('init: initial disk usage = %.2f MiB (%s)'
          % (manifest['initial_disk_bytes'] / 2**20,
             manifest['initial_files']))


def verify_view(review, hot_round, label):
    # Read the whole view back one record at a time, checking contents
    # against freshly regenerated expected values (O(1) memory).
    seen_cold = 0
    seen_hot = 0
    previous_key = None
    for key, value in review.items():
        if previous_key is not None:
            assert previous_key < key, 'view is not in key order'
        previous_key = key
        if key.startswith(b'cold/'):
            i = int(key.split(b'/')[1])
            expected = cold_value(i)
            seen_cold += 1
        elif key.startswith(b'hot/'):
            j = int(key.split(b'/')[1])
            expected = hot_value(j, hot_round)
            seen_hot += 1
        else:
            raise AssertionError('unexpected key %r' % key)
        assert value == expected, '%s: wrong value for %r' % (label, key)
    assert seen_cold == COLD_COUNT, (label, seen_cold)
    assert seen_hot == HOT_COUNT, (label, seen_hot)
    print('%s: verified %d cold + %d hot records'
          % (label, seen_cold, seen_hot))


def cmd_run(dbdir, manifest_path, report_path):
    import semidbm
    with open(manifest_path) as f:
        manifest = json.load(f)
    db = semidbm.open(dbdir, 'c')

    baseline_peak_rss = peak_rss_bytes()
    review_a = db.open_review(RANGE_START, RANGE_END)
    review_b = None
    for round_number in range(1, ROUNDS + 1):
        for j in range(HOT_COUNT):
            db[hot_key(j)] = hot_value(j, round_number)
        if round_number == SECOND_REVIEW_AFTER_ROUND:
            review_b = db.open_review(RANGE_START, RANGE_END)
    db.compact()

    # Disk is measured while both reviews are still open, right after
    # the compaction completed.
    final_disk = disk_usage_bytes(dbdir)
    disk_growth = final_disk - manifest['initial_disk_bytes']

    # Both historical views must still be fully readable.
    verify_view(review_a, hot_round=0, label='review A (before round 1)')
    verify_view(review_b, hot_round=SECOND_REVIEW_AFTER_ROUND,
                label='review B (after round 48)')
    # And so are the current key/values.
    for j in range(HOT_COUNT):
        assert db[hot_key(j)] == hot_value(j, ROUNDS)
    for i in range(0, COLD_COUNT, 257):
        assert db[cold_key(i)] == cold_value(i)

    rss_growth = peak_rss_bytes() - baseline_peak_rss
    review_a.abort()
    review_b.abort()
    db.close()

    report = {
        'baseline_peak_rss_bytes': baseline_peak_rss,
        'final_peak_rss_bytes': peak_rss_bytes(),
        'rss_growth_bytes': rss_growth,
        'rss_budget_bytes': MAX_RSS_GROWTH_BYTES,
        'initial_disk_bytes': manifest['initial_disk_bytes'],
        'final_disk_bytes': final_disk,
        'disk_growth_bytes': disk_growth,
        'disk_budget_bytes': MAX_DISK_GROWTH_BYTES,
        'rss_ok': rss_growth <= MAX_RSS_GROWTH_BYTES,
        'disk_ok': disk_growth <= MAX_DISK_GROWTH_BYTES,
    }
    with open(report_path, 'w') as f:
        json.dump(report, f, indent=2)
    print('run: peak RSS grew by %.2f MiB (budget 24 MiB)'
          % (rss_growth / 2**20))
    print('run: disk usage grew by %.2f MiB (budget 8 MiB)'
          % (disk_growth / 2**20))
    if not report['rss_ok']:
        raise SystemExit('FAIL: RSS growth exceeds budget')
    if not report['disk_ok']:
        raise SystemExit('FAIL: disk growth exceeds budget')
    print('run: OK')


def cmd_check(dbdir, manifest_path):
    import semidbm
    db = semidbm.open(dbdir, 'r')
    for i in range(COLD_COUNT):
        assert db[cold_key(i)] == cold_value(i), 'cold record %d' % i
    for j in range(HOT_COUNT):
        assert db[hot_key(j)] == hot_value(j, ROUNDS), 'hot record %d' % j
    assert len(list(db.keys())) == COLD_COUNT + HOT_COUNT
    db.close()
    print('check: final database contents are correct')


def main(argv):
    if len(argv) < 3:
        raise SystemExit(__doc__)
    command = argv[1]
    dbdir = argv[2]
    if command == 'init':
        cmd_init(dbdir, argv[3])
    elif command == 'run':
        cmd_run(dbdir, argv[3], argv[4])
    elif command == 'check':
        cmd_check(dbdir, argv[3])
    else:
        raise SystemExit('unknown command %r' % command)


if __name__ == '__main__':
    main(sys.argv)
