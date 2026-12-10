#!/usr/bin/env python3
"""Resource validation for semidbm correction orders.

This exercises the repeated trial-correction scenario from the
correction-order design:

* three single-byte keys each hold one independently generated, hard to
  compress 128 KiB body, and one subscriber has confirmed every change;
* the first key is rewritten by two correction orders, both left in
  place, while the second key goes through 160 correction orders, each
  withdrawn immediately after a successful submission;
* after the subscriber confirms everything and the database is
  compacted, the actual disk usage (all managed files plus
  deleted-but-still-open files) may grow by at most 8 MiB relative to
  the initial compacted database;
* after reopening, the first key can still be withdrawn in reverse
  order (the later order first, then the earlier one), yielding the
  corresponding old values, and the second key is back to its original
  body unchanged.

Usage (each step is a separate process, as required):

    correction_perf.py init  <dbdir> <manifest>
    correction_perf.py run   <dbdir> <manifest> <report>
    correction_perf.py check <dbdir> <manifest> <report>
"""

import json
import os
import random
import shutil
import sys

VALUE_SIZE = 128 * 1024
TRIAL_ORDERS = 160
KEY1_ORDERS = 2
TOTAL_ORDERS = TRIAL_ORDERS + KEY1_ORDERS  # order ids 1..162
MAX_DISK_GROWTH_BYTES = 8 * 1024 * 1024

KEY1 = b'k1'
KEY2 = b'k2'
KEY3 = b'k3'
KEYS = (KEY1, KEY2, KEY3)

INITIAL_SEED = 1000
# Every replacement value is independently generated and hard to
# compress: a fresh deterministic stream per (key, order id).
REPLACEMENT_SEED_BASE = 100000


def value_for(seed):
    return random.Random(seed).randbytes(VALUE_SIZE)


def initial_value(key):
    return value_for(INITIAL_SEED + key[0])


def replacement_value(key, order_id):
    return value_for(REPLACEMENT_SEED_BASE + key[0] * 100000 + order_id)


def disk_usage_bytes(dbdir):
    """Actual disk usage of the db: managed files + deleted open files."""
    total = 0
    for name in os.listdir(dbdir):
        path = os.path.join(dbdir, name)
        if os.path.isfile(path):
            total += os.stat(path).st_blocks * 512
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
        shutil.rmtree(dbdir)
    db = semidbm.open(dbdir, 'n')
    for key in KEYS:
        db[key] = initial_value(key)
    # A subscriber that has already confirmed every initial change.
    subscriber = db.register_subscriber('auditor')
    for change in subscriber.claim():
        subscriber.ack(int(change))
    db.sync()
    db.compact()
    db.close()
    manifest = {
        'initial_disk_bytes': disk_usage_bytes(dbdir),
        'initial_files': sorted(os.listdir(dbdir)),
        'initial_values': {key.decode(): INITIAL_SEED + key[0]
                           for key in KEYS},
    }
    with open(manifest_path, 'w') as f:
        json.dump(manifest, f, indent=2)
    print('init: initial disk usage = %.2f MiB (%s)'
          % (manifest['initial_disk_bytes'] / 2**20,
             manifest['initial_files']))


def cmd_run(dbdir, manifest_path, report_path):
    import semidbm
    with open(manifest_path) as f:
        manifest = json.load(f)
    db = semidbm.open(dbdir, 'c')
    subscriber = db.register_subscriber('auditor')

    original_key2 = db[KEY2]
    # Order ids 1 and 2: two successive corrections on key 1, neither
    # withdrawn during the run.
    order_1 = db.submit_correction(
        '1', {KEY1: replacement_value(KEY1, 1)})
    order_2 = db.submit_correction(
        '2', {KEY1: replacement_value(KEY1, 2)})
    key1_after_order_1 = replacement_value(KEY1, 1)

    # Order ids 3..162: 160 trial corrections on key 2, each withdrawn
    # right after a successful submission.
    for order_id in range(3, 3 + TRIAL_ORDERS):
        position = db.submit_correction(
            str(order_id),
            {KEY2: replacement_value(KEY2, order_id)})
        withdraw_position = db.withdraw_correction(str(order_id))
        assert isinstance(position, int)
        assert isinstance(withdraw_position, int)
        # The trial correction never leaves a trace in the live value.
        assert db[KEY2] == original_key2

    # The subscriber confirms every produced change, then the database is
    # compacted.  No other active read transactions or holds exist.
    for change in subscriber.claim():
        subscriber.ack(int(change))
    assert subscriber.pending == 0
    db.compact()

    final_disk = disk_usage_bytes(dbdir)
    disk_growth = final_disk - manifest['initial_disk_bytes']
    disk_ok = disk_growth <= MAX_DISK_GROWTH_BYTES

    report = {
        'initial_disk_bytes': manifest['initial_disk_bytes'],
        'final_disk_bytes': final_disk,
        'disk_growth_bytes': disk_growth,
        'disk_budget_bytes': MAX_DISK_GROWTH_BYTES,
        'disk_ok': disk_ok,
        'key1_order_positions': [order_1, order_2],
        'key1_value_after_order_1_seed':
            REPLACEMENT_SEED_BASE + KEY1[0] * 100000 + 1,
        'key2_initial_seed': INITIAL_SEED + KEY2[0],
        'trial_order_count': TRIAL_ORDERS,
    }
    with open(report_path, 'w') as f:
        json.dump(report, f, indent=2)
    print('run: disk usage grew by %.2f MiB (budget 8 MiB)'
          % (disk_growth / 2**20))

    # The two key-1 orders remain unwithdrawn at compaction time; their
    # eligibility is exercised after reopening in the check phase.
    assert db[KEY2] == original_key2
    assert db[KEY1] == replacement_value(KEY1, 2)
    assert db.correction_blocking_keys('2') == []
    db.close()
    if not disk_ok:
        raise SystemExit('FAIL: disk growth exceeds budget')
    print('run: OK')


def cmd_check(dbdir, manifest_path, report_path):
    import semidbm
    with open(manifest_path) as f:
        manifest = json.load(f)
    with open(report_path) as f:
        report = json.load(f)
    db = semidbm.open(dbdir, 'c')
    # Key 2's trial corrections were all withdrawn and never stuck.
    assert db[KEY2] == value_for(manifest['initial_values']['k2'])
    assert db[KEY3] == value_for(manifest['initial_values']['k3'])
    for order_id in range(3, 3 + TRIAL_ORDERS):
        assert db.correction_is_withdrawn(str(order_id))
    # After reopening, withdraw the later key-1 order first: key 1 goes
    # back to the order-1 body, and order 1 regains withdrawal eligibility.
    assert db[KEY1] == replacement_value(KEY1, 2)
    db.withdraw_correction('2')
    assert db[KEY1] == value_for(
        report['key1_value_after_order_1_seed'])
    assert db.correction_blocking_keys('1') == []
    db.withdraw_correction('1')
    assert db[KEY1] == value_for(manifest['initial_values']['k1'])
    assert db.correction_is_withdrawn('1')
    assert db.correction_is_withdrawn('2')
    # All three keys still exist with their full 128 KiB bodies.
    for key in KEYS:
        assert len(db[key]) == VALUE_SIZE
    db.close()
    print('check: final database contents and order states are correct')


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
        cmd_check(dbdir, argv[3], argv[4])
    else:
        raise SystemExit('unknown command %r' % command)


if __name__ == '__main__':
    main(sys.argv)
