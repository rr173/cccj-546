#!/usr/bin/env python
"""Tests for expiry takedown, cleanup watermarks, investigation holds and
read transactions in semidbm.
"""

import os
import shutil
import struct
import tempfile
try:
    import unittest2 as unittest
except ImportError:
    import unittest

import semidbm
import semidbm.db
from semidbm.loaders.simpleload import SimpleFileLoader


class RetentionTestCase(unittest.TestCase):
    def setUp(self):
        self.tempdir = tempfile.mkdtemp(prefix='semidbm_retention_ut')
        self.dbdir = os.path.join(self.tempdir, 'myfile.db')

    def tearDown(self):
        shutil.rmtree(self.tempdir)

    def open_db_file(self, flag='c', **kwargs):
        return semidbm.open(self.dbdir, flag, **kwargs)

    def retention_filename(self):
        return os.path.join(self.dbdir, 'retention')

    def data_filename(self):
        return os.path.join(self.dbdir, 'data')


class TestExpiryAndWatermark(RetentionTestCase):
    def test_watermark_starts_at_zero_and_persists(self):
        db = self.open_db_file()
        self.assertEqual(db.watermark, 0)
        db.advance_watermark(7)
        self.assertEqual(db.watermark, 7)
        db.close()
        db2 = self.open_db_file()
        self.assertEqual(db2.watermark, 7)
        db2.close()

    def test_watermark_is_monotonic(self):
        db = self.open_db_file()
        db.advance_watermark(5)
        # Re-advancing to the same instant is an idempotent no-op.
        db.advance_watermark(5)
        self.assertEqual(db.watermark, 5)
        # Backwards moves are rejected.
        self.assertRaises(semidbm.WatermarkError, db.advance_watermark, 4)
        self.assertEqual(db.watermark, 5)
        # A real advance still works afterwards.
        db.advance_watermark(6)
        self.assertEqual(db.watermark, 6)
        db.close()

    def test_watermark_rejects_bad_types(self):
        db = self.open_db_file()
        self.assertRaises(semidbm.WatermarkError,
                          db.advance_watermark, 1.5)
        self.assertRaises(semidbm.WatermarkError,
                          db.advance_watermark, True)
        self.assertRaises(semidbm.WatermarkError,
                          db.advance_watermark, '1')
        db.close()

    def test_expiry_registration_and_lookup(self):
        db = self.open_db_file()
        db[b'station/1'] = b'v'
        self.assertIsNone(db.expiry_of(b'station/1'))
        db.set_expiry(b'station/1', 100)
        self.assertEqual(db.expiry_of(b'station/1'), 100)
        # Updating the same version replaces the instant.
        db.set_expiry(b'station/1', 200)
        self.assertEqual(db.expiry_of(b'station/1'), 200)
        db.close()
        db2 = self.open_db_file()
        self.assertEqual(db2.expiry_of(b'station/1'), 200)
        db2.close()

    def test_expiry_requires_live_key(self):
        db = self.open_db_file()
        self.assertRaises(KeyError, db.set_expiry, b'missing', 10)
        db[b'k'] = b'v'
        del db[b'k']
        self.assertRaises(KeyError, db.set_expiry, b'k', 10)
        db.close()

    def test_expiry_must_be_nonnegative_integer_above_watermark(self):
        db = self.open_db_file()
        db[b'k'] = b'v'
        self.assertRaises(semidbm.ExpiryError, db.set_expiry, b'k', -1)
        self.assertRaises(semidbm.ExpiryError, db.set_expiry, b'k', 1.5)
        self.assertRaises(semidbm.ExpiryError, db.set_expiry, b'k', True)
        db.advance_watermark(10)
        self.assertRaises(semidbm.ExpiryError, db.set_expiry, b'k', 10)
        self.assertRaises(semidbm.ExpiryError, db.set_expiry, b'k', 5)
        db.set_expiry(b'k', 11)
        db.close()

    def test_same_value_overwrite_drops_expiry(self):
        db = self.open_db_file()
        db[b'k'] = b'v'
        db.set_expiry(b'k', 100)
        db[b'k'] = b'v'
        self.assertIsNone(db.expiry_of(b'k'))
        db.close()

    def test_delete_and_reinsert_drops_expiry(self):
        db = self.open_db_file()
        db[b'k'] = b'v'
        db.set_expiry(b'k', 100)
        del db[b'k']
        db[b'k'] = b'v'
        self.assertIsNone(db.expiry_of(b'k'))
        db.close()

    def test_watermark_advances_take_down_one_batch(self):
        db = self.open_db_file()
        db[b'a'] = b'1'
        db[b'b'] = b'2'
        db[b'c'] = b'3'
        db.set_expiry(b'a', 10)
        db.set_expiry(b'b', 20)
        db.set_expiry(b'c', 30)
        db.advance_watermark(15)
        # 'a' (expiry 10 <= 15) is taken down in this batch; 'b' and 'c'
        # remain business visible.
        self.assertNotIn(b'a', db)
        self.assertIn(b'b', db)
        self.assertIn(b'c', db)
        db.advance_watermark(20)
        self.assertNotIn(b'b', db)
        self.assertIn(b'c', db)
        self.assertEqual(list(db.keys()), [b'c'])
        self.assertRaises(KeyError, db.__getitem__, b'a')
        self.assertEqual(db[b'c'], b'3')
        db.close()

    def test_takedown_survives_reopen(self):
        db = self.open_db_file()
        db[b'k'] = b'v'
        db.set_expiry(b'k', 10)
        db.advance_watermark(10)
        self.assertNotIn(b'k', db)
        db.close()
        db2 = self.open_db_file()
        self.assertNotIn(b'k', db2)
        self.assertEqual(db2.watermark, 10)
        self.assertIsNone(db2.expiry_of(b'k'))
        db2.close()

    def test_expiry_on_str_key(self):
        db = self.open_db_file()
        db['k'] = 'v'
        db.set_expiry('k', 10)
        self.assertEqual(db.expiry_of(b'k'), 10)
        db.advance_watermark(10)
        self.assertNotIn(b'k', db)
        db.close()

    def test_read_only_cannot_mutate_retention(self):
        db = self.open_db_file()
        db[b'k'] = b'v'
        db.set_expiry(b'k', 10)
        db.close()
        ro = self.open_db_file('r')
        self.assertEqual(ro.watermark, 0)
        self.assertEqual(ro.expiry_of(b'k'), 10)
        self.assertRaises(semidbm.DBMError, ro.set_expiry, b'k', 20)
        self.assertRaises(semidbm.DBMError, ro.advance_watermark, 10)
        ro.close()

    def test_retention_ops_on_closed_db_raise(self):
        db = self.open_db_file()
        db.close()
        self.assertRaises(semidbm.DBMError, db.advance_watermark, 1)
        self.assertRaises(semidbm.DBMError, db.set_expiry, b'k', 1)
        self.assertRaises(semidbm.DBMError, lambda: db.watermark)

    def test_spent_frames_pruned_on_reopen(self):
        db = self.open_db_file()
        # Registrations whose versions die *without* a watermark advance
        # leave dead expiry frames in the append only log.
        for i in range(20):
            db[b'k'] = b'v%d' % i
            db.set_expiry(b'k', 1000 + i)
        db.sync()
        db.close()
        size_before = os.path.getsize(self.retention_filename())
        self.assertGreater(size_before, 200)
        # A writable reopen rewrites the log, dropping every dead frame
        # (only the registration of the current version can remain).
        db2 = self.open_db_file()
        db2.close()
        size_after = os.path.getsize(self.retention_filename())
        self.assertLess(size_after, size_before)
        db3 = self.open_db_file()
        # The current version's registration survives when still live.
        self.assertEqual(db3.expiry_of(b'k'), 1000 + 19)
        db3.close()


class TestInvestigationHolds(RetentionTestCase):
    def test_hold_freezes_value_against_overwrite_delete_takedown(self):
        db = self.open_db_file()
        db[b'k'] = b'v1'
        db.preserve_evidence('case-1', b'k')
        db[b'k'] = b'v2'
        self.assertEqual(db.read_evidence('case-1'), b'v1')
        del db[b'k']
        self.assertEqual(db.read_evidence('case-1'), b'v1')
        db[b'k'] = b'v3'
        db.set_expiry(b'k', 5)
        db.advance_watermark(5)
        self.assertNotIn(b'k', db)
        self.assertEqual(db.read_evidence('case-1'), b'v1')
        db.close()
        db2 = self.open_db_file()
        self.assertEqual(db2.read_evidence('case-1'), b'v1')
        db2.close()

    def test_two_holds_keep_different_versions(self):
        db = self.open_db_file()
        db[b'k'] = b'v1'
        db.preserve_evidence('i1', b'k')
        db[b'k'] = b'v2'
        db.preserve_evidence('i2', b'k')
        db[b'k'] = b'v3'
        self.assertEqual(db.read_evidence('i1'), b'v1')
        self.assertEqual(db.read_evidence('i2'), b'v2')
        db.close()
        db2 = self.open_db_file()
        self.assertEqual(db2.read_evidence('i1'), b'v1')
        self.assertEqual(db2.read_evidence('i2'), b'v2')
        db2.close()

    def test_reusing_id_same_key_keeps_original_version(self):
        db = self.open_db_file()
        db[b'k'] = b'v1'
        db.preserve_evidence('i1', b'k')
        db[b'k'] = b'v2'
        db.preserve_evidence('i1', b'k')
        self.assertEqual(db.read_evidence('i1'), b'v1')
        db.close()

    def test_reusing_id_different_key_raises(self):
        db = self.open_db_file()
        db[b'a'] = b'1'
        db[b'b'] = b'2'
        db.preserve_evidence('i1', b'a')
        self.assertRaises(semidbm.HoldError,
                          db.preserve_evidence, 'i1', b'b')
        # Original hold unaffected.
        self.assertEqual(db.read_evidence('i1'), b'1')
        db.close()

    def test_preserve_requires_live_key(self):
        db = self.open_db_file()
        self.assertRaises(KeyError, db.preserve_evidence, 'i1', b'missing')
        db.close()

    def test_close_hold_blocks_body_and_reuse(self):
        db = self.open_db_file()
        db[b'k'] = b'v'
        db.preserve_evidence('i1', b'k')
        db.close_hold('i1')
        self.assertTrue(db.hold_is_closed('i1'))
        self.assertRaises(semidbm.HoldClosed, db.read_evidence, 'i1')
        self.assertRaises(semidbm.HoldClosed,
                          db.preserve_evidence, 'i1', b'k')
        # Closing twice is fine.
        db.close_hold('i1')
        db.close()
        db2 = self.open_db_file()
        self.assertTrue(db2.hold_is_closed('i1'))
        self.assertRaises(semidbm.HoldClosed, db2.read_evidence, 'i1')
        db2.close()

    def test_closing_one_hold_keeps_other(self):
        db = self.open_db_file()
        db[b'k'] = b'v1'
        db.preserve_evidence('i1', b'k')
        db[b'k'] = b'v2'
        db.preserve_evidence('i2', b'k')
        db.close_hold('i1')
        self.assertRaises(semidbm.HoldClosed, db.read_evidence, 'i1')
        self.assertEqual(db.read_evidence('i2'), b'v2')
        db.close()
        db2 = self.open_db_file()
        self.assertEqual(db2.read_evidence('i2'), b'v2')
        db2.close()

    def test_unknown_hold_id(self):
        db = self.open_db_file()
        self.assertRaises(semidbm.HoldError, db.read_evidence, 'nope')
        self.assertRaises(semidbm.HoldError, db.close_hold, 'nope')
        self.assertRaises(semidbm.HoldError, db.hold_is_closed, 'nope')
        self.assertIsNone(db.get_evidence('nope'))
        db.close()

    def test_bytes_and_str_hold_ids_equivalent(self):
        db = self.open_db_file()
        db[b'k'] = b'v'
        db.preserve_evidence(b'case-9', b'k')
        self.assertEqual(db.read_evidence('case-9'), b'v')
        self.assertEqual(db.read_evidence(b'case-9'), b'v')
        db.close_hold(b'case-9')
        self.assertTrue(db.hold_is_closed('case-9'))
        db.close()

    def test_evidence_handle(self):
        db = self.open_db_file()
        db[b'k'] = b'v'
        evidence = db.preserve_evidence('case-1', b'k')
        self.assertEqual(evidence.id, 'case-1')
        self.assertEqual(evidence.key, b'k')
        self.assertFalse(evidence.closed)
        self.assertEqual(evidence.read(), b'v')
        self.assertEqual(evidence.get(), b'v')
        db.close_hold('case-1')
        self.assertTrue(evidence.closed)
        self.assertRaises(semidbm.HoldClosed, evidence.read)
        fetched = db.get_evidence('case-1')
        self.assertIs(fetched.id, evidence.id)
        db.close()

    def test_holds_survive_compaction_and_reopen(self):
        db = self.open_db_file()
        db[b'k'] = b'v1'
        db.preserve_evidence('i1', b'k')
        db[b'k'] = b'v2'
        db.preserve_evidence('i2', b'k')
        del db[b'k']
        db.compact()
        self.assertEqual(db.read_evidence('i1'), b'v1')
        self.assertEqual(db.read_evidence('i2'), b'v2')
        # A second compaction must keep the remapped locations valid.
        db.compact()
        self.assertEqual(db.read_evidence('i1'), b'v1')
        self.assertEqual(db.read_evidence('i2'), b'v2')
        db.close()
        db2 = self.open_db_file()
        self.assertNotIn(b'k', db2)
        self.assertEqual(db2.read_evidence('i1'), b'v1')
        self.assertEqual(db2.read_evidence('i2'), b'v2')
        db2.close()

    def test_holds_on_different_keys_survive_offset_reuse(self):
        db = self.open_db_file()
        db[b'a'] = b'alpha1'
        db.preserve_evidence('ha', b'a')
        del db[b'a']
        db[b'a'] = b'alpha2'
        db[b'b'] = b'beta1'
        db.preserve_evidence('hb', b'b')
        db.compact()
        db.compact()
        self.assertEqual(db.read_evidence('ha'), b'alpha1')
        self.assertEqual(db.read_evidence('hb'), b'beta1')
        self.assertEqual(db[b'a'], b'alpha2')
        db.close()

    def test_takedown_does_not_resurrect_after_compact(self):
        db = self.open_db_file()
        db[b'k'] = b'v1'
        db.preserve_evidence('i0', b'k')
        for i in range(5):
            db[b'k'] = b'v%d' % i
            db.set_expiry(b'k', i + 1)
            if i == 4:
                db.preserve_evidence('i4', b'k')
            db.advance_watermark(i + 1)
        db.compact()
        self.assertNotIn(b'k', db)
        db.close()
        db2 = self.open_db_file()
        self.assertNotIn(b'k', db2)
        self.assertEqual(db2.read_evidence('i0'), b'v1')
        self.assertEqual(db2.read_evidence('i4'), b'v4')
        db2.close()

    def test_hold_empty_value(self):
        db = self.open_db_file()
        db[b'k'] = b''
        db.preserve_evidence('i1', b'k')
        db[b'k'] = b'x'
        db.compact()
        self.assertEqual(db.read_evidence('i1'), b'')
        db.close()

    def test_held_old_version_kept_beside_live_version_after_compact(self):
        # Regression: the held older version and the business-live version
        # share a key; replay of the compacted file must end on the live
        # value while the hold still reads the old one.
        db = self.open_db_file()
        db[b'k'] = b'old'
        db.preserve_evidence('old', b'k')
        # No snapshot reader is open between the versions, so the version
        # table does not pin the old value.
        db[b'k'] = b'live'
        db.compact()
        self.assertEqual(db[b'k'], b'live')
        self.assertEqual(db.read_evidence('old'), b'old')
        db.compact()
        self.assertEqual(db[b'k'], b'live')
        self.assertEqual(db.read_evidence('old'), b'old')
        db.close()
        db2 = self.open_db_file()
        self.assertEqual(db2[b'k'], b'live')
        self.assertEqual(db2.read_evidence('old'), b'old')
        db2.close()

    def test_three_versions_two_holds_compaction_ordering(self):
        db = self.open_db_file()
        db[b'k'] = b'v1'
        db.preserve_evidence('h1', b'k')
        db[b'k'] = b'v2'
        db.preserve_evidence('h2', b'k')
        db[b'k'] = b'v3'
        db.compact()
        db.compact()
        self.assertEqual(db[b'k'], b'v3')
        self.assertEqual(db.read_evidence('h1'), b'v1')
        self.assertEqual(db.read_evidence('h2'), b'v2')
        db.close()
        db2 = self.open_db_file()
        self.assertEqual(db2[b'k'], b'v3')
        self.assertEqual(db2.read_evidence('h1'), b'v1')
        self.assertEqual(db2.read_evidence('h2'), b'v2')
        db2.close()

    def test_many_reopen_cycles_keep_holds_consistent(self):
        db = self.open_db_file()
        db[b'k'] = b'v'
        db.preserve_evidence('h1', b'k')
        db.close()
        for _ in range(5):
            db = self.open_db_file()
            self.assertEqual(db.read_evidence('h1'), b'v')
            db.compact()
            db.close()
        db = self.open_db_file()
        self.assertEqual(db.read_evidence('h1'), b'v')
        db.close()

    def test_compaction_while_hold_and_transaction_pin_versions(self):
        db = self.open_db_file()
        db[b'k'] = b'v0'
        txn = db.open_read_transaction()
        db[b'k'] = b'v1'
        db.preserve_evidence('h1', b'k')
        db[b'k'] = b'v2'
        db.compact()
        self.assertEqual(txn[b'k'], b'v0')
        self.assertEqual(db.read_evidence('h1'), b'v1')
        self.assertEqual(db[b'k'], b'v2')
        txn.close()
        db.compact()
        self.assertEqual(db.read_evidence('h1'), b'v1')
        self.assertEqual(db[b'k'], b'v2')
        db.close()


class TestReadTransactions(RetentionTestCase):
    def test_transaction_pins_open_time_view(self):
        db = self.open_db_file()
        db[b'a'] = b'1'
        txn = db.open_read_transaction()
        db[b'a'] = b'2'
        db[b'b'] = b'new'
        del db[b'a']
        self.assertEqual(txn[b'a'], b'1')
        self.assertNotIn(b'b', txn)
        self.assertEqual(sorted(txn.keys()), [b'a'])
        self.assertEqual(len(txn), 1)
        self.assertEqual(list(txn.items()), [(b'a', b'1')])
        self.assertEqual(list(txn.values()), [b'1'])
        self.assertEqual(txn.get(b'a'), b'1')
        self.assertIsNone(txn.get(b'b'))
        self.assertEqual(txn.get(b'b', b'def'), b'def')
        txn.close()

    def test_two_transactions_fix_views_before_and_after_watermark(self):
        db = self.open_db_file()
        db[b'k'] = b'before'
        t_before = db.open_read_transaction()
        db.set_expiry(b'k', 10)
        db.advance_watermark(10)
        self.assertNotIn(b'k', db)
        t_after = db.open_read_transaction()
        self.assertEqual(t_before[b'k'], b'before')
        self.assertNotIn(b'k', t_after)
        self.assertRaises(KeyError, t_after.__getitem__, b'k')
        t_before.close()
        t_after.close()
        db.close()

    def test_first_read_inside_transaction_sees_open_time_value(self):
        db = self.open_db_file()
        db[b'k'] = b'open-time'
        txn = db.open_read_transaction()
        db[b'k'] = b'later'
        # The first time the key is ever read inside the txn.
        self.assertEqual(txn[b'k'], b'open-time')
        txn.close()
        db.close()

    def test_transaction_survives_compaction(self):
        db = self.open_db_file()
        db[b'k'] = b'v1'
        txn = db.open_read_transaction()
        for i in range(5):
            db[b'k'] = b'v%d' % i
        db.compact()
        self.assertEqual(txn[b'k'], b'v1')
        self.assertEqual(db[b'k'], b'v4')
        txn.close()
        db.close()

    def test_transaction_context_manager(self):
        db = self.open_db_file()
        db[b'k'] = b'v'
        with db.open_read_transaction() as txn:
            self.assertEqual(txn[b'k'], b'v')
        self.assertTrue(txn.closed)
        self.assertRaises(semidbm.TransactionError, txn.__getitem__, b'k')
        # Closing twice is harmless.
        txn.close()
        db.close()

    def test_transaction_invalidated_on_db_close(self):
        db = self.open_db_file()
        txn = db.open_read_transaction()
        db.close()
        self.assertTrue(txn.closed)
        self.assertRaises(semidbm.TransactionError, txn.__getitem__, b'k')

    def test_transaction_interleaves_with_holds_and_watermark(self):
        db = self.open_db_file()
        db[b'k'] = b'v0'
        txn = db.open_read_transaction()
        db[b'k'] = b'v1'
        db.preserve_evidence('h1', b'k')
        db.set_expiry(b'k', 5)
        db.advance_watermark(5)
        db[b'k'] = b'v2'
        db.compact()
        self.assertEqual(txn[b'k'], b'v0')
        self.assertEqual(db.read_evidence('h1'), b'v1')
        self.assertEqual(db[b'k'], b'v2')
        txn.close()
        db.close()


class TestRetentionCrashRecovery(RetentionTestCase):
    def _append_garbage(self, filename, payload=b'\x01\x02\x03'):
        with open(filename, 'ab') as f:
            f.write(struct.pack('!I', 100))
            f.write(payload)

    def test_partial_retention_frame_is_truncated(self):
        db = self.open_db_file()
        db[b'k'] = b'v'
        db.set_expiry(b'k', 10)
        db.close()
        self._append_garbage(self.retention_filename())
        db2 = self.open_db_file()
        self.assertEqual(db2.expiry_of(b'k'), 10)
        # The db keeps working and appends follow a clean prefix.
        db2[b'k2'] = b'v2'
        db2.set_expiry(b'k2', 20)
        db2.advance_watermark(20)
        self.assertNotIn(b'k2', db2)
        db2.close()
        db3 = self.open_db_file()
        self.assertEqual(db3.watermark, 20)
        db3.close()

    def test_committed_watermark_finishes_takedown_after_crash(self):
        db = self.open_db_file()
        db[b'a'] = b'1'
        db[b'b'] = b'2'
        db.set_expiry(b'a', 30)
        db.set_expiry(b'b', 30)
        db.sync()
        size_before = os.path.getsize(self.data_filename())
        db.advance_watermark(30)
        db.close()
        # Simulate a crash after the retention frame committed but before
        # the tombstone batch reached the data file.
        with open(self.data_filename(), 'r+b') as f:
            f.truncate(size_before)
        db2 = self.open_db_file()
        self.assertEqual(db2.watermark, 30)
        self.assertNotIn(b'a', db2)
        self.assertNotIn(b'b', db2)
        self.assertIsNone(db2.expiry_of(b'a'))
        # New work still works.
        db2[b'c'] = b'3'
        db2.set_expiry(b'c', 40)
        db2.advance_watermark(40)
        self.assertNotIn(b'c', db2)
        db2.close()
        db3 = self.open_db_file()
        self.assertEqual(db3.watermark, 40)
        db3.close()

    def test_torn_watermark_frame_has_no_effect(self):
        db = self.open_db_file()
        db[b'd'] = b'4'
        db.set_expiry(b'd', 50)
        db.advance_watermark(40)
        db.close()
        # A torn frame for an unanswered advance must be all-or-nothing.
        with open(self.retention_filename(), 'ab') as f:
            f.write(struct.pack('!I', 50) + b'junk')
        db2 = self.open_db_file()
        self.assertEqual(db2.watermark, 40)
        self.assertEqual(db2[b'd'], b'4')
        self.assertEqual(db2.expiry_of(b'd'), 50)
        db2.close()

    def test_interrupted_compaction_recovers(self):
        db = self.open_db_file()
        db[b'k'] = b'keep'
        db.preserve_evidence('h1', b'k')
        for i in range(10):
            db[b'x%d' % i] = (b'%d' % i) * 64
        db.compact()
        db.close()
        for name in ('data.compact', 'retention.compact',
                     'changes.compact'):
            with open(os.path.join(self.dbdir, name), 'wb') as f:
                f.write(b'junk')
        db2 = self.open_db_file()
        self.assertEqual(db2.read_evidence('h1'), b'keep')
        db2[b'fresh'] = b'v'
        db2.set_expiry(b'fresh', 90)
        db2.advance_watermark(90)
        self.assertNotIn(b'fresh', db2)
        db2.compact()
        db2.close()
        db3 = self.open_db_file()
        self.assertEqual(db3.read_evidence('h1'), b'keep')
        db3.close()

    def test_closed_hold_id_never_reusable_after_compact(self):
        db = self.open_db_file()
        db[b'k'] = b'v'
        db.preserve_evidence('i1', b'k')
        db.close_hold('i1')
        db.compact()
        db.close()
        db2 = self.open_db_file()
        self.assertRaises(semidbm.HoldClosed,
                          db2.preserve_evidence, 'i1', b'k')
        self.assertRaises(semidbm.HoldClosed, db2.read_evidence, 'i1')
        db2.close()


class TestRetentionModel(RetentionTestCase):
    def test_randomized_against_model(self):
        import random
        rng = random.Random(20261210)
        db = self.open_db_file()
        keyspace = [b'k/%02d' % i for i in range(8)]
        # Model of business-visible state and per-version expiry.
        model = {}                 # key -> value
        model_expiry = {}          # key -> expiry instant
        model_watermark = 0
        model_holds = {}           # id -> (key, value, closed)
        for step in range(500):
            action = rng.randrange(13)
            if action <= 2:
                # Plain assignment: always a fresh version without expiry.
                key = rng.choice(keyspace)
                value = rng.randbytes(rng.randrange(0, 32))
                db[key] = value
                model[key] = value
                model_expiry.pop(key, None)
            elif action == 3 and model:
                key = rng.choice(sorted(model))
                del db[key]
                del model[key]
                model_expiry.pop(key, None)
            elif action == 4 and model:
                # Register/update expiry on the current version.
                key = rng.choice(sorted(model))
                instant = model_watermark + rng.randrange(1, 50)
                db.set_expiry(key, instant)
                model_expiry[key] = instant
            elif action == 5:
                # Advance the watermark.
                target = model_watermark + rng.randrange(0, 6)
                if target < model_watermark:
                    self.assertRaises(semidbm.WatermarkError,
                                      db.advance_watermark, target)
                else:
                    # Equal is an idempotent no-op; greater advances.
                    db.advance_watermark(target)
                    model_watermark = target
                    for key in [k for k, e in model_expiry.items()
                                if e <= target]:
                        model.pop(key, None)
                        model_expiry.pop(key, None)
            elif action == 6 and model:
                # Preserve evidence under a fresh or reused id.
                key = rng.choice(sorted(model))
                hold_id = 'inv-%02d' % rng.randrange(12)
                if hold_id in model_holds:
                    held_key, held_value, closed = model_holds[hold_id]
                    if closed:
                        self.assertRaises(semidbm.HoldClosed,
                                          db.preserve_evidence, hold_id, key)
                        continue
                    if held_key != key:
                        self.assertRaises(semidbm.HoldError,
                                          db.preserve_evidence, hold_id, key)
                        continue
                    db.preserve_evidence(hold_id, key)
                else:
                    db.preserve_evidence(hold_id, key)
                    model_holds[hold_id] = (key, model[key], False)
            elif action == 7 and model_holds:
                hold_id = rng.choice(sorted(model_holds))
                if not model_holds[hold_id][2]:
                    db.close_hold(hold_id)
                    key, value, _ = model_holds[hold_id]
                    model_holds[hold_id] = (key, value, True)
            elif action == 8 and model_holds:
                hold_id = rng.choice(sorted(model_holds))
                key, value, closed = model_holds[hold_id]
                if closed:
                    self.assertRaises(semidbm.HoldClosed,
                                      db.read_evidence, hold_id)
                else:
                    self.assertEqual(db.read_evidence(hold_id), value)
            elif action == 9:
                # Open a snapshot transaction and spot check it later.
                txn = db.open_read_transaction()
                snap = dict(model)
                self.assertEqual(sorted(txn.keys()), sorted(snap))
                for k, v in list(snap.items())[:4]:
                    self.assertEqual(txn[k], v)
                txn.close()
            elif action == 10:
                db.compact()
            elif action == 11:
                # Verify the whole business view against the model.
                self.assertEqual(sorted(db.keys()), sorted(model))
                for k, v in model.items():
                    self.assertEqual(db[k], v)
                for k in model_expiry:
                    self.assertEqual(db.expiry_of(k), model_expiry[k])
                self.assertEqual(db.watermark, model_watermark)
            elif action == 12 and step % 40 == 39:
                # Reopen: all durable state must survive.
                db.close()
                db = self.open_db_file()
        db.close()
        # Final reopen and full verification.
        db = self.open_db_file()
        self.assertEqual(sorted(db.keys()), sorted(model))
        for k, v in model.items():
            self.assertEqual(db[k], v)
        self.assertEqual(db.watermark, model_watermark)
        for hold_id, (key, value, closed) in model_holds.items():
            if closed:
                self.assertTrue(db.hold_is_closed(hold_id))
                self.assertRaises(semidbm.HoldClosed,
                                  db.read_evidence, hold_id)
            else:
                self.assertEqual(db.read_evidence(hold_id), value)
        db.close()


# Run the whole suite again with the simple file loader.
def _open_db_file_simple_loader(self, flag='c', **kwargs):
    if flag == 'c':
        params = semidbm.db._create_default_params(**kwargs)
        params['data_loader'] = SimpleFileLoader()
        return semidbm.db._SemiDBM(self.dbdir, **params)
    return semidbm.open(self.dbdir, flag, **kwargs)


def _make_simple_loader_suite():
    import sys
    module = sys.modules[__name__]
    for name in list(dir(module)):
        cls = getattr(module, name)
        if (isinstance(cls, type) and issubclass(cls, RetentionTestCase)
                and cls is not RetentionTestCase
                and not name.endswith('SimpleLoader')):
            new_cls = type(name + 'SimpleLoader', (cls,),
                           {'open_db_file': _open_db_file_simple_loader})
            globals()[name + 'SimpleLoader'] = new_cls


_make_simple_loader_suite()


if __name__ == '__main__':
    unittest.main()
