#!/usr/bin/env python
"""Tests for semidbm correction orders (submission and withdrawal)."""

import os
import shutil
import tempfile
try:
    import unittest2 as unittest
except ImportError:
    import unittest

import semidbm
import semidbm.db
import semidbm.corrections
from semidbm import DELETE
from semidbm.delivery import (
    REVISION_PLAIN, REVISION_CORRECTION_SUBMIT,
    REVISION_CORRECTION_WITHDRAW)
from semidbm.exceptions import (
    BatchError, CorrectionError, CorrectionConflict)


class CorrectionTestCase(unittest.TestCase):
    def setUp(self):
        self.tempdir = tempfile.mkdtemp(prefix='semidbm_correction_ut')
        self.dbdir = os.path.join(self.tempdir, 'myfile.db')

    def tearDown(self):
        semidbm.db._write_fault = None
        semidbm.corrections.write_fault = None
        shutil.rmtree(self.tempdir)

    def open_db(self, flag='c'):
        return semidbm.open(self.dbdir, flag)

    def reopen(self):
        return self.open_db('c')


class TestSubmitBasics(CorrectionTestCase):
    def test_submit_returns_position_and_rewrites_keys(self):
        db = self.open_db()
        db[b'a'] = b'A'
        position = db.submit_correction('o1', {b'a': b'B', b'b': b'C'})
        self.assertIsInstance(position, int)
        self.assertEqual(db[b'a'], b'B')
        self.assertEqual(db[b'b'], b'C')
        self.assertEqual(db.correction_order(b'o1').position, position)
        db.close()

    def test_submit_accepts_pairs_and_delete_marker(self):
        db = self.open_db()
        db[b'a'] = b'A'
        db[b'b'] = b'B'
        db.submit_correction(7, [(b'a', b'X'), (b'b', DELETE)])
        self.assertEqual(db[b'a'], b'X')
        self.assertNotIn(b'b', db)
        db.close()

    def test_submit_records_deleted_keys_as_owned(self):
        db = self.open_db()
        db[b'a'] = b'A'
        db.submit_correction('o', {b'a': DELETE})
        self.assertEqual(db.correction_blocking_keys('o'), [])
        # Withdrawing restores the deleted key.
        db.withdraw_correction('o')
        self.assertEqual(db[b'a'], b'A')
        db.close()

    def test_duplicate_order_id_rejected_even_after_withdrawal(self):
        db = self.open_db()
        db[b'a'] = b'A'
        db.submit_correction('o', {b'a': b'B'})
        db.withdraw_correction('o')
        with self.assertRaises(CorrectionError):
            db.submit_correction('o', {b'a': b'C'})
        db.close()

    def test_empty_and_duplicate_key_batches_rejected(self):
        db = self.open_db()
        with self.assertRaises(BatchError):
            db.submit_correction('o', {})
        db[b'a'] = b'A'
        with self.assertRaises(BatchError):
            db.submit_correction('o', [(b'a', b'X'), (b'a', b'Y')])
        with self.assertRaises(BatchError):
            db.submit_correction('o2', {b'missing': DELETE})
        db.close()

    def test_submitted_order_is_current_source_of_its_keys(self):
        db = self.open_db()
        db[b'a'] = b'A'
        db.submit_correction('o', {b'a': b'B'})
        order = db.correction_order('o')
        self.assertEqual(order.keys, [b'a'])
        self.assertFalse(order.withdrawn)
        self.assertTrue(order.eligible)
        self.assertEqual(order.blocking_keys(), [])
        db.close()


class TestWithdrawalEligibility(CorrectionTestCase):
    def test_two_orders_first_blocked_until_second_withdrawn(self):
        db = self.open_db()
        db[b'k'] = b'A'
        p1 = db.submit_correction('1', {b'k': b'B'})
        p2 = db.submit_correction('2', {b'k': b'C'})
        self.assertEqual(db[b'k'], b'C')
        conflict = None
        try:
            db.withdraw_correction('1')
        except CorrectionConflict as exc:
            conflict = exc
        self.assertIsNotNone(conflict)
        self.assertEqual(conflict.blocking_keys, (b'k',))
        w2 = db.withdraw_correction('2')
        self.assertEqual(db[b'k'], b'B')
        # First order regained eligibility.
        self.assertEqual(db.correction_blocking_keys('1'), [])
        w1 = db.withdraw_correction('1')
        self.assertEqual(db[b'k'], b'A')
        self.assertEqual((p1, p2, w2, w1), tuple(sorted((p1, p2, w2, w1))))
        db.close()

    def test_plain_assignment_permanently_blocks_even_with_same_bytes(self):
        db = self.open_db()
        db[b'k'] = b'A'
        db.submit_correction('o', {b'k': b'B'})
        db[b'k'] = b'B'  # identical bytes, but an ordinary assignment
        self.assertEqual(db.correction_blocking_keys('o'), [b'k'])
        with self.assertRaises(CorrectionConflict):
            db.withdraw_correction('o')
        db.close()
        db = self.reopen()
        self.assertEqual(db.correction_blocking_keys('o'), [b'k'])
        with self.assertRaises(CorrectionConflict):
            db.withdraw_correction('o')
        db.close()

    def test_plain_delete_and_watermark_takedown_block(self):
        db = self.open_db()
        db[b'k'] = b'A'
        db.submit_correction('o', {b'k': b'B'})
        del db[b'k']
        with self.assertRaises(CorrectionConflict):
            db.withdraw_correction('o')
        db.close()

        db = self.open_db()
        db[b'e'] = b'E'
        db.submit_correction('p', {b'e': b'E2'})
        db.set_expiry(b'e', 10)
        db.advance_watermark(10)
        self.assertNotIn(b'e', db)
        with self.assertRaises(CorrectionConflict):
            db.withdraw_correction('p')
        db.close()

    def test_batch_revision_releases_ownership(self):
        db = self.open_db()
        db[b'k'] = b'A'
        db.submit_correction('o', {b'k': b'B'})
        db.batch_revise({b'k': b'C'})
        self.assertEqual(db.correction_blocking_keys('o'), [b'k'])
        db.close()

    def test_withdrawal_restores_previous_owner_chain(self):
        db = self.open_db()
        db[b'k'] = b'A'
        db.submit_correction('1', {b'k': b'B'})
        db.submit_correction('2', {b'k': b'C'})
        db.submit_correction('3', {b'k': b'D'})
        db.withdraw_correction('3')
        self.assertEqual(db.correction_blocking_keys('2'), [])
        db.withdraw_correction('2')
        self.assertEqual(db.correction_blocking_keys('1'), [])
        db.withdraw_correction('1')
        self.assertEqual(db[b'k'], b'A')
        db.close()

    def test_withdrawal_restores_absent_state_and_mixed_batch(self):
        db = self.open_db()
        db[b'x'] = b'X'
        db.submit_correction('o', {b'x': b'X1', b'y': b'Y1'})
        db.withdraw_correction('o')
        self.assertEqual(db[b'x'], b'X')
        self.assertNotIn(b'y', db)
        db.close()
        db = self.reopen()
        self.assertEqual(db[b'x'], b'X')
        self.assertNotIn(b'y', db)
        db.close()

    def test_failed_withdrawal_changes_nothing(self):
        db = self.open_db()
        db[b'k'] = b'A'
        db.submit_correction('o', {b'k': b'B'})
        db[b'k'] = b'C'
        with self.assertRaises(CorrectionConflict):
            db.withdraw_correction('o')
        self.assertEqual(db[b'k'], b'C')
        self.assertFalse(db.correction_order('o').withdrawn)
        # The non-raising variant returns the blocking keys instead.
        result = db.try_withdraw_correction('o')
        self.assertEqual(result, (False, [b'k']))
        self.assertEqual(db[b'k'], b'C')
        # A successful non-raising call returns its withdrawal position.
        db2 = self.open_db()
        db2[b'z'] = b'Z'
        db2.submit_correction('q', {b'z': b'Z2'})
        position = db2.try_withdraw_correction('q')
        self.assertIsInstance(position, int)
        self.assertEqual(db2[b'z'], b'Z')
        self.assertEqual(db2.withdraw_correction('q'), position)
        db2.close()
        db.close()

    def test_unknown_and_double_withdrawal(self):
        db = self.open_db()
        with self.assertRaises(CorrectionError):
            db.withdraw_correction('nope')
        db[b'k'] = b'A'
        w = db.withdraw_correction if False else None
        position = db.submit_correction('o', {b'k': b'B'})
        withdraw_position = db.withdraw_correction('o')
        # Repeated withdrawal is idempotent and returns the same position.
        self.assertEqual(db.withdraw_correction('o'), withdraw_position)
        self.assertEqual(db.withdraw_correction('o'), withdraw_position)
        db.close()
        db = self.reopen()
        self.assertEqual(db.withdraw_correction('o'), withdraw_position)
        db.close()


class TestRestoredExpiryRules(CorrectionTestCase):
    def test_restored_body_does_not_inherit_expiry(self):
        db = self.open_db()
        db[b'k'] = b'A'
        db.set_expiry(b'k', 100)
        db.submit_correction('o', {b'k': b'B'})
        self.assertIsNone(db.expiry_of(b'k'))
        db.set_expiry(b'k', 200)
        db.withdraw_correction('o')
        # The restored A is a plain assignment and has no expiry.
        self.assertEqual(db[b'k'], b'A')
        self.assertIsNone(db.expiry_of(b'k'))
        db.advance_watermark(150)
        self.assertEqual(db[b'k'], b'A')
        db.close()


class TestDeliveryIntegration(CorrectionTestCase):
    def test_subscriber_sees_submit_and_withdrawal_as_two_changes(self):
        db = self.open_db()
        db[b'k'] = b'A'
        sub = db.register_subscriber('downstream')
        p1 = db.submit_correction('o', {b'k': b'B', b'j': b'J'})
        p2 = db.withdraw_correction('o')
        changes = sub.claim()
        self.assertEqual([int(c) for c in changes],
                         [p1, p2])
        submit_change, withdraw_change = changes
        self.assertEqual(submit_change.kind, REVISION_CORRECTION_SUBMIT)
        self.assertEqual(submit_change.order_id, b'o')
        self.assertEqual(withdraw_change.kind,
                         REVISION_CORRECTION_WITHDRAW)
        self.assertEqual(withdraw_change.order_id, b'o')
        # The withdrawal change carries every restore operation.
        self.assertEqual(set(withdraw_change.keys()), {b'k', b'j'})
        self.assertEqual(withdraw_change[b'k'], b'A')
        self.assertTrue(withdraw_change.is_delete(b'j'))
        for change in changes:
            sub.ack(int(change))
        # Idempotent withdrawal adds no new deliverable change.
        head_before = sub.head_position
        db.withdraw_correction('o')
        self.assertEqual(sub.head_position, head_before)
        self.assertEqual(sub.claim(), [])
        db.close()

    def test_repeated_withdrawal_after_reopen_adds_no_change(self):
        db = self.open_db()
        sub = db.register_subscriber('s')
        db[b'k'] = b'A'
        db.submit_correction('o', {b'k': b'B'})
        w = db.withdraw_correction('o')
        for change in sub.claim():
            sub.ack(int(change))
        db.close()
        db = self.reopen()
        sub = db.register_subscriber('s')
        self.assertEqual(sub.pending, 0)
        self.assertEqual(db.withdraw_correction('o'), w)
        self.assertEqual(sub.pending, 0)
        db.close()

    def test_change_positions_are_dense_and_ordered(self):
        db = self.open_db()
        db[b'k'] = b'A'
        positions = []
        positions.append(db.submit_correction('1', {b'k': b'B'}))
        positions.append(db.submit_correction('2', {b'k': b'C'}))
        positions.append(db.withdraw_correction('2'))
        positions.append(db.withdraw_correction('1'))
        self.assertEqual(positions,
                         list(range(positions[0], positions[0] + 4)))
        db.close()


class TestReadTransactionSnapshots(CorrectionTestCase):
    def test_transactions_before_and_after_see_own_complete_view(self):
        db = self.open_db()
        db[b'a'] = b'A'
        db[b'b'] = b'B'
        before = db.open_read_transaction()
        db.submit_correction('o', {b'a': b'A2', b'b': DELETE})
        after = db.open_read_transaction()
        # Neither transaction has read a/b yet; both must show the view
        # as of their own open time.
        self.assertEqual(before[b'a'], b'A')
        self.assertEqual(before[b'b'], b'B')
        self.assertEqual(after[b'a'], b'A2')
        self.assertNotIn(b'b', after)
        # A withdrawal happens before the first read of the after txn.
        db.withdraw_correction('o')
        after2 = db.open_read_transaction()
        self.assertEqual(after[b'a'], b'A2')
        self.assertNotIn(b'b', after)
        self.assertEqual(after2[b'a'], b'A')
        self.assertEqual(after2[b'b'], b'B')
        before.close()
        after.close()
        after2.close()
        db.close()

    def test_snapshot_survives_interleaved_compaction(self):
        db = self.open_db()
        db[b'k'] = b'A'
        txn = db.open_read_transaction()
        db.submit_correction('o', {b'k': b'B'})
        db.compact()
        # The pinned pre-correction version stays readable.
        self.assertEqual(txn[b'k'], b'A')
        self.assertEqual(db[b'k'], b'B')
        txn.close()
        db.close()


class TestReopenPersistence(CorrectionTestCase):
    def test_full_state_survives_reopen(self):
        db = self.open_db()
        db[b'k'] = b'A'
        p1 = db.submit_correction('1', {b'k': b'B'})
        p2 = db.submit_correction('2', {b'k': b'C'})
        w2 = db.withdraw_correction('2')
        db.close()
        db = self.reopen()
        self.assertEqual(db[b'k'], b'B')
        self.assertEqual(db.correction_blocking_keys('1'), [])
        with self.assertRaises(CorrectionError):
            db.correction_blocking_keys('2')  # already withdrawn
        self.assertTrue(db.correction_is_withdrawn('2'))
        self.assertFalse(db.correction_is_withdrawn('1'))
        w1 = db.withdraw_correction('1')
        self.assertEqual(db[b'k'], b'A')
        self.assertEqual(db.withdraw_correction('2'), w2)
        self.assertNotEqual(w1, (p1, p2, w2))
        db.close()


class TestCrashRecovery(CorrectionTestCase):
    def _set_fault(self, hook):
        semidbm.db._write_fault = hook
        semidbm.corrections.write_fault = hook

    @staticmethod
    def _data_fault_on(first_matches):
        """Fault only on the nth data-file write (never on log frames)."""
        state = {'n': 0}

        def hook(filename):
            if os.path.basename(filename) != 'data':
                return
            state['n'] += 1
            if state['n'] == first_matches:
                raise RuntimeError('simulated crash during data write')
        return hook

    @staticmethod
    def _frame_fault():
        """Fault on the next corrections-log frame append."""
        def hook(filename):
            if os.path.basename(filename) == 'corrections':
                raise RuntimeError('simulated crash during frame write')
        return hook

    def test_torn_submission_data_write_is_completed_on_reopen(self):
        db = self.open_db()
        db[b'a'] = b'A'
        db[b'b'] = b'B'
        self._set_fault(self._data_fault_on(1))
        with self.assertRaises(RuntimeError):
            db.submit_correction('o', {b'a': b'A2', b'b': b'B2'})
        # Abandon the handle without close(): a real crashed process
        # would never run it.
        del db
        self._set_fault(None)
        db = self.reopen()
        # The durable correction frame committed, so recovery finishes it.
        self.assertEqual(db[b'a'], b'A2')
        self.assertEqual(db[b'b'], b'B2')
        self.assertEqual(db.correction_blocking_keys('o'), [])
        db.close()

    def test_torn_correction_frame_means_order_never_happened(self):
        db = self.open_db()
        db[b'a'] = b'A'

        self._set_fault(self._frame_fault())
        with self.assertRaises(RuntimeError):
            db.submit_correction('o', {b'a': b'B'})
        del db
        self._set_fault(None)
        db = self.reopen()
        self.assertEqual(db[b'a'], b'A')
        self.assertIsNone(db.correction_order('o'))
        # The id was never durably used and can be reused.
        db.submit_correction('o', {b'a': b'C'})
        self.assertEqual(db[b'a'], b'C')
        db.close()

    def test_torn_withdrawal_data_write_completes_on_reopen(self):
        db = self.open_db()
        db[b'a'] = b'A'
        db[b'b'] = b'B'
        db.submit_correction('o', {b'a': b'A2', b'b': b'B2'})
        self._set_fault(self._data_fault_on(1))
        with self.assertRaises(RuntimeError):
            db.withdraw_correction('o')
        del db
        self._set_fault(None)
        db = self.reopen()
        # The whole multi-key restore is present, not half applied.
        self.assertEqual(db[b'a'], b'A')
        self.assertEqual(db[b'b'], b'B')
        self.assertTrue(db.correction_is_withdrawn('o'))
        # Repeated withdrawal after recovery stays idempotent.
        position = db.correction_order('o').withdraw_position
        self.assertEqual(db.withdraw_correction('o'), position)
        db.close()

    def test_torn_submission_skips_no_key_in_multi_key_batch(self):
        db = self.open_db()
        db[b'a'] = b'A'
        db[b'b'] = b'B'
        db[b'c'] = b'C'
        self._set_fault(self._data_fault_on(2))  # dies inside the batch
        with self.assertRaises(RuntimeError):
            db.submit_correction('o',
                                 {b'a': b'A2', b'b': b'B2', b'c': b'C2'})
        del db
        self._set_fault(None)
        db = self.reopen()
        self.assertEqual((db[b'a'], db[b'b'], db[b'c']),
                         (b'A2', b'B2', b'C2'))
        self.assertEqual(db.correction_blocking_keys('o'), [])
        # Withdrawing restores all three originals atomically.
        db.withdraw_correction('o')
        self.assertEqual((db[b'a'], db[b'b'], db[b'c']),
                         (b'A', b'B', b'C'))
        db.close()

    def test_recovery_rebuilds_missing_change_revisions(self):
        db = self.open_db()
        sub = db.register_subscriber('s')
        db[b'k'] = b'A'
        position = db.submit_correction('o', {b'k': b'B'})
        db.close()
        # Simulate a lost change log while the corrections log survives.
        os.remove(os.path.join(self.dbdir, 'changes'))
        db = self.reopen()
        change = db.get_change(position)
        self.assertEqual(change.kind, REVISION_CORRECTION_SUBMIT)
        self.assertEqual(change.order_id, b'o')
        self.assertEqual(change[b'k'], b'B')
        db.close()

    def test_lost_release_frame_makes_eligibility_match_live_data(self):
        db = self.open_db()
        db[b'k'] = b'A'
        db.submit_correction('o', {b'k': b'B'})
        # Crash exactly when the ordinary overwrite tries to persist its
        # ownership release frame: its data record may survive while the
        # release frame is torn away.
        state = {'fired': False}

        def release_only_fault(filename):
            if os.path.basename(filename) == 'corrections' \
                    and not state['fired']:
                state['fired'] = True
                raise RuntimeError('crash during release frame')

        self._set_fault(release_only_fault)
        with self.assertRaises(RuntimeError):
            db[b'k'] = b'C'
        del db
        self._set_fault(None)
        db = self.reopen()
        # The plain write survived without its release frame; recovery
        # derives the lost eligibility from the actual live bytes.
        self.assertEqual(db[b'k'], b'C')
        self.assertEqual(db.correction_blocking_keys('o'), [b'k'])
        with self.assertRaises(CorrectionConflict):
            db.withdraw_correction('o')
        db.close()

    def test_same_byte_surviving_write_keeps_eligibility(self):
        db = self.open_db()
        db[b'k'] = b'A'
        db.submit_correction('o', {b'k': b'B'})
        state = {'fired': False}

        def release_only_fault(filename):
            if os.path.basename(filename) == 'corrections' \
                    and not state['fired']:
                state['fired'] = True
                raise RuntimeError('crash during release frame')

        self._set_fault(release_only_fault)
        with self.assertRaises(RuntimeError):
            db[b'k'] = b'B'  # identical bytes
        del db
        self._set_fault(None)
        db = self.reopen()
        self.assertEqual(db[b'k'], b'B')
        # No real conflicting source: the order stays withdrawable.
        self.assertEqual(db.correction_blocking_keys('o'), [])
        db.withdraw_correction('o')
        self.assertEqual(db[b'k'], b'A')
        db.close()

    def test_recovery_is_all_or_nothing_under_repeated_crashes(self):
        db = self.open_db()
        db[b'a'] = b'A'
        # Each crashed attempt never durably commits its corrections
        # frame, so its order id does not exist afterwards and can be
        # retried with the same id until one attempt fully returns.
        for attempt in range(3):
            self._set_fault(self._frame_fault())
            try:
                db.submit_correction('retry', {b'a': b'V%d' % attempt})
                self.fail('fault did not fire')
            except RuntimeError:
                del db
                self._set_fault(None)
                db = self.reopen()
                self.assertEqual(db[b'a'], b'A')
                self.assertIsNone(db.correction_order('retry'))
        self._set_fault(None)
        position = db.submit_correction('retry', {b'a': b'final'})
        db.close()
        db = self.reopen()
        self.assertEqual(db[b'a'], b'final')
        order = db.correction_order('retry')
        self.assertIsNotNone(order)
        self.assertEqual(order.position, position)
        db.close()


class TestCompaction(CorrectionTestCase):
    def test_compaction_keeps_active_orders_withdrawable(self):
        db = self.open_db()
        db[b'k'] = b'A'
        db.submit_correction('1', {b'k': b'B'})
        db.submit_correction('2', {b'k': b'C'})
        db.compact()
        db.close()
        db = self.reopen()
        self.assertEqual(db[b'k'], b'C')
        db.withdraw_correction('2')
        self.assertEqual(db[b'k'], b'B')
        db.withdraw_correction('1')
        self.assertEqual(db[b'k'], b'A')
        db.close()

    def test_compaction_shrinks_withdrawn_order_to_marker(self):
        db = self.open_db()
        db[b'k'] = b'A' * 1024
        db.submit_correction('o', {b'k': b'B' * 1024})
        db.withdraw_correction('o')
        log_path = os.path.join(self.dbdir, 'corrections')
        before = os.path.getsize(log_path)
        db.compact()
        after = os.path.getsize(log_path)
        self.assertLess(after, before)
        db.close()
        db = self.reopen()
        # Withdrawal marker retained: idempotent position still works.
        self.assertTrue(db.correction_is_withdrawn('o'))
        with self.assertRaises(CorrectionError):
            db.submit_correction('o', {b'k': b'Z'})
        db.close()

    def test_compaction_preserves_loss_of_eligibility(self):
        db = self.open_db()
        db[b'k'] = b'A'
        db.submit_correction('o', {b'k': b'B'})
        db[b'k'] = b'C'  # releases the order
        db.compact()
        db.close()
        db = self.reopen()
        self.assertEqual(db.correction_blocking_keys('o'), [b'k'])
        with self.assertRaises(CorrectionConflict):
            db.withdraw_correction('o')
        db.close()


class TestReadOnlyHandle(CorrectionTestCase):
    def test_readonly_handle_sees_state_but_cannot_mutate(self):
        db = self.open_db()
        db[b'k'] = b'A'
        db.submit_correction('o', {b'k': b'B'})
        db.close()
        ro = semidbm.open(self.dbdir, 'r')
        self.assertEqual(ro[b'k'], b'B')
        self.assertTrue(ro.correction_order('o').eligible)
        with self.assertRaises(semidbm.DBMError):
            ro.submit_correction('x', {b'k': b'Z'})
        with self.assertRaises(semidbm.DBMError):
            ro.withdraw_correction('o')
        ro.close()


if __name__ == '__main__':
    unittest.main()
