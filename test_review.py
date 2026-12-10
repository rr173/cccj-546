#!/usr/bin/env python
"""Tests for semidbm's range review and release feature."""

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
from semidbm.review import ReleaseCredential


class ReviewTestCase(unittest.TestCase):
    def setUp(self):
        self.tempdir = tempfile.mkdtemp(prefix='semidbm_review_ut')
        self.dbdir = os.path.join(self.tempdir, 'myfile.db')

    def tearDown(self):
        shutil.rmtree(self.tempdir)

    def open_db_file(self, flag='c', **kwargs):
        return semidbm.open(self.dbdir, flag, **kwargs)

    def data_filename(self):
        return os.path.join(self.dbdir, 'data')

    def release_filename(self):
        return os.path.join(self.dbdir, 'release')


class TestReviewBasics(ReviewTestCase):
    def test_review_reads_snapshot_in_key_order(self):
        db = self.open_db_file()
        db[b'station/003'] = b'3'
        db[b'station/001'] = b'1'
        db[b'station/002'] = b'2'
        review = db.open_review(b'station/', b'station0')
        self.assertEqual(
            list(review.items()),
            [(b'station/001', b'1'), (b'station/002', b'2'),
             (b'station/003', b'3')])
        db.close()

    def test_review_has_unique_id_and_range(self):
        db = self.open_db_file()
        r1 = db.open_review(b'a', b'z')
        r2 = db.open_review(b'a', b'z')
        self.assertNotEqual(r1.id, r2.id)
        self.assertEqual(r1.start, b'a')
        self.assertEqual(r1.end, b'z')
        r1.abort()
        r2.abort()
        db.close()

    def test_review_sees_open_time_values(self):
        db = self.open_db_file()
        db[b'station/012'] = b'A'
        review = db.open_review(b'station/', b'station0')
        # Overwrite after the review was opened: the review still sees
        # the old value, even for records never read before.
        db[b'station/012'] = b'B'
        self.assertEqual(db[b'station/012'], b'B')
        self.assertEqual(review[b'station/012'], b'A')
        self.assertEqual(list(review.items()), [(b'station/012', b'A')])
        db.close()

    def test_review_does_not_see_new_keys(self):
        db = self.open_db_file()
        db[b'a'] = b'1'
        review = db.open_review(b'a', b'z')
        db[b'b'] = b'2'
        self.assertEqual(list(review.keys()), [b'a'])
        self.assertNotIn(b'b', review)
        self.assertRaises(KeyError, review.__getitem__, b'b')
        db.close()

    def test_review_still_sees_deleted_keys(self):
        db = self.open_db_file()
        db[b'a'] = b'1'
        db[b'b'] = b'2'
        review = db.open_review(b'a', b'z')
        del db[b'a']
        self.assertNotIn(b'a', db)
        self.assertEqual(review[b'a'], b'1')
        self.assertEqual(list(review.items()),
                         [(b'a', b'1'), (b'b', b'2')])
        db.close()

    def test_review_sees_pre_delete_value_after_recreate(self):
        db = self.open_db_file()
        db[b'a'] = b'old'
        review = db.open_review(b'a', b'z')
        del db[b'a']
        db[b'a'] = b'new'
        self.assertEqual(db[b'a'], b'new')
        self.assertEqual(review[b'a'], b'old')
        db.close()

    def test_empty_range_review(self):
        db = self.open_db_file()
        db[b'x'] = b'1'
        review = db.open_review(b'a', b'b')
        self.assertEqual(list(review.items()), [])
        self.assertEqual(len(review), 0)
        credential = review.release(b'report-1')
        self.assertEqual(credential.report_id, b'report-1')
        db.close()

    def test_range_bounds_are_start_inclusive_end_exclusive(self):
        db = self.open_db_file()
        for key in (b'a', b'b', b'c', b'd'):
            db[key] = key
        review = db.open_review(b'b', b'd')
        self.assertEqual(list(review.keys()), [b'b', b'c'])
        db.close()

    def test_start_must_be_less_than_end(self):
        db = self.open_db_file()
        self.assertRaises(ValueError, db.open_review, b'b', b'a')
        self.assertRaises(ValueError, db.open_review, b'a', b'a')
        db.close()

    def test_review_get_out_of_range_raises(self):
        db = self.open_db_file()
        db[b'a'] = b'1'
        review = db.open_review(b'a', b'b')
        self.assertRaises(ValueError, review.__getitem__, b'z')
        self.assertRaises(ValueError, review.get, b'z')
        self.assertNotIn(b'z', review)
        db.close()

    def test_review_get_with_default(self):
        db = self.open_db_file()
        db[b'a'] = b'1'
        review = db.open_review(b'a', b'z')
        self.assertEqual(review.get(b'a'), b'1')
        self.assertEqual(review.get(b'missing'), None)
        self.assertEqual(review.get(b'missing', b'default'), b'default')
        db.close()

    def test_review_len_contains_values(self):
        db = self.open_db_file()
        db[b'a'] = b'1'
        db[b'b'] = b'2'
        review = db.open_review(b'a', b'z')
        self.assertEqual(len(review), 2)
        self.assertIn(b'a', review)
        self.assertEqual(list(review.values()), [b'1', b'2'])
        db.close()

    def test_review_str_keys_encoded(self):
        db = self.open_db_file()
        db['a'] = '1'
        review = db.open_review('a', 'z')
        self.assertEqual(review['a'], b'1')
        db.close()


class TestReviewConflicts(ReviewTestCase):
    def test_overwrite_in_range_conflicts(self):
        db = self.open_db_file()
        db[b'a'] = b'1'
        review = db.open_review(b'a', b'z')
        db[b'a'] = b'2'
        self.assertTrue(review.conflicted)
        self.assertRaises(semidbm.ReviewConflict, review.release, b'r1')
        # No credential was recorded for this review.
        self.assertIsNone(db.get_credential(review.id))
        db.close()

    def test_insert_in_range_conflicts(self):
        db = self.open_db_file()
        review = db.open_review(b'a', b'z')
        db[b'newkey'] = b'1'
        self.assertRaises(semidbm.ReviewConflict, review.release, b'r1')
        db.close()

    def test_delete_in_range_conflicts(self):
        db = self.open_db_file()
        db[b'a'] = b'1'
        review = db.open_review(b'a', b'z')
        del db[b'a']
        self.assertRaises(semidbm.ReviewConflict, review.release, b'r1')
        db.close()

    def test_insert_then_delete_still_conflicts(self):
        db = self.open_db_file()
        review = db.open_review(b'a', b'z')
        db[b'ephemeral'] = b'1'
        del db[b'ephemeral']
        self.assertRaises(semidbm.ReviewConflict, review.release, b'r1')
        db.close()

    def test_change_and_change_back_still_conflicts(self):
        db = self.open_db_file()
        db[b'a'] = b'original'
        review = db.open_review(b'a', b'z')
        db[b'a'] = b'changed'
        db[b'a'] = b'original'
        self.assertRaises(semidbm.ReviewConflict, review.release, b'r1')
        db.close()

    def test_out_of_range_writes_do_not_conflict(self):
        db = self.open_db_file()
        db[b'a'] = b'1'
        review = db.open_review(b'm', b'z')
        db[b'a'] = b'2'          # before the range
        db[b'z'] = b'3'          # == end, excluded from the range
        del db[b'a']
        credential = review.release(b'report')
        self.assertEqual(credential.review_id, review.id)
        db.close()

    def test_boundary_keys_do_not_conflict(self):
        db = self.open_db_file()
        review = db.open_review(b'b', b'd')
        db[b'a'] = b'1'   # < start
        db[b'b'] = b'2'   # in range -> conflict
        self.assertRaises(semidbm.ReviewConflict, review.release, b'r')
        review2 = db.open_review(b'b', b'd')
        db[b'd'] = b'4'   # == end, excluded
        credential = review2.release(b'r')
        self.assertIsNotNone(credential)
        db.close()

    def test_compact_does_not_conflict(self):
        db = self.open_db_file()
        db[b'a'] = b'1'
        db[b'a'] = b'2'
        review = db.open_review(b'a', b'z')
        db.compact()
        credential = review.release(b'report')
        self.assertEqual(credential.review_id, review.id)
        db.close()

    def test_try_release_returns_none_on_conflict(self):
        db = self.open_db_file()
        db[b'a'] = b'1'
        review = db.open_review(b'a', b'z')
        db[b'a'] = b'2'
        self.assertIsNone(review.try_release(b'r1'))
        self.assertIsNone(db.get_credential(review.id))
        db.close()

    def test_release_then_write_gives_credential(self):
        # When a release and a write are ordered release-first, the
        # credential must be issued.
        db = self.open_db_file()
        db[b'a'] = b'1'
        review = db.open_review(b'a', b'z')
        credential = review.release(b'r1')
        db[b'a'] = b'2'
        self.assertEqual(db.get_credential(review.id), credential)
        db.close()

    def test_write_then_release_gives_conflict(self):
        # When ordered write-first, the release must conflict.
        db = self.open_db_file()
        db[b'a'] = b'1'
        review = db.open_review(b'a', b'z')
        db[b'a'] = b'2'
        self.assertRaises(semidbm.ReviewConflict, review.release, b'r1')
        db.close()


class TestReleaseCredentials(ReviewTestCase):
    def test_credential_contents(self):
        db = self.open_db_file()
        db[b'a'] = b'1'
        review = db.open_review(b'a', b'z')
        credential = review.release(b'report-42')
        self.assertIsInstance(credential, ReleaseCredential)
        self.assertEqual(credential.review_id, review.id)
        self.assertEqual(credential.start, b'a')
        self.assertEqual(credential.end, b'z')
        self.assertEqual(credential.report_id, b'report-42')
        db.close()

    def test_credential_survives_reopen(self):
        db = self.open_db_file()
        db[b'a'] = b'1'
        review = db.open_review(b'a', b'z')
        credential = review.release(b'report-42')
        db.close()

        db2 = self.open_db_file()
        fetched = db2.get_credential(review.id)
        self.assertEqual(fetched, credential)
        self.assertEqual(fetched.report_id, b'report-42')
        self.assertIn(fetched, db2.credentials())
        db2.close()

    def test_credential_is_synced_before_return(self):
        # A second handle opened right after the release (without
        # closing the first one) must already see the credential.
        db = self.open_db_file()
        db[b'a'] = b'1'
        review = db.open_review(b'a', b'z')
        credential = review.release(b'report-42')
        db2 = self.open_db_file()
        try:
            self.assertEqual(db2.get_credential(review.id), credential)
        finally:
            db2.close()
        db.close()

    def test_only_one_credential_per_review(self):
        db = self.open_db_file()
        db[b'a'] = b'1'
        review = db.open_review(b'a', b'z')
        credential = review.release(b'r1')
        # The review is finished; a second release is an error and does
        # not create another credential.
        self.assertRaises(semidbm.ReviewError, review.release, b'r2')
        self.assertRaises(semidbm.ReviewError, review.try_release, b'r2')
        self.assertEqual(db.get_credential(review.id), credential)
        db.close()
        db2 = self.open_db_file()
        self.assertEqual(len(db2.credentials()), 1)
        db2.close()

    def test_conflicted_review_has_no_credential_after_reopen(self):
        db = self.open_db_file()
        db[b'a'] = b'1'
        review = db.open_review(b'a', b'z')
        db[b'a'] = b'2'
        self.assertRaises(semidbm.ReviewConflict, review.release, b'r1')
        db.close()
        db2 = self.open_db_file()
        self.assertIsNone(db2.get_credential(review.id))
        db2.close()

    def test_get_credential_accepts_bytes(self):
        db = self.open_db_file()
        review = db.open_review(b'a', b'z')
        credential = review.release(b'r1')
        self.assertEqual(db.get_credential(review.id.encode('utf-8')),
                         credential)
        db.close()

    def test_report_id_types(self):
        db = self.open_db_file()
        r1 = db.open_review(b'a', b'z')
        self.assertEqual(r1.release('text-report').report_id,
                         b'text-report')
        r2 = db.open_review(b'a', b'z')
        self.assertEqual(r2.release(b'bytes-report').report_id,
                         b'bytes-report')
        db.close()

    def test_credentials_not_in_normal_traversal(self):
        db = self.open_db_file()
        db[b'a'] = b'1'
        review = db.open_review(b'a', b'z')
        review.release(b'r1')
        self.assertEqual(list(db.keys()), [b'a'])
        self.assertEqual(list(db), [b'a'])
        self.assertEqual(db.values(), [b'1'])
        self.assertTrue(os.path.exists(self.release_filename()))
        db.close()

    def test_unfinished_review_is_discarded_on_reopen(self):
        db = self.open_db_file()
        db[b'a'] = b'1'
        review = db.open_review(b'a', b'z')
        db.close()
        db2 = self.open_db_file()
        self.assertIsNone(db2.get_credential(review.id))
        self.assertEqual(db2.credentials(), [])
        db2.close()

    def test_abort(self):
        db = self.open_db_file()
        db[b'a'] = b'1'
        review = db.open_review(b'a', b'z')
        review.abort()
        self.assertTrue(review.closed)
        self.assertRaises(semidbm.ReviewError, review.release, b'r1')
        self.assertRaises(semidbm.ReviewError, review.__getitem__, b'a')
        self.assertIsNone(db.get_credential(review.id))
        # Aborting twice is fine.
        review.abort()
        db.close()

    def test_review_context_manager_aborts(self):
        db = self.open_db_file()
        db[b'a'] = b'1'
        with db.open_review(b'a', b'z') as review:
            self.assertEqual(review[b'a'], b'1')
        self.assertTrue(review.closed)
        self.assertIsNone(db.get_credential(review.id))
        db.close()

    def test_new_mode_blanks_credentials(self):
        db = self.open_db_file()
        review = db.open_review(b'a', b'z')
        review.release(b'r1')
        db.close()
        db2 = semidbm.open(self.dbdir, 'n')
        self.assertEqual(db2.credentials(), [])
        db2.close()


class TestMultipleReviews(ReviewTestCase):
    def test_two_reviews_keep_independent_views(self):
        db = self.open_db_file()
        db[b'k'] = b'v1'
        r1 = db.open_review(b'a', b'z')
        db[b'k'] = b'v2'
        r2 = db.open_review(b'a', b'z')
        db[b'k'] = b'v3'
        db.compact()
        self.assertEqual(r1[b'k'], b'v1')
        self.assertEqual(r2[b'k'], b'v2')
        self.assertEqual(db[b'k'], b'v3')
        # r1 saw a write in its range, r2 as well.
        self.assertRaises(semidbm.ReviewConflict, r1.release, b'r1')
        self.assertRaises(semidbm.ReviewConflict, r2.release, b'r2')
        db.close()

    def test_interleaved_review_and_write(self):
        db = self.open_db_file()
        db[b'k'] = b'v1'
        r1 = db.open_review(b'a', b'z')
        db[b'k'] = b'v2'          # conflicts r1
        r2 = db.open_review(b'a', b'z')
        # r2 opened after the write, so it can be released.
        credential = r2.release(b'report')
        self.assertEqual(credential.review_id, r2.id)
        self.assertRaises(semidbm.ReviewConflict, r1.release, b'r1')
        # r1's view is still intact.
        self.assertEqual(r1[b'k'], b'v1')
        r1.abort()
        db.close()

    def test_out_of_range_write_between_reviews(self):
        db = self.open_db_file()
        db[b'a'] = b'1'
        db[b'z'] = b'26'
        r1 = db.open_review(b'a', b'm')
        r2 = db.open_review(b'm', b'z')
        db[b'z'] = b'27'   # out of range for both
        db.compact()
        self.assertIsNotNone(r1.release(b'r1'))
        self.assertIsNotNone(r2.release(b'r2'))
        db.close()

    def test_many_sequential_reviews(self):
        db = self.open_db_file()
        for i in range(20):
            db[b'k'] = str(i)
            review = db.open_review(b'a', b'z')
            self.assertEqual(review[b'k'], str(i).encode('utf-8'))
            # The write to b'k' happened before this review opened.
            self.assertIsNotNone(review.release(b'r'))
        db.close()


class TestReviewWithCompaction(ReviewTestCase):
    def test_review_survives_multiple_compactions(self):
        db = self.open_db_file()
        db[b'a'] = b'1'
        db[b'b'] = b'2'
        review = db.open_review(b'a', b'z')
        for i in range(5):
            db[b'a'] = str(i)
            db.compact()
        self.assertEqual(review[b'a'], b'1')
        self.assertEqual(review[b'b'], b'2')
        self.assertEqual(db[b'a'], b'4')
        db.close()

    def test_compact_preserves_pinned_deleted_key(self):
        db = self.open_db_file()
        db[b'a'] = b'1'
        db[b'b'] = b'2'
        review = db.open_review(b'a', b'z')
        del db[b'a']
        db.compact()
        # The pinned historical version is still readable.
        self.assertEqual(review[b'a'], b'1')
        self.assertEqual(list(review.items()), [(b'a', b'1'), (b'b', b'2')])
        review.abort()
        db.close()
        # The deleted key was not resurrected by the compaction.
        db2 = self.open_db_file()
        self.assertNotIn(b'a', db2)
        self.assertEqual(db2[b'b'], b'2')
        db2.close()

    def test_compact_reclaims_unpinned_versions(self):
        db = self.open_db_file()
        db[b'a'] = b'x' * 100
        review = db.open_review(b'a', b'b')
        for i in range(10):
            db[b'a'] = str(i) * 100
        db.compact()
        size_with_review = os.path.getsize(self.data_filename())
        review.abort()
        db.compact()
        size_without_review = os.path.getsize(self.data_filename())
        # Once the review is gone the historical version is reclaimed.
        self.assertLess(size_without_review, size_with_review)
        db.close()

    def test_review_then_compact_then_release_out_of_range(self):
        db = self.open_db_file()
        db[b'a'] = b'1'
        review = db.open_review(b'm', b'z')
        db[b'a'] = b'2'
        db.compact()
        credential = review.release(b'report')
        self.assertIsNotNone(credential)
        db.close()


class TestReviewCrashRecovery(ReviewTestCase):
    def test_partial_release_record_is_ignored(self):
        db = self.open_db_file()
        db[b'a'] = b'1'
        review = db.open_review(b'a', b'z')
        credential = review.release(b'good-report')
        db.close()
        # Simulate a crash in the middle of a second release: a partial
        # record is appended to the release log.
        with open(self.release_filename(), 'ab') as f:
            f.write(struct.pack('!I', 100))
            f.write(b'\x01\x02\x03')
        db2 = self.open_db_file()
        # The issued credential survives; the partial one is gone.
        self.assertEqual(db2.get_credential(review.id), credential)
        self.assertEqual(len(db2.credentials()), 1)
        # And the db keeps working: reviews, releases, writes, compact.
        r2 = db2.open_review(b'a', b'z')
        c2 = r2.release(b'second-report')
        self.assertEqual(db2.get_credential(r2.id), c2)
        db2[b'b'] = b'2'
        db2.compact()
        db2.close()
        db3 = self.open_db_file()
        self.assertEqual(len(db3.credentials()), 2)
        self.assertEqual(db3[b'b'], b'2')
        db3.close()

    def test_partial_data_record_is_ignored(self):
        db = self.open_db_file()
        db[b'a'] = b'1'
        db.sync()
        review = db.open_review(b'a', b'z')
        credential = review.release(b'report')
        db.close()
        # Simulate a crash in the middle of a normal write.
        with open(self.data_filename(), 'ab') as f:
            f.write(struct.pack('!ii', 5, 5))
            f.write(b'par')
        db2 = self.open_db_file()
        self.assertEqual(db2[b'a'], b'1')
        self.assertEqual(db2.get_credential(review.id), credential)
        # The db remains fully usable.
        db2[b'b'] = b'2'
        r2 = db2.open_review(b'a', b'z')
        self.assertEqual(r2[b'b'], b'2')
        db2.compact()
        db2.close()
        db3 = self.open_db_file()
        self.assertEqual(db3[b'b'], b'2')
        db3.close()

    def test_unsynced_write_may_be_lost_but_db_consistent(self):
        db = self.open_db_file()
        db[b'a'] = b'1'
        db.sync()
        db.close()
        # Truncate the data file to simulate losing the last write
        # entirely (only the header remains).
        with open(self.data_filename(), 'r+b') as f:
            f.truncate(8)
        db2 = self.open_db_file()
        self.assertNotIn(b'a', db2)
        db2[b'b'] = b'2'
        db2.close()
        db3 = self.open_db_file()
        self.assertEqual(db3[b'b'], b'2')
        db3.close()


class TestReviewReadOnlyMode(ReviewTestCase):
    def test_read_only_review_works_but_cannot_release(self):
        db = semidbm.open(self.dbdir, 'c')
        db[b'a'] = b'1'
        db.close()
        read_only = semidbm.open(self.dbdir, 'r')
        review = read_only.open_review(b'a', b'z')
        self.assertEqual(review[b'a'], b'1')
        self.assertEqual(list(review.items()), [(b'a', b'1')])
        self.assertRaises(semidbm.DBMError, review.release, b'r1')
        review.abort()
        read_only.close()

    def test_read_only_can_query_credentials(self):
        db = semidbm.open(self.dbdir, 'c')
        review = db.open_review(b'a', b'z')
        credential = review.release(b'r1')
        db.close()
        read_only = semidbm.open(self.dbdir, 'r')
        self.assertEqual(read_only.get_credential(review.id), credential)
        read_only.close()


class TestReviewModel(ReviewTestCase):
    def test_randomized_against_model(self):
        import random
        rng = random.Random(20261210)
        db = self.open_db_file()
        keyspace = [b'key/%02d' % i for i in range(12)]
        model = {}
        open_reviews = []   # dicts: review, snap, conflicted
        released = {}       # review id -> credential
        for step in range(400):
            action = rng.randrange(12)
            if action <= 2:
                # Open a review over a random sub-range.
                lo, hi = sorted(rng.sample(keyspace, 2))
                review = db.open_review(lo, hi)
                snap = {k: v for k, v in model.items() if lo <= k < hi}
                open_reviews.append({'review': review, 'snap': snap,
                                     'conflicted': False})
            elif action <= 5:
                # Write a key (insert or overwrite).
                key = rng.choice(keyspace)
                value = rng.randbytes(rng.randrange(0, 40))
                db[key] = value
                model[key] = value
                for entry in open_reviews:
                    if entry['review'].start <= key < entry['review'].end:
                        entry['conflicted'] = True
            elif action == 6:
                # Delete an existing key.
                if not model:
                    continue
                key = rng.choice(sorted(model))
                del db[key]
                del model[key]
                for entry in open_reviews:
                    if entry['review'].start <= key < entry['review'].end:
                        entry['conflicted'] = True
            elif action == 7:
                db.compact()
            elif action == 8 and open_reviews:
                # Verify a review's complete view.
                entry = rng.choice(open_reviews)
                self.assertEqual(list(entry['review'].items()),
                                 sorted(entry['snap'].items()))
            elif action == 9 and open_reviews:
                # Release a review; the outcome must match the model.
                entry = open_reviews.pop(rng.randrange(len(open_reviews)))
                review = entry['review']
                if entry['conflicted']:
                    self.assertRaises(semidbm.ReviewConflict,
                                      review.release, b'rep')
                    self.assertIsNone(db.get_credential(review.id))
                else:
                    cred = review.release(b'rep-%d' % step)
                    self.assertEqual(db.get_credential(review.id), cred)
                    released[review.id] = cred
            elif action == 10 and open_reviews:
                entry = open_reviews.pop(rng.randrange(len(open_reviews)))
                entry['review'].abort()
            elif action == 11 and open_reviews:
                # Spot-check individual records of a review.
                entry = rng.choice(open_reviews)
                for k, v in entry['snap'].items():
                    self.assertEqual(entry['review'][k], v)
        # All still-open reviews must have intact views.
        for entry in open_reviews:
            self.assertEqual(list(entry['review'].items()),
                             sorted(entry['snap'].items()))
            entry['review'].abort()
        db.close()
        # Issued credentials survive the reopen; current data matches
        # the model.
        db2 = self.open_db_file()
        for review_id, cred in released.items():
            self.assertEqual(db2.get_credential(review_id), cred)
        for k, v in model.items():
            self.assertEqual(db2[k], v)
        self.assertEqual(set(db2.keys()), set(model))
        db2.close()


class TestReviewEdgeCases(ReviewTestCase):
    def test_zero_length_value(self):
        db = self.open_db_file()
        db[b'a'] = b''
        review = db.open_review(b'a', b'z')
        db[b'a'] = b'now-longer'
        self.assertEqual(review[b'a'], b'')
        db.compact()
        self.assertEqual(review[b'a'], b'')
        r2 = db.open_review(b'a', b'z')
        self.assertEqual(r2[b'a'], b'now-longer')
        db.close()

    def test_review_on_empty_db(self):
        db = self.open_db_file()
        review = db.open_review(b'a', b'z')
        self.assertEqual(list(review.items()), [])
        self.assertIsNotNone(review.release(b'empty'))
        db.close()

    def test_open_review_on_closed_db_raises(self):
        db = self.open_db_file()
        db.close()
        self.assertRaises(semidbm.DBMError, db.open_review, b'a', b'z')

    def test_review_invalidated_when_db_closes(self):
        db = self.open_db_file()
        db[b'a'] = b'1'
        review = db.open_review(b'a', b'z')
        db.close()
        self.assertTrue(review.closed)
        self.assertRaises(semidbm.ReviewError, review.__getitem__, b'a')

    def test_double_close(self):
        db = self.open_db_file()
        db[b'a'] = b'1'
        db.close()
        db.close()

    def test_get_credential_unknown_id(self):
        db = self.open_db_file()
        self.assertIsNone(db.get_credential('does-not-exist'))
        db.close()

    def test_credentials_accumulate_across_reopens(self):
        db = self.open_db_file()
        r1 = db.open_review(b'a', b'z')
        c1 = r1.release(b'r1')
        db.close()
        db2 = self.open_db_file()
        r2 = db2.open_review(b'a', b'z')
        c2 = r2.release(b'r2')
        self.assertEqual(db2.get_credential(r1.id), c1)
        self.assertEqual(db2.get_credential(r2.id), c2)
        db2.close()
        db3 = self.open_db_file()
        self.assertEqual(len(db3.credentials()), 2)
        db3.close()

    def test_conflicts_are_per_review(self):
        db = self.open_db_file()
        db[b'a'] = b'1'
        db[b'y'] = b'25'
        r1 = db.open_review(b'a', b'm')
        r2 = db.open_review(b'm', b'z')
        db[b'a'] = b'2'   # only in r1's range
        self.assertTrue(r1.conflicted)
        self.assertFalse(r2.conflicted)
        self.assertRaises(semidbm.ReviewConflict, r1.release, b'r1')
        self.assertIsNotNone(r2.release(b'r2'))
        db.close()

    def test_release_of_one_review_keeps_other_views(self):
        db = self.open_db_file()
        db[b'k'] = b'v1'
        r1 = db.open_review(b'a', b'z')
        r2 = db.open_review(b'a', b'z')
        db[b'k'] = b'v2'
        r3 = db.open_review(b'a', b'z')
        # Releasing r3 must not disturb the still-open reviews.
        r3.release(b'r3')
        db.compact()
        self.assertEqual(r1[b'k'], b'v1')
        self.assertEqual(r2[b'k'], b'v1')
        r1.abort()
        r2.abort()
        db.close()

    def test_stale_compact_file_is_removed_on_open(self):
        db = self.open_db_file()
        db[b'a'] = b'1'
        db.close()
        # Simulate an interrupted compaction.
        with open(self.data_filename() + '.compact', 'wb') as f:
            f.write(b'junk')
        db2 = self.open_db_file()
        self.assertEqual(db2[b'a'], b'1')
        self.assertFalse(os.path.exists(self.data_filename() + '.compact'))
        db2.close()

    def test_compact_in_write_mode(self):
        db = self.open_db_file()
        db[b'a'] = b'1'
        db.close()
        db2 = semidbm.open(self.dbdir, 'w')
        db2[b'a'] = b'2'
        db2.compact()
        self.assertEqual(db2[b'a'], b'2')
        db2.close()

    def test_threaded_release_and_write(self):
        import threading
        db = self.open_db_file()
        db[b'k'] = b'0'
        results = []
        for i in range(50):
            review = db.open_review(b'a', b'z')

            def writer():
                db[b'k'] = str(i + 1)

            t = threading.Thread(target=writer)
            t.start()
            try:
                cred = review.release(b'report-%d' % i)
                results.append(('released', cred.review_id))
            except semidbm.ReviewConflict:
                results.append(('conflict', review.id))
                review.abort()
            t.join()
        # Whatever the interleaving was, outcomes are consistent:
        # released reviews have credentials, conflicted ones don't.
        for outcome, review_id in results:
            if outcome == 'released':
                self.assertIsNotNone(db.get_credential(review_id))
            else:
                self.assertIsNone(db.get_credential(review_id))
        db.close()


class TestReviewChecksums(ReviewTestCase):
    def test_review_reads_verify_checksums(self):
        db = self.open_db_file(verify_checksums=True)
        db[b'a'] = b'1'
        review = db.open_review(b'a', b'z')
        db[b'a'] = b'2'
        # The historical version is read (and checksum verified).
        self.assertEqual(review[b'a'], b'1')
        self.assertRaises(semidbm.ReviewConflict, review.release, b'r1')
        review.abort()
        # A clean review releases fine with checksums on.
        r2 = db.open_review(b'a', b'z')
        self.assertEqual(r2[b'a'], b'2')
        self.assertIsNotNone(r2.release(b'r2'))
        db.close()


# Run the whole review test suite again with the simple file loader
# instead of the mmap based one.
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
        if (isinstance(cls, type) and issubclass(cls, ReviewTestCase)
                and cls is not ReviewTestCase
                and not name.endswith('SimpleLoader')):
            new_cls = type(name + 'SimpleLoader', (cls,),
                           {'open_db_file': _open_db_file_simple_loader})
            globals()[name + 'SimpleLoader'] = new_cls


_make_simple_loader_suite()


if __name__ == '__main__':
    unittest.main()
