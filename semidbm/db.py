"""An only semi-dumb DBM.

This module is an attempt to do slightly better than the
standard library's dumbdbm.  It keeps a similar design
to dumbdbm while improving and fixing some of dumbdbm's
problems.

In addition to the basic dbm interface this module supports

*range reviews*: a caller can open a review over a key range
``[start, end)`` which pins a consistent snapshot of that range.
When the review is finished the caller can request a release; if any
record in the range was added, overwritten or deleted after the review
was opened, the release fails with a conflict, otherwise a durable
:class:`semidbm.review.ReleaseCredential` is issued.  See
:meth:`_SemiDBM.open_review`.

It also supports the retention features used for temporary weather
station observations:

* *expiry takedown*: :meth:`_SemiDBM.set_expiry` pins an integer expiry
  instant to the currently live version of a key.  A plain assignment
  always starts a new version that does not inherit the previous
  version's expiry, even when the bytes are identical (and likewise after
  a delete/re-insert).
* a monotonic *cleanup watermark*: :meth:`_SemiDBM.advance_watermark`
  pushes the watermark forward (it starts at zero and never moves back)
  and takes every observation whose expiry is not later than the new
  watermark out of ordinary reads and key listings in one batch.  The
  watermark and expiry registrations survive closing and reopening.
* *investigation holds*: :meth:`_SemiDBM.preserve_evidence` keeps the
  whole byte value of a key under a unique investigation id, immutable
  against later overwrites, deletes and expiry takedowns; two ids may
  hold different versions of the same key and the holds are durable.
  :meth:`_SemiDBM.close_hold` closes an investigation so its body can no
  longer be read or the id reused.
* *read transactions*: :meth:`_SemiDBM.open_read_transaction` fixes a
  consistent whole-database view at open time (including the first read
  of any given key), stable across interleaved writes, watermark
  advances, holds and compactions on the same handle.
* *correction orders*: :meth:`_SemiDBM.submit_correction` applies a batch
  revision under a caller chosen unique order id and makes the order the
  current change source of every key it touches (deleted keys included).
  While it remains the source of all of its keys,
  :meth:`_SemiDBM.withdraw_correction` rolls the whole order back in one
  durable, subscriber-visible revision, restoring each key's pre-order
  content (or absence) and previous change source.  An ordinary
  assignment, delete or expiry takedown permanently releases the
  affected keys; eligibility, pre-states and idempotent withdrawal
  positions live in the checksummed, append only ``corrections`` log and
  survive crashes, reopening and compaction.

All retention state lives in an append only, checksummed
``retention`` log; partial trailing writes are discarded on load and
every mutating retention operation is fsynced before it returns.
"""
import os
import sys
import threading
import uuid
from binascii import crc32
import struct

from semidbm.exceptions import (
    DBMLoadError, DBMChecksumError, DBMError, ReviewError, ReviewConflict,
    DeliveryError, SubscriberError, AckError, ExpiryError, WatermarkError,
    HoldError, HoldClosed, TransactionError, CorrectionError,
    CorrectionConflict, BatchError)
from semidbm.loaders import _DELETED, FILE_FORMAT_VERSION, FILE_IDENTIFIER
from semidbm.review import (
    Review, ReleaseCredential, RELEASE_HEADER_SIZE, encode_release_record,
    parse_release_records, release_file_header, _to_bytes)
from semidbm.delivery import (
    DeliveryStore, Subscriber, DeliveryFacade, DELETE,
    normalize_operations, REVISION_CORRECTION_SUBMIT,
    REVISION_CORRECTION_WITHDRAW)
from semidbm.retention import (
    RetentionLog, Evidence, RETENTION_FILE_NAME, RETENTION_COMPACT_SUFFIX)
from semidbm.corrections import (
    CorrectionLog, CorrectionOrder, CORRECTIONS_FILE_NAME,
    CORRECTIONS_COMPACT_SUFFIX)
from semidbm.transaction import ReadTransaction
from semidbm import compat


_open = compat.file_open
_pread = getattr(os, 'pread', None)

# Size of the data file header: 4 byte magic + 2 byte major + 2 byte minor.
_HEADER_SIZE = 8
# Extension of the temporary file used while compacting.
_COMPACT_SUFFIX = '.compact'


def _write_all(fd, data):
    """Write all of ``data`` to ``fd``, looping over short writes."""
    view = memoryview(data)
    while len(view) > 0:
        written = os.write(fd, view)
        if written <= 0:
            raise DBMError('Unable to write to db file.')
        view = view[written:]


# Test-only fault injection hook: when not None, it is called with the
# target file name before every appending write.  Raising inside it (as a
# simulated process crash) leaves the exact on-disk state at that point,
# which the torn-tail recovery paths are tested against.
_write_fault = None


def _fault_point(filename):
    if _write_fault is not None:
        _write_fault(filename)


class _SemiDBM(object):
    """

    :param dbdir: The directory containing the dbm files.  If the directory
        does not exist it will be created.

    """
    _writable = True

    def __init__(self, dbdir, renamer, data_loader=None,
                 verify_checksums=False):
        self._renamer = renamer
        self._data_loader = data_loader
        self._dbdir = dbdir
        self._data_filename = os.path.join(dbdir, 'data')
        self._release_filename = os.path.join(dbdir, 'release')
        # The in memory index, mapping of key to (offset, size).
        self._index = None
        self._data_fd = None
        self._release_fd = None
        self._verify_checksums = verify_checksums
        self._current_offset = 0
        self._closed = False
        self._lock = threading.RLock()
        # --- Range review state (in memory only) ---
        # Monotonic sequence number, bumped by every successful
        # set/delete.  Versions of records that existed when the db was
        # opened implicitly have sequence number 0.
        self._seq = 0
        # key -> list of (seq, offset, size) versions, ascending by seq.
        # A tombstone (a delete) is stored as (seq, None, None).  Only
        # maintained while at least one review is open; the last entry
        # always describes the current state of the key.
        self._versions = {}
        # review id -> Review
        self._reviews = {}
        # review id -> ReleaseCredential (persisted in the release log)
        self._credentials = {}
        self._release_valid_size = 0
        # --- Batch revisions and durable change delivery ---
        # DeliveryStore owns the ``changes`` revision log and the
        # ``subscribers`` registry/acknowledgement log.
        self._delivery = None
        # subscriber name -> Subscriber handle (cached per db handle)
        self._subscriber_handles = {}
        # Convenience facade: db.delivery.submit/register/claim/ack.
        self.delivery = DeliveryFacade(self)
        # --- Expiry takedown, cleanup watermark and investigation holds ---
        # RetentionLog owns the append only ``retention`` log and the
        # in memory watermark / expiry / hold state.
        self._retention = None
        # transaction id -> ReadTransaction (in memory only)
        self._transactions = {}
        self._load_db()

    def _check_open(self):
        if self._closed:
            raise DBMError('Database is closed.')

    def _create_db_dir(self):
        if not os.path.exists(self._dbdir):
            os.makedirs(self._dbdir)

    def _load_db(self):
        self._create_db_dir()
        # Remove stale leftovers from an interrupted data compaction, an
        # interrupted retention log rewrite and an interrupted correction
        # log rewrite before anything is opened.
        if self._writable:
            for stale in (self._data_filename + _COMPACT_SUFFIX,
                          os.path.join(self._dbdir,
                                       RETENTION_FILE_NAME +
                                       RETENTION_COMPACT_SUFFIX),
                          os.path.join(self._dbdir,
                                       CORRECTIONS_FILE_NAME +
                                       CORRECTIONS_COMPACT_SUFFIX)):
                if os.path.exists(stale):
                    os.remove(stale)
        # Load the data index first so the retention log can tell which
        # expiry frames still describe a live version while replaying.
        self._index, valid_size = self._load_index(self._data_filename)
        if self._writable:
            actual_size = os.path.getsize(self._data_filename)
            if valid_size < actual_size:
                # The last write did not complete (the process died in
                # the middle of it).  Drop the partial tail so that new
                # writes append to a clean, fully valid file.  The
                # partial operation never takes effect.
                os.truncate(self._data_filename, valid_size)
        # Replay the retention log against the live key set; frames whose
        # version has already been replaced, deleted or taken down do not
        # resurrect state.  Loading also truncates any torn trailing frame.
        self._retention = RetentionLog(
            self._dbdir, writable=self._writable,
            live_keys=set(self._index))
        # Replay the correction order log.  This restores the key ->
        # current change source ownership table and every order's stored
        # pre-states; torn trailing frames are truncated away.
        self._corrections = CorrectionLog(
            self._dbdir, writable=self._writable)
        self._data_fd = os.open(self._data_filename, compat.DATA_OPEN_FLAGS)
        self._current_offset = os.lseek(self._data_fd, 0, os.SEEK_END)
        # Apply any committed watermark whose tombstone batch did not make
        # it to the data file before the previous process exited.  This is
        # idempotent: once the tombstones exist the set is always empty.
        self._reconcile_expired_entries()
        if self._writable:
            # Finish any correction submission/withdrawal whose durable
            # log frame was synced but whose data records or change-log
            # revisions did not make it to disk before the crash.
            self._reconcile_corrections()
            # Drop spent expiry/watermark frames from the append only log
            # so repeated takedown/reopen cycles cannot grow it unbounded.
            self._retention.prune_dead_frames(self._renamer)
        self._load_release_log()
        # Load (and crash-recover) the revision delivery logs.  This also
        # removes stale .compact leftovers from an interrupted log
        # rewrite.
        self._delivery = DeliveryStore(
            self._dbdir, writable=self._writable, renamer=self._renamer)
        if self._writable:
            # Recreate change-log revisions that a durable correction
            # frame references but the (best effort, sync based) change
            # log lost in the crash.
            self._reconcile_delivery()
            self.sync()

    def _delete_blob(self, key, deleted=_DELETED, crc32=crc32,
                     pack=struct.pack):
        key_size = pack('!ii', len(key), deleted)
        crc = pack('!I', crc32(key) & 0xffffffff)
        return key_size + key + crc

    def _reconcile_expired_entries(self):
        """Make the live index match the committed retention state.

        A committed watermark advance makes every entry with
        ``expiry <= watermark`` disappear from ordinary reads as one
        batch.  The retention frame is fsynced before the tombstones are
        written, so after a crash in between, reopening must finish the
        takedown here.  Expiry registrations whose version has already
        been replaced or taken down are discarded as well.
        """
        retention = self._retention
        watermark = retention.watermark
        # Expiry registrations can only refer to versions still live.
        for key in list(retention.expiry):
            if key not in self._index:
                retention.forget_expiry(key)
        expired = [key for key, expiry in retention.expiry.items()
                   if expiry <= watermark]
        if not expired:
            return
        if not self._writable:
            # Read only handles simply hide the taken-down entries.
            for key in expired:
                self._index.pop(key, None)
                retention.forget_expiry(key)
            return
        for key in expired:
            blob = self._delete_blob(key)
            try:
                _write_all(self._data_fd, blob)
            except Exception:
                os.ftruncate(self._data_fd, self._current_offset)
                raise
            self._current_offset += len(blob)
            self._index.pop(key, None)
            retention.forget_expiry(key)

    def _append_value_record(self, key, value, seq=None):
        """Append one assignment record and update index/version state.

        Returns the new ``(offset, size)``.  A partial write is truncated
        away, so the call either commits fully or leaves no trace.
        """
        key_size = len(key)
        checksum = struct.pack('!I', crc32(key + value) & 0xffffffff)
        blob = (struct.pack('!ii', key_size, len(value)) + key + value +
                checksum)
        value_offset = self._current_offset + 8 + key_size
        _write_all(self._data_fd, blob)
        self._current_offset += len(blob)
        if seq is None:
            self._track_set(key, value_offset, len(value))
        else:
            self._record_set_version(key, value_offset, len(value), seq)
        self._index[key] = (value_offset, len(value))
        return value_offset, len(value)

    def _append_tombstone_record(self, key, seq=None):
        """Append one deletion record and update index/version state."""
        blob = self._delete_blob(key)
        _write_all(self._data_fd, blob)
        self._current_offset += len(blob)
        if seq is None:
            self._track_delete(key)
        else:
            self._record_delete_version(key, seq)
        self._index.pop(key, None)

    def _release_owner(self, key):
        """Durably end an order's ownership of ``key`` because an
        ordinary write, delete or expiry takedown overwrote it."""
        owner = self._corrections.owners.get(key)
        if owner is not None:
            self._corrections.remember_release(owner, key)

    def _reconcile_corrections(self):
        """Make the data file match every durable correction order frame.

        A submission or withdrawal frame is fsynced before its data
        records are written, so a crash in between is finished here on
        reopen, all or nothing.  Each frame records the data file offset
        one past its whole record batch: a file at least that long means
        the batch completed (partial tails were already truncated during
        the index load), while a shorter file means the batch was torn
        and is re-appended from the frame.  Pre-states stored in the log
        make every step replayable without consulting the (possibly
        compacted) change log.
        """
        corrections = self._corrections
        # A fresh sequence number for any records this recovery appends;
        # no in-session snapshot readers exist while loading, so the
        # exact number only has to be strictly above any prior one.
        seq = self._seq + 1
        pending_fsync = False
        for order_id, order in corrections.orders.items():
            if not order['withdrawn']:
                end_offset = order['data_offset']
                targets = [(key, new_value)
                           for key, _pre, _owner, new_value
                           in order['entries']]
            elif order['entries']:
                end_offset = order['withdraw_data_offset']
                targets = [(key, pre_value)
                           for key, pre_value, _owner, _new
                           in order['entries']]
            else:
                # Compacted log: only the withdrawal marker survives, so
                # nothing remains to restore here.
                continue
            if self._current_offset < end_offset:
                # Interrupted batch: re-append every record from the
                # frame.  Torn partial tails were truncated away during
                # the index load, so this starts at a clean offset.
                for key, value in targets:
                    if value is None:
                        self._append_tombstone_record(key, seq)
                    else:
                        self._append_value_record(key, value, seq)
                        # Restored bodies are ordinary assignments and do
                        # not inherit the replaced version's expiry.
                        self._retention.forget_expiry(key)
                    pending_fsync = True
        if pending_fsync:
            os.fsync(self._data_fd)
            # Expiry registrations may have been dropped above; prune the
            # dead frames while we are already in recovery.
            self._retention.has_dead_frames = True
        self._reconcile_ownership()

    def _reconcile_ownership(self):
        """Make the key -> source ownership table match the live data.

        The corrections log is fsynced before, and ordinary writes only
        release an owned key *after*, their data records.  A crash in
        that window can leave a data record on disk without its durable
        release frame.  For every still-active order, a key whose live
        value differs from the order's written value (or whose presence
        disagrees with a deletion) was clearly overwritten by a later
        change source, so the order loses eligibility for it even though
        the release frame was lost.  Identical bytes never trigger this:
        a genuinely surviving order keeps full eligibility.
        """
        for order_id, order in self._corrections.orders.items():
            if order['withdrawn']:
                continue
            for key, _pre, _owner, new_value in order['entries']:
                if self._corrections.owners.get(key) != order_id:
                    continue
                if new_value is None:
                    overwritten = key in self._index
                else:
                    loc = self._index.get(key)
                    if loc is None:
                        overwritten = True
                    else:
                        overwritten = (
                            self._read_value_at(key, loc[0], loc[1]) !=
                            new_value)
                if overwritten:
                    # Reflect the lost release frame without appending
                    # another one: eligibility is derived from this table.
                    del self._corrections.owners[key]

    def _reconcile_delivery(self):
        """Recreate change-log revisions that durable correction frames
        reference but the change log no longer contains.

        Positions below the log's compaction base were reclaimed on
        purpose and are skipped; anything above it that a correction
        references must exist, and a missing revision is rebuilt so
        subscribers see exactly the durable outcome.
        """
        changes = self._delivery.changes
        base = changes.base_position
        missing = []
        for order_id, order in self._corrections.orders.items():
            position = order['position']
            if (position is not None and position > base and
                    position not in changes.records):
                ops = [(key, new_value)
                       for key, _pre, _owner, new_value
                       in order['entries']]
                missing.append((position, ops,
                                REVISION_CORRECTION_SUBMIT, order_id))
            wposition = order['withdraw_position']
            if (wposition is not None and wposition > base and
                    wposition not in changes.records):
                ops = [(key, pre_value)
                       for key, pre_value, _owner, _new
                       in order['entries']]
                missing.append((wposition, ops,
                                REVISION_CORRECTION_WITHDRAW, order_id))
        missing.sort(key=lambda item: item[0])
        for position, ops, kind, order_id in missing:
            changes.append_revision(position, ops, kind, order_id)
        if missing:
            changes.fsync()

    def _load_index(self, filename):
        # This method is only used upon instantiation to populate
        # the in memory index.
        if not os.path.exists(filename):
            self._write_headers(filename)
            return {}, _HEADER_SIZE
        try:
            return self._load_index_from_fileobj(filename)
        except ValueError as e:
            raise DBMLoadError("Bad index file %s: %s" % (filename, e))

    def _write_headers(self, filename):
        with _open(filename, 'wb') as f:
            # Magic number identifier.
            f.write(FILE_IDENTIFIER)
            # File version format.
            f.write(struct.pack('!HH', *FILE_FORMAT_VERSION))

    def _load_index_from_fileobj(self, filename):
        index = {}
        # Offset one past the last complete record.  The loaders only
        # ever yield complete records and stop at a partial trailing
        # record, so this tracks the valid size of the file.
        valid_size = _HEADER_SIZE
        for key_name, offset, size in self._data_loader.iter_keys(filename):
            size = int(size)
            offset = int(offset)
            if size == _DELETED:
                # This is a deleted item so we need to make sure that this
                # value is not in the index.
                index.pop(key_name, None)
                valid_size = offset + 4
            else:
                index[key_name] = (offset, size)
                valid_size = offset + size + 4
        return index, valid_size

    def _load_release_log(self):
        self._credentials = {}
        self._release_valid_size = 0
        filename = self._release_filename
        if not os.path.exists(filename):
            return
        actual_size = os.path.getsize(filename)
        if actual_size < RELEASE_HEADER_SIZE:
            # The file was created but the header was never fully
            # written (crash).  It contains no valid credentials.
            if self._writable:
                os.truncate(filename, 0)
            return
        valid_size = RELEASE_HEADER_SIZE
        with _open(filename, 'rb') as f:
            for credential in parse_release_records(f):
                self._credentials[credential.review_id] = credential
                valid_size = f.tell()
        if valid_size < actual_size and self._writable:
            # A release record was only partially written (crash); the
            # partial release does not take effect.
            os.truncate(filename, valid_size)
        self._release_valid_size = valid_size

    def _read_exact_at(self, fd, size, offset):
        chunks = []
        if _pread is not None:
            while size > 0:
                chunk = _pread(fd, size, offset)
                if not chunk:
                    raise DBMError('Data file is shorter than expected.')
                chunks.append(chunk)
                offset += len(chunk)
                size -= len(chunk)
        else:
            # Fallback for platforms without pread: reposition the fd.
            with self._lock:
                os.lseek(fd, offset, os.SEEK_SET)
                while size > 0:
                    chunk = os.read(fd, size)
                    if not chunk:
                        raise DBMError('Data file is shorter than expected.')
                    chunks.append(chunk)
                    size -= len(chunk)
        if len(chunks) == 1:
            return chunks[0]
        return b''.join(chunks)

    def _read_value_at(self, key, offset, size):
        if not self._verify_checksums:
            return self._read_exact_at(self._data_fd, size, offset)
        # Checksum is stored at the end of the value.
        data = self._read_exact_at(self._data_fd, size + 4, offset)
        return self._verify_checksum_data(key, data)

    def __getitem__(self, key, str_type=compat.str_type,
                    isinstance=isinstance):
        self._check_open()
        if isinstance(key, str_type):
            key = key.encode('utf-8')
        offset, size = self._index[key]
        return self._read_value_at(key, offset, size)

    def _verify_checksum_data(self, key, data):
        # key is the bytes of the key,
        # data is the bytes of the value + 4 byte checksum at the end.
        value = data[:-4]
        expected = struct.unpack('!I', data[-4:])[0]
        actual = crc32(key)
        actual = crc32(value, actual)
        if actual & 0xffffffff != expected:
            raise DBMChecksumError(
                "Corrupt data detected: invalid checksum for key %s" % key)
        return value

    def __setitem__(self, key, value, len=len, crc32=crc32,
                    str_type=compat.str_type, pack=struct.pack,
                    isinstance=isinstance):
        if isinstance(key, str_type):
            key = key.encode('utf-8')
        if isinstance(value, str_type):
            value = value.encode('utf-8')
        # Write the new data out at the end of the file.
        # Format is
        # 4 bytes   4bytes              4bytes
        # <keysize><valsize><key><val><keyvalcksum>
        # Everything except for the actual checksum + value
        key_size = len(key)
        val_size = len(value)
        keyval_size = pack('!ii', key_size, val_size)
        keyval = key + value
        checksum = pack('!I', crc32(keyval) & 0xffffffff)
        blob = keyval_size + keyval + checksum
        with self._lock:
            self._check_open()
            value_offset = self._current_offset + 8 + key_size
            try:
                _write_all(self._data_fd, blob)
            except Exception:
                # Do not leave a partial record behind.
                os.ftruncate(self._data_fd, self._current_offset)
                raise
            self._track_set(key, value_offset, val_size)
            # Update the in memory index.
            self._index[key] = (value_offset, val_size)
            self._current_offset += len(blob)
            # A plain assignment always starts a new version; even a
            # same-value overwrite does not inherit the previous
            # version's expiry registration.
            self._retention.forget_expiry(key)
            # A plain assignment takes the key away from any correction
            # order that previously owned it; the order can never become
            # eligible again, even for identical bytes.
            self._release_owner(key)
            # Every successful single-key assignment is one delivery
            # revision (same-value overwrites included).  The record is
            # appended without an extra fsync: the legacy interface keeps
            # its sync()/close() durability promise, and sync() now also
            # fsyncs the delivery log.
            position = self._next_revision_position()
            self._delivery.append_revision(position, [(key, value)])

    def __contains__(self, key):
        return key in self._index

    def __delitem__(self, key, len=len, deleted=_DELETED,
                    str_type=compat.str_type, isinstance=isinstance,
                    crc32=crc32, pack=struct.pack):
        if isinstance(key, str_type):
            key = key.encode('utf-8')
        key_size = pack('!ii', len(key), deleted)
        crc = pack('!I', crc32(key) & 0xffffffff)
        blob = key_size + key + crc
        with self._lock:
            self._check_open()
            if key not in self._index:
                raise KeyError(key)
            try:
                _write_all(self._data_fd, blob)
            except Exception:
                # Do not leave a partial record behind.
                os.ftruncate(self._data_fd, self._current_offset)
                raise
            self._track_delete(key)
            del self._index[key]
            self._current_offset += len(blob)
            # The deleted version is gone, so is any expiry that was
            # registered against it; a later re-insert starts fresh.
            self._retention.forget_expiry(key)
            # The ordinary delete also takes over the key's source.
            self._release_owner(key)
            # Every successful delete is one delivery revision carrying a
            # deletion marker.
            position = self._next_revision_position()
            self._delivery.append_revision(position, [(key, None)])

    def __iter__(self):
        for key in self._index:
            yield key

    def keys(self):
        """Return all they keys in the db.

        The keys are returned in an arbitrary order.

        """
        return self._index.keys()

    def values(self):
        return [self[key] for key in self._index]

    def close(self, compact=False):
        """Close the db.

        The data is synced to disk and the db is closed.
        Once the db has been closed, no further reads or writes
        are allowed.

        :param compact: Indicate whether or not to compact the db
            before closing the db.

        """
        with self._lock:
            if self._closed:
                return
            if compact:
                self.compact()
            self.sync()
            os.close(self._data_fd)
            if self._release_fd is not None:
                os.close(self._release_fd)
                self._release_fd = None
            if self._retention is not None:
                self._retention.close()
            if self._corrections is not None:
                self._corrections.close()
            if self._delivery is not None:
                self._delivery.close()
            self._closed = True
            self._invalidate_reviews()

    def _invalidate_reviews(self):
        # Open reviews and read transactions do not survive the db being
        # closed; only issued credentials and persisted holds are kept.
        for review in self._reviews.values():
            review._closed = True
        self._reviews.clear()
        for txn in self._transactions.values():
            txn._closed = True
        self._transactions.clear()
        self._versions.clear()

    def sync(self):
        """Sync the db to disk.

        This will flush any of the existing buffers and
        fsync the data to disk.

        You should call this method to guarantee that the data
        is written to disk.  This method is also called whenever
        the dbm is `close()`'d.

        """
        # The files are opened unbuffered so we don't technically
        # need to flush the file objects.
        os.fsync(self._data_fd)
        if self._release_fd is not None:
            os.fsync(self._release_fd)
        if self._retention is not None:
            self._retention.fsync()
        if self._corrections is not None:
            self._corrections.fsync()
        if self._delivery is not None:
            self._delivery.fsync()

    # ------------------------------------------------------------------
    # Range reviews: version tracking
    # ------------------------------------------------------------------

    def _track_set(self, key, offset, size):
        # Called with the lock held after a set was written to disk.
        self._seq += 1
        self._record_set_version(key, offset, size, self._seq)

    def _record_set_version(self, key, offset, size, seq):
        # Record a set version at an explicit sequence number.  For the
        # legacy path ``seq`` is the freshly bumped self._seq; a batch
        # revision passes one shared seq for all of its keys so a review
        # opened between batches sees the whole batch at one position.
        # Called before self._index[key] is updated, so the old entry is
        # still visible for the pre-session version (seq 0).
        if not self._has_snapshot_readers():
            return
        vs = self._versions.get(key)
        if vs is None:
            if key in self._index:
                # The overwritten version predates this db session;
                # its exact sequence number is unknown but 0 is correct
                # for every review that can observe it.
                old_offset, old_size = self._index[key]
                self._versions[key] = [(0, old_offset, old_size),
                                       (seq, offset, size)]
            else:
                self._versions[key] = [(seq, offset, size)]
        else:
            vs.append((seq, offset, size))
            self._prune_key_versions(key)
        self._mark_reviews(key)

    def _track_delete(self, key):
        # Called with the lock held after a delete was written to disk.
        self._seq += 1
        self._record_delete_version(key, self._seq)

    def _record_delete_version(self, key, seq):
        # Record a tombstone at an explicit sequence number.  Called
        # before del self._index[key].
        if not self._has_snapshot_readers():
            return
        vs = self._versions.get(key)
        if vs is None:
            old_offset, old_size = self._index[key]
            self._versions[key] = [(0, old_offset, old_size),
                                   (seq, None, None)]
        else:
            vs.append((seq, None, None))
            self._prune_key_versions(key)
        self._mark_reviews(key)

    def _has_snapshot_readers(self):
        return bool(self._reviews) or bool(self._transactions)

    def _reader_seqs(self):
        # Sequence numbers of every currently open snapshot reader;
        # versions that none of them can observe are pruned.
        seqs = [review._seq for review in self._reviews.values()]
        seqs.extend(txn._seq for txn in self._transactions.values())
        return seqs

    def _mark_reviews(self, key):
        for review in self._reviews.values():
            if review.start <= key < review.end:
                review._conflicted = True

    def _prune_key_versions(self, key):
        # Drop historical versions of ``key`` that no open review or read
        # transaction can observe.  A version i is observable by a reader
        # with sequence number t iff seq_i <= t < seq_(i+1); the last
        # (current) version is always kept.
        vs = self._versions.get(key)
        if vs is None:
            return
        if not self._has_snapshot_readers():
            del self._versions[key]
            return
        if len(vs) == 1:
            return
        reader_seqs = self._reader_seqs()
        kept = []
        for i in range(len(vs) - 1):
            seq_i = vs[i][0]
            seq_next = vs[i + 1][0]
            for t in reader_seqs:
                if seq_i <= t < seq_next:
                    kept.append(vs[i])
                    break
        kept.append(vs[-1])
        if len(kept) == 1 and kept[0][1] is None:
            # Only a tombstone remains and no open reader needs the
            # versions before it; the absence of an entry is equivalent.
            del self._versions[key]
        else:
            self._versions[key] = kept

    def _version_at(self, key, seq):
        # Return the (offset, size) of the version of ``key`` visible at
        # sequence number ``seq``, or None if the key is not visible.
        vs = self._versions.get(key)
        if vs is None:
            return self._index.get(key)
        found = None
        for version_seq, offset, size in vs:
            if version_seq > seq:
                break
            found = (offset, size)
        if found is None or found[0] is None:
            return None
        return found

    # ------------------------------------------------------------------
    # Range reviews: public interface
    # ------------------------------------------------------------------

    def open_review(self, start, end):
        """Open a review over the key range ``[start, end)``.

        Keys are compared in byte order; ``start`` must be strictly
        smaller than ``end``.  Each call returns a new
        :class:`semidbm.review.Review` with its own unique id.  The
        review sees the range exactly as it was when this method
        returned, including records that are only read later, and it
        stays readable across writes, deletes and compactions.  A range
        that contains no records can be reviewed as usual.

        The review holds on to historical record versions until it is
        released (:meth:`semidbm.review.Review.release`) or abandoned
        (:meth:`semidbm.review.Review.abort`).
        """
        start = _to_bytes(start, 'start')
        end = _to_bytes(end, 'end')
        if not start < end:
            raise ValueError(
                'start must be less than end (got %r >= %r)' % (start, end))
        with self._lock:
            self._check_open()
            review = Review(self, uuid.uuid4().hex, start, end, self._seq)
            self._reviews[review.id] = review
            return review

    def get_credential(self, review_id):
        """Return the release credential issued for ``review_id``.

        Returns None if no credential was issued for that review (for
        example because the release conflicted or the review was
        abandoned).  Credentials are durable: they are still available
        after the database is closed and reopened.
        """
        self._check_open()
        if isinstance(review_id, bytes):
            review_id = review_id.decode('utf-8')
        return self._credentials.get(review_id)

    def credentials(self):
        """Return a list of all release credentials issued on this db."""
        self._check_open()
        return list(self._credentials.values())

    # ------------------------------------------------------------------
    # Range reviews: callbacks used by semidbm.review.Review
    # ------------------------------------------------------------------

    def _check_review(self, review):
        self._check_open()
        if review._closed:
            raise ReviewError('Review %r is closed.' % (review.id,))

    def _review_get(self, review, key):
        self._check_review(review)
        version = self._version_at(key, review._seq)
        if version is None:
            raise KeyError(key)
        return self._read_value_at(key, version[0], version[1])

    def _review_contains(self, review, key):
        self._check_review(review)
        return self._version_at(key, review._seq) is not None

    def _review_visible_keys(self, review):
        self._check_review(review)
        with self._lock:
            seq = review._seq
            start = review.start
            end = review.end
            candidates = set()
            for key in self._index:
                if start <= key < end:
                    candidates.add(key)
            for key in self._versions:
                if start <= key < end:
                    candidates.add(key)
            visible = [key for key in candidates
                       if self._version_at(key, seq) is not None]
            visible.sort()
            return visible

    def _review_keys(self, review):
        return iter(self._review_visible_keys(review))

    def _review_items(self, review):
        self._check_review(review)
        for key in self._review_visible_keys(review):
            yield key, self._review_get(review, key)

    def _review_values(self, review):
        self._check_review(review)
        for key in self._review_visible_keys(review):
            yield self._review_get(review, key)

    def _review_len(self, review):
        return len(self._review_visible_keys(review))

    def _review_release(self, review, report_id):
        with self._lock:
            self._check_open()
            if not self._writable:
                raise DBMError(
                    "Can't release: db opened in read only mode.")
            if review._closed:
                raise ReviewError('Review %r is closed.' % (review.id,))
            if self._reviews.get(review.id) is not review:
                raise ReviewError(
                    'Review %r does not belong to this database.'
                    % (review.id,))
            if review._conflicted:
                # The review stays open (its snapshot remains readable
                # and it can be aborted); it can never be released
                # successfully though, and no credential is recorded.
                raise ReviewConflict(
                    'Records in range [%r, %r) were added, overwritten or '
                    'deleted after the review was opened.'
                    % (review.start, review.end))
            credential = ReleaseCredential(review.id, review.start,
                                           review.end, report_id)
            # The credential is synced to disk before it is returned, so
            # a returned credential always survives a crash.
            self._append_release_record(encode_release_record(credential))
            self._credentials[review.id] = credential
            self._close_review(review)
            return credential

    def _review_abort(self, review):
        with self._lock:
            if review._closed:
                return
            if self._reviews.get(review.id) is review:
                self._close_review(review)
            review._closed = True

    def _close_review(self, review):
        review._closed = True
        self._reviews.pop(review.id, None)
        self._prune_after_reader_closed()

    def _prune_after_reader_closed(self):
        # Reclaim historical versions that no remaining snapshot reader
        # (review or read transaction) can observe.
        if self._has_snapshot_readers():
            for key in list(self._versions):
                self._prune_key_versions(key)
        else:
            # No open readers: no historical versions are needed.
            self._versions.clear()

    def _append_release_record(self, record):
        if self._release_fd is None:
            self._release_fd = os.open(
                self._release_filename,
                os.O_WRONLY | os.O_CREAT | os.O_APPEND)
        if self._release_valid_size == 0:
            _write_all(self._release_fd, release_file_header())
            self._release_valid_size = RELEASE_HEADER_SIZE
        try:
            _write_all(self._release_fd, record)
            os.fsync(self._release_fd)
        except Exception:
            # Do not leave a partial record behind.
            os.ftruncate(self._release_fd, self._release_valid_size)
            raise
        self._release_valid_size += len(record)

    # ------------------------------------------------------------------
    # Expiry takedown and cleanup watermark
    # ------------------------------------------------------------------

    @property
    def watermark(self):
        """The current cleanup watermark (nonnegative int, starts at 0)."""
        self._check_open()
        return self._retention.watermark

    def expiry_of(self, key):
        """Return the expiry instant registered for the current version
        of ``key``, or ``None`` if none is registered.

        A registration always belongs to one specific version: a new
        assignment (or a delete followed by a re-insert) starts a version
        without any expiry, even when the byte value is unchanged.
        """
        self._check_open()
        key = _to_bytes(key, 'key')
        return self._retention.expiry.get(key)

    def set_expiry(self, key, expiry):
        """Register or update the expiry instant of the current version.

        :param key: The key of an observation that is currently in the
            business database (bytes or str).
        :param expiry: A nonnegative integer instant.  The registration
            is pinned to the version currently live; later assignments
            do not inherit it.  Updating replaces the instant of this
            same version.
        :raises KeyError: if ``key`` is not currently live (for example
            it was deleted or already taken down).
        :raises semidbm.ExpiryError: if ``expiry`` is not a nonnegative
            integer or is not later than the current cleanup watermark.
        :raises semidbm.DBMError: if the db is closed or read only.

        The registration is synced to disk before this returns.
        """
        key = _to_bytes(key, 'key')
        expiry = self._check_expiry_instant(expiry)
        with self._lock:
            self._check_open()
            self._check_writable('register an expiry')
            if key not in self._index:
                raise KeyError(key)
            self._retention.append_expiry(key, expiry)

    def _check_expiry_instant(self, expiry):
        if isinstance(expiry, bool) or not isinstance(expiry, int):
            raise ExpiryError(
                'expiry instant must be an integer, got %s'
                % type(expiry).__name__)
        if expiry < 0:
            raise ExpiryError(
                'expiry instant must be nonnegative, got %d' % expiry)
        if expiry <= self._retention.watermark:
            raise ExpiryError(
                'expiry instant %d is not later than the current '
                'watermark %d.' % (expiry, self._retention.watermark))
        return expiry

    def advance_watermark(self, watermark):
        """Advance the cleanup watermark to ``watermark``.

        The watermark starts at zero and can never move backwards: an
        earlier target raises :class:`semidbm.WatermarkError` and changes
        nothing, while re-advancing to the current instant is an
        idempotent no-op (no frame is appended and no entry is taken down
        again).  After a successful advance, all live observations whose
        registered expiry is not later than the new watermark disappear
        together from ordinary reads (``db[key]``, ``key in db``,
        :meth:`keys` and
        iteration).  The advance and the whole takedown batch are
        atomic across crashes: the retention frame is committed before
        the tombstones are written, so reopening finishes an interrupted
        takedown automatically.
        """
        if isinstance(watermark, bool) or not isinstance(watermark, int):
            raise WatermarkError(
                'watermark must be an integer, got %s'
                % type(watermark).__name__)
        with self._lock:
            self._check_open()
            self._check_writable('advance the watermark')
            current = self._retention.watermark
            if watermark < current:
                # The watermark can never move backwards.
                raise WatermarkError(
                    'watermark can only move forward (current: %d, '
                    'requested: %d).' % (current, watermark))
            if watermark == current:
                # Re-advancing to the same instant has no extra effect:
                # no frame is appended and nothing is taken down again.
                return current
            retention = self._retention
            # Commit the new watermark durably first.  If the process
            # exits after this point, reopening takes the batch down.
            retention.append_watermark(watermark)
            expired = sorted(
                key for key, expiry in retention.expiry.items()
                if expiry <= watermark)
            # Write the tombstones as one batch, bumping the version
            # sequence once so snapshot readers see the whole takedown at
            # one position.
            if expired:
                self._seq += 1
                seq = self._seq
                for key in expired:
                    blob = self._delete_blob(key)
                    try:
                        _write_all(self._data_fd, blob)
                    except Exception:
                        os.ftruncate(self._data_fd,
                                     self._current_offset)
                        raise
                    self._current_offset += len(blob)
                    self._record_delete_version(key, seq)
                    self._index.pop(key, None)
                    retention.forget_expiry(key)
                    # Expiry takedown is an ordinary change source and
                    # permanently releases any order owning the key.
                    self._release_owner(key)
                os.fsync(self._data_fd)
                # One delivery revision carrying the whole batch, so
                # change subscribers observe the takedown atomically too.
                position = self._next_revision_position()
                self._delivery.append_revision(
                    position, [(key, None) for key in expired])
            return watermark

    def _check_writable(self, action):
        if not self._writable:
            raise DBMError("Can't %s: db opened in read only mode."
                           % action)

    # ------------------------------------------------------------------
    # Investigation holds (evidence preservation)
    # ------------------------------------------------------------------

    def preserve_evidence(self, hold_id, key):
        """Preserve the current value of ``key`` under ``hold_id``.

        The investigation id must be unique.  Preserving records the
        whole byte value that ``key`` has while it is still in the
        business database; later overwrites, deletes and expiry takedowns
        never change what :meth:`read_evidence` returns for the id.

        Reusing an existing id with the same key is idempotent and keeps
        pointing at the originally preserved version (even if that
        investigation has since been closed, in which case it stays
        closed).  Reusing an id with a different key raises
        :class:`semidbm.HoldError`; reusing a closed id raises
        :class:`semidbm.HoldClosed`.

        :raises KeyError: if ``key`` is not currently live.
        :raises semidbm.HoldClosed: if ``hold_id`` names an already
            closed investigation.
        :raises semidbm.HoldError: if the id exists for another key or
            the db is read only.

        The hold is synced to disk (including the value it references)
        before this returns.
        """
        hold_id = self._normalise_hold_id(hold_id)
        key = _to_bytes(key, 'key')
        with self._lock:
            self._check_open()
            self._check_writable('preserve evidence')
            retention = self._retention
            existing = retention.holds.get(hold_id)
            if existing is not None:
                if existing['closed']:
                    # A closed investigation can never be reopened,
                    # regardless of the key supplied.
                    raise HoldClosed(
                        'Investigation hold %r has been closed and cannot '
                        'be used again.' % (hold_id,))
                if existing['key'] != key:
                    raise HoldError(
                        'Investigation hold %r already preserves key %r; '
                        'it cannot be reused for key %r.'
                        % (hold_id, existing['key'], key))
                return Evidence(self, hold_id, existing['key'])
            if key not in self._index:
                raise KeyError(key)
            offset, size = self._index[key]
            # Make sure the referenced bytes are on disk before the hold
            # frame references them.
            os.fsync(self._data_fd)
            retention.append_hold(hold_id, key, offset, size)
            return Evidence(self, hold_id, key)

    def read_evidence(self, hold_id):
        """Return the byte value preserved under investigation ``hold_id``.

        :raises semidbm.HoldError: if the id is unknown.
        :raises semidbm.HoldClosed: if that investigation was closed.
        """
        self._check_open()
        hold_id = self._normalise_hold_id(hold_id)
        retention = self._retention
        retention.check_hold_readable(hold_id)
        state = retention.holds[hold_id]
        return self._read_value_at(state['key'], state['offset'],
                                   state['size'])

    def close_hold(self, hold_id):
        """Close investigation ``hold_id``.

        Afterwards the id can neither read the preserved body nor be used
        to preserve evidence again.  Closing an unknown id raises
        :class:`semidbm.HoldError`; closing an already closed hold is a
        no-op.  The closure is synced to disk before this returns.
        """
        self._check_open()
        hold_id = self._normalise_hold_id(hold_id)
        with self._lock:
            self._check_writable('close an investigation')
            retention = self._retention
            if hold_id not in retention.holds:
                raise HoldError(
                    'Unknown investigation hold %r.' % (hold_id,))
            if retention.is_hold_closed(hold_id):
                return
            retention.append_hold_closed(hold_id)

    def hold_is_closed(self, hold_id):
        """Whether investigation ``hold_id`` has been closed.

        Unknown ids raise :class:`semidbm.HoldError`.
        """
        self._check_open()
        hold_id = self._normalise_hold_id(hold_id)
        if hold_id not in self._retention.holds:
            raise HoldError('Unknown investigation hold %r.' % (hold_id,))
        return self._retention.is_hold_closed(hold_id)

    def hold_ids(self):
        """Return all known investigation ids, including closed ones."""
        self._check_open()
        return sorted(self._retention.holds)

    def get_evidence(self, hold_id):
        """Return an :class:`semidbm.retention.Evidence` handle for an
        existing hold, or ``None`` if the id is unknown."""
        self._check_open()
        hold_id = self._normalise_hold_id(hold_id)
        state = self._retention.holds.get(hold_id)
        if state is None:
            return None
        return Evidence(self, hold_id, state['key'])

    def _is_hold_closed(self, hold_id):
        return self._retention.is_hold_closed(hold_id)

    @staticmethod
    def _normalise_hold_id(hold_id):
        from semidbm.retention import _normalise_hold_id
        return _normalise_hold_id(hold_id)

    # ------------------------------------------------------------------
    # Read transactions (whole-database snapshot reads)
    # ------------------------------------------------------------------

    def open_read_transaction(self):
        """Open a read transaction pinned to the database as of now.

        Every read through the returned
        :class:`semidbm.transaction.ReadTransaction` -- including the
        first read of any given key -- sees the value that was live when
        the transaction opened, even if the watermark is advanced, the
        key is overwritten or deleted while it is open.  Read
        transactions, ordinary writes, watermark advances, holds and
        compactions may all interleave on the same database handle.

        Read transactions are in memory only and do not survive
        :meth:`close`; close them explicitly (or use them as context
        managers) to release the record versions they pin.
        """
        with self._lock:
            self._check_open()
            txn = ReadTransaction(self, uuid.uuid4().hex, self._seq)
            self._transactions[txn.id] = txn
            return txn

    def _check_txn(self, txn):
        self._check_open()
        if txn._closed:
            raise TransactionError(
                'Read transaction %r is closed.' % txn.id)

    def _txn_get(self, txn, key):
        self._check_txn(txn)
        version = self._version_at(key, txn._seq)
        if version is None:
            raise KeyError(key)
        return self._read_value_at(key, version[0], version[1])

    def _txn_contains(self, txn, key):
        self._check_txn(txn)
        return self._version_at(key, txn._seq) is not None

    def _txn_visible_keys(self, txn):
        self._check_txn(txn)
        with self._lock:
            seq = txn._seq
            candidates = set(self._index)
            candidates.update(self._versions)
            visible = [key for key in candidates
                       if self._version_at(key, seq) is not None]
            visible.sort()
            return visible

    def _txn_keys(self, txn):
        return iter(self._txn_visible_keys(txn))

    def _txn_items(self, txn):
        self._check_txn(txn)
        for key in self._txn_visible_keys(txn):
            yield key, self._txn_get(txn, key)

    def _txn_values(self, txn):
        self._check_txn(txn)
        for key in self._txn_visible_keys(txn):
            yield self._txn_get(txn, key)

    def _txn_len(self, txn):
        return len(self._txn_visible_keys(txn))

    def _close_read_transaction(self, txn):
        with self._lock:
            if txn._closed:
                return
            txn._closed = True
            self._transactions.pop(txn.id, None)
            self._prune_after_reader_closed()

    # ------------------------------------------------------------------
    # Correction orders (identifiable, withdrawable batch corrections)
    # ------------------------------------------------------------------

    def _next_revision_position(self):
        """Allocate a revision position that is unique even across crashes.

        The corrections log remembers every position ever handed to a
        durable correction revision, so taking the maximum of the change
        log head and the correction log watermark prevents a rebuilt
        revision from colliding with an earlier one after reopening.
        """
        return max(self._delivery.head, self._corrections.max_position) + 1

    @staticmethod
    def _normalise_order_id(order_id):
        return _to_bytes(order_id, 'order_id')

    def submit_correction(self, order_id, changes):
        """Submit one batch correction under a unique ``order_id``.

        ``changes`` follows the same rules as :meth:`batch_revise`: a
        mapping or a sequence of ``(key, value)`` pairs, with
        :data:`semidbm.DELETE` (or ``None``) meaning a deletion.  The
        whole batch is one atomic revision and one change-log entry.

        On success the order becomes the current change source of every
        key it touches, including keys it deletes.  The revision is
        durable (synced to disk) before this returns; the returned
        position is also the subscriber-visible change position.

        :raises semidbm.CorrectionError: if ``order_id`` was already
            used (including by an order that has since been withdrawn).
        :raises semidbm.BatchError: if the batch is empty, lists a key
            twice, or deletes a key that is not currently live.
        """
        order_id = self._normalise_order_id(order_id)
        ops = normalize_operations(changes)
        with self._lock:
            self._check_open()
            self._check_writable('submit a correction order')
            if self._corrections.has_order(order_id):
                raise CorrectionError(
                    'Correction order id %r has already been used and '
                    'cannot be reused.' % (order_id,))
            for key, value in ops:
                if value is None and key not in self._index:
                    raise BatchError(
                        'cannot delete missing key %r in correction '
                        'order %r' % (key, order_id))
            # Snapshot the pre-state of every key before writing.  These
            # bytes (and the previous change source of each key) are
            # persisted with the order so a later withdrawal works across
            # compaction and reopening.
            entries = []
            for key, value in ops:
                if key in self._index:
                    old_offset, old_size = self._index[key]
                    pre_value = self._read_value_at(key, old_offset,
                                                     old_size)
                else:
                    pre_value = None
                previous_owner = self._corrections.owners.get(key)
                entries.append((key, pre_value, previous_owner, value))
            position = self._next_revision_position()
            data_start = self._current_offset
            blobs = []
            running_offset = data_start
            for key, _pre, _owner, value in entries:
                if value is None:
                    blob = self._delete_blob(key)
                    blobs.append((key, None, blob))
                    running_offset += len(blob)
                else:
                    key_size = len(key)
                    checksum = struct.pack(
                        '!I', crc32(key + value) & 0xffffffff)
                    blob = (struct.pack('!ii', key_size, len(value)) +
                            key + value + checksum)
                    value_offset = running_offset + 8 + key_size
                    blobs.append((key, (value_offset, len(value)), blob))
                    running_offset += len(blob)
            data_end = running_offset
            # Commit the order bookkeeping first and durably: if the
            # process dies while writing the data records, reopening
            # finishes the committed submission from this frame.
            self._corrections.remember_submission(order_id, position,
                                                  data_end, entries)
            try:
                for _key, _loc, blob in blobs:
                    _fault_point(self._data_filename)
                    _write_all(self._data_fd, blob)
            except Exception:
                os.ftruncate(self._data_fd, self._current_offset)
                raise
            # One shared sequence number for the whole correction so
            # snapshot readers see all of it at one position.
            self._seq += 1
            seq = self._seq
            for key, loc, blob in blobs:
                self._current_offset += len(blob)
                if loc is None:
                    self._record_delete_version(key, seq)
                    del self._index[key]
                    self._retention.forget_expiry(key)
                else:
                    self._record_set_version(key, loc[0], loc[1], seq)
                    self._index[key] = loc
                    self._retention.forget_expiry(key)
            os.fsync(self._data_fd)
            self._delivery.append_revision(
                position,
                [(key, None if value is None else value)
                 for key, _pre, _owner, value in entries],
                REVISION_CORRECTION_SUBMIT, order_id)
            self._delivery.fsync()
            return position

    def withdraw_correction(self, order_id):
        """Withdraw a previously submitted correction order as one unit.

        Eligibility: the order must still be the current change source of
        every key it touched.  On success each key returns to the content
        (or absent state) it had immediately before the order was
        submitted and the previous change source is restored.  The
        restored bodies are ordinary assignments, so they follow the
        normal expiry rules (no expiry is inherited).  The withdrawal is
        one subscriber-visible revision containing every restore, and is
        durable before this returns its position.

        Repeatedly withdrawing an already withdrawn order -- including
        after closing and reopening the database -- is idempotent and
        keeps returning the original withdrawal position without creating
        another change.

        :raises semidbm.CorrectionConflict: if at least one key has since
            been overwritten, deleted or taken down by another change
            source.  The exception names the blocking keys and the whole
            order is left unchanged.
        :raises semidbm.CorrectionError: if the order id is unknown.
        """
        order_id = self._normalise_order_id(order_id)
        with self._lock:
            self._check_open()
            self._check_writable('withdraw a correction order')
            order = self._corrections.orders.get(order_id)
            if order is None:
                raise CorrectionError(
                    'Unknown correction order %r.' % (order_id,))
            if order['withdrawn']:
                # Idempotent, including after reopening: no second change
                # is ever produced.
                return order['withdraw_position']
            blocking = self._corrections.blocking_keys(order_id)
            if blocking:
                raise CorrectionConflict(order_id, blocking)
            position = self._next_revision_position()
            # Compute the exact end offset of the restore batch, so crash
            # recovery can distinguish a fully written batch from a torn
            # one without inspecting later, unrelated key states.
            restore_blobs = []
            running_offset = self._current_offset
            for key, pre_value, _owner, _new in order['entries']:
                if pre_value is None:
                    blob = self._delete_blob(key)
                    restore_blobs.append((key, None, blob))
                    running_offset += len(blob)
                else:
                    key_size = len(key)
                    checksum = struct.pack(
                        '!I', crc32(key + pre_value) & 0xffffffff)
                    blob = (struct.pack('!ii', key_size, len(pre_value)) +
                            key + pre_value + checksum)
                    value_offset = running_offset + 8 + key_size
                    restore_blobs.append(
                        (key, (value_offset, len(pre_value)), blob))
                    running_offset += len(blob)
            data_end = running_offset
            # Durable withdrawal bookkeeping first; a crash before the
            # data records finish is completed on reopen.
            self._corrections.remember_withdrawal(order_id, position,
                                                  data_end)
            try:
                # Write every restore record before touching any in
                # memory state, so a write failure leaves the handle's
                # index consistent with the pre-call live state (the
                # durable withdrawal frame is finished on reopen).
                for _key, _loc, blob in restore_blobs:
                    _fault_point(self._data_filename)
                    _write_all(self._data_fd, blob)
            except Exception:
                os.ftruncate(self._data_fd, self._current_offset)
                raise
            # The whole batch is on disk; publish it under one sequence
            # number and update the index atomically with respect to
            # snapshot readers.
            self._seq += 1
            seq = self._seq
            for key, loc, blob in restore_blobs:
                self._current_offset += len(blob)
                if loc is None:
                    self._record_delete_version(key, seq)
                    del self._index[key]
                else:
                    self._record_set_version(key, loc[0], loc[1], seq)
                    self._index[key] = loc
                    # Restored content is a plain assignment and does not
                    # inherit the replaced version's expiry.
                    self._retention.forget_expiry(key)
            os.fsync(self._data_fd)
            self._delivery.append_revision(
                position,
                [(key, pre_value)
                 for key, pre_value, _owner, _new in order['entries']],
                REVISION_CORRECTION_WITHDRAW, order_id)
            self._delivery.fsync()
            return position

    def try_withdraw_correction(self, order_id):
        """Withdraw an order without raising on lost eligibility.

        Returns the withdrawal position on success.  If the order is
        blocked by later change sources, returns a tuple
        ``(False, blocking_keys)`` instead of raising
        :class:`semidbm.CorrectionConflict`, leaving the whole order
        untouched.  Unknown or already withdrawn orders behave exactly
        like :meth:`withdraw_correction` (an error, or the idempotent
        original position respectively).
        """
        try:
            return self.withdraw_correction(order_id)
        except CorrectionConflict as conflict:
            return False, list(conflict.blocking_keys)

    def correction_order(self, order_id):
        """Return a :class:`semidbm.corrections.CorrectionOrder` handle
        for an existing order, or ``None`` if the id is unknown."""
        self._check_open()
        order_id = self._normalise_order_id(order_id)
        if not self._corrections.has_order(order_id):
            return None
        return CorrectionOrder(self, order_id)

    def correction_is_withdrawn(self, order_id):
        """Whether ``order_id`` has been successfully withdrawn."""
        self._check_open()
        order_id = self._normalise_order_id(order_id)
        order = self._corrections.orders.get(order_id)
        if order is None:
            raise CorrectionError(
                'Unknown correction order %r.' % (order_id,))
        return order['withdrawn']

    def correction_blocking_keys(self, order_id):
        """Return the keys currently blocking withdrawal of ``order_id``.

        An empty tuple means the order can be withdrawn right now.
        :raises semidbm.CorrectionError: if the id is unknown or the
            order has already been withdrawn.
        """
        self._check_open()
        order_id = self._normalise_order_id(order_id)
        blocking = self._corrections.blocking_keys(order_id)
        if blocking is None:
            raise CorrectionError(
                'Correction order %r is unknown or already withdrawn.'
                % (order_id,))
        return list(blocking)

    # ------------------------------------------------------------------
    # Batch revisions and durable change delivery
    # ------------------------------------------------------------------

    def batch_revise(self, changes):
        """Atomically apply one batch revision.

        ``changes`` is a mapping or a sequence of ``(key, value)`` pairs;
        a value of :data:`semidbm.DELETE` (or ``None``) means delete the
        key.  The whole batch is one revision: all operations share one
        sequence number (so snapshot readers see all of it or none) and
        one change-log record.  Same-value overwrites still produce a new
        revision (and a new version, so expiry registrations are not
        inherited).

        :raises semidbm.BatchError: if the batch is empty, lists a key
            twice, or deletes a key that is not currently live.
        """
        from semidbm.exceptions import BatchError
        ops = normalize_operations(changes)
        with self._lock:
            self._check_open()
            self._check_writable('submit a batch revision')
            for key, value in ops:
                if value is None and key not in self._index:
                    raise BatchError(
                        'cannot delete missing key %r in batch revision'
                        % (key,))
            blobs = []
            for key, value in ops:
                if value is None:
                    blobs.append((key, None, self._delete_blob(key)))
                else:
                    key_size = len(key)
                    checksum = struct.pack(
                        '!I', crc32(key + value) & 0xffffffff)
                    blob = (struct.pack('!ii', key_size, len(value)) +
                            key + value + checksum)
                    value_offset = self._current_offset + 8 + key_size
                    blobs.append((key, (value_offset, len(value)), blob))
            try:
                for _key, _loc, blob in blobs:
                    _write_all(self._data_fd, blob)
            except Exception:
                os.ftruncate(self._data_fd, self._current_offset)
                raise
            # One shared sequence number for the whole batch.
            self._seq += 1
            seq = self._seq
            for key, loc, blob in blobs:
                self._current_offset += len(blob)
                if loc is None:
                    self._record_delete_version(key, seq)
                    del self._index[key]
                    self._retention.forget_expiry(key)
                else:
                    self._record_set_version(key, loc[0], loc[1], seq)
                    self._index[key] = loc
                    self._retention.forget_expiry(key)
                # An unlabelled batch revision is an ordinary change
                # source: it permanently releases any order owning the key.
                self._release_owner(key)
            position = self._next_revision_position()
            self._delivery.append_revision(
                position,
                [(key, None if value is None else value)
                 for key, value in ops])
            return position

    def register_subscriber(self, name):
        """Register (or resume) a named change-log subscriber."""
        self._check_open()
        self._check_writable('register a subscriber')
        state = self._delivery.register(name)
        handle = self._subscriber_handles.get(name)
        if handle is None:
            handle = Subscriber(self, name)
            self._subscriber_handles[name] = handle
        return handle

    def _subscriber_claim(self, name, limit):
        self._check_open()
        return self._delivery.claim(name, limit)

    def _subscriber_ack(self, name, position):
        self._check_open()
        self._check_writable('acknowledge revisions')
        return self._delivery.acknowledge(name, int(position))

    def get_change(self, position):
        """Return the :class:`semidbm.delivery.Change` at ``position``."""
        self._check_open()
        return self._delivery.get_change(int(position))

    def compact_delivery(self):
        """Reclaim acknowledged change history and checkpoint subscribers."""
        with self._lock:
            self._check_open()
            self._check_writable('compact the delivery logs')
            return self._compact_delivery_logs()

    # ------------------------------------------------------------------
    # Compaction
    # ------------------------------------------------------------------

    def compact(self):
        """Compact the db to reduce space.

        This method will compact the data file and the index file.
        This is needed because of the append only nature of the index
        and data files.  This method will read the index and data file
        and write out smaller but equivalent versions of these files.

        As a general rule of thumb, the more non read updates you do,
        the more space you'll save when you compact.

        Compaction is safe to run while reviews or read transactions are
        open: record versions that an open snapshot reader can still
        observe are carried over to the new file, everything else is
        reclaimed.  Values preserved by investigation holds are carried
        over as well (with their offsets remapped in the retention log),
        so holds stay readable after compaction and reopen.  Compaction
        does not affect any review's release eligibility.
        """
        with self._lock:
            self._check_open()
            compact_filename = self._data_filename + _COMPACT_SUFFIX
            if os.path.exists(compact_filename):
                os.remove(compact_filename)
            new_index, new_versions, new_offset, offset_remap = \
                self._write_compacted(compact_filename)
            # Atomically replace the data file.  The old fd is closed
            # first so the space of the old file is really reclaimed and
            # no deleted-but-open file lingers.
            os.close(self._data_fd)
            self._renamer(compact_filename, self._data_filename)
            self._data_fd = os.open(self._data_filename,
                                    compat.DATA_OPEN_FLAGS)
            self._index = new_index
            self._versions = new_versions
            self._current_offset = new_offset
            self._fsync_dir()
            # Rewrite the retention log against the compacted data file:
            # drop spent expiry/watermark history and remap every held
            # value's offset.  Done while no other process can interleave.
            if self._writable and self._retention is not None:
                self._retention.compact(self._renamer, offset_remap)
                self._fsync_dir()
            # Rewrite the correction order log: active orders keep their
            # inline pre-states (which the data compaction above also
            # carried for open snapshot readers), withdrawn orders shrink
            # to their withdrawal markers.
            if self._writable and self._corrections is not None:
                self._corrections.compact(self._renamer)
                self._fsync_dir()
            # Reclaim change-history space that every registered
            # downstream has acknowledged, and checkpoint the subscriber
            # registry.  Unacknowledged revisions are preserved and the
            # saved acknowledgement cursors are carried over unchanged.
            self._compact_delivery_logs()

    def _compact_delivery_logs(self):
        """Garbage collect the delivery logs according to subscriber
        acknowledgement watermarks.

        Called with the lock held by :meth:`compact`.  Each log rewrite is
        a temp-file + fsync + atomic rename with the old fd closed before
        the rename, so an interrupted rewrite leaves the previous log
        intact (the stale ``.compact`` file is removed on open) and no
        deleted-but-open log inode lingers in disk accounting.
        """
        if self._delivery is None or not self._writable:
            return
        try:
            self._delivery.compact()
        finally:
            self._fsync_dir()

    def _write_compacted(self, compact_filename):
        # Streams the live records, the historical versions pinned by open
        # snapshot readers (reviews and read transactions) and the values
        # preserved by investigation holds to a new data file.  Returns
        # the new index, the remapped version table, the new end offset
        # and a (key, old offset) -> new offset remap for retention
        # records.
        #
        # Records are grouped per key and written in two stages: every
        # non-current (historical or held) version of a key first, then
        # its business-current record last -- a value record for live
        # keys, a tombstone for dead ones.  That ordering makes a plain
        # replay of the new file end on exactly the business state, while
        # holds and snapshot readers keep addressing the older versions.
        crc32_ = crc32
        pack = struct.pack
        fd = os.open(compact_filename,
                     os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o666)
        offset = _HEADER_SIZE
        new_index = {}
        new_versions = {}
        # (key, old value offset) -> new value offset; used to remap
        # holds.  The key is part of the identity because value offsets
        # are reused across the history of different keys and even across
        # versions of one key when no snapshot reader observed the gap
        # between them.
        offset_remap = {}
        # key -> sorted unique (old_offset, old_size) versions that must
        # be carried but are not the business-current record.
        extra_locations = {}

        def remember_extra(key, old_offset, old_size):
            extra_locations.setdefault(key, set()).add(
                (old_offset, old_size))

        # Gather every location that needs carrying besides the live
        # index entries: versions pinned by open snapshot readers ...
        for key, vs in self._versions.items():
            for _seq, version_offset, version_size in vs:
                if version_offset is not None:
                    remember_extra(key, version_offset, version_size)
        # ... and versions preserved by open investigation holds.
        for state in self._retention.holds.values():
            if not state['closed']:
                remember_extra(state['key'], state['offset'],
                               state['size'])

        all_keys = set(self._index)
        all_keys.update(extra_locations)
        try:
            _write_all(fd, FILE_IDENTIFIER +
                       pack('!HH', *FILE_FORMAT_VERSION))

            def append_record(key, value):
                nonlocal offset
                key_size = len(key)
                blob = (pack('!ii', key_size, len(value)) + key + value +
                        pack('!I', crc32_(key + value) & 0xffffffff))
                _write_all(fd, blob)
                result = (offset + 8 + key_size, len(value))
                offset += len(blob)
                return result

            def append_delete_record(key):
                nonlocal offset
                blob = (pack('!ii', len(key), _DELETED) + key +
                        pack('!I', crc32_(key) & 0xffffffff))
                _write_all(fd, blob)
                offset += len(blob)

            def carry_value(key, old_offset, old_size):
                # Copy one value version into the new file, unless the
                # same (key, old offset) location was already carried
                # (multiple readers/holds can pin the same version).
                identity = (key, old_offset)
                if identity in offset_remap:
                    return offset_remap[identity], old_size
                value = self._read_value_at(key, old_offset, old_size)
                new_offset, new_size = append_record(key, value)
                offset_remap[identity] = new_offset
                return new_offset, new_size

            for key in sorted(all_keys):
                live = self._index.get(key)
                live_offset = live[0] if live is not None else None
                # Stage 1: every non-current version of this key.
                extra_entries = sorted(
                    loc for loc in extra_locations.get(key, ())
                    if loc[0] != live_offset)
                for old_offset, old_size in extra_entries:
                    carry_value(key, old_offset, old_size)
                if live is not None:
                    # Stage 2a: the business-current value record is the
                    # last record of this key, so replay ends on it.
                    old_offset, old_size = live
                    value = self._read_value_at(key, old_offset, old_size)
                    new_index[key] = append_record(key, value)
                    offset_remap[(key, old_offset)] = new_index[key][0]
                else:
                    # Stage 2b: dead key -- end on a tombstone so replay
                    # never resurrects it.
                    append_delete_record(key)

            # Rebuild the in-memory version table for still-open snapshot
            # readers, remapping their offsets onto the new file.
            for key, vs in self._versions.items():
                entries = []
                for version_seq, version_offset, version_size in vs:
                    if version_offset is None:
                        entries.append((version_seq, None, None))
                    else:
                        entries.append(
                            (version_seq,
                             offset_remap[(key, version_offset)],
                             version_size))
                new_versions[key] = entries
            os.fsync(fd)
        except Exception:
            os.close(fd)
            try:
                os.remove(compact_filename)
            except OSError:
                pass
            raise
        os.close(fd)
        return new_index, new_versions, offset, offset_remap

    def _fsync_dir(self):
        # Best effort fsync of the db directory so the rename performed
        # by compact() is durable.
        if not hasattr(os, 'O_DIRECTORY'):
            return
        try:
            dir_fd = os.open(self._dbdir, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        except OSError:
            pass


class _SemiDBMReadOnly(_SemiDBM):
    _writable = False

    def __delitem__(self, key):
        self._method_not_allowed('delitem')

    def __setitem__(self, key, value):
        self._method_not_allowed('setitem')

    def sync(self):
        self._method_not_allowed('sync')

    def compact(self):
        self._method_not_allowed('compact')

    def _method_not_allowed(self, method_name):
        raise DBMError("Can't %s: db opened in read only mode." % method_name)

    def close(self, compact=False):
        if self._closed:
            return
        os.close(self._data_fd)
        if self._release_fd is not None:
            os.close(self._release_fd)
            self._release_fd = None
        if self._retention is not None:
            self._retention.close()
        if self._corrections is not None:
            self._corrections.close()
        if self._delivery is not None:
            self._delivery.close()
        self._closed = True
        self._invalidate_reviews()


class _SemiDBMReadWrite(_SemiDBM):
    def _load_db(self):
        if not os.path.isfile(self._data_filename):
            raise DBMError("Not a file: %s" % self._data_filename)

        super(_SemiDBMReadWrite, self)._load_db()


class _SemiDBMNew(_SemiDBM):
    def _load_db(self):
        self._create_db_dir()
        self._remove_files_in_dbdir()
        super(_SemiDBMNew, self)._load_db()

    def _remove_files_in_dbdir(self):
        # We want to create a new DB so we need to remove
        # any of the existing files in the dbdir.
        for filename in (self._data_filename, self._release_filename,
                         self._data_filename + _COMPACT_SUFFIX,
                         os.path.join(self._dbdir, 'changes'),
                         os.path.join(self._dbdir, 'subscribers'),
                         os.path.join(self._dbdir, 'changes' + _COMPACT_SUFFIX),
                         os.path.join(self._dbdir,
                                      'subscribers' + _COMPACT_SUFFIX),
                         os.path.join(self._dbdir, CORRECTIONS_FILE_NAME),
                         os.path.join(self._dbdir,
                                      CORRECTIONS_FILE_NAME +
                                      CORRECTIONS_COMPACT_SUFFIX),
                         os.path.join(self._dbdir, RETENTION_FILE_NAME),
                         os.path.join(self._dbdir,
                                      RETENTION_FILE_NAME +
                                      RETENTION_COMPACT_SUFFIX)):
            if os.path.exists(filename):
                os.remove(filename)


# These renamer classes are needed because windows
# doesn't support atomic renames, and I won't want
# non-window clients to suffer for this.  If you're on
# windows, you don't get atomic renames.
class _Renamer(object):
    """An object that can rename files."""
    def __call__(self, from_file, to_file):
        os.rename(from_file, to_file)


# Note that this also works on posix platforms as well.
class _WindowsRenamer(object):
    def __call__(self, from_file, to_file):
        # os.rename() does not work if the dst file exists
        # on windows so we have to use our own version that
        # supports atomic renames.
        import semidbm.win32
        semidbm.win32.rename(from_file, to_file)


def _create_default_params(**starting_kwargs):
    kwargs = starting_kwargs.copy()
    # Internal method that creates the parameters based
    # on the choices like platform/available features.
    if sys.platform.startswith('win'):
        renamer = _WindowsRenamer()
    else:
        renamer = _Renamer()
    try:
        from semidbm.loaders.mmapload import MMapLoader
        data_loader = MMapLoader()
    except ImportError:
        # If mmap is not available then fall back to the
        # simple non mmap based file loader.
        from semidbm.loaders.simpleload import SimpleFileLoader
        data_loader = SimpleFileLoader()
    kwargs.update({'renamer': renamer, 'data_loader': data_loader})
    return kwargs


# The "dbm" interface is:
#
#     open(filename, flag='r', mode=0o666)
#
# All the other args after this should have default values
# so that this function remains compatible with the dbm interface.
def open(filename, flag='r', mode=0o666, verify_checksums=False):
    """Open a semidbm database.

    :param filename: The name of the db.  Note that for semidbm,
        this is actually a directory name.  The argument is named
        `filename` to be compatible with the dbm interface.

    :param flag: Specifies how the db should be opened.
        `flag` can be any of these values:

        +---------+-------------------------------------------+
        | Value   | Meaning                                   |
        +=========+===========================================+
        | ``'r'`` | Open existing database for reading only   |
        |         | (default)                                 |
        +---------+-------------------------------------------+
        | ``'w'`` | Open existing database for reading and    |
        |         | writing                                   |
        +---------+-------------------------------------------+
        | ``'c'`` | Open database for reading and writing,    |
        |         | creating it if it doesn't exist           |
        +---------+-------------------------------------------+
        | ``'n'`` | Always create a new, empty database, open |
        |         | for reading and writing                   |
        +---------+-------------------------------------------+

    :param mode: Not currently used (provided to be compatible with
        the dbm interface).

    :param verify_checksums: Verify the checksums for each value
        are correct on every __getitem__ call (defaults to False).

    """
    kwargs = _create_default_params(verify_checksums=verify_checksums)
    if flag == 'r':
        return _SemiDBMReadOnly(filename, **kwargs)
    elif flag == 'c':
        return _SemiDBM(filename, **kwargs)
    elif flag == 'w':
        return _SemiDBMReadWrite(filename, **kwargs)
    elif flag == 'n':
        return _SemiDBMNew(filename, **kwargs)
    else:
        raise ValueError("flag argument must be 'r', 'c', 'w', or 'n'")
