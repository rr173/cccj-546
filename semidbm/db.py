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

"""
import os
import sys
import threading
import uuid
from binascii import crc32
import struct

from semidbm.exceptions import (
    DBMLoadError, DBMChecksumError, DBMError, ReviewError, ReviewConflict,
    DeliveryError, SubscriberError, AckError)
from semidbm.loaders import _DELETED, FILE_FORMAT_VERSION, FILE_IDENTIFIER
from semidbm.review import (
    Review, ReleaseCredential, RELEASE_HEADER_SIZE, encode_release_record,
    parse_release_records, release_file_header, _to_bytes)
from semidbm.delivery import (
    DeliveryStore, Subscriber, DeliveryFacade, Change, Operation, DELETE,
    normalize_operations)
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
        self._load_db()

    def _check_open(self):
        if self._closed:
            raise DBMError('Database is closed.')

    def _create_db_dir(self):
        if not os.path.exists(self._dbdir):
            os.makedirs(self._dbdir)

    def _load_db(self):
        self._create_db_dir()
        self._index, valid_size = self._load_index(self._data_filename)
        if self._writable:
            actual_size = os.path.getsize(self._data_filename)
            if valid_size < actual_size:
                # The last write did not complete (the process died in
                # the middle of it).  Drop the partial tail so that new
                # writes append to a clean, fully valid file.  The
                # partial operation never takes effect.
                os.truncate(self._data_filename, valid_size)
            # Remove a stale leftover from an interrupted compaction.
            stale = self._data_filename + _COMPACT_SUFFIX
            if os.path.exists(stale):
                os.remove(stale)
        self._data_fd = os.open(self._data_filename, compat.DATA_OPEN_FLAGS)
        self._current_offset = os.lseek(self._data_fd, 0, os.SEEK_END)
        self._load_release_log()
        # Load (and crash-recover) the revision delivery logs.  This also
        # removes stale .compact leftovers from an interrupted log
        # rewrite.
        self._delivery = DeliveryStore(
            self._dbdir, writable=self._writable, renamer=self._renamer)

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
            # Every successful single-key assignment is one delivery
            # revision (same-value overwrites included).  The record is
            # appended without an extra fsync: the legacy interface keeps
            # its sync()/close() durability promise, and sync() now also
            # fsyncs the delivery log.
            position = self._delivery.head + 1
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
            # Every successful delete is one delivery revision carrying a
            # deletion marker.
            position = self._delivery.head + 1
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
            if self._delivery is not None:
                self._delivery.close()
            self._closed = True
            self._invalidate_reviews()

    def _invalidate_reviews(self):
        # Open reviews do not survive the db being closed; only issued
        # credentials are kept (they live in the release log).
        for review in self._reviews.values():
            review._closed = True
        self._reviews.clear()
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
        if not self._reviews:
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
        if not self._reviews:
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

    def _mark_reviews(self, key):
        for review in self._reviews.values():
            if review.start <= key < review.end:
                review._conflicted = True

    def _prune_key_versions(self, key):
        # Drop historical versions of ``key`` that no open review can
        # observe.  A version i is observable by a review with sequence
        # number t iff seq_i <= t < seq_(i+1); the last (current)
        # version is always kept.
        vs = self._versions.get(key)
        if vs is None:
            return
        if not self._reviews:
            del self._versions[key]
            return
        if len(vs) == 1:
            return
        review_seqs = [review._seq for review in self._reviews.values()]
        kept = []
        for i in range(len(vs) - 1):
            seq_i = vs[i][0]
            seq_next = vs[i + 1][0]
            for t in review_seqs:
                if seq_i <= t < seq_next:
                    kept.append(vs[i])
                    break
        kept.append(vs[-1])
        if len(kept) == 1 and kept[0][1] is None:
            # Only a tombstone remains and no open review needs the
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
        if self._reviews:
            for key in list(self._versions):
                self._prune_key_versions(key)
        else:
            # No open reviews: no historical versions are needed.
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

        Compaction is safe to run while reviews are open: record
        versions that an open review can still observe are carried over
        to the new file, everything else is reclaimed.  Compaction does
        not affect any review's release eligibility.
        """
        with self._lock:
            self._check_open()
            compact_filename = self._data_filename + _COMPACT_SUFFIX
            if os.path.exists(compact_filename):
                os.remove(compact_filename)
            new_index, new_versions, new_offset = self._write_compacted(
                compact_filename)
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
        # Streams the live records (plus the historical versions pinned
        # by open reviews) to a new data file.  Returns the new index,
        # the remapped version table and the new end offset.
        crc32_ = crc32
        pack = struct.pack
        fd = os.open(compact_filename,
                     os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o666)
        offset = _HEADER_SIZE
        new_index = {}
        new_versions = {}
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

            # Live keys and their pinned historical versions.
            for key in self._index:
                vs = self._versions.get(key)
                if vs is None:
                    value = self._read_value_at(key, *self._index[key])
                    new_index[key] = append_record(key, value)
                    continue
                entries = []
                for version_seq, version_offset, version_size in vs[:-1]:
                    if version_offset is None:
                        entries.append((version_seq, None, None))
                    else:
                        value = self._read_value_at(key, version_offset,
                                                    version_size)
                        entries.append(
                            (version_seq,) + append_record(key, value))
                # The current version is written last so that replaying
                # the new file yields the current state.
                value = self._read_value_at(key, *self._index[key])
                new_index[key] = append_record(key, value)
                entries.append((vs[-1][0],) + new_index[key])
                new_versions[key] = entries
            # Deleted keys that still have pinned historical versions.
            for key, vs in self._versions.items():
                if key in self._index:
                    continue
                entries = []
                wrote_data = False
                for version_seq, version_offset, version_size in vs[:-1]:
                    if version_offset is None:
                        entries.append((version_seq, None, None))
                    else:
                        value = self._read_value_at(key, version_offset,
                                                    version_size)
                        entries.append(
                            (version_seq,) + append_record(key, value))
                        wrote_data = True
                if wrote_data:
                    # Make sure replaying the new file does not
                    # resurrect the deleted key.
                    append_delete_record(key)
                # The last entry is the tombstone describing the
                # current (deleted) state.
                entries.append(vs[-1])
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
        return new_index, new_versions, offset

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
                                      'subscribers' + _COMPACT_SUFFIX)):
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
