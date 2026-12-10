"""Range reviews (snapshot reads) and release credentials.

This module implements the user facing objects for semidbm's range
review feature:

* :class:`Review` -- an opened review over a key range ``[start, end)``.
  While the review is open it yields a consistent view of the range as
  it was when the review was opened, no matter what writes, deletes or
  compactions happen afterwards.
* :class:`ReleaseCredential` -- the durable proof, returned by
  :meth:`Review.release`, that a review finished with no conflicting
  writes.  Credentials are persisted in the database directory and can
  be looked up by review id after reopening the database.

The on disk format of the release log (``<dbdir>/release``) is::

    4 bytes   magic: b"SEMR"
    2 bytes   major version (!H)
    2 bytes   minor version (!H)

followed by any number of records::

    4 bytes   payload length N (!I, not including the checksum)
    N bytes   payload
    4 bytes   crc32(payload) (!I)

where a payload is::

    1 byte    record version (!B), currently 1
    2 bytes   review id length (!H)
    ...       review id (utf-8)
    4 bytes   start key length (!I)
    ...       start key
    4 bytes   end key length (!I)
    ...       end key
    4 bytes   report id length (!I)
    ...       report id

A partial or corrupt trailing record (for example from a crash in the
middle of a release) is ignored on load and truncated away the next
time the database is opened for writing.
"""

import struct
from binascii import crc32

from semidbm.compat import str_type
from semidbm.exceptions import ReviewError, ReviewConflict


RELEASE_FILE_NAME = 'release'
RELEASE_FILE_IDENTIFIER = b'\x53\x45\x4d\x52'  # b"SEMR"
RELEASE_FILE_VERSION = (1, 0)
_RELEASE_RECORD_VERSION = 1
# Records are length prefixed; refuse absurd lengths when loading so a
# torn write can not send us into a multi gigabyte allocation.
_MAX_RECORD_SIZE = 64 * 1024 * 1024

_HEADER_STRUCT = struct.Struct('!HH')
_RECORD_LEN_STRUCT = struct.Struct('!I')
_CHECKSUM_STRUCT = struct.Struct('!I')
_PAYLOAD_FIXED_STRUCT = struct.Struct('!BH')
_UINT_STRUCT = struct.Struct('!I')

RELEASE_HEADER_SIZE = 8


def _to_bytes(value, name):
    if isinstance(value, bytes):
        return value
    if isinstance(value, bytearray):
        return bytes(value)
    if isinstance(value, str_type):
        return value.encode('utf-8')
    if isinstance(value, int):
        return str(value).encode('utf-8')
    raise TypeError('%s must be bytes, str or int, not %s' % (
        name, type(value).__name__))


class ReleaseCredential(object):
    """Proof that a review was released without conflicts.

    A credential is returned by :meth:`Review.release` and persisted in
    the database directory.  It can be retrieved later (including after
    closing and reopening the database) with
    :meth:`semidbm.db._SemiDBM.get_credential`.
    """

    __slots__ = ('review_id', 'start', 'end', 'report_id')

    def __init__(self, review_id, start, end, report_id):
        self.review_id = review_id
        self.start = start
        self.end = end
        self.report_id = report_id

    def as_tuple(self):
        return (self.review_id, self.start, self.end, self.report_id)

    def __eq__(self, other):
        if not isinstance(other, ReleaseCredential):
            return NotImplemented
        return self.as_tuple() == other.as_tuple()

    def __ne__(self, other):
        result = self.__eq__(other)
        if result is NotImplemented:
            return result
        return not result

    def __hash__(self):
        return hash(self.as_tuple())

    def __repr__(self):
        return ('ReleaseCredential(review_id=%r, start=%r, end=%r, '
                'report_id=%r)' % (self.review_id, self.start, self.end,
                                   self.report_id))


def encode_release_record(credential):
    """Serialize a credential to an on disk release log record."""
    review_id = credential.review_id
    if isinstance(review_id, str_type):
        review_id = review_id.encode('utf-8')
    payload = [_PAYLOAD_FIXED_STRUCT.pack(_RELEASE_RECORD_VERSION,
                                          len(review_id)), review_id]
    for part in (credential.start, credential.end, credential.report_id):
        payload.append(_UINT_STRUCT.pack(len(part)))
        payload.append(part)
    payload = b''.join(payload)
    return (_RECORD_LEN_STRUCT.pack(len(payload)) + payload +
            _CHECKSUM_STRUCT.pack(crc32(payload) & 0xffffffff))


def release_file_header():
    return (RELEASE_FILE_IDENTIFIER +
            _HEADER_STRUCT.pack(*RELEASE_FILE_VERSION))


def parse_release_records(fileobj):
    """Yield ``ReleaseCredential`` objects from a release log fileobj.

    Stops at the first incomplete or corrupt record; such a tail is the
    result of a crash partway through a release and is simply ignored.
    """
    header = fileobj.read(RELEASE_HEADER_SIZE)
    if len(header) < RELEASE_HEADER_SIZE:
        return
    if header[:4] != RELEASE_FILE_IDENTIFIER:
        from semidbm.exceptions import DBMLoadError
        raise DBMLoadError('File is not a semidbm release log file.')
    major, _minor = _HEADER_STRUCT.unpack(header[4:])
    if major != RELEASE_FILE_VERSION[0]:
        from semidbm.exceptions import DBMLoadError
        raise DBMLoadError(
            'Incompatible release log version (got: v%s, can handle: v%s)'
            % (major, RELEASE_FILE_VERSION[0]))
    while True:
        length_bytes = fileobj.read(4)
        if len(length_bytes) < 4:
            return
        (length,) = _RECORD_LEN_STRUCT.unpack(length_bytes)
        if length < 1 or length > _MAX_RECORD_SIZE:
            return
        blob = fileobj.read(length + 4)
        if len(blob) < length + 4:
            return
        payload, checksum = blob[:length], blob[length:]
        (expected,) = _CHECKSUM_STRUCT.unpack(checksum)
        if crc32(payload) & 0xffffffff != expected:
            return
        credential = _parse_payload(payload)
        if credential is None:
            return
        yield credential


def _parse_payload(payload):
    try:
        version, review_id_len = _PAYLOAD_FIXED_STRUCT.unpack(
            payload[:_PAYLOAD_FIXED_STRUCT.size])
        if version != _RELEASE_RECORD_VERSION:
            return None
        pos = _PAYLOAD_FIXED_STRUCT.size
        review_id = payload[pos:pos + review_id_len]
        if len(review_id) != review_id_len:
            return None
        pos += review_id_len
        parts = []
        for _ in range(3):
            (part_len,) = _UINT_STRUCT.unpack(payload[pos:pos + 4])
            pos += 4
            part = payload[pos:pos + part_len]
            if len(part) != part_len:
                return None
            pos += part_len
            parts.append(part)
        if pos != len(payload):
            return None
        return ReleaseCredential(review_id.decode('utf-8'),
                                 parts[0], parts[1], parts[2])
    except (struct.error, UnicodeDecodeError):
        return None


class Review(object):
    """An opened range review over ``[start, end)``.

    A review pins a consistent snapshot of its key range as of the
    moment it was opened.  Items are read one by one in key order via
    :meth:`items` (or :meth:`keys`/:meth:`values`); records that are
    only read after the review was opened still show their open-time
    contents.  When the caller is done, :meth:`release` either issues a
    durable :class:`ReleaseCredential` or raises
    :class:`semidbm.ReviewConflict` if any record in the range was
    added, overwritten or deleted after the review was opened.
    :meth:`abort` discards the review.

    Reviews are not meant to be constructed directly; use
    ``db.open_review(start, end)``.
    """

    def __init__(self, db, review_id, start, end, seq):
        self._db = db
        self.id = review_id
        self.start = start
        self.end = end
        self._seq = seq
        self._conflicted = False
        self._closed = False

    @property
    def closed(self):
        """Whether the review has been released, aborted or invalidated."""
        return self._closed

    @property
    def conflicted(self):
        """Whether an in-range write was observed since the review opened."""
        return self._conflicted

    def _check_open(self):
        if self._closed:
            raise ReviewError('Review %r is closed.' % self.id)

    def __contains__(self, key):
        self._check_open()
        key = _to_bytes(key, 'key')
        if not self.start <= key < self.end:
            return False
        return self._db._review_contains(self, key)

    def __getitem__(self, key):
        self._check_open()
        key = _to_bytes(key, 'key')
        if not self.start <= key < self.end:
            raise ValueError('Key %r is outside the review range.' % (key,))
        return self._db._review_get(self, key)

    def get(self, key, default=None):
        """Return the snapshot value for ``key`` or ``default``."""
        self._check_open()
        key = _to_bytes(key, 'key')
        if not self.start <= key < self.end:
            raise ValueError('Key %r is outside the review range.' % (key,))
        try:
            return self._db._review_get(self, key)
        except KeyError:
            return default

    def keys(self):
        """Iterate over the snapshot keys in range, in byte order."""
        self._check_open()
        return self._db._review_keys(self)

    def items(self):
        """Iterate over snapshot ``(key, value)`` pairs in byte order."""
        self._check_open()
        return self._db._review_items(self)

    def values(self):
        """Iterate over snapshot values in key order."""
        self._check_open()
        return self._db._review_values(self)

    def __iter__(self):
        return self.keys()

    def __len__(self):
        self._check_open()
        return self._db._review_len(self)

    def release(self, report_id):
        """Finish the review and request a release credential.

        :param report_id: Caller supplied report number (bytes or str)
            carried into the credential.
        :return: A :class:`ReleaseCredential` naming this review, its
            range and the report id.  The credential is durable: it is
            synced to disk before this method returns and can be looked
            up by review id after reopening the database.
        :raises semidbm.ReviewConflict: if any key in the range was
            added, overwritten or deleted after the review was opened.
            No credential is recorded in that case; the review stays
            open (and conflicted) until :meth:`abort` is called.
        :raises semidbm.ReviewError: if the review is already closed.
        """
        self._check_open()
        return self._db._review_release(self, _to_bytes(report_id,
                                                        'report_id'))

    def try_release(self, report_id):
        """Like :meth:`release` but return ``None`` instead of raising
        :class:`semidbm.ReviewConflict`."""
        self._check_open()
        try:
            return self._db._review_release(
                self, _to_bytes(report_id, 'report_id'))
        except ReviewConflict:
            return None

    def abort(self):
        """Abandon the review, releasing any resources it pins."""
        if not self._closed:
            self._db._review_abort(self)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.abort()

    def __repr__(self):
        state = 'closed' if self._closed else 'open'
        return ('Review(id=%r, start=%r, end=%r, %s)'
                % (self.id, self.start, self.end, state))
