"""Batch revisions and durable change delivery.

This module implements semidbm's revision delivery feature:

* A *revision* (also called a change entry) is one atomic batch of
  byte-keyed operations.  Every successful write -- a new batch, a
  legacy ``db[key] = value`` assignment or a successful ``del db[key]``
  -- is recorded as exactly one revision in the append-only change log
  (``<dbdir>/changes``).  Even overwriting a key with the same value
  produces a new revision.
* Every revision has a position: a dense-enough, strictly ordered
  integer that is stable across database closes and reopens.  Positions
  are 1-based; position ``0`` means "nothing committed yet".  Log
  compaction (driven by subscriber acknowledgement watermarks) may
  remove old prefixes but never renumbers the surviving records.
* Each revision carries all of its affected keys together with the
  written byte values or explicit deletion markers.  The log is therefore
  self contained: a slow downstream can still recover the original
  values of changes whose keys have since been overwritten, deleted or
  reclaimed by data compaction.
* Downstream programs register by name (:class:`Subscriber`).  A newly
  registered subscriber starts *after* the revisions that already exist;
  reopening the database and registering the same name resumes the
  persisted acknowledgement progress.  ``claim(limit)`` returns up to
  ``limit`` revisions in submission order without advancing the
  acknowledgement cursor, so the same revisions can be claimed again
  until they are acknowledged.  ``ack(position)`` durably confirms every
  revision up to and including ``position``; acknowledgements never move
  the cursor backwards and acknowledging a position that does not exist
  yet is rejected.

On disk the change log uses the same length-prefixed, checksummed record
framing as the release log::

    4 bytes   magic: b"SEMC"
    2 bytes   major version (!H)
    2 bytes   minor version (!H)

Format minor version 1 additionally writes an 8 byte baseline (!Q)
immediately after the header: one below the smallest revision position
the log can still contain after a compaction (0 while nothing has been
reclaimed).  It lets a reopened database distinguish "position never
existed" from "position was reclaimed after every subscriber confirmed
it".  Files written by older versions (minor 0, no baseline word) load
unchanged with a baseline of zero.

followed by records::

    4 bytes   payload length N (!I)
    N bytes   payload
    4 bytes   crc32(payload) (!I)

A change payload is::

    1 byte    payload version (!B): 1 or 2
    8 bytes   revision position (!Q)
    4 bytes   operation count (!I)
    repeated per operation:
        4 bytes   key length (!I)
        ...       key bytes
        1 byte    operation kind (!B): 1 = assign value, 2 = delete
        if assign:
            4 bytes value length (!I)
            ...     value bytes

Payload version 2 additionally carries revision metadata after the
operations::

    1 byte    revision kind (!B): 1 = plain revision,
              2 = correction order submission, 3 = correction withdrawal
    4 bytes   order id length (!I), order id bytes
              (length 0 for plain revisions)

The subscriber registry/acknowledgement log (``<dbdir>/subscribers``)
uses magic ``SEMS`` and the same framing.  Its payload is::

    1 byte    payload version (!B), currently 1
    1 byte    record kind (!B): 1 = register, 2 = acknowledge, 3 = snapshot
    2 bytes   subscriber name length (!H)
    ...       subscriber name (utf-8)
    8 bytes   position (!Q)

A partial or corrupt trailing record (crash in the middle of an append or
a log rewrite) is ignored on load and truncated away when the database is
opened for writing.
"""

import os
import struct
from binascii import crc32
from collections import namedtuple

from semidbm.compat import str_type
from semidbm.exceptions import (
    DeliveryError, BatchError, SubscriberError, AckError)


CHANGES_FILE_NAME = 'changes'
SUBSCRIBERS_FILE_NAME = 'subscribers'
COMPACT_SUFFIX = '.compact'

CHANGES_FILE_IDENTIFIER = b'\x53\x45\x4d\x43'   # b"SEMC"
SUBSCRIBERS_FILE_IDENTIFIER = b'\x53\x45\x4d\x53'  # b"SEMS"
DELIVERY_FILE_VERSION = (1, 1)
_PAYLOAD_VERSION = 1

# Operation kinds in change payloads.
OP_SET = 1
OP_DELETE = 2

# Revision kinds (what produced a change-log revision).  Plain legacy
# writes and unlabelled batch revisions are REVISION_PLAIN; correction
# order submissions and withdrawals carry their order id.
REVISION_PLAIN = 1
REVISION_CORRECTION_SUBMIT = 2
REVISION_CORRECTION_WITHDRAW = 3

# Subscriber log record kinds.
SUB_REGISTER = 1
SUB_ACK = 2
SUB_SNAPSHOT = 3

# Sentinel watermark meaning "reclaim every revision" (no subscribers
# exist, so nothing downstream can need the change history).
DROP_ALL_REVISIONS = object()

_HEADER_STRUCT = struct.Struct('!HH')
_U8_STRUCT = struct.Struct('!B')
_U16_STRUCT = struct.Struct('!H')
_U32_STRUCT = struct.Struct('!I')
_U64_STRUCT = struct.Struct('!Q')
_RECORD_LEN_STRUCT = _U32_STRUCT
_CHECKSUM_STRUCT = _U32_STRUCT

FILE_HEADER_SIZE = 8

# Refuse absurd frame lengths when scanning so a torn header can not send
# us into a multi-gigabyte allocation.  Values themselves are unrestricted
# in size on the data file; this only bounds the log framing arithmetic.
_MAX_FRAME_PAYLOAD = 512 * 1024 * 1024


class _DeleteMarker(object):
    """Singleton marker used in batch inputs and fetched operations.

    ``semidbm.DELETE`` (also available as :data:`DELETE_MARKER`) means
    "delete this key" wherever a byte value would otherwise be supplied.
    ``None`` is accepted as an alias for the marker on input.
    """

    __slots__ = ()

    def __repr__(self):
        return 'semidbm.DELETE'

    def __bool__(self):
        return True

    __nonzero__ = __bool__


DELETE = _DeleteMarker()
DELETE_MARKER = DELETE


class Operation(namedtuple('Operation', ('key', 'value'))):
    """One affected key of a revision.

    ``key`` is the byte key.  ``value`` is the written byte value for an
    assignment, or :data:`DELETE` for a deletion marker.  Use
    :attr:`deleted` to distinguish the two.
    """

    __slots__ = ()

    @property
    def deleted(self):
        return self.value is DELETE

    def as_pair(self):
        return (self.key, self.value)

    def __repr__(self):
        if self.deleted:
            return 'Operation(key=%r, value=DELETE)' % (self.key,)
        return 'Operation(key=%r, value=%r)' % (self.key, self.value)


class Change(int):
    """One committed revision (a batch, a correction or a single legacy write).

    The object is an ``int`` equal to its stable :attr:`position`, so it
    can be passed directly to :meth:`Subscriber.ack` and compared with
    ordinary position integers.  The revision's operations are available
    through :attr:`operations` (and the ``ops``/``changes``/``entries``
    aliases), as :class:`Operation` objects or ``(key, value)`` pairs
    where deletions carry :data:`DELETE`.

    :attr:`kind` says what produced the revision
    (:data:`REVISION_PLAIN`, :data:`REVISION_CORRECTION_SUBMIT` or
    :data:`REVISION_CORRECTION_WITHDRAW`); :attr:`order_id` is the
    correction order id (bytes) for the two correction kinds, else
    ``None``.
    """

    # An ``int`` subtype cannot declare nonempty ``__slots__`` (CPython
    # raises "nonempty __slots__ not supported for subtype of 'int'"), so
    # the operations are carried in a regular instance attribute.
    def __new__(cls, position, operations, revision_kind=REVISION_PLAIN,
                order_id=None):
        obj = int.__new__(cls, int(position))
        obj._operations = tuple(operations)
        obj._kind = int(revision_kind)
        obj._order_id = order_id
        return obj

    @property
    def position(self):
        """Stable, ordered, reopen-stable position (1-based)."""
        return int(self)

    # Common alternative names for the position.
    seq = position
    sequence = position
    number = position

    @property
    def operations(self):
        """Tuple of :class:`Operation` in submission order."""
        return self._operations

    @property
    def kind(self):
        """What produced this revision (one of the ``REVISION_*`` consts)."""
        return self._kind

    @property
    def order_id(self):
        """Correction order id (bytes) for correction revisions, else None."""
        return self._order_id

    @property
    def is_correction(self):
        """Whether the revision belongs to a correction order."""
        return self._kind != REVISION_PLAIN

    @property
    def is_withdrawal(self):
        """Whether the revision is a correction order withdrawal."""
        return self._kind == REVISION_CORRECTION_WITHDRAW

    ops = operations
    changes = operations
    entries = operations
    revisions = operations

    def items(self):
        """Return ``[(key, value), ...]``; deletions use :data:`DELETE`."""
        return [(op.key, op.value) for op in self._operations]

    def keys(self):
        """Return the affected keys in submission order."""
        return [op.key for op in self._operations]

    def values(self):
        """Return the written values / :data:`DELETE` markers."""
        return [op.value for op in self._operations]

    def get(self, key, default=None):
        key = _to_bytes(key, 'key')
        for op in self._operations:
            if op.key == key:
                if op.deleted:
                    return DELETE
                return op.value
        return default

    def __getitem__(self, key):
        key = _to_bytes(key, 'key')
        for op in self._operations:
            if op.key == key:
                return op.value
        raise KeyError(key)

    def __contains__(self, key):
        key = _to_bytes(key, 'key')
        return any(op.key == key for op in self._operations)

    def is_delete(self, key):
        """Whether ``key`` carries a deletion marker in this revision."""
        key = _to_bytes(key, 'key')
        for op in self._operations:
            if op.key == key:
                return op.deleted
        return False

    def deleted_keys(self):
        return [op.key for op in self._operations if op.deleted]

    def set_keys(self):
        return [op.key for op in self._operations if not op.deleted]

    def as_tuple(self):
        return (int(self), tuple((op.key,
                                  None if op.deleted else op.value)
                                 for op in self._operations),
                self._kind, self._order_id)

    def __eq__(self, other):
        if isinstance(other, Change):
            return self.as_tuple() == other.as_tuple()
        return int.__eq__(self, other)

    def __ne__(self, other):
        result = self.__eq__(other)
        if result is NotImplemented:
            return result
        return not result

    def __hash__(self):
        return int.__hash__(self)

    def __repr__(self):
        return 'Change(position=%d, operations=%r)' % (
            int(self), list(self._operations))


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


def normalize_operations(changes):
    """Normalize a caller supplied revision into ``[(key, value_or_None)]``.

    Accepted shapes:

    * a mapping (dict-like) from byte/str keys to byte/str values,
      :data:`DELETE` or ``None`` (both mean delete);
    * a sequence of ``(key, value)`` pairs (or :class:`Operation`);
    * a single :class:`Operation` / pair.

    Keys and values are encoded to UTF-8 bytes.  The result preserves
    submission order.  Structural validation (non-empty batch, no
    duplicate keys, existing delete targets) is performed by the caller
    against the live index.
    """
    if isinstance(changes, Operation):
        raw_pairs = [(changes.key, changes.value)]
    elif isinstance(changes, Change):
        raw_pairs = [(op.key, op.value) for op in changes.operations]
    elif isinstance(changes, (bytes, bytearray, str_type)):
        raise TypeError(
            'revision must be a mapping or a sequence of (key, value) '
            'pairs, not a single %s' % type(changes).__name__)
    elif hasattr(changes, 'items') and callable(changes.items):
        raw_pairs = list(changes.items())
    else:
        try:
            raw_pairs = list(changes)
        except TypeError:
            raise TypeError(
                'revision must be a mapping or a sequence of (key, value) '
                'pairs, not %r' % (changes,))

    ops = []
    seen = set()
    for pair in raw_pairs:
        if isinstance(pair, Operation):
            key_raw, value_raw = pair.key, pair.value
        else:
            try:
                key_raw, value_raw = pair
            except (TypeError, ValueError):
                raise TypeError(
                    'each revision operation must be a (key, value) pair, '
                    'got %r' % (pair,))
        key = _to_bytes(key_raw, 'key')
        if key in seen:
            raise BatchError('duplicate key in batch revision: %r' % (key,))
        seen.add(key)
        if value_raw is DELETE or value_raw is None:
            value = None  # deletion marker
        elif isinstance(value_raw, _DeleteMarker):
            value = None
        else:
            value = _to_bytes(value_raw, 'value')
        ops.append((key, value))
    if not ops:
        raise BatchError('batch revision must contain at least one '
                         'key/value operation')
    return ops


# ----------------------------------------------------------------------
# Frame / payload codecs
# ----------------------------------------------------------------------

def _frame(payload):
    return (_RECORD_LEN_STRUCT.pack(len(payload)) + payload +
            _CHECKSUM_STRUCT.pack(crc32(payload) & 0xffffffff))


def changes_file_header(baseline=0):
    return (CHANGES_FILE_IDENTIFIER +
            _HEADER_STRUCT.pack(*DELIVERY_FILE_VERSION) +
            _U64_STRUCT.pack(int(baseline)))


def subscribers_file_header():
    return (SUBSCRIBERS_FILE_IDENTIFIER +
            _HEADER_STRUCT.pack(*DELIVERY_FILE_VERSION))


def encode_change_payload(position, ops, revision_kind=REVISION_PLAIN,
                          order_id=None):
    """Serialize one revision.  ``ops`` is ``[(key, value_or_None)]``."""
    out = [_U8_STRUCT.pack(2), _U64_STRUCT.pack(int(position)),
           _U32_STRUCT.pack(len(ops))]
    for key, value in ops:
        out.append(_U32_STRUCT.pack(len(key)))
        out.append(key)
        if value is None:
            out.append(_U8_STRUCT.pack(OP_DELETE))
        else:
            out.append(_U8_STRUCT.pack(OP_SET))
            out.append(_U32_STRUCT.pack(len(value)))
            out.append(value)
    order_bytes = b'' if order_id is None else _to_bytes(order_id,
                                                         'order_id')
    out.append(_U8_STRUCT.pack(int(revision_kind)))
    out.append(_U32_STRUCT.pack(len(order_bytes)))
    out.append(order_bytes)
    return b''.join(out)


def encode_change_record(position, ops, revision_kind=REVISION_PLAIN,
                         order_id=None):
    return _frame(encode_change_payload(position, ops, revision_kind,
                                        order_id))


def parse_change_payload(payload):
    """Return ``(position, ops, revision_kind, order_id)`` or None.

    Version 1 records (written by older library versions) decode as plain
    revisions with no order id.
    """
    try:
        pos = 0
        cursor = 0
        if len(payload) < _U8_STRUCT.size + _U64_STRUCT.size + _U32_STRUCT.size:
            return None
        version = payload[cursor]
        cursor += 1
        if version not in (1, 2):
            return None
        (position,) = _U64_STRUCT.unpack_from(payload, cursor)
        cursor += _U64_STRUCT.size
        (count,) = _U32_STRUCT.unpack_from(payload, cursor)
        cursor += _U32_STRUCT.size
        if count > _MAX_FRAME_PAYLOAD:
            return None
        ops = []
        for _ in range(count):
            (key_len,) = _U32_STRUCT.unpack_from(payload, cursor)
            cursor += _U32_STRUCT.size
            key = payload[cursor:cursor + key_len]
            if len(key) != key_len:
                return None
            cursor += key_len
            kind = payload[cursor]
            cursor += 1
            if kind == OP_DELETE:
                ops.append((key, None))
            elif kind == OP_SET:
                (val_len,) = _U32_STRUCT.unpack_from(payload, cursor)
                cursor += _U32_STRUCT.size
                value = payload[cursor:cursor + val_len]
                if len(value) != val_len:
                    return None
                cursor += val_len
                ops.append((key, value))
            else:
                return None
        if version == 1:
            if cursor != len(payload):
                return None
            return position, ops, REVISION_PLAIN, None
        if len(payload) - cursor < _U8_STRUCT.size + _U32_STRUCT.size:
            return None
        (revision_kind,) = _U8_STRUCT.unpack_from(payload, cursor)
        cursor += 1
        if revision_kind not in (REVISION_PLAIN, REVISION_CORRECTION_SUBMIT,
                                 REVISION_CORRECTION_WITHDRAW):
            return None
        (order_len,) = _U32_STRUCT.unpack_from(payload, cursor)
        cursor += _U32_STRUCT.size
        order_id = payload[cursor:cursor + order_len]
        if len(order_id) != order_len:
            return None
        cursor += order_len
        if cursor != len(payload):
            return None
        return position, ops, revision_kind, (order_id or None)
    except (struct.error, IndexError):
        return None


def encode_subscriber_record(kind, name, position):
    if isinstance(name, str_type):
        name = name.encode('utf-8')
    payload = b''.join([
        _U8_STRUCT.pack(_PAYLOAD_VERSION),
        _U8_STRUCT.pack(kind),
        _U16_STRUCT.pack(len(name)),
        name,
        _U64_STRUCT.pack(int(position)),
    ])
    return _frame(payload)


def parse_subscriber_payload(payload):
    """Return ``(kind, name_str, position)`` or None."""
    try:
        cursor = 0
        if len(payload) < _U8_STRUCT.size * 2 + _U16_STRUCT.size + _U64_STRUCT.size:
            return None
        version = payload[cursor]
        cursor += 1
        if version != _PAYLOAD_VERSION:
            return None
        kind = payload[cursor]
        cursor += 1
        (name_len,) = _U16_STRUCT.unpack_from(payload, cursor)
        cursor += _U16_STRUCT.size
        name_bytes = payload[cursor:cursor + name_len]
        if len(name_bytes) != name_len:
            return None
        cursor += name_len
        (position,) = _U64_STRUCT.unpack_from(payload, cursor)
        cursor += _U64_STRUCT.size
        if cursor != len(payload):
            return None
        return kind, name_bytes.decode('utf-8'), position
    except (struct.error, UnicodeDecodeError, IndexError):
        return None


def _write_all_fd(fd, data):
    view = memoryview(data)
    while len(view) > 0:
        written = os.write(fd, view)
        if written <= 0:
            raise DeliveryError('Unable to write to delivery log.')
        view = view[written:]


def _pread_all(fd, size, offset):
    chunks = []
    remaining = size
    while remaining > 0:
        chunk = os.pread(fd, remaining, offset)
        if not chunk:
            raise DeliveryError('Delivery log is shorter than expected.')
        chunks.append(chunk)
        offset += len(chunk)
        remaining -= len(chunk)
    return b''.join(chunks) if len(chunks) > 1 else chunks[0]


class _FrameLog(object):
    """Common append-only checksummed frame log with crash-tolerant load."""

    magic = b''
    header_factory = staticmethod(changes_file_header)

    # Subclasses with metadata in the file header (the change log's
    # baseline word) override this.
    header_length = FILE_HEADER_SIZE

    def __init__(self, path, writable):
        self.path = path
        self.writable = writable
        self.fd = None
        self.valid_size = FILE_HEADER_SIZE if os.path.exists(path) else 0
        # Logical records currently in the file:
        #   key -> (frame_offset, frame_length, decoded)
        self.records = {}
        self.order = []
        self._load()

    # -- loading -------------------------------------------------------

    def _header(self):
        return self.header_factory()

    def _load(self):
        if not os.path.exists(self.path):
            if self.writable:
                self._create_with_header()
                self.valid_size = FILE_HEADER_SIZE
                self.fd = os.open(self.path,
                                  os.O_RDWR | os.O_CREAT | os.O_APPEND,
                                  0o666)
            else:
                self.fd = None
                self.valid_size = 0
            return
        actual_size = os.path.getsize(self.path)
        if actual_size < FILE_HEADER_SIZE:
            if self.writable:
                os.truncate(self.path, 0)
                with open(self.path, 'wb') as f:
                    f.write(self._header())
                self.valid_size = FILE_HEADER_SIZE
            else:
                self.valid_size = actual_size
        else:
            self._scan(actual_size)
            if self.valid_size < actual_size and self.writable:
                # Torn/corrupt tail: drop it so new appends follow a clean
                # prefix.  The partial record never takes effect.
                os.truncate(self.path, self.valid_size)
        if self.writable:
            self.fd = os.open(self.path,
                              os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o666)
        else:
            self.fd = os.open(self.path, os.O_RDONLY)

    def _create_with_header(self):
        with open(self.path, 'wb') as f:
            f.write(self._header())

    def _scan(self, actual_size):
        self.valid_size = FILE_HEADER_SIZE
        with open(self.path, 'rb') as f:
            header = f.read(FILE_HEADER_SIZE)
            if len(header) < FILE_HEADER_SIZE or header[:4] != self.magic:
                from semidbm.exceptions import DBMLoadError
                raise DBMLoadError(
                    'File is not a semidbm %s log file.'
                    % os.path.basename(self.path))
            while True:
                frame_start = f.tell()
                len_bytes = f.read(_RECORD_LEN_STRUCT.size)
                if len(len_bytes) < _RECORD_LEN_STRUCT.size:
                    return
                (length,) = _RECORD_LEN_STRUCT.unpack(len_bytes)
                if length < 1 or length > _MAX_FRAME_PAYLOAD:
                    return
                frame_total = _RECORD_LEN_STRUCT.size + length + _CHECKSUM_STRUCT.size
                if frame_start + frame_total > actual_size:
                    # Only part of the record (or its checksum) is on disk.
                    return
                blob = f.read(length + _CHECKSUM_STRUCT.size)
                if len(blob) < length + _CHECKSUM_STRUCT.size:
                    return
                payload, checksum_bytes = blob[:length], blob[length:]
                (expected,) = _CHECKSUM_STRUCT.unpack(checksum_bytes)
                if crc32(payload) & 0xffffffff != expected:
                    return
                decoded = self._decode(payload)
                if decoded is None:
                    return
                self._remember(frame_start, frame_total, decoded)
                self.valid_size = frame_start + frame_total

    def _decode(self, payload):
        raise NotImplementedError

    def _remember(self, frame_start, frame_total, decoded):
        raise NotImplementedError

    # -- writing -------------------------------------------------------

    def append_frame(self, frame, decoded=None):
        """Append a complete frame and update the in-memory index.

        The caller is responsible for fsync when the record must survive
        a crash before the call returns (the batch/ack paths do so).
        """
        if self.fd is None:
            raise DeliveryError('Delivery log %r is not open for writing.'
                                % self.path)
        frame_start = self.valid_size
        try:
            _write_all_fd(self.fd, frame)
        except Exception:
            try:
                os.ftruncate(self.fd, self.valid_size)
            except OSError:
                pass
            raise
        self.valid_size += len(frame)
        if decoded is not None:
            self._remember(frame_start, len(frame), decoded)
        return frame_start

    def fsync(self):
        if self.fd is not None:
            os.fsync(self.fd)

    def close(self):
        if self.fd is not None:
            try:
                os.close(self.fd)
            except OSError:
                pass
            self.fd = None

    def read_frame(self, key):
        offset, length, _decoded = self.records[key]
        return _pread_all(self.fd, length, offset)

    def rotate_from_frames(self, temp_path, keys, header):
        """Rewrite the log at ``temp_path`` copying raw frames for ``keys``.

        Returns the list of ``(key, new_offset, frame_len, decoded)`` in
        the order written.  Caller must close/reopen this log's fd and
        atomically rename the temp file over ``self.path``.
        """
        fd = os.open(temp_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o666)
        new_index = []
        try:
            _write_all_fd(fd, header)
            offset = self.header_length
            for key in keys:
                old_offset, frame_len, decoded = self.records[key]
                frame = _pread_all(self.fd, frame_len, old_offset)
                _write_all_fd(fd, frame)
                new_index.append((key, offset, frame_len, decoded))
                offset += frame_len
            os.fsync(fd)
        except Exception:
            os.close(fd)
            try:
                os.remove(temp_path)
            except OSError:
                pass
            raise
        os.close(fd)
        return new_index

    def replace_file(self, renamer, temp_path, new_index):
        """Close the current fd, atomically rename temp into place and
        rebuild the in-memory index from ``new_index``."""
        self.close()
        renamer(temp_path, self.path)
        self.records = {}
        self.order = []
        for key, offset, frame_len, decoded in new_index:
            self._remember_at(key, offset, frame_len, decoded)
        self.valid_size = self.header_length + sum(
            item[2] for item in new_index)
        if self.writable:
            self.fd = os.open(self.path,
                              os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o666)
        else:
            self.fd = os.open(self.path, os.O_RDONLY)

    def _remember_at(self, key, offset, frame_len, decoded):
        self.records[key] = (offset, frame_len, decoded)
        if key not in self.order:
            self.order.append(key)


class ChangeLog(_FrameLog):
    """The ``changes`` revision log."""

    magic = CHANGES_FILE_IDENTIFIER
    # Minor v1 headers carry an 8 byte baseline position after the
    # standard 8 byte file header.
    baseline_size = 8

    @property
    def header_length(self):
        return FILE_HEADER_SIZE + self.baseline_size

    def __init__(self, dbdir, writable):
        self.dbdir = dbdir
        # One below the smallest position the on-disk log may hold.
        self.base_position = 0
        self._frame_origin = FILE_HEADER_SIZE + self.baseline_size
        super(ChangeLog, self).__init__(
            os.path.join(dbdir, CHANGES_FILE_NAME), writable)
        # position -> Change
        self.head = 0
        for position in self.records:
            if position > self.head:
                self.head = position
        self._rebuild_order()

    @staticmethod
    def header():
        return changes_file_header()

    def _header(self):
        return changes_file_header(self.base_position)

    def _load(self):
        if not os.path.exists(self.path):
            if self.writable:
                self._create_with_header()
                self.valid_size = self._header_length()
                self.fd = os.open(self.path,
                                  os.O_RDWR | os.O_CREAT | os.O_APPEND,
                                  0o666)
            else:
                self.fd = None
                self.valid_size = 0
            return
        actual_size = os.path.getsize(self.path)
        min_header = FILE_HEADER_SIZE
        if actual_size < min_header:
            if self.writable:
                os.truncate(self.path, 0)
                with open(self.path, 'wb') as f:
                    f.write(self._header())
                self.valid_size = self._header_length()
            else:
                self.valid_size = actual_size
            return
        # Read the baseline (minor v1 only) before scanning frames.
        with open(self.path, 'rb') as f:
            head = f.read(FILE_HEADER_SIZE)
            major, minor = _HEADER_STRUCT.unpack(head[4:])
            if minor >= 1 and actual_size >= FILE_HEADER_SIZE + \
                    self.baseline_size:
                (self.base_position,) = _U64_STRUCT.unpack(
                    f.read(self.baseline_size))
                self._frame_origin = self._header_length()
            else:
                # Older 1.0 file: frames begin right after the 8 byte
                # header and there is no baseline word.
                self.base_position = 0
                self._frame_origin = FILE_HEADER_SIZE
        self._scan(actual_size)
        if self.valid_size < actual_size and self.writable:
            os.truncate(self.path, self.valid_size)
        if self.writable:
            self.fd = os.open(self.path,
                              os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o666)
        else:
            self.fd = os.open(self.path, os.O_RDONLY)

    def _header_length(self):
        return FILE_HEADER_SIZE + self.baseline_size

    def _scan(self, actual_size):
        # Skip the frame header plus the baseline word on minor v1 files.
        self.valid_size = self._frame_origin
        with open(self.path, 'rb') as f:
            header = f.read(FILE_HEADER_SIZE)
            if len(header) < FILE_HEADER_SIZE or header[:4] != self.magic:
                from semidbm.exceptions import DBMLoadError
                raise DBMLoadError(
                    'File is not a semidbm %s log file.'
                    % os.path.basename(self.path))
            f.seek(self._frame_origin)
            while True:
                frame_start = f.tell()
                len_bytes = f.read(_RECORD_LEN_STRUCT.size)
                if len(len_bytes) < _RECORD_LEN_STRUCT.size:
                    return
                (length,) = _RECORD_LEN_STRUCT.unpack(len_bytes)
                if length < 1 or length > _MAX_FRAME_PAYLOAD:
                    return
                frame_total = (_RECORD_LEN_STRUCT.size + length +
                               _CHECKSUM_STRUCT.size)
                if frame_start + frame_total > actual_size:
                    return
                blob = f.read(length + _CHECKSUM_STRUCT.size)
                if len(blob) < length + _CHECKSUM_STRUCT.size:
                    return
                payload, checksum_bytes = blob[:length], blob[length:]
                (expected,) = _CHECKSUM_STRUCT.unpack(checksum_bytes)
                if crc32(payload) & 0xffffffff != expected:
                    return
                decoded = self._decode(payload)
                if decoded is None:
                    return
                self._remember(frame_start, frame_total, decoded)
                self.valid_size = frame_start + frame_total

    def _decode(self, payload):
        return parse_change_payload(payload)

    def _remember(self, frame_start, frame_total, decoded):
        position = decoded[0]
        self.records[position] = (frame_start, frame_total, decoded)
        self.order.append(position)

    def _remember_at(self, key, offset, frame_len, decoded):
        position = key
        self.records[position] = (offset, frame_len, decoded)
        self.order.append(position)

    def _rebuild_order(self):
        self.order = sorted(self.records.keys())
        if self.order:
            self.head = self.order[-1]
        # The baseline comes from the file header and is authoritative;
        # an empty compacted log still remembers the reclaimed prefix.

    def append_revision(self, position, ops,
                        revision_kind=REVISION_PLAIN, order_id=None):
        frame = encode_change_record(position, ops, revision_kind, order_id)
        decoded = (position, ops, revision_kind, order_id)
        self.append_frame(frame, decoded)
        if position > self.head:
            self.head = position
        # Keep the ordered position list consistent.
        if position not in self.order:
            import bisect
            bisect.insort(self.order, position)

    def get_change(self, position):
        if position not in self.records:
            raise KeyError(position)
        _offset, _length, decoded = self.records[position]
        _position, ops, revision_kind, order_id = decoded
        return Change(position, [Operation(k, DELETE if v is None else v)
                                 for k, v in ops],
                      revision_kind, order_id)

    def changes_after(self, ack, limit=None):
        """Return up to ``limit`` Changes with position > ``ack``, ordered."""
        import bisect
        start = bisect.bisect_right(self.order, int(ack))
        if limit is not None:
            if limit <= 0:
                return []
            chosen = self.order[start:start + int(limit)]
        else:
            chosen = self.order[start:]
        return [self.get_change(p) for p in chosen]

    def compact(self, renamer, watermark):
        """Drop records with position <= ``watermark``.

        Returns True if the log was rewritten.  ``watermark is None``
        means no subscriber acknowledgement exists yet and nothing is
        reclaimed.  The sentinel :data:`DROP_ALL_REVISIONS` (used when
        there are no subscribers at all) reclaims every revision.  The
        new file's header records the reclaimed baseline so a reopened
        database never mistakes an intentionally dropped prefix for a
        missing revision.
        """
        if watermark is None:
            return False
        if not self.order:
            return False
        if watermark == DROP_ALL_REVISIONS:
            keep = []
            new_baseline = self.head
        else:
            keep = [p for p in self.order if p > int(watermark)]
            new_baseline = max(self.base_position, int(watermark))
        if len(keep) == len(self.order) and \
                new_baseline == self.base_position:
            return False
        temp_path = self.path + COMPACT_SUFFIX
        if os.path.exists(temp_path):
            os.remove(temp_path)
        new_index = self.rotate_from_frames(
            temp_path, keep, changes_file_header(new_baseline))
        self.base_position = new_baseline
        self.replace_file(renamer, temp_path, new_index)
        self._rebuild_order()
        return True


class SubscriberLog(_FrameLog):
    """The ``subscribers`` registration / acknowledgement log."""

    magic = SUBSCRIBERS_FILE_IDENTIFIER

    def __init__(self, dbdir, writable, change_head_provider=None):
        self.dbdir = dbdir
        # name -> {'ack': int, 'since': int}
        self.subscribers = {}
        self._change_head_provider = change_head_provider or (lambda: 0)
        super(SubscriberLog, self).__init__(
            os.path.join(dbdir, SUBSCRIBERS_FILE_NAME), writable)

    @staticmethod
    def header():
        return subscribers_file_header()

    def _header(self):
        return subscribers_file_header()

    def _decode(self, payload):
        return parse_subscriber_payload(payload)

    def _remember(self, frame_start, frame_total, decoded):
        kind, name, position = decoded
        self.records[name + '\x00' + str(frame_start)] = (
            frame_start, frame_total, decoded)
        self.order.append(name)
        state = self.subscribers.setdefault(name, {'ack': 0, 'since': position})
        if kind == SUB_REGISTER:
            # Registration starts the cursor at the then-current head; the
            # record carries that baseline position.
            state['since'] = position
            state['ack'] = max(state['ack'], position)
        elif kind == SUB_ACK:
            if position > state['ack']:
                state['ack'] = position
        elif kind == SUB_SNAPSHOT:
            state['since'] = position
            state['ack'] = position

    # The frame log's generic keying is frame oriented; the subscriber
    # state is the real index used by the database.  These overrides keep
    # rotation support simple: snapshots are rewritten from state.

    def register(self, name):
        """Create (or resume) a named subscriber.

        A new subscriber's cursor starts at the current change-log head,
        i.e. it only receives revisions committed after registration.
        Returns the state dict.  The register record is fsynced before
        this returns.
        """
        if name in self.subscribers:
            return self.subscribers[name]
        start = int(self._change_head_provider())
        self.subscribers[name] = {'ack': start, 'since': start}
        frame = encode_subscriber_record(SUB_REGISTER, name, start)
        self.append_frame(frame, (SUB_REGISTER, name, start))
        self.fsync()
        return self.subscribers[name]

    def acknowledge(self, name, position, head):
        """Persist a monotonic acknowledgement.

        Advancing a cursor appends and fsyncs an ack record.  A position
        at or before the current cursor is an idempotent no-op; a
        position beyond ``head`` is rejected.
        """
        if name not in self.subscribers:
            raise SubscriberError('Subscriber %r is not registered.' % name)
        position = int(position)
        if position > int(head):
            raise AckError(
                'Cannot acknowledge position %d: latest committed '
                'position is %d.' % (position, head))
        state = self.subscribers[name]
        if position <= state['ack']:
            return state['ack']
        frame = encode_subscriber_record(SUB_ACK, name, position)
        self.append_frame(frame, (SUB_ACK, name, position))
        self.fsync()
        state['ack'] = position
        return position

    def watermark(self):
        """Lowest acknowledged position across all subscribers.

        Revisions at or below this position are confirmed by every
        subscriber and may be reclaimed.  Returns None when there are no
        registered subscribers.
        """
        if not self.subscribers:
            return None
        return min(state['ack'] for state in self.subscribers.values())

    def names(self):
        return sorted(self.subscribers.keys())

    def compact(self, renamer):
        """Rewrite the registry as one snapshot record per subscriber."""
        if not self.subscribers:
            return False
        temp_path = self.path + COMPACT_SUFFIX
        if os.path.exists(temp_path):
            os.remove(temp_path)
        fd = os.open(temp_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o666)
        new_index = []
        try:
            _write_all_fd(fd, subscribers_file_header())
            offset = FILE_HEADER_SIZE
            for name in sorted(self.subscribers):
                ack = self.subscribers[name]['ack']
                frame = encode_subscriber_record(SUB_SNAPSHOT, name, ack)
                _write_all_fd(fd, frame)
                new_index.append((name, offset, len(frame),
                                  (SUB_SNAPSHOT, name, ack)))
                offset += len(frame)
            os.fsync(fd)
        except Exception:
            os.close(fd)
            try:
                os.remove(temp_path)
            except OSError:
                pass
            raise
        os.close(fd)
        self.close()
        renamer(temp_path, self.path)
        self.records = {}
        self.order = []
        self.valid_size = FILE_HEADER_SIZE + sum(item[2] for item in new_index)
        for name, offset, frame_len, decoded in new_index:
            self.records[name] = (offset, frame_len, decoded)
            self.order.append(name)
        if self.writable:
            self.fd = os.open(self.path,
                              os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o666)
        else:
            self.fd = os.open(self.path, os.O_RDONLY)
        return True

    def close(self):
        super(SubscriberLog, self).close()


class DeliveryStore(object):
    """Facade owning the change and subscriber logs for one database."""

    def __init__(self, dbdir, writable, renamer):
        self.dbdir = dbdir
        self.writable = writable
        self._renamer = renamer
        # Remove stale leftovers from interrupted log rewrites.
        if writable:
            for suffix_name in (CHANGES_FILE_NAME + COMPACT_SUFFIX,
                               SUBSCRIBERS_FILE_NAME + COMPACT_SUFFIX):
                stale = os.path.join(dbdir, suffix_name)
                if os.path.exists(stale):
                    try:
                        os.remove(stale)
                    except OSError:
                        pass
        self.changes = ChangeLog(dbdir, writable)
        self.subscribers = SubscriberLog(
            dbdir, writable, change_head_provider=lambda: self.changes.head)

    @property
    def head(self):
        return self.changes.head

    def append_revision(self, position, ops,
                        revision_kind=REVISION_PLAIN, order_id=None):
        self.changes.append_revision(position, ops, revision_kind,
                                     order_id)

    def get_change(self, position):
        return self.changes.get_change(position)

    def claim(self, name, limit):
        if name not in self.subscribers.subscribers:
            raise SubscriberError('Subscriber %r is not registered.' % name)
        ack = self.subscribers.subscribers[name]['ack']
        return self.changes.changes_after(ack, limit)

    def register(self, name):
        return self.subscribers.register(name)

    def acknowledge(self, name, position):
        return self.subscribers.acknowledge(name, position, self.changes.head)

    def watermark(self):
        return self.subscribers.watermark()

    def compact(self):
        """Garbage collect processed change history and checkpoint the
        subscriber registry.  Safe to call with open reviews; reviews
        pin data-file versions, not log records.

        With no registered subscribers nothing downstream needs the
        change history, so the whole change log is reclaimed; the next
        revision simply starts a fresh log at the next (unchanged)
        position number.
        """
        if not self.subscribers.subscribers:
            rewritten_changes = self.changes.compact(
                self._renamer, DROP_ALL_REVISIONS)
        else:
            watermark = self.watermark()
            rewritten_changes = self.changes.compact(self._renamer, watermark)
        rewritten_subs = self.subscribers.compact(self._renamer)
        return rewritten_changes or rewritten_subs

    def fsync(self):
        self.changes.fsync()
        self.subscribers.fsync()

    def close(self):
        self.changes.close()
        self.subscribers.close()


class Subscriber(object):
    """A named downstream consumer of the revision delivery stream.

    Obtain one with :meth:`semidbm.db._SemiDBM.register_subscriber` (or any
    of its aliases).  The name identifies the consumer durably: opening
    the database again and registering the same name resumes the saved
    acknowledgement cursor.

    ``claim(limit)`` returns at most ``limit`` :class:`Change` objects in
    submission order starting just after the last acknowledged position.
    Claiming does not acknowledge anything, so the same revisions are
    returned again until :meth:`ack` advances the cursor.
    """

    def __init__(self, db, name):
        self._db = db
        self.name = name

    @property
    def ack_position(self):
        """The last durably acknowledged position (cursor)."""
        return self._db._delivery.subscribers.subscribers[self.name]['ack']

    # Common aliases for the cursor.
    cursor = ack_position
    position = ack_position
    committed = ack_position
    offset = ack_position

    @property
    def head_position(self):
        return self._db._delivery.head

    @property
    def pending(self):
        """Number of committed revisions after this subscriber's cursor."""
        return self.head_position - self.ack_position

    def claim(self, limit=None):
        """Claim up to ``limit`` revisions in submission order.

        The returned revisions remain claimable again until
        :meth:`ack` is called.  With ``limit=None`` every currently
        unacknowledged revision is returned.
        """
        return self._db._subscriber_claim(self.name, limit)

    # Verb aliases used by different callers.
    fetch = claim
    poll = claim
    receive = claim
    pull = claim
    collect = claim
    read = claim
    next_changes = claim
    drain = claim

    def claim_one(self):
        changes = self.claim(1)
        return changes[0] if changes else None

    def ack(self, position):
        """Durably acknowledge all revisions through ``position``.

        Accepts an integer position or a :class:`Change`.  A repeated or
        earlier acknowledgement leaves the cursor unchanged; a position
        beyond the latest committed revision raises
        :class:`semidbm.AckError`.
        """
        return self._db._subscriber_ack(self.name, position)

    acknowledge = ack
    confirm = ack
    commit = ack
    ack_up_to = ack
    acknowledge_up_to = ack

    def ack_change(self, change):
        return self.ack(int(change))

    def __repr__(self):
        return ('Subscriber(name=%r, ack_position=%d, head=%d)'
                % (self.name, self.ack_position, self.head_position))


class DeliveryFacade(object):
    """Small convenience facade exposed as ``db.delivery``.

    Mirrors the database level delivery calls so callers can write
    ``db.delivery.submit(ops)`` / ``db.delivery.register(name)`` /
    ``db.delivery.claim(name, n)`` / ``db.delivery.ack(name, pos)``.
    """

    def __init__(self, db):
        self._db = db

    def submit(self, changes):
        return self._db.batch_revise(changes)

    revise = submit
    batch = submit
    apply = submit

    def register(self, name):
        return self._db.register_subscriber(name)

    subscribe = register

    def claim(self, name, limit=None):
        return self._db._subscriber_claim(name, limit)

    fetch = claim
    poll = claim

    def ack(self, name, position):
        return self._db._subscriber_ack(name, position)

    acknowledge = ack

    def changes(self, after=0, limit=None):
        return self._db._delivery.changes.changes_after(after, limit)

    def get_change(self, position):
        return self._db.get_change(position)

    def names(self):
        return self._db._delivery.subscribers.names()

    def compact(self):
        return self._db.compact_delivery()
