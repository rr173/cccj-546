"""Correction orders: identifiable, withdrawable batch corrections.

A *correction order* is a batch revision submitted under a caller chosen,
unique order id.  A successful submission becomes the current change
source of every key it touches (including keys it deletes).  As long as
the order is still the current source of *all* of its keys it can be
withdrawn as one unit: every key then goes back to the exact content --
or absent state -- it had immediately before that order was submitted,
and the previous change source of the key is restored.

This module owns the durable bookkeeping that makes those guarantees
possible, in an append only, checksummed frame log
(``<dbdir>/corrections``) with the same framing as the other semidbm
logs::

    4 bytes   magic: b"SEMO"
    2 bytes   major version (!H)
    2 bytes   minor version (!H)

followed by records::

    4 bytes   payload length N (!I)
    N bytes   payload
    4 bytes   crc32(payload) (!I)

Three record kinds exist:

* ``1`` order submission::

      4 bytes   order id length (!I), order id,
      8 bytes   position (!Q) of the submission revision,
      8 bytes   data file offset (!Q) one past the order's records,
      4 bytes   key count (!I), repeated per key:
          4 bytes   key length (!I), key,
          1 byte    pre-state kind (!B): 1 = had a value, 2 = was absent,
          if it had a value: 4 bytes length (!I) + pre-value bytes,
          4 bytes   previous source order id length (!I), id bytes
                     (length 0 when the previous source was not an order),
          1 byte    operation kind (!B): 1 = assign, 2 = delete,
          if assign: 4 bytes length (!I) + written value bytes

  The pre-state is stored inline so an order stays withdrawable across
  database compaction and reopening without consulting the change log.
* ``2`` order withdrawal::

      4 bytes   order id length (!I), order id,
      8 bytes   position (!Q) of the withdrawal revision,
      8 bytes   data file offset (!Q) one past the restore records
* ``3`` key release::

      4 bytes   order id length (!I), order id,
      4 bytes   key length (!I), key

  Appended when a key that an order owned is overwritten, deleted or
  taken down by something other than an eligible whole-order withdrawal.
  The order can never become eligible again afterwards, even if the key
  later holds the same bytes.

A partial or corrupt trailing record (a crash in the middle of an append
or a log rewrite) is ignored on load and truncated away the next time
the database is opened for writing.
"""

import os
import struct
from binascii import crc32

from semidbm.compat import str_type
from semidbm.exceptions import DBMLoadError, CorrectionError


CORRECTIONS_FILE_NAME = 'corrections'
CORRECTIONS_FILE_IDENTIFIER = b'\x53\x45\x4d\x4f'   # b"SEMO"
CORRECTIONS_FILE_VERSION = (1, 0)
_PAYLOAD_VERSION = 1
CORRECTIONS_COMPACT_SUFFIX = '.compact'

# Record kinds.
KIND_SUBMIT = 1
KIND_WITHDRAW = 2
KIND_RELEASE = 3

# Per-key state/operation kinds inside a submission payload.
STATE_VALUE = 1
STATE_ABSENT = 2
OP_ASSIGN = 1
OP_DELETE = 2

_HEADER_STRUCT = struct.Struct('!HH')
_U8_STRUCT = struct.Struct('!B')
_U32_STRUCT = struct.Struct('!I')
_U64_STRUCT = struct.Struct('!Q')
_RECORD_LEN_STRUCT = _U32_STRUCT
_CHECKSUM_STRUCT = _U32_STRUCT

CORRECTIONS_HEADER_SIZE = 8

# Refuse absurd frame lengths when scanning so a torn header can not send
# us into a multi gigabyte allocation.
_MAX_FRAME_PAYLOAD = 512 * 1024 * 1024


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


def _frame(payload):
    return (_RECORD_LEN_STRUCT.pack(len(payload)) + payload +
            _CHECKSUM_STRUCT.pack(crc32(payload) & 0xffffffff))


def corrections_file_header():
    return (CORRECTIONS_FILE_IDENTIFIER +
            _HEADER_STRUCT.pack(*CORRECTIONS_FILE_VERSION))


def encode_submit_record(order_id, position, data_offset, entries):
    """Serialize one order submission.

    ``entries`` is a list of ``(key, pre_value, previous_owner,
    new_value)`` tuples where ``pre_value`` is the bytes the key had
    before the order or ``None`` when the key was absent,
    ``previous_owner`` is the id of the order that previously owned the
    key or ``None`` when its source was not a correction order, and
    ``new_value`` is the written bytes or ``None`` for a deletion.
    ``data_offset`` is the data file offset one past the order's
    records, so recovery can distinguish a fully written batch from an
    interrupted one without inspecting later key states.
    """
    out = [_U8_STRUCT.pack(_PAYLOAD_VERSION),
           _U8_STRUCT.pack(KIND_SUBMIT),
           _U32_STRUCT.pack(len(order_id)), order_id,
           _U64_STRUCT.pack(int(position)),
           _U64_STRUCT.pack(int(data_offset)),
           _U32_STRUCT.pack(len(entries))]
    for key, pre_value, previous_owner, new_value in entries:
        out.append(_U32_STRUCT.pack(len(key)))
        out.append(key)
        if pre_value is None:
            out.append(_U8_STRUCT.pack(STATE_ABSENT))
        else:
            out.append(_U8_STRUCT.pack(STATE_VALUE))
            out.append(_U32_STRUCT.pack(len(pre_value)))
            out.append(pre_value)
        owner_bytes = b'' if previous_owner is None else previous_owner
        out.append(_U32_STRUCT.pack(len(owner_bytes)))
        out.append(owner_bytes)
        if new_value is None:
            out.append(_U8_STRUCT.pack(OP_DELETE))
        else:
            out.append(_U8_STRUCT.pack(OP_ASSIGN))
            out.append(_U32_STRUCT.pack(len(new_value)))
            out.append(new_value)
    return _frame(b''.join(out))


def encode_withdraw_record(order_id, position, data_offset):
    payload = b''.join([
        _U8_STRUCT.pack(_PAYLOAD_VERSION),
        _U8_STRUCT.pack(KIND_WITHDRAW),
        _U32_STRUCT.pack(len(order_id)), order_id,
        _U64_STRUCT.pack(int(position)),
        _U64_STRUCT.pack(int(data_offset)),
    ])
    return _frame(payload)


def encode_release_record(order_id, key):
    payload = b''.join([
        _U8_STRUCT.pack(_PAYLOAD_VERSION),
        _U8_STRUCT.pack(KIND_RELEASE),
        _U32_STRUCT.pack(len(order_id)), order_id,
        _U32_STRUCT.pack(len(key)), key,
    ])
    return _frame(payload)


def parse_corrections_payload(payload):
    """Decode one corrections payload, or return ``None`` if malformed."""
    try:
        if len(payload) < 2:
            return None
        version = payload[0]
        if version != _PAYLOAD_VERSION:
            return None
        kind = payload[1]
        cursor = 2
        if kind == KIND_SUBMIT:
            (id_len,) = _U32_STRUCT.unpack_from(payload, cursor)
            cursor += 4
            order_id = payload[cursor:cursor + id_len]
            if len(order_id) != id_len:
                return None
            cursor += id_len
            (position,) = _U64_STRUCT.unpack_from(payload, cursor)
            cursor += 8
            (data_offset,) = _U64_STRUCT.unpack_from(payload, cursor)
            cursor += 8
            (count,) = _U32_STRUCT.unpack_from(payload, cursor)
            cursor += 4
            if count > _MAX_FRAME_PAYLOAD:
                return None
            entries = []
            for _ in range(count):
                (key_len,) = _U32_STRUCT.unpack_from(payload, cursor)
                cursor += 4
                key = payload[cursor:cursor + key_len]
                if len(key) != key_len:
                    return None
                cursor += key_len
                state_kind = payload[cursor]
                cursor += 1
                if state_kind == STATE_ABSENT:
                    pre_value = None
                elif state_kind == STATE_VALUE:
                    (pre_len,) = _U32_STRUCT.unpack_from(payload, cursor)
                    cursor += 4
                    pre_value = payload[cursor:cursor + pre_len]
                    if len(pre_value) != pre_len:
                        return None
                    cursor += pre_len
                else:
                    return None
                (owner_len,) = _U32_STRUCT.unpack_from(payload, cursor)
                cursor += 4
                previous_owner = payload[cursor:cursor + owner_len]
                if len(previous_owner) != owner_len:
                    return None
                cursor += owner_len
                op_kind = payload[cursor]
                cursor += 1
                if op_kind == OP_DELETE:
                    new_value = None
                elif op_kind == OP_ASSIGN:
                    (new_len,) = _U32_STRUCT.unpack_from(payload, cursor)
                    cursor += 4
                    new_value = payload[cursor:cursor + new_len]
                    if len(new_value) != new_len:
                        return None
                    cursor += new_len
                else:
                    return None
                entries.append((key, pre_value,
                                previous_owner or None, new_value))
            if cursor != len(payload):
                return None
            return kind, order_id, position, data_offset, entries
        if kind in (KIND_WITHDRAW, KIND_RELEASE):
            (id_len,) = _U32_STRUCT.unpack_from(payload, cursor)
            cursor += 4
            order_id = payload[cursor:cursor + id_len]
            if len(order_id) != id_len:
                return None
            cursor += id_len
            if kind == KIND_WITHDRAW:
                (wposition,) = _U64_STRUCT.unpack_from(payload, cursor)
                cursor += 8
                (wdata_offset,) = _U64_STRUCT.unpack_from(payload, cursor)
                cursor += 8
                if cursor != len(payload):
                    return None
                return kind, order_id, wposition, wdata_offset
            (key_len,) = _U32_STRUCT.unpack_from(payload, cursor)
            cursor += 4
            key = payload[cursor:cursor + key_len]
            if len(key) != key_len:
                return None
            cursor += key_len
            if cursor != len(payload):
                return None
            return kind, order_id, key
        return None
    except (struct.error, IndexError):
        return None


def _write_all_fd(fd, data):
    view = memoryview(data)
    while view:
        written = os.write(fd, view)
        if written <= 0:
            raise CorrectionError('Unable to write to the corrections log.')
        view = view[written:]


# Test-only fault injection hook for crash recovery tests.  When not None
# it is called with the corrections log path before each frame append;
# raising inside it simulates the process dying at that exact point.
write_fault = None


class CorrectionLog(object):
    """The append only correction order log and its in memory state.

    In memory state:

    * :attr:`orders` -- order id (bytes) -> order dict with keys
      ``position`` (submission revision position), ``entries`` (the
      parsed ``(key, pre_value, new_value)`` list), ``keys`` (tuple of
      touched keys in submission order), ``withdrawn`` (bool) and
      ``withdraw_position`` (int or None);
    * :attr:`owners` -- key (bytes) -> order id of the order that is
      currently the key's change source, only while that order is still
      active (submitted, not withdrawn);
    * :attr:`max_position` -- largest revision position ever mentioned
      in the log, used to allocate never-reused positions;
    * :attr:`valid_size` -- one past the last complete frame on disk.
    """

    def __init__(self, dbdir, writable):
        self.dbdir = dbdir
        self.path = os.path.join(dbdir, CORRECTIONS_FILE_NAME)
        self.writable = writable
        self.orders = {}
        self.owners = {}
        self.max_position = 0
        self.valid_size = 0
        self.fd = None
        self._load()

    # -- loading -------------------------------------------------------

    def _load(self):
        if not os.path.exists(self.path):
            if self.writable:
                with open(self.path, 'wb') as f:
                    f.write(corrections_file_header())
                self.valid_size = CORRECTIONS_HEADER_SIZE
                self.fd = os.open(
                    self.path, os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o666)
            return
        actual_size = os.path.getsize(self.path)
        if actual_size < CORRECTIONS_HEADER_SIZE:
            if self.writable:
                os.truncate(self.path, 0)
                with open(self.path, 'wb') as f:
                    f.write(corrections_file_header())
                self.valid_size = CORRECTIONS_HEADER_SIZE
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

    def _scan(self, actual_size):
        self.valid_size = CORRECTIONS_HEADER_SIZE
        with open(self.path, 'rb') as f:
            header = f.read(CORRECTIONS_HEADER_SIZE)
            if (len(header) < CORRECTIONS_HEADER_SIZE or
                    header[:4] != CORRECTIONS_FILE_IDENTIFIER):
                raise DBMLoadError(
                    'File is not a semidbm corrections log file.')
            major, _minor = _HEADER_STRUCT.unpack(header[4:])
            if major != CORRECTIONS_FILE_VERSION[0]:
                raise DBMLoadError(
                    'Incompatible corrections log version '
                    '(got: v%s, can handle: v%s)'
                    % (major, CORRECTIONS_FILE_VERSION[0]))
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
                decoded = parse_corrections_payload(payload)
                if decoded is None:
                    return
                self._replay(decoded)
                self.valid_size = frame_start + frame_total

    def _replay(self, decoded):
        kind = decoded[0]
        if kind == KIND_SUBMIT:
            _, order_id, position, data_offset, entries = decoded
            self.orders[order_id] = {
                'position': position,
                'data_offset': data_offset,
                'entries': entries,
                'keys': tuple(key for key, _p, _o, _n in entries),
                'withdrawn': False,
                'withdraw_position': None,
            }
            for key, _pre, _owner, _new in entries:
                self.owners[key] = order_id
            if position > self.max_position:
                self.max_position = position
        elif kind == KIND_WITHDRAW:
            _, order_id, position, data_offset = decoded
            order = self.orders.get(order_id)
            if order is None:
                # A compacted log keeps only the withdrawal marker of a
                # withdrawn order; reconstruct enough state for repeated
                # withdrawal requests to keep returning this position.
                order = {
                    'position': None,
                    'data_offset': None,
                    'entries': [],
                    'keys': (),
                    'withdrawn': True,
                    'withdraw_position': position,
                    'withdraw_data_offset': data_offset,
                }
                self.orders[order_id] = order
            else:
                order['withdrawn'] = True
                order['withdraw_position'] = position
                order['withdraw_data_offset'] = data_offset
                for key, _pre, previous_owner, _new in order['entries']:
                    if self.owners.get(key) == order_id:
                        if previous_owner is None:
                            del self.owners[key]
                        else:
                            self.owners[key] = previous_owner
            if position > self.max_position:
                self.max_position = position
        else:  # KIND_RELEASE
            _, order_id, key = decoded
            if self.owners.get(key) == order_id:
                del self.owners[key]

    # -- writing -------------------------------------------------------

    def _append(self, frame):
        if self.fd is None:
            raise CorrectionError(
                'Corrections log %r is not open for writing.' % self.path)
        if write_fault is not None:
            write_fault(self.path)
        try:
            _write_all_fd(self.fd, frame)
        except Exception:
            try:
                os.ftruncate(self.fd, self.valid_size)
            except OSError:
                pass
            raise
        self.valid_size += len(frame)

    def _append_synced(self, frame):
        # The frame is fsynced before the call returns, so anything that
        # returns successfully survives a crash.
        self._append(frame)
        os.fsync(self.fd)

    def remember_submission(self, order_id, position, data_offset, entries):
        self._append_synced(
            encode_submit_record(order_id, position, data_offset, entries))
        self.orders[order_id] = {
            'position': position,
            'data_offset': data_offset,
            'entries': entries,
            'keys': tuple(key for key, _p, _o, _n in entries),
            'withdrawn': False,
            'withdraw_position': None,
        }
        for key, _pre, _owner, _new in entries:
            self.owners[key] = order_id
        if position > self.max_position:
            self.max_position = position

    def remember_withdrawal(self, order_id, position, data_offset):
        self._append_synced(
            encode_withdraw_record(order_id, position, data_offset))
        order = self.orders[order_id]
        order['withdrawn'] = True
        order['withdraw_position'] = position
        order['withdraw_data_offset'] = data_offset
        for key, _pre, previous_owner, _new in order['entries']:
            if self.owners.get(key) == order_id:
                if previous_owner is None:
                    del self.owners[key]
                else:
                    self.owners[key] = previous_owner
        if position > self.max_position:
            self.max_position = position

    def remember_release(self, order_id, key):
        """Durably release one key from an order that can no longer be
        withdrawn as a whole.  Idempotent for an already released key."""
        if self.owners.get(key) != order_id:
            return
        self._append_synced(encode_release_record(order_id, key))
        del self.owners[key]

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

    # -- eligibility and queries --------------------------------------

    def has_order(self, order_id):
        return order_id in self.orders

    def blocking_keys(self, order_id):
        """Return the keys that currently prevent withdrawing ``order_id``.

        An empty tuple means the order is currently eligible: it exists,
        has not been withdrawn and every key it touched still names the
        order as its current change source.
        """
        order = self.orders.get(order_id)
        if order is None or order['withdrawn']:
            return None
        return tuple(key for key in order['keys']
                     if self.owners.get(key) != order_id)

    def next_position(self):
        """A revision position guaranteed never to have been used."""
        return self.max_position + 1

    # -- compaction ----------------------------------------------------

    def compact(self, renamer):
        """Rewrite the log keeping only the state still needed.

        Active orders keep their full submission records (the inline
        pre-states are what a future withdrawal restores).  Withdrawn
        orders keep only a compact withdrawal marker, so repeated
        withdrawal requests still return the original position after
        reopening while the potentially large submission payloads are
        reclaimed.  Key releases stay only when they still describe an
        active order; once an order is withdrawn its whole history is
        superseded by its withdrawal marker.
        """
        if not self.writable:
            return False
        frames = []
        for order_id in sorted(self.orders):
            order = self.orders[order_id]
            if order['withdrawn']:
                frames.append(encode_withdraw_record(
                    order_id, order['withdraw_position'],
                    order.get('withdraw_data_offset', 0)))
                continue
            frames.append(encode_submit_record(
                order_id, order['position'], order['data_offset'],
                order['entries']))
            for key in order['keys']:
                if self.owners.get(key) != order_id:
                    # The key has since been given to a later order or
                    # released by an ordinary write; keep the marker so
                    # replay restores the loss of eligibility.
                    frames.append(encode_release_record(order_id, key))
        # The rewrite is only worthwhile when payload bytes can be
        # reclaimed (a withdrawn order or a released key).  A log made
        # only of fully active, still eligible orders would be rewritten
        # byte for byte.
        if not self._is_smaller(frames):
            return False
        temp_path = self.path + CORRECTIONS_COMPACT_SUFFIX
        if os.path.exists(temp_path):
            os.remove(temp_path)
        fd = os.open(temp_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC,
                     0o666)
        try:
            _write_all_fd(fd, corrections_file_header())
            offset = CORRECTIONS_HEADER_SIZE
            for frame in frames:
                _write_all_fd(fd, frame)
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
        self.valid_size = offset
        self.fd = os.open(self.path,
                          os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o666)
        return True

    def _is_smaller(self, frames):
        new_size = CORRECTIONS_HEADER_SIZE + sum(len(f) for f in frames)
        return new_size < self.valid_size


class CorrectionOrder(object):
    """A handle on one submitted correction order.

    Instances are returned by
    :meth:`semidbm.db._SemiDBM.correction_order`; do not construct them
    directly.  The handle is reopen-stable by order id and exposes the
    order's eligibility, touched keys and stored revision positions.
    """

    __slots__ = ('_db', 'order_id')

    def __init__(self, db, order_id):
        self._db = db
        self.order_id = order_id

    @property
    def keys(self):
        """The keys this order touched, in submission order."""
        order = self._db._corrections.orders[self.order_id]
        return list(order['keys'])

    @property
    def position(self):
        """The change-log position of the submission, or None after the
        correction log compacted the submission payload away."""
        return self._db._corrections.orders[self.order_id]['position']

    @property
    def withdrawn(self):
        """Whether the order has been successfully withdrawn."""
        return self._db._corrections.orders[self.order_id]['withdrawn']

    @property
    def withdraw_position(self):
        """The withdrawal change position, or None if not withdrawn."""
        return self._db._corrections.orders[
            self.order_id]['withdraw_position']

    @property
    def eligible(self):
        """Whether :meth:`withdraw` would currently succeed."""
        return not self._db.correction_blocking_keys(self.order_id) \
            and not self.withdrawn

    def blocking_keys(self):
        """Keys currently preventing withdrawal (empty when eligible)."""
        return self._db.correction_blocking_keys(self.order_id)

    def withdraw(self):
        """Withdraw the whole order; see
        :meth:`semidbm.db._SemiDBM.withdraw_correction`."""
        return self._db.withdraw_correction(self.order_id)

    def __repr__(self):
        state = 'withdrawn' if self.withdrawn else 'active'
        return 'CorrectionOrder(order_id=%r, %s)' % (self.order_id, state)
