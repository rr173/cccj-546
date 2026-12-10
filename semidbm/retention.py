"""Expiry takedown, cleanup watermarks and investigation holds.

This module implements the retention feature on top of the append only
semidbm data file:

* An *expiry registration* pins an integer expiry instant to the version
  of a key that is currently live.  A plain assignment always produces a
  new version; even if the bytes are identical, the new version does not
  inherit the previous version's expiry registration.  The same is true
  for a delete followed by a re-insert.
* The *cleanup watermark* is a monotonic integer, starting at zero, that
  the scheduler can only push forward; it can never move backwards and
  re-advancing to the current instant is an idempotent no-op.  After a
  successful advance, every live observation whose expiry instant is not
  later than the new watermark disappears from ordinary reads and key
  listings in one batch.
* An *investigation hold* (evidence preservation) lets an investigator
  keep the whole byte value that a key had while it was still in the
  business database, addressed by a unique investigation id.  Later
  overwrites, deletes or expiry takedowns never change the value read
  through that id.  Two ids may hold different versions of the same key.
  Re-registering an existing id with the same key keeps pointing at the
  originally held version; registering it with a different key raises.
  Closing a hold makes its body unreadable forever.

All three kinds of state live in one append only, checksummed frame log,
the *retention log* (``<dbdir>/retention``)::

    4 bytes   magic: b"SEMT"
    2 bytes   major version (!H)
    2 bytes   minor version (!H)

followed by records::

    4 bytes   payload length N (!I)
    N bytes   payload
    4 bytes   crc32(payload) (!I)

where a payload is::

    1 byte    payload version (!B), currently 1
    1 byte    record kind (!B)
    ...       kind specific fields

Record kinds:

* ``1`` expiry registration::

      4 bytes key length (!I), key, 8 bytes expiry instant (!Q)

* ``2`` watermark advancement::

      8 bytes new watermark (!Q)

* ``3`` investigation hold::

      4 bytes hold id length (!I), hold id (utf-8),
      4 bytes key length (!I), key,
      8 bytes data offset (!Q), 8 bytes value size (!Q)

  The offset/size locate the held value inside the data file; the
  compaction process rewrites this log with remapped locations.

* ``4`` hold closure::

      4 bytes hold id length (!I), hold id (utf-8)

A partial or corrupt trailing record (a crash in the middle of an
append or a log rewrite) is ignored on load and truncated away the next
time the database is opened for writing.
"""

import os
import struct
from binascii import crc32

from semidbm.compat import str_type
from semidbm.exceptions import DBMLoadError, HoldClosed, HoldError


RETENTION_FILE_NAME = 'retention'
RETENTION_FILE_IDENTIFIER = b'\x53\x45\x4d\x54'   # b"SEMT"
RETENTION_FILE_VERSION = (1, 0)
_PAYLOAD_VERSION = 1
RETENTION_COMPACT_SUFFIX = '.compact'

# Record kinds.
KIND_EXPIRY = 1
KIND_WATERMARK = 2
KIND_HOLD = 3
KIND_HOLD_CLOSED = 4

_HEADER_STRUCT = struct.Struct('!HH')
_U8_STRUCT = struct.Struct('!B')
_U32_STRUCT = struct.Struct('!I')
_U64_STRUCT = struct.Struct('!Q')
_RECORD_LEN_STRUCT = _U32_STRUCT
_CHECKSUM_STRUCT = _U32_STRUCT

RETENTION_HEADER_SIZE = 8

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


def _normalise_hold_id(hold_id):
    if isinstance(hold_id, bytes):
        return hold_id.decode('utf-8')
    if isinstance(hold_id, bytearray):
        return bytes(hold_id).decode('utf-8')
    if isinstance(hold_id, str_type):
        return hold_id
    raise TypeError('hold_id must be bytes or str, not %s' %
                    type(hold_id).__name__)


# ----------------------------------------------------------------------
# Frame / payload codecs
# ----------------------------------------------------------------------

def _frame(payload):
    return (_RECORD_LEN_STRUCT.pack(len(payload)) + payload +
            _CHECKSUM_STRUCT.pack(crc32(payload) & 0xffffffff))


def retention_file_header():
    return RETENTION_FILE_IDENTIFIER + _HEADER_STRUCT.pack(
        *RETENTION_FILE_VERSION)


def encode_expiry_record(key, expiry):
    payload = b''.join([
        _U8_STRUCT.pack(_PAYLOAD_VERSION),
        _U8_STRUCT.pack(KIND_EXPIRY),
        _U32_STRUCT.pack(len(key)), key,
        _U64_STRUCT.pack(int(expiry)),
    ])
    return _frame(payload)


def encode_watermark_record(watermark):
    payload = b''.join([
        _U8_STRUCT.pack(_PAYLOAD_VERSION),
        _U8_STRUCT.pack(KIND_WATERMARK),
        _U64_STRUCT.pack(int(watermark)),
    ])
    return _frame(payload)


def encode_hold_record(hold_id, key, offset, size):
    hold_id_bytes = hold_id.encode('utf-8')
    payload = b''.join([
        _U8_STRUCT.pack(_PAYLOAD_VERSION),
        _U8_STRUCT.pack(KIND_HOLD),
        _U32_STRUCT.pack(len(hold_id_bytes)), hold_id_bytes,
        _U32_STRUCT.pack(len(key)), key,
        _U64_STRUCT.pack(int(offset)),
        _U64_STRUCT.pack(int(size)),
    ])
    return _frame(payload)


def encode_hold_closed_record(hold_id):
    hold_id_bytes = hold_id.encode('utf-8')
    payload = b''.join([
        _U8_STRUCT.pack(_PAYLOAD_VERSION),
        _U8_STRUCT.pack(KIND_HOLD_CLOSED),
        _U32_STRUCT.pack(len(hold_id_bytes)), hold_id_bytes,
    ])
    return _frame(payload)


def parse_retention_payload(payload):
    """Decode one retention payload.

    Returns a tuple whose first element is the record kind; the remaining
    elements are kind specific, or ``None`` if the payload is malformed.
    """
    try:
        if len(payload) < 2:
            return None
        version = payload[0]
        if version != _PAYLOAD_VERSION:
            return None
        kind = payload[1]
        pos = 2
        if kind == KIND_EXPIRY:
            (key_len,) = _U32_STRUCT.unpack_from(payload, pos)
            pos += 4
            key = payload[pos:pos + key_len]
            if len(key) != key_len:
                return None
            pos += key_len
            (expiry,) = _U64_STRUCT.unpack_from(payload, pos)
            pos += 8
            if pos != len(payload):
                return None
            return kind, key, expiry
        if kind == KIND_WATERMARK:
            (watermark,) = _U64_STRUCT.unpack_from(payload, pos)
            pos += 8
            if pos != len(payload):
                return None
            return kind, watermark
        if kind == KIND_HOLD:
            (id_len,) = _U32_STRUCT.unpack_from(payload, pos)
            pos += 4
            hold_id_bytes = payload[pos:pos + id_len]
            if len(hold_id_bytes) != id_len:
                return None
            pos += id_len
            (key_len,) = _U32_STRUCT.unpack_from(payload, pos)
            pos += 4
            key = payload[pos:pos + key_len]
            if len(key) != key_len:
                return None
            pos += key_len
            (offset,) = _U64_STRUCT.unpack_from(payload, pos)
            pos += 8
            (size,) = _U64_STRUCT.unpack_from(payload, pos)
            pos += 8
            if pos != len(payload):
                return None
            return (kind, hold_id_bytes.decode('utf-8'), key, offset, size)
        if kind == KIND_HOLD_CLOSED:
            (id_len,) = _U32_STRUCT.unpack_from(payload, pos)
            pos += 4
            hold_id_bytes = payload[pos:pos + id_len]
            if len(hold_id_bytes) != id_len:
                return None
            pos += id_len
            if pos != len(payload):
                return None
            return kind, hold_id_bytes.decode('utf-8')
        return None
    except (struct.error, UnicodeDecodeError, IndexError):
        return None


def _write_all_fd(fd, data):
    view = memoryview(data)
    while len(view):
        written = os.write(fd, view)
        if written <= 0:
            raise HoldError('Unable to write to the retention log.')
        view = view[written:]


class RetentionLog(object):
    """The append only retention log and its in memory state.

    In memory state:

    * ``watermark`` -- the latest committed cleanup watermark (int);
    * ``expiry`` -- key (bytes) -> expiry instant (int), containing only
      expiry registrations whose key version is still live;
    * ``holds`` -- hold id (str) -> dict(``key``, ``offset``, ``size``,
      ``closed``);
    * ``valid_size`` -- one past the last complete frame on disk.
    """

    def __init__(self, dbdir, writable, live_keys=None):
        self.dbdir = dbdir
        self.path = os.path.join(dbdir, RETENTION_FILE_NAME)
        self.writable = writable
        # Keys currently live in the data index.  Expiry frames for keys
        # outside this set describe dead versions and are ignored.
        self._live_keys = live_keys
        # True when the on-disk log contains at least one expiry frame
        # whose version has since been superseded, deleted or taken
        # down -- either observed while scanning (frame key no longer
        # live) or signalled at runtime when a new version replaces one
        # (the key stays live, so the key-set scan alone cannot tell).
        self.has_dead_frames = False
        self.fd = None
        self.watermark = 0
        self.expiry = {}
        self.holds = {}
        self.valid_size = 0
        self._load()

    # -- loading -------------------------------------------------------

    def _load(self):
        if not os.path.exists(self.path):
            if self.writable:
                with open(self.path, 'wb') as f:
                    f.write(retention_file_header())
                self.valid_size = RETENTION_HEADER_SIZE
                self.fd = os.open(
                    self.path, os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o666)
            return
        actual_size = os.path.getsize(self.path)
        if actual_size < RETENTION_HEADER_SIZE:
            if self.writable:
                os.truncate(self.path, 0)
                with open(self.path, 'wb') as f:
                    f.write(retention_file_header())
                self.valid_size = RETENTION_HEADER_SIZE
            else:
                self.valid_size = actual_size
        else:
            self._scan(actual_size)
            if self.valid_size < actual_size and self.writable:
                # A torn/corrupt tail never takes effect; drop it so that
                # new appends follow a clean prefix.
                os.truncate(self.path, self.valid_size)
        if self.writable:
            self.fd = os.open(self.path,
                              os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o666)
        else:
            self.fd = os.open(self.path, os.O_RDONLY)

    def _scan(self, actual_size):
        self.valid_size = RETENTION_HEADER_SIZE
        with open(self.path, 'rb') as f:
            header = f.read(RETENTION_HEADER_SIZE)
            if (len(header) < RETENTION_HEADER_SIZE or
                    header[:4] != RETENTION_FILE_IDENTIFIER):
                raise DBMLoadError(
                    'File is not a semidbm retention log file.')
            major, _minor = _HEADER_STRUCT.unpack(header[4:])
            if major != RETENTION_FILE_VERSION[0]:
                raise DBMLoadError(
                    'Incompatible retention log version '
                    '(got: v%s, can handle: v%s)'
                    % (major, RETENTION_FILE_VERSION[0]))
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
                decoded = parse_retention_payload(payload)
                if decoded is None:
                    return
                self._replay(decoded, self._live_keys)
                self.valid_size = frame_start + frame_total

    def _replay(self, decoded, live_keys=None):
        kind = decoded[0]
        if kind == KIND_EXPIRY:
            _, key, expiry = decoded
            # Expiry frames stay in the append only log until the next
            # retention rewrite.  A frame whose version is no longer live
            # (overwritten, deleted or already taken down) must not
            # resurrect state, so it is ignored when the live key set is
            # known.  Multiple frames for one key mean the earlier ones
            # describe superseded versions and are dead weight on disk.
            if live_keys is not None and key not in live_keys:
                self.has_dead_frames = True
                return
            if key in self.expiry:
                self.has_dead_frames = True
            self.expiry[key] = expiry
        elif kind == KIND_WATERMARK:
            _, watermark = decoded
            self.watermark = watermark
        elif kind == KIND_HOLD:
            _, hold_id, key, offset, size = decoded
            self.holds[hold_id] = {'key': key, 'offset': offset,
                                   'size': size, 'closed': False}
        elif kind == KIND_HOLD_CLOSED:
            _, hold_id = decoded
            state = self.holds.get(hold_id)
            if state is None:
                # A closure marker can outlive its hold frame after a
                # retention log rewrite.  Remember it anyway so the id can
                # never be reused or expose a body again.
                self.holds[hold_id] = {'key': b'', 'offset': 0, 'size': 0,
                                       'closed': True}
            else:
                state['closed'] = True

    def prune_dead_frames(self, renamer):
        """Rewrite the log dropping frames that describe dead versions.

        Expiry registrations whose key version is no longer live and
        superseded watermark history are dropped; holds (including
        closure markers) are always kept.  Called once when a writable
        database opens so repeated reopen/takedown cycles cannot make the
        log grow without bound.  Uses the same temp-file + fsync + rename
        crash-safe rewrite as :meth:`compact`.
        """
        if not self.writable:
            return False
        if not self.has_dead_frames:
            return False
        # The expiry map already only contains live registrations because
        # dead frames were filtered while scanning; encode that state.
        self._rewrite_with_frames(renamer,
                                  self._encode_state_records())
        self.has_dead_frames = False
        return True

    def _rewrite_with_frames(self, renamer, frames):
        """Crash-safe rewrite of the log containing exactly ``frames``."""
        temp_path = self.path + RETENTION_COMPACT_SUFFIX
        if os.path.exists(temp_path):
            os.remove(temp_path)
        fd = os.open(temp_path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC,
                     0o666)
        try:
            _write_all_fd(fd, retention_file_header())
            offset = RETENTION_HEADER_SIZE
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
        # The fresh log only contains live logical state.
        self.has_dead_frames = False

    # -- writing -------------------------------------------------------

    def _append(self, frame):
        if self.fd is None:
            raise HoldError('Retention log %r is not open for writing.'
                            % self.path)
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

    def append_expiry(self, key, expiry):
        self._append_synced(encode_expiry_record(key, expiry))
        self.expiry[key] = int(expiry)

    def append_watermark(self, watermark):
        self._append_synced(encode_watermark_record(watermark))
        self.watermark = int(watermark)

    def append_hold(self, hold_id, key, offset, size):
        self._append_synced(encode_hold_record(hold_id, key, offset, size))
        self.holds[hold_id] = {'key': key, 'offset': int(offset),
                               'size': int(size), 'closed': False}

    def append_hold_closed(self, hold_id):
        self._append_synced(encode_hold_closed_record(hold_id))
        if hold_id in self.holds:
            self.holds[hold_id]['closed'] = True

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

    # -- state helpers used by the database ----------------------------

    def forget_expiry(self, key):
        """Drop the in-memory expiry registration for ``key``.

        The corresponding frame stays in the append only log until the
        next retention rewrite; :attr:`has_dead_frames` is flagged so a
        writable database open (or the next compaction) prunes it.
        """
        if key in self.expiry:
            self.expiry.pop(key, None)
            self.has_dead_frames = True

    def is_hold_closed(self, hold_id):
        state = self.holds.get(hold_id)
        return state is not None and state['closed']

    def check_hold_readable(self, hold_id):
        state = self.holds.get(hold_id)
        if state is None:
            raise HoldError('Unknown investigation hold %r.' % (hold_id,))
        if state['closed']:
            raise HoldClosed(
                'Investigation hold %r has been closed.' % (hold_id,))

    # -- compaction ----------------------------------------------------

    def _encode_state_records(self):
        """Build the frames describing the current logical state.

        One watermark record is emitted first (when the watermark is
        above zero), then the still relevant expiry registrations, then
        the holds.  Hold offsets are read from the already remapped
        in-memory state.
        """
        frames = []
        if self.watermark > 0:
            frames.append(encode_watermark_record(self.watermark))
        for key, expiry in self.expiry.items():
            frames.append(encode_expiry_record(key, expiry))
        for hold_id in sorted(self.holds):
            state = self.holds[hold_id]
            if state['closed']:
                # A closed hold has no readable body; keep only the
                # closure marker so the id can never be reused silently.
                frames.append(encode_hold_closed_record(hold_id))
            else:
                frames.append(encode_hold_record(
                    hold_id, state['key'], state['offset'], state['size']))
        return frames

    def compact(self, renamer, remap):
        """Rewrite the log from its current logical state.

        Expiry registrations whose version has been taken down and
        obsolete watermark history are dropped; held offsets are remapped
        to the compacted data file.  The rewrite is a temp file + fsync +
        atomic rename, so an interrupted rewrite leaves the previous log
        intact (the stale ``.compact`` file is removed on open).
        """
        if not self.writable:
            return False
        # Remap the in-memory hold locations onto the compacted data file
        # before encoding the fresh log, so later reads and the next
        # compaction use the new offsets.
        for hold_id, state in self.holds.items():
            if not state['closed']:
                state['offset'] = remap.get(
                    (state['key'], state['offset']), state['offset'])
        frames = self._encode_state_records()
        self._rewrite_with_frames(renamer, frames)
        return True


class Evidence(object):
    """A handle on one investigation hold.

    Evidence objects are returned by
    :meth:`semidbm.db._SemiDBM.preserve_evidence`; they are thin,
    reopen-stable handles identified by their investigation id.
    """

    __slots__ = ('_db', 'id', '_key')

    def __init__(self, db, hold_id, key):
        self._db = db
        self.id = hold_id
        self._key = key

    @property
    def key(self):
        """The key whose value this hold preserves."""
        return self._key

    @property
    def closed(self):
        """Whether this investigation has been closed."""
        return self._db._is_hold_closed(self.id)

    def read(self):
        """Return the preserved byte value.

        :raises semidbm.HoldClosed: if the investigation was closed.
        :raises semidbm.HoldError: if the hold id is unknown.
        """
        return self._db.read_evidence(self.id)

    # Common read aliases.
    get = read
    value = read
    getvalue = read

    def close(self):
        """Close the investigation.

        Afterwards the id can no longer read the body or be used to
        preserve evidence again.  Closing twice is a no-op once the hold
        is already closed.
        """
        self._db.close_hold(self.id)

    def __repr__(self):
        state = 'closed' if self.closed else 'open'
        return 'Evidence(id=%r, key=%r, %s)' % (self.id, self._key, state)
