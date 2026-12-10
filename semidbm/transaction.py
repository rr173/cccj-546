"""Read transactions (pinned snapshot views over the whole database).

A :class:`ReadTransaction` fixes one consistent view of the whole
database at the moment it is opened: every read inside the transaction,
including the first read of any key, sees the value that was live when
the transaction opened, even if the scheduler advances the cleanup
watermark, writes overwrite the key or the key is deleted while the
transaction is open.

Read transactions are in memory only (they do not survive the database
handle being closed) and are built on the same version tracking that
backs range reviews; the database keeps the record versions that any
open review or read transaction can still observe, and compaction
carries those versions over to the new data file.
"""

from semidbm.exceptions import TransactionError
from semidbm.review import _to_bytes


class ReadTransaction(object):
    """A consistent read-only snapshot of the whole database.

    Instances are created with
    :meth:`semidbm.db._SemiDBM.open_read_transaction`; do not construct
    them directly.  The view includes every key that was live when the
    transaction opened, and stays stable across writes, deletes, watermark
    advances and compactions on the same database handle.
    """

    def __init__(self, db, transaction_id, seq):
        self._db = db
        self.id = transaction_id
        self._seq = seq
        self._closed = False

    @property
    def closed(self):
        """Whether the transaction has been closed or invalidated."""
        return self._closed

    def _check_open(self):
        if self._closed:
            raise TransactionError(
                'Read transaction %r is closed.' % self.id)

    def __contains__(self, key):
        self._check_open()
        return self._db._txn_contains(self, _to_bytes(key, 'key'))

    def __getitem__(self, key):
        self._check_open()
        return self._db._txn_get(self, _to_bytes(key, 'key'))

    def get(self, key, default=None):
        """Return the snapshot value for ``key`` or ``default``."""
        self._check_open()
        try:
            return self._db._txn_get(self, _to_bytes(key, 'key'))
        except KeyError:
            return default

    def keys(self):
        """Iterate over the snapshot keys in byte order."""
        self._check_open()
        return self._db._txn_keys(self)

    def __iter__(self):
        return self.keys()

    def items(self):
        """Iterate over snapshot ``(key, value)`` pairs in byte order."""
        self._check_open()
        return self._db._txn_items(self)

    def values(self):
        """Iterate over the snapshot values in key order."""
        self._check_open()
        return self._db._txn_values(self)

    def __len__(self):
        self._check_open()
        return self._db._txn_len(self)

    def close(self):
        """End the transaction, releasing the record versions it pins."""
        if not self._closed:
            self._db._close_read_transaction(self)

    def abort(self):
        """Alias for :meth:`close` (symmetry with range reviews)."""
        self.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()

    def __repr__(self):
        state = 'closed' if self._closed else 'open'
        return 'ReadTransaction(id=%r, %s)' % (self.id, state)
