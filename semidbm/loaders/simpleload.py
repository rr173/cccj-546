import os
import struct

from semidbm.loaders import DBMLoader, _DELETED


class SimpleFileLoader(DBMLoader):
    def __init__(self):
        pass

    def iter_keys(self, filename):
        # yields keyname, offset, size
        #
        # The scan is tolerant of a partial trailing record: if the last
        # record was only partially written (e.g. the process died in the
        # middle of a write) the scan stops at the end of the last
        # complete record instead of raising.  Only complete records are
        # ever yielded, so a torn write never takes effect.
        with open(filename, 'rb') as f:
            header = f.read(8)
            self._verify_header(header)
            file_size_bytes = os.path.getsize(filename)
            current_offset = 8
            while current_offset < file_size_bytes:
                entry_header = f.read(8)
                if len(entry_header) < 8:
                    # Partial record header: the last write did not
                    # complete.  Ignore it and everything after it.
                    return
                key_size, val_size = struct.unpack('!ii', entry_header)
                if key_size < 0 or val_size < _DELETED:
                    # Nonsensical sizes: the record is corrupt.
                    return
                record_end = current_offset + 8 + key_size
                if record_end > file_size_bytes:
                    # The key itself is only partially written.
                    return
                key = f.read(key_size)
                if len(key) != key_size:
                    return
                value_offset = record_end
                if val_size == _DELETED:
                    record_end = value_offset + 4
                else:
                    record_end = value_offset + val_size + 4
                if record_end > file_size_bytes:
                    # The value and/or checksum is only partially
                    # written.  The record is ignored.
                    return
                yield (key, value_offset, val_size)
                current_offset = record_end
                f.seek(current_offset)
