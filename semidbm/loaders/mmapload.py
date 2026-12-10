import os
import mmap
import struct


from semidbm.loaders import DBMLoader, _DELETED
from semidbm import compat


# Kept for backwards compatibility: older versions of this loader
# remapped the file in windows of _MAPPED_LOAD_PAGES pages.  The loader
# now maps the whole file in one go, which is fine on 64 bit platforms.
_MAPPED_LOAD_PAGES = 300


class MMapLoader(DBMLoader):
    def __init__(self):
        pass

    def iter_keys(self, filename):
        # yields keyname, offset, size
        #
        # Like SimpleFileLoader, this scan tolerates a partial trailing
        # record (a crash in the middle of a write) by stopping at the
        # end of the last complete record instead of raising.
        f = compat.file_open(filename, 'rb')
        try:
            header = f.read(8)
            self._verify_header(header)
            file_size_bytes = os.path.getsize(filename)
            if file_size_bytes <= 8:
                return
            contents = mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ)
            try:
                current = 8
                while current < file_size_bytes:
                    if current + 8 > file_size_bytes:
                        # Partial record header.
                        return
                    key_size, val_size = struct.unpack(
                        '!ii', contents[current:current + 8])
                    if key_size < 0 or val_size < _DELETED:
                        # Nonsensical sizes: the record is corrupt.
                        return
                    record_end = current + 8 + key_size
                    if record_end > file_size_bytes:
                        # The key itself is only partially written.
                        return
                    key = contents[current + 8:record_end]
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
                    current = record_end
            finally:
                contents.close()
        finally:
            f.close()
