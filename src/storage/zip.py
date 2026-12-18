from zipfile import ZipFile

from storage.object import ObjectStore, resolve_range

class ZipStore(ObjectStore):
    """
    A partial ObjecStore implementation for Zip files.

    Use as a context manager to open a zip file for reading and writing.

    Deletion is not supported.
    """
    def __init__(self, path):
        self.path = path

    def __enter__(self):
        self.zipfile = ZipFile(self.path, 'a')
        return self
    
    def __exit__(self, exc_type, exc_value, traceback):
        self.zipfile.close()

    def put(self, key, data: bytearray):
        if self.exists(key):
            raise KeyError(f'zipfile entry for {key} already exists')
        self.zipfile.writestr(key, data)

    def get(self, key) -> bytearray:
        return self.zipfile.read(key)
    
    def exists(self, key):
        return key in self.zipfile.namelist()
    
    def delete(self, key):
        raise NotImplementedError('deleting from zip files is not supported')
    
    def keys(self, **kwargs):
        return self.zipfile.namelist()

    def get_range(self, key, start, end=None):
        # for stored entries this is a true seek; for compressed entries,
        # seeking decompresses from the start of the entry up to the offset
        info = self.zipfile.getinfo(key)  # raises KeyError if missing
        offset, length = resolve_range(start, end, info.file_size)
        with self.zipfile.open(info) as f:
            f.seek(offset)
            return f.read(length)

    def size(self, key):
        return self.zipfile.getinfo(key).file_size
