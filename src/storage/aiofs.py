import os
import stat

import aiofiles

from aiofiles import os as aios

from storage.aioutils import AsyncKeyTransformingStore
from storage.object import ObjectStore, resolve_range
from storage.fs import hashpath, FilesystemKeyTransformer, NOT_AN_OBJECT_ERRORS


class AsyncFilesystemStore(ObjectStore):
    def __init__(self, root_path):
        self.root_path = root_path

    def _path(self, key):
        return os.path.join(self.root_path, key)

    async def put(self, key, data):
        async with aiofiles.open(self._path(key), 'wb') as f:
            await f.write(data)

    async def get(self, key):
        try:
            async with aiofiles.open(self._path(key), 'rb') as f:
                return await f.read()
        except FileNotFoundError:
            raise KeyError(key)
        
    async def exists(self, key):
        return await aios.path.exists(self._path(key))
    
    async def delete(self, key):
        try:
            await aios.remove(self._path(key))
            return True
        except FileNotFoundError:
            raise KeyError(key)

    async def keys(self, **kwargs):
        for dirpath, _, filenames in os.walk(self.root_path):
            for filename in filenames:
                yield os.path.relpath(os.path.join(dirpath, filename), self.root_path)

    async def get_range(self, key, start, end=None):
        try:
            async with aiofiles.open(self._path(key), 'rb') as f:
                offset, length = resolve_range(start, end, os.fstat(f.fileno()).st_size)
                await f.seek(offset)
                return await f.read(length)
        except NOT_AN_OBJECT_ERRORS:
            raise KeyError(key)

    async def size(self, key):
        try:
            st = await aios.stat(self._path(key))
        except NOT_AN_OBJECT_ERRORS:
            raise KeyError(key)
        if not stat.S_ISREG(st.st_mode):
            raise KeyError(key)
        return st.st_size


class AsyncHashdirStore(AsyncFilesystemStore):
    def __init__(self, root_path, width=2, depth=3):
        self.root_path = root_path
        self.width = width
        self.depth = depth

    def _path(self, key):
        return os.path.join(self.root_path, hashpath(key, self.width, self.depth))
    
    async def put(self, key, data):
        path = self._path(key)
        await aios.makedirs(os.path.dirname(path), exist_ok=True)
        async with aiofiles.open(path, 'wb') as f:
            await f.write(data)

    def keys(self, **kwargs):
        raise NotImplementedError("HashdirStore does not support listing keys")


class AsyncSafeFilesystemStore(AsyncKeyTransformingStore):
    def __init__(self, root_path):
        fs_store = AsyncFilesystemStore(root_path)
        transformer = FilesystemKeyTransformer()
        super().__init__(fs_store, transformer)
