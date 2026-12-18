import redis
import redis.asyncio

from .object import ObjectStore, check_range, is_empty_range


def _getrange_args(start, end):
    """ translate get_range arguments to Redis GETRANGE's inclusive offsets.
    Returns None for an empty range. GETRANGE clamps to the value's bounds. """
    start, end = check_range(start, end)
    if is_empty_range(start, end):
        return None
    return start, -1 if end is None else end - 1


class RedisStore(ObjectStore):
    def __init__(self, client=None):
        self.client = client

    def set_client(self, client):
        """Inject a Redis client instance."""
        self.client = client

    def put(self, key, data):
        self.client.set(key, data)
        return True

    def get(self, key):
        data = self.client.get(key)
        if data is None:
            raise KeyError(key)
        return data

    def exists(self, key):
        return self.client.exists(key) > 0

    def delete(self, key):
        self.client.delete(key)
        return True

    def keys(self, pattern='*', **kwargs):
        for key in self.client.scan_iter(match=pattern, **kwargs):
            yield key

    # GETRANGE and STRLEN return empty/0 for a missing key, so an empty
    # result needs an existence check to distinguish it from a missing key

    def get_range(self, key, start, end=None):
        args = _getrange_args(start, end)
        data = b'' if args is None else self.client.getrange(key, *args)
        if not data and not self.exists(key):
            raise KeyError(key)
        return data

    def size(self, key):
        n = self.client.strlen(key)
        if n == 0 and not self.exists(key):
            raise KeyError(key)
        return n


class AsyncRedisStore(ObjectStore):
    def __init__(self, client=None):
        self.client = client

    def set_client(self, client):
        """Inject an async Redis client instance."""
        self.client = client

    async def put(self, key, data):
        await self.client.set(key, data)
        return True

    async def get(self, key):
        data = await self.client.get(key)
        if data is None:
            raise KeyError(key)
        return data

    async def exists(self, key):
        return await self.client.exists(key) > 0

    async def delete(self, key):
        await self.client.delete(key)
        return True

    async def keys(self, pattern='*', **kwargs):
        async for key in self.client.scan_iter(match=pattern, **kwargs):
            yield key

    async def get_range(self, key, start, end=None):
        args = _getrange_args(start, end)
        data = b'' if args is None else await self.client.getrange(key, *args)
        if not data and not await self.exists(key):
            raise KeyError(key)
        return data

    async def size(self, key):
        n = await self.client.strlen(key)
        if n == 0 and not await self.exists(key):
            raise KeyError(key)
        return n
