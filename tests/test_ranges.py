"""Tests for ObjectStore.get_range and ObjectStore.size.

Most tests are a conformance matrix: every store that supports ranged reads
must return exactly data[start:end] (Python slice semantics) for each case.
S3, HTTP and Redis are exercised through fakes that emulate the real
services' range semantics (inclusive offsets, clamping, 416 responses).
"""
import io
import logging
import re
import tempfile
import zipfile

import botocore
import httpx
import pytest
import pytest_asyncio

from storage.object import (
    ObjectStore, DictStore, StoreError,
    check_range, http_range_header, resolve_range, slice_range,
)
from storage.db import SqliteStore
from storage.aiodb import AsyncSqliteStore
from storage.fs import FilesystemStore, HashdirStore, SafeFilesystemStore
from storage.aiofs import AsyncFilesystemStore, AsyncHashdirStore, AsyncSafeFilesystemStore
from storage.zip import ZipStore
from storage.s3 import BucketStore, AsyncBucketStore
from storage.redis import RedisStore, AsyncRedisStore
from storage.http import HttpStore, AsyncHttpStore
from storage.mediastore import MediaStore
from storage.utils import (
    IdentityStore, ReadonlyStore, WriteonlyStore, MirroringStore, CachingStore,
    LoggingStore, ExceptionLoggingStore, PrefixStore, RegexRoutingStore,
    KeyTransformer, GzipStore, JsonStore, TextEncodingStore, Base64Store,
)
from storage.aioutils import (
    AsyncFanoutStore, AsyncCachingStore, AsyncPrefixStore, AsyncRegexRoutingStore,
    AsyncGzipStore,
)


DATA = b'0123456789'

# (start, end) cases checked against DATA[start:end]
RANGES = [
    (0, None), (3, None), (3, 7), (0, 10), (0, 1), (9, 10),
    (5, 100),              # end past EOF is truncated
    (10, None), (12, None), (12, 20),  # start at/past EOF -> b''
    (7, 3), (5, 5), (0, 0),            # empty ranges
    (-3, None), (-10, None), (-20, None),  # suffix ranges
]

PAYLOADS = {'k': DATA, 'empty': b''}


def range_cases():
    for key, data in PAYLOADS.items():
        for start, end in RANGES:
            yield pytest.param(key, start, end, data[start:end], id=f'{key}[{start}:{end}]')


# ---------------------------------------------------------------- helpers

def test_http_range_header():
    assert http_range_header(0) == 'bytes=0-'
    assert http_range_header(3) == 'bytes=3-'
    assert http_range_header(3, 7) == 'bytes=3-6'
    assert http_range_header(-5) == 'bytes=-5'
    assert http_range_header(5, 5) is None
    assert http_range_header(7, 3) is None


@pytest.mark.parametrize('start,end', [(-1, 5), (0, -1), (-3, 0)])
def test_check_range_rejects_invalid(start, end):
    with pytest.raises(ValueError):
        check_range(start, end)


def test_check_range_normalizes_to_int():
    start, end = check_range(Idx(3), Idx(7))
    assert (type(start), type(end)) == (int, int)
    assert check_range(Idx(-3)) == (-3, None)


@pytest.mark.parametrize('start,end', [('0', None), (0, 1.5), (True, None), (0, False)])
def test_check_range_rejects_non_int(start, end):
    with pytest.raises(TypeError):
        check_range(start, end)


@pytest.mark.parametrize('start,end', RANGES)
def test_resolve_range_matches_slicing(start, end):
    offset, length = resolve_range(start, end, len(DATA))
    assert DATA[offset:offset + length] == DATA[start:end]


def test_base_store_raises_not_implemented():
    class Minimal(ObjectStore):
        def get(self, key): return b''
        def put(self, key, data): pass
        def exists(self, key): return True
        def delete(self, key): pass

    with pytest.raises(NotImplementedError):
        Minimal().get_range('k', 0, 1)
    with pytest.raises(NotImplementedError):
        Minimal().size('k')


# ---------------------------------------------------------------- fakes

def parse_range(header, size, reject_suffix=False):
    """Emulate RFC 9110 / S3 range handling. Returns (status, start, stop).
    With reject_suffix, emulate a backend that answers suffix ranges with 416."""
    m = re.fullmatch(r'bytes=(\d*)-(\d*)', header)
    assert m, header
    first, last = m.groups()
    if first == '':  # suffix range
        if reject_suffix:
            return 416, 0, 0
        n = int(last)
        if n == 0 or size == 0:
            return 416, 0, 0
        return 206, max(size - n, 0), size
    first = int(first)
    if first >= size:
        return 416, 0, 0
    stop = size if last == '' else min(int(last) + 1, size)
    return 206, first, stop


class FakeS3Client:
    """Sync S3 client fake with S3's Range semantics."""

    def __init__(self, objects, honor_range=True, reject_suffix=False):
        self.objects = objects
        self.honor_range = honor_range
        self.reject_suffix = reject_suffix
        self.calls = []

    def _missing(self, op, code):
        return botocore.exceptions.ClientError({'Error': {'Code': code, 'Message': 'x'}}, op)

    def get_object(self, *, Bucket, Key, Range=None):
        self.calls.append(('get_object', Key, Range))
        if Key not in self.objects:
            raise self._missing('GetObject', 'NoSuchKey')
        data = self.objects[Key]
        if Range is None or not self.honor_range:
            return {'Body': io.BytesIO(data), 'ContentLength': len(data)}
        status, a, b = parse_range(Range, len(data), self.reject_suffix)
        if status == 416:
            raise self._missing('GetObject', 'InvalidRange')
        return {'Body': io.BytesIO(data[a:b]), 'ContentRange': f'bytes {a}-{b - 1}/{len(data)}'}

    def head_object(self, *, Bucket, Key):
        self.calls.append(('head_object', Key))
        if Key not in self.objects:
            raise self._missing('HeadObject', '404')
        return {'ContentLength': len(self.objects[Key])}


class _AsyncBody:
    def __init__(self, body):
        self._body = body

    async def read(self):
        return self._body.read()


class FakeAsyncS3Client(FakeS3Client):
    async def get_object(self, **kwargs):
        response = super().get_object(**kwargs)
        response['Body'] = _AsyncBody(response['Body'])
        return response

    async def head_object(self, **kwargs):
        return super().head_object(**kwargs)


def redis_getrange(value, start, end):
    """Emulate Redis GETRANGE (inclusive offsets, negative from end, clamped)."""
    n = len(value)
    if start < 0:
        start = max(n + start, 0)
    if end < 0:
        end = n + end
    end = min(end, n - 1)
    if n == 0 or start > end:
        return b''
    return value[start:end + 1]


class FakeRedis:
    def __init__(self, objects):
        self.objects = objects

    def getrange(self, key, start, end):
        return redis_getrange(self.objects.get(key, b''), start, end)

    def strlen(self, key):
        return len(self.objects.get(key, b''))

    def exists(self, key):
        return int(key in self.objects)


class FakeAsyncRedis(FakeRedis):
    async def getrange(self, *args):
        return super().getrange(*args)

    async def strlen(self, key):
        return super().strlen(key)

    async def exists(self, key):
        return super().exists(key)


class FakeResponse:
    def __init__(self, status_code, content=b'', headers=None):
        self.status_code = status_code
        self.content = content
        self.headers = {k.lower(): v for k, v in (headers or {}).items()}

    def raise_for_status(self):
        if self.status_code >= 400:
            raise httpx.HTTPError(f'status {self.status_code}')


class FakeHttpServer:
    """Serves PAYLOADS at https://example.test/<key> with RFC 9110 Range handling."""

    def __init__(self, objects, honor_range=True, head_content_length=True,
                 reject_suffix=False, total_on_416=True):
        self.objects = objects
        self.honor_range = honor_range
        self.head_content_length = head_content_length
        self.reject_suffix = reject_suffix
        self.total_on_416 = total_on_416
        self.requests = []

    def _key(self, url):
        return url.rsplit('/', 1)[1]

    def get(self, url, headers=None, follow_redirects=True):
        headers = headers or {}
        self.requests.append(('GET', url, headers))
        data = self.objects.get(self._key(url))
        if data is None:
            return FakeResponse(404)
        if 'Range' not in headers or not self.honor_range:
            return FakeResponse(200, data)
        status, a, b = parse_range(headers['Range'], len(data), self.reject_suffix)
        if status == 416:
            h = {'Content-Range': f'bytes */{len(data)}'} if self.total_on_416 else {}
            return FakeResponse(416, headers=h)
        return FakeResponse(206, data[a:b], {'Content-Range': f'bytes {a}-{b - 1}/{len(data)}'})

    def head(self, url, headers=None, follow_redirects=True):
        self.requests.append(('HEAD', url, headers or {}))
        data = self.objects.get(self._key(url))
        if data is None:
            return FakeResponse(404)
        h = {'Content-Length': str(len(data))} if self.head_content_length else {}
        return FakeResponse(200, headers=h)


def install_fake_http(monkeypatch, server):
    monkeypatch.setattr(httpx, 'get', server.get)
    monkeypatch.setattr(httpx, 'head', server.head)

    class FakeAsyncClient:
        def __init__(self, follow_redirects=True):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        async def get(self, url, headers=None):
            return server.get(url, headers)

        async def head(self, url, headers=None):
            return server.head(url, headers)

    monkeypatch.setattr(httpx, 'AsyncClient', FakeAsyncClient)


URL = 'https://example.test/'

S3_VARIANTS = {
    's3': {},
    's3_ignores_range': {'honor_range': False},
    's3_rejects_suffix': {'reject_suffix': True},
}

HTTP_VARIANTS = {
    'http': {},
    'http_ignores_range': {'honor_range': False},
    'http_rejects_suffix': {'reject_suffix': True},
    # 416 without 'bytes */N', so the size has to come from HEAD
    'http_rejects_suffix_no_total': {'reject_suffix': True, 'total_on_416': False},
}


class Idx:
    """An integer-like type that is not an int subclass (like numpy.int64)."""

    def __init__(self, value):
        self.value = value

    def __index__(self):
        return self.value


# ---------------------------------------------------------------- sync conformance

def _fill(store):
    for key, data in PAYLOADS.items():
        store.put(key, data)
    return store


def _zip_store(tmpdir, compression):
    path = f'{tmpdir}/test.zip'
    with zipfile.ZipFile(path, 'w', compression=compression) as zf:
        for key, data in PAYLOADS.items():
            zf.writestr(key, data)
    return ZipStore(path)


@pytest.fixture(params=[
    'dict', 'sqlite', 'filesystem', 'hashdir', 'safe_filesystem',
    'zip_stored', 'zip_deflated', 's3', 's3_ignores_range', 's3_rejects_suffix', 'redis',
    'http', 'http_ignores_range', 'http_rejects_suffix', 'http_rejects_suffix_no_total',
    'identity', 'readonly', 'logging', 'prefix', 'mirroring', 'caching_miss',
    'caching_hit', 'regex_routing',
])
def sync_store(request):
    kind = request.param
    with tempfile.TemporaryDirectory() as tmpdir:
        if kind == 'dict':
            yield _fill(DictStore())
        elif kind == 'sqlite':
            with SqliteStore(':memory:') as store:
                yield _fill(store)
        elif kind == 'filesystem':
            yield _fill(FilesystemStore(tmpdir))
        elif kind == 'hashdir':
            yield _fill(HashdirStore(tmpdir))
        elif kind == 'safe_filesystem':
            yield _fill(SafeFilesystemStore(tmpdir))
        elif kind in ('zip_stored', 'zip_deflated'):
            compression = zipfile.ZIP_STORED if kind == 'zip_stored' else zipfile.ZIP_DEFLATED
            with _zip_store(tmpdir, compression) as store:
                yield store
        elif kind.startswith('s3'):
            yield BucketStore('b', FakeS3Client(dict(PAYLOADS), **S3_VARIANTS[kind]))
        elif kind == 'redis':
            yield RedisStore(FakeRedis(dict(PAYLOADS)))
        elif kind.startswith('http'):
            server = FakeHttpServer(dict(PAYLOADS), **HTTP_VARIANTS[kind])
            mp = pytest.MonkeyPatch()
            install_fake_http(mp, server)
            try:
                yield PrefixStore(HttpStore(), URL)
            finally:
                mp.undo()
        elif kind == 'identity':
            yield _fill(IdentityStore(DictStore()))
        elif kind == 'readonly':
            yield ReadonlyStore(_fill(DictStore()))
        elif kind == 'logging':
            yield _fill(LoggingStore(DictStore()))
        elif kind == 'prefix':
            yield _fill(PrefixStore(DictStore(), 'pfx/'))
        elif kind == 'mirroring':
            yield MirroringStore([DictStore(), _fill(DictStore())])
        elif kind == 'caching_miss':
            yield CachingStore(_fill(DictStore()), DictStore())
        elif kind == 'caching_hit':
            yield CachingStore(DictStore(), _fill(DictStore()))
        elif kind == 'regex_routing':
            yield _fill(RegexRoutingStore(DictStore(), [('.*', KeyTransformer())]))


@pytest.mark.parametrize('key,start,end,expected', list(range_cases()))
def test_get_range_conformance(sync_store, key, start, end, expected):
    assert sync_store.get_range(key, start, end) == expected


@pytest.mark.parametrize('end', [None, 5, 0])
def test_get_range_missing_key(sync_store, end):
    with pytest.raises(KeyError):
        sync_store.get_range('missing', 0, end)
    with pytest.raises(KeyError):
        sync_store.get_range('missing', -3)


def test_size_conformance(sync_store):
    assert sync_store.size('k') == len(DATA)
    assert sync_store.size('empty') == 0
    with pytest.raises(KeyError):
        sync_store.size('missing')


def test_get_range_accepts_integer_like_offsets(sync_store):
    # e.g. numpy/Arrow integers; SQLite in particular cannot bind them as-is
    assert sync_store.get_range('k', Idx(3), Idx(7)) == DATA[3:7]
    assert sync_store.get_range('k', Idx(-3)) == DATA[-3:]


def test_get_range_rejects_negative_start_with_end(sync_store):
    with pytest.raises(ValueError):
        sync_store.get_range('k', -3, 5)


# ---------------------------------------------------------------- async conformance

async def _afill(store):
    for key, data in PAYLOADS.items():
        await store.put(key, data)
    return store


class _AsyncDictStore(ObjectStore):
    """Minimal async in-memory store, for exercising async wrappers."""

    def __init__(self):
        self.store = DictStore()

    async def get(self, key): return self.store.get(key)
    async def put(self, key, data): self.store.put(key, data)
    async def exists(self, key): return self.store.exists(key)
    async def delete(self, key): self.store.delete(key)
    async def get_range(self, key, start, end=None): return self.store.get_range(key, start, end)
    async def size(self, key): return self.store.size(key)


@pytest_asyncio.fixture(params=[
    'filesystem', 'hashdir', 'safe_filesystem', 'sqlite', 's3', 's3_ignores_range',
    's3_rejects_suffix', 'redis', 'http', 'http_ignores_range', 'http_rejects_suffix',
    'http_rejects_suffix_no_total', 'fanout', 'caching_miss', 'caching_hit',
    'prefix', 'regex_routing',
])
async def async_store(request):
    kind = request.param
    with tempfile.TemporaryDirectory() as tmpdir:
        if kind == 'filesystem':
            yield await _afill(AsyncFilesystemStore(tmpdir))
        elif kind == 'hashdir':
            yield await _afill(AsyncHashdirStore(tmpdir))
        elif kind == 'safe_filesystem':
            yield await _afill(AsyncSafeFilesystemStore(tmpdir))
        elif kind == 'sqlite':
            async with AsyncSqliteStore(':memory:') as store:
                yield await _afill(store)
        elif kind.startswith('s3'):
            yield AsyncBucketStore('b', FakeAsyncS3Client(dict(PAYLOADS), **S3_VARIANTS[kind]))
        elif kind == 'redis':
            yield AsyncRedisStore(FakeAsyncRedis(dict(PAYLOADS)))
        elif kind.startswith('http'):
            server = FakeHttpServer(dict(PAYLOADS), **HTTP_VARIANTS[kind])
            mp = pytest.MonkeyPatch()
            install_fake_http(mp, server)
            try:
                yield AsyncPrefixStore(AsyncHttpStore(), URL)
            finally:
                mp.undo()
        elif kind == 'fanout':
            yield AsyncFanoutStore([_AsyncDictStore(), await _afill(_AsyncDictStore())])
        elif kind == 'caching_miss':
            yield AsyncCachingStore(await _afill(_AsyncDictStore()), _AsyncDictStore())
        elif kind == 'caching_hit':
            yield AsyncCachingStore(_AsyncDictStore(), await _afill(_AsyncDictStore()))
        elif kind == 'prefix':
            yield await _afill(AsyncPrefixStore(_AsyncDictStore(), 'pfx/'))
        elif kind == 'regex_routing':
            yield await _afill(AsyncRegexRoutingStore(_AsyncDictStore(), [('.*', KeyTransformer())]))


@pytest.mark.asyncio
@pytest.mark.parametrize('key,start,end,expected', list(range_cases()))
async def test_async_get_range_conformance(async_store, key, start, end, expected):
    assert await async_store.get_range(key, start, end) == expected


@pytest.mark.asyncio
@pytest.mark.parametrize('end', [None, 5, 0])
async def test_async_get_range_missing_key(async_store, end):
    with pytest.raises(KeyError):
        await async_store.get_range('missing', 0, end)
    with pytest.raises(KeyError):
        await async_store.get_range('missing', -3)


@pytest.mark.asyncio
async def test_async_get_range_accepts_integer_like_offsets(async_store):
    assert await async_store.get_range('k', Idx(3), Idx(7)) == DATA[3:7]
    assert await async_store.get_range('k', Idx(-3)) == DATA[-3:]


@pytest.mark.asyncio
async def test_async_size_conformance(async_store):
    assert await async_store.size('k') == len(DATA)
    assert await async_store.size('empty') == 0
    with pytest.raises(KeyError):
        await async_store.size('missing')


# ---------------------------------------------------------------- unsupported stores

@pytest.mark.parametrize('make', [GzipStore, JsonStore, TextEncodingStore, Base64Store, WriteonlyStore])
def test_unsupported_stores_raise(make):
    store = make(_fill(DictStore()))
    with pytest.raises(NotImplementedError):
        store.get_range('k', 0, 1)
    with pytest.raises(NotImplementedError):
        store.size('k')


@pytest.mark.asyncio
async def test_async_transforming_store_raises():
    store = AsyncGzipStore(_AsyncDictStore())
    with pytest.raises(NotImplementedError):
        await store.get_range('k', 0, 1)
    with pytest.raises(NotImplementedError):
        await store.size('k')


# ---------------------------------------------------------------- store-specific behavior

def test_s3_sends_range_header():
    client = FakeS3Client(dict(PAYLOADS))
    store = BucketStore('b', client)
    store.get_range('k', 3, 7)
    store.get_range('k', -4)
    assert client.calls == [('get_object', 'k', 'bytes=3-6'), ('get_object', 'k', 'bytes=-4')]


def test_s3_empty_range_checks_existence_without_get():
    client = FakeS3Client(dict(PAYLOADS))
    store = BucketStore('b', client)
    assert store.get_range('k', 5, 5) == b''
    assert client.calls == [('head_object', 'k')]


def test_s3_rejected_suffix_retries_with_explicit_range():
    client = FakeS3Client(dict(PAYLOADS), reject_suffix=True)
    assert BucketStore('b', client).get_range('k', -4) == DATA[-4:]
    assert client.calls == [
        ('get_object', 'k', 'bytes=-4'), ('head_object', 'k'), ('get_object', 'k', 'bytes=6-9'),
    ]


def test_s3_start_past_end_does_not_retry():
    client = FakeS3Client(dict(PAYLOADS))
    assert BucketStore('b', client).get_range('k', 12) == b''
    assert client.calls == [('get_object', 'k', 'bytes=12-'), ('head_object', 'k')]


def test_s3_persistent_invalid_range_raises():
    client = FakeS3Client(dict(PAYLOADS))

    def always_416(**kwargs):
        raise botocore.exceptions.ClientError({'Error': {'Code': 'InvalidRange'}}, 'GetObject')

    client.get_object = always_416
    with pytest.raises(StoreError):
        BucketStore('b', client).get_range('k', -4)


def test_s3_other_errors_propagate():
    client = FakeS3Client(dict(PAYLOADS))

    def boom(**kwargs):
        raise botocore.exceptions.ClientError({'Error': {'Code': 'AccessDenied'}}, 'GetObject')

    client.get_object = boom
    with pytest.raises(botocore.exceptions.ClientError):
        BucketStore('b', client).get_range('k', 0, 1)


def test_http_requests_identity_encoding(monkeypatch):
    server = FakeHttpServer(dict(PAYLOADS))
    install_fake_http(monkeypatch, server)
    HttpStore().get_range(URL + 'k', 2, 4)
    method, _, headers = server.requests[-1]
    assert method == 'GET'
    assert headers == {'Range': 'bytes=2-3', 'Accept-Encoding': 'identity'}


@pytest.mark.parametrize('honor_range', [True, False])
def test_http_size_without_head_content_length(monkeypatch, honor_range):
    server = FakeHttpServer(dict(PAYLOADS), honor_range=honor_range, head_content_length=False)
    install_fake_http(monkeypatch, server)
    store = HttpStore()
    assert store.size(URL + 'k') == len(DATA)
    assert store.size(URL + 'empty') == 0  # 416 with 'bytes */0'


@pytest.mark.parametrize('total_on_416,expected_methods', [
    (True, ['GET', 'GET']),            # size taken from 'bytes */N'
    (False, ['GET', 'HEAD', 'GET']),   # size taken from HEAD
])
def test_http_rejected_suffix_retries(monkeypatch, total_on_416, expected_methods):
    server = FakeHttpServer(dict(PAYLOADS), reject_suffix=True, total_on_416=total_on_416)
    install_fake_http(monkeypatch, server)
    assert HttpStore().get_range(URL + 'k', -4) == DATA[-4:]
    assert [m for m, _, _ in server.requests] == expected_methods
    assert server.requests[-1][2]['Range'] == 'bytes=6-9'


def test_http_persistent_416_raises(monkeypatch):
    monkeypatch.setattr(httpx, 'get', lambda url, headers=None, follow_redirects=True:
                        FakeResponse(416, headers={'Content-Range': 'bytes */10'}))
    with pytest.raises(StoreError):
        HttpStore().get_range(URL + 'k', -4)


def test_http_server_error_raises_storeerror(monkeypatch):
    monkeypatch.setattr(httpx, 'get', lambda url, headers=None, follow_redirects=True: FakeResponse(500))
    with pytest.raises(StoreError):
        HttpStore().get_range(URL + 'k', 0, 1)


@pytest.mark.parametrize('key', ['d', 'd/x/y'])  # a directory; under a file
def test_filesystem_non_file_is_missing(key):
    with tempfile.TemporaryDirectory() as tmpdir:
        store = FilesystemStore(tmpdir)
        store.put('d/x', DATA)
        with pytest.raises(KeyError):
            store.size(key)
        with pytest.raises(KeyError):
            store.get_range(key, 0)


@pytest.mark.asyncio
@pytest.mark.parametrize('key', ['d', 'd/x/y'])
async def test_async_filesystem_non_file_is_missing(key):
    with tempfile.TemporaryDirectory() as tmpdir:
        import os
        os.makedirs(f'{tmpdir}/d')
        store = AsyncFilesystemStore(tmpdir)
        await store.put('d/x', DATA)
        with pytest.raises(KeyError):
            await store.size(key)
        with pytest.raises(KeyError):
            await store.get_range(key, 0)


def test_caching_store_miss_does_not_populate_cache():
    cache = DictStore()
    store = CachingStore(_fill(DictStore()), cache)
    assert store.get_range('k', 0, 3) == b'012'
    assert store.size('k') == len(DATA)
    assert not cache.exists('k')


@pytest.mark.asyncio
async def test_async_caching_store_miss_does_not_populate_cache():
    cache = _AsyncDictStore()
    store = AsyncCachingStore(await _afill(_AsyncDictStore()), cache)
    assert await store.get_range('k', 0, 3) == b'012'
    assert not await cache.exists('k')


@pytest.mark.parametrize('code', ['404', 'NoSuchKey', 'NotFound'])
def test_s3_exists_missing_codes(code):
    client = FakeS3Client(dict(PAYLOADS))

    def head_object(**kwargs):
        raise client._missing('HeadObject', code)

    client.head_object = head_object
    assert BucketStore('b', client).exists('k') is False


@pytest.mark.asyncio
@pytest.mark.parametrize('code', ['404', 'NoSuchKey', 'NotFound'])
async def test_async_s3_exists_missing_codes(code):
    client = FakeAsyncS3Client(dict(PAYLOADS))

    async def head_object(**kwargs):
        raise client._missing('HeadObject', code)

    client.head_object = head_object
    assert await AsyncBucketStore('b', client).exists('k') is False


def test_mirroring_store_skips_child_with_directory_at_key():
    # exists('k') is true on the filesystem child (a directory), but it can't
    # serve the key; the next child should
    with tempfile.TemporaryDirectory() as tmpdir:
        fs = FilesystemStore(tmpdir)
        fs.put('k/x', b'')
        store = MirroringStore([fs, _fill(DictStore())])
        assert store.get_range('k', 0, 3) == b'012'
        assert store.size('k') == len(DATA)


@pytest.mark.asyncio
async def test_fanout_store_skips_child_with_directory_at_key():
    with tempfile.TemporaryDirectory() as tmpdir:
        import os
        os.makedirs(f'{tmpdir}/k')
        store = AsyncFanoutStore([AsyncFilesystemStore(tmpdir), await _afill(_AsyncDictStore())])
        assert await store.get_range('k', 0, 3) == b'012'
        assert await store.size('k') == len(DATA)


def test_caching_store_skips_cache_with_directory_at_key():
    with tempfile.TemporaryDirectory() as tmpdir:
        cache = FilesystemStore(tmpdir)
        cache.put('k/x', b'')
        store = CachingStore(_fill(DictStore()), cache)
        assert store.get_range('k', 0, 3) == b'012'
        assert store.size('k') == len(DATA)


@pytest.mark.asyncio
async def test_async_caching_store_skips_cache_with_directory_at_key():
    with tempfile.TemporaryDirectory() as tmpdir:
        import os
        os.makedirs(f'{tmpdir}/k')
        store = AsyncCachingStore(await _afill(_AsyncDictStore()), AsyncFilesystemStore(tmpdir))
        assert await store.get_range('k', 0, 3) == b'012'
        assert await store.size('k') == len(DATA)


def test_exception_logging_store_returns_none(caplog):
    store = ExceptionLoggingStore(DictStore())
    with caplog.at_level(logging.ERROR):
        assert store.get_range('missing', 0, 1) is None
        assert store.size('missing') is None
    assert 'failed to get_range missing' in caplog.text


# ---------------------------------------------------------------- MediaStore

class _FakeSession:
    def __init__(self, payload):
        self.payload = payload

    def get(self, url):
        return _JsonResponse(self.payload)


class _JsonResponse:
    def __init__(self, payload):
        self._payload = payload

    def raise_for_status(self):
        pass

    def json(self):
        return self._payload


def _media_store(payload):
    store = MediaStore('https://media.test', token='t')
    store._session = _FakeSession(payload)
    return store


def test_mediastore_base64_get_range_and_size():
    import base64
    store = _media_store({'base64': base64.b64encode(DATA).decode()})
    assert store.get_range('k', 3, 7) == DATA[3:7]
    assert store.get_range('k', -2) == DATA[-2:]
    assert store.size('k') == len(DATA)


@pytest.mark.parametrize('start,end', RANGES)
def test_mediastore_presigned_get_range(monkeypatch, start, end):
    server = FakeHttpServer(dict(PAYLOADS))
    install_fake_http(monkeypatch, server)
    store = _media_store({'presigned_get': URL + 'k'})
    assert store.get_range('k', start, end) == DATA[start:end]
    assert store.size('k') == len(DATA)


def test_mediastore_presigned_rejected_suffix(monkeypatch):
    server = FakeHttpServer(dict(PAYLOADS), reject_suffix=True, total_on_416=False)
    install_fake_http(monkeypatch, server)
    store = _media_store({'presigned_get': URL + 'k'})
    assert store.get_range('k', -4) == DATA[-4:]


def test_mediastore_missing_key():
    store = _media_store({'error': 'not found'})
    with pytest.raises(KeyError):
        store.get_range('k', 0, 1)
    with pytest.raises(KeyError):
        store.size('k')
