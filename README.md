# Object Store

This project provides an abstraction layer for object storage systems. It defines a common interface for interacting with object stores and provides implementations for several storage backends.

## Design

### Core

The core of the project is the `ObjectStore` abstract base class defined in `object.py`. This class defines the interface that all object store implementations must adhere to. The interface includes methods for storing, retrieving, deleting, and checking the existence of objects, as well as optionally listing the keys of all objects in the store, reading byte ranges of objects, and reporting object sizes.

### Implementations

Concrete implementations of the `ObjectStore` interface are provided for various storage backends:

- In-memory dictionary (`DictStore`)
- Filesystem (`FilesystemStore`, `SafeFilesystemStore`, `HashdirStore`)
- SQLite database (`SqliteStore`)
- S3-compatible object storage (`BucketStore`) (note: only available if the optional "s3" dependencies are installed)
- Redis (`RedisStore`) (note: only available if the optional "redis" dependencies are installed)
- HTTP/HTTPS read-only access (`HttpStore`)
- Zip files (`ZipStore`)

`asyncio` based implementations are available for most backends: `AsyncFilesystemStore`, `AsyncSafeFilesystemStore`, `AsyncHashdirStore`, `AsyncSqliteStore`, `AsyncBucketStore`, `AsyncRedisStore`, `AsyncHttpStore`.

### Utilities

The `storage.utils` module provides utilities for working with more complex store setups, including:

- Multi-store setups
  - `MirroringStore` which replicates operations across a set of child stores
  - `CachingStore` in which a faster store can be used as a cache for a slower store
  - `RegexRoutingStore` which selects a key transformer based on regex matching
- `ReadonlyStore` to create a store without put or delete functionality
- `WriteonlyStore` to create a store without get, exists, or key listing functionality
- `NotifyingStore` to set handlers that run on changes and/or put calls
- `LoggingStore` to create a store with a logger
- `ExceptionLoggingStore` to create a store that logs any exceptions encountered
- Data transformation stores
  - `TextEncodingStore` that encodes and decodes data as text via a specified encoding
  - `GzipStore` that stores data with gzip compression
  - `BufferStore` that provides a buffer interface for a backing store
  - `Base64Store` that encodes and decodes data as base64
  - `JsonStore` that serializes and deserializes JSON-compatible Python objects
- Key transforming stores
  - `KeyValidatingStore` that validates keys using a given validator
  - `RegexValidatingStore`, that uses Regex to validate keys
  - `UrlValidatingStore` that validates keys as URLs
  - `PrefixStore` that prefixes keys with a given prefix
  - `HashPrefixStore` that hashes each key and adds the hash as a prefix
  - `UrlEncodingStore` that handles URL encoding and decoding of keys while preserving hierarchical structure
- Utility functions including: 
  - `sync_stores` for making two stores' contents identical
  - `copy_store` for copying a store into another
  - `clear_store` for removing all store data

`asyncio` versions of all utilities are provided in the `aioutils` module. The async equivalent of `MirroringStore` is `AsyncFanoutStore`; all others follow the `Async` prefix convention (`AsyncCachingStore`, `AsyncRegexRoutingStore`, `AsyncGzipStore`, `AsyncPrefixStore`, etc.).

## Usage

To use an object store, first create an instance of the desired implementation class. For example, to use the `FilesystemStore`:

```python
from storage.fs import FilesystemStore

store = FilesystemStore('/path/to/storage/directory')
```

Then, you can use the instance to interact with the object store:

```python
# Retrieve an object
data = store.get('my_object_key')

# Check if an object exists
exists = store.exists('my_object_key')

# Store an object (if supported by the implementation)
store.put('my_object_key', b'my object data')

# Delete an object (if supported by the implementation)
store.delete('my_object_key')

# List all object keys (if supported by the implementation)
keys = list(store.keys())

# For S3 stores, store.keys() returns a Generator to support S3 pagination. 
# To list all object keys
keys = []
for key in store.keys():
  keys.append(key)
```

### Byte ranges and sizes

Stores that support it can read part of an object with `get_range(key, start, end=None)`, which returns the bytes in the half-open range `[start, end)`, following Python slice semantics (`data[start:end]`), and report an object's size in bytes with `size(key)`:

```python
header = store.get_range('my_object_key', 0, 1024)  # first 1024 bytes
rest = store.get_range('my_object_key', 1024)        # from offset 1024 to the end
footer = store.get_range('my_object_key', -8)        # last 8 bytes (suffix range)
n = store.size('my_object_key')
```

- A range that extends past the end of the object is truncated, and a `start` at or past the end returns `b''`; bounds never raise errors.
- A negative `start` (suffix range) cannot be combined with an explicit `end`, and `end` cannot be negative: both raise `ValueError`.
- Both methods raise `KeyError` if the key does not exist.

Only the requested bytes are read where the backend supports it: S3 and HTTP use a `Range` request (a suffix range is a single request), filesystem stores seek, Redis uses `GETRANGE`/`STRLEN` and SQLite uses `substr()`/`length()`. `DictStore` slices the in-memory object; `ZipStore` seeks within the entry (which decompresses up to the offset for compressed entries). If an HTTP server or S3 endpoint ignores the `Range` header and returns the whole object, the range is applied to the response. If a server answers with 416 (range not satisfiable), the store resolves the range against the object's size: a range starting past the end returns `b''`, and otherwise (e.g. a backend that rejects suffix ranges) it retries once with an explicit byte range. Offsets may be any integer type, such as numpy integers.

Pass-through and key-transforming wrappers (`IdentityStore`, `ReadonlyStore`, `LoggingStore`, `PrefixStore`, `RegexRoutingStore`, etc.) support both methods if their backing store does. `MirroringStore`/`AsyncFanoutStore` read from the first child that has the key. `CachingStore`/`AsyncCachingStore` read from the cache if the key is cached, and otherwise read the range from the main store without populating the cache.

Stores where byte offsets are not meaningful, namely the data-transforming stores (`GzipStore`, `JsonStore`, `Base64Store`, etc.) and `WriteonlyStore`, raise `NotImplementedError`, as does any store that does not implement these methods. No store silently falls back to reading a whole object unless slicing in memory is its natural implementation.

Some implementations, such as `SqliteStore` and `ZipStore`, are stateful and should be used as context managers:

```python
from storage.db import SqliteStore

with SqliteStore('/path/to/db.sqlite') as store:
    store.put('my_object_key', b'my object data')
    data = store.get('my_object_key')
```

For S3 stores, create/manage the S3 client outside the store and inject it.

```python
import boto3
from storage.s3 import BucketStore

client = boto3.client(
    "s3",
    endpoint_url="http://endpoint",
    aws_access_key_id="X",
    aws_secret_access_key="Y",
)

store = BucketStore("bucket-name", client)
store.put("my_object_key", b"my object data")
data = store.get("my_object_key")
```

The `AsyncBucketStore` class provides an asynchronous interface for S3-compatible object storage. It can be used with the asyncio library (note: this requires installing the optional "s3" imports).

**Note:** the async S3 store does not manage the S3 client lifecycle; create/manage the client outside the store and inject it.

```python
import asyncio
from aiobotocore.session import get_session
from storage.s3 import AsyncBucketStore

async def main():
    session = get_session()
    async with session.create_client(
        "s3",
        endpoint_url="http://endpoint",
        aws_access_key_id="X",
        aws_secret_access_key="Y",
    ) as client:
        store = AsyncBucketStore(bucket_name="bucket-name", client=client)

        await store.put("my_object_key", b"my object data")
        data = await store.get("my_object_key")

        url = store.presigned_get("my_object_key")

asyncio.run(main())
```

### RegexRoutingStore

`RegexRoutingStore` (and its async counterpart `AsyncRegexRoutingStore`) wraps a backing store and selects a `KeyTransformer` based on regex matching of the incoming key. Routes are checked in order and the first matching regex wins.

```python
from storage.object import DictStore
from storage.utils import RegexRoutingStore, PrefixKeyTransformer

store = DictStore()
router = RegexRoutingStore(store, [
    (r'\.jpg$', PrefixKeyTransformer('jpeg/')),
    (r'\.png$', PrefixKeyTransformer('png/')),
])

router.put('photo.jpg', image_bytes)   # stored as 'jpeg/photo.jpg'
router.put('icon.png', icon_bytes)     # stored as 'png/icon.png'
data = router.get('photo.jpg')
```

Routes can also be added incrementally with `add_route`:

```python
router = RegexRoutingStore(store)
router.add_route(r'^images/', PrefixKeyTransformer('img/'))
router.add_route(r'^docs/', PrefixKeyTransformer('doc/'))
```

## YAML configuration

### Writing the configuration

As an alternative to using Python to define your store configurations, you can also use YAML to create a configuration schema. 

Config files must define each store under "stores".

Each store must have a type, specifiying the store class. If the store is a decorator, it must have a "base" parameter specifiying the name of the store that it will decorate. 

```
stores:
  store1:
    type: DictStore

  readonly_store:
    type: ReadonlyStore
    base: store1

main: readonly_store
```

Config files must have a "main" parameter specifying the name of the store that will be built by default for the file.

If the store has initialization parameters, they may be specified by the "config" parameter.

**Note:** `AsyncBucketStore` requires an injected async S3 client, so it typically cannot be fully constructed from YAML alone without a custom store/factory that creates the client.

```yaml
  # Example: AsyncBucketStore needs a client injected; use Python or a custom registered store
  # to create the aiobotocore client and pass it in.
  async_store:
    type: AsyncBucketStore
    config:
      # bucket_name is used by the store
      bucket_name: test-bucket
```

CachingStores and their async equivalent have two specified bases:

```
  caching_store:
    type: CachingStore
    base:
      main_store: hash_prefix_store
      cache_store: backup_store
```

MirroringStores and their async equivalent have a list of base stores:

```
  mirror_store:
    type: MirroringStore
    base:
      - caching_store
      - text_encoding_store
```

To use environmental variables, specify them with the syntax ${variable}. To add a default value that's used when the environment variable is absent, use the syntax ${variable:-defaultval}. For example:
```
    config:
      endpoint_url: http://test
      s3_access_key: ${S3_ACCESS_KEY}
      s3_secret_key: ${S3_SECRET_KEY}
      bucket_name: ${BUCKET_NAME:-defaultbucket}
```

### Loading the configuration

To build the stores from the configuration, use the `StoreFactory` class:

```
from storage.config_builder import StoreFactory

store_factory = StoreFactory('example.yaml')
store = store_factory.build()
```
The returned `store` object will be the store defined in the config by the "main" tag.

### Custom stores

You can register custom store classes to use in YAML configs with the `@register_store` decorator:

```python
from storage.config_builder import register_store
from storage.object import ObjectStore

@register_store
class MyCustomStore(ObjectStore):
    def __init__(self, custom_param, store):
        self.custom_param = custom_param
        self.store = store

    def get(self, key):
        # Custom logic here
        return self.store.get(key)
```

Then reference it in your YAML config:

```yaml
stores:
  base_store:
    type: DictStore

  custom_store:
    type: MyCustomStore
    config:
      custom_param: value
    base: base_store

main: custom_store
```
