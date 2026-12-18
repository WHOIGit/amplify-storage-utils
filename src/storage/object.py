from abc import ABC, abstractmethod
import operator
from io import BytesIO

"""
The ObjectStore class is an abstract base class that defines the interface for an object store.

The DictStore class is a simple implementation of an object store that stores objects in a dictionary in memory.
"""

class ObjectStore(ABC):
    """
    An abstract base class for an object store.
    
    An object store is a system for storing and retrieving byte arrays (objects) using a unique key.
    
    The key is a unique identifier for the object, and can be used to retrieve the object from the store.
    
    The object store provides methods for storing, retrieving, and deleting objects, as well as checking if an object exists in the store.
    
    The object store may also provide a method for listing the keys of all objects in the store.
    
    Stateful implementations of the object store should provide a context manager interface, allowing the store to be used in a with statement.
    """
    @abstractmethod
    def get(self, key) -> bytes:
        """ return the data associated with the key"""
        pass

    @abstractmethod
    def put(self, key, data: bytes):
        """ store the data associated with the key from the file-like object data. """
        pass

    @abstractmethod
    def exists(self, key):
        """ return True if the key exists in the store, False otherwise. """
        pass

    @abstractmethod
    def delete(self, key):
        """ delete the data associated with the key. """
        pass

    def keys(self, **kwargs):
        """" return an iterable of keys for all objects in the store.
        classes that do not support listing keys should raise a NotImplementedError

        Additional keyword arguments are implementation-specific. For example,
        BucketStore supports prefix='' for efficient S3 prefix filtering."""
        raise NotImplementedError

    def get_range(self, key, start, end=None) -> bytes:
        """ return the bytes of the object in the half-open range [start, end).

        Semantics follow Python slicing (data[start:end]):
        - end=None reads to the end of the object
        - a negative start with end=None reads the last -start bytes (a suffix range)
        - a range that extends past the end of the object is truncated; a start at
          or past the end returns b''

        A negative start combined with an explicit end, or a negative end, raises ValueError.
        Raises KeyError if the key does not exist.

        Stores for which byte ranges are not meaningful (or not implemented) raise
        NotImplementedError. Stores do not fall back to reading the whole object
        unless that is their natural implementation."""
        raise NotImplementedError

    def size(self, key) -> int:
        """ return the size of the object in bytes.

        Raises KeyError if the key does not exist.
        Stores that cannot determine size without reading the object raise NotImplementedError."""
        raise NotImplementedError


def _as_offset(value, name):
    # operator.index accepts any integer type (Python int, numpy, etc.) and
    # rejects floats and strings; bool is an int subclass but is rejected here
    if isinstance(value, bool):
        raise TypeError(f'{name} must be an integer, not bool')
    try:
        return operator.index(value)
    except TypeError:
        raise TypeError(f'{name} must be an integer, not {type(value).__name__}') from None


def check_range(start, end=None):
    """ validate get_range arguments, raising ValueError (or TypeError) if invalid.

    Returns (start, end) converted to plain Python ints (end may be None), so
    that integer types such as numpy's can be passed safely to backends. """
    start = _as_offset(start, 'start')
    if end is not None:
        end = _as_offset(end, 'end')
        if end < 0:
            raise ValueError('end must be non-negative')
        if start < 0:
            raise ValueError('a negative start (suffix range) cannot be combined with an explicit end')
    return start, end


def is_empty_range(start, end=None):
    """ True if the range [start, end) selects no bytes regardless of object size. """
    return end is not None and start >= 0 and end <= start


def slice_range(data, start, end=None):
    """ apply get_range semantics to an in-memory bytes-like object. """
    start, end = check_range(start, end)
    return data[start:end]


def resolve_range(start, end, size):
    """ resolve get_range arguments against a known object size.

    Returns (offset, length), clamped to the object, with length >= 0. """
    start, end = check_range(start, end)
    offset, stop, _ = slice(start, end).indices(size)
    return offset, max(stop - offset, 0)


def http_range_header(start, end=None):
    """ return an HTTP Range header value for get_range arguments,
    or None if the range is empty (in which case no request should be made). """
    start, end = check_range(start, end)
    if start < 0:
        return f'bytes={start}'  # e.g. 'bytes=-500' for the last 500 bytes
    if end is None:
        return f'bytes={start}-'
    if end <= start:
        return None
    return f'bytes={start}-{end - 1}'  # HTTP ranges are inclusive


def explicit_range_header(start, end, size):
    """ return an HTTP Range header with explicit first and last byte positions
    for get_range arguments resolved against a known object size, or None if
    the resolved range is empty.

    Used to retry after a backend rejects a range as not satisfiable: suffix
    and open-ended ranges are rewritten as explicit ones, and a range that
    starts past the end of the object resolves to None. """
    offset, length = resolve_range(start, end, size)
    if length == 0:
        return None
    return f'bytes={offset}-{offset + length - 1}'


class DictStore(ObjectStore):
    """
    Stores data in a dictionary in memory.
    """
    def __init__(self, objects=None):
        if objects is None:
            objects = dict()
        self.objects = objects

    def get(self, key):
        bytes = self.objects.get(key)
        if bytes is None:
            raise KeyError(key)
        return bytes

    def put(self, key, data):
        self.objects[key] = data

    def exists(self, key):
        return key in self.objects

    def delete(self, key):
        if key in self.objects:
            del self.objects[key]
        else:
            raise KeyError(key)

    def keys(self, **kwargs):
        # DictStore ignores kwargs like prefix - returns all keys
        return self.objects.keys()

    def get_range(self, key, start, end=None):
        # data is already in memory, so slicing is the natural implementation
        return slice_range(self.get(key), start, end)

    def size(self, key):
        return len(self.get(key))


class StoreError(Exception):
    """Base class for exceptions in this module."""
    pass
