import httpx

from .object import StoreError, explicit_range_header, http_range_header, slice_range


# ask for the unencoded representation, so that byte offsets and
# Content-Length refer to the object's bytes rather than a compressed encoding
IDENTITY_ENCODING = {'Accept-Encoding': 'identity'}

# a one-byte range request used to learn an object's size from Content-Range
# when HEAD is unavailable or does not report Content-Length
SIZE_PROBE_HEADERS = {'Range': 'bytes=0-0', **IDENTITY_ENCODING}


def range_headers(header):
    return {'Range': header, **IDENTITY_ENCODING}


def _raise_for_status(response, key):
    try:
        response.raise_for_status()
    except Exception as e:
        raise StoreError(f"HTTP error occurred: {response.status_code}") from e
    raise StoreError(f"unexpected HTTP status {response.status_code} for key {key}")


class RangeNotSatisfiable(StoreError):
    """ a server responded 416 to a ranged GET. size is the object's size
    from the response's Content-Range ('bytes */N'), if it reported one. """

    def __init__(self, key, size=None):
        super().__init__(f"range not satisfiable for key {key}")
        self.size = size


def content_range_total(response):
    """ the total size from a Content-Range header ('bytes a-b/N' or 'bytes */N'), or None """
    total = response.headers.get('content-range', '').rpartition('/')[2]
    return int(total) if total.isdigit() else None


def range_response_data(response, key, start, end):
    """ interpret the response to a ranged GET according to get_range semantics.
    Raises RangeNotSatisfiable on a 416. """
    status = response.status_code
    if status == 206:
        return response.content
    if status == 200:  # server ignored the Range header and sent the whole object
        return slice_range(response.content, start, end)
    if status == 404:
        raise KeyError(key)
    if status == 416:
        raise RangeNotSatisfiable(key, content_range_total(response))
    _raise_for_status(response, key)


def get_range_with_retry(get, get_size, key, header, start, end):
    """ perform a ranged GET via get(range_header) -> response.

    A 416 means either the range starts past the end of the object (the result
    is b''), or the server rejected the form of the range (e.g. a suffix range).
    So on a 416, resolve the range against the object's size and retry once with
    an explicit range. get_size() is called only if the 416 did not report the size. """
    try:
        return range_response_data(get(header), key, start, end)
    except RangeNotSatisfiable as e:
        size = e.size if e.size is not None else get_size()
    retry_header = explicit_range_header(start, end, size)
    if retry_header is None:
        return b''
    try:
        return range_response_data(get(retry_header), key, start, end)
    except RangeNotSatisfiable:
        raise StoreError(f"range {retry_header} not satisfiable for key {key}") from None


def head_response_size(response, key):
    """ return the size from a HEAD response, or None if it does not say """
    if response.status_code == 404:
        raise KeyError(key)
    if response.status_code == 200 and 'content-length' in response.headers:
        return int(response.headers['content-length'])
    return None


def size_probe_response_size(response, key):
    """ return the size from the response to a SIZE_PROBE_HEADERS GET """
    status = response.status_code
    if status in (206, 416):  # Content-Range is 'bytes 0-0/N' or 'bytes */N'
        total = content_range_total(response)
        if total is not None:
            return total
        raise StoreError(f"cannot determine size of {key}: no total in Content-Range")
    if status == 200:  # server ignored the Range header and sent the whole object
        return len(response.content)
    if status == 404:
        raise KeyError(key)
    _raise_for_status(response, key)


class HttpStore:

    def __init__(self, follow_redirects=True):
        self._follow_redirects = follow_redirects

    def get(self, key):
        try:
            response = httpx.get(key, follow_redirects=self._follow_redirects)
        except Exception as e:
            raise StoreError(f"HTTP request failed for key {key}") from e
        if response.status_code == 200:
            return response.content
        if response.status_code == 404:
            raise KeyError(key)
        try:
            response.raise_for_status()
        except Exception as e:
            raise StoreError(f"HTTP error occurred: {response.status_code}") from e
    
    def put(self, key, data):
        raise NotImplementedError("HttpStore does not support put operation.")
    
    def exists(self, key):
        """attempts HEAD, if that 404s, tries GET as fallback"""
        try:
            response = httpx.head(key, follow_redirects=self._follow_redirects)
        except Exception as e:
            raise StoreError(f"HTTP request failed for key {key}") from e
        status = response.status_code
        if status == 200:
            return True
        elif status == 405:  # Method Not Allowed
            try:
                response = httpx.get(key, follow_redirects=self._follow_redirects)
            except Exception as e:
                raise StoreError(f"HTTP request failed for key {key}") from e
            return response.status_code == 200
        return False
    
    def delete(self, key):
        raise NotImplementedError("HttpStore does not support delete operation.")
    
    def keys(self, **kwargs):
        raise NotImplementedError("HttpStore does not support listing keys.")

    def _request(self, method, key, headers):
        try:
            return method(key, headers=headers, follow_redirects=self._follow_redirects)
        except Exception as e:
            raise StoreError(f"HTTP request failed for key {key}") from e

    def get_range(self, key, start, end=None):
        header = http_range_header(start, end)
        if header is None:  # empty range: no bytes to fetch, but the key must exist
            if not self.exists(key):
                raise KeyError(key)
            return b''
        return get_range_with_retry(
            lambda h: self._request(httpx.get, key, range_headers(h)),
            lambda: self.size(key),
            key, header, start, end,
        )

    def size(self, key):
        """uses HEAD's Content-Length if available, otherwise a one-byte range request"""
        size = head_response_size(self._request(httpx.head, key, IDENTITY_ENCODING), key)
        if size is not None:
            return size
        return size_probe_response_size(self._request(httpx.get, key, SIZE_PROBE_HEADERS), key)
    

class AsyncHttpStore:
    
    def __init__(self, follow_redirects=True):
        self._follow_redirects = follow_redirects

    async def get(self, key):
        async with httpx.AsyncClient(follow_redirects=self._follow_redirects) as client:
            try:
                response = await client.get(key)
                if response.status_code == 200:
                    return await response.aread()
                if response.status_code == 404:
                    raise KeyError(key)
                try:
                    response.raise_for_status()
                except Exception as e:
                    raise StoreError(f"HTTP error occurred: {response.status_code}") from e
            except KeyError:
                raise
            except Exception as e:
                raise StoreError(f"HTTP request failed for key {key}") from e
            
    async def put(self, key, data):
        raise NotImplementedError("AsyncHttpStore does not support put operation.")
    
    async def exists(self, key):
        """attempts HEAD, if that 404s, tries GET as fallback"""
        async with httpx.AsyncClient(follow_redirects=self._follow_redirects) as client:
            try:
                response = await client.head(key)
                status = response.status_code
                if status == 200:
                    return True
                elif status == 405:  # Method Not Allowed
                    try:
                        get_response = await client.get(key)
                        return get_response.status_code == 200
                    except Exception as e:
                        raise StoreError(f"HTTP request failed for key {key}") from e
                return False
            except Exception as e:
                raise StoreError(f"HTTP request failed for key {key}") from e
            
    async def delete(self, key):
        raise NotImplementedError("AsyncHttpStore does not support delete operation.")
    
    async def keys(self, **kwargs):
        raise NotImplementedError("AsyncHttpStore does not support listing keys.")

    async def get_range(self, key, start, end=None):
        header = http_range_header(start, end)
        if header is None:  # empty range: no bytes to fetch, but the key must exist
            if not await self.exists(key):
                raise KeyError(key)
            return b''
        try:
            return range_response_data(await self._ranged_get(key, header), key, start, end)
        except RangeNotSatisfiable as e:
            size = e.size if e.size is not None else await self.size(key)
        retry_header = explicit_range_header(start, end, size)
        if retry_header is None:
            return b''
        try:
            return range_response_data(await self._ranged_get(key, retry_header), key, start, end)
        except RangeNotSatisfiable:
            raise StoreError(f"range {retry_header} not satisfiable for key {key}") from None

    async def _ranged_get(self, key, header):
        async with httpx.AsyncClient(follow_redirects=self._follow_redirects) as client:
            try:
                return await client.get(key, headers=range_headers(header))
            except Exception as e:
                raise StoreError(f"HTTP request failed for key {key}") from e

    async def size(self, key):
        """uses HEAD's Content-Length if available, otherwise a one-byte range request"""
        async with httpx.AsyncClient(follow_redirects=self._follow_redirects) as client:
            try:
                size = head_response_size(await client.head(key, headers=IDENTITY_ENCODING), key)
                if size is not None:
                    return size
                response = await client.get(key, headers=SIZE_PROBE_HEADERS)
            except (KeyError, StoreError):
                raise
            except Exception as e:
                raise StoreError(f"HTTP request failed for key {key}") from e
        return size_probe_response_size(response, key)
