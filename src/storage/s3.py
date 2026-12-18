import boto3
import botocore
import aiobotocore
from aiobotocore.session import get_session

from .object import ObjectStore, StoreError, explicit_range_header, http_range_header, slice_range

_MISSING_CODES = ('404', 'NoSuchKey', 'NotFound')
_INVALID_RANGE_CODES = ('416', 'InvalidRange')


def _error_code(e):
    return e.response.get('Error', {}).get('Code')


def _range_body(response, body, start, end):
    # a 206 response carries ContentRange; if a server ignored the Range
    # header and returned the whole object, apply the range ourselves
    if 'ContentRange' in response:
        return body
    return slice_range(body, start, end)


class BucketStore(ObjectStore):
    def __init__(self, bucket_name, client=None):
        self.s3_client = client
        self.bucket_name = bucket_name

    def set_client(self, client):
        """Inject an S3 client instance."""
        self.s3_client = client

    def put(self, key, data):
        self.s3_client.put_object(
            Bucket=self.bucket_name,
            Key=key,
            Body=data
        )
        return True
    
    def get(self, key):
        response = self.s3_client.get_object(
            Bucket=self.bucket_name,
            Key=key
        )
        file_contents = response['Body'].read()
        return file_contents
    
    def exists(self, key):
        try:
            self.s3_client.head_object(
                Bucket=self.bucket_name,
                Key=key
            )
            return True
        except botocore.exceptions.ClientError as e:
            error_code = e.response['Error']['Code']
            if error_code == '404' or error_code == 'NoSuchKey':
                return False
            else:
                raise

    def delete(self, key):
        self.s3_client.delete_object(
            Bucket=self.bucket_name,
            Key=key
        )
        return True
    
    def keys(self, prefix=''):
        paginator = self.s3_client.get_paginator('list_objects_v2')
        page_iterator = paginator.paginate(Bucket=self.bucket_name, Prefix=prefix)
        for page in page_iterator:
            for obj in page.get('Contents', []):
                yield obj['Key']

    def _get_object_range(self, key, header):
        """ GET a byte range; returns None if S3 reports the range as not satisfiable """
        try:
            return self.s3_client.get_object(
                Bucket=self.bucket_name,
                Key=key,
                Range=header
            )
        except botocore.exceptions.ClientError as e:
            code = _error_code(e)
            if code in _MISSING_CODES:
                raise KeyError(key) from e
            if code in _INVALID_RANGE_CODES:
                return None
            raise

    def get_range(self, key, start, end=None):
        header = http_range_header(start, end)
        if header is None:  # empty range: no bytes to fetch, but the key must exist
            if not self.exists(key):
                raise KeyError(key)
            return b''
        response = self._get_object_range(key, header)
        if response is None:
            # not satisfiable: either the range starts past the end of the object
            # (the result is b''), or the backend rejected the form of the range
            # (e.g. a suffix range); resolve it against the size and retry once
            retry_header = explicit_range_header(start, end, self.size(key))
            if retry_header is None:
                return b''
            response = self._get_object_range(key, retry_header)
            if response is None:
                raise StoreError(f'range {retry_header} not satisfiable for {key}')
        return _range_body(response, response['Body'].read(), start, end)

    def size(self, key):
        try:
            response = self.s3_client.head_object(
                Bucket=self.bucket_name,
                Key=key
            )
        except botocore.exceptions.ClientError as e:
            if _error_code(e) in _MISSING_CODES:
                raise KeyError(key) from e
            raise
        return response['ContentLength']
    
    def presigned_put(self, key, expiry=3600):
        return self.s3_client.generate_presigned_url('put_object',
            Params={'Key':key, 'Bucket':self.bucket_name}, ExpiresIn=expiry
        )

    def presigned_get(self, key, expiry=3600):
        return self.s3_client.generate_presigned_url('get_object',
            Params={'Key':key, 'Bucket':self.bucket_name}, ExpiresIn=expiry
        )

class AsyncBucketStore(ObjectStore):
    
    def __init__(self, bucket_name, client=None):
        self.s3_client = client
        self.bucket_name = bucket_name

    def set_client(self, client):
        """Inject an async S3 client instance."""
        self.s3_client = client

    async def put(self, key, data):
        await self.s3_client.put_object(
            Bucket=self.bucket_name,
            Key=key,
            Body=data
        )
        return True
    
    async def get(self, key):
        response = await self.s3_client.get_object(
            Bucket=self.bucket_name,
            Key=key
        )
        file_contents = await response['Body'].read()
        return file_contents
    
    async def exists(self, key):
        try:
            await self.s3_client.head_object(
                Bucket=self.bucket_name,
                Key=key
            )
            return True
        except botocore.exceptions.ClientError as e:
            error_code = e.response['Error']['Code']
            if error_code == '404' or error_code == 'NoSuchKey':
                return False
            else:
                raise

    async def delete(self, key):
        response = await self.s3_client.delete_object(
            Bucket=self.bucket_name,
            Key=key
        )
        return True
    
    async def keys(self, prefix=''):
        paginator = self.s3_client.get_paginator('list_objects_v2')
        async for page in paginator.paginate(Bucket=self.bucket_name, Prefix=prefix):
            for obj in page.get('Contents', []):
                yield obj['Key']

    async def _get_object_range(self, key, header):
        """ GET a byte range; returns None if S3 reports the range as not satisfiable """
        try:
            return await self.s3_client.get_object(
                Bucket=self.bucket_name,
                Key=key,
                Range=header
            )
        except botocore.exceptions.ClientError as e:
            code = _error_code(e)
            if code in _MISSING_CODES:
                raise KeyError(key) from e
            if code in _INVALID_RANGE_CODES:
                return None
            raise

    async def get_range(self, key, start, end=None):
        header = http_range_header(start, end)
        if header is None:  # empty range: no bytes to fetch, but the key must exist
            if not await self.exists(key):
                raise KeyError(key)
            return b''
        response = await self._get_object_range(key, header)
        if response is None:
            # not satisfiable: either the range starts past the end of the object
            # (the result is b''), or the backend rejected the form of the range
            # (e.g. a suffix range); resolve it against the size and retry once
            retry_header = explicit_range_header(start, end, await self.size(key))
            if retry_header is None:
                return b''
            response = await self._get_object_range(key, retry_header)
            if response is None:
                raise StoreError(f'range {retry_header} not satisfiable for {key}')
        return _range_body(response, await response['Body'].read(), start, end)

    async def size(self, key):
        try:
            response = await self.s3_client.head_object(
                Bucket=self.bucket_name,
                Key=key
            )
        except botocore.exceptions.ClientError as e:
            if _error_code(e) in _MISSING_CODES:
                raise KeyError(key) from e
            raise
        return response['ContentLength']
    
    def presigned_put(self, key, expiry=3600):
        return self.s3_client.generate_presigned_url(
            'put_object',
            Params={'Key': key, 'Bucket': self.bucket_name},
            ExpiresIn=expiry,
        )

    def presigned_get(self, key, expiry=3600):
        return self.s3_client.generate_presigned_url(
            'get_object',
            Params={'Key': key, 'Bucket': self.bucket_name},
            ExpiresIn=expiry,
        )
