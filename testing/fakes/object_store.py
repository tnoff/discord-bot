'''
A small S3-compatible server, so a test can run a pod's real object-store calls over the real `s3_client`.

The pods' tests replace `s3_client` with a mock, so the CLIENT spans the library opens around each call
(`s3_client.get_file_async`, `s3_client.upload_file_async`, ...) never happened in any test and the manifests, which
are collected from the tests, did not list them. A test that points the library at this server instead sees the
real spans. Path-style addressing (`/<bucket>/<key>`), objects in memory, no signature checking, and one condition,
`If-None-Match: *` (a write over an existing object answers 412): what a pod's own tests care about is which call it
made, and `calls` records that.
'''
import hashlib
from datetime import datetime, timezone
from email.utils import format_datetime
from xml.sax.saxutils import escape

from aiohttp import web
from aiohttp.test_utils import TestServer


class StubObjectStore:
    '''An aiohttp server holding objects in memory; `calls` is every (method, bucket, key) it answered.'''

    def __init__(self, objects: dict[tuple[str, str], bytes] | None = None):
        self.objects: dict[tuple[str, str], bytes] = dict(objects or {})
        #: When each object was last written, which a listing reports and a test may set to age one
        self.modified: dict[tuple[str, str], datetime] = {key: datetime.now(timezone.utc) for key in self.objects}
        self.calls: list[tuple[str, str, str]] = []
        app = web.Application()
        app.router.add_route('*', '/{bucket}', self._bucket)
        app.router.add_route('*', '/{bucket}/{key:.+}', self._object)
        self._server = TestServer(app)

    @property
    def url(self) -> str:
        '''The store's endpoint, which is what `AWS_ENDPOINT_URL_S3` is set to.'''
        return str(self._server.make_url('')).rstrip('/')

    def configure(self, monkeypatch) -> None:
        '''Point `s3_client.config_from_env` at this store, with credentials that are good for nothing else.'''
        monkeypatch.setenv('S3_BACKEND', 's3')
        monkeypatch.setenv('AWS_ENDPOINT_URL_S3', self.url)
        monkeypatch.setenv('AWS_ACCESS_KEY_ID', 'test-key')
        monkeypatch.setenv('AWS_SECRET_ACCESS_KEY', 'test-secret')

    def _headers(self, name: tuple[str, str]) -> dict[str, str]:
        data = self.objects[name]
        return {'ETag': f'"{hashlib.md5(data, usedforsecurity=False).hexdigest()}"',
                'Last-Modified': format_datetime(self.modified[name], usegmt=True)}

    async def _object(self, request: web.Request) -> web.Response:
        bucket, key = request.match_info['bucket'], request.match_info['key']
        self.calls.append((request.method, bucket, key))
        name = (bucket, key)
        if request.method == 'PUT':
            if request.headers.get('If-None-Match') == '*' and name in self.objects:
                return web.Response(status=412, text='<Error><Code>PreconditionFailed</Code></Error>',
                                    content_type='application/xml')
            self.objects[name] = await request.read()
            self.modified[name] = datetime.now(timezone.utc)
            return web.Response(headers=self._headers(name))
        if request.method == 'DELETE':
            self.objects.pop(name, None)
            self.modified.pop(name, None)
            return web.Response(status=204)
        if name not in self.objects:
            return web.Response(status=404, text='<Error><Code>NoSuchKey</Code></Error>', content_type='application/xml')
        # aiohttp answers a HEAD with the body's length and no body
        return web.Response(body=self.objects[name], headers=self._headers(name))

    async def _bucket(self, request: web.Request) -> web.Response:
        bucket, prefix = request.match_info['bucket'], request.query.get('prefix', '')
        self.calls.append((request.method, bucket, ''))
        contents = ''.join(
            f'<Contents><Key>{escape(key)}</Key>'
            f'<LastModified>{self.modified[(name, key)].strftime("%Y-%m-%dT%H:%M:%S.000Z")}</LastModified>'
            f'<Size>{len(data)}</Size><ETag>{self._headers((name, key))["ETag"]}</ETag></Contents>'
            for (name, key), data in sorted(self.objects.items()) if name == bucket and key.startswith(prefix))
        return web.Response(text=f'<ListBucketResult><IsTruncated>false</IsTruncated>{contents}</ListBucketResult>',
                            content_type='application/xml')

    async def __aenter__(self) -> 'StubObjectStore':
        await self._server.start_server()
        return self

    async def __aexit__(self, *_exc) -> None:
        await self._server.close()
