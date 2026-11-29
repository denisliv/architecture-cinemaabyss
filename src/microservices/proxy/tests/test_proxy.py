from __future__ import annotations

import gzip
import socket
from contextlib import AsyncExitStack
from http import HTTPStatus
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import unquote

import httpx
import pytest
from pydantic import ValidationError

from app import forwarding
from app.forwarding import make_client, select_destination
from app.main import create_app

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable


@pytest.mark.parametrize(
    'case',
    [
        ('GET', '/api/movies', True, 0, 0, 'monolith'),
        ('GET', '/api/movies', True, 100, 99, 'movies-service'),
        ('GET', '/api/movies', True, 50, 49, 'movies-service'),
        ('GET', '/api/movies', True, 50, 50, 'monolith'),
        ('GET', '/api/movies', False, 0, 99, 'movies-service'),
        ('GET', '/api/movies/42', True, 100, 99, 'movies-service'),
        ('GET', '/api/movies/health', True, 0, 0, 'movies-service'),
        ('POST', '/api/movies/health', True, 0, 0, 'monolith'),
        ('get', '/api/movies/health', True, 0, 0, 'monolith'),
        ('GET', '/api/events', True, 0, 0, 'events-service'),
        ('GET', '/api/events/health', True, 0, 0, 'events-service'),
        ('GET', '/api/events/movie', False, 100, 99, 'events-service'),
        ('GET', '/api/users', True, 100, 0, 'monolith'),
        ('GET', '/api/payments', False, 100, 0, 'monolith'),
        ('GET', '/api/subscriptions', True, 100, 0, 'monolith'),
        ('GET', '/api/moviessomething', False, 100, 0, 'monolith'),
        ('GET', '/api/movies-extra/42', True, 100, 0, 'monolith'),
        ('GET', '/api/events-extra', True, 100, 0, 'monolith'),
    ],
)
def test_selects_the_upstream_by_domain_and_migration_share(case: tuple[str, str, bool, int, int, str]) -> None:
    method, path, gradual, percent, draw, destination = case
    segments = tuple(segment.encode('ascii') for segment in path.split('/')[1:])
    assert select_destination(segments, method, gradual=gradual, percent=percent, draw=draw) == destination


@pytest.fixture(autouse=True)
def configure_upstreams(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(Path(__file__).parent)
    monkeypatch.setenv('MONOLITH_URL', 'http://monolith:8080')
    monkeypatch.setenv('MOVIES_SERVICE_URL', 'http://movies-service:8081')
    monkeypatch.setenv('EVENTS_SERVICE_URL', 'http://events-service:8082')
    monkeypatch.setenv('GRADUAL_MIGRATION', 'false')
    monkeypatch.setenv('MOVIES_MIGRATION_PERCENT', '0')
    monkeypatch.setenv('PORT', '8000')


type UpstreamHandler = Callable[[httpx.Request], httpx.Response]
type ClientFactory = Callable[[UpstreamHandler], Awaitable[httpx.AsyncClient]]


@pytest.fixture
async def client_factory() -> AsyncIterator[ClientFactory]:
    async with AsyncExitStack() as stack:

        async def connect(handler: UpstreamHandler) -> httpx.AsyncClient:
            app = create_app(transport=httpx.MockTransport(handler))
            await stack.enter_async_context(app.router.lifespan_context(app))
            transport = httpx.ASGITransport(app=app)
            return await stack.enter_async_context(httpx.AsyncClient(transport=transport, base_url='http://proxy'))

        yield connect


async def test_proxy_health_is_local(client_factory) -> None:
    def upstream(_request: httpx.Request) -> httpx.Response:
        pytest.fail('Proxy health must not call an upstream')

    client = await client_factory(upstream)
    response = await client.get('/health')

    assert response.status_code == HTTPStatus.OK
    assert response.headers['content-type'].startswith('text/plain')
    assert response.content == b'Strangler Fig Proxy is healthy'


async def test_preserves_post_and_rebuilds_transport_headers(client_factory, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level('INFO')
    requests = []

    def upstream(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(
            HTTPStatus.CREATED,
            stream=httpx.ByteStream(b'created'),
            headers=[
                ('content-type', 'application/octet-stream'),
                ('set-cookie', 'first=1'),
                ('set-cookie', 'second=2'),
                ('connection', 'x-drop'),
                ('connection', 'x-also-drop'),
                ('x-drop', 'outgoing'),
                ('x-also-drop', 'outgoing'),
                ('keep-alive', 'timeout=5'),
            ],
        )

    client = await client_factory(upstream)
    response = await client.post(
        '/api/movies/a%2fb?id=11&id=22&q=private%2BX',
        content=b'\x00\xff',
        headers=[
            ('content-type', 'application/octet-stream'),
            ('x-repeat', 'first'),
            ('x-repeat', 'second'),
            ('connection', 'keep-alive, X-Drop'),
            ('connection', 'x-also-drop'),
            ('x-drop', 'incoming'),
            ('x-also-drop', 'incoming'),
            ('keep-alive', 'timeout=5'),
            ('host', 'ignored.example'),
        ],
    )

    assert len(requests) == 1
    request = requests[0]
    assert request.method == 'POST'
    assert request.extensions.get('target', request.url.raw_path) == b'/api/movies/a%2fb?id=11&id=22&q=private%2BX'
    assert request.content == b'\x00\xff'
    assert request.headers['host'] == 'movies-service:8081'
    assert request.headers['content-type'] == 'application/octet-stream'
    assert request.headers['content-length'] == '2'
    assert request.headers.get_list('x-repeat') == ['first', 'second']
    for header in ('connection', 'keep-alive', 'x-drop', 'x-also-drop'):
        assert header not in request.headers
        assert header not in response.headers
    assert response.status_code == HTTPStatus.CREATED
    assert response.content == b'created'
    assert response.headers['content-type'] == 'application/octet-stream'
    assert response.headers.get_list('set-cookie') == ['first=1', 'second=2']
    assert 'method=POST domain=movies destination=movies-service' in caplog.messages
    assert 'private' not in caplog.text


@pytest.mark.parametrize('status_code', [HTTPStatus.FOUND, HTTPStatus.NOT_FOUND, HTTPStatus.SERVICE_UNAVAILABLE])
async def test_preserves_upstream_status_without_following_redirects(client_factory, status_code: int) -> None:
    def upstream(request: httpx.Request) -> httpx.Response:
        assert request.method == 'REPORT'
        assert request.url.host == 'monolith'
        assert request.extensions.get('target', request.url.raw_path) == b'/api/movies-extra'
        return httpx.Response(
            status_code, headers={'location': '/api/movies'}, stream=httpx.ByteStream(b'upstream response')
        )

    client = await client_factory(upstream)
    response = await client.request('REPORT', '/api/movies-extra')

    assert response.status_code == status_code
    assert response.headers['location'] == '/api/movies'
    assert response.content == b'upstream response'


async def test_passes_original_gzip_bytes_to_the_client(client_factory) -> None:
    compressed = gzip.compress(b'movie response', mtime=0)

    def upstream(request: httpx.Request) -> httpx.Response:
        assert request.url.host == 'events-service'
        return httpx.Response(
            HTTPStatus.OK,
            stream=httpx.ByteStream(compressed),
            headers={'content-encoding': 'gzip', 'content-length': str(len(compressed))},
        )

    client = await client_factory(upstream)
    async with client.stream('GET', '/api/events/health') as response:
        assert response.headers['content-encoding'] == 'gzip'
        assert response.headers['content-length'] == str(len(compressed))
        assert b''.join([chunk async for chunk in response.aiter_raw()]) == compressed


async def test_cookie_is_forwarded_only_when_supplied_by_this_client() -> None:
    def upstream(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            HTTPStatus.OK,
            stream=httpx.ByteStream(request.headers.get('cookie', '').encode('ascii')),
            headers={'set-cookie': 'session=next; Path=/'},
        )

    app = create_app(transport=httpx.MockTransport(upstream))
    transport = httpx.ASGITransport(app=app)
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=transport, base_url='http://proxy') as client,
        httpx.AsyncClient(transport=transport, base_url='http://proxy') as other_client,
    ):
        first = await client.get('/api/movies', headers={'cookie': 'session=first'})
        second = await other_client.get('/api/movies')

    assert first.text == 'session=first'
    assert first.headers['set-cookie'] == 'session=next; Path=/'
    assert second.text == ''


async def test_post_transport_failure_yields_fixed_error_without_retry(client_factory) -> None:
    calls = []

    def upstream(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        message = 'private upstream details'
        raise httpx.ConnectError(message, request=request)

    client = await client_factory(upstream)
    response = await client.post('/api/events/movie', json={'movie_id': 7})

    assert response.status_code == HTTPStatus.INTERNAL_SERVER_ERROR
    assert response.json() == {'error': 'Upstream unavailable'}
    assert len(calls) == 1


@pytest.mark.parametrize(
    ('key', 'value'),
    [
        ('MONOLITH_URL', None),
        ('MOVIES_SERVICE_URL', 'ftp://movies-service'),
        ('EVENTS_SERVICE_URL', 'invalid'),
        ('GRADUAL_MIGRATION', 'sometimes'),
        ('MOVIES_MIGRATION_PERCENT', '-1'),
        ('MOVIES_MIGRATION_PERCENT', '101'),
    ],
)
async def test_invalid_proxy_settings_abort_startup(
    monkeypatch: pytest.MonkeyPatch, key: str, value: str | None
) -> None:
    if value is None:
        monkeypatch.delenv(key)
    else:
        monkeypatch.setenv(key, value)

    app = create_app()
    with pytest.raises(ValidationError, match=key.lower()):
        async with app.router.lifespan_context(app):
            pytest.fail('A proxy with invalid startup configuration must not accept traffic')


async def test_upstream_transport_is_closed_on_shutdown() -> None:
    class ObservedTransport(httpx.MockTransport):
        closed = False

        async def aclose(self) -> None:
            self.closed = True
            await super().aclose()

    transport = ObservedTransport(lambda _request: httpx.Response(HTTPStatus.OK, stream=httpx.ByteStream(b'')))
    app = create_app(transport=transport)

    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://proxy') as client:
            assert (await client.get('/api/users')).status_code == HTTPStatus.OK
        assert not transport.closed

    assert transport.closed


@pytest.mark.parametrize(
    'case',
    [
        ('GET', '/api/movies%2Fhealth', 'true', 'monolith'),
        ('GET', '/api%2Fevents/movie', 'true', 'monolith'),
        ('GET', '/api/%6dovies/health', 'true', 'movies-service'),
        ('GET', '/api/%65vents/movie', 'true', 'events-service'),
        ('POST', '/api/movies/health', 'true', 'monolith'),
        ('POST', '/api/movies/health', 'false', 'movies-service'),
        ('CUSTOM', '/api/movies', 'false', 'movies-service'),
        ('get', '/api/movies/health', 'true', 'monolith'),
    ],
)
async def test_routes_raw_path_by_segments_and_method(
    client_factory, monkeypatch: pytest.MonkeyPatch, case: tuple[str, str, str, str]
) -> None:
    method, path, gradual, expected_host = case
    monkeypatch.setenv('GRADUAL_MIGRATION', gradual)
    observed = []

    def upstream(request: httpx.Request) -> httpx.Response:
        observed.append((request.method, request.url.host, request.extensions['target']))
        return httpx.Response(HTTPStatus.OK, stream=httpx.ByteStream(b''))

    client = await client_factory(upstream)
    request = client.build_request(method, path)
    request.method = method
    response = await client.send(request)

    assert response.status_code == HTTPStatus.OK
    assert observed == [(method, expected_host, path.encode('ascii'))]


@pytest.mark.parametrize(
    ('raw_path', 'status_code', 'expected_calls'),
    [
        (
            b'http://client.example:9123/api/%6dovies',
            HTTPStatus.OK,
            [('movies-service', 'movies-service:8081', b'/api/%6dovies?id=first&id=second')],
        ),
        (b'http://[invalid/api/movies', HTTPStatus.BAD_REQUEST, []),
    ],
    ids=['uses-configured-origin', 'rejects-malformed-authority'],
)
async def test_absolute_form_uses_only_path_and_query_from_request_target(
    raw_path: bytes, status_code: int, expected_calls: list[tuple[str, str, bytes]]
) -> None:
    observed = []

    def upstream(request: httpx.Request) -> httpx.Response:
        observed.append((request.url.host, request.headers['host'], request.extensions['target']))
        return httpx.Response(HTTPStatus.OK, stream=httpx.ByteStream(b''))

    proxy = create_app(transport=httpx.MockTransport(upstream))

    async def absolute_form(scope, receive, send) -> None:
        await proxy({**scope, 'path': unquote(raw_path.decode('ascii')), 'raw_path': raw_path}, receive, send)

    async with (
        proxy.router.lifespan_context(proxy),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=absolute_form), base_url='http://proxy') as client,
    ):
        response = await client.get('/?id=first&id=second', headers={'host': 'client.example:9123'})

    assert response.status_code == status_code
    assert observed == expected_calls


async def test_migration_draw_is_used_for_each_request(client_factory, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv('GRADUAL_MIGRATION', 'true')
    monkeypatch.setenv('MOVIES_MIGRATION_PERCENT', '50')
    draws = iter((49, 50))
    monkeypatch.setattr(forwarding, 'randbelow', lambda _upper: next(draws))
    destinations = []

    def upstream(request: httpx.Request) -> httpx.Response:
        destinations.append(request.url.host)
        return httpx.Response(HTTPStatus.OK, stream=httpx.ByteStream(b''))

    client = await client_factory(upstream)
    assert (await client.get('/api/movies')).status_code == HTTPStatus.OK
    assert (await client.post('/api/movies', json={'title': 'Example'})).status_code == HTTPStatus.OK
    assert destinations == ['movies-service', 'monolith']


@pytest.mark.parametrize('cache_control', [None, 'private, max-age=10'])
async def test_preserves_monolith_plain_text_not_found_and_cache_policy(
    client_factory, cache_control: str | None
) -> None:
    def upstream(request: httpx.Request) -> httpx.Response:
        assert request.url.host == 'monolith'
        headers = {'content-type': 'text/plain; charset=utf-8'}
        if cache_control is not None:
            headers['cache-control'] = cache_control
        return httpx.Response(HTTPStatus.NOT_FOUND, headers=headers, stream=httpx.ByteStream(b'404 page not found\n'))

    client = await client_factory(upstream)
    response = await client.get('/api/does-not-exist')

    assert response.status_code == HTTPStatus.NOT_FOUND
    assert response.content == b'404 page not found\n'
    assert response.headers['content-type'] == 'text/plain; charset=utf-8'
    assert response.headers.get('cache-control') == cache_control


@pytest.mark.parametrize('error', [httpx.ConnectError, httpx.ReadTimeout, TimeoutError])
async def test_transport_error_logs_class_without_request_data(
    client_factory, caplog: pytest.LogCaptureFixture, error: type[Exception]
) -> None:
    caplog.set_level('INFO')

    def upstream(_request: httpx.Request) -> httpx.Response:
        message = 'private-upstream-info'
        raise error(message)

    client = await client_factory(upstream)
    response = await client.post('/api/events/movie?private-query=1', content=b'private-body')

    assert response.status_code == HTTPStatus.INTERNAL_SERVER_ERROR
    assert response.json() == {'error': 'Upstream unavailable'}
    assert f'destination=events-service error={error.__name__}' in caplog.text
    assert 'private-' not in caplog.text


async def test_production_client_enables_keepalive_and_explicit_timeouts(monkeypatch: pytest.MonkeyPatch) -> None:
    transport_options = {}
    real_transport = httpx.AsyncHTTPTransport

    def capture_transport(**kwargs) -> httpx.AsyncHTTPTransport:
        transport_options.update(kwargs)
        return real_transport(**kwargs)

    monkeypatch.setattr(httpx, 'AsyncHTTPTransport', capture_transport)
    async with make_client() as client:
        assert client.timeout == httpx.Timeout(10.0)
    assert (socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1) in transport_options['socket_options']
