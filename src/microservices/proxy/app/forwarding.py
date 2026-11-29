from __future__ import annotations

import logging
import socket
from asyncio import timeout
from http import HTTPStatus
from http.cookiejar import CookieJar, DefaultCookiePolicy
from secrets import randbelow
from typing import TYPE_CHECKING
from urllib.parse import quote, unquote_to_bytes, urlsplit

import httpx
from fastapi.responses import JSONResponse, PlainTextResponse, Response

from app.config import PERCENT_SCALE

if TYPE_CHECKING:
    from fastapi import Request

logger = logging.getLogger(__name__)

MONOLITH = 'monolith'
MOVIES = 'movies-service'
EVENTS = 'events-service'
MOVIES_PATH = (b'api', b'movies')
MOVIES_HEALTH_PATH = (*MOVIES_PATH, b'health')
EVENTS_PATH = (b'api', b'events')
HEALTH_PATH = (b'health',)
HEALTH_MESSAGE = 'Strangler Fig Proxy is healthy'
ABSOLUTE_HTTP_PREFIXES = (b'http://', b'https://')
INVALID_TARGET = 'Invalid request target'
UPSTREAM_TIMEOUT_SECONDS = 10.0
UPSTREAM_SOCKET_OPTIONS = ((socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1),)
CONNECTION = b'connection'
HOP_BY_HOP_HEADERS = frozenset(
    {
        CONNECTION,
        b'keep-alive',
        b'proxy-authenticate',
        b'proxy-authorization',
        b'proxy-connection',
        b'te',
        b'trailer',
        b'transfer-encoding',
        b'upgrade',
    }
)
REBUILT_REQUEST_HEADERS = frozenset({b'host', b'content-length'})

type Headers = tuple[tuple[bytes, bytes], ...]


def select_destination(path_segments: tuple[bytes, ...], method: str, *, gradual: bool, percent: int, draw: int) -> str:
    """Route events directly and split movie traffic by the configured share."""
    if path_segments[:2] == EVENTS_PATH:
        return EVENTS
    movie_health = method == 'GET' and path_segments == MOVIES_HEALTH_PATH
    if path_segments[:2] == MOVIES_PATH and (movie_health or not gradual or draw < percent):
        return MOVIES
    return MONOLITH


def make_client(transport: httpx.AsyncBaseTransport | None = None) -> httpx.AsyncClient:
    """Open a shared client without storing user cookies."""
    if transport is None:
        transport = httpx.AsyncHTTPTransport(trust_env=False, socket_options=UPSTREAM_SOCKET_OPTIONS)
    return httpx.AsyncClient(
        transport=transport,
        timeout=httpx.Timeout(UPSTREAM_TIMEOUT_SECONDS),
        follow_redirects=False,
        trust_env=False,
        cookies=CookieJar(policy=DefaultCookiePolicy(allowed_domains=())),
    )


def _forwardable_headers(headers: Headers, *, rebuild: frozenset[bytes] = frozenset()) -> Headers:
    nominated = {
        name.strip().lower() for header, value in headers if header.lower() == CONNECTION for name in value.split(b',')
    }
    excluded = HOP_BY_HOP_HEADERS | nominated | rebuild
    return tuple((name.lower(), value) for name, value in headers if name.lower() not in excluded)


async def forward_request(request: Request) -> Response:
    """Select the configured upstream and relay one request."""
    scope = request.scope
    raw_path = scope.get('raw_path') or quote(scope['path']).encode('ascii')
    if raw_path.lower().startswith(ABSOLUTE_HTTP_PREFIXES):
        try:
            raw_path = urlsplit(raw_path, allow_fragments=False).path or b'/'
        except ValueError:
            return PlainTextResponse(INVALID_TARGET, status_code=HTTPStatus.BAD_REQUEST)

    segments = tuple(unquote_to_bytes(segment) for segment in raw_path.split(b'/')[1:])
    if request.method == 'GET' and segments == HEALTH_PATH:
        return PlainTextResponse(HEALTH_MESSAGE)

    state = request.app.state
    settings = state.settings
    destination = select_destination(
        segments,
        request.method,
        gradual=settings.gradual_migration,
        percent=settings.movies_migration_percent,
        draw=randbelow(PERCENT_SCALE),
    )
    domain = {MOVIES_PATH: 'movies', EVENTS_PATH: 'events'}.get(segments[:2], 'other')
    logger.info('method=%s domain=%s destination=%s', request.method, domain, destination)

    target = raw_path
    if query := scope['query_string']:
        target += b'?' + query

    outbound = httpx.Request(
        request.method,
        state.origins[destination],
        headers=_forwardable_headers(tuple(scope['headers']), rebuild=REBUILT_REQUEST_HEADERS),
        content=await request.body(),
        extensions={'target': target},
    )
    # HTTPX normalizes constructor methods, but HTTP method tokens are case-sensitive.
    outbound.method = request.method

    try:
        async with timeout(UPSTREAM_TIMEOUT_SECONDS):
            upstream = await state.client.send(outbound, stream=True)
            try:
                body = b''.join([chunk async for chunk in upstream.aiter_raw()])
            finally:
                await upstream.aclose()
    except (httpx.RequestError, TimeoutError) as exc:
        logger.warning('Upstream request failed destination=%s error=%s', destination, type(exc).__name__)
        return JSONResponse({'error': 'Upstream unavailable'}, status_code=HTTPStatus.INTERNAL_SERVER_ERROR)

    response = Response(content=body, status_code=upstream.status_code)
    response.raw_headers = list(_forwardable_headers(tuple(upstream.headers.raw)))
    return response
