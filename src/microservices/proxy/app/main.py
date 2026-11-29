from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

import httpx
from fastapi import FastAPI, Request

from app.config import Settings
from app.forwarding import EVENTS, MONOLITH, MOVIES, forward_request, make_client

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from fastapi.responses import Response


def create_app(*, transport: httpx.AsyncBaseTransport | None = None) -> FastAPI:
    """Start the proxy with one HTTP client for its upstream connections."""
    logging.basicConfig(level=logging.INFO, format='%(levelname)s %(message)s')
    logging.getLogger('httpx').setLevel(logging.WARNING)

    @asynccontextmanager
    async def lifespan(service: FastAPI) -> AsyncIterator[None]:
        settings = Settings()
        origins = {
            MONOLITH: settings.monolith_url,
            MOVIES: settings.movies_service_url,
            EVENTS: settings.events_service_url,
        }
        service.state.settings = settings
        service.state.origins = {
            name: httpx.URL(str(origin)).copy_with(userinfo=b'', raw_path=b'/', fragment=None)
            for name, origin in origins.items()
        }
        async with make_client(transport) as client:
            service.state.client = client
            yield

    service = FastAPI(lifespan=lifespan, openapi_url=None, docs_url=None, redoc_url=None)

    @service.middleware('http')
    async def proxy(request: Request, _call_next) -> Response:
        return await forward_request(request)

    return service


app = create_app()
