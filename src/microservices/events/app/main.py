from __future__ import annotations

import asyncio
import json
import logging
from contextlib import AsyncExitStack, asynccontextmanager, suppress
from datetime import UTC, datetime
from typing import TYPE_CHECKING
from uuid import uuid4

from aiokafka.errors import KafkaError
from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse, Response

from app import kafka
from app.schemas import INVALID_EVENT, parse_payload

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

_LOGGER = logging.getLogger(__name__)
_JSON_MEDIA_TYPE = 'application/json'
_STARTUP_TIMEOUT_SECONDS = 30
_PUBLICATION_FAILED = 'Event publication failed'
_NO_STORE = {'Cache-Control': 'no-cache, no-store'}


async def _cancel_reader(task: asyncio.Task[None]) -> None:
    if not task.done():
        task.cancel()
    with suppress(asyncio.CancelledError):
        await task


def _publication_content(partition: int, offset: int, event: dict[str, object]) -> dict[str, object]:
    return {'status': 'success', 'partition': partition, 'offset': offset, 'event': event}


def _is_healthy(service: FastAPI) -> bool:
    reader = getattr(service.state, 'reader', None)
    return reader is not None and not reader.done()


async def _publish(request: Request, kind: str) -> Response:
    media_type = request.headers.get('content-type', '').partition(';')[0].strip().lower()
    if media_type != _JSON_MEDIA_TYPE:
        return JSONResponse({'error': INVALID_EVENT}, status_code=status.HTTP_400_BAD_REQUEST)
    body = await request.body()
    try:
        payload = parse_payload(kind, body)
        event = {
            'id': str(uuid4()),
            'type': kind,
            'timestamp': datetime.now(UTC).isoformat() if kind == 'movie' else payload['timestamp'],
            'payload': payload,
        }
        # Verify the final HTTP shape before Kafka can acknowledge the event.
        json.dumps(_publication_content(0, 0, event), allow_nan=False)
        value = json.dumps(event, allow_nan=False).encode('utf-8')
    except (ValueError, RecursionError):
        return JSONResponse({'error': INVALID_EVENT}, status_code=status.HTTP_400_BAD_REQUEST)

    producer = getattr(request.app.state, 'producer', None)
    if producer is None or not _is_healthy(request.app):
        return JSONResponse({'error': _PUBLICATION_FAILED}, status_code=status.HTTP_500_INTERNAL_SERVER_ERROR)
    try:
        metadata = await kafka.publish_event(producer, kind, value)
    except (KafkaError, TimeoutError) as exc:
        _LOGGER.warning('Kafka publication failed (%s)', type(exc).__name__)
        return JSONResponse({'error': _PUBLICATION_FAILED}, status_code=status.HTTP_500_INTERNAL_SERVER_ERROR)

    return Response(
        content=json.dumps(_publication_content(metadata.partition, metadata.offset, event), allow_nan=False),
        status_code=status.HTTP_201_CREATED,
        media_type=_JSON_MEDIA_TYPE,
        headers=_NO_STORE,
    )


def create_app(settings: kafka.Settings | None = None) -> FastAPI:
    """Start the HTTP API with one producer and one background consumer."""
    logging.basicConfig(level=logging.INFO, format='%(levelname)s %(name)s: %(message)s')

    @asynccontextmanager
    async def lifespan(service: FastAPI) -> AsyncIterator[None]:
        config = settings if settings is not None else kafka.Settings()
        async with AsyncExitStack() as resources:
            async with asyncio.timeout(_STARTUP_TIMEOUT_SECONDS):
                producer = kafka.create_producer(config)
                resources.push_async_callback(producer.stop)
                await producer.start()
                consumer = kafka.create_consumer(config)
                resources.push_async_callback(consumer.stop)
                await consumer.start()
            reader = asyncio.create_task(kafka.consume_events(consumer))
            resources.push_async_callback(_cancel_reader, reader)

            service.state.producer = producer
            service.state.reader = reader
            try:
                yield
            finally:
                service.state.producer = None
                service.state.reader = None

    service = FastAPI(lifespan=lifespan, openapi_url=None, docs_url=None, redoc_url=None)

    @service.get('/api/events/health')
    async def health() -> JSONResponse:
        healthy = _is_healthy(service)
        return JSONResponse(
            {'status': healthy},
            status_code=status.HTTP_200_OK if healthy else status.HTTP_503_SERVICE_UNAVAILABLE,
            headers=_NO_STORE,
        )

    @service.post('/api/events/movie')
    async def publish_movie(request: Request) -> Response:
        return await _publish(request, 'movie')

    @service.post('/api/events/user')
    async def publish_user(request: Request) -> Response:
        return await _publish(request, 'user')

    @service.post('/api/events/payment')
    async def publish_payment(request: Request) -> Response:
        return await _publish(request, 'payment')

    return service


app = create_app()
