import asyncio
import json
import logging
import os
import subprocess
import sys
from types import SimpleNamespace
from uuid import UUID

import pytest
from aiokafka.errors import KafkaError
from aiokafka.structs import ConsumerRecord, RecordMetadata, TopicPartition

from app import kafka as kafka_module
from app import main as events_main
from tests.test_events import MOVIE, PAYMENT, USER, client_for

PRIVATE_MARKER = 'private-marker@example.invalid'


@pytest.mark.parametrize(
    'case',
    [
        ('movie', MOVIE, 'movie-events', 37),
        ('user', USER | {'email': PRIVATE_MARKER}, 'user-events', 38),
        ('payment', PAYMENT, 'payment-events', 39),
    ],
)
async def test_event_waits_for_broker_and_is_logged_only_after_consumption(app, kafka, caplog, case):
    kind, payload, topic, offset = case
    kafka.metadata = RecordMetadata(topic, 2, TopicPartition(topic, 2), offset, None, 0, 0)
    caplog.set_level(logging.INFO)
    async with app.router.lifespan_context(app), client_for(app) as client:
        publication = asyncio.create_task(client.post(f'/api/events/{kind}', json=payload))
        try:
            await asyncio.wait_for(kafka.sent.wait(), timeout=1)
            assert not publication.done()
        finally:
            kafka.can_ack.set()
            response = await publication
        sent_topic, value = kafka.last_sent
        event = json.loads(value)

        assert response.status_code == 201
        assert response.json() == {'status': 'success', 'partition': 2, 'offset': offset, 'event': event}
        assert sent_topic == topic
        assert event['payload'] == payload
        assert channel_logs(caplog) == []

        await kafka.records.put(ConsumerRecord(topic, 2, offset, 0, 0, None, value, None, -1, len(value), ()))
        await asyncio.wait_for(kafka.read_finished.wait(), timeout=1)

    assert UUID(event['id']).version == 4
    assert channel_logs(caplog) == [
        f'Event processed type={kind} event_id={event["id"]} topic={topic} partition=2 offset={offset}'
    ]
    assert PRIVATE_MARKER not in caplog.text
    assert 'payload' not in caplog.text
    assert 'user_id' not in caplog.text


def channel_logs(caplog):
    return [record.getMessage() for record in caplog.records if record.getMessage().startswith('Event processed')]


async def test_publish_failure_returns_controlled_error_without_logging_payload(app, kafka, caplog):
    kafka.fail_send = True
    kafka.can_ack.set()
    async with app.router.lifespan_context(app), client_for(app) as client:
        response = await client.post('/api/events/user', json=USER | {'email': PRIVATE_MARKER})

    assert response.status_code == 500
    assert response.json() == {'error': 'Event publication failed'}
    assert 'KafkaError' in caplog.text
    assert PRIVATE_MARKER not in caplog.text
    assert channel_logs(caplog) == []


async def test_running_service_reports_healthy_and_cancels_read_before_closing_clients(app, kafka):
    async with app.router.lifespan_context(app), client_for(app) as client:
        await asyncio.wait_for(kafka.reading.wait(), timeout=1)
        response = await client.get('/api/events/health')

    assert response.status_code == 200
    assert response.json() == {'status': True}
    assert kafka.lifecycle == ['producer-start', 'consumer-start', 'read-cancelled', 'consumer-stop', 'producer-stop']
    assert kafka.producer_options['bootstrap_servers'] == 'broker.test:9092'
    topics, options = kafka.consumer_options
    assert set(topics) == {'movie-events', 'user-events', 'payment-events'}
    assert options['bootstrap_servers'] == 'broker.test:9092'
    assert options['group_id'] == 'cinemaabyss-events'
    assert options['auto_offset_reset'] == 'earliest'


@pytest.mark.parametrize(
    ('failure', 'expected'),
    [
        ('fail_producer_start', ['producer-start', 'producer-stop']),
        ('fail_consumer_start', ['producer-start', 'consumer-start', 'consumer-stop', 'producer-stop']),
    ],
)
async def test_startup_failure_closes_partially_started_resources(app, kafka, failure, expected):
    setattr(kafka, failure, True)
    with pytest.raises(KafkaError, match=PRIVATE_MARKER):
        async with app.router.lifespan_context(app):
            pytest.fail('The application booted without Kafka')

    assert kafka.lifecycle == expected


async def test_startup_timeout_closes_clients_when_consumer_start_stalls(app, kafka, monkeypatch):
    blocked = asyncio.Event()
    monkeypatch.setattr(events_main, '_STARTUP_TIMEOUT_SECONDS', 0.01, raising=False)

    async def stalled_start():
        kafka.lifecycle.append('consumer-start')
        await blocked.wait()

    def stalled_consumer(*topics, **options):
        consumer = kafka.consumer(*topics, **options)
        consumer.start = stalled_start
        return consumer

    monkeypatch.setattr(kafka_module, 'AIOKafkaConsumer', stalled_consumer)

    async def start():
        async with app.router.lifespan_context(app):
            pytest.fail('The app started while its consumer was blocked')

    startup = asyncio.create_task(start())
    try:
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(asyncio.shield(startup), timeout=1)
        assert startup.done(), 'Kafka startup was still pending after its deadline'
    finally:
        if not startup.done():
            startup.cancel()
            await asyncio.gather(startup, return_exceptions=True)

    assert kafka.lifecycle == ['producer-start', 'consumer-start', 'consumer-stop', 'producer-stop']


async def test_consumer_failure_turns_health_unavailable_and_blocks_publication(app, kafka, caplog):
    async with app.router.lifespan_context(app), client_for(app) as client:
        await kafka.records.put(KafkaError(PRIVATE_MARKER))
        await asyncio.wait_for(kafka.read_finished.wait(), timeout=1)
        health = await client.get('/api/events/health')
        publication = await client.post('/api/events/movie', json=MOVIE)

    assert health.status_code == 503
    assert health.json() == {'status': False}
    assert publication.status_code == 500
    assert publication.json() == {'error': 'Event publication failed'}
    assert kafka.last_sent is None
    assert kafka.lifecycle == ['producer-start', 'consumer-start', 'consumer-stop', 'producer-stop']
    assert 'Kafka consumer failed' in caplog.text
    assert 'KafkaError' in caplog.text
    assert PRIVATE_MARKER not in caplog.text


@pytest.mark.parametrize('path', ['/docs', '/openapi.json', '/redoc'])
async def test_service_exposes_only_course_api(app, path):
    async with client_for(app) as client:
        response = await client.get(path)

    assert response.status_code == 404


def test_entrypoint_enables_consumer_processing_logs():
    script = """
import asyncio
from contextlib import suppress
from types import SimpleNamespace
from app.kafka import consume_events
from app.main import app

class Consumer:
    seen = False

    async def getone(self):
        if self.seen:
            raise asyncio.CancelledError
        self.seen = True
        return SimpleNamespace(
            value=b'{"type":"movie","id":"30a04682-adb6-4c2f-a6c1-13ff10ab98d8"}',
            topic='movie-events',
            partition=2,
            offset=37,
        )

with suppress(asyncio.CancelledError):
    asyncio.run(consume_events(Consumer()))
"""
    process = subprocess.run(  # noqa: S603 — Fixed script run with the current test interpreter.
        [sys.executable, '-c', script],
        env={**os.environ, 'KAFKA_BROKERS': 'broker.test:9092'},
        check=True,
        capture_output=True,
        text=True,
        timeout=10,
    )

    assert 'Event processed type=movie event_id=30a04682-adb6-4c2f-a6c1-13ff10ab98d8' in process.stderr


async def test_shutdown_closes_broker_clients_when_reader_raises(app, kafka, monkeypatch):
    reader_started = asyncio.Event()

    async def failed_reader(_records):
        reader_started.set()
        message = 'reader failed unexpectedly'
        raise RuntimeError(message)

    monkeypatch.setattr(kafka_module, 'consume_events', failed_reader)
    with pytest.raises(RuntimeError, match='reader failed unexpectedly'):
        async with app.router.lifespan_context(app):
            await asyncio.wait_for(reader_started.wait(), timeout=1)

    assert kafka.lifecycle == ['producer-start', 'consumer-start', 'consumer-stop', 'producer-stop']


@pytest.mark.parametrize(('depth', 'expected_status'), [(1100, 201), (20_000, 400)])
async def test_deep_json_extra_is_published_or_rejected_before_kafka(app, kafka, depth, expected_status):
    topic = 'movie-events'
    kafka.metadata = RecordMetadata(topic, 2, TopicPartition(topic, 2), 37, None, 0, 0)
    kafka.can_ack.set()
    nested = '[' * depth + '0' + ']' * depth
    body = '{"movie_id":1,"title":"Example","action":"viewed","extra":' + nested + '}'
    async with app.router.lifespan_context(app), client_for(app) as client:
        response = await client.post('/api/events/movie', content=body, headers={'content-type': 'application/json'})

    assert response.status_code == expected_status
    if expected_status == 201:
        assert kafka.last_sent[0] == topic
        assert nested.encode() in kafka.last_sent[1]
        assert nested.encode() in response.content
    else:
        assert response.json() == {'error': 'Invalid event'}
        assert kafka.last_sent is None


async def test_http_encoding_boundary_rejects_before_kafka(app, kafka, monkeypatch):
    topic = 'movie-events'
    kafka.metadata = RecordMetadata(topic, 2, TopicPartition(topic, 2), 37, None, 0, 0)
    kafka.can_ack.set()

    def limited_http_encoder(document, **options):
        # Model the boundary where the extra HTTP envelope exceeds the encoder's capacity.
        if 'event' in document and document['event']['payload'].get('extra') == [[0]]:
            message = 'HTTP envelope exceeds encoder capacity'
            raise RecursionError(message)
        return json.dumps(document, **options)

    monkeypatch.setattr(events_main, 'json', SimpleNamespace(dumps=limited_http_encoder))
    async with app.router.lifespan_context(app), client_for(app) as client:
        rejected = await client.post('/api/events/movie', json=MOVIE | {'extra': [[0]]})
        assert rejected.status_code == 400
        assert rejected.json() == {'error': 'Invalid event'}
        assert not kafka.sent.is_set()

        accepted = await client.post('/api/events/movie', json=MOVIE | {'extra': [0]})

    assert accepted.status_code == 201
    assert json.loads(kafka.last_sent[1]) == accepted.json()['event']


async def test_nonfinite_extra_number_is_rejected_before_kafka(app, kafka):
    body = b'{"movie_id":1,"title":"Example","action":"viewed","extra":[NaN]}'
    async with app.router.lifespan_context(app), client_for(app) as client:
        response = await client.post('/api/events/movie', content=body, headers={'content-type': 'application/json'})

    assert response.status_code == 400
    assert response.json() == {'error': 'Invalid event'}
    assert not kafka.sent.is_set()
