from __future__ import annotations

import asyncio
import json
import logging
from typing import TYPE_CHECKING, Annotated
from uuid import UUID

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from pydantic import StringConstraints
from pydantic_settings import BaseSettings, SettingsConfigDict

if TYPE_CHECKING:
    from aiokafka.structs import RecordMetadata

_LOGGER = logging.getLogger(__name__)
_TOPICS = {'movie': 'movie-events', 'user': 'user-events', 'payment': 'payment-events'}
_CONSUMER_GROUP = 'cinemaabyss-events'
_KAFKA_REQUEST_TIMEOUT_MS = 10_000
_PUBLISH_TIMEOUT_SECONDS = 10


class Settings(BaseSettings):
    kafka_brokers: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]

    model_config = SettingsConfigDict(
        env_file='.env',
        env_file_encoding='utf-8',
        extra='ignore',
        hide_input_in_errors=True,
    )


def create_producer(settings: Settings) -> AIOKafkaProducer:
    return AIOKafkaProducer(bootstrap_servers=settings.kafka_brokers, request_timeout_ms=_KAFKA_REQUEST_TIMEOUT_MS)


def create_consumer(settings: Settings) -> AIOKafkaConsumer:
    return AIOKafkaConsumer(
        *_TOPICS.values(),
        bootstrap_servers=settings.kafka_brokers,
        group_id=_CONSUMER_GROUP,
        auto_offset_reset='earliest',
    )


async def publish_event(producer: AIOKafkaProducer, kind: str, value: bytes) -> RecordMetadata:
    async with asyncio.timeout(_PUBLISH_TIMEOUT_SECONDS):
        return await producer.send_and_wait(_TOPICS[kind], value)


async def consume_events(consumer: AIOKafkaConsumer) -> None:
    """Log only the processing metadata of each consumed record."""
    try:
        while True:
            record = await consumer.getone()
            event = json.loads(record.value)
            kind = event['type']
            if kind not in _TOPICS:
                _LOGGER.warning('Kafka consumer failed (unknown event type)')
                return
            _LOGGER.info(
                'Event processed type=%s event_id=%s topic=%s partition=%d offset=%d',
                kind,
                UUID(event['id']),
                record.topic,
                record.partition,
                record.offset,
            )
    except Exception as exc:  # noqa: BLE001  # pylint: disable=broad-exception-caught  # Reader task boundary.
        _LOGGER.warning('Kafka consumer failed (%s)', type(exc).__name__)
