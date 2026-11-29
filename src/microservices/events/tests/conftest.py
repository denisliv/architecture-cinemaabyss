import asyncio

import pytest
from aiokafka.errors import KafkaError

from app import kafka as kafka_module
from app.main import create_app

PRIVATE_MARKER = 'private-marker@example.invalid'


class FakeKafka:
    def __init__(self):
        self.lifecycle = []
        self.can_ack = asyncio.Event()
        self.sent = asyncio.Event()
        self.reading = asyncio.Event()
        self.read_finished = asyncio.Event()
        self.records = asyncio.Queue()
        self.last_sent = None
        self.published = []
        self.metadata = None
        self.consumer_options = None
        self.producer_options = None
        self.fail_consumer_start = False
        self.fail_producer_start = False
        self.fail_send = False

    def producer(self, **options):
        self.producer_options = options
        return FakeProducer(self)

    def consumer(self, *topics, **options):
        self.consumer_options = (topics, options)
        return FakeConsumer(self)


class FakeProducer:
    def __init__(self, kafka):
        self.kafka = kafka

    async def start(self):
        self.kafka.lifecycle.append('producer-start')
        if self.kafka.fail_producer_start:
            raise KafkaError(PRIVATE_MARKER)

    async def stop(self):
        self.kafka.lifecycle.append('producer-stop')

    async def send_and_wait(self, topic, value):
        self.kafka.last_sent = (topic, value)
        self.kafka.published.append((topic, value))
        self.kafka.sent.set()
        await self.kafka.can_ack.wait()
        if self.kafka.fail_send:
            raise KafkaError(PRIVATE_MARKER)
        return self.kafka.metadata


class FakeConsumer:
    def __init__(self, kafka):
        self.kafka = kafka

    async def start(self):
        self.kafka.lifecycle.append('consumer-start')
        if self.kafka.fail_consumer_start:
            raise KafkaError(PRIVATE_MARKER)

    async def stop(self):
        self.kafka.lifecycle.append('consumer-stop')

    async def getone(self):
        self.kafka.reading.set()
        try:
            record = await self.kafka.records.get()
        except asyncio.CancelledError:
            self.kafka.lifecycle.append('read-cancelled')
            raise
        if isinstance(record, KafkaError):
            self.kafka.read_finished.set()
            raise record
        self.kafka.read_finished.set()
        return record


@pytest.fixture
def kafka(monkeypatch):
    broker = FakeKafka()
    monkeypatch.setattr(kafka_module, 'AIOKafkaProducer', broker.producer)
    monkeypatch.setattr(kafka_module, 'AIOKafkaConsumer', broker.consumer)
    return broker


@pytest.fixture
def app():
    return create_app(kafka_module.Settings(kafka_brokers='broker.test:9092', _env_file=None))
