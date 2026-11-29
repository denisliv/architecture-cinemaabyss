import json
from datetime import UTC, datetime
from uuid import UUID

import pytest
from aiokafka.structs import RecordMetadata, TopicPartition
from httpx import ASGITransport, AsyncClient

TIMESTAMP = '2023-01-15T14:30:00.1234567+03:00'
MOVIE = {'movie_id': 0, 'title': 'Example', 'action': 'a custom action'}
USER = {'user_id': -1, 'action': '', 'timestamp': TIMESTAMP}
PAYMENT = {'payment_id': 0, 'user_id': -1, 'amount': -9.99, 'status': 'custom', 'timestamp': TIMESTAMP}
EVENTS = [
    ('movie', MOVIE),
    (
        'movie',
        MOVIE | {'user_id': -2, 'rating': 9, 'genres': ['Sci-Fi'], 'description': 'Synthetic', 'extra': {'flag': None}},
    ),
    ('user', USER),
    ('user', USER | {'username': 'example', 'email': 'arbitrary string', 'extra': ['example']}),
    ('payment', PAYMENT),
    ('payment', PAYMENT | {'amount': 10, 'method_type': 'custom', 'extra': None}),
]


def client_for(app):
    return AsyncClient(transport=ASGITransport(app=app), base_url='http://events.test')


@pytest.fixture
async def client(app, kafka):
    topic = 'movie-events'
    kafka.metadata = RecordMetadata(topic, 2, TopicPartition(topic, 2), 37, None, 0, 0)
    kafka.can_ack.set()
    async with app.router.lifespan_context(app), client_for(app) as client:
        yield client


async def test_publish_event_creates_new_identity_for_each_call(client, kafka):
    first = await client.post('/api/events/user', json=USER)
    second = await client.post('/api/events/user', json=USER)

    assert first.status_code == second.status_code == 201
    first_event = first.json()['event']
    second_event = second.json()['event']
    assert first_event['id'] != second_event['id']
    assert UUID(first_event['id']).version == 4
    assert len(kafka.published) == 2
    assert [json.loads(value) for _, value in kafka.published] == [first_event, second_event]


@pytest.mark.parametrize(('kind', 'payload'), EVENTS)
async def test_post_returns_published_envelope_and_broker_ack(client, kafka, kind, payload):
    before = datetime.now(UTC)
    response = await client.post(f'/api/events/{kind}', json=payload)
    after = datetime.now(UTC)

    assert response.status_code == 201
    assert response.headers['cache-control'] == 'no-cache, no-store'
    assert len(kafka.published) == 1
    sent_topic, value = kafka.last_sent
    event = json.loads(value)
    assert response.json() == {'status': 'success', 'partition': 2, 'offset': 37, 'event': event}
    assert sent_topic == f'{kind}-events'
    assert set(event) == {'id', 'type', 'timestamp', 'payload'}
    assert event['type'] == kind
    assert event['payload'] == payload
    if kind == 'movie':
        assert before <= datetime.fromisoformat(event['timestamp']) <= after
    else:
        assert event['timestamp'] == TIMESTAMP


@pytest.mark.parametrize(
    ('kind', 'payload', 'field'),
    [
        (kind, payload, field)
        for kind, payload in [('movie', MOVIE), ('user', USER), ('payment', PAYMENT)]
        for field in payload
    ],
)
async def test_post_rejects_each_missing_required_field(client, kafka, kind, payload, field):
    response = await client.post(
        f'/api/events/{kind}', json={key: value for key, value in payload.items() if key != field}
    )

    assert response.status_code == 400
    assert response.json() == {'error': 'Invalid event'}
    assert kafka.last_sent is None


@pytest.mark.parametrize(
    ('kind', 'payload'),
    [
        ('movie', MOVIE | {'movie_id': True}),
        ('movie', MOVIE | {'movie_id': 1.0}),
        ('movie', MOVIE | {'title': 1}),
        ('movie', MOVIE | {'action': None}),
        ('movie', MOVIE | {'user_id': None}),
        ('movie', MOVIE | {'rating': '8.8'}),
        ('movie', MOVIE | {'rating': None}),
        ('movie', MOVIE | {'genres': [1]}),
        ('movie', MOVIE | {'genres': None}),
        ('movie', MOVIE | {'description': None}),
        ('user', USER | {'user_id': '1'}),
        ('user', USER | {'timestamp': '2023-01-15T14:30:00'}),
        ('user', USER | {'timestamp': '2023-01-15 14:30:00+03:00'}),
        ('user', USER | {'timestamp': '2023-01-15T14:30Z'}),
        ('user', USER | {'timestamp': '2023-02-30T14:30:00Z'}),
        ('user', USER | {'timestamp': 0}),
        ('user', USER | {'username': None}),
        ('user', USER | {'email': None}),
        ('payment', PAYMENT | {'amount': True}),
        ('payment', PAYMENT | {'status': 0}),
        ('payment', PAYMENT | {'timestamp': None}),
        ('payment', PAYMENT | {'method_type': None}),
        ('payment', []),
    ],
)
async def test_post_rejects_invalid_types_or_timestamp(client, kafka, kind, payload):
    response = await client.post(f'/api/events/{kind}', json=payload)

    assert response.status_code == 400
    assert response.json() == {'error': 'Invalid event'}
    assert kafka.last_sent is None


@pytest.mark.parametrize(
    'raw',
    [
        b'{"movie_id":',
        b'',
        b'null',
        b'{"movie_id":1,"title":"\xff","action":"viewed"}',
        b'{"movie_id":1,"title":"Example","action":"viewed","extra":[NaN]}',
        b'{"movie_id":1,"title":"Example","action":"viewed","extra":[1e400]}',
    ],
)
async def test_post_rejects_malformed_or_unrepresentable_json(client, kafka, raw):
    response = await client.post('/api/events/movie', content=raw, headers={'content-type': 'application/json'})

    assert response.status_code == 400
    assert response.json() == {'error': 'Invalid event'}
    assert kafka.last_sent is None


async def test_post_reports_failed_publication(client, kafka):
    kafka.fail_send = True
    response = await client.post('/api/events/movie', json=MOVIE)

    assert response.status_code == 500
    assert response.json() == {'error': 'Event publication failed'}


@pytest.mark.parametrize(
    ('content_type', 'expected_status'),
    [
        (None, 400),
        ('text/plain', 400),
        ('application/json; charset=utf-8', 201),
        ('Application/JSON', 201),
    ],
)
async def test_requires_json_media_type_before_publishing(client, kafka, content_type, expected_status):
    headers = {'content-type': content_type} if content_type is not None else {}
    response = await client.post('/api/events/movie', headers=headers, content=json.dumps(MOVIE))

    assert response.status_code == expected_status
    if expected_status == 400:
        assert response.json() == {'error': 'Invalid event'}
        assert kafka.last_sent is None
    else:
        assert len(kafka.published) == 1
        assert response.json()['event']['payload'] == MOVIE
