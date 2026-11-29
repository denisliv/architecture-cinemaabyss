import json
import re
from math import isfinite
from typing import Annotated, NotRequired, TypedDict

from pydantic import AfterValidator, AwareDatetime, ConfigDict, FiniteFloat, TypeAdapter

INVALID_EVENT = 'Invalid event'
_STRICT_OBJECT = ConfigDict(strict=True, extra='allow')
_RFC3339 = re.compile(
    r'[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt][0-9]{2}:[0-9]{2}:[0-9]{2}'
    r'(?:\.[0-9]+)?(?:[Zz]|[+-][0-9]{2}:[0-9]{2})'
)
_TIMESTAMP_ADAPTER = TypeAdapter(AwareDatetime)


def _validate_timestamp(value: str) -> str:
    if not _RFC3339.fullmatch(value):
        raise ValueError(INVALID_EVENT)
    _TIMESTAMP_ADAPTER.validate_python(value)
    return value


type Timestamp = Annotated[str, AfterValidator(_validate_timestamp)]


class MovieEvent(TypedDict):
    __pydantic_config__ = _STRICT_OBJECT

    movie_id: int
    title: str
    action: str
    user_id: NotRequired[int]
    rating: NotRequired[int | FiniteFloat]
    genres: NotRequired[list[str]]
    description: NotRequired[str]


class UserEvent(TypedDict):
    __pydantic_config__ = _STRICT_OBJECT

    user_id: int
    action: str
    timestamp: Timestamp
    username: NotRequired[str]
    email: NotRequired[str]


class PaymentEvent(TypedDict):
    __pydantic_config__ = _STRICT_OBJECT

    payment_id: int
    user_id: int
    amount: int | FiniteFloat
    status: str
    timestamp: Timestamp
    method_type: NotRequired[str]


_SCHEMAS = {
    'movie': TypeAdapter(MovieEvent),
    'user': TypeAdapter(UserEvent),
    'payment': TypeAdapter(PaymentEvent),
}


def _reject_non_json_number(_: str) -> float:
    raise ValueError(INVALID_EVENT)


def _parse_number(value: str) -> float:
    number = float(value)
    if not isfinite(number):
        raise ValueError(INVALID_EVENT)
    return number


def parse_payload(kind: str, body: bytes) -> dict[str, object]:
    """Parse an event while retaining the original validated payload."""
    payload = json.loads(body, parse_constant=_reject_non_json_number, parse_float=_parse_number)
    _SCHEMAS[kind].validate_python(payload)
    return payload
