"""Pages of the lists: one cursor format for all of them, and strict query parameters.

A cursor is the place of the last row that the client has seen, not a page number, so it stays valid
while rows come and go. See PLAN.md section 5.
"""

import base64
import hashlib
import re
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from uuid import UUID

from fastapi import Request

from webhook_relay.api.errors import RequestError
from webhook_relay.repositories.position import Position

DEFAULT_PAGE_SIZE = 50
MAX_PAGE_SIZE = 100

_VERSION = b"\x01"
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_MICROSECOND = timedelta(microseconds=1)
# 33 bytes: version, time in microseconds, id, checksum. Without padding, because 33 is 3 * 11.
_CURSOR = re.compile(r"[A-Za-z0-9_-]{44}")
_PLACE_BYTES = 1 + 8 + 16
_CHECKSUM_BYTES = 8


class ListName(StrEnum):
    ENDPOINTS = "endpoints"
    FAILED_DELIVERIES = "failed deliveries"


@dataclass(frozen=True)
class CursorScope:
    """What a cursor belongs to. It is refused in any other list.

    This finds mistakes and is no protection, because anybody could work out the checksum. What
    keeps customers apart is that every query is limited to the customer of the API key.
    """

    list_name: ListName
    customer_id: UUID
    endpoint_id: UUID | None = None

    def encode(self, position: Position) -> str:
        microseconds = (position.time - _EPOCH) // _MICROSECOND
        place = _VERSION + microseconds.to_bytes(8, signed=True) + position.id.bytes
        return base64.urlsafe_b64encode(place + self._checksum(place)).decode()

    def decode(self, cursor: str) -> Position:
        if _CURSOR.fullmatch(cursor):
            data = base64.urlsafe_b64decode(cursor)
            place, checksum = data[:_PLACE_BYTES], data[_PLACE_BYTES:]
            if place[:1] == _VERSION and checksum == self._checksum(place):
                microseconds = int.from_bytes(place[1:9], signed=True)
                try:
                    return Position(_EPOCH + microseconds * _MICROSECOND, UUID(bytes=place[9:]))
                except OverflowError:
                    pass
        raise RequestError(400, "invalid_cursor", "The cursor is not valid for this list")

    def _checksum(self, place: bytes) -> bytes:
        endpoint = self.endpoint_id.bytes if self.endpoint_id is not None else b""
        parts = (self.list_name.encode(), self.customer_id.bytes, endpoint, place)
        # With their lengths, so that no two scopes can look the same.
        text = b"".join(len(part).to_bytes(2) + part for part in parts)
        return hashlib.sha256(text).digest()[:_CHECKSUM_BYTES]


def read_parameters(request: Request, *allowed: str) -> dict[str, str]:
    """The query parameters. Unknown and repeated ones are refused.

    Ignoring a misspelt filter would return everything instead of what the client asked for.
    """
    found: dict[str, str] = {}
    for name, value in request.query_params.multi_items():
        if name not in allowed:
            raise invalid_parameter(f"The only query parameters here are: {', '.join(allowed)}")
        if name in found:
            raise invalid_parameter(f"'{name}' is given more than once")
        found[name] = value
    return found


def read_limit(parameters: dict[str, str]) -> int:
    text = parameters.get("limit", str(DEFAULT_PAGE_SIZE))
    if not re.fullmatch(r"[0-9]{1,3}", text) or not 1 <= int(text) <= MAX_PAGE_SIZE:
        raise invalid_parameter(f"'limit' must be a number from 1 to {MAX_PAGE_SIZE}")
    return int(text)


def read_cursor(parameters: dict[str, str], scope: CursorScope) -> Position | None:
    cursor = parameters.get("cursor")
    return None if cursor is None else scope.decode(cursor)


def invalid_parameter(message: str) -> RequestError:
    return RequestError(400, "invalid_parameter", message)


def documented_parameters(*names: str) -> dict[str, object]:
    """Describes the parameters in the OpenAPI document, because FastAPI does not read them."""
    descriptions = {
        "status": "Must be `failed`",
        "endpoint_id": "Only deliveries of this endpoint",
        "limit": f"1 to {MAX_PAGE_SIZE}, {DEFAULT_PAGE_SIZE} if not given",
        "cursor": "`next_cursor` of the previous page",
    }
    return {
        "parameters": [
            {
                "name": name,
                "in": "query",
                "required": name == "status",
                "description": descriptions[name],
                "schema": {"type": "integer" if name == "limit" else "string"},
            }
            for name in names
        ]
    }
