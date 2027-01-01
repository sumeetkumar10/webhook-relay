"""The cursor format, without a database."""

import base64
import string
from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest

from webhook_relay.api.errors import RequestError
from webhook_relay.api.paging import CursorScope, ListName
from webhook_relay.repositories.position import Position

CUSTOMER, OTHER, ENDPOINT = (UUID(int=number) for number in (1, 2, 3))
SCOPE = CursorScope(ListName.FAILED_DELIVERIES, CUSTOMER)
PLACE = Position(datetime(2026, 1, 2, 3, 4, 5, 678_901, tzinfo=UTC), UUID(int=2**127 + 5))
ALPHABET = string.ascii_letters + string.digits + "-_"


def refused(scope: CursorScope, cursor: str) -> bool:
    try:
        scope.decode(cursor)
    except RequestError as error:
        return (error.status_code, error.code) == (400, "invalid_cursor")
    return False


@pytest.mark.parametrize(
    "time",
    [
        PLACE.time,
        PLACE.time + timedelta(microseconds=1),
        datetime(1969, 12, 31, 23, 59, 59, 999_999, tzinfo=UTC),
        datetime.min.replace(tzinfo=UTC),
        datetime.max.replace(tzinfo=UTC),
    ],
)
def test_round_trip_is_exact(time: datetime) -> None:
    place = Position(time, PLACE.id)
    cursor = SCOPE.encode(place)
    assert len(cursor) == 44
    assert set(cursor) <= set(ALPHABET)
    assert SCOPE.decode(cursor) == place


def test_every_changed_character_is_noticed() -> None:
    cursor = SCOPE.encode(PLACE)
    for index, original in enumerate(cursor):
        for character in ALPHABET:
            changed = cursor[:index] + character + cursor[index + 1 :]
            assert refused(SCOPE, changed) == (character != original)


def test_other_broken_cursors() -> None:
    cursor = SCOPE.encode(PLACE)
    for broken in (
        "",
        "x",
        cursor[:-1],
        cursor + "A",
        cursor + "=",
        cursor + "\n",
        " " + cursor[1:],
        "+" + cursor[1:],
        "\N{FULLWIDTH DIGIT ONE}" * 44,
        "A" * 44,
        "A" * 100_000,
        cursor + cursor,
    ):
        assert refused(SCOPE, broken)


def test_cursor_of_another_list_is_refused() -> None:
    scopes = [
        CursorScope(name, customer, endpoint)
        for name in ListName
        for customer in (CUSTOMER, OTHER)
        for endpoint in (None, ENDPOINT)
    ]
    for made_by in scopes:
        for used_by in scopes:
            assert refused(used_by, made_by.encode(PLACE)) == (made_by != used_by)


@pytest.mark.parametrize(
    ("version", "microseconds"),
    [(1, 2**63 - 1), (1, -(2**63)), (1, 253_402_300_800_000_000), (2, 0)],
)
def test_impossible_content_with_the_right_checksum(version: int, microseconds: int) -> None:
    place = bytes([version]) + microseconds.to_bytes(8, signed=True) + bytes(16)
    assert refused(SCOPE, base64.urlsafe_b64encode(place + SCOPE._checksum(place)).decode())
