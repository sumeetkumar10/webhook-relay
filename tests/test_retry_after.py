import random
from datetime import UTC, datetime

import pytest

from webhook_relay.retry_after import parse_retry_after

NOW = datetime(2026, 12, 31, 23, 0, 0, tzinfo=UTC)


@pytest.mark.parametrize(
    ("value", "seconds"),
    [
        (b"120", 120),
        (b" \t120 ", 120),
        (b"007", 7),
        (b"0", 0),
        (b"9" * 20, 10**20 - 1),
        (b"9" * 64, 10**64 - 1),
        (b"Fri, 01 Jan 2027 00:00:00 GMT", 3600),
        # The name of the day is not compared with the date.
        (b"Mon, 01 Jan 2027 00:00:00 GMT", 3600),
        (b"Mon, 28 Feb 2028 00:00:00 GMT", 36_550_800),
        (b"Fri, 31 Dec 9999 23:59:59 GMT", 251_603_542_799),
    ],
)
def test_usable_values(value: bytes, seconds: int) -> None:
    assert parse_retry_after([value], NOW) == seconds


@pytest.mark.parametrize(
    "value",
    [
        b"",
        b" ",
        b"-5",
        b"+5",
        b"5.5",
        b"5s",
        b"1e9",
        b"0x10",
        b"1_000",
        b"5 5",
        b"5, 5",
        b"5\n",
        b"\x00",
        b"\xff\xfe",
        "\N{ARABIC-INDIC DIGIT FIVE}".encode(),
        # Too long, although all of it is digits. Python would refuse to parse the second one.
        b"9" * 65,
        b"9" * 5000,
        b" " * 5000 + b"5",
        # In the past, and now
        b"Thu, 31 Dec 2026 22:59:59 GMT",
        b"Thu, 31 Dec 2026 23:00:00 GMT",
        b"Mon, 01 Jan 0001 00:00:00 GMT",
        # Dates and times that do not exist
        b"Mon, 01 Jan 0000 00:00:00 GMT",
        b"Wed, 31 Feb 2027 00:00:00 GMT",
        b"Fri, 01 Jan 2027 25:00:00 GMT",
        b"Fri, 01 Jan 2027 00:60:00 GMT",
        b"Fri, 01 Jan 2027 00:00:60 GMT",
        # Other time zones, spellings and formats
        b"Fri, 01 Jan 2027 00:00:00 +0100",
        b"Fri, 01 Jan 2027 00:00:00 CET",
        b"Fri, 01 Jan 2027 00:00:00",
        b"fri, 01 jan 2027 00:00:00 gmt",
        b"Fri, 1 Jan 2027 00:00:00 GMT",
        b"01 Jan 2027 00:00:00 GMT",
        b"2027-01-01T00:00:00Z",
        b"Friday, 01-Jan-27 00:00:00 GMT",
        b"Fri Jan  1 00:00:00 2027",
    ],
)
def test_ignored_values(value: bytes) -> None:
    assert parse_retry_after([value], NOW) == 0


@pytest.mark.parametrize("values", [[], [b"60", b"60"], [b"60", b"120"], [b"60", b"-1"], [b""] * 9])
def test_missing_or_repeated_header(values: list[bytes]) -> None:
    assert parse_retry_after(values, NOW) == 0


def test_random_bytes_never_cause_an_error() -> None:
    chance = random.Random(4)
    good = [b"120", b"Fri, 01 Jan 2027 00:00:00 GMT"]
    for _ in range(5000):
        value = bytearray(chance.choice(good))
        for _ in range(chance.randint(1, 3)):
            value[chance.randrange(len(value))] = chance.randrange(256)
        assert parse_retry_after([bytes(value)], NOW) >= 0
        assert parse_retry_after([chance.randbytes(chance.randint(0, 80))], NOW) >= 0
