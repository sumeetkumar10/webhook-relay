"""The strict JSON check."""

import pytest

from webhook_relay.errors import InvalidPayloadError
from webhook_relay.payload import check_payload


@pytest.mark.parametrize(
    "payload",
    [
        b"{}",
        b" \t\r\n[1, 2] ",
        b"null",
        b"-0.5e-3",
        b'"text"',
        '{"name": "\u00e9 \U0001f600"}'.encode(),
        b'{"a": 1, "a": 2}',
        b'"\\ud800"',
        b"1" * 5000,
        b"-" + b"9" * 200_000,
        b"1e999",
        b"[" * 1000 + b"]" * 1000,
        b'{"a":' * 1000 + b"1" + b"}" * 1000,
        b"[" + b"[]," * 5000 + b"[]]",
        b'"' + b"[" * 5000 + b'"',
        b'["\\"' + b"[" * 5000 + b'", "\\\\"]',
    ],
    ids=lambda payload: repr(payload[:20]),
)
def test_valid(payload: bytes) -> None:
    check_payload(payload)


@pytest.mark.parametrize(
    ("payload", "message"),
    [
        (b"", "is empty"),
        (b"  ", "not valid JSON"),
        (b"NaN", "not valid JSON"),
        (b'{"a": Infinity}', "not valid JSON"),
        (b"[-Infinity]", "not valid JSON"),
        (b"{'a': 1}", "not valid JSON"),
        (b"[1,]", "not valid JSON"),
        (b"01", "not valid JSON"),
        (b"{} {}", "not valid JSON"),
        (b'"\x01"', "not valid JSON"),
        (b"\xc2\xa01", "not valid JSON"),
        (b"\xef\xbb\xbf{}", "byte order mark"),
        ("{}".encode("utf-16"), "not valid UTF-8"),
        ("{}".encode("utf-16-le"), "not valid JSON"),
        (b'"\xff"', "not valid UTF-8"),
        (b'"\xc0\xaf"', "not valid UTF-8"),
        (b'"\xed\xa0\x80"', "not valid UTF-8"),
        (b"[" * 1001 + b"]" * 1001, "more than 1000 levels"),
        (b'["[",' + b'{"a":' * 1000 + b"1" + b"}" * 1000 + b"]", "more than 1000 levels"),
        (b"[" * 200_000, "more than 1000 levels"),
        (b"[" * 100_000 + b"]" * 100_000, "more than 1000 levels"),
    ],
    ids=lambda value: repr(value[:20]),
)
def test_invalid(payload: bytes, message: str) -> None:
    with pytest.raises(InvalidPayloadError, match=message) as caught:
        check_payload(payload)
    # A JSONDecodeError holds the whole payload, so it must not show up as the cause.
    assert caught.value.__cause__ is None
    assert caught.value.__context__ is None or caught.value.__suppress_context__
