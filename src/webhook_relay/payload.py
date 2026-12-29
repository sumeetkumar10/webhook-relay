"""Checks that a payload is strict JSON. The payload itself is never changed or rebuilt."""

import json
import re
from itertools import accumulate

from webhook_relay.errors import InvalidPayloadError

# Our own limit. Python's parser also has one, but it is not documented and differs between builds.
MAX_DEPTH = 1000

_STRING = re.compile(r'"[^"\\]*(?:\\.[^"\\]*)*"')
_NOT_A_BRACKET = re.compile(r"[^\[\]{}]+")
_STEP = {"[": 1, "{": 1, "]": -1, "}": -1}


def _ignore(_: str) -> None:
    """Leave numbers as text, because Python refuses to convert integers over 4300 digits."""


def _refuse(_: str) -> None:
    raise ValueError("NaN and Infinity are not JSON")


_DECODER = json.JSONDecoder(parse_int=_ignore, parse_float=_ignore, parse_constant=_refuse)


def check_payload(payload: bytes) -> None:
    """Raise InvalidPayloadError if this is not JSON in UTF-8."""
    if not payload:
        raise InvalidPayloadError("The body is empty")
    try:
        text = payload.decode("utf-8")
    except UnicodeDecodeError:
        raise InvalidPayloadError("The body is not valid UTF-8") from None
    if text.startswith("\ufeff"):
        raise InvalidPayloadError("The body must not start with a byte order mark")
    too_deep = InvalidPayloadError(f"The body has more than {MAX_DEPTH} levels of nesting")
    try:
        _DECODER.decode(text)
    except RecursionError:
        raise too_deep from None
    except ValueError:
        # Without the cause, because a JSONDecodeError holds the whole payload.
        raise InvalidPayloadError("The body is not valid JSON") from None
    if _depth(text) > MAX_DEPTH:
        raise too_deep


def _depth(valid_json: str) -> int:
    if valid_json.count("[") + valid_json.count("{") <= MAX_DEPTH:
        return 0  # Cannot be too deep, so there is no need to know exactly.
    brackets = _NOT_A_BRACKET.sub("", _STRING.sub("", valid_json))
    return max(accumulate(map(_STEP.__getitem__, brackets)), default=0)
