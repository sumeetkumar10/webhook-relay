"""Reads the Retry-After header. It comes from a stranger, so anything unusual is ignored.

Ignoring it is always safe, because our own backoff still applies.
"""

import re
from collections.abc import Sequence
from datetime import UTC, datetime

# Checked before parsing. Python refuses to parse numbers with more than 4300 digits.
MAX_LENGTH = 64

_MONTHS = b"Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split()
# The only format that RFC 9110 lets senders use. Not strptime, which depends on the locale, and not
# email.utils, which accepts far more. The two obsolete formats are ignored.
_DATE = re.compile(
    rb"(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun), "
    rb"([0-9]{2}) (" + b"|".join(_MONTHS) + rb") ([0-9]{4}) "
    rb"([0-9]{2}):([0-9]{2}):([0-9]{2}) GMT"
)


def parse_retry_after(values: Sequence[bytes], now: datetime) -> int:
    """Seconds to wait, which can be a very large number. 0 if there is nothing usable."""
    if len(values) != 1 or len(values[0]) > MAX_LENGTH:
        return 0
    value = values[0].strip(b" \t")
    if re.fullmatch(rb"[0-9]+", value):
        return int(value)
    match = _DATE.fullmatch(value)
    if match is None:
        return 0
    day, month, year, hour, minute, second = match.groups()
    try:
        date = datetime(
            int(year),
            _MONTHS.index(month) + 1,
            int(day),
            int(hour),
            int(minute),
            int(second),
            tzinfo=UTC,
        )
    except ValueError:  # such as 31 February
        return 0
    return max(0, int((date - now).total_seconds()))
