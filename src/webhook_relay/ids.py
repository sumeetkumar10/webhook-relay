"""Public ids: a prefix that tells what the id is for, followed by the UUID in hex."""

import re
from enum import StrEnum
from uuid import UUID


class IdPrefix(StrEnum):
    CUSTOMER = "cus"
    API_KEY = "key"
    ENDPOINT = "ep"
    EVENT = "evt"
    DELIVERY = "dlv"


def format_id(prefix: IdPrefix, value: UUID) -> str:
    return f"{prefix}_{value.hex}"


def parse_id(prefix: IdPrefix, text: str) -> UUID | None:
    """Return the UUID, or None if this is not an id of the expected kind."""
    match = re.fullmatch(rf"{prefix}_([0-9a-f]{{32}})", text)
    return UUID(hex=match[1]) if match else None
