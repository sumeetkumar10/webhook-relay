"""Places in lists that are sorted by time and id, and pages of such lists."""

from dataclasses import dataclass
from datetime import datetime
from typing import NamedTuple
from uuid import UUID

from sqlalchemy import DateTime, Tuple, Uuid, literal, tuple_


class Position(NamedTuple):
    time: datetime
    # Tells rows with the same time apart.
    id: UUID

    def as_tuple(self) -> Tuple:
        """For comparing with a pair of columns, which Postgres can answer from an index."""
        return tuple_(literal(self.time, DateTime(timezone=True)), literal(self.id, Uuid()))


@dataclass(frozen=True)
class Page[T]:
    items: list[T]
    # The place of the last item, or None if this is the last page.
    next_after: Position | None
