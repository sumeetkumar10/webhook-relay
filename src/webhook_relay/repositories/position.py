"""A place in a list that is sorted by time and id."""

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
