"""SQL for reading attempts. The queue repository writes them."""

from collections.abc import Sequence
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from webhook_relay.models import Attempt


async def list_for_delivery(session: AsyncSession, delivery_id: UUID) -> Sequence[Attempt]:
    """The caller must have checked that the delivery belongs to the customer."""
    query = (
        select(Attempt).where(Attempt.delivery_id == delivery_id).order_by(Attempt.attempt_number)
    )
    return (await session.scalars(query)).all()
