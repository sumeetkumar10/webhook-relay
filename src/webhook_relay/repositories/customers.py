"""SQL for customers."""

from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from webhook_relay.models import Customer


def add(session: AsyncSession, customer: Customer) -> None:
    session.add(customer)


async def exists(session: AsyncSession, customer_id: UUID) -> bool:
    found = await session.scalar(select(Customer.id).where(Customer.id == customer_id))
    return found is not None
