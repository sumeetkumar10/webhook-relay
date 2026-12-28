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


async def lock(session: AsyncSession, customer_id: UUID) -> bool:
    """Lock the customer row until the transaction ends. Returns whether the customer exists.

    NO KEY UPDATE, because a plain FOR UPDATE would block inserts that reference the customer.
    """
    query = select(Customer.id).where(Customer.id == customer_id).with_for_update(key_share=True)
    return await session.scalar(query) is not None
