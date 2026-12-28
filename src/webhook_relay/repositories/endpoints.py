"""SQL for endpoints. Every query is limited to one customer."""

from collections.abc import Sequence
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from webhook_relay.models import Endpoint


def add(session: AsyncSession, endpoint: Endpoint) -> None:
    session.add(endpoint)


async def count_active(session: AsyncSession, customer_id: UUID) -> int:
    query = (
        select(func.count())
        .select_from(Endpoint)
        .where(Endpoint.customer_id == customer_id, Endpoint.status == "active")
    )
    return (await session.scalars(query)).one()


async def list_for_customer(session: AsyncSession, customer_id: UUID) -> Sequence[Endpoint]:
    query = (
        select(Endpoint)
        .where(Endpoint.customer_id == customer_id)
        .order_by(Endpoint.created_at, Endpoint.id)
    )
    return (await session.scalars(query)).all()


async def find(session: AsyncSession, customer_id: UUID, endpoint_id: UUID) -> Endpoint | None:
    query = select(Endpoint).where(Endpoint.customer_id == customer_id, Endpoint.id == endpoint_id)
    return (await session.scalars(query)).one_or_none()
