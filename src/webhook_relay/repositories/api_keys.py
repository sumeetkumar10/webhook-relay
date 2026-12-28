"""SQL for API keys."""

from collections.abc import Sequence
from datetime import datetime
from uuid import UUID

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from webhook_relay.models import ApiKey


def add(session: AsyncSession, api_key: ApiKey) -> None:
    session.add(api_key)


async def list_for_customer(session: AsyncSession, customer_id: UUID) -> Sequence[ApiKey]:
    query = (
        select(ApiKey)
        .where(ApiKey.customer_id == customer_id)
        .order_by(ApiKey.created_at, ApiKey.id)
    )
    return (await session.scalars(query)).all()


async def exists(session: AsyncSession, key_id: UUID) -> bool:
    found = await session.scalar(select(ApiKey.id).where(ApiKey.id == key_id))
    return found is not None


async def revoke(session: AsyncSession, key_id: UUID, now: datetime) -> bool:
    """Revoke a key that is still valid. Returns whether anything changed."""
    query = (
        update(ApiKey)
        .where(ApiKey.id == key_id, ApiKey.revoked_at.is_(None))
        .values(revoked_at=now)
        .returning(ApiKey.id)
    )
    return await session.scalar(query) is not None


async def find_customer_id(session: AsyncSession, key_hash: bytes) -> UUID | None:
    """The owner of a key that is not revoked."""
    query = select(ApiKey.customer_id).where(
        ApiKey.key_hash == key_hash, ApiKey.revoked_at.is_(None)
    )
    customer_id: UUID | None = await session.scalar(query)
    return customer_id
