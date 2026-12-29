"""The query behind the readiness check."""

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection


async def ping(connection: AsyncConnection) -> None:
    await connection.execute(text("SELECT 1"))
