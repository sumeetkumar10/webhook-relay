"""Creates customers."""

from uuid import UUID, uuid4

from sqlalchemy.ext.asyncio import AsyncSession

from webhook_relay.clock import Clock
from webhook_relay.database import Database
from webhook_relay.errors import InvalidNameError
from webhook_relay.models import MAX_NAME_LENGTH, Customer
from webhook_relay.repositories import customers


class CustomerService:
    def __init__(self, database: Database, clock: Clock) -> None:
        self._database = database
        self._clock = clock

    async def create(self, name: str) -> UUID:
        if not 1 <= len(name) <= MAX_NAME_LENGTH:
            raise InvalidNameError(f"The name must have 1 to {MAX_NAME_LENGTH} characters")
        if not name.isprintable():
            raise InvalidNameError("The name must contain only printable characters")
        customer = Customer(id=uuid4(), name=name, created_at=self._clock.now())

        async def store(session: AsyncSession) -> None:
            customers.add(session, customer)

        await self._database.transaction(store)
        return customer.id
