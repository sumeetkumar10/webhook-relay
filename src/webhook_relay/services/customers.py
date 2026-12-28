"""Creates customers."""

from uuid import UUID, uuid4

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from webhook_relay.clock import Clock
from webhook_relay.errors import InvalidNameError
from webhook_relay.models import MAX_NAME_LENGTH, Customer
from webhook_relay.repositories import customers


class CustomerService:
    def __init__(self, sessions: async_sessionmaker[AsyncSession], clock: Clock) -> None:
        self._sessions = sessions
        self._clock = clock

    async def create(self, name: str) -> UUID:
        if not 1 <= len(name) <= MAX_NAME_LENGTH:
            raise InvalidNameError(f"The name must have 1 to {MAX_NAME_LENGTH} characters")
        if not name.isprintable():
            raise InvalidNameError("The name must contain only printable characters")
        customer = Customer(id=uuid4(), name=name, created_at=self._clock.now())
        async with self._sessions.begin() as session:
            customers.add(session, customer)
        return customer.id
