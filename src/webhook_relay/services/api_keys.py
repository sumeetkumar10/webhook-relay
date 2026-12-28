"""Creates, lists, revokes and checks API keys."""

import hashlib
import secrets
from dataclasses import dataclass, field
from datetime import datetime
from uuid import UUID, uuid4

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from webhook_relay.clock import Clock
from webhook_relay.errors import NotFoundError
from webhook_relay.models import ApiKey
from webhook_relay.repositories import api_keys, customers

KEY_PREFIX = "whr_"
KEY_BYTES = 32
DISPLAY_PREFIX_LENGTH = len(KEY_PREFIX) + 4


@dataclass(frozen=True)
class NewApiKey:
    id: UUID
    plaintext: str = field(repr=False)


@dataclass(frozen=True)
class ApiKeyInfo:
    id: UUID
    display_prefix: str
    created_at: datetime
    revoked_at: datetime | None


def hash_api_key(plaintext: str) -> bytes:
    # A fast hash is enough: a random 256-bit key cannot be guessed. See PLAN.md section 7.7.
    return hashlib.sha256(plaintext.encode()).digest()


class ApiKeyService:
    def __init__(self, sessions: async_sessionmaker[AsyncSession], clock: Clock) -> None:
        self._sessions = sessions
        self._clock = clock

    async def create(self, customer_id: UUID) -> NewApiKey:
        """Create a key. This is the only time its plaintext exists."""
        plaintext = KEY_PREFIX + secrets.token_urlsafe(KEY_BYTES)
        api_key = ApiKey(
            id=uuid4(),
            customer_id=customer_id,
            key_hash=hash_api_key(plaintext),
            display_prefix=plaintext[:DISPLAY_PREFIX_LENGTH],
            created_at=self._clock.now(),
        )
        async with self._sessions.begin() as session:
            await _require_customer(session, customer_id)
            api_keys.add(session, api_key)
        return NewApiKey(id=api_key.id, plaintext=plaintext)

    async def list_for_customer(self, customer_id: UUID) -> list[ApiKeyInfo]:
        async with self._sessions() as session:
            await _require_customer(session, customer_id)
            found = await api_keys.list_for_customer(session, customer_id)
        return [
            ApiKeyInfo(key.id, key.display_prefix, key.created_at, key.revoked_at) for key in found
        ]

    async def revoke(self, key_id: UUID) -> bool:
        """Revoke a key at once. Returns False if it was already revoked."""
        async with self._sessions.begin() as session:
            if await api_keys.revoke(session, key_id, self._clock.now()):
                return True
            if not await api_keys.exists(session, key_id):
                raise NotFoundError("API key not found")
            return False

    async def authenticate(self, plaintext: str) -> UUID | None:
        """Return the customer of a valid key. Never cached, so that revoking works at once."""
        async with self._sessions() as session:
            return await api_keys.find_customer_id(session, hash_api_key(plaintext))


async def _require_customer(session: AsyncSession, customer_id: UUID) -> None:
    if not await customers.exists(session, customer_id):
        raise NotFoundError("Customer not found")
