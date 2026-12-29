"""Registers and reads endpoints."""

from dataclasses import dataclass, field
from datetime import datetime
from typing import Literal, cast
from uuid import UUID, uuid4

from sqlalchemy.ext.asyncio import AsyncSession

from webhook_relay.clock import Clock
from webhook_relay.crypto import SecretCipher, format_signing_secret, generate_signing_secret
from webhook_relay.database import Database
from webhook_relay.errors import EndpointLimitError, NotFoundError
from webhook_relay.models import Endpoint
from webhook_relay.repositories import customers, endpoints
from webhook_relay.url_policy import UrlPolicy

type EndpointStatus = Literal["active", "disabled"]


@dataclass(frozen=True)
class EndpointInfo:
    """An endpoint without its secret."""

    id: UUID
    url: str = field(repr=False)
    status: EndpointStatus
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class NewEndpoint:
    endpoint: EndpointInfo
    signing_secret: str = field(repr=False)


class EndpointService:
    def __init__(
        self,
        database: Database,
        clock: Clock,
        cipher: SecretCipher,
        url_policy: UrlPolicy,
        max_active: int,
    ) -> None:
        self._database = database
        self._clock = clock
        self._cipher = cipher
        self._url_policy = url_policy
        self._max_active = max_active

    async def register(self, customer_id: UUID, url: str) -> NewEndpoint:
        """Store a new active endpoint. This is the only time its signing secret is returned."""
        normalised_url = self._url_policy.normalise(url)
        endpoint_id = uuid4()
        secret = generate_signing_secret()
        encrypted = self._cipher.encrypt(secret, endpoint_id)
        now = self._clock.now()
        endpoint = Endpoint(
            id=endpoint_id,
            customer_id=customer_id,
            url=normalised_url,
            status="active",
            secret_ciphertext=encrypted.ciphertext,
            secret_key_id=encrypted.key_id,
            created_at=now,
            updated_at=now,
        )

        async def store(session: AsyncSession) -> None:
            # The lock makes registrations of one customer take turns. The count must be a separate
            # statement after it, or it could miss an endpoint that was committed while waiting.
            if not await customers.lock(session, customer_id):
                raise NotFoundError("Customer not found")
            if await endpoints.count_active(session, customer_id) >= self._max_active:
                raise EndpointLimitError(
                    f"The limit of {self._max_active} active endpoints is reached"
                )
            endpoints.add(session, endpoint)

        await self._database.transaction(store)
        return NewEndpoint(_to_info(endpoint), format_signing_secret(secret))

    async def list_for_customer(self, customer_id: UUID) -> list[EndpointInfo]:
        found = await self._database.transaction(
            lambda session: endpoints.list_for_customer(session, customer_id)
        )
        return [_to_info(endpoint) for endpoint in found]

    async def get(self, customer_id: UUID, endpoint_id: UUID) -> EndpointInfo:
        endpoint = await self._database.transaction(
            lambda session: endpoints.find(session, customer_id, endpoint_id)
        )
        if endpoint is None:
            raise NotFoundError("Endpoint not found")
        return _to_info(endpoint)


def _to_info(endpoint: Endpoint) -> EndpointInfo:
    return EndpointInfo(
        id=endpoint.id,
        url=endpoint.url,
        # A CHECK constraint allows only these two values.
        status=cast(EndpointStatus, endpoint.status),
        created_at=endpoint.created_at,
        updated_at=endpoint.updated_at,
    )
