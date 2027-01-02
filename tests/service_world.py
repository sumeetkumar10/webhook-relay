"""The API and the queue of a worker together, for tests of disabling, replay and lists."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from uuid import UUID

import httpx
from conftest import TestCustomer, api_settings, create_customer, running_client, send_event
from queue_world import ManualClock, QueueWorld, queue_world
from sqlalchemy import func, select, update

from webhook_relay.api.app import create_app
from webhook_relay.ids import IdPrefix, format_id, parse_id
from webhook_relay.models import Delivery, Endpoint, ErrorType
from webhook_relay.repositories.queue import Claim
from webhook_relay.services.queue import DeliveryQueue, Recorded
from webhook_relay.settings import DatabaseSettings


@dataclass(frozen=True)
class Service:
    """The API and the queue of a worker, on the same database and clock."""

    world: QueueWorld
    client: httpx.AsyncClient
    customer: TestCustomer
    clock: ManualClock

    async def set_status(
        self, endpoint_id: UUID, status: str, customer: TestCustomer | None = None
    ) -> httpx.Response:
        return await self.client.patch(
            f"/v1/endpoints/{format_id(IdPrefix.ENDPOINT, endpoint_id)}",
            json={"status": status},
            headers=(customer or self.customer).auth,
        )

    async def endpoint(self, status: str = "active") -> UUID:
        return await self.world.endpoint(self.customer.id, status=status)

    async def accept(self, key: str) -> UUID:
        """Send an event through the API. Returns its only delivery."""
        accepted = await send_event(self.client, self.customer, key)
        event_id = parse_id(IdPrefix.EVENT, accepted.json()["id"])
        async with self.world.sessions() as session:
            return (
                await session.scalars(select(Delivery.id).where(Delivery.event_id == event_id))
            ).one()

    async def count(self, **conditions: object) -> int:
        query = select(func.count()).select_from(Delivery).filter_by(**conditions)
        async with self.world.sessions() as session:
            return (await session.scalars(query)).one()

    async def replay(
        self, delivery_id: UUID, customer: TestCustomer | None = None
    ) -> httpx.Response:
        return await self.client.post(
            f"/v1/deliveries/{format_id(IdPrefix.DELIVERY, delivery_id)}/replay",
            headers=(customer or self.customer).auth,
        )

    async def replay_failed(
        self,
        endpoint_id: UUID,
        reason: str | None = None,
        customer: TestCustomer | None = None,
    ) -> httpx.Response:
        return await self.client.post(
            f"/v1/endpoints/{format_id(IdPrefix.ENDPOINT, endpoint_id)}/replay-failed",
            json=None if reason is None else {"failure_reason": reason},
            headers=(customer or self.customer).auth,
        )

    async def list_failed(self, limit: int = 100, **parameters: str) -> list[UUID]:
        """Follow the cursors to the end."""
        found: list[UUID] = []
        while True:
            response = await self.client.get(
                "/v1/deliveries",
                params={"status": "failed", "limit": limit, **parameters},
                headers=self.customer.auth,
            )
            body = response.json()
            found += ids_of(body["deliveries"], IdPrefix.DELIVERY)
            if body["next_cursor"] is None:
                return found
            assert len(body["deliveries"]) == limit
            parameters["cursor"] = body["next_cursor"]

    async def failed(
        self, endpoint_id: UUID, count: int = 1, reason: str = "attempts_exhausted"
    ) -> list[UUID]:
        """Failed deliveries, one microsecond after each other, the oldest first."""
        ids = await self.world.deliveries(endpoint_id, count)
        async with self.world.sessions.begin() as session:
            await session.execute(
                update(Delivery)
                .where(Delivery.id.in_(ids))
                .values(
                    status="failed",
                    failure_reason=reason,
                    completed_at=Delivery.next_attempt_at,
                    next_attempt_at=None,
                )
            )
        return ids

    async def count_active(self) -> int:
        query = select(func.count()).where(
            Endpoint.customer_id == self.customer.id, Endpoint.status == "active"
        )
        async with self.world.sessions() as session:
            return (await session.scalars(query)).one()


def ids_of(items: list[dict[str, str]], prefix: IdPrefix) -> list[UUID]:
    found = [parse_id(prefix, item["id"]) for item in items]
    return [item for item in found if item is not None]


@asynccontextmanager
async def running_service(database: DatabaseSettings, **settings: object) -> AsyncIterator[Service]:
    clock = ManualClock()
    app = create_app(api_settings(database, **settings), clock)
    async with queue_world(database, clock) as world, running_client(app) as client:
        yield Service(world, client, await create_customer(world.sessions), clock)


async def fail(queue: DeliveryQueue, claim: Claim) -> Recorded | None:
    return await queue.record(
        claim, status_code=500, error_type=ErrorType.HTTP_STATUS, duration_ms=1
    )
