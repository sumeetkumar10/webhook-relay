"""Replays failed deliveries, one or all of an endpoint. See PLAN.md sections 5 and 7.9."""

from dataclasses import dataclass
from datetime import timedelta
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from webhook_relay.clock import Clock
from webhook_relay.database import Database
from webhook_relay.errors import DeliveryNotFailedError, EndpointDisabledError, NotFoundError
from webhook_relay.repositories import deliveries, endpoints
from webhook_relay.repositories.deliveries import FailedDeliveries
from webhook_relay.repositories.position import Position
from webhook_relay.services.deliveries import DeliveryInfo, FailureReason, to_info

# A call starts no new batch after this, so that it ends in time even if Postgres is slow.
MAX_CALL = timedelta(seconds=10)


@dataclass(frozen=True)
class BulkReplay:
    replayed: int
    has_more: bool


@dataclass(frozen=True)
class _Batch:
    replayed: list[Position]
    # Only known after the last batch of the call.
    has_more: bool | None


class ReplayService:
    def __init__(
        self, database: Database, clock: Clock, *, batch_size: int, call_limit: int
    ) -> None:
        self._database = database
        self._clock = clock
        self._batch_size = batch_size
        self._call_limit = call_limit

    async def replay(self, customer_id: UUID, delivery_id: UUID) -> DeliveryInfo:
        now = self._clock.now()

        async def change(session: AsyncSession) -> DeliveryInfo:
            endpoint_id = await deliveries.find_endpoint_id(session, customer_id, delivery_id)
            if endpoint_id is None:
                raise NotFoundError("Delivery not found")
            generation = await _lock_active(session, customer_id, endpoint_id)
            if generation is None:
                raise EndpointDisabledError("The endpoint of this delivery is disabled")
            if not await deliveries.replay(session, customer_id, delivery_id, generation, now):
                raise DeliveryNotFailedError("Only a failed delivery can be replayed")
            delivery = await deliveries.find(session, customer_id, delivery_id)
            if delivery is None:
                raise RuntimeError("A delivery disappeared, although they are never deleted")
            return to_info(delivery)

        return await self._database.transaction(change)

    async def replay_failed(
        self, customer_id: UUID, endpoint_id: UUID, failure_reason: FailureReason | None
    ) -> BulkReplay:
        """Replay up to the limit of one call, in short transactions.

        Raises DatabaseUnavailableError if Postgres fails partway. Finished batches stay replayed.
        """
        failed = FailedDeliveries(endpoint_id, self._clock.now(), failure_reason)
        replayed = 0
        after: Position | None = None
        while True:
            batch = await self._replay_batch(customer_id, failed, after, replayed)
            if batch is None:
                if after is None:
                    raise EndpointDisabledError("The endpoint is disabled")
                return BulkReplay(replayed, has_more=True)
            replayed += len(batch.replayed)
            if batch.has_more is not None:
                return BulkReplay(replayed, batch.has_more)
            after = batch.replayed[-1]

    async def _replay_batch(
        self, customer_id: UUID, failed: FailedDeliveries, after: Position | None, so_far: int
    ) -> _Batch | None:
        """Returns None if the endpoint is disabled."""
        now = self._clock.now()
        limit = min(self._batch_size, self._call_limit - so_far)

        async def change(session: AsyncSession) -> _Batch | None:
            generation = await _lock_active(session, customer_id, failed.endpoint_id)
            if generation is None:
                return None
            replayed = await deliveries.replay_batch(
                session, failed, after=after, limit=limit, generation=generation, now=now
            )
            is_last = (
                len(replayed) < limit
                or so_far + len(replayed) == self._call_limit
                or self._clock.now() - failed.failed_until >= MAX_CALL
            )
            if not is_last:
                return _Batch(replayed, has_more=None)
            return _Batch(
                replayed, await deliveries.has_more_to_replay(session, failed, generation)
            )

        return await self._database.transaction(change)


async def _lock_active(session: AsyncSession, customer_id: UUID, endpoint_id: UUID) -> int | None:
    """Lock the endpoint and return its generation, or None if it is disabled."""
    state = await endpoints.lock(session, customer_id, endpoint_id)
    if state is None:
        raise NotFoundError("Endpoint not found")
    return state.generation if state.status == "active" else None
