"""The transactions of a worker: claim, record, release and sweep. See PLAN.md section 7.6."""

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from http import HTTPStatus
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from webhook_relay.clock import Clock
from webhook_relay.crypto import EncryptedSecret
from webhook_relay.database import Database
from webhook_relay.models import ErrorType
from webhook_relay.repositories import queue
from webhook_relay.repositories.queue import Claim, InFlightLimits, LockedEndpoint, Reclaimed
from webhook_relay.retry import RetryPolicy
from webhook_relay.retry_after import parse_retry_after

# Only with these does a receiver's Retry-After count.
ASK_TO_WAIT = frozenset({HTTPStatus.TOO_MANY_REQUESTS, HTTPStatus.SERVICE_UNAVAILABLE})


@dataclass(frozen=True)
class ClaimedDelivery:
    """All that a worker needs for one attempt, so that it sends without a database connection."""

    claim: Claim
    event_id: UUID
    endpoint_id: UUID
    url: str = field(repr=False)
    secret: EncryptedSecret = field(repr=False)
    payload: bytes = field(repr=False)
    lease_expires_at: datetime
    # For the metrics. An event is accepted when its deliveries are created.
    accepted_at: datetime
    due_at: datetime
    claimed_at: datetime


@dataclass(frozen=True)
class Recorded:
    """What a stored result meant for the delivery: succeeded, retry or failed."""

    outcome: str
    failure_reason: str | None
    at: datetime


@dataclass(frozen=True)
class Swept:
    reclaimed: Sequence[Reclaimed]
    # Deliveries that were waiting when their endpoint was disabled.
    stopped: Sequence[UUID]
    # A batch was full, so another round is worth it at once.
    more: bool


class DeliveryQueue:
    def __init__(
        self,
        database: Database,
        clock: Clock,
        *,
        worker_id: UUID,
        key_id: str,
        lease_seconds: float,
        retry_policy: RetryPolicy,
        limits: InFlightLimits,
    ) -> None:
        self._database = database
        self._clock = clock
        self._worker_id = worker_id
        self._key_id = key_id
        self._lease = timedelta(seconds=lease_seconds)
        self._retry_policy = retry_policy
        self._limits = limits

    async def claim(self, limit: int) -> Sequence[ClaimedDelivery] | None:
        """Claim up to this many due deliveries of the endpoint whose turn it is.

        Returns None if nothing can be claimed: nothing is due, or everything due is at its limit or
        locked by other workers. An empty list means that another worker was faster. The turn has
        passed on, so it is worth trying again.
        """
        # Read before the transaction starts. If it is slow, the lease gets shorter, never longer.
        now = self._clock.now()
        lease_expires_at = now + self._lease

        async def work(session: AsyncSession) -> Sequence[ClaimedDelivery] | None:
            customer_id = await queue.lock_next_customer(session, self._key_id, self._limits, now)
            if customer_id is None:
                return None
            # Each step is a separate statement, so that it sees what was committed before the lock.
            endpoint = await queue.lock_next_endpoint(
                session, customer_id, self._key_id, self._limits, now
            )
            free = 0
            if endpoint is not None:
                free = min(limit, await self._free_places(session, customer_id, endpoint))
            claimed = []
            # Less than zero after a limit was lowered.
            if endpoint is not None and free > 0:
                claimed = await queue.claim_due(
                    session,
                    endpoint,
                    limit=free,
                    worker_id=self._worker_id,
                    now=now,
                    lease_expires_at=lease_expires_at,
                )
            await queue.pass_turn(session, customer_id, endpoint.id if endpoint else None, now)
            if endpoint is None:
                return []
            secret = EncryptedSecret(endpoint.secret_ciphertext, endpoint.secret_key_id)
            return [
                ClaimedDelivery(
                    claim=Claim(row.id, row.fence, row.attempt_number, row.attempt_in_budget),
                    event_id=row.event_id,
                    endpoint_id=endpoint.id,
                    url=endpoint.url,
                    secret=secret,
                    payload=row.payload,
                    lease_expires_at=lease_expires_at,
                    accepted_at=row.created_at,
                    due_at=row.due_at,
                    claimed_at=now,
                )
                for row in claimed
            ]

        return await self._database.transaction(work)

    async def _free_places(
        self, session: AsyncSession, customer_id: UUID, endpoint: LockedEndpoint
    ) -> int:
        """How much more may be in flight. Only right while the customer is locked."""
        by_endpoint = await queue.count_endpoint_in_flight(session, customer_id, endpoint.id)
        by_customer = await queue.count_customer_in_flight(session, customer_id)
        return min(self._limits.endpoint - by_endpoint, self._limits.customer - by_customer)

    async def record(
        self,
        claim: Claim,
        *,
        status_code: int | None,
        error_type: ErrorType | None,
        duration_ms: int,
        retry_after: Sequence[bytes] = (),
    ) -> Recorded | None:
        """Store a result. After a failure, the delivery is due again later or has failed.

        Returns None if the delivery was taken over, or if this result is already stored.
        """
        now = self._clock.now()
        failure_reason = None
        retry_at = None
        if error_type is ErrorType.SECRET_ERROR:
            failure_reason = "secret_error"
        elif status_code == HTTPStatus.GONE:
            failure_reason = "gone"
        elif error_type is not None:
            asked = parse_retry_after(retry_after, now) if status_code in ASK_TO_WAIT else 0
            delay = self._retry_policy.delay(claim.attempt_in_budget, asked)
            if delay is None:
                failure_reason = "attempts_exhausted"
            else:
                retry_at = now + delay
        written = await self._database.transaction(
            lambda session: queue.finish(
                session,
                claim,
                failure_reason=failure_reason,
                retry_at=retry_at,
                status_code=status_code,
                error_type=error_type,
                duration_ms=duration_ms,
                now=now,
            )
        )
        if not written:
            return None
        if error_type is None:
            return Recorded("succeeded", None, now)
        return Recorded("retry" if retry_at else "failed", failure_reason, now)

    async def release(self, claim: Claim) -> bool:
        """Give back a delivery that was not handed to the HTTP client. Nothing is counted."""
        now = self._clock.now()
        return await self._database.transaction(lambda session: queue.release(session, claim, now))

    async def sweep(self) -> Swept:
        """One round: end a batch of expired claims, then stop a batch of stale deliveries.

        Only one batch of each, so that a long disable does not hold up expired leases, and so that
        the worker can stop between rounds.
        """
        now = self._clock.now()

        async def reclaim_batch(session: AsyncSession) -> Sequence[Reclaimed]:
            expired = await queue.lock_expired(session, now)
            delays = [self._retry_policy.delay(claim.attempt_in_budget) for claim in expired]
            times = [None if delay is None else now + delay for delay in delays]
            return await queue.reclaim(session, expired, times, now)

        reclaimed = await self._database.transaction(reclaim_batch)
        stopped = await self._database.transaction(lambda session: queue.stop_stale(session, now))
        return Swept(
            reclaimed,
            stopped,
            more=len(reclaimed) == queue.SWEEP_BATCH or len(stopped) == queue.STOP_BATCH,
        )

    async def count_endpoints_with_other_key(self) -> int:
        now = self._clock.now()
        return await self._database.transaction(
            lambda session: queue.count_endpoints_with_other_key(session, self._key_id, now)
        )
