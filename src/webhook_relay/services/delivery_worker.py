"""The loops of a worker process: claim, send, record, sweep and stop. See PLAN.md section 7.6."""

import asyncio
import logging
import random
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import timedelta

from webhook_relay.clients.webhook import SendResult, WebhookClient
from webhook_relay.clock import Clock
from webhook_relay.crypto import SecretCipher
from webhook_relay.errors import DatabaseUnavailableError, SecretDecryptionError
from webhook_relay.ids import IdPrefix, format_id
from webhook_relay.metrics import WorkerMetrics
from webhook_relay.models import ErrorType
from webhook_relay.services.queue import ClaimedDelivery, DeliveryQueue
from webhook_relay.signing import sign

# Another worker was faster. Trying again at once is worth it, but not forever.
MAX_EMPTY_TURNS = 3
OTHER_KEY_CHECK_SECONDS = 300.0

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class WorkerOptions:
    send_slots: int
    claim_batch_size: int
    poll_interval_seconds: float
    sweep_interval_seconds: float
    request_timeout_seconds: float
    result_timeout_seconds: float


class Backoff:
    """Growing random waits after errors."""

    def __init__(self, first_seconds: float, max_seconds: float) -> None:
        self._first = first_seconds
        self._max = max_seconds
        self._failures = 0

    def reset(self) -> None:
        self._failures = 0

    def next(self) -> float:
        # The exponent is limited, because an outage can last for days.
        longest = min(self._max, self._first * 2 ** min(self._failures, 20))
        self._failures += 1
        return random.uniform(longest / 2, longest)


class DeliveryWorker:
    def __init__(
        self,
        queue: DeliveryQueue,
        cipher: SecretCipher,
        client: WebhookClient,
        clock: Clock,
        options: WorkerOptions,
        metrics: WorkerMetrics,
    ) -> None:
        self._queue = queue
        self._cipher = cipher
        self._client = client
        self._clock = clock
        self._options = options
        self._metrics = metrics
        self._time_needed = timedelta(
            seconds=options.request_timeout_seconds + options.result_timeout_seconds
        )
        self._active: set[asyncio.Task[None]] = set()
        metrics.watch_slots(options.send_slots, lambda: len(self._active))
        self._stopping = asyncio.Event()
        # Set when there may be something to claim again: an attempt ended, which frees a send slot
        # and a place within the limits, or a lease was reclaimed. Also set when the worker stops.
        self._changed = asyncio.Event()
        self._empty_turns = 0
        self._next_key_check = 0.0

    def stop(self) -> None:
        """Stop claiming, give back what was not sent, and finish what was."""
        self._stopping.set()
        self._changed.set()

    async def run(self) -> bool:
        """Work until stop() is called. Returns False if a loop ended without being asked to.

        Either way, started requests are finished and recorded before this returns.
        """
        loops = {
            asyncio.create_task(self._claim_loop(), name="claim loop"),
            asyncio.create_task(self._sweep_loop(), name="sweep loop"),
        }
        await asyncio.wait(loops, return_when=asyncio.FIRST_COMPLETED)
        asked_to_stop = self._stopping.is_set()
        self.stop()
        await asyncio.wait(loops)
        healthy = asked_to_stop
        for loop in loops:
            error = asyncio.CancelledError() if loop.cancelled() else loop.exception()
            if error is not None:
                healthy = False
                logger.error("The %s failed", loop.get_name(), exc_info=error)
        if not asked_to_stop:
            logger.error("A loop ended unexpectedly, so the worker stops")
        # The claim loop has ended, so there will be no new tasks.
        if self._active:
            await asyncio.wait(self._active)
        return healthy

    async def _claim_loop(self) -> None:
        backoff = Backoff(0.5, 5.0)
        while not self._stopping.is_set():
            while len(self._active) >= self._options.send_slots and not self._stopping.is_set():
                self._changed.clear()
                await self._changed.wait()
            if self._stopping.is_set():
                return
            # Before the claim, so that a place that gets free while it runs is not missed.
            self._changed.clear()
            try:
                wait_seconds = await self._claim()
            except DatabaseUnavailableError:
                await self._wait(backoff.next())  # already logged
                continue
            except Exception:
                logger.exception("Claiming failed")
                await self._wait(backoff.next())
                continue
            backoff.reset()
            await self._wait_for_change(wait_seconds)

    async def _claim(self) -> float:
        """Claim once and start sending. Returns how long to wait before the next claim."""
        free_slots = self._options.send_slots - len(self._active)
        started = time.perf_counter()
        result = "error"
        try:
            claimed = await self._queue.claim(min(free_slots, self._options.claim_batch_size))
            result = "nothing" if claimed is None else "claimed" if claimed else "raced"
        finally:
            self._metrics.claim(result, time.perf_counter() - started)
        for delivery in claimed or []:
            self._metrics.waited(delivery.due_at, delivery.claimed_at)
            task = asyncio.create_task(self._deliver(delivery))
            self._active.add(task)
            task.add_done_callback(self._forget)
        if claimed:
            self._empty_turns = 0
            return 0
        self._empty_turns += 1
        if claimed is not None and self._empty_turns < MAX_EMPTY_TURNS:
            return 0
        self._empty_turns = 0
        return self._options.poll_interval_seconds * random.uniform(0.5, 1.5)

    def _forget(self, task: asyncio.Task[None]) -> None:
        self._active.discard(task)
        self._changed.set()

    async def _deliver(self, delivery: ClaimedDelivery) -> None:
        """Make one attempt. An error in here affects no other delivery.

        After an unexpected error nobody knows whether something was sent. Nothing is recorded, so
        the lease runs out and the sweeper counts the attempt as crashed.
        """
        try:
            await self._attempt(delivery)
        except Exception:
            logger.exception("Delivery %s: unexpected error", _name(delivery))

    async def _attempt(self, delivery: ClaimedDelivery) -> None:
        try:
            secret = self._cipher.decrypt(delivery.secret, delivery.endpoint_id)
        except SecretDecryptionError:
            logger.error("Delivery %s: the signing secret cannot be decrypted", _name(delivery))
            await self._record(delivery, SendResult(None, ErrorType.SECRET_ERROR, 0))
            return
        now = self._clock.now()
        message_id = format_id(IdPrefix.EVENT, delivery.event_id)
        headers = sign(secret, message_id, now, delivery.payload)
        # No await between this check and the client. What the client got counts as sent.
        too_late = now + self._time_needed >= delivery.lease_expires_at
        if self._stopping.is_set() or too_late:
            if await self._store("release", lambda: self._queue.release(delivery.claim), delivery):
                self._metrics.released()
            return
        result = await self._client.post(delivery.url, headers, delivery.payload)
        await self._record(delivery, result)

    async def _record(self, delivery: ClaimedDelivery, result: SendResult) -> None:
        logger.info(
            "Delivery %s attempt %d: %s, status %s, %d ms",
            _name(delivery),
            delivery.claim.attempt_number,
            result.error_type or "succeeded",
            result.status_code or "-",
            result.duration_ms,
        )
        recorded = await self._store(
            "result",
            lambda: self._queue.record(
                delivery.claim,
                status_code=result.status_code,
                error_type=result.error_type,
                duration_ms=result.duration_ms,
                retry_after=result.retry_after,
            ),
            delivery,
        )
        if recorded is None:
            return
        self._metrics.attempt(result.error_type or "succeeded", delivery.claimed_at, recorded.at)
        self._metrics.outcome(recorded.outcome, recorded.failure_reason)
        # A replay starts a new budget. The time until somebody replayed it says nothing about us.
        was_replayed = delivery.claim.attempt_number > delivery.claim.attempt_in_budget
        if recorded.outcome == "succeeded" and not was_replayed:
            self._metrics.arrived(delivery.accepted_at, recorded.at)

    async def _store[T](
        self, what: str, write: Callable[[], Awaitable[T | None]], delivery: ClaimedDelivery
    ) -> T | None:
        """Write to Postgres, trying again for a limited time that ends before the lease does.

        Returns None if nothing was written, or if nobody knows.
        Trying again is safe when the answer to a commit was lost: the second write matches nothing.
        """
        backoff = Backoff(0.1, 1.0)
        try:
            async with asyncio.timeout(self._options.result_timeout_seconds):
                while True:
                    try:
                        written = await write()
                        break
                    except DatabaseUnavailableError:
                        await asyncio.sleep(backoff.next())
        except TimeoutError:
            logger.error(
                "Delivery %s: gave up storing the %s, the lease will expire", _name(delivery), what
            )
            return None
        if not written:
            self._metrics.dropped(what)
            logger.warning("Delivery %s: dropped a late or repeated %s", _name(delivery), what)
            return None
        return written

    async def _sweep_loop(self) -> None:
        backoff = Backoff(0.5, 5.0)
        while not self._stopping.is_set():
            try:
                more = await self._sweep()
                backoff.reset()
                wait_seconds = 0 if more else self._options.sweep_interval_seconds
            except DatabaseUnavailableError:
                wait_seconds = backoff.next()  # already logged
            except Exception:
                logger.exception("Sweeping failed")
                wait_seconds = backoff.next()
            await self._wait(wait_seconds)

    async def _sweep(self) -> bool:
        """Sweep one round. Returns whether there may be more to do."""
        swept = await self._queue.sweep()
        if swept.reclaimed:
            self._changed.set()
        for item in swept.reclaimed:
            self._metrics.reclaimed(failed=item.status == "failed")
            name = format_id(IdPrefix.DELIVERY, item.delivery_id)
            logger.warning("Delivery %s: the lease expired, now %s", name, item.status)
        if swept.stopped:
            self._metrics.outcome("failed", "endpoint_disabled", len(swept.stopped))
            logger.info("Stopped %d deliveries of disabled endpoints", len(swept.stopped))
        now = asyncio.get_running_loop().time()
        if now < self._next_key_check:
            return swept.more
        count = await self._queue.count_endpoints_with_other_key()
        self._next_key_check = now + OTHER_KEY_CHECK_SECONDS
        if count:
            logger.warning(
                "%d endpoints have waiting deliveries, but their signing secrets need another"
                " encryption key than the one of this worker",
                count,
            )
        return swept.more

    async def _wait(self, seconds: float) -> None:
        """Wait, but not after stop() was called."""
        await _wait_for(self._stopping, seconds)

    async def _wait_for_change(self, seconds: float) -> None:
        """Wait until there may be something to claim. Limited, because others do not tell us."""
        await _wait_for(self._changed, seconds)


async def _wait_for(event: asyncio.Event, seconds: float) -> None:
    try:
        async with asyncio.timeout(seconds):
            await event.wait()
    except TimeoutError:
        pass


def _name(delivery: ClaimedDelivery) -> str:
    return format_id(IdPrefix.DELIVERY, delivery.claim.delivery_id)
