"""Entry point of the worker process."""

import asyncio
import logging
import random
import signal
import sys
from uuid import uuid4

from sqlalchemy.ext.asyncio import async_sessionmaker

from webhook_relay.clients.resolver import Resolver
from webhook_relay.clients.webhook import WebhookClient
from webhook_relay.clock import Clock, SystemClock
from webhook_relay.crypto import SecretCipher
from webhook_relay.database import Database, close_engine, create_engine
from webhook_relay.logging import configure_logging
from webhook_relay.metrics import MetricsPortError, WorkerMetrics, start_listener
from webhook_relay.repositories.queue import InFlightLimits
from webhook_relay.retry import Randomness, RetryPolicy
from webhook_relay.services.delivery_worker import DeliveryWorker, WorkerOptions
from webhook_relay.services.queue import DeliveryQueue
from webhook_relay.settings import (
    CLOSE_SECONDS,
    ConfigurationError,
    WorkerSettings,
    load_settings,
)

# One for the claim loop, one for the sweep loop, and three that all send slots share for storing
# results. No slot holds a connection while it sends.
DATABASE_CONNECTIONS = 5

logger = logging.getLogger(__name__)


def main() -> int:
    """Exit code 0 after a clean stop, 1 if the worker failed or cannot start."""
    configure_logging()
    try:
        settings = load_settings(WorkerSettings)
    except ConfigurationError as error:
        print(error, file=sys.stderr)
        return 1
    return 0 if asyncio.run(_run(settings)) else 1


async def _run(settings: WorkerSettings) -> bool:
    metrics = WorkerMetrics()
    try:
        # It answers until the process ends, so that the last results can still be scraped.
        start_listener(metrics.registry, settings.metrics_host, settings.metrics_port)
    except MetricsPortError as error:
        logger.error("%s", error)
        return False
    engine = create_engine(settings, max_connections=DATABASE_CONNECTIONS)
    database = Database(
        async_sessionmaker(engine, expire_on_commit=False), settings.database_timeout_seconds
    )
    worker = create_worker(settings, database, metrics=metrics)
    loop = asyncio.get_running_loop()
    for signal_number in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(signal_number, worker.stop)
    if settings.one_customer_can_fill_it():
        logger.warning(
            "One customer can fill all send slots of this worker, because"
            " MAX_IN_FLIGHT_PER_CUSTOMER is not less than SEND_SLOTS"
        )
    logger.info("Worker started")
    healthy = await worker.run()
    await close_engine(engine, CLOSE_SECONDS)
    logger.info("Worker stopped")
    return healthy


def create_worker(
    settings: WorkerSettings,
    database: Database,
    clock: Clock | None = None,
    randomness: Randomness = random.random,
    metrics: WorkerMetrics | None = None,
) -> DeliveryWorker:
    clock = clock or SystemClock()
    cipher = SecretCipher(settings.encryption_key_bytes())
    return DeliveryWorker(
        DeliveryQueue(
            database,
            clock,
            worker_id=uuid4(),
            key_id=cipher.key_id,
            lease_seconds=settings.lease_seconds,
            retry_policy=RetryPolicy(
                max_attempts=settings.max_attempts,
                base_seconds=settings.backoff_base_seconds,
                factor=settings.backoff_factor,
                max_seconds=settings.backoff_max_seconds,
                jitter=settings.backoff_jitter,
                retry_after_limit_seconds=settings.retry_after_limit_seconds,
                random=randomness,
            ),
            limits=InFlightLimits(
                endpoint=settings.max_in_flight_per_endpoint,
                customer=settings.max_in_flight_per_customer,
            ),
        ),
        cipher,
        WebhookClient(
            settings.url_policy(),
            # A lookup that hangs keeps its thread, so there is one for each slot.
            Resolver(settings.send_slots),
            request_timeout_seconds=settings.request_timeout_seconds,
            connect_timeout_seconds=settings.connect_timeout_seconds,
            max_response_bytes=settings.max_response_bytes,
            receiver_ca_file=settings.receiver_ca_file,
        ),
        clock,
        WorkerOptions(
            send_slots=settings.send_slots,
            claim_batch_size=settings.claim_batch_size,
            poll_interval_seconds=settings.poll_interval_seconds,
            sweep_interval_seconds=settings.sweep_interval_seconds,
            request_timeout_seconds=settings.request_timeout_seconds,
            result_timeout_seconds=settings.result_timeout_seconds,
        ),
        metrics or WorkerMetrics(),
    )


if __name__ == "__main__":
    sys.exit(main())
