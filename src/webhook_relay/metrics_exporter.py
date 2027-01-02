"""Entry point of the queue exporter, the only process that reads metrics from Postgres.

One is enough, however many workers run. It changes nothing, and no delivery depends on it.
"""

import asyncio
import logging
import signal
import sys

from sqlalchemy.ext.asyncio import async_sessionmaker

from webhook_relay.clock import SystemClock
from webhook_relay.database import Database, close_engine, create_engine
from webhook_relay.logging import configure_logging
from webhook_relay.metrics import MetricsPortError, listening, new_registry
from webhook_relay.services.queue_metrics import QueueMetrics, QueueMetricsService
from webhook_relay.settings import (
    CLOSE_SECONDS,
    ConfigurationError,
    ExporterSettings,
    load_settings,
)

logger = logging.getLogger(__name__)


def main() -> int:
    configure_logging()
    try:
        settings = load_settings(ExporterSettings)
        asyncio.run(_run(settings))
    except (ConfigurationError, MetricsPortError) as error:
        print(error, file=sys.stderr)
        return 1
    return 0


async def _run(settings: ExporterSettings) -> None:
    registry = new_registry()
    metrics = QueueMetrics(registry)
    with listening(registry, settings.metrics_host, settings.metrics_port):
        engine = create_engine(settings, max_connections=1)
        service = QueueMetricsService(
            Database(
                async_sessionmaker(engine, expire_on_commit=False),
                settings.database_timeout_seconds,
            ),
            SystemClock(),
            metrics,
            interval_seconds=settings.metrics_refresh_seconds,
            statement_timeout_seconds=settings.database_timeout_seconds,
        )
        loop = asyncio.get_running_loop()
        for signal_number in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(signal_number, service.stop)
        logger.info("Queue exporter started")
        await service.run()
        await close_engine(engine, CLOSE_SECONDS)
        logger.info("Queue exporter stopped")


if __name__ == "__main__":
    sys.exit(main())
