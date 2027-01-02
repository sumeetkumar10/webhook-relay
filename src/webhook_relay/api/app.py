"""Builds the FastAPI application."""

import logging
import sys
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from sqlalchemy.ext.asyncio import async_sessionmaker
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from webhook_relay.api import deliveries, endpoints, events, health
from webhook_relay.api.body import BodyLimits, CloseUnreadBodyMiddleware
from webhook_relay.api.dependencies import Services
from webhook_relay.api.errors import install_error_handlers
from webhook_relay.clock import Clock, SystemClock
from webhook_relay.crypto import SecretCipher
from webhook_relay.database import Database, close_engine, create_engine
from webhook_relay.logging import configure_logging
from webhook_relay.metrics import ApiMetrics, listening
from webhook_relay.services.api_keys import ApiKeyService
from webhook_relay.services.deliveries import DeliveryService
from webhook_relay.services.endpoints import EndpointService
from webhook_relay.services.events import EventService
from webhook_relay.services.readiness import ReadinessService
from webhook_relay.services.replay import ReplayService
from webhook_relay.settings import ApiSettings, ConfigurationError, load_settings

logger = logging.getLogger(__name__)


class RequestLogMiddleware:
    """Logs and counts each request by its route template, because a path can contain anything."""

    def __init__(self, app: ASGIApp, metrics: ApiMetrics) -> None:
        self._app = app
        self._metrics = metrics

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return
        started = time.perf_counter()
        status_code = 500

        async def send_and_note_status(message: Message) -> None:
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = message["status"]
            await send(message)

        try:
            await self._app(scope, receive, send_and_note_status)
        finally:
            route = getattr(scope.get("route"), "path", "(no route)")
            seconds = time.perf_counter() - started
            self._metrics.request(scope["method"], route, status_code, seconds)
            logger.info("%s %s %d %.1fms", scope["method"], route, status_code, seconds * 1000)


def create_app(
    settings: ApiSettings, clock: Clock | None = None, metrics: ApiMetrics | None = None
) -> FastAPI:
    clock = clock or SystemClock()
    metrics = metrics or ApiMetrics()
    engine = create_engine(settings)
    database = Database(
        async_sessionmaker(engine, expire_on_commit=False), settings.database_timeout_seconds
    )

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        with listening(metrics.registry, settings.metrics_host, settings.metrics_port):
            yield
            await close_engine(engine, settings.shutdown_timeout_seconds)

    app = FastAPI(title="webhook-relay", lifespan=lifespan)
    app.state.services = Services(
        body_limits=BodyLimits(settings.max_payload_bytes, settings.body_timeout_seconds),
        readiness=ReadinessService(engine, settings.readiness_timeout_seconds),
        api_keys=ApiKeyService(database, clock),
        endpoints=EndpointService(
            database,
            clock,
            SecretCipher(settings.encryption_key_bytes()),
            settings.url_policy(),
            settings.max_active_endpoints,
        ),
        events=EventService(database, clock, metrics),
        deliveries=DeliveryService(database),
        replay=ReplayService(
            database,
            clock,
            batch_size=settings.replay_batch_size,
            call_limit=settings.replay_call_limit,
        ),
    )
    app.add_middleware(CloseUnreadBodyMiddleware)
    app.add_middleware(RequestLogMiddleware, metrics=metrics)
    install_error_handlers(app)
    app.include_router(health.router)
    app.include_router(endpoints.router)
    app.include_router(events.router)
    app.include_router(deliveries.router)
    return app


def app_from_environment() -> FastAPI:
    """Entry point for uvicorn. Bad settings stop the process with a readable message."""
    configure_logging()
    try:
        settings = load_settings(ApiSettings)
    except ConfigurationError as error:
        sys.exit(str(error))
    return create_app(settings)
