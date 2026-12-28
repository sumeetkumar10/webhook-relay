"""Builds the FastAPI application."""

import logging
import sys
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from webhook_relay.api import health
from webhook_relay.api.dependencies import Services
from webhook_relay.api.errors import install_error_handlers
from webhook_relay.database import close_engine, create_engine
from webhook_relay.logging import configure_logging
from webhook_relay.services.readiness import ReadinessService
from webhook_relay.settings import ApiSettings, ConfigurationError, load_settings

logger = logging.getLogger(__name__)


class RequestLogMiddleware:
    """Logs each request by its route template, because a real path can contain anything."""

    def __init__(self, app: ASGIApp) -> None:
        self._app = app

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
            duration_ms = (time.perf_counter() - started) * 1000
            logger.info("%s %s %d %.1fms", scope["method"], route, status_code, duration_ms)


def create_app(settings: ApiSettings) -> FastAPI:
    engine = create_engine(settings)

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        yield
        await close_engine(engine, settings.shutdown_timeout_seconds)

    app = FastAPI(title="webhook-relay", lifespan=lifespan)
    app.state.services = Services(
        readiness=ReadinessService(engine, settings.readiness_timeout_seconds),
    )
    app.add_middleware(RequestLogMiddleware)
    install_error_handlers(app)
    app.include_router(health.router)
    return app


def app_from_environment() -> FastAPI:
    """Entry point for uvicorn. Bad settings stop the process with a readable message."""
    configure_logging()
    try:
        settings = load_settings(ApiSettings)
    except ConfigurationError as error:
        sys.exit(str(error))
    return create_app(settings)
