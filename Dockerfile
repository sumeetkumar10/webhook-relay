FROM ghcr.io/astral-sh/uv:0.14.0@sha256:63f073253f2826c7776cfd6072c08003422c4ada0ed87c7edc734ad2358f2c7f AS uv

FROM python:3.12.16-slim-bookworm@sha256:632b142d1919e68b62ff253ce73cec78dc0ea7ae7809f096f50e36311ac3d0b2 AS build
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_NO_CACHE=1 UV_PYTHON_DOWNLOADS=never
WORKDIR /app
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project
COPY LICENSE ./
COPY src ./src
RUN uv sync --locked --no-dev --no-editable
COPY alembic.ini ./
COPY migrations ./migrations
# The app user must be able to read these, whatever permissions the checkout has. Not COPY --chmod,
# because builder versions disagree on how it treats nested directories.
RUN chmod -R u=rwX,go=rX alembic.ini migrations

# Only for the load test, with: docker build --target load. A normal build skips it, so Locust is not
# in the image of the service.
FROM build AS load
RUN uv sync --locked --no-dev --group load --no-editable
COPY loadtest ./loadtest
RUN chmod -R u=rwX,go=rX /app
ENV PATH=/app/.venv/bin:$PATH PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/app

FROM python:3.12.16-slim-bookworm@sha256:632b142d1919e68b62ff253ce73cec78dc0ea7ae7809f096f50e36311ac3d0b2
RUN useradd --system --uid 10001 --no-create-home app
ENV PATH=/app/.venv/bin:$PATH PYTHONUNBUFFERED=1
WORKDIR /app
COPY --from=build /app/.venv ./.venv
COPY --from=build /app/alembic.ini ./
COPY --from=build /app/migrations ./migrations
USER app
EXPOSE 8000
CMD ["uvicorn", "webhook_relay.api.app:app_from_environment", "--factory", "--host", "0.0.0.0", "--port", "8000"]
