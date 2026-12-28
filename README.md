# webhook-relay

A webhook delivery service, built in steps with Python, FastAPI and PostgreSQL. The goal: a customer
sends an event once, and the service stores it, signs it and delivers it to each of the customer's
endpoints, with retries and replay.

**Status: step 1 of 7. It cannot accept or deliver events yet.** What works today:

- Health and readiness checks

The design, its trade-offs and the remaining steps are in [docs/PLAN.md](docs/PLAN.md).

## Run it

You need Docker with Compose, and [uv](https://docs.astral.sh/uv/) with Python 3.12. The devcontainer
has all of them.

1. Copy the example settings, then fill in the two empty values. The file has a command for each.

   ```bash
   cp .env.example .env
   ```

2. Install the dependencies and start Postgres, the migrations and the API.

   ```bash
   uv sync
   docker compose up --build --detach --wait api
   curl http://localhost:8000/readyz
   ```

The API is described at <http://localhost:8000/docs>. `docker compose down` stops everything and keeps
the data.

## Checks

```bash
uv run ruff check .
uv run ruff format --check .
uv run mypy
uv run pytest
```

The tests create their own temporary databases on the Compose Postgres server
(`docker compose up --detach --wait postgres`). Without it, the tests that need Postgres are skipped
locally. In CI they fail.

## License

[MIT](LICENSE)
