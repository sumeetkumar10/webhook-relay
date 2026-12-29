# webhook-relay

A webhook delivery service, built in steps with Python, FastAPI and PostgreSQL. The goal: a customer
sends an event once, and the service stores it, signs it and delivers it to each of the customer's
endpoints, with retries and replay.

**Status: step 2 of 7. It accepts and stores events, but does not deliver them yet.** What works today:

- Creating customers and API keys, and revoking keys, from the command line
- Registering and reading endpoints over HTTP. Each endpoint gets a signing secret, which is shown
  once and stored encrypted.
- Sending an event over HTTP. It is stored together with one pending delivery per active endpoint, and
  sending it again with the same idempotency key is safe.
- Reading an event and its deliveries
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

3. Create a customer and an API key. The key is shown only once.

   ```bash
   uv run webhook-relay customers create --name "Example"
   uv run webhook-relay api-keys create --customer cus_...
   ```

4. Register an endpoint. The response contains its signing secret, also only once.

   ```bash
   curl http://localhost:8000/v1/endpoints \
     -H "Authorization: Bearer whr_..." \
     -H "Content-Type: application/json" \
     -d '{"url": "https://example.com/webhooks"}'
   ```

5. Send an event. The body is the payload, and `Idempotency-Key` is a name for this event that you
   choose. If you get no answer or a `503`, send exactly the same request again: it never creates a
   second event.

   ```bash
   curl http://localhost:8000/v1/events \
     -H "Authorization: Bearer whr_..." \
     -H "Content-Type: application/json" \
     -H "Idempotency-Key: order-1001-paid" \
     -d '{"type":"order.paid","data":{"order_id":"1001"}}'
   ```

6. Read the event and its deliveries. They stay `pending`, because nothing sends them yet.

   ```bash
   curl http://localhost:8000/v1/events/evt_... \
     -H "Authorization: Bearer whr_..."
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
