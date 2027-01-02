# webhook-relay

A webhook delivery service, built in steps with Python, FastAPI and PostgreSQL. The goal: a customer
sends an event once, and the service stores it, signs it and delivers it to each of the customer's
endpoints, with retries and replay.

**Status: step 6 of 7. It accepts events, delivers them, retries and replays, limits the requests in
flight, and shows metrics. The load test is built, but has no results yet.** What works today:

- Creating customers and API keys, and revoking keys, from the command line
- Registering and reading endpoints over HTTP. Each endpoint gets a signing secret, which is shown
  once and stored encrypted.
- Sending an event over HTTP. It is stored together with one delivery per active endpoint, and sending it
  again with the same idempotency key is safe.
- Delivering events, signed as [Standard Webhooks](https://www.standardwebhooks.com/) describes. Several
  workers can share the work. If one crashes, another takes over when its lease expires.
- Retrying failed deliveries: up to 10 attempts over about 55 hours, with growing and slightly random waits.
  A receiver can ask for a longer wait with `Retry-After`.
- Listing deliveries that failed for good, and replaying one of them or all of an endpoint
- Disabling and enabling endpoints. Disabling is fast with any backlog, and enabling never releases a burst of
  old events. They are in the failed list and can be replayed.
- Limiting requests in flight to 5 per endpoint and 20 per customer, over all workers together, so that a slow
  or dead endpoint holds only its own share of the send slots
- Refusing to connect to private and internal addresses, checked again for every attempt
- Reading an event, its deliveries and their attempts
- Health and readiness checks
- Metrics for Prometheus, and a Grafana dashboard

**What the limits do not do.** They protect healthy customers from a few slow ones, not from any number: with the
defaults, three customers with four slow endpoints each fill all 50 send slots of a worker. Section 7.10 of the plan
has the details, and measurements with and without limits.

The design, its trade-offs and the remaining steps are in [docs/PLAN.md](docs/PLAN.md).

## Try it

This sends a real webhook to a small receiver on your machine, which checks its signature. You need Docker
with Compose, and [uv](https://docs.astral.sh/uv/) with Python 3.12. The devcontainer has all of them.

1. Copy the example settings, then fill in the two empty values. The file has a command for each.

   ```bash
   cp .env.example .env
   ```

2. Install the dependencies and start Postgres, the migrations, the API and a worker. The first line adds
   [compose.demo.yaml](compose.demo.yaml), which allows this one local receiver. Without it, only public
   `https` addresses are allowed.

   ```bash
   export COMPOSE_FILE=compose.yaml:compose.demo.yaml
   uv sync
   docker compose up --build --detach --wait api worker
   curl http://localhost:8000/readyz
   ```

3. Create a customer and an API key. The key is shown only once.

   ```bash
   uv run webhook-relay customers create --name "Example"
   uv run webhook-relay api-keys create --customer cus_...
   ```

4. Register the receiver as an endpoint. The response contains its signing secret, also only once.

   ```bash
   curl http://localhost:8000/v1/endpoints \
     -H "Authorization: Bearer whr_..." \
     -H "Content-Type: application/json" \
     -d '{"url": "http://receiver:8080/webhooks"}'
   ```

5. Start the receiver with that secret, and wait until it is ready.

   ```bash
   RECEIVER_SECRET=whsec_... docker compose up --detach --wait receiver
   ```

6. Send an event. The body is the payload, and `Idempotency-Key` is a name for this event that you
   choose. If you get no answer or a `503`, send exactly the same request again: it never creates a
   second event.

   ```bash
   curl http://localhost:8000/v1/events \
     -H "Authorization: Bearer whr_..." \
     -H "Content-Type: application/json" \
     -H "Idempotency-Key: order-1001-paid" \
     -d '{"type":"order.paid","data":{"order_id":"1001"}}'
   ```

7. See what the receiver got. It prints `verified` only if the signature is right.

   ```bash
   docker compose logs receiver
   ```

   ```text
   receiver-1  | listening on port 8080
   receiver-1  | verified: evt_..., 48 bytes, new
   ```

8. Read the event to find its delivery, then the delivery. Its status is `succeeded`, with one attempt.

   ```bash
   curl http://localhost:8000/v1/events/evt_... -H "Authorization: Bearer whr_..."
   curl http://localhost:8000/v1/deliveries/dlv_... -H "Authorization: Bearer whr_..."
   ```

### When a receiver fails

[compose.demo.yaml](compose.demo.yaml) also shortens the retries: 3 attempts, 1 and 4 seconds apart. The
defaults are far more patient.

1. Start the same receiver again, now answering every webhook with `500`.

   ```bash
   RECEIVER_SECRET=whsec_... RECEIVER_STATUS=500 docker compose up --detach --wait receiver
   ```

2. Send another event, with a new `Idempotency-Key`.

   ```bash
   curl http://localhost:8000/v1/events \
     -H "Authorization: Bearer whr_..." \
     -H "Content-Type: application/json" \
     -H "Idempotency-Key: order-1002-paid" \
     -d '{"type":"order.paid","data":{"order_id":"1002"}}'
   ```

3. After about 10 seconds, the receiver has seen it three times, always with the same id.

   ```bash
   docker compose logs receiver
   ```

   ```text
   receiver-1  | listening on port 8080
   receiver-1  | verified: evt_..., 48 bytes, answering 500
   receiver-1  | verified: evt_..., 48 bytes, answering 500
   receiver-1  | verified: evt_..., 48 bytes, answering 500
   ```

4. The delivery is now in the failed list, with the reason `attempts_exhausted`.

   ```bash
   curl "http://localhost:8000/v1/deliveries?status=failed" -H "Authorization: Bearer whr_..."
   ```

5. Repair the receiver, and replay the delivery.

   ```bash
   RECEIVER_SECRET=whsec_... docker compose up --detach --wait receiver
   curl -X POST http://localhost:8000/v1/deliveries/dlv_.../replay -H "Authorization: Bearer whr_..."
   ```

6. Read it again. Its status is `succeeded`, and all four attempts are still there.

   ```bash
   curl http://localhost:8000/v1/deliveries/dlv_... -H "Authorization: Bearer whr_..."
   ```

`POST /v1/endpoints/ep_.../replay-failed` replays all failed deliveries of an endpoint, and
`PATCH /v1/endpoints/ep_...` with `{"status": "disabled"}` stops them.

### More

The API is described at <http://localhost:8000/docs>. `docker compose down` stops everything and keeps
the data. After `unset COMPOSE_FILE`, the next `docker compose up` uses the strict defaults again, and
deliveries to the local receiver fail with `blocked_scheme`.

`docker compose up --detach --scale worker=2 worker` runs a second worker.

## Metrics

```bash
docker compose --profile metrics up --detach --wait
```

This adds Prometheus and Grafana, with about 640 MB to download the first time. The dashboard is at
<http://localhost:3000>, without a login. It can be looked at but not changed. Both are reachable only from
this machine, and the service never shows metrics on its public port.

`python3 monitoring/check.py --values` prints what every panel shows. Section 7.12 of the plan describes each
metric.

## Load test

```bash
uv run python -m loadtest trial --only a-low,b    # two short runs, to try it
uv run python -m loadtest run                     # the full test, about 1 h 45 min
```

It uses containers and a database of its own. If it is interrupted, the same command continues it. Method and
results are in section 11 of the plan.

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
