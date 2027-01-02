# CLAUDE.md

webhook-relay is a reliable webhook delivery service. Customers send an event once; the
service stores it, signs it and delivers it to each of their active endpoints, with retries,
replay of failed deliveries and in-flight limits. It is a public portfolio project.

The design, build order and acceptance criteria are in [docs/PLAN.md](docs/PLAN.md). Read the
relevant section before changing behaviour. If code and plan disagree, stop and ask.

**Status:** steps 1 (skeleton), 2 (events API), 3 (worker), 4 (retries and replay) and 5 (in-flight limits)
are built. Step 6 (metrics and baseline) is built, but the full load test has not run yet. Step 7 is
not built.

## Stack

- Python 3.12, FastAPI, Pydantic v2, httpx, SQLAlchemy 2.0 async, Alembic, PostgreSQL
- uv, ruff, mypy (strict), pytest, Docker Compose, GitHub Actions
- Later steps: Prometheus, Grafana, Locust (step 6), Kafka in KRaft mode, single node (step 7)
- Dev machine: 2-core GitHub Codespace, so keep containers and test runs small

## Commands

```bash
uv sync                          # install dependencies
docker compose up -d --build     # start Postgres, run migrations, start API and worker (needs .env)
uv run alembic upgrade head      # apply migrations by hand
uv run webhook-relay --help      # CLI: create customers and API keys
docker compose --profile metrics up -d --wait    # also Prometheus and Grafana (localhost:3000)
uv run python -m loadtest trial --only b         # one short load test run; "run" is the full test
uv run ruff check .
uv run ruff format --check .
uv run mypy
uv run pytest
```

## Code structure

- Direction of calls: `api -> services -> repositories / clients`. Never the other way.
- The worker, dispatcher and CLI are entry points like `api`: they call services too.
- Routers are thin: parse the request, call one service, shape the response.
- Only repositories contain SQL. Only clients talk to other systems.
- Everything is fully typed. No untyped functions, and no `Any` without a comment saying why.
- Configuration comes only from pydantic-settings. No `os.environ` anywhere else.

## Reliability rules

- Never lose an accepted event: the event and its deliveries commit before the API returns 202.
- Never hold a database transaction or row lock open during an HTTP or Kafka call.
- All outgoing HTTP requests go through the one SSRF-safe client. No exceptions.
- Take row locks in one order: customer, endpoint, delivery.
- Every write after a claim must match the delivery's current fence, or change nothing.
- Store, sign and send the exact payload bytes. Never parse and re-serialise them.
- Never log or return API keys, signing secrets or payloads. A new key or secret is shown
  once, when it is created.

## Testing

- No real external network. Receivers in tests are local and explicitly allowlisted.
- Queue, locking and concurrency tests run against real Postgres, never SQLite or mocks.
- Use the injected clock for time. No long sleeps.
- Every bug fix comes with a test that fails without the fix.
- Never change a test's expectation just to make it pass. If it looks wrong, explain and ask.

## Workflow

1. Plan first and wait for my OK before writing code.
2. One branch and one PR per build step. Never commit to `main`.
3. Before saying a step is done, run ruff check, ruff format --check, mypy and pytest, and
   report the real counts, including failures and skips.
4. Stop for review.
5. Commit, push and open a PR only when I ask. I merge myself.

## Guardrails

- Ask before adding a dependency or downloading anything over 10 MB.
- Versions pinned by hand must have been released at least 7 days ago.
- No secrets or real data in the repo, tests, logs or examples.
- Clean-room: only original work and public sources.
- No destructive git commands (force push, hard reset, branch deletion) without asking.
- Never invent benchmark numbers. Results stay empty until measured, with the hardware noted.
