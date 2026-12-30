# Step 3 plan: worker (decisions of 2026-12-30 included, waiting for the final OK)

**Temporary file.** `docs/step-3-plan.md` is here only for review. It is removed from this branch
before the PR is ready for review. CLAUDE.md and docs/PLAN.md (sections 4, 6, 7.3, 7.6, 7.7, 7.8, 8
and 10) also apply in full. If they disagree with this file, stop and ask.

"Checked" means tried on 2026-12-30 in a scratch folder and a throwaway Postgres 18.7 container.
Nothing in the repo or the Compose database was touched.

## 0. Decisions

1. **`httpcore` becomes a direct dependency** (`httpcore>=1.0.9,<2`), so that the address is fixed
   through its public API.
2. **Workers claim only endpoints whose `secret_key_id` matches their own key.** Other deliveries wait
   until a worker with the right key runs. The warning about them is limited (section 7).
3. **A damaged secret fails its delivery at once**, with its own `failure_reason`, `secret_error`. It
   is never retried, in step 4 either, because it cannot repair itself. An operator fixes the cause
   and replays the delivery.
4. **Downgrading migration 0003 is refused** with a clear message if any attempt exists or any
   delivery is not `pending`. This is checked before anything changes (section 3).

Still open: the text of the three PLAN.md corrections, in section 13.

## 1. Branch and commits

Branch `feat/step-3-worker` from `main` at 1cadbfa, one PR. Each commit has its own tests.

1. Tables: migration 0003, models, `GET /v1/deliveries/{id}`
2. Signing
3. SSRF-safe client
4. Claim, result, release and sweep
5. Worker process, settings, Compose service
6. Demo receiver, CI delivery check, README, PLAN.md, CLAUDE.md status
7. Remove `docs/step-3-plan.md`, before the PR is ready for review

## 2. Files

New:

| File | Content |
|---|---|
| `migrations/versions/0003_worker.py` | Section 3 |
| `src/webhook_relay/worker.py` | Entry point: settings, signals, wiring, exit code |
| `src/webhook_relay/services/delivery_worker.py` | Claim loop, sweep loop, send slots, shutdown |
| `src/webhook_relay/services/deliveries.py` | Claim, record, release and sweep transactions; reading one delivery |
| `src/webhook_relay/repositories/queue.py` | SQL of section 4. The only queries that cross customers |
| `src/webhook_relay/repositories/attempts.py` | SQL for attempts |
| `src/webhook_relay/clients/webhook.py` | The one SSRF-safe client |
| `src/webhook_relay/clients/resolver.py` | DNS in a limited number of daemon threads |
| `src/webhook_relay/addresses.py` | Which addresses are public |
| `src/webhook_relay/signing.py` | Standard Webhooks headers |
| `src/webhook_relay/api/deliveries.py` | `GET /v1/deliveries/{id}` |
| `examples/receiver.py`, `compose.demo.yaml` | Section 10 |
| Tests | Section 11 |

Changed: `settings.py`, `database.py` (pool size), `models.py`, `errors.py`, `logging.py`,
`url_policy.py` (split parsing from the decision, so delivery can tell why a URL is refused),
`repositories/deliveries.py`, `services/events.py`, `api/app.py`, `api/dependencies.py`,
`api/events.py`, `api/schemas.py`, `compose.yaml`, `.env.example`, `ci.yml`, `pyproject.toml`,
`uv.lock`, existing tests, `README.md`, `docs/PLAN.md`, `CLAUDE.md`.

## 3. Table changes (migration 0003)

### deliveries

| Column | Type | Existing rows |
|---|---|---|
| `fence` | `bigint NOT NULL DEFAULT 0` | 0 |
| `lease_owner` | `uuid`, one per worker process | null |
| `lease_expires_at` | `timestamptz` | null |
| `attempts_total`, `attempts_in_budget` | `integer NOT NULL DEFAULT 0` | 0 |
| `failure_reason` | `text` | null |
| `updated_at` | `timestamptz NOT NULL DEFAULT now()` | copied from `created_at` |
| `completed_at` | `timestamptz` | null |
| `next_attempt_at` | now nullable | unchanged |

Checks:

- `status IN ('pending', 'in_flight', 'succeeded', 'failed')`
- `(next_attempt_at IS NULL) = (status IN ('succeeded', 'failed'))`
- `(completed_at IS NOT NULL) = (status IN ('succeeded', 'failed'))`
- `(lease_owner IS NOT NULL) = (status = 'in_flight')`, and the same for `lease_expires_at`
- `(failure_reason IS NOT NULL) = (status = 'failed')`, and it is `attempts_exhausted`,
  `secret_error`, `gone` or `endpoint_disabled` (the last two are used from step 4)
- `fence >= 0 AND attempts_in_budget >= 0 AND attempts_in_budget <= attempts_total`

Indexes: `(endpoint_id, next_attempt_at) WHERE status = 'pending'` and
`(lease_expires_at) WHERE status = 'in_flight'`.

### attempts

| Column | Type |
|---|---|
| `id` | `uuid`, primary key |
| `delivery_id` | `uuid NOT NULL`, foreign key |
| `attempt_number` | `integer NOT NULL`, at least 1, `UNIQUE (delivery_id, attempt_number)` |
| `outcome` | `in_progress`, `succeeded`, `failed`, `crashed` |
| `status_code` | `integer` |
| `duration_ms` | `integer`, set exactly for `succeeded` and `failed` |
| `error_type` | `text`, set exactly for `failed` and `crashed` |
| `started_at`, `finished_at` | `finished_at` is null exactly when `in_progress` |

Error types: `http_status`, `timeout`, `dns_error`, `connect_error`, `tls_error`, `connection_lost`,
`invalid_response`, `blocked_address`, `blocked_port`, `blocked_scheme`, `secret_error`,
`worker_crash`. No `CHECK` on them, so a new type needs no migration.

### On a database with pending deliveries

- **Checked:** 52,000 pending rows made by the real step 2 schema all stayed `pending` and due, with
  `updated_at = created_at`. The slowest statement, copying `updated_at`, took 1.1 s.
- The database defaults stay in place, so that an API still running the step 2 code can insert
  deliveries after the migration.
- The migration is one transaction and locks `deliveries`. `POST /v1/events` waits meanwhile, and
  gets `503` after 5 s. Nothing accepted is lost. Fine at this size, not for a very large table.
- **Downgrade** first locks `deliveries` and `attempts`, so that no worker can change them meanwhile.
  Then it checks. If any attempt exists or any delivery is not `pending`, it stops with a message that
  gives both counts, before any table has changed. The step 2 schema knows only `pending`. Turning
  finished deliveries back into `pending` would send them again, and deleting them would lose history.

## 4. SQL

Written as `text()` in the repositories. `status = 'pending'` is a literal, never a parameter.
**Checked:** with a bound status, a generic plan cannot use the partial index and scans the whole
table. SQLAlchemy binds values by default, so this is an easy mistake. A test guards it.

`:now` comes from the injected clock, read **before** the transaction starts. A slow transaction can
therefore only shorten a lease.

### Claim: one transaction, `READ COMMITTED`

```sql
-- 1. The customer whose turn it is
SELECT c.id FROM customers c
WHERE EXISTS (
  SELECT 1 FROM endpoints e
  CROSS JOIN LATERAL (
    SELECT 1 FROM deliveries d
    WHERE d.endpoint_id = e.id AND d.status = 'pending' AND d.next_attempt_at <= :now
    LIMIT 1) due
  WHERE e.customer_id = c.id AND e.status = 'active' AND e.secret_key_id = :key_id)
ORDER BY c.last_claimed_at ASC NULLS FIRST, c.id ASC
LIMIT 1
FOR NO KEY UPDATE OF c SKIP LOCKED;

-- 2. That customer's endpoint whose turn it is
SELECT e.id, e.url, e.secret_ciphertext, e.secret_key_id FROM endpoints e
WHERE e.customer_id = :customer_id AND e.status = 'active' AND e.secret_key_id = :key_id
  AND EXISTS (
    SELECT 1 FROM deliveries d
    WHERE d.endpoint_id = e.id AND d.status = 'pending' AND d.next_attempt_at <= :now)
ORDER BY e.last_claimed_at ASC NULLS FIRST, e.id ASC
LIMIT 1
FOR NO KEY UPDATE OF e SKIP LOCKED;

-- 3. (step 5: count in-flight deliveries here, as a separate statement)

-- 4. Lock and claim. :limit = min(batch size, free send slots)
WITH due AS MATERIALIZED (
  SELECT id FROM deliveries
  WHERE endpoint_id = :endpoint_id AND status = 'pending' AND next_attempt_at <= :now
  ORDER BY next_attempt_at
  LIMIT :limit
  FOR UPDATE SKIP LOCKED)
UPDATE deliveries d
SET status = 'in_flight', fence = d.fence + 1,
    lease_owner = :worker_id, lease_expires_at = :lease_expires_at,
    attempts_total = d.attempts_total + 1, attempts_in_budget = d.attempts_in_budget + 1,
    updated_at = :now
FROM due, events ev
WHERE d.id = due.id AND ev.id = d.event_id
RETURNING d.id, d.event_id, d.fence, d.attempts_total, ev.payload;

-- 5. One attempt per claimed delivery, then pass the turn on
INSERT INTO attempts (id, delivery_id, attempt_number, outcome, started_at)
VALUES (gen_random_uuid(), :delivery_id, :attempt_number, 'in_progress', :now);  -- executemany
UPDATE endpoints SET last_claimed_at = :now WHERE id = :endpoint_id;
UPDATE customers SET last_claimed_at = :now WHERE id = :customer_id;
```

- No customer found: nothing is due, or every such customer is locked. The worker waits for the poll.
- Customer found, but no endpoint or no delivery after locking (another worker was faster): both
  turns that were locked still move on, and the worker tries again at once, at most 3 times in a row.
  Then it waits for the poll, so that it cannot spin.

### Result

```sql
UPDATE deliveries
SET status = :status,                  -- 'succeeded' or 'failed'
    failure_reason = :failure_reason,  -- NULL, 'attempts_exhausted' or 'secret_error'
    next_attempt_at = NULL, lease_owner = NULL, lease_expires_at = NULL,
    completed_at = :now, updated_at = :now
WHERE id = :id AND status = 'in_flight' AND fence = :fence
RETURNING id;

-- Only if that matched a row
UPDATE attempts
SET outcome = :outcome, status_code = :status_code, error_type = :error_type,
    duration_ms = :duration_ms, finished_at = :now
WHERE delivery_id = :id AND attempt_number = :attempt_number AND outcome = 'in_progress';
```

No row matched: the delivery was taken over, or an earlier try did commit and only its answer was
lost. Both are safe. It is logged and dropped.

### Release

```sql
UPDATE deliveries
SET status = 'pending', fence = fence + 1, lease_owner = NULL, lease_expires_at = NULL,
    attempts_total = attempts_total - 1, attempts_in_budget = attempts_in_budget - 1,
    updated_at = :now
WHERE id = :id AND status = 'in_flight' AND fence = :fence
RETURNING id;

-- Only if that matched a row
DELETE FROM attempts
WHERE delivery_id = :id AND attempt_number = :attempt_number AND outcome = 'in_progress';
```

`next_attempt_at` stays as it was, so the delivery keeps its place.

### Sweep: batches of 100 until one is not full

```sql
WITH expired AS MATERIALIZED (
  SELECT id FROM deliveries
  WHERE status = 'in_flight' AND lease_expires_at <= :now
  ORDER BY lease_expires_at
  LIMIT 100
  FOR UPDATE SKIP LOCKED),
reclaimed AS (
  UPDATE deliveries d
  SET fence = d.fence + 1, lease_owner = NULL, lease_expires_at = NULL, updated_at = :now,
      status          = CASE WHEN d.attempts_in_budget < :max_attempts THEN 'pending' ELSE 'failed' END,
      next_attempt_at = CASE WHEN d.attempts_in_budget < :max_attempts THEN :retry_at END,
      failure_reason  = CASE WHEN d.attempts_in_budget < :max_attempts THEN NULL ELSE 'attempts_exhausted' END,
      completed_at    = CASE WHEN d.attempts_in_budget < :max_attempts THEN NULL ELSE :now END
  FROM expired WHERE d.id = expired.id
  RETURNING d.id, d.attempts_total, d.status)
UPDATE attempts a
SET outcome = 'crashed', error_type = 'worker_crash', finished_at = :now
FROM reclaimed r
WHERE a.delivery_id = r.id AND a.attempt_number = r.attempts_total AND a.outcome = 'in_progress'
RETURNING r.id, r.status;
```

### Waiting for another key: at startup and every 5 minutes, for the warning

```sql
SELECT count(*) FROM endpoints e
WHERE e.status = 'active' AND e.secret_key_id <> :key_id
  AND EXISTS (
    SELECT 1 FROM deliveries d
    WHERE d.endpoint_id = e.id AND d.status = 'pending' AND d.next_attempt_at <= :now);
```

Lock order: claiming takes customer, endpoint, delivery. The other three take only deliveries.

### Query plan

Data: 2,000 customers, 20,000 endpoints (18,000 active), 1,000,000 finished deliveries, 52,000
pending, of which 50,000 belong to one customer. Shared 2-core Codespace, warm cache, single runs.
These are for choosing a query, not benchmark results.

| Query | Plan | Time |
|---|---|---|
| 1. Customer search | Semi join; per active endpoint one index-only probe of the partial index; then sort | 29 to 58 ms |
| 2. Endpoint search | Index on active endpoints, 9 probes of the partial index | 0.1 ms |
| 4. Claim 10 | Partial index, stops after 10 rows; then primary keys | 11 ms, partly from disk |
| Sweep search | Partial index on `lease_expires_at` | 0.03 ms |

Core of the plan for query 1:

```
Limit -> LockRows -> Sort (c.last_claimed_at NULLS FIRST, c.id)
  -> Nested Loop Semi Join
       -> Seq Scan on customers c                                   (rows=2000)
       -> Nested Loop                                               (loops=2000)
            -> Index Scan using ix_endpoints_customer_id_active     (rows=8.79)
            -> Limit -> Index Only Scan using ix_deliveries_endpoint_id_due
                        Index Cond: (endpoint_id = e.id AND next_attempt_at <= now())
                        Heap Fetches: 0                             (loops=17588)
```

- **Finished deliveries cost nothing.** They are in neither partial index.
- **Why `LATERAL ... LIMIT 1`.** With a plain nested `EXISTS`, Postgres read all 52,000 pending rows
  for each claim, so claims would slow down as the backlog grows. This form grows only with the number
  of active endpoints, as section 7.6 says.
- **Two faster forms, not proposed now.** An index on `customers (last_claimed_at, id)` took 2 ms, but
  does not help an idle worker and is rewritten by every claim. A recursive walk over the partial
  index took 3 to 6 ms, but is much harder to read. With 20 customers neither matters. Step 6 measures
  claiming; the recursive form is the first thing to try if this search shows up.

The PR will contain the full plans, made again with the final code.

## 5. Worker loop and shutdown

```
worker_id = random UUID; slots = 50; active = set of delivery tasks

claim loop, until stopping:
    wait until a slot is free, or stopping
    claimed = claim(limit = min(batch, slots - len(active)))
    if stopping: release everything claimed; end
    start one task per claimed delivery
    wait if needed: poll with jitter if nothing was due, backoff after an error

delivery task:
    decrypt secret, sign
    if stopping, or too little of the lease is left: release; end
    outcome = client.send(...)        # no await between the check above and this call
    record outcome, with retries

sweep loop, until stopping:
    reclaim expired leases, every 5 min check for endpoints with another key id, wait 5 s
```

- **One claim at a time per worker**, so free slots are never counted twice. A claimed delivery always
  has a slot and is sent at once. There is no queue in memory.
- **Poll:** a random wait of 0.25 to 0.75 s when nothing is due.
- **Postgres down:** both loops back off from 0.5 to 5 s with jitter, then continue.
- **Lease check before sending:** a delivery is sent only if `now + request timeout + result timeout`
  is before its lease ends. This catches a worker that was frozen between claiming and sending.

**Unexpected errors.** Every delivery task and every round of both loops catches `Exception` and logs
its type and place, never its message. An unexpected error in a delivery task writes no result,
because nobody knows what was sent: the lease expires, the attempt becomes `crashed`, and the
delivery is retried until the maximum. Its slot is free at once.

**Recording a result with Postgres down.** The write is retried with a jittered backoff of 0.1 to 1 s.
One limit of 10 s covers all tries, including one that hangs. The lease check above guarantees that
this ends before the lease does. Releases use the same limit. If it gives up, the sweeper takes over,
and the receiver may get a duplicate.

**On `SIGTERM` or `SIGINT`:**

| Step | At most |
|---|---|
| 1. Stop claiming and sweeping; a claim already running may finish, so that we know its rows | 5 s |
| 2. Release what is claimed but not handed to the client | 10 s |
| 3. At the same time as 1 and 2: requests already started finish, and their results are recorded | 15 + 10 s |
| 4. Close the database connections, exit with code 0 | 2 s |
| **Total** (steps 1 and 2 run beside step 3) | **27 s**, grace period 30 s |

Compose takes `stop_grace_period` from the same variable as the setting, so they cannot differ.

**DNS threads.** Normal thread pool threads are joined when Python exits. **Checked:** a lookup that
hangs for 4 s delayed the exit by 4 s. So lookups run in daemon threads, at most one per send slot. A
hanging lookup keeps its thread. Compose sets `dns_opt: [timeout:2, attempts:2]`, so that lookups end
well before the request timeout.

## 6. Database connections

**5 per worker with 50 send slots**, fixed (pool size 5, no overflow):

| Use | Connections |
|---|---|
| Claim loop | 1 |
| Sweep loop | 1 |
| Results and releases, shared by all slots | 3 |

- A send slot needs a connection only for the short result transaction, never while sending. The
  secret, URL and payload are read during the claim.
- If 50 requests end together, their results queue for 3 connections. The wait counts towards the 10 s
  limit. Step 6 measures whether 3 are enough.
- Postgres allows 100 connections by default. The API uses at most 15, so several workers fit.
- Memory: at most 50 payloads of 256 KiB, about 13 MB.

## 7. Secrets that cannot be decrypted

| Case | What happens |
|---|---|
| Encrypted with another key (`secret_key_id` differs). Usually a wrong setting. | Not claimed. Stays `pending` and uses no attempt and no turn, until a worker with the right key runs. |
| Right key id, but damaged or copied from another row | Not sent. Attempt `failed` with `error_type` `secret_error`, delivery `failed` with `failure_reason` `secret_error`. Never retried. Logged with the delivery id only. |

- **Warning.** At startup and then every 5 minutes, each worker counts active endpoints that have due
  deliveries but another key id. If there are any, it logs one line with the count: at most one line
  per worker in 5 minutes, however many deliveries wait.
- **Damaged secret, repair.** An operator restores the stored secret, for example from a backup, and
  replays the delivery. Replay comes in step 4. Its bulk form can select `secret_error`.

Neither loops, neither blocks other endpoints, and the error carries no secret or ciphertext.

Signing uses the exact stored bytes, `webhook-id` = `evt_...`, and a new timestamp for each attempt.
**Checked:** openssl gives the same signature as the published Standard Webhooks test vector, which
the test will use.

## 8. SSRF-safe client

### Where the address is fixed

Versions in `uv.lock`: httpx 0.29.0, httpcore 1.0.9. In httpcore's `_async/connection.py`,
`AsyncHTTPConnection._connect`:

| Line | Code | Meaning for us |
|---|---|---|
| 117, 124 | `"host": self._origin.host`, then `self._network_backend.connect_tcp(**kwargs)` | The only place that opens a connection. Our backend gets the hostname and connects to the checked addresses instead. |
| 151-152 | `"server_hostname": sni_hostname or self._origin.host` | SNI and the certificate check use the hostname, because the URL is never changed |

httpx sets the `Host` header from the same URL (`_models.py:456`).

**Public API only.** `httpx.AsyncBaseTransport`, `httpcore.AsyncConnectionPool(network_backend=...)`,
`httpcore.AsyncNetworkBackend` and `httpcore.AnyIOBackend` are all exported. httpx's own
`AsyncHTTPTransport` has no such parameter; using it would mean changing its private `_pool`. So we
write a small transport (about 30 lines) that passes requests to an httpcore pool.

**Checked:** with a backend like this, the server saw SNI and `Host` with the hostname, no second DNS
lookup happened, and a wrong hostname and an unknown CA were both refused. Connecting by hostname
instead caused a second lookup.

A contract test still guards this. It sends a real HTTPS request for a hostname that only our resolver
knows. It fails if the backend is no longer used, or if SNI, `Host` or the certificate check change.

### One attempt

1. Parse the stored URL and check scheme and port again.
2. Resolve once. Reject if **any** address is not public. An IP address in the URL gets the same check.
3. New pool for this attempt: HTTP/1.1, one connection, no keep-alive, no retries.
4. The backend tries the addresses in order, at most 5 s each. It refuses any other host or port.
5. Send. `trust_env=False` (no proxies, no `.netrc`), no redirects, `Accept-Encoding: identity`.
6. The status decides. Then read at most 64 KiB of raw bytes, throw them away and close.

`asyncio.timeout(15)` covers all of it. Once a status has arrived, a later timeout or error does not
change the outcome.

### Which addresses are public

`ipaddress.is_global` is not enough. **Checked** on our Python 3.12.16: it says "global" for
`64:ff9b::7f00:1` (loopback in NAT64), `::127.0.0.1`, `fec0::1` and multicast. So an address must pass
**both** `is_global` and our own rules:

- IPv4: not in our own list of special ranges, including multicast and `192.88.99.0/24`
- IPv6: inside `2000::/3`, and not in our own list of special ranges
- IPv4-mapped and NAT64 (`64:ff9b::/96`): the IPv4 address inside must be public
- 6to4, Teredo and IPv4-compatible addresses: always rejected

### Certificates

- Two TLS contexts, made once at startup: public CAs (certifi), and public CAs plus the test CA. Only
  receivers on the allowlist get the second one.
- Checks cannot be switched off. `SSL_CERT_FILE` is ignored.

### Logs

httpx logs every full URL at `INFO`, and customers' URLs can contain tokens. `configure_logging` will
raise `httpx` and `httpcore` to `WARNING`. Our own lines have the delivery id, attempt number,
outcome, status code and duration, but no URL.

## 9. Settings

`WorkerSettings` and `ApiSettings` share a small base class for the five settings that both need.

| Setting (`WEBHOOK_RELAY_...`) | Default | Used by |
|---|---|---|
| `DATABASE_*`, `DATABASE_TIMEOUT_SECONDS` | as now, 5 | both |
| `ENCRYPTION_KEY`, `ALLOWED_ENDPOINT_PORTS`, `RECEIVER_ALLOWLIST` | as now | both |
| `RECEIVER_CA_FILE` | none | worker |
| `REQUEST_TIMEOUT_SECONDS` | 15 | worker |
| `CONNECT_TIMEOUT_SECONDS`, per address | 5 | worker |
| `MAX_RESPONSE_BYTES` | 65536 | worker |
| `RESULT_TIMEOUT_SECONDS` | 10 | worker |
| `LEASE_SECONDS` | 45 | worker |
| `SHUTDOWN_GRACE_SECONDS` | 30 | worker |
| `SEND_SLOTS` | 50 | worker |
| `CLAIM_BATCH_SIZE` | 10 | worker |
| `POLL_INTERVAL_SECONDS` | 0.5, plus or minus half | worker |
| `SWEEP_INTERVAL_SECONDS` | 5 | worker |
| `MAX_ATTEMPTS` | 10; only crashes count until step 4 | worker |
| `CRASH_RETRY_DELAY_SECONDS` | 10 | worker |

The worker does not start unless:

- `database timeout + request timeout + result timeout < lease` (5 + 15 + 10 < 45)
- `max(request timeout, database timeout) + result timeout + 2 < grace period` (27 < 30)
- `connect timeout <= request timeout`, and the CA file can be read if one is set

Compose service `worker`: same image, command `webhook-relay-worker` (new script entry), only the
variables above, no ports, starts after `migrate`.

## 10. Local receiver and README

- `examples/receiver.py`: standard library only. It imports nothing from `webhook_relay`, so its
  signature check is independent. It checks signature and timestamp, answers `204` or `400`, and prints
  the id, whether it was verified and whether it is a duplicate. It does not start without a secret.
- `compose.demo.yaml`: adds the receiver and puts exactly `receiver:8080` on the allowlist of API and
  worker. It applies only if someone passes it with `-f`. `compose.yaml` keeps an empty allowlist and
  the image does not contain the receiver.
- README: start with both files, register `http://receiver:8080/webhooks`, start the receiver with the
  secret, send an event, see `verified` in its log, and see `succeeded` at
  `GET /v1/deliveries/{id}`.
- The CI `compose` job runs the same steps, so the README stays true.

## 11. Tests

Real Postgres for everything that touches the queue. Receivers are local. Time comes from the clock.

**`test_migrations.py`**: 0003 on a database with pending step 2 deliveries, which are then really
claimed; step 2 inserts still work after it; downgrade with only pending rows; downgrade refused with
an attempt, and with a delivery that is not pending, each leaving schema and data unchanged; every new `CHECK`; both partial indexes.

**`test_claim.py`**
- Several workers at once never hold the same delivery
- A customer with a large backlog does not keep another waiting
- A new customer, and a new endpoint, go ahead of one with a constant backlog
- Never more than the free slots or the batch size
- A locked customer, endpoint or delivery is skipped without waiting (three tests)
- Claiming does not block `POST /v1/events` for the same customer
- Not claimed: disabled endpoint, not yet due, other key id
- An empty turn still passes the turn on
- With `plan_cache_mode = force_generic_plan`, claim and sweep use the partial indexes

**`test_results.py`**
- Late result after a reclaim **and a new claim** changes nothing
- Result after expiry but before the reclaim counts
- Recording twice changes nothing the second time
- Release: no attempt counted, row removed, due time unchanged, fence raised; an old fence releases nothing
- Sweep: retry after the fixed delay; `failed` at the maximum; two sweepers at once
- A delivery that crashes its worker every time ends as `failed`

**`test_worker.py`**
- Delivery to a local receiver, end to end
- While 50 requests are open: no connection checked out, no open transaction in `pg_stat_activity`
- An unexpected error in one delivery: the others arrive, the worker goes on, the lease recovers it
- Postgres down when recording: succeeds if it returns in time; gives up before the lease ends; a lost
  commit answer is harmless
- Postgres down while claiming: the worker recovers
- Damaged secret: `failed` with `failure_reason` `secret_error` after one attempt, others delivered,
  nothing leaked
- Other key id: stays `pending` without an attempt, one warning in 5 minutes with many deliveries
  waiting, delivered once a worker with the right key runs
- A frozen worker does not send once too little of its lease is left

**`test_worker_process.py`** (real processes): delivery verified by `examples/receiver.py`; `SIGTERM`
during a request finishes and records it, exit code 0; `SIGTERM` during a claim releases it; a hanging
DNS lookup does not delay the exit; bad settings stop it with a readable message.

**`test_signing.py`**: published test vector; exact bytes, including unusual spacing and non-ASCII; a
new timestamp for each attempt.

**`test_addresses.py`**: table of IPv4, IPv6, IPv4-mapped, NAT64, 6to4, Teredo, multicast and metadata
addresses, public and not.

**`test_webhook_client.py`**
- Contract test from section 8
- Mixed public and private answers; private literal address; DNS that changes between lookups
- First address refuses, second works
- Redirect not followed; proxy variables and `.netrc` ignored
- Certificate for the wrong hostname; test CA not trusted for a host outside the allowlist
- Port or scheme no longer allowed; allowlisted host on another port. The receiver sees no connection.
- Total deadline against one byte at a time, in headers and in body; `2xx` with a slow, endless or
  oversized body is a success; compressed body not unpacked
- Every error type

**Others**: `test_deliveries_api.py` (shape, attempts, other customer's gets `404`, `401`, `503`),
`test_settings.py` (each startup rule), `test_secret_leaks.py` (worker logs hold no secret, payload,
signature or URL), and existing tests that list the delivery statuses.

### Proof that the tests work

Three throwaway copies of the repo outside the workspace. I will report the output of each.

| Change in the copy | Must fail |
|---|---|
| Remove `fence = :fence` from the result | Late result after a reclaim and a new claim |
| Remove `SKIP LOCKED` | The three "skipped without waiting" tests |
| Connect to the hostname instead of the checked address | DNS that changes between lookups, and the contract test |

Removing `SKIP LOCKED` does **not** make two workers claim the same delivery. The second one waits,
then sees that the row is no longer `pending`. What breaks is that workers block each other, so that is
what those tests check.

## 12. New dependencies

| Package | Where | Note |
|---|---|---|
| `httpx` | runtime | Approved. Moves from dev, stays locked at 0.29.0. |
| `httpcore` | runtime, direct | Approved. Stays locked at 1.0.9. |

No others. Test certificates are made with `cryptography`, which we already have.

## 13. Changes to PLAN.md

All of them go into the documentation commit.

### Three corrections, to be confirmed

**1. Section 7.6, "Lease".** The claim itself can use up part of the lease.

- Now: "The total request timeout plus a margin for writing the result must be shorter than the lease.
  This is checked at startup."
- New: "The lease starts when the claim starts, so a slow claim uses up part of it. The database
  timeout, the total request timeout and the time limit for writing the result must together be shorter
  than the lease. This is checked at startup. A worker also checks before each request that enough of
  the lease is left, and otherwise releases the delivery."

**2. Section 7.8, "What counts as public".** 6to4 is outdated, and Python already treats it as not global.

- Now: "IPv4 addresses embedded in IPv6 (IPv4-mapped, NAT64, 6to4) are unwrapped and checked too."
- New: "IPv4 addresses embedded in IPv6 as IPv4-mapped or NAT64 addresses are unwrapped and checked too.
  6to4, Teredo and IPv4-compatible addresses are always rejected."

**3. Section 8, row "Worker, `SIGTERM`".** A duplicate is possible if Postgres is down at the same time.

- Now: "Releases unsent work, finishes started requests | None needed | No"
- New: "Releases unsent work, finishes started requests | None needed. If Postgres is also down, the
  lease expires. | Only if a result could not be written"

### Text for your decisions

**Section 7.6, new point "Encryption key".** "A worker claims only for endpoints whose `secret_key_id`
matches its own key. Deliveries of other endpoints stay `pending` and use no attempt. They wait until a
worker with the right key runs, however long that takes. Workers log a warning with the number of such
endpoints, at most once every 5 minutes. Without this rule, a worker with a wrong key would turn the
whole backlog into `failed`."

**Section 7.7, new point "Damaged secrets".** "If a secret has the right key id but cannot be decrypted,
nothing is sent and the delivery becomes `failed` with `secret_error` at once. It is never retried,
because it cannot repair itself. An operator fixes the cause and replays the delivery."

Matching small changes:

- Section 2: the guarantee that each delivery is attempted gets the limit "Waits while no worker has
  the endpoint's encryption key"
- Section 4: `failure_reason` also has `secret_error`; the example error types get the new ones
- Section 6: new row `in_flight` to `failed`, "Secret cannot be decrypted", attempt `failed`,
  `secret_error`, step 3
- Section 7.9: "Everything else is retried" gets the exception `secret_error`
- Section 8: one row for each of the two cases
- Section 10, step 4: a test that `secret_error` is not retried and can be replayed
- Defaults table: the new settings

### Good to know

- **Until step 4, one bad answer is final.** A single `500` or timeout marks a delivery `failed`, with
  no way to replay it yet. This follows the plan, and the README will say so clearly.
- **`attempts_exhausted` after one attempt** reads oddly in this step. It is what section 6 asks for.
- **`next_attempt_at` while `in_flight`** keeps the old due time, as section 4 requires. The API
  returns it unchanged, and the docs explain it.
