# Step 4 plan: retries, failed list, replay and crash recovery

**Temporary file.** `docs/step-4-plan.md` is here only for review and is removed from this branch before
the PR is ready. CLAUDE.md and docs/PLAN.md also apply in full. Section 12 lists where this plan
disagrees with PLAN.md or adds to it. Approved on 2026-12-31, with two additions: the late failure in
section 2, and a fourth proof experiment in section 9.

"Measured" and "checked" mean: tried on 2026-12-30 in a throwaway Postgres 18.7 container with its
default settings (`fsync` and `synchronous_commit` on), on this Codespace (2 vCPUs of an AMD EPYC 7763,
7.8 GiB). These numbers compare designs on this machine. They are not benchmark results.

## 0. Decisions (all approved)

1. **Disabling uses a generation number** instead of one large transaction (section 2).
2. **A disable stops everything that was waiting, even if the endpoint is enabled again a moment later.**
   Those deliveries end as `endpoint_disabled` and can be replayed.
3. **`has_more` can be `true` with `replayed: 0`** for a few seconds after a disable, while stopping is
   still in progress.
4. **`GET /v1/endpoints` returns at most 50 endpoints by default.** Clients must follow `next_cursor`.
5. **`410` does not disable the endpoint** (PLAN.md open question 2, due in this step). I keep the
   current leaning.

## 1. Branch, commits and files

Branch `feat/step-4-retries` from `main` at 4f995b3, one PR. Each commit has its own tests.

1. Migration 0004, generations in fan-out and claiming
2. Backoff, `Retry-After`, `410`, settings; crashed attempts use the same backoff
3. Disabling and enabling, stopping in batches
4. Replay of one delivery, and bulk replay
5. Cursor, failed list, paging for endpoints
6. Crash tests with real processes, and the larger stress test
7. Demo, README, CI, PLAN.md, CLAUDE.md status
8. Remove `docs/step-4-plan.md`

| New file | Content |
|---|---|
| `migrations/versions/0004_retries_and_replay.py` | Section 3 |
| `src/webhook_relay/retry.py` | `RetryPolicy`: backoff, jitter and the `Retry-After` limit. No I/O. |
| `src/webhook_relay/retry_after.py` | Parses the header. No I/O. |
| `src/webhook_relay/api/paging.py` | The cursor, and strict reading of query parameters |
| `src/webhook_relay/services/replay.py` | Single and bulk replay |
| `tests/test_retry.py`, `test_retry_after.py`, `test_paging.py`, `test_disable.py`, `test_replay.py`, `test_failed_list.py`, `test_crash_recovery.py` | Section 9 |

Changed: `models.py`, `settings.py`, `errors.py`, `worker.py`, `clients/webhook.py` (hands on
`Retry-After`), `repositories/{queue,deliveries,endpoints}.py`,
`services/{queue,delivery_worker,endpoints,deliveries}.py`,
`api/{app,dependencies,endpoints,deliveries,errors,schemas}.py`, `compose.yaml`, `compose.demo.yaml`,
`.env.example`, `examples/receiver.py`, `ci.yml`, existing tests, `README.md`, `docs/PLAN.md`,
`CLAUDE.md`. No new dependencies.

## 2. Disabling an endpoint with a large backlog

### Measured: one transaction, as PLAN.md section 7.9 says

100,000 waiting deliveries:

| Situation | Result |
|---|---|
| Nothing else running, no time limit | median 3.4 s, 3.2 to 4.9 s (5 runs) |
| 4 connections inserting events, 5 s limit | `503` in 3 of 3 runs, nothing disabled |

On an idle machine it just fits. On a busy one it never succeeds, and a retry starts from zero. The
concern is confirmed.

### Design: generations

- `endpoints.generation` starts at 0. **Each disable raises it by one.** Enabling does not change it.
- `deliveries.endpoint_generation` is copied from the endpoint when the delivery is created, and again
  when it is replayed.
- Workers claim a delivery only if the endpoint is `active` **and** both numbers are equal.
- A waiting delivery with an older number is *stale*. It can never be claimed again. The sweeper moves
  stale deliveries to `failed` with `endpoint_disabled`, 500 per transaction.

So the disable changes one row, and that single commit already stops the whole backlog. The batches only
tidy up.

| Measured with 100,000 waiting | Result |
|---|---|
| Disable, with 4 connections inserting events and 2 claiming | median 14 ms, 11 to 30 ms (20 runs) |
| One stop batch of 500 | median 22 ms, slowest 316 ms (600 batches) |
| All 100,000 in batches of 100 / 500 / 1,000 / 2,000 | 9.5 / 4.8 / 4.4 / 4.2 s |

500 is the choice: larger batches save little time and hold their locks for longer.

### What is guaranteed

- **After the disable returns, no new attempt starts.** The disable and the claim lock the same endpoint
  row. A claim that is still open finishes first, and the disable waits for it (checked).
- **"Already started" means claimed:** the attempt row was committed before the disable. The request
  normally leaves within milliseconds. A worker that was frozen may send up to 20 s after its claim
  (lease minus request and result timeouts); after that it releases the delivery instead.
- A started attempt that succeeds ends as `succeeded`. If it fails, crashes or is released, the delivery
  returns to `pending` with its old generation, and the sweeper stops it.
- **That late failure can come after the endpoint was enabled again**, and also after a bulk replay already
  answered `has_more: false`, because an attempt in flight is neither failed nor waiting. The delivery then
  still ends in the failed list with `endpoint_disabled`, and a later replay delivers it. PLAN.md and the API
  description say so.
- **An event accepted during the disable** gets a delivery with the old generation, so it is stopped too,
  even if its transaction commits after the endpoint was enabled again (checked). It is not lost: it is
  in the failed list and can be replayed.
- Disabling a disabled endpoint changes nothing, also not the generation.

### Enabled again before the batches are done

- New events get the new generation and are delivered at once. They do not wait for the batches.
- Old deliveries are still stopped, never resumed. The result does not depend on how fast the client was.
- Until its batch runs, such a delivery is still shown as `pending`. Replaying it alone gives `409`
  `delivery_not_failed`. Bulk replay takes those already stopped and answers `has_more: true` while others
  remain.
- Stale rows do not slow down claiming: with 100,000 of them, a claim took 6 ms (median) with the new
  index and 64 ms with the current one.

### Stopping and the sweep loop

One round is one batch of expired leases (100), then one batch of stale deliveries (500), each in its own
transaction. Rounds repeat without a pause while either batch was full. Two changes follow:

- The loop checks for `SIGTERM` between rounds. Today `sweep()` runs until everything is done, which with a
  huge backlog could outlast the shutdown grace period.
- A large disable does not hold up reclaiming.

The sweeper looks once into the index for each endpoint that was ever disabled. With 10,000 such endpoints
and nothing to do, this took 14 ms (median). My first version of the query had no `ORDER BY` inside the
`LATERAL`. Postgres then read the whole table once per endpoint and passed the 5 s limit. The current
customer search has the same weakness, so both get the `ORDER BY`, and a test checks the plans.

### Alternatives

| Alternative | Why not |
|---|---|
| Refuse to enable until all is stopped | The client has to poll, and an event committed late is still missed |
| Compare `created_at` with a `disabled_at` time | Depends on clocks of several hosts and on commit order |
| Workers check only the status, sweeper cleans up | Enabling early releases part of the old backlog |
| Background job in the API | One more kind of work to recover; the sweeper already exists |

**Trade-off.** One more column on every delivery, one more rule in the claim, and `pending` can be out of
date for some seconds after a disable.

## 3. Migration 0004

```sql
ALTER TABLE endpoints ADD COLUMN generation bigint NOT NULL DEFAULT 0;
ALTER TABLE deliveries ADD COLUMN endpoint_generation bigint NOT NULL DEFAULT 0;
-- The API could not disable endpoints before. One that was disabled by hand must stay stopped.
UPDATE endpoints SET generation = 1 WHERE status = 'disabled';
ALTER TABLE endpoints ADD CONSTRAINT ck_endpoints_generation CHECK (generation >= 0);
ALTER TABLE deliveries ADD CONSTRAINT ck_deliveries_endpoint_generation
    CHECK (endpoint_generation >= 0);

CREATE INDEX ix_deliveries_endpoint_id_generation_next_attempt_at_pending
    ON deliveries (endpoint_id, endpoint_generation, next_attempt_at) WHERE status = 'pending';
DROP INDEX ix_deliveries_endpoint_id_next_attempt_at_pending;
CREATE INDEX ix_deliveries_customer_id_completed_at_id_failed
    ON deliveries (customer_id, completed_at, id) WHERE status = 'failed';
CREATE INDEX ix_deliveries_endpoint_id_completed_at_id_failed
    ON deliveries (endpoint_id, completed_at, id) WHERE status = 'failed';
CREATE INDEX ix_endpoints_customer_id_created_at_id ON endpoints (customer_id, created_at, id);
```

- **Locks.** Writes to both tables wait while the indexes are built. That is acceptable for this project
  and is noted in the migration.
- **Order of the update.** Stop step 3 workers and APIs before anyone disables an endpoint, because they do
  not know generations. Docker Compose replaces them together.
- **Downgrade** is refused with a clear message while any stale delivery is waiting: the older worker would
  send it. It checks under a table lock, before changing anything, as 0003 does.

## 4. SQL

All of it ran against the real schema. The status stays part of the text, so that partial indexes work.
`FINISH_DELIVERY`, `FINISH_ATTEMPT`, `RELEASE_DELIVERY`, `REMOVE_ATTEMPT` and `START_ATTEMPT` are unchanged.

### 4.1 Fan-out and claiming

Fan-out (`repositories/deliveries.py`) also copies `endpoints.generation` into `endpoint_generation`.

```sql
-- LOCK_NEXT_CUSTOMER
SELECT c.id FROM customers c
WHERE EXISTS (
    SELECT 1 FROM endpoints e
    CROSS JOIN LATERAL (
        SELECT 1 FROM deliveries d
        WHERE d.endpoint_id = e.id AND d.endpoint_generation = e.generation
            AND d.status = 'pending' AND d.next_attempt_at <= :now
        ORDER BY d.endpoint_id, d.endpoint_generation, d.next_attempt_at
        LIMIT 1
    ) due
    WHERE e.customer_id = c.id AND e.status = 'active' AND e.secret_key_id = :key_id
)
ORDER BY c.last_claimed_at ASC NULLS FIRST, c.id ASC
LIMIT 1
FOR NO KEY UPDATE OF c SKIP LOCKED;

-- LOCK_NEXT_ENDPOINT
SELECT e.id, e.url, e.secret_ciphertext, e.secret_key_id, e.generation FROM endpoints e
WHERE e.customer_id = :customer_id AND e.status = 'active' AND e.secret_key_id = :key_id
    AND EXISTS (
        SELECT 1 FROM deliveries d
        WHERE d.endpoint_id = e.id AND d.endpoint_generation = e.generation
            AND d.status = 'pending' AND d.next_attempt_at <= :now
    )
ORDER BY e.last_claimed_at ASC NULLS FIRST, e.id ASC
LIMIT 1
FOR NO KEY UPDATE OF e SKIP LOCKED;

-- CLAIM_DUE
WITH due AS MATERIALIZED (
    SELECT id FROM deliveries
    WHERE endpoint_id = :endpoint_id AND endpoint_generation = :generation
        AND status = 'pending' AND next_attempt_at <= :now
    ORDER BY next_attempt_at
    LIMIT :limit
    FOR UPDATE SKIP LOCKED
)
UPDATE deliveries d
SET status = 'in_flight', fence = d.fence + 1,
    lease_owner = :worker_id, lease_expires_at = :lease_expires_at,
    attempts_total = d.attempts_total + 1, attempts_in_budget = d.attempts_in_budget + 1,
    updated_at = :now
FROM due, events ev
WHERE d.id = due.id AND ev.id = d.event_id
RETURNING d.id, d.event_id, d.fence, d.attempts_total, d.attempts_in_budget, ev.payload;
```

`COUNT_ENDPOINTS_WITH_OTHER_KEY` gets the same `endpoint_generation = e.generation` condition.

### 4.2 Retry after a failed attempt

Followed by the existing `FINISH_ATTEMPT` with outcome `failed`, in the same transaction.

```sql
-- RETRY_DELIVERY
UPDATE deliveries
SET status = 'pending', next_attempt_at = :retry_at, lease_owner = NULL, lease_expires_at = NULL,
    updated_at = :now
WHERE id = :delivery_id AND status = 'in_flight' AND fence = :fence
RETURNING id;
```

### 4.3 Expired leases

Each delivery needs its own due time, so this becomes two statements in one transaction. Python works out
the times between them; there is no I/O in between. `retry_at` is null if no attempts are left.

```sql
-- LOCK_EXPIRED
SELECT id, fence, attempts_in_budget FROM deliveries
WHERE status = 'in_flight' AND lease_expires_at <= :now
ORDER BY lease_expires_at
LIMIT :limit
FOR UPDATE SKIP LOCKED;

-- RECLAIM
WITH expired AS (
    SELECT * FROM unnest(:ids, :fences, :retry_ats) AS t (id, fence, retry_at)
),
reclaimed AS (
    UPDATE deliveries d
    SET status = CASE WHEN x.retry_at IS NULL THEN 'failed' ELSE 'pending' END,
        failure_reason = CASE WHEN x.retry_at IS NULL THEN 'attempts_exhausted' END,
        completed_at = CASE WHEN x.retry_at IS NULL THEN CAST(:now AS timestamptz) END,
        next_attempt_at = x.retry_at,
        fence = d.fence + 1, lease_owner = NULL, lease_expires_at = NULL, updated_at = :now
    FROM expired x
    WHERE d.id = x.id AND d.status = 'in_flight' AND d.fence = x.fence
    RETURNING d.id, d.attempts_total, d.status
)
UPDATE attempts a
SET outcome = 'crashed', error_type = 'worker_crash', finished_at = :now
FROM reclaimed r
WHERE a.delivery_id = r.id AND a.attempt_number = r.attempts_total AND a.outcome = 'in_progress'
RETURNING r.id, r.status;
```

### 4.4 Disable, enable and stop

```sql
-- DISABLE_ENDPOINT. No row: a second query tells "already disabled" (200) from "not found" (404).
UPDATE endpoints
SET status = 'disabled', generation = generation + 1, updated_at = :now
WHERE customer_id = :customer_id AND id = :endpoint_id AND status = 'active'
RETURNING id, url, status, created_at, updated_at;

-- Enable: four separate statements, so that the count sees what was committed before the lock.
SELECT id FROM customers WHERE id = :customer_id FOR NO KEY UPDATE;
SELECT status, generation FROM endpoints
WHERE customer_id = :customer_id AND id = :endpoint_id FOR NO KEY UPDATE;   -- LOCK_ENDPOINT
SELECT count(*) FROM endpoints WHERE customer_id = :customer_id AND status = 'active';
UPDATE endpoints SET status = 'active', updated_at = :now
WHERE customer_id = :customer_id AND id = :endpoint_id
RETURNING id, url, status, created_at, updated_at;

-- STOP_STALE
WITH stale AS MATERIALIZED (
    SELECT w.id FROM endpoints e
    CROSS JOIN LATERAL (
        SELECT d.id FROM deliveries d
        WHERE d.endpoint_id = e.id AND d.status = 'pending'
            AND d.endpoint_generation < e.generation
        ORDER BY d.endpoint_id, d.endpoint_generation, d.next_attempt_at
        LIMIT :limit
        FOR UPDATE SKIP LOCKED
    ) w
    WHERE e.generation > 0
    LIMIT :limit
)
UPDATE deliveries d
SET status = 'failed', failure_reason = 'endpoint_disabled', fence = d.fence + 1,
    next_attempt_at = NULL, completed_at = :now, updated_at = :now
FROM stale
WHERE d.id = stale.id
RETURNING d.id;
```

- Registering and enabling both lock the customer first, so requests that arrive together take turns and
  the limit is exact. Enabling an active endpoint returns before the count, so it works at the limit too.
- `STOP_STALE` needs no endpoint lock. Generations only go up, so a waiting delivery that is stale stays
  stale.

### 4.5 Replay

```sql
-- Single: find the endpoint, then LOCK_ENDPOINT, then REPLAY_ONE.
SELECT endpoint_id FROM deliveries WHERE customer_id = :customer_id AND id = :delivery_id;

-- REPLAY_ONE
UPDATE deliveries
SET status = 'pending', fence = fence + 1, endpoint_generation = :generation,
    attempts_in_budget = 0, next_attempt_at = :now, failure_reason = NULL, completed_at = NULL,
    updated_at = :now
WHERE customer_id = :customer_id AND id = :delivery_id AND status = 'failed'
RETURNING id, event_id, endpoint_id, status, next_attempt_at, failure_reason,
    created_at, updated_at, completed_at;

-- Bulk, one transaction per batch: LOCK_ENDPOINT, then REPLAY_BATCH.
WITH chosen AS MATERIALIZED (
    SELECT id, completed_at FROM deliveries
    WHERE endpoint_id = :endpoint_id AND status = 'failed' AND completed_at <= :started
        AND (completed_at, id) > (:after_time, :after_id)
        AND (CAST(:reason AS text) IS NULL OR failure_reason = :reason)
    ORDER BY completed_at, id
    LIMIT :limit
    FOR UPDATE
)
UPDATE deliveries d
SET status = 'pending', fence = d.fence + 1, endpoint_generation = :generation,
    attempts_in_budget = 0, next_attempt_at = :now, failure_reason = NULL, completed_at = NULL,
    updated_at = :now
FROM chosen
WHERE d.id = chosen.id
RETURNING chosen.completed_at, d.id;

-- HAS_MORE, in the transaction of the last batch
SELECT EXISTS (
    SELECT 1 FROM deliveries
    WHERE endpoint_id = :endpoint_id AND status = 'failed' AND completed_at <= :started
        AND (CAST(:reason AS text) IS NULL OR failure_reason = :reason)
) OR (
    (CAST(:reason AS text) IS NULL OR :reason = 'endpoint_disabled') AND EXISTS (
        SELECT 1 FROM deliveries
        WHERE endpoint_id = :endpoint_id AND status = 'pending'
            AND endpoint_generation < :generation
    )
);
```

- `:started` is read once per call. A delivery that fails again later is newer and is left alone.
- `:after_time, :after_id` continue behind the previous batch, so rows that a filter skipped are not read
  again.
- Measured: 10,000 replayed in 0.42 s, in 20 batches (median 20 ms).

### 4.6 Lists

```sql
-- Failed list, newest first. The first page has no cursor condition.
SELECT ... FROM deliveries
WHERE customer_id = :customer_id AND status = 'failed'
    [AND endpoint_id = :endpoint_id]
    [AND (completed_at, id) < (:cursor_time, :cursor_id)]
ORDER BY completed_at DESC, id DESC
LIMIT :limit + 1;

-- Endpoints, oldest first
SELECT ... FROM endpoints
WHERE customer_id = :customer_id [AND (created_at, id) > (:cursor_time, :cursor_id)]
ORDER BY created_at, id
LIMIT :limit + 1;
```

### Lock order

| Transaction | Customer | Endpoint | Delivery |
|---|---|---|---|
| Claim | 1, skip locked | 2, skip locked | 3, skip locked |
| Enable, register | 1 | 2 | |
| Disable | | 1 | |
| Replay, single or one batch | | 1 | 2 |
| Result, release | | | 1 |
| Reclaim, stop | | | 1, skip locked |

Nobody goes back, so there is no cycle. Accepting an event takes only `KEY SHARE` locks, which do not
conflict with `NO KEY UPDATE`.

## 5. Retries

**What happens to a failed attempt**

| Result | Delivery |
|---|---|
| `secret_error` | `failed`, `secret_error`, at once |
| `410` | `failed`, `gone`, at once, also on the last attempt |
| Anything else, budget used up | `failed`, `attempts_exhausted` |
| Anything else, or a crash | `pending`, due after the delay below |

**Delay** after attempt *n* of the budget, where `random()` gives a number from 0 up to but not
including 1:

```text
plain = min(max, base * factor^(n-1))
own   = plain * (1 + jitter * random())
delay = max(own, min(retry_after, limit))
```

Defaults without jitter: 10 s, 40 s, 2 min 40 s, 10 min 40 s, 42 min 40 s, 2.8 h, 11.4 h, 20 h, 20 h.
Together about 55 hours.

- **Injected randomness.** `RetryPolicy` takes `random: Callable[[], float]`, with `random.random` in
  `worker.py`. Tests pass a fixed list of numbers and compare exact times.
- **One policy for both.** Failed and crashed attempts call the same method. The claim returns
  `attempts_in_budget`, which cannot change while the fence is valid.
- `WEBHOOK_RELAY_CRASH_RETRY_DELAY_SECONDS` is removed everywhere. An old `.env` that still has it is
  ignored.

**`Retry-After`** comes from a stranger, so the rule is: *anything unusual is ignored, and our own backoff
applies.* It can only lengthen a wait, and never beyond the limit. It is read only on `429` and `503`, and
is never logged or stored. The client hands on the raw bytes, because httpx would join repeated headers
into one string.

| Value | Result |
|---|---|
| `120` | 120 s, if longer than our own backoff |
| `0`, or less than our backoff | Our backoff |
| `99999999999999999999` | The limit, 24 h |
| Longer than 64 bytes, digits or not | Ignored before parsing. Python refuses to parse more than 4,300 digits. |
| `-5`, `+5`, `5.5`, `5s`, `1e9`, empty, not ASCII | Ignored |
| `Fri, 01 Jan 2027 00:00:00 GMT` | Time until then by our clock |
| A date in the past | Ignored |
| `Fri, 31 Dec 9999 23:59:59 GMT` | The limit |
| 31 February, hour 25, second 60, another time zone | Ignored |
| The two obsolete date formats of RFC 9110 | Ignored (section 12, point 6) |
| The header more than once, even with equal values | Ignored |

Dates are matched by one strict pattern with our own month table. `strptime` depends on the locale, and
`parsedate_to_datetime` accepts far more than HTTP allows.

## 6. API

All routes need the API key. Another customer's resource gives the same `404` as one that does not exist.
All can return `401` and `503`; those with a body also `408` and `413`.

### `PATCH /v1/endpoints/{id}`

```json
{"status": "disabled"}
```

| Case | Response |
|---|---|
| Changed, or already in that state | `200` with the endpoint, as in `GET` |
| Enabling at the active endpoint limit | `409` `endpoint_limit_reached` |
| Unknown or another customer's endpoint | `404` `not_found` |
| Missing, unknown or extra field, other value | `422` `invalid_request` |

After a `503` the change may or may not be stored. Sending it again is safe.

### `GET /v1/deliveries?status=failed`

Optional: `endpoint_id`, `limit` (1 to 100, default 50), `cursor`. Newest failure first.

```json
{
  "deliveries": [
    {
      "id": "dlv_...", "event_id": "evt_...", "endpoint_id": "ep_...",
      "status": "failed", "failure_reason": "attempts_exhausted", "next_attempt_at": null,
      "created_at": "...", "updated_at": "...", "completed_at": "..."
    }
  ],
  "next_cursor": null
}
```

| Case | Response |
|---|---|
| Nothing failed | `200` with an empty list |
| `status` missing or not `failed`; bad `limit`; malformed `endpoint_id`; unknown or repeated parameter | `400` `invalid_parameter` |
| Broken cursor | `400` `invalid_cursor` |
| Unknown or another customer's endpoint | `404` `not_found` |

Unknown parameters are refused, because a typo in `endpoint_id` would otherwise list everything.

### `GET /v1/endpoints`

Optional `limit` and `cursor`, with the same rules and errors. The response gains `next_cursor`.

### `POST /v1/deliveries/{id}/replay`

No body.

| Case | Response |
|---|---|
| Replayed | `202` with the delivery, now `pending` |
| Endpoint disabled (checked first) | `409` `endpoint_disabled` |
| Not `failed`, or a second replay at the same time | `409` `delivery_not_failed` |
| Unknown or another customer's delivery | `404` `not_found` |

After a lost response, trying again gives `409` `delivery_not_failed`, or a second replay if the delivery
has failed again since.

### `POST /v1/endpoints/{id}/replay-failed`

As in PLAN.md section 5, with an optional body `{"failure_reason": "gone"}`.

| Case | Response |
|---|---|
| Endpoint active | `202` `{"replayed": 1200, "has_more": false}` |
| Endpoint disabled at the start | `409` `endpoint_disabled` |
| Endpoint disabled partway | `202` with the count so far and `has_more: true` |
| Unknown failure reason | `400` `invalid_failure_reason` |
| Body has another wrong shape | `422` `invalid_request` |
| Unknown or another customer's endpoint | `404` `not_found` |
| Postgres fails partway | `503`. Finished batches stay replayed, and calling again is safe. |

- A call starts no new batch after 10 s and then answers `has_more: true`. The longest request is
  therefore 5 s (key) + 10 s (body) + 10 s + 5 s (last batch) = 30 s.
- `replayed: 0` with `has_more: true` means that deliveries are still being stopped. The client should
  wait a second and call again.

### Cursor

33 bytes in base64url, always 44 characters:

| Bytes | Content |
|---|---|
| 1 | Version |
| 8 | Time of the last row in microseconds, signed |
| 16 | Id of the last row |
| 8 | Start of the SHA-256 of: the name of the list, customer id, endpoint filter and the bytes above |

- **Broken cursors.** Wrong length or alphabet, a changed character, a time out of range, or a cursor of
  another list, filter or customer: always `400` `invalid_cursor`. Changing `limit` between pages is fine.
- **Other customers.** The checksum only finds mistakes; it has no secret. What protects the data is that
  every query filters by the customer of the API key. A forged cursor can only choose another position in
  the caller's own list.
- **Stable while rows change.** The cursor is a position, not a row number. A row that stays failed during
  the whole listing appears exactly once. Replayed rows disappear. New failures come before the first page
  and show up in the next listing. The last row of a page may be replayed without breaking its cursor.
- **Limit of this.** `completed_at` is set just before the commit. A row that commits a moment late may
  sort before a page that was already read. It appears in the next listing.

## 7. Settings

| Setting `WEBHOOK_RELAY_...` | Used by | Default | Allowed |
|---|---|---|---|
| `MAX_ATTEMPTS` (exists) | Worker | 10 | 1 to 100 |
| `BACKOFF_BASE_SECONDS` | Worker | 10 | over 0, up to 3,600 |
| `BACKOFF_FACTOR` | Worker | 4 | 1 to 10 |
| `BACKOFF_MAX_SECONDS` | Worker | 72,000 (20 h) | over 0, up to 604,800 |
| `BACKOFF_JITTER` | Worker | 0.2 | 0 to 1 |
| `RETRY_AFTER_LIMIT_SECONDS` | Worker | 86,400 (24 h) | over 0, up to 1,209,600 |
| `REPLAY_BATCH_SIZE` | API | 500 | 1 to 1,000 |
| `REPLAY_CALL_LIMIT` | API | 10,000 | 1 to 100,000 |
| `CRASH_RETRY_DELAY_SECONDS` | Worker | **removed** | |

Not configurable: stop batch 500, page size 50 (at most 100), 10 s for starting replay batches,
`Retry-After` length 64 bytes.

**Startup checks.** The process stops with a readable message that names the settings if:

- `BACKOFF_BASE_SECONDS` is more than `BACKOFF_MAX_SECONDS`
- `RETRY_AFTER_LIMIT_SECONDS` is less than `BACKOFF_MAX_SECONDS × (1 + BACKOFF_JITTER)`. The defaults are
  exactly equal, so the check allows for rounding (1 ms).
- `REPLAY_BATCH_SIZE` is more than `REPLAY_CALL_LIMIT`

The largest possible backoff, factor 10 and 100 attempts, does not overflow (checked).

## 8. Crash recovery

Real worker processes, killed with `SIGKILL`. A small patch, as in the existing process tests, makes the
worker wait at the exact point. Each test then starts a second worker, checks that the event arrives, and
compares the attempts and the requests the receiver saw.

| Killed | Left behind | Duplicate possible | Expected at the receiver |
|---|---|---|---|
| Before the claim commits | `pending`, no attempt | No | 1 request |
| After the claim, before sending | `in_flight`, attempt later `crashed` | No | 1 request |
| While sending: the receiver has the request but has not answered | Same | **Yes** | 2 requests, same `webhook-id` |
| After the answer, before the result commits | Same | **Yes** | 2 requests, same `webhook-id` |
| After the result committed | `succeeded` | No | 1 request |
| While storing a retry | Same as "before the result commits" | **Yes** | 2 requests, same `webhook-id` |
| During a stop batch | The batch rolls back, another worker repeats it | No | 0 requests |

**No accepted event is lost.** One more test accepts 60 events through the event service while two workers
run, and kills and restarts workers at random moments (fixed seed). At the end, every accepted event must
have reached the receiver, every delivery must be `succeeded`, and a duplicate may appear only where an
attempt is `crashed`.

## 9. Tests

New tests use the manual clock, except those with real processes and the stress test.

**`test_retry.py`**
- Exact delays for attempts 1 to 10 with random values 0, 0.5 and just under 1; the maximum is kept
- `Retry-After` below our backoff, above it, above the limit
- Largest allowed settings do not overflow

**`test_retry_after.py`**
- Every row of the table in section 5, and random bytes: never an error, never negative

**`test_results.py`** (extended)
- A failure becomes `pending` with the exact due time and one `failed` attempt; the last one is final
- `410` and `secret_error` are final at once; `400`, `401`, `404`, `429`, `500` and `503` are retried
- **Late failure after a reclaim and a new claim changes nothing**
- Recording a retry twice changes nothing the second time
- Crashed attempts: exact backoff, growing; different due times within one batch; `failed` at the maximum
- `test_failure_is_final` and the test for the fixed crash delay describe step 3 behaviour that PLAN.md
  ends in step 4. They are replaced by the tests above.

**`test_claim.py`** (extended)
- Not claimed: older generation, also when the endpoint is active again
- With several thousand rows, fresh statistics and sequential scans allowed, claiming and stopping use
  their index. The existing test switches sequential scans off, so it cannot see the problem from
  section 2.

**`test_worker.py`, `test_webhook_client.py`** (extended)
- A receiver that fails twice and then recovers gets the event, with three attempts
- `Retry-After` of a real response sets the due time; repeated headers arrive as separate values
- `SIGTERM` during a long stop ends within the shutdown time

**`test_disable.py`**
- Waiting deliveries stop with `endpoint_disabled`, including those waiting for a retry
- With more than one batch waiting, nothing is claimed after the disable, before any batch has run
- The disable waits for an open claim; that attempt finishes and can succeed; if it fails, it is stopped
- An event accepted during the disable is stopped, also if it commits after enabling
- **Enabled before the batches are done**: new events arrive, old ones are stopped, none is sent
- An attempt in flight during the disable fails after enabling and after a bulk replay that answered
  `has_more: false`: the delivery ends in the failed list, and a later replay delivers it
- Disabling twice, enabling twice; a disable is not blocked by an open event
- Two sweepers stop each delivery once; a locked delivery is skipped
- Enabling at the limit gets `409`; enabling an active endpoint at the limit gets `200`
- **Several enables at once, and enables mixed with registrations, end with exactly the limit**; the same
  race forced with an open transaction
- `404` for unknown, malformed and foreign ids; `422` for wrong bodies

**`test_replay.py`**
- Replay delivers, old attempts stay, numbering goes on, budget starts again, fence goes up
- **Two concurrent replays: one `202`, one `409`**; `pending`, `in_flight` and `succeeded` get `409`
- `409` while the endpoint is disabled, then `202` after enabling
- `secret_error`: not retried; delivered by a replay once the secret is repaired
- Bulk: more than one batch and more than one call; count and `has_more`; each failure reason; unknown
  reason; no body, empty object, wrong body
- Other endpoints and other customers are not touched
- Two bulk replays at once: counts add up to the total; calling again returns 0
- Disabled at the start: `409`, no change. Disabled partway: correct count, `has_more: true`.
- A delivery that fails again during the call is not replayed again
- Called while stopping is still in progress: `has_more: true`, and repeated calls get everything
- Postgres fails at the second batch: `503`, the first batch stays, the next call does the rest
- The time limit for a call, with the injected clock

**`test_paging.py`, `test_failed_list.py`**
- Cursor round trip; every single changed character is refused; truncated, too long, wrong alphabet, time
  out of range, other list, other filter, other customer: `400`
- A cursor forged with a correct checksum shows no other customer's rows
- All rows exactly once with many equal `completed_at` values
- Between pages: replay seen, unseen and last rows, add new failures. Rows that stayed appear once.
- Endpoint filter, foreign endpoint, every bad parameter, `limit` 1 and 100, empty list
- `GET /v1/endpoints` with 120 disabled endpoints: bounded pages, all found, new ones at the end

**`test_crash_recovery.py`**: section 8.

**`test_queue_stress.py`** (extended)
- Five workers with random successes, failures, crashes, releases and late results, while other tasks
  disable, enable, replay one and replay in bulk
- A trigger that exists only in the test database writes down every change of a delivery: old and new
  status, fence, counters, and the state and generation of its endpoint
- **Always:** only transitions from the PLAN.md table; the fence goes up by exactly what the table says;
  every claim happened while the endpoint was active and the generations were equal
- **At the end:** all endpoints are enabled, everything is replayed and answered with success until
  nothing is left. Then every delivery is `succeeded` with exactly one `succeeded` attempt, attempts are
  numbered 1 to n without gaps, `attempts_total` equals their number, `attempts_in_budget` equals the
  attempts since the last replay, and none is `in_progress`.
- Replay counts equal the recorded replays. `pg_stat_database.deadlocks` is 0, and no call ended with an
  error. Every kind of action happened often enough to prove something.

**Others**: migration 0004 (up, down, up; existing rows; a disabled endpoint; refused downgrade; index
conditions), settings (each startup check, exactly equal limits, Compose defaults), leaks (cursor and
`Retry-After` in no log), `401` and `503` for the new routes.

### Proof that the tests work

Four throwaway copies outside the workspace. I report the output of each.

| Change in the copy | Must fail |
|---|---|
| Remove `status = 'failed'` from `REPLAY_ONE` | Two concurrent replays; replay of a delivery that is not failed |
| Remove the customer lock from enabling | Several enables at once; the forced race |
| Remove `fence = :fence` from `RETRY_DELIVERY` | Late failure after a reclaim **and a new claim** |
| Remove the generation condition from claiming | Enabled before the batches are done |

A late failure after a reclaim alone would still pass in the third copy, because the status check catches
it. Only the case with a new claim proves the fence.

## 10. Demo and README

- `examples/receiver.py` gets `--status` (default 204). `compose.demo.yaml` fills it from
  `RECEIVER_STATUS`.
- Only `compose.demo.yaml` has short retries: `BACKOFF_BASE_SECONDS: 1` and `MAX_ATTEMPTS: 3`. With the
  default factor, the attempts are about 1 s and 4 s apart. A test checks that `compose.yaml` and the code
  keep the real defaults.
- The README gets a new part after the first delivery: start the receiver with `RECEIVER_STATUS=500`, send
  an event, watch three attempts in its log, list the failed delivery, start the receiver normally, replay,
  and read the delivery with all four attempts. The note "Not yet: retries" goes.
- The CI job runs the same steps.

## 11. Not in this step

- In-flight limits (step 5). A large replay can fill all send slots until then.
- A limit on replays. A customer who replays one delivery again and again makes its attempt list grow,
  and `GET /v1/deliveries/{id}` returns all of it. This belongs with open question 1 (retention).

## 12. Disagreements with PLAN.md, and changes to it

All confirmed. They go into the documentation commit.

1. **Section 7.9, one transaction for a disable.** Replaced by section 2.
2. **Section 6, "`pending` → `failed`: endpoint disabled".** The trigger becomes "the endpoint was disabled
   since the delivery was created or last replayed", because it may be active again.
3. **Section 4, indexes.** The index for waiting deliveries needs the generation in the middle. For the
   failed list, `(customer_id, completed_at DESC, id)` mixes directions, so one comparison of
   `(completed_at, id)` cannot use it fully. `(customer_id, completed_at, id)`, read backwards, can.
4. **Section 5, "at most two transactions" and 10 s on Postgres per request.** Not true for bulk replay,
   which gets its own limit of 30 s.
5. **Section 10, "one bulk replay call (or a few)" after enabling again.** True once stopping has finished.
   Before that, calls return `has_more: true`. The two tests for this cover both cases.
6. **`Retry-After` dates.** RFC 9110 asks recipients to accept two obsolete formats as well. I would ignore
   them: nothing current should send them, and ignoring only means our normal backoff.
7. **Step 4 scope, "paging or a cap on the total".** You chose paging, so the number of disabled endpoints
   stays unlimited, and the sweeper's search grows with it (14 ms at 10,000). Fine for v1, and worth a
   metric in step 6.

I disagree with none of your nine extra requirements.

Also updated: section 4 (new columns), 5 (error codes, cursor), 7.6 (lock table, sweep rounds), the
defaults table, section 8 (crash cases above, disable during an outage), open question 2, and the status
lines.
