# Step 5 plan: in-flight limits

**Temporary file.** `docs/step-5-plan.md` is here only for review and is removed from this branch before
the PR is ready. CLAUDE.md and docs/PLAN.md also apply in full. Section 12 lists where this plan
disagrees with PLAN.md or with the request. Approved on 2027-01-02, with two additions: what step 6 and 7 must
do about the poll interval (section 11), and how the isolation results are reported (section 8).

"Measured" and "checked" mean: tried on 2027-01-01 with a prototype in a throwaway copy, against a
throwaway Postgres 18.7 container with default settings, on this Codespace (2 vCPUs of an AMD EPYC 7763,
7.8 GiB). These numbers compare designs on this machine. They are not benchmark results, and most come
from a single run.
The prototype differed in one rare case: it did not pass the turn on when a customer was full only under the
locks (last row of section 7).

## 0. Decisions (all approved)

1. **Two global settings instead of two columns.** PLAN.md section 4 has `max_in_flight` on `customers`
   and `endpoints`. I would leave both out of v1 (section 6).
2. **One index instead of two.** `(customer_id, endpoint_id) WHERE status = 'in_flight'` serves both
   counts (section 3).
3. **A customer limit that is not below the send slots is a warning, not a startup error** (section 6).
4. **A crashed attempt counts until its lease is reclaimed**, which is up to one sweep interval (5 s) after
   the lease ends (section 2).

## 1. Branch, commits and files

Branch `feat/step-5-limits` from `main` at 42629e6, one PR. Each commit has its own tests.

1. Migration 0005, settings, counting and limits in the claim
2. Waking the claim loop
3. Limits in the stress test; tests at the receiver; isolation tests
4. Isolation measurement and its results
5. README, PLAN.md, CLAUDE.md status
6. Remove `docs/step-5-plan.md`

| New file | Content |
|---|---|
| `migrations/versions/0005_in_flight_limits.py` | Section 3 |
| `tests/test_limits.py` | Counting, limits, turns |
| `tests/test_isolation.py` | Slow and dead endpoints beside healthy ones, with real worker processes |
| `tests/measure_isolation.py` | The measurement in section 8. Run by hand. pytest does not collect it. |

Changed: `models.py`, `settings.py`, `worker.py`, `repositories/queue.py`,
`services/{queue,delivery_worker}.py`, `compose.yaml`, `.env.example`, `README.md`, `docs/PLAN.md`,
`CLAUDE.md`, `tests/{queue_world,test_claim,test_worker,test_queue_stress,test_settings,test_migrations}.py`
and the tests named in section 9. No new dependency. No change to the API.

## 2. What is counted

A delivery counts while its status is `in_flight`, whatever its generation, lease, worker or encryption
key. Nothing else counts.

| Situation | Counts until |
|---|---|
| Normal attempt | Its result commits |
| Given back before sending | The release commits |
| Endpoint disabled during the attempt, also if enabled again since (stale generation) | Its result commits, or its lease is reclaimed |
| Worker crashed | Its lease is reclaimed: 45 s, plus at most one sweep interval of 5 s if a sweeper runs |
| Lease expired but not yet reclaimed | Still counts, because a late result is still accepted at that point |

Filtering by `lease_expires_at > now` would end the count exactly with the lease. I advise against it: it
would make the limit depend on clocks, and the old request may still be open.

**Why workers cannot overshoot.** Only a claim raises a count. A claim locks the customer row first, so
claims for one customer run one at a time. Each count is its own statement after the locks. At
`READ COMMITTED` it sees every claim that committed before the lock was granted. Results, releases and
reclaims take no customer lock, but they only lower the count. An outdated count can therefore leave a
place empty for a moment, never fill one too many.

**What the limit does not promise.** It limits our open attempts. A receiver may go on working on a request
after our timeout, and a worker frozen for longer than its lease can briefly overlap (PLAN.md section 2).

## 3. Migration 0005

```sql
CREATE INDEX ix_deliveries_customer_id_endpoint_id_in_flight
    ON deliveries (customer_id, endpoint_id) WHERE status = 'in_flight';
```

- It is the only schema change. Writes to `deliveries` wait while it is built, as in 0004.
- **Downgrade** drops it. No data is lost, and step 4 workers keep working, without limits.
- **Order of the update.** Step 4 workers do not know the limits. They hold across all workers only once
  the old workers have stopped.
- **Why one index.** The customer count uses its first column, the endpoint count uses both. With two
  indexes, every claim writes one more entry for the same speed.

## 4. SQL

The status stays part of the text, so that the partial index can be used. The limits are parameters.

### 4.1 The two counts

```sql
-- COUNT_ENDPOINT_IN_FLIGHT
SELECT count(*) FROM deliveries
WHERE customer_id = :customer_id AND endpoint_id = :endpoint_id AND status = 'in_flight';

-- COUNT_CUSTOMER_IN_FLIGHT
SELECT count(*) FROM deliveries
WHERE customer_id = :customer_id AND status = 'in_flight';
```

### 4.2 The searches, with the hint

```sql
-- LOCK_NEXT_CUSTOMER
SELECT c.id FROM customers c
WHERE (
    SELECT count(*) FROM deliveries f
    WHERE f.customer_id = c.id AND f.status = 'in_flight'
) < :customer_limit
AND EXISTS (
    SELECT 1 FROM endpoints e
    CROSS JOIN LATERAL (
        SELECT 1 FROM deliveries d
        WHERE d.endpoint_id = e.id AND d.endpoint_generation = e.generation
            AND d.status = 'pending' AND d.next_attempt_at <= :now
        ORDER BY d.endpoint_id, d.endpoint_generation, d.next_attempt_at
        LIMIT 1
    ) due
    WHERE e.customer_id = c.id AND e.status = 'active' AND e.secret_key_id = :key_id
        AND (
            SELECT count(*) FROM deliveries f
            WHERE f.customer_id = e.customer_id AND f.endpoint_id = e.id AND f.status = 'in_flight'
        ) < :endpoint_limit
)
ORDER BY c.last_claimed_at ASC NULLS FIRST, c.id ASC
LIMIT 1
FOR NO KEY UPDATE OF c SKIP LOCKED;

-- LOCK_NEXT_ENDPOINT
SELECT e.id, e.url, e.secret_ciphertext, e.secret_key_id, e.generation FROM endpoints e
CROSS JOIN LATERAL (
    SELECT 1 FROM deliveries d
    WHERE d.endpoint_id = e.id AND d.endpoint_generation = e.generation
        AND d.status = 'pending' AND d.next_attempt_at <= :now
    ORDER BY d.endpoint_id, d.endpoint_generation, d.next_attempt_at
    LIMIT 1
) due
WHERE e.customer_id = :customer_id AND e.status = 'active' AND e.secret_key_id = :key_id
    AND (
        SELECT count(*) FROM deliveries f
        WHERE f.customer_id = e.customer_id AND f.endpoint_id = e.id AND f.status = 'in_flight'
    ) < :endpoint_limit
ORDER BY e.last_claimed_at ASC NULLS FIRST, e.id ASC
LIMIT 1
FOR NO KEY UPDATE OF e SKIP LOCKED;
```

`CLAIM_DUE`, `START_ATTEMPT`, the turn updates and everything that ends a claim stay as they are.

### 4.3 The claim transaction

1. `LOCK_NEXT_CUSTOMER`. No row: return `None`.
2. `LOCK_NEXT_ENDPOINT`. No row: pass the customer's turn on and return an empty list, as today.
3. `COUNT_ENDPOINT_IN_FLIGHT`, then `COUNT_CUSTOMER_IN_FLIGHT`.
4. `limit = min(batch size, free send slots, endpoint limit - its count, customer limit - its count)`.
   The result can be negative after a limit was lowered. Then, and at 0, skip step 5, because Postgres
   refuses a negative `LIMIT`.
5. `CLAIM_DUE` and `START_ATTEMPT`.
6. Pass the turn on, commit.

The lock order customer, endpoint, delivery does not change.

### 4.4 Query plans

Checked with 600,000 finished and 102,800 waiting deliveries (100,000 of them on one endpoint), 200 in
flight, 50 customers, 500 active endpoints and 10 customers at their limit. Generic plans, sequential
scans allowed.

```text
COUNT_ENDPOINT_IN_FLIGHT
Aggregate (rows=1)
  ->  Index Only Scan using ix_deliveries_customer_id_endpoint_id_in_flight (rows=5)
        Index Cond: ((customer_id = $1) AND (endpoint_id = $2))     Buffers: shared hit=2

COUNT_CUSTOMER_IN_FLIGHT
Aggregate (rows=1)
  ->  Index Only Scan using ix_deliveries_customer_id_endpoint_id_in_flight (rows=20)
        Index Cond: (customer_id = $1)                              Buffers: shared hit=2

LOCK_NEXT_CUSTOMER                                                  Buffers: shared hit=1281
Limit -> LockRows -> Sort (rows=10)
  ->  Nested Loop Semi Join
        ->  Seq Scan on customers c (rows=40, removed by the limit: 10)
              ->  Index Only Scan using ix_deliveries_customer_id_endpoint_id_in_flight (loops=50)
        ->  Nested Loop
              ->  Index Scan using ix_endpoints_customer_id_active (loops=40)
                    ->  Index Only Scan using ix_deliveries_customer_id_endpoint_id_in_flight (loops=310)
              ->  Limit
                    ->  Index Only Scan using
                          ix_deliveries_endpoint_id_generation_next_attempt_at_pending (loops=310)

LOCK_NEXT_ENDPOINT                                                  Buffers: shared hit=37
Limit -> LockRows -> Sort (rows=6)
  ->  Nested Loop
        ->  Bitmap Heap Scan on endpoints e (rows=6, removed by the filter: 4)
              ->  Index Only Scan using ix_deliveries_customer_id_endpoint_id_in_flight (loops=10)
        ->  Limit
              ->  Index Only Scan using
                    ix_deliveries_endpoint_id_generation_next_attempt_at_pending (loops=6)
```

(The prototype index had a short name; shown here with its final one. Shortened otherwise.)

| Execution time | Without a new index | PLAN.md's two indexes | One index |
|---|---|---|---|
| Endpoint count | 0.09 ms | 0.05 ms | 0.05 ms |
| Customer count | 0.06 ms | 0.06 ms | 0.03 ms |
| Customer search | 9.7 ms | 1.3 ms | 1.4 ms |
| Endpoint search | 0.38 ms | 0.14 ms | 0.15 ms |

- No plan reads finished deliveries or the backlog.
- Without the index, Postgres reads every in-flight row of every customer for each count. That is cheap
  for one count, but the customer search repeats it once per endpoint.
- The hint makes the customer search slower, from about 0.7 to 1.1 ms (5 runs each). It still grows with the
  number of active endpoints, as PLAN.md section 7.6 says.
- After 4,000 more deliveries were claimed and finished with autovacuum off, each count still read 2 or 3
  pages.

## 5. The claim loop

### 5.1 The problem, measured

One endpoint with a backlog, limit 5, default poll interval:

| Receiver answers after | Workers | Sleeping, as today | Woken by a result |
|---|---|---|---|
| 5 ms | 1 | 9.3/s | 98/s and 117/s (2 runs) |
| 5 ms | 2 | 17.6/s | 116/s |
| 5 ms | 3 | not measured | 97/s |
| 50 ms | 1 | 9.1/s | 58/s |
| 50 ms | 2 | not measured | 57/s |

Today the worker fills the limit, finds nothing more to claim and sleeps for about 0.5 s. So an endpoint
gets about 5 deliveries per half second, however fast it is.

### 5.2 The fix

The worker already has an event that is set when a send slot gets free. It becomes the event for "something
changed": a delivery task ended (its result is stored by then), the sweeper reclaimed a lease, or the worker
stops. After a claim that found nothing, the loop waits for this event or the poll interval, whichever comes
first.

```python
async def _claim_loop(self) -> None:
    backoff = Backoff(0.5, 5.0)
    while not self._stopping.is_set():
        while len(self._active) >= self._options.send_slots and not self._stopping.is_set():
            self._changed.clear()
            await self._changed.wait()
        if self._stopping.is_set():
            return
        # Before the claim, so that a place that gets free while it runs is not missed.
        self._changed.clear()
        try:
            wait_seconds = await self._claim()
        except DatabaseUnavailableError:
            await self._wait(backoff.next())  # only stop() ends this wait
            continue
        except Exception:
            logger.exception("Claiming failed")
            await self._wait(backoff.next())
            continue
        backoff.reset()
        await self._wait_for_change(wait_seconds)
```

- **No lost wake-up.** The event is cleared before the claim starts. A result stored during the claim sets
  it again, and the loop claims once more.
- **After a database error** results do not wake the loop, so the backoff holds.
- **Cost.** At most one extra claim per stored result, and results that arrive during a claim share one. In
  the runs above there were 0.4 to 0.7 claims per delivery, empty ones included. If nothing is due, the
  extra claim is one search of about a millisecond. An idle worker polls exactly as before.
- **Alternatives.** A shorter poll interval costs queries all the time, also when idle, and still wastes half
  an interval each time. `LISTEN/NOTIFY` also reaches other workers, but needs its own connection and a
  reconnect path. It stays open question 5, for step 6.

### 5.3 When another worker frees the place

Workers do not tell each other. In most cases that does not matter, because **the worker that frees a place
wakes itself**, and it has a free send slot, since it just finished a delivery. The other cases:

| Case | What happens |
|---|---|
| The worker that frees the place is stopping, or has another encryption key | Another worker finds the place at its next poll |
| It wakes while another worker holds the customer lock | It skips the customer and may sleep. The other worker claims again at once after its claim, and then sees the place. If its slots are full, the place waits for the next poll. |
| A crashed worker's lease is reclaimed | The worker whose sweeper reclaimed it wakes itself |

The longest wait is then one poll: 0.25 to 0.75 s with the defaults. Nothing is lost, and no limit is exceeded.

## 6. Settings and startup checks

| Setting `WEBHOOK_RELAY_...` | Used by | Default | Allowed |
|---|---|---|---|
| `MAX_IN_FLIGHT_PER_ENDPOINT` | Worker | 5 | 1 to 1,000 |
| `MAX_IN_FLIGHT_PER_CUSTOMER` | Worker | 20 | 1 to 1,000 |

**No limits per endpoint or customer in v1.** Nobody could set them: there is no API or CLI for it, and
building one is not in scope. Scenarios E and F in PLAN.md section 11 need other limits for a whole run, and
global settings do that. Columns can come later: nullable, with the setting as the fallback, so no data has
to be changed.

- **The cost:** one busy customer cannot get a higher limit without everyone getting it.
- **All workers must have the same values.** Each worker applies its own, so with different values the highest
  one counts. Docker Compose gives all workers the same. This also holds while a changed limit is rolled out.
- **A lowered limit** stops new claims until enough attempts have ended. Nothing is interrupted.

**Checks at startup**

| Check | Result |
|---|---|
| `MAX_IN_FLIGHT_PER_ENDPOINT` is more than `MAX_IN_FLIGHT_PER_CUSTOMER` | The worker does not start. The endpoint limit could never be reached, so this is a mistake. |
| `MAX_IN_FLIGHT_PER_CUSTOMER` is not less than `SEND_SLOTS` | The worker logs a warning: one customer can fill this worker. |

The second is only a warning because such settings can be right: many small workers together, or scenarios E
and F, which use a customer limit of 100 with 50 slots per worker.

### How many slow customers fill one worker

**Three.** With 50 slots and a limit of 20, two full customers take 40, and the third takes the last 10.

| Who is slow | Needed to fill 50 slots |
|---|---|
| Customers with at least 4 slow endpoints each (4 × 5 = 20) | 3 customers |
| Customers with 1 slow endpoint each (5) | 10 customers |
| *n* equal workers, customers at the full limit | 50 × *n* / 20, rounded up: 3, 5, 8, 10 for 1 to 4 workers |

PLAN.md and the README will say this plainly:

- The limits protect healthy customers from one or two slow ones, not from any number of them.
- Once all slots are full, healthy deliveries wait for a slot. A request that never answers holds its slot for
  15 s. Turns still work, so healthy customers get their share of the slots that come free.
- **Inside one customer, 4 slow endpoints use the whole customer limit.** That customer's healthy endpoints
  then wait as well. Other customers do not.
- **The endpoint limit is also a speed limit.** At most 5 requests at a time means at most 50 per second if a
  receiver needs 100 ms, before any overhead.

## 7. Turns

| Situation | Result |
|---|---|
| Customer at its limit, or all its endpoints with due work are at theirs | The customer search skips it. `last_claimed_at` does not change, and the next customer is served in the same statement. |
| Endpoint at its limit, others of the customer are not | The endpoint search skips it. Its `last_claimed_at` does not change. |
| A place becomes free | The customer kept its old position, so it is served ahead of everyone who was claimed for since |
| Full only under the locks | Another worker claimed for this customer between our search and our lock. The turn passes on, as today. That costs nothing: the customer had its turn a moment ago. |

Passing the turn in the last row, instead of leaving it, keeps one promise simple: no customer can stay at the
head of the queue without being served.

## 8. Isolation measurement

`uv run python tests/measure_isolation.py`, with real worker processes, real Postgres and local receivers.

**Load, the same in every case.** 4 customers with one healthy endpoint each. The first customer has a second
endpoint, the *test endpoint*. Every customer gets 8 events per second at fixed times for 20 s, whatever
the service does. Healthy receivers answer after 20 ms. One worker with the default settings.

| Case | Test endpoint | Limits |
|---|---|---|
| 1. No slow endpoint | Answers like the healthy ones | 5 / 20 |
| 2. Slow endpoint, limits | Accepts the request and never answers | 5 / 20 |
| 3. Slow endpoint, no limits | The same | 1,000 / 1,000, so never reached |

The test endpoint gets its events in case 1 too, so the work is the same in all cases.

- **Value:** time from `created_at` to `completed_at` of each healthy delivery, from our own tables. p50 and
  p95, separately for the healthy endpoint of the same customer and those of other customers.
- **Runs:** 5 per case, each with an empty database, in rotating order. I report the median and the range.
- **Unfinished deliveries:** each run reports how many healthy deliveries were not done 10 s after the last event.
  This number stands in the same table as the percentiles. The run then waits for the rest, up to 60 s, so that
  the percentiles include every healthy delivery. If some are still missing, it says so and gives no percentile.
- **Next to the numbers:** cases 1 and 2 mostly show the poll interval, not the work of delivering.
- **Recorded:** CPU model, cores, memory, commit, Postgres version, settings, the longest delay of the sender,
  and the most slots that the test endpoint held.
- **Label:** comparative, one shared 2-core machine, not a statement about capacity. Results go into PLAN.md
  section 7.10. The baseline table in section 11 stays empty until step 6.

**Second measurement:** one customer with 20 endpoints that never answer, beside one healthy customer. The same
three cases and the same rules.

**Pilot with the prototype, one run per case.** This is only to show that the method separates the cases:

| Case | Same customer p50 / p95 | Other customers p50 / p95 | Healthy not done 12 s after the last event |
|---|---|---|---|
| 1 | 344 / 818 ms | 243 / 694 ms | 0 of 640 |
| 2 | 279 / 675 ms | 263 / 693 ms | 0 of 640 |
| 3 | 9,313 / 18,473 ms | 5,505 / 12,654 ms | 62 of 640 |

The values of case 3 are too low, because unfinished deliveries were counted with their age so far. Cases 1 and
2 mostly show the poll interval: an idle worker notices a new event after up to 0.75 s.

The measurement does not run in CI. The tests in `test_isolation.py` do, and they compare no durations.

## 9. Tests

**`test_limits.py`** (real Postgres, manual clock)
- Endpoint limit; customer limit across several endpoints; the smallest of batch, slots and both limits wins
- **Counted:** another worker's claim, a stale generation after disabling and enabling, a crashed attempt before
  its lease ends, and after it until the reclaim
- **Not counted:** waiting, finished and failed deliveries; other endpoints and customers
- A place returns after success, retry, final failure, release and reclaim, each on its own
- A limit lowered below the current count claims nothing, without an error, and continues later
- **Another worker claims just before our customer lock:** our count sees it. This forces the race each time.
- Several workers claim at once: exactly the limit is in flight, for endpoint and customer
- **Turns:** a full customer keeps its `last_claimed_at`, others are served meanwhile, and it goes first once a
  place is free. The same between endpoints, and for a customer whose due endpoints are all full.
- A bulk replay much larger than the limits never exceeds them

**`test_worker.py`** (extended)
- **One fast endpoint, 50 deliveries, limit 5, poll interval 30 s: done within 10 s.** Without the fix, this
  takes minutes, so the test does not depend on the speed of the machine.
- A result stored while a claim is running leads to another claim
- A reclaimed lease wakes the loop
- Results do not shorten the backoff after a database error
- A place freed by another worker is found at the next poll
- The warning about the send slots appears when it should, and only then

**`test_isolation.py`** (real worker processes, two in the first test)
- **At the receiver:** it counts requests that are open at the same time, per endpoint and customer. The highest
  number equals the limit and never exceeds it.
- An endpoint that never answers, with a large backlog, beside healthy endpoints of the same and of other
  customers: every healthy delivery arrives while the slow requests are still open
- A dead endpoint: a local port whose accept queue is full, so that connecting times out. No external network.
- One customer with many slow endpoints beside another customer
- **The documented limit:** with 50 slots, two full customers leave 10 free. Three leave none, and a fourth
  customer waits.

**`test_queue_stress.py`** (extended)
- Limits of 3 per endpoint and 5 per customer, with 3 endpoints per customer, so that both are reached
- A second trigger runs after every `UPDATE` on `deliveries`. For each customer with new claims, it counts what
  is in flight for the endpoint and the customer, and writes the numbers down.
- It first takes an advisory lock for the customer. Two open transactions cannot see each other's claims, so
  without the lock it could miss the overlap that it looks for. Checked with the customer lock removed from
  the claim: 111 violations found with the advisory lock, 20 without.
- **At the end:** no number is above its limit, each limit was reached often, and there was no deadlock. Crashes,
  late results, disables, enables and replays run as before.

**Others**
- `test_claim.py`: the plan tests also cover both counts and the new index, with many finished deliveries
- `test_migrations.py`: 0005 up, down and up with existing rows; the index and its condition
- `test_settings.py`: defaults, the startup check, equal limits allowed, Compose passes the defaults

**Existing tests.** I ran those for the queue, worker and settings against the prototype: 175 passed, 15
failed. 6 need only the new parameters or settings. 9 claim more than 5 deliveries of one endpoint and are not
about limits. They get high limits through the test helpers. No expectation changes.

## 10. Proof that the tests work

Throwaway copies outside the workspace. I report the output of each.

| Change in the copy | Must fail |
|---|---|
| Count before taking the locks | "Another worker claims just before our lock"; the stress test |
| Remove the customer limit | Customer limit; highest number at the receiver; the stress test |
| Remove the wake-up | One fast endpoint; result stored during a claim |
| Also: remove the hint from both searches | The tests for turns |
| Also: remove the customer lock from the claim | The stress test, through the advisory lock |

With the prototype, the trigger already caught the first change (35 violations in 292 claims), the second (105
in 271) and the last. The unchanged prototype had none in 299.

## 11. Changes to the documents

- **PLAN.md section 4:** no `max_in_flight` columns; one index instead of two
- **Section 7.6:** counting, the wake-up, and "before step 5" removed
- **Section 7.10:** what is counted, global settings, how many slow customers fill a worker, results
- **Section 8:** slots of a crashed worker; a place freed by another worker; all slots full
- **Section 11, steps 6 and 7:** an idle worker notices a new event only at its next poll, after up to 0.75 s. A
  comparison with Kafka would mostly measure that. Step 6 must report this waiting time separately, and step 7
  needs a fair Postgres case, such as `LISTEN/NOTIFY` or a much shorter poll interval. Not built in this step.
- **Defaults table, step 7 scope** (one index to rebuild) **and status lines**
- **README:** the note "Not yet: limits on requests in flight" goes; the limits and what they do not do come in

## 12. Disagreements

**With PLAN.md**

1. **Section 4, limit columns.** Settings instead (section 6).
2. **Section 4, two indexes.** One is enough (section 3).
3. **Section 7.10, "the unlocked search is only a hint".** True for the limits. For turns it is required: without
   it, full customers would use up turns. The text should say both.
4. **Defaults table, "two full customers cannot fill one worker".** Correct, but it should also say that three can.

**With the request**

5. **"Until their lease ends."** I count until the reclaim, up to 5 s longer (section 2).
6. **"Remove the fix from point 2" fails through a long poll interval, not a measured speed.** A test that compares
   deliveries per second would fail at random on a busy CI machine.

I disagree with none of the other requirements.

## 13. Not in this step

- Limits per customer or endpoint, and a way to set them
- Limits per receiver host. Several endpoints can point to the same host, and each has its own limit.
- Waking other workers, and metrics for full customers (step 6)
