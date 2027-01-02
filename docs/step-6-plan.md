# Step 6 plan: metrics and baseline

**Temporary file.** `docs/step-6-plan.md` is here only for review and is removed from this branch before the PR
is ready. CLAUDE.md and docs/PLAN.md also apply in full. Section 14 lists where this plan disagrees with PLAN.md
or with the request.

"Checked" means: tried on 2027-01-02 on this Codespace (2 cores of an AMD EPYC 7763, 7.8 GiB) against a throwaway
Postgres 18.7 with default settings, with scratch scripts and the code of main at 0d30c87. Most checks ran once or
twice. They are there to choose a design and to estimate run times. **They are not results.**

## 0. Approved on 2027-01-02, with these changes

The five questions of this section were all answered with yes: dependencies and images, the cap of 10,000, one exporter
process, cost measured against the image of main (pinned to 0d30c87), step 5 isolation tables stay with a note.
**Where the changes below differ from the rest of this file, the changes count.**

1. **D:** receivers answer after 500 ms. The number of deliveries that the killed worker held is recorded. If it is none, the
   run has no recovery time, and never 0. D is compared only with its own time before the kill. The receiver counts a request
   once it has processed it, even if the connection is gone.
2. **G:** 2,000 waiting deliveries instead of 200.
3. **Buckets** are listed in PLAN.md with reasons, and a test checks that the longest expected wait fits. Published
   percentiles come from raw rows.
4. **Grafana:** anonymous viewer only, no login form, no basic auth. A test shows that admin/admin is refused.
5. **Locust:** its pytest plugin is turned off, and a test shows that the normal tests run without gevent. Not in the
   service image.
6. **Results** also hold the git tree hashes of `src`, `migrations` and the load test code. New result files do not count as
   uncommitted code.
7. **Lock share in E** is an upper limit, because claim duration includes waiting for a connection and for Postgres.
8. **Unfinished deliveries** count in the percentiles as late, and their number is shown.
9. **Another CPU model:** stop and ask. Finished runs are never deleted.
10. **CI:** report how many minutes the metrics profile adds.

## 1. Branch, commits and files

Branch `feat/step-6-metrics` from `main` at 0d30c87, one PR. Each commit has its own tests.

1. Metrics in the API and the worker, on their own port
2. Queue exporter
3. Prometheus, Grafana, dashboard, CI check
4. Load test: receiver, Locust, scenarios, runner, resume
5. Evaluation, report, generated tables
6. Load levels and sizes from the trial runs; README, PLAN.md, CLAUDE.md
7. **Draft PR. Stop for your review.** Then, only after your OK:
8. Raw results, generated tables and conclusions, all from the reviewed commit
9. Remove `docs/step-6-plan.md`

| New file | Content |
|---|---|
| `src/webhook_relay/metrics.py` | Definitions of all API and worker metrics, and the listener |
| `src/webhook_relay/metrics_exporter.py` | Entry point `webhook-relay-metrics`, the queue exporter |
| `src/webhook_relay/services/queue_metrics.py` | Refresh loop, and what is shown when Postgres is down |
| `src/webhook_relay/repositories/queue_metrics.py` | The queries of section 3 |
| `monitoring/prometheus.yml` | Scrape configuration |
| `monitoring/grafana/` | Data source and dashboard provider, `dashboards/webhook-relay.json` |
| `compose.load.yaml` | Own project for the load test: own volume, two workers, receiver, Locust |
| `loadtest/__main__.py` | The one command: `run`, `trial`, `status`, `report` |
| `loadtest/{scenarios,runner,stack,storage}.py` | What to run, one run, containers, saving and resuming |
| `loadtest/{locustfile,receiver,stub,tls_client}.py` | Load generator, receiver, and the two control programs |
| `loadtest/{correctness,statistics,report}.py` | Lost and duplicate events, percentiles, tables. Pure functions. |
| `loadtest/certificates.py` | `TestAuthority`, moved from `tests/receivers.py`, so that there is one copy |
| `loadtest/results/` | One small JSON file per run |
| `tests/test_{metrics,metrics_listener,queue_metrics,dashboard}.py` | Section 10 |
| `tests/test_loadtest_{correctness,statistics,storage,report,receiver}.py` | Section 10 |

Changed: `api/{app,events}.py`, `worker.py`, `settings.py`, `services/{delivery_worker,queue,events}.py`,
`repositories/queue.py`, `pyproject.toml`, `uv.lock`, `Dockerfile` (one extra stage for Locust, skipped by a normal
build), `.dockerignore`, `.gitignore`, `.env.example`, `compose.yaml`, `ci.yml`, and the documents. **No migration.**

**Two small changes to worker code**

- `CLAIM_DUE` also returns `next_attempt_at` and `created_at`. Without them the worker cannot know the waiting time.
- `DeliveryQueue.record()` returns what was decided (succeeded, retry, failed with its reason, or dropped) instead of
  only true or false.

Neither changes a lock, a plan or a decision.

## 2. Metrics

All names start with `webhook_relay_`. "API", "worker" and "exporter" say who exports it. Every possible
combination of labels exists from the start with the value 0, so that a first failure is visible in a rate. Only the
HTTP request counter starts empty, because most of its combinations never happen.

| Name | Type | Labels | By | Question |
|---|---|---|---|---|
| `http_requests_total` | Counter | `method`, `route`, `status` | API | How many requests, and how many fail? |
| `http_request_duration_seconds` | Histogram | `route` | API | How fast does the API answer? |
| `events_accepted_total` | Counter | `result`: new, repeated | API | How many events come in? How often do clients repeat one? |
| `deliveries_created_total` | Counter | | API | How much work do these events create? |
| `attempts_total` | Counter | `result`: succeeded, or one of our error types | worker | Why do attempts fail? |
| `delivery_outcomes_total` | Counter | `outcome`: succeeded, retry, failed; `reason`: none, or the four failure reasons | worker | Do deliveries arrive, and why do they finally fail? |
| `due_to_claimed_seconds` | Histogram | | worker | How long does due work wait, for the next poll or for a free place? |
| `claimed_to_recorded_seconds` | Histogram | `outcome` | worker | How long does the delivery itself take? |
| `accepted_to_succeeded_seconds` | Histogram | | worker | How old is an event when it arrives? |
| `claim_duration_seconds` | Histogram | `result`: claimed, raced, nothing, error | worker | Is claiming slow? How many claims are empty, and why? |
| `send_slots` | Gauge | | worker | How many requests can this worker have open? |
| `send_slots_busy` | Gauge | | worker | How many of them are in use? |
| `leases_reclaimed_total` | Counter | `outcome`: retry, failed | worker | Do workers crash or freeze? |
| `results_dropped_total` | Counter | `kind`: result, release | worker | Do late results arrive after a takeover? |
| `deliveries_released_total` | Counter | | worker | How much claimed work was given back unsent? |
| `queue_deliveries` | Gauge | `state`: due, scheduled, in_flight | exporter | How deep is the queue, and how much is in flight? |
| `oldest_due_age_seconds` | Gauge | | exporter | Is the service falling behind? |
| `queue_last_refresh_timestamp_seconds` | Gauge | | exporter | How old are the two values above? |
| `queue_refresh_failures_total` | Counter | | exporter | Can the exporter read Postgres? |
| `process_*` (from the library) | | | all | CPU, memory and open files per process |

**Details that matter**

- **Labels.** Only the values listed here. `route` is the template, such as `/v1/events/{event_id}`, or `(no route)`.
  A client can send any word as the method, so unknown ones become `other`. No customer, endpoint or event ids,
  no URLs, hosts or worker ids. Prometheus itself adds `job` and `instance`, which is the address of our container.
- **Claim results.** `raced` is a claim that found a customer, but another worker was faster. `nothing` found no
  claimable work. Both are empty claims. Only `raced` speaks for a claiming bottleneck.
- **When "claimed" is.** The time read just before the claim transaction starts, which is also `attempts.started_at`.
  The claim transaction therefore counts in the second part, claimed to recorded. `claim_duration_seconds`
  shows how much that is.
- **When "due" is.** For a new event, the time read before the accept transaction. So the wait includes that commit.
- **`accepted_to_succeeded_seconds` leaves out replayed deliveries.** They would report the days until somebody
  replayed them. Such a delivery has more attempts in total than in its current budget.
- **Counted after the commit**, never before. If the answer to a commit is lost, the worker writes again, nothing
  matches, and the result counts as dropped although it is stored. The existing log line has the same limit.
- **Retries and reclaims.** A reclaimed lease counts in `leases_reclaimed_total` and as retry or failed in
  `delivery_outcomes_total`. Stopped deliveries count as failed with `endpoint_disabled`.
- **Structure.** Metrics are an object that is passed in, like the clock, with its own registry. Tests get a new one.

**Left out:** replay counts, sweep duration, connection pool. No panel or load test question needs them.

## 3. Values from Postgres

**Who.** One separate process, the exporter, with one database connection. Workers and the API export nothing from
the database. So the numbers do not grow with `--scale worker=2`. If somebody starts two exporters by mistake, the
dashboard still shows the right number, because it uses `max` and not `sum`.

**Never slow.** A scrape only returns numbers from memory. A loop refreshes them every 5 seconds, with the database
timeout of the service and a `statement_timeout` in Postgres.

**When Postgres is down or hangs**, the scrape still answers at once. The queue values disappear after a failed
refresh, because an old number would look like a healthy queue. The failure counter goes up, and the time of the last
good refresh stays.

**Cheap.** Each query looks into the existing index once per active endpoint and stops at the cap:

```sql
-- queue_deliveries{state="due"}; "scheduled" is the same with > :now
SELECT count(*) FROM (
    SELECT 1 FROM endpoints e
    CROSS JOIN LATERAL (
        SELECT 1 FROM deliveries d
        WHERE d.endpoint_id = e.id AND d.endpoint_generation = e.generation
            AND d.status = 'pending' AND d.next_attempt_at <= :now
        ORDER BY d.endpoint_id, d.endpoint_generation, d.next_attempt_at
        LIMIT :cap
    ) waiting
    WHERE e.status = 'active'
    LIMIT :cap
) capped;
```

The oldest due delivery uses the same form with `LIMIT 1` per endpoint and `min(next_attempt_at)`.

Checked with 800,000 due, 100,000 scheduled, 200,000 finished and 200 in-flight deliveries, 500 active endpoints:

| Query | Range of 3 runs |
|---|---|
| Exact count of due deliveries, without a cap | 244 to 433 ms |
| Due, cap 10,000 | 2 to 7 ms |
| Scheduled, cap 10,000 | 2 to 7 ms |
| Due, cap 100,000 | 13 to 130 ms |
| Oldest due | 3 to 13 ms |

- **The cost grows with the number of active endpoints**, not with the backlog, like the search of the claim.
- **Above 10,000** the age of the oldest due delivery still tells whether the backlog grows or shrinks.
- **What counts as due.** Only what could be sent: active endpoint, current generation. It includes endpoints at
  their limit, and those that need another encryption key.
- **Alternatives.** An exact count: a cost that grows when the service is already in trouble. The estimate in
  `pg_class`: free, but only as fresh as the last autovacuum. A counter table: one more write per delivery.
  Exporting from every worker: each scrape would pay for the same query several times.

## 4. Access

- The API and the workers answer `/metrics` on a second port, 9100, with the HTTP server of `prometheus-client`
  in a thread. It is no route of the public API: `GET /metrics` on port 8000 gives `404`, and a test checks it.
- `WEBHOOK_RELAY_METRICS_PORT` is empty by default, which means no listener. `WEBHOOK_RELAY_METRICS_HOST` is
  `127.0.0.1` by default. Compose sets port 9100 and `0.0.0.0` inside the container, and publishes nothing, so only
  containers of the same network reach it.
- If the port is taken, the process does not start. Missing metrics that nobody notices would be worse.
- Customers cannot reach it through webhooks either: private addresses and other ports are refused.

**Compose profile `metrics`:** `docker compose --profile metrics up --detach --wait` adds the exporter, Prometheus on
`127.0.0.1:9090` and Grafana on `127.0.0.1:3000`. Without the profile none of the three starts.

- Images are pinned by version and digest.
- Prometheus finds all workers through the DNS of Compose, scrapes every 5 seconds, and keeps 2 days or 500 MB.
- Grafana loads the data source and the dashboard from the repo. Visitors can only look. There is no login, so there
  is no password in the repo. Usage reports, update checks and plugin downloads are off.

## 5. Dashboard

One dashboard, four rows. All panels use rates or quantiles over one minute.

| Row | Panels |
|---|---|
| Overview | Accepted events per second; deliveries by outcome; age of the oldest due delivery; queue depth (due, scheduled) |
| Delay | Accepted to succeeded p50, p95, p99; due to claimed next to claimed to recorded, p50 and p95; attempts by error type |
| Claiming | Claim duration p50 and p95; claims per second by result, which shows the empty ones; in flight from Postgres beside busy and total send slots |
| Problems | Reclaimed leases; dropped late results; released deliveries; API errors and API p95; age of the queue values; CPU and memory per process |

This covers every item of the acceptance criteria. In flight (Postgres) above busy slots (workers) means that a crashed
worker still holds places.

## 6. Load test scenarios

**Setup of every run.** Everything runs in containers, in a Compose project of its own (`webhook-relay-load`), so your
development database is never touched. Its key and password are random and are never saved with the results. One API
process, **two workers**, default settings except the limits named by the scenario. The receiver uses HTTPS with a test
CA that exists only for that stack. Payloads are 1 KiB. Healthy receivers answer after 20 ms.

**Steps of a run:** new empty database, new containers, warm-up (15 s, not counted), measurement, wait until healthy
deliveries are done (with a limit), evaluate, save.

| # | How it runs | Counted |
|---|---|---|
| Ramp | Event rates from 5 per second upwards, 30 s each, until the queue keeps growing | Finds the load levels (section 7) |
| A | 4 customers with 2 endpoints each, fixed event rate for 60 s, at three levels | Latency, waiting share |
| B | 8,000 waiting deliveries, 4 customers with 5 endpoints each, then the workers start | Deliveries per second |
| C | As A at the middle level. Customer 1 also has a slow endpoint (answers after 5 s), customer 2 a dead one (connecting times out) | Healthy deliveries: of customers 1 and 2, and of 3 and 4 |
| D | As A at the middle level for 90 s. After 15 s one worker gets `SIGKILL` and is not restarted | Time from the kill until the last affected delivery arrives; lost; duplicates |
| E | 8,000 waiting deliveries, 1 customer with 20 endpoints, limits 5 / 100 | Deliveries per second, raced claims |
| F | The same with 20 customers with 1 endpoint each, limits 5 / 100 | As E |
| G | **One fast endpoint:** 200 waiting deliveries, answer after 5 ms, limit 5, one worker. Over HTTP and over HTTPS | Deliveries per second |
| M | **Cost of the metrics:** B with the image of main, with this branch, and with this branch plus the whole metrics profile. Also the highest accept rate of the API, main against this branch | Difference |
| K | Controls for Locust and the receiver (section 7) | Their own limits |

- **B, E, F: deliveries per second** come from the middle 80% of the deliveries, which leaves out starting and the
  tail. G has only 200, so it reports all of them from the first claim to the last result.
- **C and D: recovery.** A crashed attempt needs 45 s of lease, up to 5 s until the sweep and 10 to 12 s of backoff,
  so up to about 62 s. That is why D runs longer.
- **Waiting share (point 5 of the request).** Every run reports due to claimed, claimed to recorded, and accepted to
  success separately, with the poll interval beside them. For first attempts they come from the rows in Postgres. The
  due time of a retry is overwritten, so retries appear only in the worker's histogram.
- **Lost and duplicates.** Locust saves the id of every event that got `202`. The receiver saves id and endpoint of every
  request it answered with success. Lost = accepted, but missing at a healthy endpoint. Duplicates = the same pair more
  than once. Requests without an answer are counted on their own, because nobody can know whether they were accepted.

**E and F need more than the throughput.** In a check with 2 workers, 20 endpoints and HTTPS, the machine was at
99% CPU at about 135 deliveries per second. If E and F both end at that wall, equal numbers would prove nothing about
claiming. So both also report raced claims, and the **share of time in which the customer's lock was busy**: claims per
second times claim duration, for E. I fix the rule now, before any result:

- *Bottleneck on this machine:* F is at least 10% faster than E in the median, the ranges do not overlap, and E has more
  raced claims.
- *Otherwise:* not the bottleneck here. The lock share then gives an estimate of the rate at which it would become one.
  It is published as an estimate.

**G and the old number.** Section 7.10 says 120 per second, and no script for it is in the repo. My check with today's
code gave 125 and 143 per second over HTTP, and 90 and 96 over HTTPS, so the old number was probably measured over HTTP.
G runs both. The table in 7.10 is then generated from G, and the old number stays only in the history.

## 7. Load levels, and whether the tools are the limit

**Levels.** The trial ramp goes 5, 10, 20, 30, 40, 50, 60 events per second (two deliveries each) and stops at the first
step at which the age of the oldest due delivery is still rising at the end, or the API fails. The step before is the
capacity. A then runs at about 25%, 50% and 75% of it, rounded to whole events per second. C and D use 50%.

The levels and the backlog sizes are committed with the code, **so you review them, and they do not change after that.** The full
test repeats the ramp once on the reviewed commit. If it then shows another capacity, I report it and do not adjust.

**Fixed rate.** Normal Locust users wait for an answer before they send again, so a slow API would lower the load
without anyone noticing. Here one scheduler starts each request at its planned time. The response time counts from the
planned time. At most 200 requests may be open. What cannot be sent is counted and marks the run.

**Controls (K), before the other scenarios**

| Question | Control | Needed |
|---|---|---|
| Is Locust the limit? | Locust against a stub that answers `202` at once, at rising rates | At least 3 times the highest rate used, on schedule |
| Is the receiver the limit? | A small TLS client, one new connection per request, against the receiver alone | At least 3 times the highest delivery rate |

- If the TLS client reaches its own limit first, the number is a lower bound, and the report says so.
- **On 2 shared cores both tools always take CPU from the service.** No control can remove that. So every run records the CPU of
  each container, and the report shows the share of Locust and the receiver. Above 25% together, or above 90% for
  the whole machine, the table marks the run as "limited by the machine".
- Every run also records the longest delay of the scheduler, and CPU time taken by other virtual machines (`steal`).

**Recorded with every run:** commit, CPU model, cores, memory, image digests, versions, all settings that are not
secret, number of processes, CPU and peak memory per container (from cgroup files, which cost almost nothing), database
connections, queue depth over time, claim durations, empty claims, unused send slots.

## 8. Running, stopping, continuing

```bash
uv run python -m loadtest trial     # short runs, results go to an ignored folder
uv run python -m loadtest run       # the full test; the same command continues it
uv run python -m loadtest status    # what is done, what is left, how long it will take
uv run python -m loadtest report    # writes the tables in docs/PLAN.md
```

- **Saving.** Each finished run is written to a temporary file, flushed to disk and renamed at once. So a file is
  complete or does not exist. `/workspaces` survives a stop of the Codespace.
- **Continuing.** `run` skips every run that has a file. At most the run in progress is lost: under 3 minutes, or 4.5 for the ramp.
- **Nothing disappears.** Each start is noted first. Interrupted runs are listed in the report. A finished run with bad
  numbers is a result: it is kept, and the command never repeats it.
- **Order.** Five rounds, each with every scenario once, starting at another one each time. So a slow phase of the
  machine does not hit only one scenario, and an early stop leaves complete rounds.
- **Refuses to start** with uncommitted code, or to continue if code or settings differ from the first run, or if the
  Codespace came back with another CPU model. Mixing these would make the numbers worthless.
- **No tuning between runs.** The check above enforces it. Problems go into the report.

**Measured duration,** from one full-length trial of every scenario on 2027-01-02:

| Part | Runs | Per run | Together |
|---|---|---|---|
| K, Locust and receiver | 6 | 63 s and 16 s | 4 min |
| M, one update | 3 | 3 s | 0 min |
| Ramp | 1 | 250 s | 4 min |
| A, three levels | 15 | 99 s | 25 min |
| B (also the middle case of M) | 5 | 77 s | 6 min |
| C | 5 | 98 s | 8 min |
| D | 5 | 147 s | 12 min |
| E and F | 10 | 82 s | 14 min |
| G with 2,000 deliveries, HTTP and HTTPS | 10 | 34 s | 6 min |
| M, B with main and with the whole profile | 10 | 88 s | 15 min |
| M, highest accept rate, two cases | 10 | 56 s | 9 min |
| **Sum** | **80** | | **103 min, about 1 h 45 min with building the images** |

**If the trials show more than 3 hours, I would cut in this order:** the accept rate part of M, then the whole-profile
case of M, then the lowest level of A. I would not cut runs per scenario, because rule 2 in section 11 asks for five.

**Raw files.** One JSON per run: the recorded values above, and for each duration the number of deliveries per
millisecond (per 10 ms above one second). That is enough to compute every percentile again, and is up to about
37 kB. Lists of event ids stay out; only the counts are saved, and the ids of lost events if there are any.

**Tables.** `report` writes between markers in PLAN.md, for sections 7.10 (G) and 11. `report --check` runs in CI through
pytest and fails if a table and the files differ. The tables show the median and the range of five runs.

The baseline table gets a row per level of A, and two more columns for due to claimed and claimed to recorded. Fields that
make no sense are marked with a dash, such as API times for a prepared backlog.

## 9. Dependencies and images

All are at least 7 days old today. Nothing already in `uv.lock` changes its version (checked in a copy).

| What | Version, date | Where | Why | Instead |
|---|---|---|---|---|
| `prometheus-client` | 0.27.0, 2026-12-15 | service | Official library, 68 KB, needs no other package | OpenTelemetry: several packages, more than we need. Own text format: easy to get wrong. |
| `locust` | 2.48.0, 2026-12-02 | group `load` | Named in PLAN.md. Brings 26 packages, about 8.5 MB together, among them Flask and gevent | k6 or wrk: another language or no Python logic, and not the plan |
| `prom/prometheus` | v3.17.0, 2026-12-11 | profile `metrics` | Named in PLAN.md, 119 MB | v3.13.7: 106 MB, the older line |
| `grafana/grafana` | 13.4.1, 2026-12-22 | profile `metrics` | Named in PLAN.md, 517 MB | `13.4.1-slim`: 307 MB, but it leaves out the bundled plugins, and the Prometheus data source is one of them since it is no longer built in |

- **Locust 2.49.0 is the newest, but only 4 days old**, so the lock file refuses it.
- **Locust needs pytest below 10.** The project has 9.x. A later update to pytest 10 has to wait for Locust.
- Locust is not in the service image. Group `dev` includes group `load`, so that mypy can check the load test.
- Dependabot already covers Python packages and the images in `compose.yaml`.

## 10. Tests

**Required by PLAN.md**

- Metrics change as expected for success, retry, final failure of every reason, and reclaim. With a real worker, real
  Postgres and a local receiver; each test compares all counters before and after, so an extra count is found too.
- Label names and values: after a run with all kinds of results, every label is on a fixed list, and no id, URL, host
  or customer name appears anywhere in the output
- Lost and duplicate events on known data: nothing lost; one lost; lost at one of two endpoints; duplicate at the
  same endpoint; the same event at two endpoints is no duplicate; request without an answer; event without endpoints;
  received but never accepted; empty input

**Metrics**

- API: new and repeated event; refused event counts nowhere; a failed commit counts nothing; unknown path; invented method
- Claim results: claimed, raced, nothing, error. Releases at shutdown. Stopped deliveries.
- A late result after a reclaim counts as dropped, and not as an outcome
- Waiting times with the injected clock: exact values for a first attempt and a retry; a replayed delivery is not in
  `accepted_to_succeeded_seconds`
- Busy slots go up and come back after success, failure and an unexpected error
- `GET /metrics` on the API port is `404`; the second port answers; no port configured means no listener; a taken port
  stops the start; `compose.yaml` publishes no metrics port, and the three profile services only on `127.0.0.1`

**Queue exporter**

- Right numbers for due, scheduled, in flight and the oldest due; disabled endpoints and old generations do not count;
  an empty queue has age 0
- The cap: one below, equal, one above
- The plans use the index, with many finished and many waiting deliveries
- Two workers and the exporter: the values appear once
- Postgres refuses connections, and Postgres accepts but never answers: the scrape answers within a second, the values
  are gone, and they return afterwards

**Dashboard.** Every metric and label in the dashboard exists in the code. Every item of the acceptance criteria has a panel.
Every panel uses the data source from the repo. Exporter values are never summed.

**Load test code**

- Percentiles against known lists; from counts per millisecond; empty; one value; the middle 80%
- Median and range; the bottleneck rule for E and F on invented numbers, also the undecided cases
- Saving: a crash before the rename leaves no result; continuing skips finished runs, repeats interrupted ones and lists
  them; refuses other code, settings or CPU
- Report: known files give a known table; `--check` finds a changed digit; missing runs give empty cells and never a
  number; a result file holds no secret
- Receiver: counts, slow answers, and the dead port, which really times out
- Scheduler: keeps its rate when the server is slow, and counts what it could not send

**CI, Compose job:** a plain start runs none of the profile services. With the profile, all targets are up in Prometheus,
Grafana has the dashboard, and a panel query returns data. A tiny scenario runs from start to report. This adds the
download of both images to CI, about 640 MB per run.

**Proof that the tests work.** In throwaway copies, I report the output of each:

| Change in the copy | Must fail |
|---|---|
| Count an outcome before the commit | Failed commit; late result |
| Put the endpoint id into a label | Label test |
| Run the queue queries during the scrape | Postgres never answers |
| Remove the cap | Cap test |
| Count duplicates by event only | Same event at two endpoints |
| Change one digit in a table | `report --check` |

## 11. Trial runs before the draft PR

Only to find mistakes, levels and run times: the ramp, one short run of each scenario, and one stop in the middle with a
continue. I report them in the PR as trials. They never enter the tables, and the results folder stays empty until your OK.

## 12. Documents

- **PLAN.md:** exporter and ports in section 3; metrics in a new section 7.12; failure table: exporter or Prometheus down
  affects no delivery; threat model: metrics port; section 7.10: generated table for one fast endpoint; section 11: levels,
  fixed rate, controls, generated tables, conclusion on claiming; defaults; open question 5 gets the measured waiting time
- **README:** how to open the dashboard and run the load test
- **CLAUDE.md:** status, commands

## 13. Not in this step

- Alerts, tracing, log collection, metrics per customer
- A faster poll, `LISTEN/NOTIFY` and Kafka (step 7). No change to the service because of a result.

## 14. Disagreements

**With PLAN.md**

1. **E against F may not answer its question here**, because the CPU is full first. So I add the share of time in which
   the lock is busy, and fix the rule for the conclusion in advance (section 6).
2. **One row for A is not enough.** One rate says little, so A has three levels.
3. **"Warm-up before each run"** does not fit a prepared backlog. There, the first and last 10% are left out instead.
4. **"Accepted to success" for a prepared backlog** mostly says how big I made the backlog. It gets a dash in B, E and F.

**With the request**

5. **"Show that Locust and the receiver are not the bottleneck."** I can show that each is fast enough alone. I cannot show
   that they do not slow the service, because they share its 2 cores. The report will say how much they use.
6. **The cost of the metrics may be too small to see.** Runs on this shared machine probably differ by several percent.
   If the difference is smaller than the range of the runs, I report exactly that, and add the measured time of one
   metric update, which has less noise.
7. **"The raw result of every run."** This holds for everything measured in this step. The isolation tables from step 5 have
   no raw files, so they stay written by hand, with a note that says so.
8. **"No number is copied by hand"** holds for tables. Sentences that explain results will repeat a few numbers. I keep them
   rare, and the report prints the values to check them against.

I disagree with none of the other requirements.
