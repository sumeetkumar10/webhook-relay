# webhook-relay: design and build plan

**Status:** steps 1 to 5 are built. Step 6 is built, but the full load test has not run yet. Step 7 is not built.

## Contents

1. [Goal and non-goals](#1-goal-and-non-goals)
2. [Guarantees and their limits](#2-guarantees-and-their-limits)
3. [Architecture](#3-architecture)
4. [Data model](#4-data-model)
5. [API](#5-api)
6. [Delivery state machine](#6-delivery-state-machine)
7. [Design decisions](#7-design-decisions)
8. [Failure table](#8-failure-table)
9. [Threat model summary](#9-threat-model-summary)
10. [Build order](#10-build-order)
11. [Load test method](#11-load-test-method)
12. [Open questions](#12-open-questions)

### Terms

| Term | Meaning |
|---|---|
| Customer | A tenant of the service. Owns API keys, endpoints and events. |
| Endpoint | A URL that receives a customer's webhooks. |
| Event | One accepted payload. |
| Delivery | One event going to one endpoint. An event with three active endpoints has three deliveries. |
| Attempt | One try at sending a delivery. |
| Lease | A time-limited claim on a delivery. When it expires, another worker may take over. |
| Generation | A number on each endpoint that goes up when it is disabled. A delivery with an older one is never sent again unless it is replayed. |
| Fence | A number on each delivery that goes up at every handover. A write that carries an old fence changes nothing. |
| Transport | How due deliveries reach workers: directly from Postgres, or through Kafka. |

## 1. Goal and non-goals

**Goal.** Accept an event over HTTP, store it durably, and deliver it to each of the customer's
active endpoints. Deliveries are signed. Failures are retried with growing delays, and
deliveries that finally fail can be listed and replayed. One slow or dead endpoint must not hold
up the others.

The project is also meant to show its reasoning: every important choice is written down with its
alternatives and cost, and every performance claim comes from a repeatable test.

**Not in v1**

- Kubernetes
- A web UI
- Ordered delivery
- Event-type filters (every event goes to every active endpoint of the customer)
- Signing secret rotation
- Requests-per-second limits (v1 limits requests in flight, not their rate)

## 2. Guarantees and their limits

| Guarantee | Limit |
|---|---|
| An event answered with `202` is not lost. | Holds as long as Postgres storage survives. v1 has one Postgres node and no replica, so losing its disk loses events. Postgres must run with `fsync` and `synchronous_commit` on. |
| Each delivery is attempted until it succeeds, reaches a final failure or its endpoint is disabled. | Final failures stay visible and can be replayed. A delivery waits while no worker has the encryption key of its endpoint. |
| Delivery is at least once. | Duplicates happen, for example when a worker crashes after the receiver answered. Receivers must dedupe on `webhook-id`. |
| No ordering. | A retried event can arrive after a newer one. |
| In-flight limits hold across all workers. | They count claims recorded in Postgres, and all workers need the same limits. They limit our open requests: a receiver may go on working on one after our timeout. If a worker process is frozen for longer than its lease, its old request can briefly overlap with a new one. |

## 3. Architecture

Postgres is the source of truth in every step. The API, workers and dispatcher keep no state that
matters after a crash.

### Steps 3 to 6: Postgres transport

```mermaid
flowchart LR
    client["Customer system"] -->|"POST /v1/events"| api["API"]
    api -->|"event + deliveries, one transaction"| pg[("PostgreSQL")]
    worker["Workers"] -->|"1. claim with lease"| pg
    worker -->|"2. signed request, SSRF-safe client"| receiver["Receiver endpoints"]
    worker -->|"3. record result"| pg
    sweeper["Sweeper loop, inside each worker"] -->|"reclaim expired leases"| pg
```

### Step 7: Kafka transport

```mermaid
flowchart LR
    client["Customer system"] -->|"POST /v1/events"| api["API"]
    api -->|"event + deliveries, one transaction"| pg[("PostgreSQL")]
    dispatcher["Dispatcher"] -->|"1. reserve slot, mark queued"| pg
    dispatcher -->|"2. delivery id + fence"| kafka[["Kafka topic"]]
    kafka -->|"3. message"| worker["Workers"]
    worker -->|"4. start lease if fence matches"| pg
    worker -->|"5. signed request, SSRF-safe client"| receiver["Receiver endpoints"]
    worker -->|"6. record result"| pg
    sweeper["Sweeper loop, inside each worker"] -->|"expired leases and dispatches"| pg
```

| Component | Job |
|---|---|
| API | Authenticates customers, validates and stores events, manages endpoints, lists and replays deliveries. Never sends webhooks. |
| Worker | Claims deliveries (or starts them from Kafka messages), sends them and records results. |
| Sweeper | Periodic loop in every worker process. Returns expired leases and expired dispatches to the queue, and stops waiting deliveries of disabled endpoints. Several can run at once. |
| Dispatcher | Step 7 only. Picks due deliveries, reserves in-flight slots and publishes messages to Kafka. |
| CLI | Creates customers and API keys, revokes keys. There is no public sign-up. |
| Queue exporter | Reads the state of the queue from Postgres for Prometheus. Starts only with the Compose profile `metrics`. Changes nothing, and no delivery depends on it. See section 7.12. |

The transport is a configuration setting. Both stay available through v1.0.

## 4. Data model

```mermaid
erDiagram
    customers ||--o{ api_keys : has
    customers ||--o{ endpoints : owns
    customers ||--o{ events : sends
    events ||--o{ deliveries : "fans out to"
    endpoints ||--o{ deliveries : receives
    deliveries ||--o{ attempts : records
```

All ids are random UUIDs. Times are `timestamptz`. Status columns are text with a `CHECK`
constraint. Queries run at `READ COMMITTED`.

### customers

| Column | Notes |
|---|---|
| `id` | Primary key |
| `name` | Not null, 1 to 200 characters |
| `last_claimed_at` | Null until the first claim. Used to take turns between customers. |
| `created_at` | |

### api_keys

| Column | Notes |
|---|---|
| `id` | Primary key |
| `customer_id` | Foreign key |
| `key_hash` | SHA-256 of the key, `UNIQUE`. The key itself is never stored. |
| `display_prefix` | First characters, so that people can tell keys apart |
| `created_at`, `revoked_at` | A revoked key stops working at once |

### endpoints

| Column | Notes |
|---|---|
| `id`, `customer_id` | Primary key; foreign key; `UNIQUE (customer_id, id)` for the composite foreign key below |
| `url` | Not null, at most 2048 characters |
| `status` | `active` or `disabled` |
| `generation` | `bigint`, starts at 0, goes up at every disable. Added in step 4. |
| `secret_ciphertext`, `secret_key_id` | Encrypted signing secret, and which encryption key was used |
| `last_claimed_at` | Used to take turns between a customer's endpoints |
| `created_at`, `updated_at` | |

Indexes: `(customer_id) WHERE status = 'active'`, for fan-out and claiming, and
`(customer_id, created_at, id)` for paging, from step 4.

### events

| Column | Notes |
|---|---|
| `id`, `customer_id` | Primary key; foreign key; `UNIQUE (customer_id, id)` |
| `idempotency_key` | Not null, 1 to 255 characters, `UNIQUE (customer_id, idempotency_key)` |
| `payload` | `bytea`: the exact request body |
| `payload_sha256` | Compared when an idempotency key is reused |
| `created_at` | |

The payload is not `jsonb`, because `jsonb` can reorder keys, drop duplicate keys and change
number formatting. The bytes sent would then differ from the bytes the customer gave us.

### deliveries

| Column | Notes |
|---|---|
| `id` | Primary key |
| `customer_id`, `event_id`, `endpoint_id` | Composite foreign keys `(customer_id, event_id)` and `(customer_id, endpoint_id)`, so a delivery can never join two customers |
| `endpoint_generation` | The generation of the endpoint when the delivery was created or last replayed. Added in step 4. |
| `status` | `pending`, `in_flight`, `succeeded`, `failed`; step 7 adds `queued` |
| `next_attempt_at` | When the delivery is due. While `in_flight`, still the time when it became due. Null exactly when the status is final (`succeeded` or `failed`). |
| `fence` | `bigint`, starts at 0, goes up at every handover and never goes down |
| `lease_owner`, `lease_expires_at` | Set exactly when `in_flight` |
| `dispatch_deadline` | Set exactly when `queued`. Added in step 7. |
| `attempts_total` | Numbers the attempts over the delivery's whole life |
| `attempts_in_budget` | Counts towards the maximum. Replay resets it to 0. |
| `failure_reason` | Set exactly when `failed`: `attempts_exhausted`, `secret_error`, `gone` or `endpoint_disabled` |
| `created_at`, `updated_at`, `completed_at` | |

Constraint: `UNIQUE (event_id, endpoint_id)`. The "exactly when" rules above are `CHECK`
constraints.

Step 2 creates only pending deliveries, so it has only the ids, `status` (always `pending`),
`next_attempt_at` (not null) and `created_at`. Step 3 adds the other statuses together with the
columns and `CHECK` constraints that they need.

| Index on deliveries | Used for | Step |
|---|---|---|
| `(endpoint_id, endpoint_generation, next_attempt_at) WHERE status = 'pending'` | Finding due deliveries per endpoint, and those that a disable has stopped. Step 3 had it without the generation. | 4 |
| `(lease_expires_at) WHERE status = 'in_flight'` | Reclaiming expired leases | 3 |
| `(customer_id, completed_at, id) WHERE status = 'failed'` | Failed list, read backwards | 4 |
| `(endpoint_id, completed_at, id) WHERE status = 'failed'` | Bulk replay, and the failed list of one endpoint | 4 |
| `(customer_id, endpoint_id) WHERE status = 'in_flight'` | In-flight counts: the customer count uses the first column, the endpoint count both | 5 |
| `(dispatch_deadline) WHERE status = 'queued'` | Reclaiming expired dispatches | 7 |

Step 7 rebuilds the in-flight count index so that it also covers `queued`.

### attempts

| Column | Notes |
|---|---|
| `id`, `delivery_id` | Primary key; foreign key |
| `attempt_number` | `UNIQUE (delivery_id, attempt_number)` |
| `outcome` | `in_progress`, `succeeded`, `failed` or `crashed` |
| `status_code` | Null if no response arrived |
| `duration_ms` | Null while in progress and for crashed attempts |
| `error_type` | For example `http_status`, `timeout`, `dns_error`, `connect_error`, `tls_error`, `connection_lost`, `invalid_response`, `blocked_address`, `blocked_port`, `blocked_scheme`, `secret_error`, `worker_crash` |
| `started_at`, `finished_at` | |

The response body is never stored. It could contain a receiver's private data, and it would turn
any gap in the SSRF protection into a way to read internal pages.

## 5. API

Customers authenticate with `Authorization: Bearer <api key>`. A resource that belongs to another
customer returns `404`, the same as one that does not exist.

| Method and path | Purpose | Success | Step |
|---|---|---|---|
| `GET /healthz` | Process is running | `200` | 1 |
| `GET /readyz` | Postgres is reachable | `200`, else `503` | 1 |
| `POST /v1/endpoints` | Register an endpoint. The response shows the signing secret once. | `201` | 1 |
| `GET /v1/endpoints`, `GET /v1/endpoints/{id}` | Read endpoints, without secrets | `200` | 1 |
| `POST /v1/events` | Accept an event | `202` | 2 |
| `GET /v1/events/{id}` | Event metadata and its deliveries | `200` | 2 |
| `GET /v1/deliveries/{id}` | Delivery with its attempt history | `200` | 3 |
| `PATCH /v1/endpoints/{id}` | Set status to `active` or `disabled` | `200` | 4 |
| `GET /v1/deliveries?status=failed` | Failed list, cursor paging, optional endpoint filter | `200` | 4 |
| `POST /v1/deliveries/{id}/replay` | Replay one failed delivery | `202` | 4 |
| `POST /v1/endpoints/{id}/replay-failed` | Replay all failed deliveries of one endpoint, optionally only those with one failure reason | `202` | 4 |

Metrics are served on a separate internal port from step 6, not on the public API.

Registering an endpoint returns `400` if the URL is not acceptable or its port is not allowed
(section 7.8). Registering or enabling an endpoint returns `409` if the customer is already at the
active endpoint limit. Setting the status that an endpoint already has changes nothing and returns
`200`. Replaying one delivery returns `409` if it is not `failed` or its endpoint is disabled.

Every `/v1` route returns `503` with error code `service_unavailable` if Postgres cannot be reached,
drops the connection or does not answer in time. This includes the API key check. Errors that Postgres
reports about our own data or SQL, such as a violated constraint, are `500`.

**Longest wait for Postgres.** One time limit (`database timeout`, 5 seconds by default) covers a
whole transaction: waiting for a pooled connection, connecting, the pre-ping, every query and the
commit. A connection that reaches it is closed, not reused. A `/v1` request runs at most two
transactions, the API key check and its own work, so it spends at most 10 seconds on Postgres. The
exception is bulk replay, which has its own limit (see `replay-failed` below). If Postgres already hangs
when the request arrives, it ends after 5 seconds. Migrations and the CLI have no such limit.

**Request bodies.** Every `/v1` route with a body checks the API key first and then reads the body with
two limits: its size (`maximum payload`, 256 KiB by default) and the time until all of it has arrived
(`body timeout`, 10 seconds by default). No database connection is held while reading. If the response
starts before the whole body was read, for example a `401` or `413`, the server closes the connection
(`Connection: close`). Otherwise it would go on receiving a body that it already refused. A client that
is still sending may then see a connection error instead of the response.

**Longest `POST /v1/events` request.** With the default settings it takes at most 20 seconds after its
headers have arrived, plus a moment of our own processing:

| Part | At most |
|---|---|
| API key check | 5 s |
| Reading the body | 10 s |
| Accept transaction, including waiting for another request with the same key | 5 s |
| **Total** | **20 s** |

Clients should wait longer than that before they give up. A client that disconnects earlier cancels its
request: if the accept transaction has not started to commit, nothing is stored.

**`503` when registering an endpoint.** If the connection is lost during the commit, the endpoint may
exist although the client never saw its signing secret. Registration has no idempotency key, so a
blind retry can create a second endpoint, and the first one counts towards the limit and receives
events that the client cannot verify. Clients should call `GET /v1/endpoints` before retrying. The
secret of such an endpoint cannot be shown again, but it can be disabled.

### Error codes

Every error of the API has the same shape. `code` is stable and meant for programs, `message` is for
people and may change. Neither repeats what the client sent.

```json
{"error": {"code": "idempotency_key_reused", "message": "..."}}
```

| Status | Code | Meaning | Step |
|---|---|---|---|
| `400` | `bad_request` | The body of a request about endpoints cannot be decoded | 1 |
| `400` | `invalid_url` | The endpoint URL is not acceptable | 1 |
| `400` | `invalid_idempotency_key` | `Idempotency-Key` is missing, malformed or repeated | 2 |
| `400` | `invalid_parameter` | A query parameter is missing, unknown, repeated or has a wrong value | 4 |
| `400` | `invalid_cursor` | The cursor is broken, or belongs to another list, filter or customer | 4 |
| `400` | `invalid_failure_reason` | `replay-failed`: there is no such failure reason | 4 |
| `400` | `invalid_payload` | The event is empty, not strict JSON in UTF-8, or nested too deep | 2 |
| `401` | `unauthorized` | The API key is missing or wrong | 1 |
| `404` | `not_found` | No such resource, or it belongs to another customer | 1 |
| `405` | `method_not_allowed` | The path does not support this method | 1 |
| `408` | `request_timeout` | The body did not arrive in time | 2 |
| `409` | `endpoint_limit_reached` | The customer is at the active endpoint limit | 1 |
| `409` | `endpoint_disabled` | Replay: the endpoint is disabled | 4 |
| `409` | `delivery_not_failed` | Replay: the delivery is not `failed` | 4 |
| `413` | `payload_too_large` | The body is over the size limit | 2 |
| `415` | `unsupported_media_type` | The event is not `application/json`, or it is compressed | 2 |
| `422` | `idempotency_key_reused` | The key was already used for an event with other bytes | 2 |
| `422` | `invalid_request` | The body of a request about endpoints has the wrong shape | 1 |
| `500` | `internal_error` | A mistake in the service | 1 |
| `503` | `service_unavailable` | Postgres is unavailable or did not answer in time | 1 |

Later steps add their codes to this table. If a client disconnects, the log shows its request with
status `400`, but nobody receives that response.

### POST /v1/events

The raw request body **is** the payload. There is no wrapper object. Everything about the request
that is not payload goes in headers.

```http
POST /v1/events
Authorization: Bearer <api key>
Idempotency-Key: order-1001-paid
Content-Type: application/json

{"type":"order.paid","data":{"order_id":"1001"}}
```

```json
{"id": "evt_...", "created_at": "...", "delivery_count": 2}
```

| Case | Response |
|---|---|
| New key | `202` with the new event |
| Same key, same bytes | `202` with the original event, plus `Idempotent-Replayed: true` |
| Same key, different bytes | `422` |
| Missing, malformed or repeated `Idempotency-Key` | `400` |
| Not valid JSON in UTF-8, an empty body, or more than 1,000 levels of nesting | `400` |
| Bad or missing API key | `401` |
| The whole body did not arrive within the body timeout | `408` |
| Body over the configured limit | `413`, enforced while reading, not only from `Content-Length` |
| Not `application/json`, or a compressed body | `415` |
| Postgres unavailable, or connection lost during the commit | `503`: the outcome is not confirmed, and the event may or may not be stored. The client must retry with the same key and the same bytes. |

- **Same body means same bytes.** `{"a":1}` and `{ "a": 1 }` are the same JSON but different
  bodies, so reusing a key with the other formatting returns `422`. A client that retries should
  resend the bytes it sent the first time.
- **Order of checks.** The first failure decides the response: API key (`401`), content type and
  encoding (`415`), `Idempotency-Key` (`400`), declared size (`413`), reading the body (`413`, `408`),
  JSON (`400`), then the accept transaction (`422`, `503`, `202`).
- **`Idempotency-Key`** has 1 to 255 visible ASCII characters (0x21 to 0x7E) without the comma, so
  also no spaces. Proxies may join repeated headers with a comma. Keys are compared exactly: upper and
  lower case differ, and quotes are part of the key. The key is never logged or returned.
- **JSON is checked strictly.** Python's parser accepts `NaN` and `Infinity`, which are not JSON.
  They are rejected, and so is a byte order mark. Numbers may have any length.
- **Nesting** may be at most 1,000 levels deep; `[]` is one level and `[[]]` is two. This is our own
  limit. Python's parser has one too, but it is not documented and differs between builds.
- **`delivery_count`** is the number of deliveries created with the event. A repeated request counts the
  original deliveries, so it gets the original number even if endpoints were added or disabled since.
- **No active endpoints.** The event is still accepted, with `"delivery_count": 0`. Endpoints
  registered later do not receive earlier events.

### PATCH /v1/endpoints/{id}

```json
{"status": "disabled"}
```

- **Disabling** takes effect when the response arrives: no new attempt starts after it. Attempts that had
  already started may finish, and can still succeed. All other unfinished deliveries end as `failed` with
  `endpoint_disabled`. With a large backlog that takes some seconds, and until then they are shown as
  `pending`. Section 7.9 explains how.
- **Enabling** never resumes those deliveries, not even right after the disable. They can be replayed.
- **A late failure.** An attempt that had started before the disable may fail after the endpoint was enabled
  again. Its delivery then ends as `endpoint_disabled` too, possibly after a bulk replay has already answered
  `has_more: false`, because it was neither failed nor waiting at that time. It is in the failed list, and a
  later replay delivers it.

### Lists: GET /v1/endpoints and GET /v1/deliveries?status=failed

Endpoints come oldest first, failed deliveries newest first. `limit` is 1 to 100, and 50 if not given.
`next_cursor` is null on the last page. Otherwise it is passed as `cursor`, with the same filter, to get the
next page. Unknown and repeated parameters are refused, because a misspelt filter would otherwise list
everything.

**The cursor** has 44 characters: base64url of a version (1 byte), the time (8) and id (16) of the last row,
and the first 8 bytes of a SHA-256 over the list, the customer, the filter and those values.

- It is a position and not a page number. A row that stays in the list the whole time appears exactly once,
  whatever else is replayed or fails between two pages. New failures appear in the next listing.
- A row that commits a moment late can sort before a page that was already read. It also appears in the next
  listing.
- The checksum finds mistakes. It is no protection, because it holds no secret. Customers are kept apart by
  the filter on the customer of the API key, which every query has. A forged cursor only chooses another
  place in the caller's own list.

### POST /v1/endpoints/{id}/replay-failed

The body is optional. Without it, every failed delivery of the endpoint is replayed.

```json
{"failure_reason": "endpoint_disabled"}
```

```json
{"replayed": 1200, "has_more": false}
```

(The number is an example, not a measurement.)

| Case | Response |
|---|---|
| Endpoint active | `202` with the number of deliveries replayed by this call, which can be 0 |
| Endpoint disabled | `409` with error code `endpoint_disabled`; nothing is replayed |
| Endpoint disabled partway | `202` with the count so far and `has_more: true` |
| Unknown failure reason | `400` |
| Postgres fails partway | `503`. Finished batches stay replayed. |
| Unknown endpoint, or another customer's | `404` |

- **Bounded batches.** The call works through the failed deliveries oldest first, in short
  transactions of limited size. Each batch locks the endpoint, checks that it is still active, and
  then moves its deliveries. No transaction covers the whole backlog.
- **Bounded calls.** One call replays at most a configured number of deliveries. If more are left,
  `has_more` is `true` and the client calls again. It skips deliveries that failed after the call
  started, so a call never replays the same delivery twice. It also starts no new batch after 10 seconds.
  With the default settings, the longest request takes 30 seconds: API key 5, body 10, batches 10 and the
  last one 5.
- **Right after a disable**, `has_more` is also `true` while deliveries are still being stopped, even if
  `replayed` is 0. The client waits a second and calls again. An attempt that is still running is not
  included (see "a late failure" above).
- **Safe to call twice.** Only `failed` deliveries are moved, and replaying makes them `pending`.
  Two calls at once, or a retry after a lost response, therefore never replay the same failure
  twice. The second call counts only what it moved itself.
- **Interrupted calls.** If the endpoint is disabled or the API crashes partway, finished batches
  stay replayed and the rest stay `failed`. A disable ends the call with the count so far and
  `has_more: true`.
- **In-flight limits still apply.** Replay only makes deliveries due. They are claimed like any
  others, so a large replay cannot exceed them (section 7.10).

## 6. Delivery state machine

`queued` exists only from step 7, and only with the Kafka transport.

```mermaid
stateDiagram-v2
    [*] --> pending: event accepted
    pending --> in_flight: claimed (Postgres transport)
    pending --> queued: dispatched (Kafka transport)
    queued --> in_flight: message fence matches
    queued --> pending: dispatch deadline passed or publish failed
    in_flight --> succeeded: 2xx
    in_flight --> pending: retry, crash with attempts left, or released unsent
    in_flight --> failed: attempts used up or 410
    pending --> failed: endpoint disabled since
    queued --> failed: endpoint disabled
    failed --> pending: replay, single or bulk
    succeeded --> [*]
```

| From | To | Trigger | What is written | Step |
|---|---|---|---|---|
| (new) | `pending` | Event accepted | Due immediately | 2 |
| `pending` | `in_flight` | Worker claims it | Fence +1, lease, attempt row, both counters +1 | 3 |
| `in_flight` | `succeeded` | 2xx | Attempt `succeeded` | 3 |
| `in_flight` | `pending` | Released before sending | Fence +1, attempt row removed, both counters -1, due time unchanged | 3 |
| `in_flight` | `pending` | Lease expired, attempts left | Fence +1, attempt `crashed`, next due time | 3 |
| `in_flight` | `failed` | Lease expired, no attempts left | Fence +1, attempt `crashed`, `attempts_exhausted` | 3 |
| `in_flight` | `pending` | Failed, attempts left | Attempt `failed`, next due time | 4 |
| `in_flight` | `failed` | Failed, no attempts left | Attempt `failed`, `attempts_exhausted` | 3 |
| `in_flight` | `failed` | Secret cannot be decrypted | Attempt `failed`, `secret_error` | 3 |
| `in_flight` | `failed` | `410 Gone` | Attempt `failed`, `gone` | 4 |
| `pending` | `failed` | Endpoint was disabled since the delivery was created or last replayed. It may be active again. | Fence +1, `endpoint_disabled` | 4 |
| `failed` | `pending` | Replay, single or bulk; endpoint must be active | Fence +1, budget counter reset to 0, current generation, due immediately | 4 |
| `pending` | `queued` | Dispatcher picks it | Fence +1, dispatch deadline | 7 |
| `queued` | `in_flight` | Worker starts it, fence matches | Fence +1, lease, attempt row, both counters +1 | 7 |
| `queued` | `pending` | Dispatch deadline passed, or publish failed | Fence +1, due time unchanged, no attempt counted | 7 |
| `queued` | `failed` | Endpoint disabled | Fence +1, `endpoint_disabled` | 7 |

- Every write that leaves `in_flight` or `queued` checks both the status and the fence. If either
  has changed, the write does nothing.
- Bulk replay is the same transition as single replay, applied in batches. It moves only rows that
  are still `failed` when their batch locks them.
- An `in_flight` delivery is not interrupted when its endpoint is disabled. If the attempt fails,
  the delivery returns to `pending` and the sweeper then stops it with `endpoint_disabled`, even if the
  endpoint is active again by then.
- Step 3 had no retries for completed failures, and a fixed delay after crashed attempts.

## 7. Design decisions

### 7.1 Postgres is the source of truth

Events, deliveries, attempts, retry times and limits all live in Postgres.

- **Reason.** One place to look, one transaction to rely on. After any crash, the correct next
  step can be worked out from the tables alone.
- **Alternatives.** Kafka as the source of truth with state rebuilt from the log; Redis for queue
  state and limits; state split across several stores.
- **Trade-off.** Every claim and result is a database write, so Postgres is both the throughput
  limit and the single point of failure. Busy queue tables also need healthy autovacuum.

### 7.2 Postgres queue first, Kafka as transport later

Steps 3 to 6 read due deliveries straight from Postgres with row locks and `SKIP LOCKED`. Step 7
adds Kafka between a dispatcher and the workers. Retry timing never moves to Kafka.

| | Postgres only | Kafka | RabbitMQ | Redis Streams |
|---|---|---|---|---|
| Extra system to run | None | Yes, the heaviest here (JVM) | Yes | Yes |
| Saving work and queueing it atomically | Yes, same transaction | No, needs a dispatcher | No, needs a dispatcher | No, needs a dispatcher |
| Acknowledging single messages | Yes, per row | Classic consumer groups commit an offset per partition | Yes | Yes |
| More consumers than partitions | Not applicable | Extra consumers sit idle (classic groups) | Fine | Fine |
| Delayed retries | A column and an index | Not built in | Through expiry and dead-letter queues, or a plugin | Not built in |
| Re-reading old messages | Query the tables | A core strength | Not with ordinary queues | Yes, within retained length |
| Durability | Write-ahead log | Replicated log; one node here, so no replication | Good with replicated queues | Depends on persistence settings |

- **Honest conclusion.** At this scale, Postgres alone is the right choice. If a broker were
  needed only to hand out work, RabbitMQ would fit more naturally. Kafka is here to learn how to
  combine it safely with a database, and to measure what it costs. Workers still write every start
  and result to Postgres, so Kafka does not remove the main bottleneck and may well be slower on
  2 cores. That result will be published either way.
- **Trade-off.** Two code paths to test, one more failure mode, and more memory and CPU used on a
  small machine.

#### How Kafka is used safely

1. The dispatcher claims due deliveries in a short transaction: it checks the in-flight limits,
   marks each delivery `queued`, raises the fence and sets a dispatch deadline.
2. **After** that commits, it publishes one message per delivery with the delivery id and the
   fence. No payload or secret goes into Kafka.
3. A worker reads a message only when it has a free send slot. It runs one conditional update:
   `queued` to `in_flight`, only if the fence equals the one in the message. This raises the
   fence, starts the lease and creates the attempt row.
4. The worker then commits the Kafka offset, **before** the HTTP request. If the update matched
   nothing, the message is old. The worker commits the offset and skips it.
5. It sends the webhook and records the result exactly as in the Postgres transport.

If a dispatch deadline passes, the sweeper returns the delivery to `pending` with a new fence, and
the dispatcher later sends a new message. The old message can still arrive, but its fence no
longer matches, so it can never start a second attempt.

Why a crash is safe on either side of the offset commit:

| Crash | Result |
|---|---|
| Before the conditional update commits | Postgres still says `queued`. Kafka delivers the message again, or the dispatch deadline passes and a new one is sent. |
| After the update, before the offset commit | Kafka delivers the message again. The fence has moved on, so it is skipped. The lease expires and the sweeper reclaims the delivery. |
| After the offset commit | The message is gone, but Postgres holds an `in_flight` row with a lease. It expires and is reclaimed. |

The offset only means "Postgres knows about this message". It never means "the webhook was
delivered". Committing early also means that a slow receiver cannot block a partition.

- **Alternatives.** Committing the offset after the HTTP request: slow receivers would hold back
  the offset, and out-of-order completions would need tracking, for no extra safety. Starting the
  lease in the dispatcher: time spent waiting in Kafka would use it up and cause duplicates.
  Publishing inside the transaction: it would stay open during a network call.

### 7.3 At-least-once, no ordering

- **Reason.** When a connection drops after a request was sent, the sender cannot know whether it
  was processed. It can risk a duplicate or risk a loss. This service risks a duplicate.
- **Webhook ID.** `webhook-id` is the event id. It stays the same across retries and replays, so
  receivers can dedupe on it. Each attempt gets a new timestamp and signature.
- **Alternatives.** At-most-once loses events. Ordered delivery means one stuck event blocks
  everything behind it for that endpoint.
- **Trade-off.** Receivers must dedupe. Two endpoints that lead to the same receiver get the same
  ID, so that receiver will treat the second one as a duplicate.

### 7.4 Event and deliveries in one transaction

The event and one delivery per active endpoint are inserted in one transaction. `202` is sent only
after it commits.

- **Reason.** There is no moment when an event is accepted but its deliveries do not exist.
- **Alternatives.** Save the event and fan out later in a background job: a faster response, but
  one more state to recover. Answer before saving: loses events in a crash.
- **Trade-off.** Response time includes the commit and grows with the number of endpoints, so the
  number of active endpoints per customer is limited.

### 7.5 Idempotency per customer

`Idempotency-Key` is required, and unique per customer in the database.

- **How it works under concurrency.** The insert uses `ON CONFLICT DO NOTHING`. If another request
  with the same key is still open, Postgres makes this one wait. If the other commits, a second
  statement reads its row and compares the payload hash. If it rolls back, this insert goes ahead.
  Exactly one event is created. If the other stays open for too long, this request reaches the database
  timeout and gets `503`. It has stored nothing and can be retried.
- **Clients that give up.** A client may disconnect while its request waits like this. The API notices
  and cancels the transaction, so nothing is stored for a client that is gone, even if the other
  request then rolls back.
- **Reason.** A client whose connection dropped can safely send the event again.
- **Alternatives.** Checking first and then inserting has a race. A lock in Redis adds a second
  source of truth. An optional key makes unsafe retries easy to write by accident. Comparing
  normalised JSON would accept reformatted bodies, but needs a rule for what "equal" means for
  numbers and duplicate keys.
- **Trade-off.** Clients must create keys and resend identical bytes. Keys are kept as long as
  events are, which is an open question.

### 7.6 Claiming, leases and fences

**The claim transaction** handles one customer, one endpoint and a small batch:

1. Among customers with due deliveries on an active endpoint, lock the one that waited longest
   since its last turn, skipping customers locked by another worker. Customers and endpoints at their
   in-flight limit are skipped too.
2. Among that customer's active endpoints with due deliveries, lock the one that waited longest, again
   skipping those at their limit.
3. Count the in-flight deliveries of both, in separate statements, and work out the free places.
4. Lock the endpoint's oldest due deliveries, up to the smallest of the batch size, the worker's
   free send slots and the free places.
5. Mark them claimed, create the attempt rows, update `last_claimed_at` on the customer and the
   endpoint, and commit.

- **Lock order.** Every transaction that takes more than one of these locks takes them in the
  order customer, endpoint, delivery. Skipping a level is allowed, going back is not. This rules
  out deadlocks between claiming, disabling, replaying and sweeping. Registering or enabling an
  endpoint also locks the customer first, which keeps the active endpoint limit exact.
- **Who locks what.** Accepting an event takes only `KEY SHARE` locks, which conflict with none of these.

  | Transaction | Customer | Endpoint | Delivery |
  |---|---|---|---|
  | Claim | first, skips locked | second, skips locked | third, skips locked |
  | Register or enable an endpoint | first | second | |
  | Disable an endpoint | | first | |
  | Replay, one delivery or one batch | | first | second |
  | Result or release | | | only |
  | Reclaim, stop | | | only, skips locked |

- **Lock type.** Customer and endpoint rows are locked with `FOR NO KEY UPDATE SKIP LOCKED`, and
  deliveries with `FOR UPDATE SKIP LOCKED`. A plain `FOR UPDATE` on customers or endpoints would
  block new events, because inserting rows that reference them takes a `KEY SHARE` lock.
- **Fairness.** Customers take turns, and each turn takes at most one batch, so a customer with a
  huge backlog cannot push others out of the queue. The same rule applies between a customer's
  endpoints. If a turn finds nothing to claim after locking, `last_claimed_at` is still updated so
  that the turn passes on. This shares turns. What keeps slow endpoints from occupying every send slot
  are the limits of section 7.10.
- **Order of turns.** Both searches order by `last_claimed_at ASC NULLS FIRST, id ASC`. The column is
  null until the first claim, and Postgres sorts nulls last in ascending order by default, so
  without `NULLS FIRST` a new customer or endpoint could wait forever behind busy ones. The `id` is
  a stable tie-breaker when several are null or equal.
- **Lease.** The claim commits before the HTTP request, so no transaction is open while sending.
  The lease starts when the claim starts, so a slow claim uses up part of it. The database timeout,
  the total request timeout and the time limit for writing the result must together be shorter than
  the lease. This is checked at startup. A worker also checks before each request that enough of the
  lease is left, and otherwise releases the delivery.
- **Waiting for work.** A claim that finds nothing is followed by a wait of one poll interval, 0.25 to 0.75
  seconds with the defaults. The wait ends early when one of the worker's own attempts has ended and its
  result is stored, or when its sweeper has reclaimed a lease, because a place may be free again. Without
  this, an endpoint at its limit got about 5 deliveries per poll interval, however fast it answered. The
  signal is cleared before each claim, so a result that is stored during a claim leads to another one.
  After a database error, results do not shorten the wait.
- **Places freed by another worker.** Workers do not tell each other. The worker that frees a place wakes
  itself, and it has a free send slot, because it has just finished a delivery. If it cannot use the place,
  for example because it is stopping or has another encryption key, another worker finds it at its next poll.
- **Encryption key.** A worker claims only for endpoints whose `secret_key_id` matches its own key.
  Deliveries of other endpoints stay `pending` and use no attempt. They wait until a worker with the
  right key runs, however long that takes. Workers log a warning with the number of such endpoints, at
  most once every 5 minutes. Without this rule, a worker with a wrong key would turn the whole backlog
  into `failed`.
- **Connections.** A worker uses at most 5 database connections, whatever its number of send slots: one
  for claiming, one for sweeping and three for storing results. A slot holds none while it sends.
- **Losing a lease.** The sweeper returns expired leases to the queue and raises the fence. The old
  worker's result then matches no row and is dropped. The sweeper works in rounds of one batch of expired
  leases and one batch of deliveries to stop, so that neither holds up the other or a shutdown. If the lease has expired but nobody has
  reclaimed it yet, the result is still accepted, because it is the newest one.
- **Attempts.** The attempt row is created with the claim. A worker that dies between claiming and
  sending therefore uses up an attempt, because nobody can tell afterwards whether it sent
  anything. This also stops a delivery that crashes workers from looping forever.
- **Time.** Due times and leases use the injected clock, passed into the queries. On one host all
  processes share it. Across hosts, clock differences could reclaim a lease early and cause a
  duplicate, but fences are not based on time, so an old result still could not win.

**Graceful shutdown.** On `SIGTERM` a worker:

1. stops claiming (or stops reading from Kafka);
2. releases deliveries that were not yet handed to the HTTP client: back to `pending`, attempt row
   removed, nothing counted;
3. lets requests already started finish within their normal timeout and records the results;
4. exits.

Anything handed to the HTTP client counts as possibly sent and is never released. The container's
stop grace period must be longer than the request timeout plus the result margin; Docker Compose's
default of 10 seconds is too short. If the process is killed anyway, the lease covers it. A
dispatcher that gets `SIGTERM` stops picking deliveries, finishes publishing and exits.

**Errors inside a worker.** An unexpected error in one delivery is logged and affects no other delivery.
Its lease expires and the attempt counts as crashed. Errors in the claim loop and the sweep loop are
logged and the loop goes on after a pause. If one of the loops ends anyway, the worker stops as on
`SIGTERM` and exits with an error, and Docker Compose starts it again. A worker that looks alive but no
longer claims or sweeps would be worse.

- **Alternatives.** Holding the row lock during the HTTP request is simpler, but ties up a database
  connection per request and blocks vacuum. "Oldest due first" over all deliveries is simpler, but
  a capped endpoint's backlog would hide healthy endpoints.
- **Trade-off.** After a crash, a delivery waits until its lease expires. Only one worker can claim
  for a given customer at a time. The search for due work also checks active endpoints that have
  none, so its cost grows with the number of active endpoints. That suits this scale. Load test
  scenarios E and F measure whether claiming per customer is a bottleneck.

### 7.7 Signing, secrets and API keys

- **Signature.** [Standard Webhooks](https://github.com/standard-webhooks/standard-webhooks/blob/main/spec/standard-webhooks.md),
  symmetric scheme: HMAC-SHA256 over `id.timestamp.body`, sent in `webhook-id`, `webhook-timestamp`
  and `webhook-signature` (`v1,<base64>`). Our ids never contain a `.`, as the spec asks.
- **Signing secrets.** 32 random bytes per endpoint, shown once as `whsec_<base64>`. Stored with
  AES-256-GCM, using a key from the environment. The endpoint id is bound into the encryption, so a
  ciphertext copied to another row does not decrypt. `secret_key_id` leaves room for changing the
  encryption key later.
- **API keys.** Long random strings stored as SHA-256. Slow password hashes protect guessable
  passwords. They add nothing for a random 256-bit key and would slow down every request.
- **Damaged secrets.** If a secret has the right key id but cannot be decrypted, nothing is sent and the
  delivery becomes `failed` with `secret_error` at once. It is never retried, because it cannot repair
  itself. An operator fixes the cause and replays the delivery.
- **Reason.** Receivers can verify with existing libraries. A database leak alone reveals no usable
  key or secret.
- **Alternatives.** Our own signature format: more work for receivers. Asymmetric signatures: also
  in the spec and better for non-repudiation, but more to manage. A cloud key service: stronger,
  but ties the project to a provider.
- **Trade-off.** Someone with both the database and the environment key can read signing secrets.
  Without rotation in v1, replacing a secret means registering a new endpoint.

### 7.8 SSRF protection at delivery time

Customers choose the URLs this service calls, so a URL must not reach our internal network. A check
at registration alone is not enough, because DNS can change afterwards. For each attempt, the one
SSRF-safe client:

1. requires HTTPS and an allowed port;
2. resolves the hostname and rejects the attempt if **any** address is not public;
3. connects to one of the checked addresses, trying the next if connecting fails, without a second
   DNS lookup;
4. keeps the original hostname for the `Host` header, SNI and certificate verification;
5. ignores proxy environment variables and follows no redirects (a `3xx` is a failure);
6. applies one total deadline from DNS to the end of the response, because httpx itself has only
   per-phase timeouts;
7. asks for an uncompressed response. After the status has arrived, it reads the body for at most 1 more
   second, never past the total deadline, and stops after a fixed number of bytes. It throws the body
   away and closes the connection.

- **What counts as public.** Globally routable unicast addresses only. Loopback, private,
  link-local (including cloud metadata addresses), carrier-grade NAT, multicast, reserved and
  unspecified addresses are rejected. So are `192.0.0.0/24`, `2001::/23`, `3fff::/20`, `5f00::/16` and
  `168.63.129.16`, an Azure platform address that looks public. IPv4 addresses embedded in IPv6 as
  IPv4-mapped or NAT64 addresses are unwrapped and checked too. 6to4, Teredo and IPv4-compatible
  addresses are always rejected. An address must pass our own list and Python's `is_global`, which
  alone accepts some of these. Our own table of test addresses covers this, so that a change in
  Python's `ipaddress` module cannot weaken it unnoticed.
- **Ports.** Only port 443 is allowed by default. The list of allowed ports is a setting. The port is
  checked at registration, so the customer gets an error at once, and again on every attempt,
  because the list may have become shorter since. Without this rule, a customer could register many
  ports of someone else's host and read from the error types and durations which ones are open.
- **Where the address is fixed.** In the connection layer below httpx, not by rewriting the URL to
  an IP address. With rewritten URLs a connection pool groups connections by IP address, so a
  connection verified for one hostname could be reused for another. httpcore has a public interface for
  this, a network backend, and a test fails if it is no longer used.
- **No connection reuse in v1.** Every attempt resolves and checks again.
- **The status decides.** Once response headers arrive, the status code sets the outcome. A body
  that is too long or too slow does not turn a `2xx` into a failure. Reading on for a moment only lets
  the receiver finish normally. The limit of 1 second keeps a slow body from occupying a send slot.
- **Blocked addresses and ports** count as failed attempts (`blocked_address`, `blocked_port`) and
  are retried like others, because a wrong DNS record or setting may be fixed. No connection is
  opened.
- **Test receivers.** An allowlist, empty by default, names local receivers by exact host and port.
  Another port on the same host does not match. Only these receivers may use plain HTTP, private
  addresses and ports outside the allowed list. The same allowlist applies at registration and at
  delivery. A test CA can be configured for them; it is trusted for no other host, and certificate
  checks are never switched off.
- **Alternatives.** A separate egress proxy or firewall rules: a good second layer in production,
  but infrastructure rather than code, and not provided here. Checking and then letting httpx
  resolve again: open to DNS rebinding.
- **Trade-off.** Receivers on other ports need an operator to extend the list. There is custom
  networking code to maintain, and a new TLS handshake per attempt. System
  DNS lookups run in threads and cannot be cancelled, so they get their own limited thread pool.

### 7.9 Retries, final failure and replay

- **Rule.** `2xx` is success. Everything else except `secret_error` is retried until the maximum number
  of attempts, then marked `failed`.
- **Backoff.** After attempt *n* of the current budget: `min(max, base × factor^(n-1))`, plus random
  jitter on top. With the defaults below that is 10 attempts over about 55 hours before jitter. Crashed
  attempts use the same backoff.
- **`410 Gone`** fails the delivery at once.
- **`Retry-After`** on `429` and `503` can only lengthen the wait:
  `max(own backoff, min(Retry-After, limit))`. The limit must be at least the longest possible
  backoff with jitter, checked at startup. The header comes from a stranger, so everything unusual is
  ignored and our own backoff applies: values in the past, negative or longer than 64 bytes, dates that do
  not exist, and repeated headers. RFC 9110 asks recipients to accept two obsolete date formats as well.
  They are ignored too. Nothing current should send them, and ignoring them only means a normal backoff.
- **Replay** reuses the delivery row with a fresh budget. Old attempts stay, and numbering
  continues. One delivery can be replayed, or all failed deliveries of an endpoint in batches
  (section 5).
- **Disabled endpoints.** Each disable raises the generation of the endpoint by one. A delivery carries the
  generation that was current when it was created or last replayed, and workers claim it only if the
  endpoint is active and both numbers are equal. So a disable changes one row, and that commit stops the
  whole backlog. The sweeper then marks the waiting deliveries as `failed` with `endpoint_disabled`, 500 per
  transaction.
  - The disable and the claim lock the same endpoint row, so whatever is claimed was claimed before the
    disable returned. "Already started" means claimed. The request normally leaves within milliseconds. A
    worker that was frozen may still send it while enough of its lease is left, with the defaults up to 20
    seconds after the claim.
  - An event accepted at the same moment gets a delivery of the old generation, and is stopped too.
  - Enabling does not change the generation. If it comes before all batches are done, new events are
    delivered at once and the old ones are still stopped. They can be replayed. So enabling an endpoint
    never releases a surprise burst of old events.
  - One transaction for everything was the first plan. In a test with 100,000 waiting deliveries on a
    2-core Codespace it took 3 to 5 seconds on an idle database, and ran into the 5 second limit every time
    while events were being accepted. Such an endpoint could never have been disabled.
- **Reason.** Most failures are temporary, and even a `404` or `401` is often a deployment mistake
  that someone fixes within hours.
- **Alternatives.** Treating all `4xx` as final: loses events to short misconfigurations. A new
  delivery row per replay: splits the history. Refusing to enable an endpoint until everything is stopped:
  clients have to poll, and an event that commits late is still missed. Comparing times instead of
  generations: depends on the clocks of several hosts. Jitter over the whole delay: spreads load better,
  but allows very early retries. Bulk replay as a background job: no limit per call, but one more
  kind of work to track and recover.
- **Trade-off.** Permanently broken endpoints keep receiving attempts until someone disables them.
  After a disable, `pending` can be out of date for some seconds. The sweeper looks at every endpoint that
  was ever disabled, so its search grows with their number, which has no limit.
  After a large bulk replay, new events for that endpoint wait behind the replayed ones.

### 7.10 In-flight limits in Postgres

An endpoint may have at most 5 deliveries in flight, and a customer at most 20, over all workers together.

- **How.** The claim transaction already holds the customer and endpoint locks. It counts their
  in-flight deliveries and takes no more than the free places. Only claims raise these counts,
  and claims for one customer run one at a time, so several workers cannot overshoot.
- **Two statements.** Each count runs as a separate statement after the locks are held. At
  `READ COMMITTED`, one combined statement could count from a snapshot taken before the lock.
- **What counts.** Every delivery with status `in_flight`, whatever its generation, worker or encryption key.
  An attempt of a crashed worker counts until its lease is reclaimed, up to one sweep interval after the lease
  ends, because a late result would still be accepted.
- **Turns.** The searches skip customers and endpoints that look full, so that they use up no turn and keep
  their place in the order. For the limits, this look is only a hint: the counts under the locks decide. For the
  turns it is required. If another worker fills the last place between the search and the lock, the turn
  passes on, which costs nothing: that customer had its turn a moment ago.
- **Two global settings.** Every customer and endpoint has the same limits. v1 has no API or command to set one
  for a single customer, so columns for it would never be used. They can be added later, with the setting as
  the fallback. All workers must have the same values. If they differ, the highest one counts.
- **With Kafka.** The dispatcher enforces the limits, and `queued` counts as in flight. If workers
  enforced them, messages for a full endpoint would block a partition. It also limits how many live
  messages can wait in Kafka.
- **Reason.** One slow endpoint can hold only its own share of the send slots.
- **Alternatives.** Stored counters: cheaper to read, but they drift after crashes. Limits in worker
  memory: wrong with more than one worker. Redis: a second source of truth. Advisory locks: they
  would work, but are easy to forget because no table shows them. Counting only unexpired leases: depends on
  clocks, and the old request may still be open.
- **Trade-off.** Two index counts per claim, and a slower search. After a crash, places stay taken until the
  leases are reclaimed. The endpoint limit is also a speed limit: with 5 requests at a time, a receiver that
  needs 100 ms gets at most 50 per second.

**How much protection this is.** The limits protect healthy customers from a few slow ones, not from any number.

| Slow customers | Needed to fill one worker with 50 send slots |
|---|---|
| With 4 or more slow endpoints each (20 in flight) | 3 |
| With one slow endpoint each (5 in flight) | 10 |

With several workers, multiply the slots: customers at their full limit fill 2, 3 or 4 workers once there are 5,
8 or 10 of them. When all slots are taken, healthy deliveries wait for a free one. A request that never answers
holds its slot for 15 seconds. Customers still take turns for the slots that come free.

Inside one customer, 4 slow endpoints use up the whole customer limit. Its healthy endpoints then wait as well.
Other customers do not.

A worker warns at startup if one customer can fill all its slots. It refuses to start if the endpoint limit is
higher than the customer limit.

**The next two tables were written by hand in step 5, and their raw results were not saved.** The load test of section 11
does save them, and its scenario C answers the same question.

**Measured on 2027-01-02, comparative only.** The numbers compare three cases on one shared machine. They say
nothing about capacity, and they are not the baseline of section 11.

**Cases 1 and 2 mostly show the poll interval, not the work of delivering:** an idle worker notices a new event only
after up to 0.75 seconds. What the limits achieve is the difference between cases 2 and 3.

*One slow endpoint.* Four customers with one healthy endpoint each send 8 events per second for 20 seconds. The
first customer has a second endpoint, the tested one. In case 1 it answers like the healthy ones, in cases 2 and 3 it
never answers. Every case gets the same events.

| Case | Healthy endpoints of | Not finished 10 s after the last event | p50 | p95 | Slots held by the tested endpoint |
|---|---|---|---|---|---|
| 1. No slow endpoint, limits 5 / 20 | the same customer | 0 of 160 | 327 ms (303 to 340) | 771 ms (730 to 830) | 5 |
| | other customers | 0 of 480 | 235 ms (218 to 251) | 652 ms (647 to 705) | |
| 2. Slow endpoint, limits 5 / 20 | the same customer | 0 of 160 | 297 ms (251 to 307) | 700 ms (691 to 750) | 5 |
| | other customers | 0 of 480 | 282 ms (242 to 292) | 682 ms (667 to 724) | |
| 3. Slow endpoint, no limits | the same customer | **57 of 160** (55 to 67) | 9,640 ms (9,492 to 10,558) | 27,202 ms (26,607 to 28,652) | 50 |
| | other customers | **12 of 480** (0 to 24) | 4,157 ms (3,511 to 4,896) | 8,937 ms (8,044 to 11,469) | |

*One customer with 20 slow endpoints.* It sends one event per second, so 20 deliveries per second. Another customer
with one healthy endpoint sends 8 events per second.

| Case | Not finished 10 s after the last event | p50 | p95 | Slots held by the tested endpoints |
|---|---|---|---|---|
| 1. No slow endpoint, limits 5 / 20 | 0 of 160 | 179 ms (152 to 198) | 602 ms (565 to 641) | 3 (3 to 4) |
| 2. 20 slow endpoints, limits 5 / 20 | 0 of 160 | 277 ms (260 to 305) | 659 ms (638 to 687) | 20 |
| 3. 20 slow endpoints, no limits | **77 of 160** (52 to 96) | 12,711 ms (9,821 to 20,462) | 29,894 ms (16,515 to 41,298) | 50 |

- **Values:** the time from accepted to succeeded for healthy deliveries. Median of 5 runs, lowest to highest in
  brackets where the runs differ.
- **Unfinished deliveries** were all delivered within the next minute. The percentiles include them.
- **Case 2 is a little slower than case 1 at the median.** A probable reason: in case 1 the tested endpoints answer, and
  each result wakes the worker, so it looks for new events more often.
- **Environment:** 2 cores of an AMD EPYC 7763 (GitHub Codespace), 7.8 GiB memory, Postgres 18.7, Python 3.12.16,
  commit 714bd70. One worker with the default settings. Healthy receivers answer after 20 ms.
- **To repeat it:** `uv run python tests/measure_isolation.py one-slow-endpoint` and `one-slow-customer`.

*One fast endpoint.* A backlog of 2,000 deliveries and a receiver that answers after 5 ms, limit 5, one worker. This is
scenario G of section 11, which generates the table. Empty cells are not measured yet.

<!-- loadtest:fast-endpoint -->
| Receiver | Deliveries/s | Seconds for 2,000 |
|---|---|---|
| HTTP |  |  |
| HTTPS |  |  |
<!-- /loadtest:fast-endpoint -->

In step 5, waking the claim loop (section 7.6) raised the rate of a backlog of 200 from 9.9 to 120 per second. No script and no
raw results of that measurement exist. It probably used HTTP.

### 7.11 Database driver and encryption packages

`asyncpg` is the PostgreSQL driver under SQLAlchemy, and `cryptography` provides AES-256-GCM. Both
are approved for step 1.

- **Reason.** Both are widely used and maintained. SQLAlchemy supports asyncpg directly, and
  `cryptography` offers authenticated encryption, so we write no cryptography ourselves.
- **Alternatives.** psycopg 3 also supports async and would work. PyNaCl is a good library with
  different algorithms. Fernet, also in `cryptography`, is simpler but cannot bind the endpoint id
  into the encryption.
- **Trade-off.** asyncpg uses prepared statements, which need care if a connection pooler such as
  PgBouncer is added later. `cryptography` contains compiled code and needs regular security
  updates.

### 7.12 Metrics

All names start with `webhook_relay_`. The registry also has the usual `process_*` metrics for CPU, memory and open
files. Every possible combination of labels starts at 0, so that a first failure is visible in a rate. Only the HTTP
request counter starts empty, because most of its combinations never happen.

| Name | Type | Labels | Shown by | Question |
|---|---|---|---|---|
| `http_requests_total` | Counter | `method`, `route`, `status` | API | How many requests, and how many fail? |
| `http_request_duration_seconds` | Histogram | `route` | API | How fast does the API answer? |
| `events_accepted_total` | Counter | `result`: new, repeated | API | How many events come in, and how often is one repeated? |
| `deliveries_created_total` | Counter | | API | How much work do these events create? |
| `attempts_total` | Counter | `result`: succeeded, or an error type | Worker | Why do attempts fail? |
| `delivery_outcomes_total` | Counter | `outcome`: succeeded, retry, failed; `reason`: none, or a failure reason | Worker | Do deliveries arrive, and why do they finally fail? |
| `due_to_claimed_seconds` | Histogram | | Worker | How long does due work wait for the next poll or a free place? |
| `claimed_to_recorded_seconds` | Histogram | `outcome`: succeeded, failed | Worker | How long does the delivery itself take? |
| `accepted_to_succeeded_seconds` | Histogram | | Worker | How old is an event when it arrives? |
| `claim_duration_seconds` | Histogram | `result`: claimed, raced, nothing, error | Worker | Is claiming slow? How many claims are empty, and why? |
| `send_slots`, `send_slots_busy` | Gauge | | Worker | How many requests can be open, and how many are? |
| `leases_reclaimed_total` | Counter | `outcome`: retry, failed | Worker | Do workers crash or freeze? |
| `results_dropped_total` | Counter | `kind`: result, release | Worker | Do late results arrive after a takeover? |
| `deliveries_released_total` | Counter | | Worker | How much claimed work was given back unsent? |
| `queue_deliveries` | Gauge | `state`: due, scheduled, in_flight | Exporter | How deep is the queue, and how much is in flight? |
| `oldest_due_age_seconds` | Gauge | | Exporter | Is the service falling behind? |
| `queue_last_refresh_timestamp_seconds` | Gauge | | Exporter | How old are the queue values? |
| `queue_refresh_failures_total` | Counter | | Exporter | Can the exporter read Postgres? |

- **Labels** hold only values from short fixed lists. `route` is the template, such as `/v1/events/{event_id}`, and
  unknown methods become `other`. Never an id, a URL, a host or a worker id. Prometheus adds `job` and `instance`, which
  is the address of our own container.
- **Empty claims** are `nothing` and `raced`. `nothing` means that there was no customer to lock: nothing is due, everything
  due is at its limit, or another worker holds the customer. `raced` means that a customer was locked, but another worker
  had taken its deliveries or its last place. So neither alone tells whether workers wait for each other.
- **Claimed** is the time read just before the claim transaction, also stored as `attempts.started_at`. So the claim
  itself counts in claimed to recorded. **Due** is the time read before the accept transaction, so the wait includes that
  commit.
- **Replayed deliveries** are not in `accepted_to_succeeded_seconds`. They would show how long nobody replayed them.
- **Counted after the commit**, never before. If the answer to a commit is lost, the worker writes again, nothing matches,
  and a stored result counts as dropped.

**Histogram buckets.** Upper limits in seconds. Prometheus estimates percentiles from them, so a dashboard value is only as
exact as its bucket is narrow. Published percentiles (section 11) never come from buckets, but from the rows in Postgres.

| Name | Buckets | Why |
|---|---|---|
| `http_request_duration_seconds` | 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30 | A normal answer takes milliseconds. 10 s is the body timeout, and a request with a full body timeout and two database timeouts takes 20 s. |
| `due_to_claimed_seconds` | 0.01, 0.05, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 15, 60, 300, 900, 3,600, 21,600, 86,400 | 0.25, 0.5 and 0.75 are the shortest, average and longest poll wait. 1 to 15 minutes show a backlog, hours a service that was down. |
| `claimed_to_recorded_seconds` | 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 15, 20, 30, 45 | 5 s is the connect timeout, 15 s the request timeout. 45 s is the lease, and no result counts long after it. |
| `accepted_to_succeeded_seconds` | 0.05, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 15, 60, 300, 900, 3,600, 21,600, 86,400, 259,200, 864,000 | The same start as the wait. All 10 attempts with the longest jitter take about 66 hours, so 3 days hold them. 10 days hold receivers that ask for 24 hours after every attempt. |
| `claim_duration_seconds` | 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10 | A claim takes a few milliseconds. 5 s is the database timeout, and a claim that hits it ends a little later. |

**Values from Postgres** come from one separate process, the queue exporter. Workers and the API read nothing from
Postgres for metrics, so no value is counted once per worker. The dashboard uses `max` and never `sum` for these values, so a
second exporter changes nothing.

- **A scrape never waits for Postgres.** The exporter reads the queue every 5 seconds and answers from memory. After a failed
  refresh the queue values disappear, because an old number would look like a healthy queue. Failures are counted.
- **Counting stops at 10,000.** Each search looks into the index once per active endpoint, as the claim does, so the cost
  grows with the number of active endpoints and not with the backlog. In a check with 800,000 due deliveries and
  500 endpoints, an exact count took 244 to 433 ms and a capped one 2 to 7 ms. Above the cap, the age of the oldest due
  delivery shows whether the backlog grows.
- **Due** is what could be sent now: active endpoint and current generation. It includes endpoints at their limit, and
  endpoints that need another encryption key.

**Access.** Each process shows its metrics on a second port, 9100 in Compose, and never through the public API. Compose
publishes that port nowhere. Without `WEBHOOK_RELAY_METRICS_PORT` nothing listens. If the port is taken, the process does not
start. Prometheus, Grafana and the exporter start only with the Compose profile `metrics`, and are reachable only from this
machine. Grafana lets everybody look and nobody log in, so there is no password to keep.

- **Alternatives.** The state of the queue from every worker: each scrape pays several times, and sums are wrong. The estimate
  in `pg_class`: free, but as old as the last autovacuum. A counter table: one more write per delivery. A route of the
  public API behind a key: one mistake away from being public.
- **Trade-off.** One more process, and values that are up to 5 seconds old, or about 10 until an outage shows. Above 10,000
  the exact depth is not known.

### Proposed defaults

These are starting values chosen by reasoning, not measurements. All are configurable unless noted.

| Setting | Default | Why |
|---|---|---|
| Maximum payload | 256 KiB | The spec recommends staying under about 20 KB; this leaves room |
| Body timeout | 10 s | Plenty for 256 KiB, and an end for clients that stall |
| JSON nesting (not configurable) | 1,000 levels | Far more than real events need, and safely below the limit of Python's parser |
| Active endpoints per customer | 20 | Limits fan-out in the accept transaction |
| Database timeout, per API transaction | 5 s | Long compared with any query here; a request has at most two transactions |
| Total request timeout | 15 s | Lower end of the spec's 15 to 30 s |
| Connection timeout, per address | 5 s | Leaves time to try another address |
| Reading the body after the status (not configurable) | 1 s | The outcome is already known |
| Time limit for storing a result | 10 s | Survives a short outage of Postgres and ends before the lease |
| Lease | 45 s | Request timeout plus a wide margin for the result |
| Shutdown grace period | 30 s | Longer than timeout plus margin |
| Maximum attempts | 10 | With the backoff below, spans more than two days, as the spec recommends |
| Backoff | base 10 s, factor 4, maximum 20 h | Quick first retries, then patient |
| Jitter | 0 to 20% added | Never earlier than the plain backoff |
| `Retry-After` length (not configurable) | 64 bytes | Longer than any real value |
| `Retry-After` limit | 24 h | Equals the longest backoff with full jitter |
| Claim batch | 10 | Keeps the transaction short |
| Poll interval | 0.5 s, plus or minus half | Only when nothing can be claimed |
| Sweep interval | 5 s | Short compared with the lease |
| Send slots per worker | 50 | More than twice the customer limit |
| In-flight limit per endpoint / customer | 5 / 20 | Two full customers cannot fill one worker. Three can; see section 7.10. |
| Metrics port | none; 9100 in Compose | Nobody gets a listener without asking for it |
| Refreshing the queue values | 5 s | As often as Prometheus asks |
| Counting the queue (not configurable) | up to 10,000 | Keeps the cost independent of the backlog; see section 7.12 |
| Dispatch deadline (step 7) | 60 s | Long compared with the expected wait in Kafka |
| Response bytes read | 64 KiB | The body is not used |
| Bulk replay, per batch / per call | 500 / 10,000 | Short transactions, and calls that end in reasonable time |
| Starting batches of a bulk replay (not configurable) | 10 s | Ends the call in time when Postgres is slow |
| Stopping after a disable, per batch (not configurable) | 500 | Larger batches save little time and hold locks longer |
| Page size (not configurable) | 50, at most 100 | |
| Allowed endpoint ports | 443 | Prevents port scanning; see section 7.8 |

## 8. Failure table

Dispatcher and Kafka rows apply from step 7. "Duplicate possible" means the receiver may see the
same `webhook-id` twice.

| Component | Fails when | What happens | Recovery | Duplicate possible |
|---|---|---|---|---|
| API | Before the commit | Transaction rolls back, client gets no `202` | Client retries with the same key | No |
| API | After the commit, before the response | Event is stored and will be delivered | Client retries with the same key and gets the original event | No |
| API | During a bulk replay | Finished batches stay replayed, the open batch rolls back | Client calls again; only deliveries still `failed` are moved | No |
| Worker | Before the claim commits | Transaction rolls back, delivery stays `pending` | Any worker claims it | No |
| Worker | After the claim, before sending | Delivery stays `in_flight` | Lease expires, attempt `crashed`, retried with backoff or `failed` if it was the last | No |
| Worker | While sending, or before the result or the retry commits | Outcome unknown | Same as above | Yes |
| Worker | After the result commits | Nothing is left to do | None needed | No |
| Worker | Frozen longer than its lease | Another worker takes over; the late result fails the fence check | None needed | Yes |
| Worker | Its send slots are all taken by slow receivers, which needs at least three customers at their limit | Healthy deliveries wait for a slot, and customers take turns | Slots come free when requests answer or time out | No |
| Worker | Frees a place within a limit, but cannot use it itself | Nothing is claimed for a moment | Another worker finds the place at its next poll | No |
| Worker | `SIGTERM` | Releases unsent work, finishes started requests | None needed. If Postgres is also down, the lease expires. | Only if a result could not be written |
| Worker | One of its loops ends unexpectedly | Same as `SIGTERM`, then exits with an error | Docker Compose starts it again | Only if a result could not be written |
| Worker | Has another encryption key than the endpoint | Delivery stays `pending`, no attempt is used, a warning is logged | A worker with the right key claims it | No |
| Worker | Cannot decrypt a damaged secret | Not sent, delivery `failed` with `secret_error` | An operator fixes the cause and replays | No |
| API | During a disable or enable | The change is stored or not, never half | Client sends it again, which is safe | Not applicable |
| Sweeper | At any point, also while stopping deliveries | Its batch rolls back | The next run, in any worker, repeats it | No |
| Dispatcher | Before the `queued` commit | Delivery stays `pending` | Next dispatcher run | No |
| Dispatcher | After the commit, before publishing | Delivery is `queued` without a message | Dispatch deadline passes, back to `pending`, new fence | No |
| Dispatcher | After publishing | Nothing to do, the message is on its way | None needed | No |
| Postgres | Down while accepting | `503`, nothing accepted | Client retries with the same key | No |
| Postgres | Connection lost during the accept commit | Client gets `503`; the event may or may not be stored | Client retries with the same key, which settles it | No |
| Postgres | Down while serving any other `/v1` request | `503`, also when it fails during the API key check | Client retries | Not applicable |
| Postgres | Connection lost during the commit of `POST /v1/endpoints` | Client gets `503`; the endpoint may exist, but nobody has seen its secret | Client lists its endpoints before retrying, and registers a new one if needed | Not applicable |
| Postgres | Down while claiming or dispatching | Nothing is claimed; processes back off and reconnect | Continues when Postgres is back | No |
| Postgres | Down when a result is written | Worker retries the write for a limited time | If it gives up, the lease expires and the delivery is sent again | Yes |
| Postgres | Restart | Committed data survives | Automatic | See the rows above |
| Postgres | Disk lost | **Accepted events are lost** | Outside the guarantee (section 2) | Not applicable |
| Kafka | Down while publishing | Dispatcher returns the delivery to `pending` and pauses. The API keeps accepting. | Continues when Kafka is back, or the operator switches transport | No |
| Kafka | Down or slow while consuming | Deliveries stay `queued` until the dispatch deadline | Dispatched again with a new fence | No |
| Kafka | Loses its data | Same as messages never published | Dispatch deadline | No |
| Kafka | Delivers an old or repeated message | Fence does not match, message is skipped | None needed | No |
| Queue exporter | Down, or cannot read Postgres | The queue values disappear from the dashboard. Deliveries are not affected. | Docker Compose starts it again; it tries again every 5 seconds | No |
| Prometheus or Grafana | Down | No dashboard, and a gap in the history. Nothing else. | Start them again | No |
| API or worker | Its metrics port is taken | It does not start and says why | Free the port or choose another | No |
| Receiver | DNS error, refused connection, TLS error or timeout | Attempt `failed` | Retried with backoff | Yes, after a timeout |
| Receiver | Resolves to a non-public address | Not contacted, `blocked_address` | Retried with backoff, then `failed` | No |
| Receiver | Its port is no longer allowed | Not contacted, `blocked_port` | Retried with backoff, then `failed` | No |
| Receiver | `3xx`, `4xx` (except `410`) or `5xx` | Attempt `failed` | Retried; `Retry-After` honoured on `429` and `503` | Depends on the receiver |
| Receiver | `410` | Delivery `failed` with `gone` | Manual replay | No |
| Receiver | Processes it, but the response is lost | Looks like a connection error or timeout | Retried | Yes |
| Receiver | `2xx` with an endless or slow body | Success; reading stops at the limit or deadline | None needed | No |
| Receiver | Answers `2xx`, then loses the event itself | Success for us | Outside our control | Not applicable |

A crashed worker's deliveries count towards the limits until its leases are reclaimed: with the defaults 45
seconds, plus at most one sweep interval of 5. If all places of an endpoint or a customer were held by that
worker, nothing is sent for them until then. A limit is never exceeded.

## 9. Threat model summary

**What is protected:** event payloads, signing secrets, API keys, the network the service runs in,
and fair access for each customer.

**Trust:** operators are trusted. Customers are authenticated but not trusted. Receivers and the
internet are not trusted.

| Threat | Defence | What remains |
|---|---|---|
| Customer uses an endpoint to reach internal systems (SSRF) | Section 7.8, on every attempt | No network-level egress filter is included |
| DNS changes between check and connection | Connects only to the checked address | None known |
| Internal hosts reached through redirects or proxies | Redirects not followed, proxy variables ignored | None known |
| Customer scans ports of other hosts through our service, using error types and durations | Only port 443 by default, checked at registration and on every attempt; endpoint limit | Whether an allowed port is open on a public host can still be seen |
| Customer reads internal data through error details | Only status code, duration and error type are stored | `blocked_address` tells a customer that a name resolves to a non-public address |
| Forged webhooks | HMAC signature | Receivers must verify it |
| Captured webhook sent again | Signed timestamp and ID | Receivers must check the timestamp and dedupe |
| Database leak | API keys hashed, signing secrets encrypted | Payloads are readable |
| Encryption key and database both leak | None in v1 | Signing secrets exposed; endpoints must be registered again |
| Customer reads or changes another customer's data | Every query filtered by customer; composite foreign keys; `404` for others' resources | Depends on tests for every route |
| Customer exhausts the service | Payload limit, endpoint limit, in-flight limits, customers take turns | No request rate limit in v1 |
| Client sends its body very slowly | Body timeout; no database connection is held while reading | Slow request headers are not covered. A real deployment needs a reverse proxy with its own timeouts. |
| Client opens a very large number of connections | None in v1 | A real deployment needs a reverse proxy that limits connections. Not part of this project. |
| Service used to send traffic at a third party | In-flight and endpoint limits, backoff | URL ownership is not verified in v1 (open question) |
| Malicious receiver holds connections or sends huge responses | Total deadline, read limit, no decompression | None known |
| Metrics read by strangers | Own port that Compose does not publish, never a route of the public API. Prometheus and Grafana only on this machine. | Anyone who reaches the network of the containers can read them. They hold no ids, URLs or payloads. |
| Secrets in logs | Never logged; settings use secret types; covered by a test | None known |
| Malicious dependency release | Lock file, 7-day minimum age for hand-pinned versions and all locked Python packages, new dependencies need approval | A bad release that nobody notices within 7 days |

## 10. Build order

One branch and one pull request per step. Every step must also pass `ruff check`,
`ruff format --check`, `mypy` and `pytest` in CI. Queue, locking and concurrency tests use real
Postgres.

### Step 1: skeleton

**Scope**

- Devcontainer with Python 3.12, uv and Docker, so that the setup is reproducible
- Project layout, settings, Docker Compose (Postgres, API, migrations), GitHub Actions
- `/healthz` and `/readyz`
- `customers`, `api_keys` and `endpoints` tables
- CLI to create customers and to create and revoke API keys
- Endpoint registration and reads, with secret generation and encryption. The URL is
  checked for HTTPS, a host, an allowed port, no credentials and no fragment. The allowlist for test
  receivers applies here too. Address checks come with sending.

**Acceptance criteria**

- In a fresh devcontainer, the documented commands start the stack and pass all checks
- A key made by the CLI can register an endpoint; the secret is shown once and never again
- The database holds no plaintext API key or signing secret
- `/readyz` returns `503` when Postgres is down, while `/healthz` stays `200`

**Required tests**

- Authentication: valid, missing, wrong and revoked keys
- One customer cannot see another's endpoints
- Secrets: encryption round trip; wrong key and swapped ciphertext both fail
- URL validation table, including ports: none given, 443, another port, a configured extra port
- Allowlist: exact host and port accepted; same host with another port rejected; empty by default
- Active endpoint limit holds under concurrent registration
- Migrations run up and down on an empty database
- Secrets do not appear in logs

### Step 2: events API

**Scope**

- `events` and `deliveries` tables, `POST /v1/events`, `GET /v1/events/{id}`
- Raw body handling, JSON and size checks, idempotency, fan-out
- A request size limit for `POST /v1/endpoints`. After step 1 it has none: the URL length is checked
  only once the whole body has been read. It uses the same check while reading as events.

**Acceptance criteria**

- `202` is returned only after the event and all its deliveries are committed
- Stored bytes equal the bytes sent
- Every case in the `POST /v1/events` table behaves as documented

**Required tests**

- Many concurrent requests with one key and body create one event, and all get the same id
- Concurrent requests with one key and different bodies: one is accepted, the others get `422`
- The same JSON with different formatting gets `422`
- The same key used by two customers creates two events
- A failure during fan-out leaves neither event nor deliveries
- No active endpoints gives `delivery_count` 0; disabled endpoints get no delivery
- `NaN`, invalid UTF-8, deep nesting, an empty body and an oversized body without
  `Content-Length`
- An oversized body to `POST /v1/endpoints`, with and without `Content-Length`

### Step 3: worker

**Scope**

- `attempts` table, lease, fence and counter columns on `deliveries`, `GET /v1/deliveries/{id}`
- Claiming in the endpoint-first form of section 7.6, without limits, with turns between customers
- Leases, fences, the sweeper and graceful shutdown
- Signing and the SSRF-safe client, with the port check and the test receiver allowlist
- Completed failures are final in this step; crashed attempts are retried after a fixed delay

**Acceptance criteria**

- A webhook reaches a local receiver and passes independent signature verification
- No transaction is open while a request is being sent
- Expired leases are reclaimed, and a late result changes nothing
- `SIGTERM` loses nothing, and releases unsent work without counting an attempt

**Required tests**

- Several workers claiming at once never hold the same delivery
- A customer with a large backlog does not keep another customer waiting
- A new customer, never claimed before, is claimed ahead of a customer with a constant backlog
- A new endpoint, never claimed before, is claimed ahead of another endpoint of the same customer
  with a constant backlog
- Claiming does not block event creation for the same customer
- Fence: a late result after reclaim is dropped; a result after expiry but before reclaim counts
- A delivery that crashes its worker every time ends as `failed`
- Signature against a known answer not produced by our own code
- SSRF: a table of IPv4, IPv6, IPv4-mapped, NAT64, 6to4 and multicast addresses; mixed public and
  private answers; DNS that changes between lookups; redirects; proxy variables; certificate for
  the wrong hostname
- Ports: an endpoint whose port was removed from the list after registration is not contacted and
  gets `blocked_port`; an allowlisted host on another port is not contacted
- The test CA is not trusted for hosts outside the allowlist
- Total deadline against a receiver that sends one byte at a time; oversized response
- Startup fails if the timeout, lease and grace period do not fit together

### Step 4: retries, failed list, replay and crash recovery

**Scope**

- Backoff with jitter, maximum attempts, `410`, `Retry-After`
- Failed list, replay of one delivery, and bulk replay per endpoint
- Disabling and enabling endpoints
- Paging for `GET /v1/endpoints`, or a cap on a customer's total number of endpoints. The active
  endpoint limit does not count disabled ones, so once endpoints can be disabled, their total number
  and the size of this response have no limit.
- Crash recovery proven with real processes

**Acceptance criteria**

- A receiver that fails and then recovers gets the event
- A delivery that uses up its attempts is listed as failed, and a replay delivers it with its old
  attempts still visible
- After an endpoint is disabled and enabled again, one bulk replay call (or a few, for a large
  backlog) makes all its stopped deliveries due again. While they are still being stopped, calls answer
  `has_more: true`.
- Killing a worker at any point loses no accepted event

**Required tests**

- Backoff values and limits with an injected clock and fixed randomness
- `Retry-After`: seconds, date, invalid, past, below our backoff, above the limit
- `410` fails at once; other `4xx` are retried
- `SIGKILL` of a real worker process before, during and after sending
- An attempt in flight during a disable that fails after the endpoint is enabled again, and after a bulk
  replay answered `has_more: false`: the delivery ends in the failed list, and a later replay delivers it
- Disable: waiting deliveries stop with `endpoint_disabled`; a started attempt finishes; an event
  accepted during the disable does not stay `pending`; replay works after enabling, and gets `409`
  before
- `GET /v1/endpoints` stays bounded for a customer with many disabled endpoints
- A delivery that failed with `secret_error` is not retried, and a replay delivers it once the secret is
  repaired
- Two concurrent replays of one delivery: one succeeds, the other gets `409`
- Bulk replay: more deliveries than one batch and than one call; correct count and `has_more`;
  filter by each failure reason; unknown reason gets `400`; other endpoints and other customers are
  not touched
- Two concurrent bulk replays move each delivery once, and their counts add up to the total; calling
  again when nothing has failed since returns 0
- Bulk replay on a disabled endpoint gets `409` and changes nothing; a disable partway stops it with
  the correct count
- A delivery that fails again during a bulk replay is not replayed again by the same call
- Claim, disable, both kinds of replay and sweep running together do not deadlock

### Step 5: in-flight limits

**Scope**

- Limits per endpoint and per customer, their index, and counting inside the claim
- Waking the claim loop when a place comes free

**Acceptance criteria**

- The limits hold at every moment with several workers
- With one slow or dead endpoint beside healthy ones, the healthy ones keep being delivered

**Required tests**

- Concurrent claims never exceed either limit, checked in Postgres and at the receiver
- A slow endpoint with a large backlog beside healthy endpoints of the same customer, and of other
  customers
- A dead endpoint (connection timeouts) beside healthy ones
- Slots return after success, failure, release and reclaim
- A bulk replay much larger than the limits never exceeds them
- A full customer does not use up other customers' turns

### Step 6: metrics and baseline

**Scope**

- Prometheus metrics for the API and workers, one Grafana dashboard, Locust scenarios
- The first load test with the Postgres transport
- The waiting time until an idle worker notices a new event, reported separately (see section 11)

**Acceptance criteria**

- The dashboard shows accepted events, delivery outcomes, delivery delay, queue depth, age of the
  oldest due delivery, in-flight counts, claim duration, empty claims, reclaimed leases and dropped
  late results
- The load test runs from one documented command and records its environment
- Section 11 holds measured baseline results for all scenarios, and says whether claiming per
  customer is a bottleneck
- The results show how much of the delivery time is waiting for the next poll

**Required tests**

- Metrics change as expected for success, retry, failure and reclaim
- Metric labels have few values: no customer, endpoint or event ids
- The scripts that count lost and duplicate events are tested on known data

### Step 7: Kafka transport and v1.0

**Scope**

- Single-node Kafka in Compose, dispatcher, Kafka worker mode, transport setting
- `queued` status, `dispatch_deadline`, their index, and the rebuilt in-flight index
- Disabling an endpoint also stops `queued` deliveries
- A fair Postgres case for the comparison: `LISTEN/NOTIFY`, or a much shorter poll interval (see section 11)
- The same load test for both transports from the same commit, then the v1.0 release

**Acceptance criteria**

- All delivery tests from steps 3 to 5 pass with both transports
- Kafka being stopped, restarted or emptied loses no accepted event
- Switching the transport while deliveries are `queued` loses nothing
- Results for both transports are published, including if Kafka is slower
- The comparison does not mostly measure the poll interval of the Postgres transport

**Required tests**

- An old message after a new dispatch never starts an attempt
- The same message delivered twice starts one attempt
- Crashes at each point in the table in section 7.2
- Dispatcher killed between commit and publish
- Limits count `queued` deliveries
- An expired dispatch does not count as an attempt
- Disabling an endpoint while its deliveries are `queued`

## 11. Load test method

**No results have been measured yet.** The tables stay empty until they have been. They are generated from the saved
results in [docs/results/step-6](results/step-6) and never written by hand.

**Question.** What can this service handle on small hardware, and what does the Kafka transport
change?

**Hardware.** A 2-core GitHub Codespace that runs everything: Locust, API, workers, Postgres, the
test receiver and, for Kafka runs, Kafka. The load generator competes with the service for CPU on a
shared virtual machine. The numbers therefore compare setups on this machine; they do not show what
the service could do in production. Each run records the CPU model, memory, commit, image versions
and settings.

**Commands**

```bash
uv run python -m loadtest run       # the full test. The same command continues it after a stop.
uv run python -m loadtest status    # what is done, what is left
uv run python -m loadtest report    # writes the tables in this file
uv run python -m loadtest trial     # short runs, kept out of the results
```

**Properties of the design that affect the results**

- **New TLS connection per attempt.** Connections are not reused (section 7.8), so every attempt pays
  for a TCP connection and a TLS handshake. The test receiver uses HTTPS with a local test CA, so
  this cost is measured. Its side of the handshake uses the same 2 cores.
- **Claims are serialized per customer.** Only one process at a time can claim for a customer
  (section 7.6). Adding workers may therefore not help a single busy customer.
- **In-flight limits cap throughput.** An endpoint can never have more than its limit in flight,
  however many workers run. The limits used are part of each scenario and are published with the
  results.
- **An idle worker polls.** It notices a new event only at its next poll, after up to 0.75 seconds with the
  defaults. In a steady load below capacity, this wait is most of the delivery time (section 7.10 shows
  it). Kafka tells its consumers at once, but the dispatcher in front of it has to find due deliveries in
  Postgres as well. So a plain comparison would mostly measure how often each side looks, and not the
  transports. Two rules follow. Step 6 reports the time from due to claimed separately from the time from
  claimed to delivered. Step 7 compares Kafka with a fair Postgres case, such as `LISTEN/NOTIFY` or a much
  shorter poll interval, states the interval of the dispatcher, and publishes what each case costs when idle.

**Scenarios.** One API process, two workers, default settings except the limits below, payloads of 1 KiB. Healthy receivers
answer after 20 ms unless stated otherwise.

| # | Scenario | In-flight limits (endpoint / customer) | What it shows |
|---|---|---|---|
| A | Steady event rate for 60 s, 4 customers with 2 healthy endpoints each, at three levels | 5 / 20 (defaults) | Normal latency |
| B | Prepared backlog of 8,000 for 4 customers with 5 endpoints each, no new events, workers started | 5 / 20 (defaults) | Delivery throughput with default limits |
| C | As A at the middle level. Customer 1 also has a slow endpoint (answers after 5 s), customer 2 a dead one (connecting times out) | 5 / 20 (defaults) | Isolation of healthy endpoints |
| D | As A at the middle level for 90 s, receivers answer after 500 ms, one of the two workers is killed after 15 s | 5 / 20 (defaults) | Recovery time, losses and duplicates |
| E | Backlog of 8,000, one busy customer with 20 endpoints | 5 / 100 | Throughput when all claims are serialized |
| F | The same backlog, 20 customers with 1 endpoint each | 5 / 100 | Throughput when claims can run side by side |
| G | Backlog of 2,000 for one endpoint that answers after 5 ms, one worker, over HTTP and over HTTPS | 5 / 20 (defaults) | The speed of a single endpoint; see section 7.10 |
| M | B with the image of main before step 6 (commit 0d30c87), with this one, and with Prometheus and Grafana as well. Also the highest accept rate, without workers | 5 / 20 (defaults) | What the metrics cost |
| K | Locust against a stub, and a TLS client against the receiver | | Whether the tools are the limit |
| Ramp | Rising event rates, 30 s each, until the queue keeps growing | 5 / 20 (defaults) | The capacity, from which the levels of A follow |

E and F differ only in how the endpoints are divided between customers. Both have 20 endpoints and
allow 100 deliveries in flight in total. The customer limit is raised because the default of 20
would hold back E but not F, and would hide the effect of claiming. Both run with at least two
claiming processes (workers, or dispatchers with Kafka), because one process never waits for itself.

**When claiming per customer counts as a bottleneck.** Fixed before the first result: F is at least 10% faster than E in the
median, the ranges do not overlap, and E has more empty claims. If both end at the limit of the CPU, this rule answers no
without proving much. So E also reports its **lock share**: the time of all claims that held the customer, divided by the
length of the run. **It is an upper limit, and can be far too high.** A worker measures a claim from outside. That includes
waiting for a connection, for Postgres to answer, and for its own turn on a busy CPU, and during none of these the lock
has to be held. Two workers can also measure at the same time, so it can exceed 100%. Only a small share is informative: it
shows that claiming is far from being the limit.

**D is compared only with itself.** Its receivers are slower than those of A, so that requests are open at the kill. The time
before the kill is the deliveries accepted until 5 s before it. Each run reports how many deliveries the killed worker held.
If it held none, the run has no recovery time, which is not the same as 0 s. The receiver counts a request once it has
processed it, even if the sender is gone by then: a real receiver does not undo its work either.
The places of the killed worker stay taken until its leases are reclaimed (section 8), so a queue builds up meanwhile, and the
recovered deliveries wait in it like all others. The recovery time includes that.

**Metrics**

- API: accepted events per second, p50, p95 and p99 response time, errors (from Locust, counted from the planned time)
- Delivery: deliveries per second; the wait from due to claimed, the time from claimed to recorded, and the time from accepted
  to success, as p50, p95 and p99. These come from our own timestamps in Postgres, because Locust sees only the API.
  They never come from the histogram buckets of section 7.12.
- Claiming: duration of the claim transaction, empty claims, and unused send slots
- Correctness: accepted events that never arrived (must be 0) and duplicates seen by the receiver
- Resources: CPU and memory per container, database connections, queue depth

**Deliveries per second** of B, E and F come from the middle 80% of the deliveries, without the start of the workers and the
tail. G counts everything from the first claim to the last result.

**Rules**

1. The same scenarios, settings and data for both transports. Step 6 measures the Postgres
   baseline. Step 7 measures **both** transports again from one commit, so that other code changes
   do not affect the comparison.
2. Five runs per scenario and transport, alternating transports. Report the median and the range.
3. Empty database, new containers, and a warm-up of 15 s before each steady run. For a prepared backlog, the first and the last
   tenth are left out instead.
4. Send at a fixed rate instead of waiting for responses, so that a slow API does not quietly lower
   the load. Record the rate actually reached and Locust's own CPU use.
5. Kafka runs only during Kafka runs. Its memory and CPU use is part of its cost.
6. Every result is published with its in-flight limits and the number of worker, dispatcher and API
   processes.
7. Failed or surprising runs are reported, not removed.
8. **Nothing is tuned between runs.** The command refuses to start with uncommitted code, and to continue with other code or on
   another CPU model. It never deletes a finished run.
9. **Unfinished deliveries stay in the percentiles** as later than all others. Two numbers show them: **late** deliveries were
   not done 10 s after the last event, and **never finished** ones not even when the run ended.
10. Each result holds the git hashes of the code that ran. With a squash merge the commit of a run is not on main, but these can
    be compared: `git rev-parse main:src`, and the same for `migrations` and `loadtest`.

**Load levels.** The levels of A are about 25%, 50% and 75% of the highest rate that the service kept up with in a trial of the
ramp, in whole steps. They were fixed before the first result.

### Baseline, step 6 (Postgres transport)

Every cell shows the median of five runs, with the lowest and highest in brackets. An empty cell is not measured yet, and a dash
means that the value makes no sense there.

<!-- loadtest:environment -->
Not measured yet.
<!-- /loadtest:environment -->

**Throughput and correctness**

<!-- loadtest:baseline -->
| Scenario | Limits | Accepted/s | API p50 | API p95 | API p99 | Deliveries/s | Lost | Duplicates |
|---|---|---|---|---|---|---|---|---|
| A, low (10 events/s) | 5 / 20 |  |  |  |  |  |  |  |
| A, middle (20 events/s) | 5 / 20 |  |  |  |  |  |  |  |
| A, high (30 events/s) | 5 / 20 |  |  |  |  |  |  |  |
| B | 5 / 20 | - | - | - | - |  |  |  |
| C (20 events/s) | 5 / 20 |  |  |  |  |  |  |  |
| D (20 events/s) | 5 / 20 |  |  |  |  |  |  |  |
| E | 5 / 100 | - | - | - | - |  |  |  |
| F | 5 / 100 | - | - | - | - |  |  |  |
<!-- /loadtest:baseline -->

**Where the time goes.** Due to claimed is the wait for the next poll or for a free place. The poll interval is 0.25 to 0.75 s.
The claim transaction counts in claimed to recorded. The waiting share is the part of all delivery time together that was spent
waiting.

<!-- loadtest:delay -->
| Scenario | Healthy deliveries | Due to claimed p50 | p95 | Claimed to recorded p50 | p95 | Accepted to succeeded p50 | p95 | p99 | Waiting share | Late, whole run | Never finished |
|---|---|---|---|---|---|---|---|---|---|---|---|
| A, low (10 events/s) | all |  |  |  |  |  |  |  |  |  |  |
| A, middle (20 events/s) | all |  |  |  |  |  |  |  |  |  |  |
| A, high (30 events/s) | all |  |  |  |  |  |  |  |  |  |  |
| C (20 events/s) | same customers |  |  |  |  |  |  |  |  |  |  |
| C (20 events/s) | other customers |  |  |  |  |  |  |  |  |  |  |
| D (20 events/s) | before the kill |  |  |  |  |  |  |  |  |  |  |
| D (20 events/s) | after the kill |  |  |  |  |  |  |  |  |  |  |
<!-- /loadtest:delay -->

**Recovery after a killed worker (D)**

<!-- loadtest:recovery -->
| Run | Held by the killed worker | From the kill until the last of them arrived | Lost | Duplicates |
|---|---|---|---|---|
| 1 |  |  |  |  |
| 2 |  |  |  |  |
| 3 |  |  |  |  |
| 4 |  |  |  |  |
| 5 |  |  |  |  |
<!-- /loadtest:recovery -->

**Claiming for one customer (E) and for many (F)**

<!-- loadtest:claiming -->
| Scenario | Deliveries/s | Raced claims | Claims that found nothing | Mean claim | Lock share, at most | Machine busy |
|---|---|---|---|---|---|---|
| E |  |  |  |  |  |  |
| F |  |  |  |  | - |  |

**Is claiming per customer a bottleneck?** Not measured yet.
<!-- /loadtest:claiming -->

**What the metrics cost (M)**

<!-- loadtest:metrics-cost -->
| Measured | Main, without metrics | With metrics and exporter | Change | Also Prometheus and Grafana | Change |
|---|---|---|---|---|---|
| Deliveries/s, as in B |  |  |  |  |  |
| Accepted events/s, as many as possible |  |  |  | - | - |

| One update of all metrics of a delivery | One scrape of a worker |
|---|---|
|  |  |
<!-- /loadtest:metrics-cost -->

**Ramp**, a single run

<!-- loadtest:ramp -->
| Events/s | Accepted/s | API p95 | Most due at once | Oldest due at the end | Machine busy | Falls behind |
|---|---|---|---|---|---|---|
|  |  |  |  |  |  |  |
<!-- /loadtest:ramp -->

**Are the tools the limit? (K)** Each alone should reach at least three times what it has to do in the scenarios. That does not
show that they leave the service alone: everything shares two cores.

<!-- loadtest:controls -->
| Alone | Requests/s | Longest delay of a request | Not sent | CPU cores used | CPU cores of its counterpart |
|---|---|---|---|---|---|
| Receiver, as fast as the client can |  | - | - |  |  |
<!-- /loadtest:controls -->

**The machine during the runs.** CPU in cores, of 2. "Everything else" belongs to no container: the network of the kernel, Docker
and the Codespace itself. "Stolen" is time that other virtual machines took.

<!-- loadtest:machine -->
| Scenario | Postgres | Workers | API | Receiver | Locust | Everything else | Machine busy | Stolen | Unused send slots | Connections | Workers MiB | Postgres MiB |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| A, low (10 events/s) |  |  |  |  |  |  |  |  |  |  |  |  |
| A, middle (20 events/s) |  |  |  |  |  |  |  |  |  |  |  |  |
| A, high (30 events/s) |  |  |  |  |  |  |  |  |  |  |  |  |
| B |  |  |  |  | - |  |  |  |  |  |  |  |
| C (20 events/s) |  |  |  |  |  |  |  |  |  |  |  |  |
| D (20 events/s) |  |  |  |  |  |  |  |  |  |  |  |  |
| E |  |  |  |  | - |  |  |  |  |  |  |  |
| F |  |  |  |  | - |  |  |  |  |  |  |  |
<!-- /loadtest:machine -->

**Remarks on single runs.** "Machine busy" means above 90%, and "tools use much CPU" that Locust and the receiver together used more
than a quarter of the machine.

<!-- loadtest:remarks -->
Nothing measured yet.
<!-- /loadtest:remarks -->

### Comparison, step 7 (both transports, same commit)

| Scenario | Transport | Accepted/s | API p95 | Deliveries/s | Accepted to success p95 | Lost | Duplicates |
|---|---|---|---|---|---|---|---|
| A | Postgres | | | | | | |
| A | Kafka | | | | | | |
| B | Postgres | | | | | | |
| B | Kafka | | | | | | |
| C | Postgres | | | | | | |
| C | Kafka | | | | | | |
| D | Postgres | | | | | | |
| D | Kafka | | | | | | |
| E | Postgres | | | | | | |
| E | Kafka | | | | | | |
| F | Postgres | | | | | | |
| F | Kafka | | | | | | |

## 12. Open questions

| # | Question | Current leaning | Decide by |
|---|---|---|---|
| 1 | How long are payloads and attempts kept, and do idempotency keys expire with them? Replaying a delivery again and again makes its attempt list grow without a limit. | Keep everything in v1, document the growth | Before v1.0 |
| 2 | Should `410` also disable the endpoint? Standard Webhooks recommends it. | Decided in step 4: no. v1 fails only that delivery; one wrong response should not stop an endpoint. | Decided |
| 3 | Should endpoints that fail for days be disabled automatically? | Not in v1 | After v1.0 |
| 4 | Should customers prove that they own an endpoint URL? | Not in v1; needed before any real public use | After v1.0 |
| 5 | Poll for due work, or wake workers with `LISTEN/NOTIFY`? | Poll with a short, jittered interval. Step 6 measures the waiting time. The comparison with Kafka needs a fair Postgres case either way. | Step 7 |
| 6 | Which Kafka client, and are share groups (acknowledging single messages) usable from Python? | Check the current state then | Step 7 |
| 7 | Keep both transports after v1.0? | Decide from the measured results | After v1.0 |
