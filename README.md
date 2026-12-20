# NDS — Job Queue & Notification Delivery Service

NDS accepts email and webhook jobs through an HTTP API. PostgreSQL commits each new
job and its dispatch record together. Workers publish pending dispatches to BullMQ
in Redis and deliver notifications through Resend or HTTP. The queue handles retries
and rate limiting. PostgreSQL tracks job status, idempotency keys, and dead letters.

## Trace order 42 from checkout to Resend

Run `npm run verify` with PostgreSQL and Redis running. The first test in
[the delivery suite](tests/integration/e2e.test.ts) uses the real API, isolated SQL
schema, queue, worker and Resend adapter. It replaces the outgoing HTTPS call with
two 503 responses and then a simulated acceptance. No email leaves your machine.
Set TEST_DATABASE_URL and TEST_REDIS_URL if your test services use different ports.

```json
{
  "type": "email",
  "idempotency_key": "order-42-confirmation",
  "payload": {"to":"user@example.com","subject":"Order #42 confirmed","body":"Thanks for your order."}
}
```

1. [createApp](src/api/server.ts) mounts [buildJobsRouter](src/api/routes/jobs.ts).
   POST /jobs checks the bearer token and calls parseJobRequest. Reuse the same
   key when retrying a lost checkout response. Identical requests get the existing
   ID (200). A different message with that key gets 409.
2. [createOrGetJob](src/db/jobs.repository.ts) inserts the job and outbox entry
   in one SQL statement. Only a new job produces a dispatch. A 201 means both
   are recorded. Checkout can return before the email provider responds.
3. [The worker entrypoint](src/worker/index.ts) runs a publisher alongside
   the consumer. [publishNext](src/worker/outbox.ts) reserves one pending row
   for five seconds, calls queue.add and deletes that row after acknowledgement.
   The lease can expire and be reclaimed. Reusing the dispatch ID prevents
   duplicate additions while BullMQ retains that job.
4. [buildProcessor](src/worker/handlers.ts) validates the envelope and selects
   registry.email. [buildHandlerRegistry](src/handlers/registry.ts) calls
   runDelivery and the [Resend adapter](src/handlers/email.ts). The adapter
   sends the dispatch ID in Idempotency-Key on every automatic attempt.
5. [The status writer](src/worker/status-writer.ts) orders updates for each
   dispatch within one worker. GET /jobs/:id reads the PostgreSQL row. Completed
   means the provider accepted the message. Inbox delivery requires separate
   provider event tracking.

### Failure drills

- Redis offline before publication: PostgreSQL can accept the request while
  /health returns 503. A load balancer may stop routing traffic on 503.
  A worker starting offline needs a restart once Redis is available. An already
  running worker reconnects. If Redis loses data after acknowledgement, the
  outbox has already been cleared. Monitor pending jobs and protect Redis storage.
- Resend times out, rate limits or returns 5xx: BullMQ retries with randomized
  exponential delays, up to five total attempts. A permanent rejection such as
  422 goes directly to dead_letter. Missing email credentials disable the handler.
- After fixing the cause, POST /jobs/:id/retry creates a new dispatch ID.
  Check provider records first if acceptance was uncertain. Deduplication has
  a finite lifetime. Failed SQL status writes are logged and may need reconciliation.


## Stack

- TypeScript (strict), Node.js 24
- Redis + BullMQ (queueing, backoff, DLQ, rate limiting)
- PostgreSQL (job records, idempotency keys)
- pino (structured JSON logs), zod (fail-fast env validation)
- Vitest (unit + integration), GitHub Actions CI (Node 22/24 matrix)

## Project layout

```
src/
  config.ts            # zod-validated env config; fails fast at startup
  lib/
    logger.ts          # pino structured logging, child loggers for correlation
    redis.ts           # ioredis factory: bounded jittered retry, fail-fast connect
  jobs/
    schemas.ts         # job request/payload validation (zod), InvalidJobError
    backoff.ts         # capped exponential backoff with half-jitter (1s base, 60s cap)
  queues/
    notifications.ts   # queue name, default job options, custom backoff strategy
  services/
    enqueue.ts         # direct producer for queue-only callers
  db/
    schema.sql         # DDL: jobs table (idempotency UNIQUE, status CHECK)
    client.ts          # pg pool factory, ping, bounded close
    jobs.repository.ts # createOrGetJob (race-safe), findById, updateStatus, listByStatus
    migrate.ts         # idempotent, transactional migration runner (npm run migrate)
  api/
    server.ts          # express app factory (supertest-friendly)
    index.ts           # API entrypoint (npm run api)
    errors.ts          # HttpError taxonomy -> TDR §7 status codes
    error-middleware.ts# central error translation + JSON 404
    middleware/        # bearer-token auth (fail-closed), zod validation
    routes/            # POST /jobs, GET /jobs(/:id), POST /jobs/:id/retry, GET /health
  handlers/
    registry.ts        # wires channel handlers from config
    delivery.ts        # provider failure -> poison/retry translation
    email.ts           # Resend REST provider (fetch, no SDK)
    webhook.ts         # webhook POST + SSRF guard, idempotency-key propagation
    providers.ts       # provider ports + transient/permanent classification
  worker/
    handlers.ts        # processor + poison-message guard (UnrecoverableError)
    status-writer.ts   # mirrors job transitions into Postgres; routes DLQ
    notifications-worker.ts # worker factory: concurrency, stall detection, rate limiter
    graceful.ts        # ordered shutdown w/ per-component timeout + force-kill
    index.ts           # worker entrypoint (npm run worker)
tests/
  unit/                # fast, deterministic, no I/O
  integration/         # real Redis + Postgres; both services required
  integration/e2e.test.ts # order 42, outage recovery, retries and rollback
docs/ARCHITECTURE.md   # how every piece works and why (design decisions)
RUNBOOK.md             # operations: startup, DLQ triage, incidents
Dockerfile             # multi-stage: deps → build → runtime (non-root)
docker-compose.yml     # redis+postgres; `--profile app`: migrate→api+worker
```

## Using the API

```bash
# Health (no auth)
curl -s http://localhost:3000/health

# Send an email job (auth: bearer token = API_KEY)
curl -s -X POST http://localhost:3000/jobs \
  -H "Authorization: Bearer $API_KEY" \
  -H 'content-type: application/json' \
  -d '{
    "type": "email",
    "payload": { "to": "you@example.com", "subject": "Hello from NDS", "body": "Sent via the queue." },
    "idempotency_key": "welcome-mail-001"
  }'
# -> 201 {"id":"<uuid>","status":"queued",...}
#    same request again -> 200 with the SAME id (idempotent, no re-enqueue)

# Send a webhook job
curl -s -X POST http://localhost:3000/jobs \
  -H "Authorization: Bearer $API_KEY" \
  -H 'content-type: application/json' \
  -d '{
    "type": "webhook",
    "payload": { "url": "https://example.com/hooks/nds", "event": "user.created", "data": { "id": 42 } },
    "idempotency_key": "hook-user-42"
  }'

# Check status (queued -> processing -> completed|failed -> dead_letter)
curl -s -H "Authorization: Bearer $API_KEY" http://localhost:3000/jobs/<job-uuid>

# List / filter (all five statuses are valid filters)
curl -s -H "Authorization: Bearer $API_KEY" 'http://localhost:3000/jobs?status=dead_letter'

# Requeue a dead-lettered job (409 if it isn't dead-lettered)
curl -s -X POST -H "Authorization: Bearer $API_KEY" http://localhost:3000/jobs/<job-uuid>/retry
```

## Manual test checklist

Run through this once after `make app` (or `make up` + `npm run api` + `npm run worker`):

1. **Happy path** — POST /jobs (email), then poll GET /jobs/:id until
   `status: "completed"`, `attempts: 1`. Email arrives (own account email on
   Resend's free plan).
2. **Idempotency** — repeat the exact same POST: 200, same id, one delivery.
   Two different idempotency keys with the same payload: two rows, two jobs.
3. **Retry & backoff** — point a webhook job at a URL that returns 503 (e.g.
   a local stub). Watch logs: two `job failed, retrying` lines ~1s then ~2s
   apart, then dead-lettering after 5 attempts; row shows
   `attempts: 5` + `last_error`.
4. **Poison → DLQ** — POST a webhook with an unresolvable domain
   (`https://no-such-domain.invalid/hook`): fails on attempt 1 (no retries
   burned), row lands in `dead_letter`.
5. **DLQ listing & retry** — GET /jobs?status=dead_letter shows both; POST
   /jobs/:id/retry on one returns 200 `queued, attempts: 0`; retrying a
   non-DLQ job returns 409.
6. **Validation & auth** — missing bearer token: 401. `"type":"sms"`: 400.
   Unknown job id: 404. Bad `?status=`: 400.
7. **Health** — stop postgres container → /health flips to 503 naming
   postgres; start it again → back to 200.

## Failure handling (current state)

- **Retries:** 5 attempts, capped exponential backoff (base 1s, cap 60s, half-jitter)
  implemented as a BullMQ custom backoff strategy.
- **Poison messages:** unknown job types, corrupted envelopes, and payloads the
  handler rejects fail unrecoverably on the first attempt (`UnrecoverableError`) —
  they never burn retry budget.
- **Status persistence (Postgres is the source of truth):** the worker mirrors
  every transition into the `jobs` table — `active→processing`,
  `completed→completed` (final attempt count, `last_error` cleared),
  `failed→failed` (attempt + error recorded while retries remain).
  Writes are ordered per dispatch and drained on graceful shutdown: a Postgres hiccup can never flip a
  delivered notification back into a retry (that would double-send).
- **Dead-letter queue:** when retries are exhausted **or** the failure is a
  poison message, the row is moved to `dead_letter` — queryable via
  `GET /jobs?status=dead_letter` and re-triggerable via `POST /jobs/:id/retry`.
- **Rate limiting:** `RATE_LIMIT_PER_SEC` (default 10) caps how fast the worker
  starts jobs, protecting downstream providers; excess jobs wait in Redis.
- **Stalled jobs:** workers check every 30s for jobs whose lock died with a
  crashed worker; max 3 stall cycles before the job is failed.
- **Graceful shutdown:** SIGTERM/SIGINT drain the worker, then close Postgres,
  then Redis; each component gets its own timeout with a force-kill fallback.
- **Containerized (NFR5):** one multi-stage image, three roles — `make app`
  runs migrations first, then starts the API and worker (compose health-gated).

## Development

```bash
make install        # npm install
make up             # start Redis + Postgres (docker compose)
make migrate        # apply the database schema (idempotent, host-run)
make app            # full stack in docker: migrate → api + worker
make down-all       # stop infra AND app containers
make test           # unit + integration (requires Redis and PostgreSQL)
make test-unit      # unit only
make lint           # eslint
make typecheck      # tsc --noEmit (strict)
npm run api         # run the API (POST /jobs, GET /jobs/:id, GET /health, ...)
npm run worker      # run the worker against local Redis
npm run verify      # PostgreSQL + Redis, simulated Resend HTTP responses
```

Copy `.env.example` to `.env` before running the service. Integration tests read
`TEST_REDIS_URL` (default `redis://:nds_dev_password@localhost:6379`).

Key environment variables: `REDIS_URL`, `DATABASE_URL` (worker writes job status
here), `API_KEY`, `RESEND_API_KEY` + `EMAIL_FROM` (email handler),
`RATE_LIMIT_PER_SEC` (delivery throttle, default 10/s), `WORKER_CONCURRENCY`
(default 5).

## Commit conventions

Conventional Commits (`feat:`, `fix:`, `chore:`, `test:`, `docs:`, `ci:`).
Small, atomic commits — one logical change each, tests alongside the feature.
