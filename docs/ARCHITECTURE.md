# NDS — Architecture & Design Decisions

This document explains **how the system works and why it is built the way it is**.
Read it top to bottom and you should be able to defend every choice in an
interview. For operations procedures, see `RUNBOOK.md`. Original design docs:
`pdr.txt` (requirements FR1–FR9, NFR1–NFR6), `TDR-job-queue-service.md`.

---

## 1. What this is, in one paragraph

NDS (Notification Delivery Service) accepts "send a notification" requests over
an authenticated HTTP API, stores them durably in Postgres, delivers them
through a Redis-backed BullMQ queue to downstream providers (email via Resend,
generic webhooks), retries transient failures with capped exponential backoff,
refuses to retry poison messages, routes undeliverable jobs to a dead-letter
queue, and keeps Postgres — not Redis — as the source of truth for job status.

The point of the project is to demonstrate the distributed-systems problems
that separate "wrote code" from "understands distributed systems":

| Hard problem | Where it lives | Section |
|---|---|---|
| Exactly-once intent with at-least-once delivery | idempotency keys | §4.1 |
| The gap between "persisted" and "queued" | insert-before-enqueue | §4.2 |
| Retrying vs giving up | transient/permanent classification | §4.3 |
| Failure visibility | DLQ routing + status mirroring | §4.4 |
| Trusting inbound data | envelope re-validation, SSRF guard | §4.5 |
| Degrading without lying | never-throw status writer | §4.6 |
| Dying without losing work | graceful shutdown ordering | §4.7 |
| Protecting downstreams | worker-side rate limiting | §4.8 |

## 2. The 30-second architecture

```
             ┌────────────┐   POST /jobs (bearer auth, zod validation)
 clients ───▶│  API (3000) │──┐
             └────────────┘  │ 1. INSERT INTO jobs (idempotency_key UNIQUE)
                             │ 2. queue.add(envelope)          camelCase
                             ▼
                   ┌──────────────────┐
                   │ Redis (BullMQ)   │  queue "notifications"
                   │  attempts=5      │  backoff: capped exp 1s→60s
                   │  rate limiter    │  limiter: max 10/s (worker side)
                   └────────┬─────────┘
                            │ events: active / completed / failed
                            ▼
             ┌────────────────────────────┐
             │  Worker                    │
             │  processor (handlers.ts)   │──▶ HandlerRegistry
             │  status-writer.ts          │      ├─ email  → Resend REST
             │   processing/completed/    │      └─ webhook → POST + SSRF guard
             │   failed/dead_letter       │
             └──────────┬─────────────────┘
                        ▼
                   ┌──────────┐
                   │ Postgres │  jobs table: id uuid, idempotency_key UNIQUE,
                   │ (truth)  │  status CHECK(queued|processing|completed|
                   └──────────┘             failed|dead_letter), attempts, …
```

Two processes (`npm run api`, `npm run worker`), three datastores (Redis =
ephemeral queue state, Postgres = durable truth, provider APIs = delivery).
They scale independently: add workers behind the same Redis; scale the API
behind a load balancer.

## 3. Repository map

```
src/
  config.ts            # zod-validated env; fails fast, never defaults a URL
  lib/                 # logger (pino), redis client (bounded retry)
  jobs/schemas.ts      # wire format (snake_case) + queue envelope (camelCase)
  jobs/backoff.ts      # pure backoff math (unit-tested, no BullMQ import)
  queues/notifications.ts  # queue name, default job options, backoff registration
  services/enqueue.ts  # validate-then-enqueue (shared by POST /jobs and /retry)
  db/                  # schema.sql, pool client, jobs repository, migrations
  api/                 # express factory, error taxonomy, auth, routes
  handlers/            # delivery channels: email (Resend), webhook (+ SSRF)
  worker/              # processor, status writer, worker factory, shutdown
scripts/
  verify-live.mjs      # real queue+worker, no Postgres: 5 live checks
  send-test-email.mjs  # REAL Resend delivery: npm run email:test -- <addr>
tests/
  unit/                # 140 tests, no I/O — fakes for queue/db/provider
  integration/         # real Redis+Postgres, auto-skip when unreachable
Dockerfile             # multi-stage: deps → build → runtime (non-root)
docker-compose.yml     # redis+postgres always; app profile: migrate→api+worker
RUNBOOK.md             # operations: start, inspect, DLQ triage, incidents
```

## 4. The design decisions (what an interviewer will actually ask)

### 4.1 Idempotency: the database arbitrates, not the application

**Requirement (FR2):** a client that retries a timed-out request must never
cause a double send.

**Design:** every job carries a client-supplied `idempotency_key` (max 255
chars). `POST /jobs` does:

```sql
INSERT INTO jobs (..., idempotency_key, ...)
VALUES (..., $1, ...)
ON CONFLICT (idempotency_key) DO NOTHING
RETURNING *;
```

If the insert returns no row, someone else inserted first — the existing row
is fetched and returned with HTTP **200** (vs 201 for a new job), and
*nothing* is enqueued.

**Why `ON CONFLICT` and not SELECT-then-INSERT?** A check-then-act has a TOCTOU
race: two concurrent requests both SELECT (find nothing), both INSERT (the
UNIQUE constraint still saves you, but now as an *error* you must catch and
translate). `ON CONFLICT DO NOTHING` makes the constraint itself the arbiter —
one round trip, no window, no error translation. The fallback SELECT after a
lost race is a plain read, not a correctness mechanism.

**The deeper truth to state plainly:** delivery to the provider is still
*at-least-once*. If the worker crashes after Resend accepted but before
BullMQ marked completion, the job is redelivered and Resend receives a second
request. Idempotency gives us *exactly-once intent* at the system boundary;
end-to-end exactly-once requires receiver-side dedup — which is why the
webhook handler propagates the key both as an `x-idempotency-key` header and
inside the body (TDR §8). This trade-off is the Stripe idempotency-key model.

### 4.2 Insert-before-enqueue, and the gap between them

**Design:** the row is persisted *first*, the job enqueued *second*. If
enqueueing fails (Redis down), the row is marked `failed` with
`last_error = "enqueue failed: …"` and the client gets **503
`queue_unavailable`** with the message *"retry with the same idempotency_key"*.

**Why this order?** Reverse it and a crash between enqueue and insert leaves a
job running in Redis with no database row — invisible, unstoppable. With
persist-first, the worst case is a *visible, re-triggerable* orphan, not a
silent one. The idempotency key makes "just retry the request" safe, so the
recovery procedure is trivial (RUNBOOK §5.4).

### 4.3 Retries: transient vs permanent, poison messages, backoff math

**The contract (TDR §8), in one place — `src/handlers/delivery.ts`:**

| Error | Meaning | Worker behavior |
|---|---|---|
| `ProviderFailure('transient')` | provider 408/425/429/5xx, network, timeout | retry with backoff |
| `ProviderFailure('permanent')` | provider 4xx (bad address, rejected URL) | → `InvalidJobError` → poison |
| `InvalidJobError` | payload itself is bad | poison on first attempt |
| anything else | bug | retry (safe default) |

**Poison messages** (unknown type, envelope fails schema, handler-rejected
payload) throw BullMQ's `UnrecoverableError` on **attempt 1** — they never burn
retry budget. Rationale: retrying a job that can never succeed wastes worker
capacity and 5× the log volume for zero benefit; failing fast makes it appear
in the DLQ immediately where a human can look at it.

**Backoff math** (`src/jobs/backoff.ts`, pure function): delay =
`min(cap, base × 2^(n-1))` with base 1s, cap 60s, plus **half-jitter**
(`delay/2 + rng()×delay/2`) so 50 concurrent failing jobs don't stampede the
provider in lockstep every retry. It is registered as a BullMQ *custom
strategy* on **both** queue and worker, because whichever instance moves a job
to the delayed set resolves the strategy — the worker on failure, the queue on
manual retries. `MAX_ATTEMPTS = 5` matches PDR §8.

**BullMQ v6 semantics worth knowing cold** (verified against bullmq source):
`attemptsMade` is pre-incremented before both `completed` and `failed` events
fire, so in listeners it already holds the final count. The custom strategy
receives the **1-based upcoming attempt** — hence `2^(attempt-1)` matches the
builtin exponential exactly. Retries happen iff `attemptsMade + 1 < attempts`
and the error is not `UnrecoverableError`.

### 4.4 Status in Postgres, DLQ routing, and the never-throw rule

**Requirement (FR3/FR9):** clients must be able to see status and operators
must be able to inspect/requeue dead jobs — after Redis eviction or a worker
restart. So the queue cannot be the system of record.

**Design — `src/worker/status-writer.ts`:** the worker attaches four event
listeners that mirror queue transitions into the `jobs` table:

| Queue event | Row transition | Fields |
|---|---|---|
| `active` | → `processing` | — |
| `completed` | → `completed` | `attempts` = final count, `last_error` cleared |
| `failed`, retries remain | → `failed` | `attempts`, `last_error` (truncated 500 chars) |
| `failed`, exhausted **or** poison | → `dead_letter` | same fields |

**DLQ membership is deliberately wider than "retries exhausted":** poison
messages dead-letter on attempt 1. The DLQ is the *triage surface* — every
job a human should look at lands in one state, queryable via
`GET /jobs?status=dead_letter`, retriggerable via `POST /jobs/:id/retry`
(409-guarded to `dead_letter` only; resets attempts + last_error, re-enqueues).

**Row identity:** BullMQ job ids are auto-generated and unrelated to the
Postgres uuid. The writer resolves rows by the envelope's `idempotencyKey`
(UNIQUE in Postgres) via `findByIdempotencyKey` on the `JobsStore` interface.

**The never-throw rule — the most important sentence in this doc:** status
writes are fire-and-forget *by design*. They run in event listeners, after the
delivery outcome is already decided; if marking `completed` threw, the
processor's result would flip to a failure, BullMQ would retry, and an
**already-delivered notification would be delivered twice**. So `safely()`
catches everything and logs loudly instead. This also matters because BullMQ
*swallows exceptions thrown inside event listeners* — an uncaught error there
would be silently lost. The listener-side design additionally keeps the
processor pure: it knows nothing about Postgres, so queue-only mode (unit
tests, `npm run verify`) needs no database.

**Corresponding risk to admit in an interview:** there is a window where Redis
says "completed" but Postgres still says "processing" (the write is async).
Postgres is *eventually* consistent with the queue, never *transactionally*
consistent with it. The system of record for "did the email go out" is the
provider's own response id; Postgres records our best knowledge. Last-write-
wins is acceptable here because transitions move forward only.

### 4.5 Trusting data: re-validation and the SSRF guard

**Envelope re-validation:** the payload in the queue is `unknown` and is
re-parsed by zod at processing time (`jobEnvelopeSchema`, then per-type
payload schemas). Data that crossed a process boundary is never trusted
blindly — Redis could hold junk from a manual `redis-cli` add, a code deploy
with changed schemas, or a queue replay. Unparseable data poisons immediately.

**SSRF guard — `src/handlers/webhook.ts`:** a "send a webhook to this URL"
feature is an SSRF machine gun pointed at your own VPC. The guard layers:

1. **Hostname blocklist** — `localhost`, `metadata.google.internal`, etc.
   (cloud metadata endpoints are where credentials leak).
2. **DNS resolution with `all: true`** — *every* resolved address must be
   public, not just the first: DNS rebinding and round-robin records return
   mixed answers, and one private address is enough to attack.
3. **Range checks** — RFC1918, loopback, link-local, CGNAT 100.64/10, plus
   IPv6 loopback/ULA/link-local (brackets stripped from literals).
4. **Error classification** — `ENOTFOUND` = permanent (poison: the domain is
   dead), other resolver failures = transient (retry: DNS may hiccup).

**Known limitation to state proactively:** a determined attacker can still
TOCTOU the DNS check (resolve public, then rebind private before fetch).
Full mitigation is fetching with a custom agent pinned to the checked IP —
deliberately out of scope, documented in the webhook module. Saying that
sentence is worth more in an interview than pretending the guard is perfect.

### 4.6 Rate limiting: worker-side, on purpose

`RATE_LIMIT_PER_SEC` (default 10) becomes `limiter: { max, duration: 1000 }`
on the **worker**, not the queue. BullMQ semantics decide everything here: a
worker-side limiter throttles how fast jobs *start* — excess jobs wait safely
in Redis and providers are protected. A queue-side limiter would throttle
*adds*, meaning `POST /jobs` would slow down and HTTP requests would hang —
protecting nobody and breaking API latency. Per-destination (per-domain)
grouping via `group` is the natural next step (BullMQ Pro concept; documented
as stretch, §7).

### 4.7 Process lifecycle: fail fast, shut down in order

**Startup:** config (zod, fail-fast) → logger → Redis (bounded jittered
retry, 5s connect timeout) → Postgres ping → worker starts. A worker that
cannot reach Postgres would run "successfully" while silently writing no
status — half-up is worse than dead behind an orchestrator restart, so it
exits 1. Missing RESEND config is different: loud warning + email jobs poison
visibly at processing time, because webhook delivery shouldn't die because
email creds are missing.

**Shutdown (SIGTERM/SIGINT) — `src/worker/graceful.ts`:** components close
**worker → postgres → redis**, each with its own timeout and a force-kill
fallback. Worker first so in-flight jobs finish and their locks release
*before* the Redis connection disappears; otherwise every in-flight job
becomes a stalled-job retry. One hung component cannot wedge the process:
`closeWithTimeout` races each close against a timer. `unhandledRejection` is
fatal by policy — an unknown state must not be limped along with.

**Stall detection:** workers heartbeat locks on active jobs; a crashed worker
leaves stale locks that other workers detect every 30s (`stalledInterval`) and
requeue. `maxStalledCount = 3` bounds crash-loops — without it, a job that
crashes its processor every time would stall forever.

### 4.8 Configuration & security posture

- All env through zod at boot; a missing `DATABASE_URL` cannot limp to runtime.
- `API_KEY` (min 16 chars) guards the API; **unset = every request rejected**
  (fail-closed) with constant-time comparison. `/health` is deliberately
  unauthenticated (load balancer probes) and leaks only component names.
- Error responses use a fixed taxonomy (`validation_failed`, `not_found`,
  `unauthorized`, `conflict`, `queue_unavailable`) mapped in one middleware
  (TDR §7); unknown errors become generic 500s without internals leaking.
- Raw `pg` with parameterized queries everywhere (TDR §12.2) — no ORM, no
  string-interpolated SQL, `22P02`-style errors prevented by the uuid guard.

## 5. Data model (PDR §6)

```
jobs (
  id               uuid PK default gen_random_uuid(),
  idempotency_key  text UNIQUE NOT NULL,     -- the dedupe arbiter (§4.1)
  type             text CHECK (type IN ('email','webhook')),
  payload          jsonb NOT NULL,           -- re-validated on consume (§4.5)
  status           text DEFAULT 'queued' CHECK (status IN
                     ('queued','processing','completed','failed','dead_letter')),
  attempts         int NOT NULL DEFAULT 0,   -- synced from BullMQ on transitions
  max_attempts     int NOT NULL DEFAULT 5,
  last_error       text,                     -- truncated to 500 chars
  created_at       timestamptz NOT NULL DEFAULT now(),
  updated_at       timestamptz NOT NULL DEFAULT now()
);
-- indexes: jobs_status_idx (list endpoint), jobs_idempotency_key_idx (UNIQUE)
```

`schema_migrations` records applied migrations; `migrate.ts` runs in a
transaction (DDL is atomic in Postgres) and is idempotent.

## 6. API surface (PDR §7)

| Route | Auth | Success | Failure modes |
|---|---|---|---|
| `POST /jobs` | bearer | 201 created / 200 duplicate | 400 validation, 401, 503 queue_unavailable |
| `GET /jobs/:id` | bearer | 200 | 404 (incl. malformed uuid — guarded) |
| `GET /jobs?status=` | bearer | 200 (newest first) | 400 unknown status |
| `POST /jobs/:id/retry` | bearer | 200 (resets attempts) | 404, 409 not_in_dead_letter |
| `GET /health` | none | 200 | 503 naming the failed component |

Wire format is snake_case at the HTTP boundary and camelCase inside the queue
envelope — each layer speaks its own dialect consistently; the retry route is
unit-tested to assert the camelCase envelope specifically.

## 7. Testing strategy (NFR1, NFR4) — and why each layer exists

1. **Unit (140 tests, no I/O).** Every boundary is a fake: `JobsStore` in
   memory (mimicking SQL semantics snake_case), fake queue, fake `fetch`.
   Fast and deterministic — they run on every save. Notables: the fake DB
   reuses real SQL shapes (`ON CONFLICT` returns no row on duplicate), the
   SSRF matrix is `it.each` over hostnames/ranges, cross-realm poison
   detection is tested via `err.name`.
2. **`npm run verify` (5 checks, real Redis, no Postgres).** redis-memory-server
   boots; the *real* queue, worker, processor, backoff, and status writer run
   through: happy path (attempt 1), flaky provider (fails 2× → succeeds on
   attempt 3 with **real backoff**), poison (unrecoverable on attempt 1), and
   the exact Postgres transition histories
   (`queued→processing→failed→processing→failed→processing→completed`).
   Catches the integration bugs fakes can't — e.g. BullMQ pre-incrementing
   `attemptsMade`.
3. **Integration (real Redis + Postgres, CI service containers).** Repository
   SQL semantics, queue round-trip, NFR4 scenario. Auto-skip locally when
   services are down; CI fails if they silently skip.
4. **`npm run email:test -- <addr>` (real Resend).** The only test that leaves
   the machine: real provider API through the production handler path, plus
   status-history assertions.

## 8. Delivery topology (NFR5)

One image (`Dockerfile`, multi-stage: deps → build → runtime, non-root user,
`schema.sql` copied next to compiled `migrate.js`), three roles in
`docker-compose.yml` behind the `app` profile:

```
docker compose --profile app up -d --build
```

Ordering is enforced by compose conditions — `migrate` (one-shot job,
`restart: no`) runs after `postgres` is healthy; `api` and `worker` start only
after `migrate` *completed successfully*. Bare `docker compose up` still runs
just Redis+Postgres for local dev (profiles keep the two workflows separate).
In-container URLs (`redis:6379`, `postgres:5432`) replace `localhost` from
`.env`; secrets are interpolated at runtime, never baked into the image.

## 9. Known trade-offs (say these before you're asked)

1. **At-least-once delivery, not exactly-once** — receiver dedup via the
   propagated idempotency key is the second half of the contract (§4.1).
2. **Postgres status is eventually consistent** with queue state (§4.4).
3. **SSRF guard is resolvable-DNS-based**, not IP-pinned fetch (§4.5).
4. **Global rate limit, not per-domain** (§4.6) — stretch goal.
5. **No `/metrics` yet** — logs are structured (pino JSON) so ingestion is a
   config change, not a code change. Listed as stretch in PROJECT-STATUS.
6. **Single Redis** — production HA would be Redis Sentinel/Cluster; BullMQ
   supports it via duplicated connection config. Out of scope, acknowledged.

## 10. Interview question index

- "Walk me through what happens when I POST /jobs" → §2, §4.1, §4.2
- "How do you prevent duplicate emails?" → §4.1 (and its honest limits)
- "When does the system give up on a job?" → §4.3, §4.4
- "What happens if Postgres dies mid-processing?" → §4.4, §4.7, RUNBOOK §6
- "What happens if Redis dies?" → 503 queue_unavailable path, §4.2, RUNBOOK §6
- "A job keeps failing but never dead-letters — why?" → poison needs the DLQ
  check to include `UnrecoverableError` (exhaustion alone misses it), §4.4
- "Why is your backoff jittered?" → thundering herd on retry, §4.3
- "How do you know a worker crashed mid-job?" → stall detection, §4.7
- "Why not check-then-insert for idempotency?" → TOCTOU, §4.1
- "How would you scale each component?" → §2 (add workers/API replicas;
  Postgres vertical + read replicas; Redis Sentinel)
- "What would you build next?" → §9: per-domain limits, metrics, IP-pinned
  fetch, admin auth on retry endpoint, Sentry-style error ingestion
