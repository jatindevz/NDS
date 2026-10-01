# NDS — Operations Runbook

Day-2 procedures: start/stop, health checks, everyday operations, dead-letter
triage, and incident response. For how the system works and why, read
`docs/ARCHITECTURE.md`. Commands assume the repo root.

---

## 1. Start / stop everything

### Full stack in Docker (recommended)

```bash
cp .env.example .env        # once; fill in API_KEY, RESEND_API_KEY, EMAIL_FROM
make app                    # = docker compose --profile app up -d --build
docker compose --profile app ps        # all services + health status
make down-all               # stop everything (volumes preserved)
```

Startup order is enforced by compose: `postgres` (healthcheck) → `migrate`
(one-shot, must exit 0) → `api` + `worker`. The API listens on
`http://localhost:${PORT:-3000}`.

### Infra in Docker, app on host (fast dev loop)

```bash
make up                     # redis + postgres only
make migrate                # apply schema from host (idempotent)
npm run api                 # terminal 1
npm run worker              # terminal 2
make down                   # stop infra
```

## 2. Health & status checks

```bash
curl -s http://localhost:3000/health | jq
# {"redis":"ok","postgres":"ok"}  → 200
# {"redis":"ok","postgres":"error"} → 503, component named in the body

# Job status (auth required; API_KEY from .env)
curl -s -H "Authorization: Bearer $API_KEY" \
  http://localhost:3000/jobs/<job-uuid> | jq

# Everything currently dead-lettered
curl -s -H "Authorization: Bearer $API_KEY" \
  'http://localhost:3000/jobs?status=dead_letter' | jq '.jobs | length'
```

Log signals worth watching (pino JSON — `| jq 'select(.level>=40)'` for warn+):

| Message | Meaning |
|---|---|
| `job completed` | delivery succeeded (attempts = final count) |
| `job failed, retrying` | transient failure; backoff scheduled |
| `job failed unrecoverably (poison message)` | no retries burned; DLQ write follows |
| `job dead-lettered in postgres` | row moved to `dead_letter` |
| `postgres status write failed (job continues unaffected)` | delivery unaffected; status lagging — investigate DB |
| `job stalled and will be retried` | a worker died mid-job; job requeued |
| `worker error` | redis-level problem (outage, protocol) |

## 3. Everyday operations

**Send a test notification (real provider):**

```bash
npm run email:test -- you@example.com   # uses .env credentials
# Resend free plan: only delivers to the account's own email until a domain is verified
```

**Run the offline end-to-end verification (no Postgres needed):**

```bash
npm run verify    # 5 checks: happy path, 2x-fail-then-succeed, poison, transition histories
```

**Migrations:**

```bash
make migrate           # host-run
make migrate-docker    # one-shot container (same SQL)
# Idempotent + transactional; applied set lives in schema_migrations.
# Adding a migration: bump MIGRATION_NAME in src/db/migrate.ts, append DDL to src/db/schema.sql.
```

**Manual retry of a dead-lettered job:**

```bash
curl -s -X POST -H "Authorization: Bearer $API_KEY" \
  http://localhost:3000/jobs/<job-uuid>/retry | jq '.status'   # → "queued"
```

Resets `attempts` to 0, clears `last_error`, re-enqueues. Guarded with 409
`not_in_dead_letter` for anything not in the DLQ — no accidental double-retry
of a running job.

**Scaling workers** (the queue is the coordination point; workers are stateless):

```bash
docker compose --profile app up -d --scale worker=4
```

## 4. Dead-letter triage procedure

1. **Enumerate:** `GET /jobs?status=dead_letter` (or the psql query below).
2. **Classify by `last_error`:**
   - `unrecoverable job: envelope failed validation` / `no handler registered`
     → bad message; fix the producer, don't retry.
   - `resend returned 4xx` → bad address/sender config; fix data, then retry.
   - `resend returned 5xx/429` → provider outage burned all 5 attempts; retry
     once the provider recovers.
   - `connect timeout` (webhook) → destination down/slow; verify the endpoint.
   - `dns resolution failed (ENOTFOUND)` → dead domain; poison by design.
3. **Fix the cause first** (config, provider status, payload data), then:
4. **Requeue** via `POST /jobs/:id/retry` (per job). Bulk requeue = loop the API
   call; keep the rate limiter in mind (default 10 starts/sec).
5. **If a job should never be retried,** leave it in `dead_letter` — it is
   queryable and auditable. There is deliberately no delete endpoint.

psql reference for deeper digging:

```sql
select status, count(*) from jobs group by status order by 2 desc;
select id, type, attempts, last_error, updated_at
from jobs where status = 'dead_letter' order by updated_at desc limit 20;
```

## 5. Incident response

### 5.1 Postgres down

Symptoms: worker logs `cannot reach postgres at startup` (if booting) or
`postgres status write failed` (if running); `/health` → 503 `postgres:error`.

- **Delivery continues** — status writes are fire-and-forget by design; jobs
  still complete. Consequence: rows lag (jobs stuck showing `queued`/`failed`
  after they actually finished). This is data lag, not data loss.
- Restore Postgres. Rows whose transitions were missed remain stale — requeue
  from DLQ as needed; future events resync the row.
- Workers that were still booting exit 1 on purpose (fail-fast); restart them
  (`docker compose --profile app up -d` or `npm run worker`).

### 5.2 Redis down

Symptoms: `worker error` logs, `503 queue_unavailable` on POST /jobs.

- `POST /jobs` returns **503 `queue_unavailable`** — the row is already
  persisted and marked `failed` with `last_error = "enqueue failed: …"`.
- Recovery is client-driven and safe: retry the **same request** (same
  idempotency key). Wait — no: a plain retry creates a *new* row? No. The key
  matches the existing row, but its status is `failed`, not `dead_letter`. Use
  the retry endpoint? The retry endpoint guards on `dead_letter` only. So for
  this specific case: when Redis returns, either (a) mark the row
  `dead_letter` via SQL and use the API, or (b) `update jobs set status =
  'queued' where idempotency_key = '<key>'` then POST /jobs again — the
  idempotency conflict returns the existing row, and the re-add puts a fresh
  job on the queue. (Known rough edge: automating this is a backlog item.)

### 5.3 Worker crashed mid-job

Self-healing: other workers (or the restarted one) detect the stale lock
within `stalledInterval` (30s) and requeue the job. A job that crashes its
processor repeatedly is failed after `maxStalledCount` (3) stall cycles and
then follows normal DLQ routing. No operator action needed; check
`docker compose logs worker` for the crash cause.

### 5.4 Duplicate deliveries suspected

1. Get the job: `GET /jobs/<uuid>` — check `attempts` and `status`.
2. The system's guarantee is **at-least-once**; a crash between provider
   acceptance and BullMQ completion can double-send (documented trade-off,
   ARCHITECTURE §4.1). Webhook receivers dedupe on the propagated
   `idempotency_key`.
3. For email: check the Resend dashboard for the duplicate send id.

### 5.5 Queue backed up (jobs sitting in `queued`)

- Workers up? `docker compose --profile app ps` / process list.
- Rate limiter too aggressive? `RATE_LIMIT_PER_SEC` (default 10/s) throttles
  job *starts*; raise it if the provider can take more.
- Poison flood? Check `dead_letter` count — poison jobs fail fast, so a flood
  usually shows up there, not in `queued`.

## 6. Debugging toolbox

```bash
# All statuses at a glance
docker compose exec postgres psql -U postgres -d nds \
  -c "select status, count(*) from jobs group by status;"

# One job's full record
docker compose exec postgres psql -U postgres -d nds \
  -c "select * from jobs where idempotency_key = '<key>';"

# Queue internals (BullMQ keys, prefix-less)
docker compose exec redis redis-cli -a "$REDIS_PASSWORD" keys 'bull:notifications:*' | head

# Follow one job across its whole lifecycle
docker compose logs worker 2>&1 | grep '"jobId":"<bullmq-job-id>"'
```

Environment knobs (all zod-validated at boot; see `.env.example`):
`RATE_LIMIT_PER_SEC`, `WORKER_CONCURRENCY`, `WEBHOOK_TIMEOUT_MS`,
`GRACEFUL_SHUTDOWN_TIMEOUT_MS`, `LOG_LEVEL`.

## 7. Deploy checklist (fresh machine)

- [ ] Docker + compose plugin installed
- [ ] `.env` created from `.env.example`; `API_KEY` ≥ 16 chars set
- [ ] `RESEND_API_KEY` set; `EMAIL_FROM` = verified sender
- [ ] `make app` — wait for `migrate` to exit 0
- [ ] `curl localhost:3000/health` → 200
- [ ] `curl -X POST localhost:3000/jobs -H "Authorization: Bearer $API_KEY" -H 'content-type: application/json' -d '{"type":"email","payload":{"to":"<own-account-email>","subject":"smoke","body":"hello"},"idempotency_key":"smoke-1"}'` → 201
- [ ] Same call repeated → 200 (idempotency check)
- [ ] Row reaches `completed` with `attempts: 1`
