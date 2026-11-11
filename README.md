# trig — scheduled triggers for agent products

trig fires your jobs on time. Products register schedules with one HTTP API;
when a job is due, trig POSTs a signed webhook to the product, retries until
it's delivered, and the product runs the logic — send a reminder, wake an
agent, sync a bill. No product has to build its own scheduler again.

```
your product ──PUT /v1/jobs/{key}──▶ trig ──(on time) signed webhook──▶ your product ──▶ agent runtime
```

Sibling of [imc](https://github.com/thinkany-ai/imc) (IM connector) and
[agl](https://github.com/thinkany-ai/agl) (agent link): imc links the user's
IM, agl the user's computer, trig the clock.

- **Schedules:** cron (5 fields or `@daily`…, any IANA timezone, DST-aware),
  one-shot `at` times, fixed `every` intervals. Jobs are addressed by your own
  key (`reengage:user:42`), so PUT is create-or-update and there are no ids to
  store.
- **Payload:** any JSON (≤ 16 KB) per job, sent back verbatim when it fires.
- **Reliable:** each fire is queued exactly once (even with many pods), then
  delivered at least once, with retries for ~16 h; a missed fire after
  downtime fires once (or is skipped, per job).
- **Multi-tenant:** one deployment serves many products ("apps"), each with
  its own API keys, webhook and signing secret. Per-app delivery caps keep one
  slow webhook from holding up the others.
- **Multi-pod:** any number of pods on one Postgres; every pod schedules and
  delivers.
- **Console (`/admin`):** console users (administrators and members, optional
  open signup) manage their apps, keys, webhooks, jobs (pause / resume /
  trigger / delete) and runs (redeliver). Same look and conventions as imc.

## Run

```bash
go build -o trig ./cmd/trig

export TRIG_DATABASE_URL=trig.db                  # or postgres://… for several pods
export TRIG_SECRET_KEY=$(openssl rand -hex 32)    # encrypts webhook secrets at rest
export TRIG_PUBLIC_URL=https://trig.example.com   # the console's public origin
./trig admin create you@example.com               # first administrator (prompts for a password)
./trig serve                                      # :8791 — console at /admin
```

Create an app per product (or environment) in the console, or:

```bash
./trig app create --owner you@example.com --name weclaw --webhook https://weclaw.im/api/trig/webhook
```

Docker: `docker build -t trig .`; several pods: `deploy/docker-compose.yaml`.

### Configuration

| Variable | Default | |
|---|---|---|
| `TRIG_ADDR` | `:8791` | HTTP listen address |
| `TRIG_DATABASE_URL` | `trig.db` | SQLite path (one pod) or `postgres://…` (any number of pods) |
| `TRIG_SECRET_KEY` | — | Encrypts webhook secrets. **Set it in production and keep it stable.** |
| `TRIG_PUBLIC_URL` | — | The console's public origin (`https://…`): its pages must post from it, and https makes the session cookie Secure. Unset: the request's own host is trusted (local only) |
| `TRIG_WEBHOOK_ALLOW_PRIVATE` | `false` | Let webhooks reach loopback / private addresses (local development). Off: only public addresses — console users choose webhook URLs |
| `TRIG_POD_ID` | hostname + random | Unique per pod |
| `TRIG_RUN_SCHEDULER` / `TRIG_RUN_DELIVERY` | `true` | Split roles across pods if you like |
| `TRIG_MAX_JOBS_PER_APP` | `100000` | Jobs one app may have |

## Use it from a product

1. **Register a job** — `PUT /v1/jobs/{key}` with the app's API key:

   ```bash
   # every day at 08:00 Beijing time
   curl -X PUT $TRIG_API_BASE/v1/jobs/digest:user:42 \
     -H "Authorization: Bearer $TRIG_API_KEY" -H "Content-Type: application/json" \
     -d '{"schedule":{"kind":"cron","expr":"0 8 * * *","timezone":"Asia/Shanghai"},"payload":{"userId":42}}'
   ```

2. **Receive** — trig POSTs `job.fired` to your webhook. Verify
   `X-Trig-Signature`, dedupe on `id`, answer 2xx fast, then do the work.
3. **Manage** — `GET`, `DELETE`, `/pause`, `/resume`, `/trigger`, `/runs`.

Full reference: [docs/api.md](docs/api.md) (also at `/admin/docs`).

### Example: reach out after 7 silent days (WeClaw)

Push a one-shot job back every time the user writes; it only fires when they
have been silent for a week:

```ts
// on every inbound message from user 42
await fetch(`${TRIG_API_BASE}/v1/jobs/${encodeURIComponent(`reengage:user:${userId}`)}`, {
  method: 'PUT',
  headers: { Authorization: `Bearer ${TRIG_API_KEY}`, 'Content-Type': 'application/json' },
  body: JSON.stringify({
    schedule: { kind: 'at', expr: new Date(Date.now() + 7 * 864e5).toISOString() },
    payload: { userId },
    missed: 'skip', // don't greet late after an outage
  }),
});

// webhook: the user's own agent writes a short greeting, sent over imc
```

### Verify a webhook

```ts
import { createHmac, timingSafeEqual } from 'node:crypto';

function verify(rawBody: string, header: string, secret: string) {
  const parts = Object.fromEntries(header.split(',').map((p) => p.split('=')));
  const mac = createHmac('sha256', secret).update(`${parts.t}.${rawBody}`).digest('hex');
  const fresh = Math.abs(Date.now() / 1000 - Number(parts.t)) < 300;
  return fresh && timingSafeEqual(Buffer.from(mac), Buffer.from(parts.v1 ?? ''));
}
```

The signature scheme is imc's (only the header names differ), so products
using both can share the code.

## Develop

```bash
make dev                                        # hot reload (air), private webhooks allowed
go test ./...                                   # SQLite
TRIG_TEST_POSTGRES="postgres://me@localhost:5432/postgres?sslmode=disable" \
  go test -race ./internal/e2e/ ./internal/console/   # same suites on Postgres
```

The e2e suite covers the API (CRUD, isolation between apps, limits,
pagination), firing on schedule with signed delivery, one-shot jobs, missed
fires, retries on 5xx, manual triggers, per-app delivery caps, and two
schedulers on one database queueing each fire once.

## Layout

```
cmd/trig            CLI: serve, admin and app management
internal/api        app API (/v1): jobs
internal/schedule   cron / at / every parsing and next-fire times
internal/scheduler  per-pod loop: claims due jobs, queues runs, heartbeats
internal/delivery   webhook outbox: claims, per-app caps, signing, retries
internal/event      the job.fired webhook body
internal/console    web console (/admin): users, apps, keys, webhooks, jobs, runs
internal/apps       app operations shared by console and CLI
internal/store      SQLite / Postgres
```
