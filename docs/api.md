# trig API

Base URL: wherever `trig serve` listens. JSON in and out, camelCase.
Errors: non-2xx with `{"error": {"code": "...", "message": "..."}}`.

trig only fires on time and delivers: when a job is due it POSTs a signed
webhook to your app, and your product does the work.

## Auth

Apps: `Authorization: Bearer trig_…` — an API key of the app, created in the
console (or `trig app create`). Every `/v1` call sees only that app's jobs
and runs. Revoked keys and disabled apps are refused.

## Jobs

A **job** is one schedule, addressed by **your own key**: 1–200 characters
of `A–Z a–z 0–9 . _ : @ / -`, unique per app (`reengage:user:42`,
`digest/daily/user:42`). In URLs, encode the key (`encodeURIComponent`) so
a `/` arrives as `%2F`.

```jsonc
Job = {
  "id": "job_…", "key": "reengage:user:42",
  "schedule": { "kind": "cron" | "at" | "every", "expr": "…", "timezone": "Asia/Shanghai" },
  "payload": { … },                 // any JSON ≤ 16 KB, sent back verbatim when it fires
  "missed": "once" | "skip",        // see "Missed fires"
  "status": "active" | "paused" | "done",
  "nextRunAt": "2026-11-12T00:00:00Z",     // null unless active
  "lastFiredAt": "2026-11-11T00:00:00Z",   // null until it fired
  "fireCount": 3,
  "createdAt": "…", "updatedAt": "…"
}
```

Schedules:

| kind | expr | fires |
|---|---|---|
| `cron` | 5 fields (`min hour dom month dow`) or `@hourly` `@daily` `@weekly` `@monthly` `@yearly` | in `timezone` (IANA name, default `UTC`); DST-aware |
| `at` | RFC 3339 time, e.g. `2026-11-19T20:00:00+08:00` | once, then `done`. A time already past fires right away (or never, with `missed: "skip"`) |
| `every` | Go duration ≥ `1m`: `30m`, `6h`, `168h` | every interval, counted from when the job was created / resumed |

| Method & path | Body | Response |
|---|---|---|
| `PUT /v1/jobs/{key}` | `{"schedule": {"kind","expr","timezone"?}, "payload"?, "missed"?: "once", "paused"?: false}` | `201 {"job", "created": true}` or `200 {"job", "created": false}` — creates, or replaces the schedule, payload and policy (id, fire count and last fire stay). A `done` job PUT again is active again |
| `GET /v1/jobs/{key}` | — | `{"job"}` |
| `DELETE /v1/jobs/{key}` | — | `{"deleted": true \| false}` — idempotent. Runs already queued are still delivered |
| `GET /v1/jobs?prefix=&status=&limit=&cursor=` | — | `{"jobs": [Job], "nextCursor": "…"}` by key; `limit` ≤ 500 (default 100); pass `nextCursor` back as `cursor` until it is `""` |
| `POST /v1/jobs/{key}/pause` | — | `{"job"}` — stops firing |
| `POST /v1/jobs/{key}/resume` | — | `{"job"}` — continues from now (an `at` job keeps its time). `409 job_done` for a finished one-shot |
| `POST /v1/jobs/{key}/trigger` | — | `202 {"runId"}` — fires once now (`"manual": true`), schedule untouched; works on paused jobs |
| `GET /v1/jobs/{key}/runs?limit=` | — | `{"runs": [{"id","status","attempts","lastError"?,"manual","scheduledAt","firedAt","deliveredAt"}]}` newest first; `limit` ≤ 100 |

Error codes: `unauthorized` (401), `forbidden` (403, app disabled),
`invalid_request` / `invalid_schedule` (400), `not_found` (404),
`job_limit` (409, the app has `TRIG_MAX_JOBS_PER_APP` jobs, default 100000),
`job_done` (409).

### Missed fires

A fire more than 60 s late (trig was down, or the app was disabled) is
**missed**. With `missed: "once"` (default) the job fires once — with the
original `scheduledAt` — and continues from now; never a burst of catch-up
fires. With `"skip"` it just continues from now.

## Webhook

When a job fires, trig POSTs to the app's webhook URL:

```
POST <webhook>
Content-Type: application/json
X-Trig-Event-Id: evt_…
X-Trig-Event-Type: job.fired
X-Trig-Attempt: 1
X-Trig-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, t + "." + body)>
```

```jsonc
{
  "id": "evt_…", "type": "job.fired", "createdAt": "2026-11-19T12:00:00.01Z",
  "app": { "id": "app_…", "name": "WeClaw" },
  "job": { "id": "job_…", "key": "reengage:user:42",
           "schedule": { "kind": "at", "expr": "2026-11-19T20:00:00+08:00", "timezone": "UTC" } },
  "scheduledAt": "2026-11-19T12:00:00Z",   // the fire time this run is for
  "firedAt": "2026-11-19T12:00:00.01Z",
  "manual": true,                          // only on /trigger runs
  "payload": { "userId": 42 }
}
```

Verify the signature (and reject an old `t`), dedupe on `id`, and return 2xx
within 10 s — do slow work (running the agent) after responding. Delivery
is **at least once**: any other answer is retried after 5 s, 15 s, 30 s,
1 m, 2 m, 5 m, 10 m, 30 m, 1 h, 2 h, 4 h, 8 h (~16 h), then the run is
marked failed (redeliver it from the console). Each fire is queued exactly
once, even with several pods; runs are independent, so one slow run never
holds up another. Runs are kept 7 days.

The console's **Send test event** posts `{"id","type":"ping","createdAt","app"}`
signed the same way.

## App info

`GET /v1/app` → `{"app": {...}, "jobs": {"active": 12, "paused": 1}, "runs": {"delivered": 120, "pending": 0, "failed": 0}, "maxJobs": 100000}`

`GET /v1/health` (no auth) → `{"ok": true, "version": "…"}`

## Apps, keys and the console

Apps are created and managed in the console (`/admin`) by their owner:

- **API keys** — at most two active keys; rotate without downtime (add,
  deploy, revoke). Only a hash and a display prefix are stored.
- **Webhook** — URL, signing secret (show / rotate), test event.
- **Jobs** — list, pause / resume, trigger now, delete; **Runs** — status,
  errors, payload, redeliver.
- **Disable** — API calls get 403, jobs stop firing (missed fires follow
  each job's policy on re-enable), queued runs wait.
- **Delete** — revokes every key, deletes its jobs and runs.

Webhook URLs must resolve to public addresses unless the deployment sets
`TRIG_WEBHOOK_ALLOW_PRIVATE=true`.

## Scaling

Point every pod at the same Postgres. Every pod scans for due jobs each
second and delivers runs; a due job is claimed by one pod (`FOR UPDATE SKIP
LOCKED`), its run queued and its next time set in one transaction, and a
dedupe key (job + scheduled time) makes a second queueing impossible. A pod
dying mid-delivery leaves its claim to expire (~40 s); another pod retries.
Each app has at most 8 deliveries in flight per pod, so one slow webhook
can't starve other apps. `TRIG_RUN_SCHEDULER=false` /
`TRIG_RUN_DELIVERY=false` split the roles across pods if you want.
