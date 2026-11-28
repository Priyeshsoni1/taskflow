# Deploying TaskFlow

The free live demo runs on **Vercel** (API, console and serverless workers), **Neon**
(PostgreSQL) and **Upstash** (Redis). All three have free tiers and need no credit card.

```
Browser ──▶ Vercel (FastAPI function: API + console + /internal/tick)
                 │                         ▲
                 ▼                         │ every N minutes
           Neon Postgres            Vercel Cron / cron-job.org / GitHub Actions
           Upstash Redis
```

## How workers run on Vercel

Vercel functions only live for the duration of a request, so there is no place for an always-on
worker loop. TaskFlow handles this with **ticks**: `GET /internal/tick` runs one scheduler pass,
one reaper pass, then the normal worker loop for `TICK_MAX_SECONDS` (default 45 s), then drains.
It uses exactly the same claim, lease and fencing code as the long-running workers, so
overlapping ticks are safe.

Ticks can come from:

| Trigger | Frequency | Setup |
|---|---|---|
| Vercel Cron (in `vercel.json`) | Hobby plan: **once per day** (more frequent expressions fail the deploy). Pro: up to every minute | Nothing; set `CRON_SECRET` and Vercel sends it automatically |
| [cron-job.org](https://cron-job.org) (free) | every minute | Create a job: URL `https://<app>.vercel.app/internal/tick`, header `Authorization: Bearer <CRON_SECRET>` |
| GitHub Actions (`.github/workflows/tick.yml`) | about every 5 minutes (GitHub may delay it) | Add secrets `TASKFLOW_URL`, `CRON_SECRET` and repository variable `TICK_ENABLED=true` |
| The console's **Run workers** button | on demand, 8 s bursts | Built in; tick **Keep processing while jobs are waiting** to repeat automatically |

For a demo, cron-job.org every minute plus the console button is the best free combination.
If you later want always-on workers, run the Docker image anywhere containers run (any VM,
Fly.io, Railway, Kubernetes) with `python -m taskflow worker`, pointed at the same Neon and
Upstash URLs. Nothing else changes.

## 1. Create the database (Neon)

1. Sign up at <https://neon.tech> and create a project (Postgres 16, region close to your
   Vercel region, for example `aws-ap-south-1` for Mumbai).
2. In **Connection details** copy two strings:
   * the **pooled** connection string (host contains `-pooler`), for Vercel;
   * the **direct** connection string (no `-pooler`), for migrations.

   They look like
   `postgresql://user:password@ep-xxx-pooler.ap-south-1.aws.neon.tech/neondb?sslmode=require`.
   TaskFlow converts these automatically (asyncpg driver, SSL, pooler-safe prepared statements).

## 2. Create Redis (Upstash, optional but recommended)

1. Sign up at <https://upstash.com> and create a Redis database (same region).
2. Copy the **TLS** connection URL: `rediss://default:<password>@<name>.upstash.io:6379`.

Without Redis everything still works: rate limiting is off and live events fall back to polling.

## 3. Run migrations and seed (from your machine, once)

```bash
pip install -e .
export DATABASE_URL="<Neon DIRECT connection string>"
export REDIS_URL="<Upstash rediss:// URL>"
python -m taskflow migrate
python -m taskflow seed --api-key "tf_demo_$(openssl rand -hex 16)"
```

`seed` prints the demo tenant's API key. Keep it: it becomes `DEMO_API_KEY` below, which lets
visitors of your live demo use the console without asking you for a key. The seed also creates
three cron schedules and a sample DAG.

Re-run `python -m taskflow migrate` with the direct URL whenever a new migration is added.

## 4. Deploy to Vercel

1. Push this repository to GitHub.
2. In Vercel: **Add New → Project → Import** your repository. Vercel detects the Python
   project from `requirements.txt` and `api/index.py`. Leave the build settings at their
   defaults.
3. **Environment variables** (Settings → Environment Variables):

   | Name | Value |
   |---|---|
   | `DATABASE_URL` | Neon **pooled** connection string |
   | `REDIS_URL` | Upstash `rediss://` URL (or leave unset) |
   | `DB_NULL_POOL` | `true` (no connection pooling across invocations) |
   | `ADMIN_KEY` | a long random string (`openssl rand -hex 32`) |
   | `CRON_SECRET` | a long random string (protects `/internal/tick`) |
   | `DEMO_API_KEY` | the key printed by `seed` (optional; omit to keep the demo private) |
   | `TICK_MAX_SECONDS` | `45` (must stay below `maxDuration` in `vercel.json`, 60) |
   | `SSE_MAX_SECONDS` | `25` (keeps event streams inside the function time limit) |
   | `LOG_JSON` | `true` |

4. **Deploy.** Open `https://<project>.vercel.app`: the console connects with the demo key.
   API docs are at `/docs`.
5. Set up a tick trigger from the table above (cron-job.org every minute is the simplest).
6. Put the URL in the README's *Live demo* line.

### Verify

```bash
APP=https://<project>.vercel.app
curl $APP/healthz                     # {"status":"ok"}
curl $APP/readyz                      # database ok, redis ok
curl -H "Authorization: Bearer $CRON_SECRET" $APP/internal/tick
# {"processed":…, "reaped":…, "scheduled":…, "seconds":…}
```

### Notes and limits

* Function duration: `vercel.json` sets `maxDuration: 60`. If your plan allows less, lower
  `TICK_MAX_SECONDS` to stay under it.
* Cold starts: the first request after idle takes longer while Python imports load. Later
  requests are fast.
* Vercel runs functions in US East by default; pick a function region close to your Neon
  region in Project Settings → Functions to cut database latency.
* `/metrics` works on Vercel but each instance has its own counters; queue depth and worker
  counts are read from Postgres at scrape time and are accurate.

## Alternative: Docker anywhere

```bash
docker build -t taskflow .
docker run -e DATABASE_URL=... -e REDIS_URL=... -e ADMIN_KEY=... -p 8000:8000 taskflow api
docker run -e DATABASE_URL=... -e REDIS_URL=... taskflow worker
docker run -e DATABASE_URL=... -e REDIS_URL=... taskflow scheduler
docker run -e DATABASE_URL=... -e REDIS_URL=... taskflow reaper
```

Or a single container with `EMBEDDED_WORKERS=true ... taskflow api`. CI publishes the image to
`ghcr.io/<your-github-user>/taskflow:latest` on every push to `main`.

## Pushing this repository to GitHub

The repository already contains its full commit history.

```bash
cd taskflow
git remote add origin https://github.com/<your-user>/taskflow.git
git push -u origin main
```

Then in GitHub: **Settings → Actions → General → Workflow permissions → Read and write** so
CI can push the image to GHCR.
