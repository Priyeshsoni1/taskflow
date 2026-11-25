# API load test (Locust)

Run on 2026-11-29 with `loadtest/locustfile.py`:

```
locust -f loadtest/locustfile.py --headless -u 50 -r 10 -t 60s --host http://localhost:8090
```

* Machine: Intel Xeon @ 2.10GHz, **2 usable vCPU**, 8 GB RAM, Linux
* One Uvicorn process (`python -m taskflow api`), PostgreSQL 16, Redis 7 **and the Locust
  load generator all on the same 2 vCPUs**, so these numbers are a CPU-bound floor, not a ceiling
* Every `POST /v1/jobs` goes through API-key auth, the Redis token-bucket Lua script,
  payload validation and a Postgres insert, then publishes an event to Redis
* 50 concurrent users, 60 seconds

| Endpoint | Requests | Failures | req/s | p50 (ms) | p95 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|---:|
| `POST /v1/jobs` | 10,604 | 0 | 176.6 | 140 | 290 | 420 |
| `POST /v1/jobs` with `Idempotency-Key` | 2,122 | 0 | 35.3 | 150 | 310 | 440 |
| `GET /v1/jobs/{id}` | 2,179 | 0 | 36.3 | 100 | 260 | 410 |
| `GET /v1/stats` | 1,052 | 0 | 17.5 | 130 | 280 | 410 |
| **All** | **15,957** | **0** | **265.8** | 140 | 290 | 420 |

Job creation total: about 212 jobs/s (12,700+ jobs accepted in 60 s), zero errors.
To scale the API, run more Uvicorn processes or replicas: the API is stateless.
