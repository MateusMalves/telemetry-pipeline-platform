# Telemetry Pipeline Platform

Internal observability data pipeline: contract-validated telemetry ingestion
with event-time watermarks, quarantine/replay, idempotent minute rollups,
robust anomaly detection and auditable data-quality checks.

Built with FastAPI, SQLAlchemy, Alembic, PostgreSQL and Redis. The design
focus is data-engineering semantics — exactly-once effect under redelivery,
late/out-of-order events, schema contracts, backfill safety — not CRUD.

## What it does

- **Ingestion** — `POST /v1/events/batch` (API key, per-key rate limiting via
  Redis when configured, in-memory fallback). Batches partially succeed:
  valid events are accepted, invalid ones quarantined with a reason code.
- **Schema contracts** — versioned events (v1/v2), strict unknown-field
  rejection, and a metric registry (name, unit, valid range) that catches
  unit bugs such as `42` instead of `0.42` for a ratio metric.
- **Event-time processing** — per-source watermark plus an allowed-lateness
  window (default 15 min). Late-but-allowed events rebuild their minute
  bucket; too-late and future-dated events are quarantined, not silently
  merged into history.
- **Exactly-once effect** — `event_id` uniqueness across raw events and open
  quarantine; redelivery is reported as `duplicate` and never double-counts.
- **Curated rollups** — minute aggregates (count/sum/min/max/avg) always
  rebuilt from raw events, so late data, replay and backfill converge.
  `POST /v1/backfill` is idempotent.
- **Anomaly detection** — median/MAD robust z-score over previous buckets
  with a minimum-history guard; alerts carry observed vs. baseline numbers
  and are removed when late data invalidates them.
- **Data quality** — freshness per expected source, quarantine rate,
  rollup-vs-raw consistency and dedup integrity, stored as auditable runs
  (`POST /v1/quality/run`, `GET /v1/quality/latest`).
- **Operations** — `/health`, `/ready`, Prometheus `/metrics`, structured
  JSON request logs with request IDs, CLI for seed/backfill/quality,
  Docker Compose stack (API + PostgreSQL + Redis), Kubernetes manifests
  (non-root, probes, resources, HPA, NetworkPolicy, migration init
  container), CI with lint, manifest validation, Alembic migration against
  real PostgreSQL, tests and a Docker build.

See [docs/architecture.md](docs/architecture.md) and
[docs/decisions.md](docs/decisions.md).

## Run locally

```bash
docker compose up --build
# API on http://localhost:8009, key: dev-only-change-me
curl -X POST localhost:8009/v1/events/batch \
  -H 'x-api-key: dev-only-change-me' -H 'content-type: application/json' \
  -d '{"events":[{"event_id":"evt-demo-0001","source":"checkout-api-agent",
       "service":"checkout-api","metric":"cpu.utilization","value":0.42,
       "event_time":"2026-12-14T12:00:00Z","schema_version":2,
       "tags":{"env":"local"}}]}'
```

Without Docker (SQLite, for a quick look):

```bash
pip install -r requirements-dev.txt
python -m app.cli seed --minutes 30     # deterministic demo data + CPU spike
python -m app.cli quality
uvicorn app.main:app --reload
pytest -q
```

The seed injects a CPU spike in the last minute, so `GET /v1/alerts` has a
real anomaly to show.

## Configuration

| Variable | Default | Purpose |
|---|---|---|
| `DATABASE_URL` | `sqlite:///./telemetry.db` | PostgreSQL in real deployments |
| `API_KEY` | dev placeholder | Required; production refuses the placeholder |
| `ENVIRONMENT` | `development` | `production` enforces a real `API_KEY` |
| `REDIS_URL` | unset | Shared rate limiter across replicas |
| `ALLOWED_LATENESS_SECONDS` | `900` | Event-time lateness window |
| `MAX_FUTURE_SKEW_SECONDS` | `300` | Producer clock-skew allowance |
| `RATE_LIMIT_PER_MINUTE` | `600` | Per API key, fixed window |
| `EXPECTED_SOURCES` | empty | Comma-separated, for freshness checks |
| `FRESHNESS_SLA_SECONDS` | `600` | Freshness check SLA |

## Implemented / tested / planned

**Implemented and tested locally:** contracts, ingestion semantics
(partial success, dedup, watermark/lateness, future-skew), quarantine +
replay, rollup rebuild, backfill idempotency, anomaly detection, quality
checks, API auth/rate limiting, CLI seed, Alembic migration (SQLite),
Kubernetes manifest structure. Test suite: 47 tests passing, 1 PostgreSQL
integration test skipped locally and executed in CI against a real
PostgreSQL service after `alembic upgrade head`.

**Validated statically, not run against a cluster/cloud:** Kubernetes
manifests (structural validator in `scripts/validate_manifests.py`, run in
CI), Docker image build (CI job), Compose stack definition.

**Planned, not implemented:** queue-fronted ingestion (SQS/Kafka), raw-event
partitioning/archival to object storage, multi-tenant API keys with scopes,
alert notification channels, and a cloud deployment (no AWS resources are
provisioned by this repository; it is designed to run on EKS/RDS/ElastiCache
or any equivalent).

## Layout

```text
app/          contracts, pipeline, anomaly, quality, api, cli, models
migrations/   Alembic (PostgreSQL schema owner)
tests/        contracts, pipeline semantics, anomaly/quality, API, CLI
k8s/          Namespace, ConfigMap, Deployment, Service, HPA, NetworkPolicy
docs/         architecture and decision records
scripts/      manifest structural validation
```
