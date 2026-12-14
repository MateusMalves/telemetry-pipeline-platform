# Decisions (ADR-lite)

## 1. Manual per-event contract validation instead of one Pydantic batch model

A single validated model fails the whole batch on the first bad event.
Telemetry needs partial success + quarantine with reason codes, so contracts
are explicit code (`app/contracts.py`) with a metric registry (name, unit,
valid range). Trade-off: more code than a schema declaration; gain: unit bugs
(`42` instead of `0.42`) are caught and attributed, not averaged into
dashboards.

## 2. Strict contracts: unknown fields and unregistered metrics are rejected

Producers cannot silently invent fields/metrics. Schema evolution is explicit
(`schema_version` 1 and 2 supported; v2 requires `tags`). Trade-off: producer
rollouts must register metrics first — that friction is the point.

## 3. Watermark + allowed lateness instead of "accept everything"

Accepting arbitrarily old events rewrites history forever and makes rollups
unstable. The lateness window (default 15 min) is the contract with producers;
beyond it, events are quarantined for a human/replay decision.

## 4. Rollups rebuilt from raw, never incremented

Incremental aggregates drift under redelivery, late data and partial failures.
Rebuild-per-bucket costs a bounded indexed query and makes backfill a safe,
idempotent recovery operation.

## 5. Median/MAD anomaly detection, no ML model

Deterministic, explainable, no training data or dependency. Classical ML
(isolation forest etc.) would add opacity without better results at minute
granularity for univariate service metrics.

## 6. Redis only for rate limiting, fail-open

Correctness lives in PostgreSQL constraints. Redis is an operational
accelerator; its outage must not become a telemetry outage.

## 7. Synchronous SQLAlchemy + FastAPI

Ingestion is I/O-light per request and correctness-critical; sync sessions
keep transaction boundaries obvious. Async would be revisited if profiling
showed connection-bound saturation, not by default.
