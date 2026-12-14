# Architecture

## Data flow

```text
producers (agents/services)
  |  POST /v1/events/batch  (X-API-Key, rate limited via Redis or in-memory)
  v
contract validation (per event, versioned, metric registry)
  |-- invalid ------------------> quarantine_events (reason_code, replayable)
  |-- duplicate event_id -------> reported, never double-counted
  |-- future / late beyond -----> quarantine_events
  |   watermark + lateness
  v
raw_events (append-only, unique event_id)  +  source_watermarks
  |
  v
minute_rollups  (rebuilt from raw for affected buckets; backfill-safe)
  |
  +--> anomaly detection (median/MAD robust z-score) --> alerts
  +--> data-quality checks (freshness, quarantine rate,
  |    rollup consistency, dedup integrity) ----------> quality_results
  +--> /metrics (Prometheus text), /v1/rollups, /v1/alerts
```

## Why these semantics

- **Partial batch success.** Telemetry producers batch; rejecting 1,000 events
  because one has a unit bug loses the other 999 and hides the bug. Invalid
  events are quarantined with a stable reason code and can be replayed after
  the producer is fixed (`POST /v1/quarantine/{id}/replay`).
- **Exactly-once effect, not exactly-once delivery.** Networks redeliver.
  `event_id` uniqueness in `raw_events` (and open quarantine) makes redelivery
  a reported no-op.
- **Event time with watermarks.** Each source has a watermark (max accepted
  `event_time`). Events up to `ALLOWED_LATENESS_SECONDS` behind it still count
  and rebuild their minute bucket; older events are quarantined instead of
  silently rewriting history. Future events beyond a clock-skew allowance are
  quarantined for the same reason.
- **Rollups are derived, never incremented.** Rebuilding a bucket from raw
  events makes late data, replay and backfill converge to identical results.
  `POST /v1/backfill` / `python -m app.cli backfill` is therefore the safe
  recovery path after an incident, and running it twice changes nothing.
- **Robust anomaly detection.** Median + MAD over the previous buckets: a
  spike does not inflate its own baseline (the classic mean/stddev failure),
  alerts are explainable numbers, and re-evaluation deletes alerts that late
  data invalidates. Minimum-history guard prevents cold-start noise.
- **Quality checks that can fail.** Freshness per expected source (silent
  producer), quarantine rate (broken contract rollout), rollup-vs-raw
  consistency (lost rebuild), dedup integrity. Runs are stored for audit.

## Storage and scaling notes

- PostgreSQL is the production store (Alembic-owned schema); SQLite is only a
  local/dev convenience. Redis, when configured, is the shared rate limiter
  across replicas; without it the limiter is per-process (documented
  trade-off). Redis failure fails open to in-memory: losing telemetry because
  the limiter is down is worse than a softer limit, and correctness never
  depends on Redis.
- Indexes target the real access paths: `(service, metric, event_time)` for
  bucket rebuilds, `(source, event_time)` for freshness/watermarks, unique
  `(service, metric, bucket_start)` for rollups.
- At higher volume the natural evolution is: partition `raw_events` by month
  (or move raw to object storage), keep rollups/alerts/quality in PostgreSQL,
  and put a queue (SQS/Kafka) in front of ingestion. None of that is
  implemented here; see "Planned" in the README.

## Security

- API key required for every `/v1/*` endpoint, compared in constant time;
  production refuses to start with the dev key. `/health`, `/ready` and
  `/metrics` are open for probes/scraping (restrict `/metrics` at the network
  layer in real deployments — the NetworkPolicy is a starting point).
- No secrets in the repo: Kubernetes manifests reference an out-of-band
  Secret; compose credentials are local-only placeholders.
- Containers run non-root with dropped capabilities and a read-only root
  filesystem; migrations run as an init container, not inside the API process.
