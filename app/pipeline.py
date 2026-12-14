"""Ingestion pipeline: contract -> dedup -> watermark -> raw -> rollup.

Semantics that matter:
- Partial success: one bad event never rejects the batch; it is quarantined
  with a reason code and can be replayed after the producer is fixed.
- Exactly-once effect: event_id is unique in raw_events and open quarantine;
  redelivery is reported as `duplicate`, never double-counted in rollups.
- Event time, not arrival time: a per-source watermark plus an allowed
  lateness window decides whether an out-of-order event still counts.
- Rollups are rebuilt from raw events for the affected minute buckets, so a
  late-but-allowed event, a replay and a backfill all converge to the same
  aggregate instead of drifting through incremental updates.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.anomaly import evaluate_bucket
from app.config import Settings
from app.contracts import ContractError, ParsedEvent, validate_event
from app.metrics import counters
from app.models import MinuteRollup, QuarantineEvent, RawEvent, SourceWatermark


def minute_bucket(moment: datetime) -> datetime:
    return moment.replace(second=0, microsecond=0)


def rebuild_bucket(
    session: Session, service: str, metric: str, bucket_start: datetime
) -> MinuteRollup | None:
    bucket_end = bucket_start + timedelta(minutes=1)
    values = session.scalars(
        select(RawEvent.value).where(
            RawEvent.service == service,
            RawEvent.metric == metric,
            RawEvent.event_time >= bucket_start,
            RawEvent.event_time < bucket_end,
        )
    ).all()
    rollup = session.scalar(
        select(MinuteRollup).where(
            MinuteRollup.service == service,
            MinuteRollup.metric == metric,
            MinuteRollup.bucket_start == bucket_start,
        )
    )
    if not values:
        if rollup is not None:
            session.delete(rollup)
            session.flush()
        return None
    total = float(sum(values))
    if rollup is None:
        rollup = MinuteRollup(
            service=service,
            metric=metric,
            bucket_start=bucket_start,
            count=len(values),
            sum_value=total,
            min_value=float(min(values)),
            max_value=float(max(values)),
            avg_value=total / len(values),
        )
        session.add(rollup)
    else:
        rollup.count = len(values)
        rollup.sum_value = total
        rollup.min_value = float(min(values))
        rollup.max_value = float(max(values))
        rollup.avg_value = total / len(values)
    session.flush()
    return rollup


def _quarantine(
    session: Session,
    raw: object,
    reason_code: str,
    detail: str,
    now: datetime,
) -> QuarantineEvent:
    payload = raw if isinstance(raw, dict) else {"_raw": str(raw)}
    event_id = payload.get("event_id")
    source = payload.get("source")
    row = QuarantineEvent(
        event_id=event_id if isinstance(event_id, str) else None,
        source=source if isinstance(source, str) else None,
        reason_code=reason_code,
        detail=detail[:512],
        payload=payload,
        received_at=now,
        status="open",
    )
    session.add(row)
    session.flush()
    counters.inc("telemetry_events_quarantined_total")
    return row


def ingest_batch(
    session: Session,
    raw_events: list,
    settings: Settings,
    now: datetime,
    ignore_quarantine_ids: set[int] | None = None,
) -> dict:
    """Ingest one batch. `now` is injected so tests control the clock."""
    ignore_quarantine_ids = ignore_quarantine_ids or set()
    results: list[dict | None] = [None] * len(raw_events)
    parsed: list[tuple[int, ParsedEvent]] = []

    for index, raw in enumerate(raw_events):
        try:
            parsed.append((index, validate_event(raw)))
        except ContractError as exc:
            event_id = raw.get("event_id") if isinstance(raw, dict) else None
            # Redelivery of an already-quarantined event is a duplicate, not
            # a second quarantine row (replay passes its row id to ignore).
            if isinstance(event_id, str):
                open_rows = session.scalars(
                    select(QuarantineEvent).where(
                        QuarantineEvent.event_id == event_id,
                        QuarantineEvent.status == "open",
                    )
                ).all()
                if any(
                    row.id not in ignore_quarantine_ids for row in open_rows
                ):
                    results[index] = {
                        "event_id": event_id,
                        "status": "duplicate",
                    }
                    counters.inc("telemetry_events_duplicate_total")
                    continue
            _quarantine(session, raw, exc.reason_code, exc.detail, now)
            results[index] = {
                "event_id": event_id,
                "status": "quarantined",
                "reason_code": exc.reason_code,
            }

    # Process in event-time order so watermark decisions inside one batch are
    # deterministic regardless of the producer's ordering.
    parsed.sort(key=lambda item: item[1].event_time)
    affected: set[tuple[str, str, datetime]] = set()
    seen_in_batch: set[str] = set()

    for index, event in parsed:
        if event.event_id in seen_in_batch:
            results[index] = {"event_id": event.event_id, "status": "duplicate"}
            counters.inc("telemetry_events_duplicate_total")
            continue
        seen_in_batch.add(event.event_id)

        already_raw = session.scalar(
            select(RawEvent.id).where(RawEvent.event_id == event.event_id)
        )
        if already_raw is not None:
            results[index] = {"event_id": event.event_id, "status": "duplicate"}
            counters.inc("telemetry_events_duplicate_total")
            continue
        open_quarantine = session.scalars(
            select(QuarantineEvent).where(
                QuarantineEvent.event_id == event.event_id,
                QuarantineEvent.status == "open",
            )
        ).all()
        if any(row.id not in ignore_quarantine_ids for row in open_quarantine):
            results[index] = {"event_id": event.event_id, "status": "duplicate"}
            counters.inc("telemetry_events_duplicate_total")
            continue

        if event.event_time > now + timedelta(
            seconds=settings.max_future_skew_seconds
        ):
            _quarantine(
                session,
                _as_payload(event),
                "FUTURE_EVENT",
                f"event_time {event.event_time.isoformat()}Z is more than "
                f"{settings.max_future_skew_seconds}s ahead of ingest time",
                now,
            )
            results[index] = {
                "event_id": event.event_id,
                "status": "quarantined",
                "reason_code": "FUTURE_EVENT",
            }
            continue

        watermark_row = session.get(SourceWatermark, event.source)
        if watermark_row is not None:
            horizon = watermark_row.watermark - timedelta(
                seconds=settings.allowed_lateness_seconds
            )
            if event.event_time < horizon:
                _quarantine(
                    session,
                    _as_payload(event),
                    "LATE_BEYOND_WATERMARK",
                    f"event_time {event.event_time.isoformat()}Z is before "
                    f"the lateness horizon {horizon.isoformat()}Z for "
                    f"source {event.source}",
                    now,
                )
                results[index] = {
                    "event_id": event.event_id,
                    "status": "quarantined",
                    "reason_code": "LATE_BEYOND_WATERMARK",
                }
                continue

        session.add(
            RawEvent(
                event_id=event.event_id,
                source=event.source,
                service=event.service,
                metric=event.metric,
                value=event.value,
                event_time=event.event_time,
                ingest_time=now,
                schema_version=event.schema_version,
                tags=event.tags,
            )
        )
        if watermark_row is None:
            session.add(
                SourceWatermark(
                    source=event.source,
                    watermark=event.event_time,
                    updated_at=now,
                )
            )
        elif event.event_time > watermark_row.watermark:
            watermark_row.watermark = event.event_time
            watermark_row.updated_at = now
        session.flush()
        affected.add((event.service, event.metric, minute_bucket(event.event_time)))
        results[index] = {"event_id": event.event_id, "status": "accepted"}
        counters.inc("telemetry_events_accepted_total")

    for service, metric, bucket in sorted(affected):
        rebuild_bucket(session, service, metric, bucket)
        evaluate_bucket(session, service, metric, bucket, settings, now)

    session.commit()
    final = [r for r in results if r is not None]
    return {
        "accepted": sum(1 for r in final if r["status"] == "accepted"),
        "duplicates": sum(1 for r in final if r["status"] == "duplicate"),
        "quarantined": sum(1 for r in final if r["status"] == "quarantined"),
        "results": final,
    }


def _as_payload(event: ParsedEvent) -> dict:
    return {
        "event_id": event.event_id,
        "source": event.source,
        "service": event.service,
        "metric": event.metric,
        "value": event.value,
        "event_time": event.event_time.isoformat() + "Z",
        "schema_version": event.schema_version,
        "tags": event.tags,
    }


def backfill(
    session: Session,
    start: datetime,
    end: datetime,
    settings: Settings,
    now: datetime,
) -> dict:
    """Rebuild every rollup bucket in [start, end) from raw events.

    Idempotent: running it twice produces identical rollups and alerts,
    which is what makes it safe as the recovery path after an incident.
    """
    rows = session.execute(
        select(RawEvent.service, RawEvent.metric, RawEvent.event_time).where(
            RawEvent.event_time >= start, RawEvent.event_time < end
        )
    ).all()
    buckets = {
        (service, metric, minute_bucket(event_time))
        for service, metric, event_time in rows
    }
    alerts = 0
    for service, metric, bucket in sorted(buckets):
        rebuild_bucket(session, service, metric, bucket)
        if evaluate_bucket(session, service, metric, bucket, settings, now):
            alerts += 1
    session.commit()
    return {"buckets_rebuilt": len(buckets), "alerts_active": alerts}
