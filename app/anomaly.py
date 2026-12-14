"""Robust anomaly detection over minute rollups.

Median + MAD (median absolute deviation) instead of mean/stddev: a single
spike does not inflate its own baseline, which is exactly the failure mode
of classic z-scores on telemetry. No ML dependency, fully deterministic and
explainable in an alert ("observed 0.97 vs median 0.41, robust z = 18.2").
"""

from __future__ import annotations

import statistics
from datetime import datetime

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.config import Settings
from app.models import Alert, MinuteRollup

RULE = "robust_zscore"


def robust_z(observed: float, median: float, mad: float) -> float:
    if mad == 0:
        # Flat baseline: any material deviation is anomalous. Require a
        # relative move so 0.400 -> 0.401 on a flat series stays quiet.
        if observed == median:
            return 0.0
        scale = max(abs(median), 1e-9)
        return 999.0 if abs(observed - median) / scale > 0.5 else 0.0
    return 0.6745 * (observed - median) / mad


def evaluate_bucket(
    session: Session,
    service: str,
    metric: str,
    bucket_start: datetime,
    settings: Settings,
    now: datetime,
) -> Alert | None:
    """Re-evaluate one bucket; idempotent (upsert or delete its alert)."""
    current = session.scalar(
        select(MinuteRollup).where(
            MinuteRollup.service == service,
            MinuteRollup.metric == metric,
            MinuteRollup.bucket_start == bucket_start,
        )
    )
    existing = session.scalar(
        select(Alert).where(
            Alert.service == service,
            Alert.metric == metric,
            Alert.bucket_start == bucket_start,
            Alert.rule == RULE,
        )
    )
    if current is None:
        if existing is not None:
            session.delete(existing)
        return None

    history = session.scalars(
        select(MinuteRollup)
        .where(
            MinuteRollup.service == service,
            MinuteRollup.metric == metric,
            MinuteRollup.bucket_start < bucket_start,
        )
        .order_by(MinuteRollup.bucket_start.desc())
        .limit(settings.anomaly_window)
    ).all()
    if len(history) < settings.anomaly_min_samples:
        if existing is not None:
            session.delete(existing)
        return None

    values = [row.avg_value for row in history]
    median = statistics.median(values)
    mad = statistics.median([abs(v - median) for v in values])
    z = robust_z(current.avg_value, median, mad)

    if abs(z) < settings.anomaly_z_threshold:
        if existing is not None:
            session.delete(existing)
        return None

    if existing is None:
        existing = Alert(
            service=service,
            metric=metric,
            bucket_start=bucket_start,
            rule=RULE,
            observed=current.avg_value,
            baseline_median=median,
            mad=mad,
            robust_z=z,
            created_at=now,
        )
        session.add(existing)
    else:
        existing.observed = current.avg_value
        existing.baseline_median = median
        existing.mad = mad
        existing.robust_z = z
    session.flush()
    return existing
