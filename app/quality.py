"""Data-quality checks, stored as auditable runs.

Checks are deliberately about the pipeline's own guarantees: freshness per
source, quarantine rate, rollup/raw consistency and dedup integrity. A check
that cannot fail is decoration; each of these fails on a real incident mode
(silent producer, broken contract rollout, lost rollup rebuild, dup leak).
"""

from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.config import Settings
from app.models import MinuteRollup, QualityResult, QuarantineEvent, RawEvent


def run_quality_checks(
    session: Session, settings: Settings, now: datetime
) -> dict:
    run_id = uuid.uuid4().hex
    checks: list[tuple[str, str, dict]] = []

    # Freshness: every expected (and every seen) source must be recent.
    last_seen = dict(
        session.execute(
            select(RawEvent.source, func.max(RawEvent.event_time)).group_by(
                RawEvent.source
            )
        ).all()
    )
    for source in sorted(set(settings.expected_sources) | set(last_seen)):
        latest = last_seen.get(source)
        if latest is None:
            checks.append(
                (f"freshness:{source}", "fail", {"reason": "no events received"})
            )
            continue
        age = (now - latest).total_seconds()
        status = "pass" if age <= settings.freshness_sla_seconds else "fail"
        checks.append(
            (
                f"freshness:{source}",
                status,
                {"age_seconds": age, "sla_seconds": settings.freshness_sla_seconds},
            )
        )

    raw_count = session.scalar(select(func.count()).select_from(RawEvent)) or 0
    open_quarantine = (
        session.scalar(
            select(func.count())
            .select_from(QuarantineEvent)
            .where(QuarantineEvent.status == "open")
        )
        or 0
    )
    total = raw_count + open_quarantine
    rate = (open_quarantine / total) if total else 0.0
    checks.append(
        (
            "quarantine_rate",
            "pass" if rate <= settings.max_quarantine_rate else "fail",
            {
                "open_quarantine": open_quarantine,
                "raw_events": raw_count,
                "rate": round(rate, 6),
                "max_rate": settings.max_quarantine_rate,
            },
        )
    )

    rollup_count = (
        session.scalar(select(func.coalesce(func.sum(MinuteRollup.count), 0))) or 0
    )
    checks.append(
        (
            "rollup_consistency",
            "pass" if int(rollup_count) == raw_count else "fail",
            {"rollup_event_count": int(rollup_count), "raw_events": raw_count},
        )
    )

    distinct_ids = (
        session.scalar(
            select(func.count(func.distinct(RawEvent.event_id))).select_from(
                RawEvent
            )
        )
        or 0
    )
    checks.append(
        (
            "dedup_integrity",
            "pass" if distinct_ids == raw_count else "fail",
            {"distinct_event_ids": distinct_ids, "raw_events": raw_count},
        )
    )

    for name, status, detail in checks:
        session.add(
            QualityResult(
                run_id=run_id,
                check_name=name,
                status=status,
                detail=detail,
                created_at=now,
            )
        )
    session.commit()
    return {
        "run_id": run_id,
        "status": "pass" if all(s == "pass" for _, s, _ in checks) else "fail",
        "checks": [
            {"check": name, "status": status, "detail": detail}
            for name, status, detail in checks
        ],
    }
