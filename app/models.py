from __future__ import annotations

from datetime import datetime

from sqlalchemy import (
    JSON,
    DateTime,
    Float,
    Index,
    Integer,
    String,
    UniqueConstraint,
)
from sqlalchemy.orm import Mapped, mapped_column

from app.db import Base


class RawEvent(Base):
    """Accepted event, stored exactly once (event_id is the dedup key)."""

    __tablename__ = "raw_events"
    __table_args__ = (
        Index("ix_raw_service_metric_time", "service", "metric", "event_time"),
        Index("ix_raw_source_time", "source", "event_time"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    event_id: Mapped[str] = mapped_column(String(128), unique=True, index=True)
    source: Mapped[str] = mapped_column(String(128))
    service: Mapped[str] = mapped_column(String(128))
    metric: Mapped[str] = mapped_column(String(128))
    value: Mapped[float] = mapped_column(Float)
    # All datetimes are stored as naive UTC (normalized at the contract edge).
    event_time: Mapped[datetime] = mapped_column(DateTime)
    ingest_time: Mapped[datetime] = mapped_column(DateTime)
    schema_version: Mapped[int] = mapped_column(Integer)
    tags: Mapped[dict] = mapped_column(JSON, default=dict)


class QuarantineEvent(Base):
    """Rejected event with a machine-readable reason; replayable after a fix."""

    __tablename__ = "quarantine_events"
    __table_args__ = (Index("ix_quarantine_status", "status", "received_at"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    event_id: Mapped[str | None] = mapped_column(String(128), index=True)
    source: Mapped[str | None] = mapped_column(String(128))
    reason_code: Mapped[str] = mapped_column(String(64))
    detail: Mapped[str] = mapped_column(String(512))
    payload: Mapped[dict] = mapped_column(JSON)
    received_at: Mapped[datetime] = mapped_column(DateTime)
    status: Mapped[str] = mapped_column(String(16), default="open")
    replayed_event_id: Mapped[str | None] = mapped_column(String(128))


class SourceWatermark(Base):
    """Highest event_time accepted per source; drives the lateness decision."""

    __tablename__ = "source_watermarks"

    source: Mapped[str] = mapped_column(String(128), primary_key=True)
    watermark: Mapped[datetime] = mapped_column(DateTime)
    updated_at: Mapped[datetime] = mapped_column(DateTime)


class MinuteRollup(Base):
    """Curated aggregate. Always rebuilt from raw_events, never incremented,
    so late-but-allowed events and backfills converge to the same result."""

    __tablename__ = "minute_rollups"
    __table_args__ = (
        UniqueConstraint("service", "metric", "bucket_start", name="uq_rollup"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    service: Mapped[str] = mapped_column(String(128))
    metric: Mapped[str] = mapped_column(String(128))
    bucket_start: Mapped[datetime] = mapped_column(DateTime, index=True)
    count: Mapped[int] = mapped_column(Integer)
    sum_value: Mapped[float] = mapped_column(Float)
    min_value: Mapped[float] = mapped_column(Float)
    max_value: Mapped[float] = mapped_column(Float)
    avg_value: Mapped[float] = mapped_column(Float)


class Alert(Base):
    __tablename__ = "alerts"
    __table_args__ = (
        UniqueConstraint(
            "service", "metric", "bucket_start", "rule", name="uq_alert"
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    service: Mapped[str] = mapped_column(String(128))
    metric: Mapped[str] = mapped_column(String(128))
    bucket_start: Mapped[datetime] = mapped_column(DateTime, index=True)
    rule: Mapped[str] = mapped_column(String(64))
    observed: Mapped[float] = mapped_column(Float)
    baseline_median: Mapped[float] = mapped_column(Float)
    mad: Mapped[float] = mapped_column(Float)
    robust_z: Mapped[float] = mapped_column(Float)
    created_at: Mapped[datetime] = mapped_column(DateTime)


class QualityResult(Base):
    __tablename__ = "quality_results"
    __table_args__ = (Index("ix_quality_run", "run_id", "created_at"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    run_id: Mapped[str] = mapped_column(String(64))
    check_name: Mapped[str] = mapped_column(String(128))
    status: Mapped[str] = mapped_column(String(8))  # pass | fail
    detail: Mapped[dict] = mapped_column(JSON, default=dict)
    created_at: Mapped[datetime] = mapped_column(DateTime)
