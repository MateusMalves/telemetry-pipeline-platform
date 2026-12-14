from __future__ import annotations

import hmac
import json
import logging
import time
import uuid
from datetime import UTC, datetime

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel, Field
from sqlalchemy import func, select, text
from sqlalchemy.orm import Session

from app import __version__
from app.config import Settings
from app.contracts import ContractError, parse_event_time
from app.db import Base, make_session_factory
from app.metrics import render_prometheus
from app.models import (
    Alert,
    MinuteRollup,
    QualityResult,
    QuarantineEvent,
    RawEvent,
)
from app.pipeline import backfill, ingest_batch
from app.quality import run_quality_checks
from app.ratelimit import build_limiter

logger = logging.getLogger("telemetry")


def utcnow() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


class BatchIn(BaseModel):
    events: list[dict] = Field(min_length=1)


class ReplayIn(BaseModel):
    event: dict


class BackfillIn(BaseModel):
    start: str
    end: str


def create_app(
    settings: Settings | None = None,
    session_factory=None,
    limiter=None,
) -> FastAPI:
    settings = settings or Settings.from_env()
    settings.validate()
    if session_factory is None:
        engine, session_factory = make_session_factory(settings.database_url)
        if settings.database_url.startswith("sqlite"):
            # Local/dev convenience only; PostgreSQL schema is owned by Alembic.
            from app import models  # noqa: F401

            Base.metadata.create_all(engine)
    limiter = limiter or build_limiter(
        settings.redis_url, settings.rate_limit_per_minute
    )

    app = FastAPI(title="Telemetry Pipeline Platform", version=__version__)
    app.state.settings = settings
    app.state.session_factory = session_factory
    app.state.limiter = limiter

    @app.middleware("http")
    async def request_context(request: Request, call_next):
        request_id = request.headers.get("x-request-id") or uuid.uuid4().hex
        started = time.perf_counter()
        response = await call_next(request)
        response.headers["x-request-id"] = request_id
        logger.info(
            json.dumps(
                {
                    "request_id": request_id,
                    "method": request.method,
                    "path": request.url.path,
                    "status": response.status_code,
                    "duration_ms": round((time.perf_counter() - started) * 1000, 2),
                }
            )
        )
        return response

    def get_session():
        session = session_factory()
        try:
            yield session
        finally:
            session.close()

    def require_api_key(x_api_key: str | None = Header(default=None)) -> str:
        if x_api_key is None or not hmac.compare_digest(
            x_api_key, settings.api_key
        ):
            raise HTTPException(status_code=401, detail="invalid API key")
        if not limiter.allow(x_api_key):
            raise HTTPException(status_code=429, detail="rate limit exceeded")
        return x_api_key

    @app.get("/health")
    def health():
        return {"status": "ok", "version": __version__}

    @app.get("/ready")
    def ready(session: Session = Depends(get_session)):
        try:
            session.execute(text("SELECT 1"))
        except Exception as exc:  # noqa: BLE001
            raise HTTPException(status_code=503, detail="database unavailable") from exc
        return {"status": "ready"}

    @app.get("/metrics", response_class=PlainTextResponse)
    def metrics(session: Session = Depends(get_session)):
        gauges = {
            "telemetry_raw_events": float(
                session.scalar(select(func.count()).select_from(RawEvent)) or 0
            ),
            "telemetry_quarantine_open": float(
                session.scalar(
                    select(func.count())
                    .select_from(QuarantineEvent)
                    .where(QuarantineEvent.status == "open")
                )
                or 0
            ),
            "telemetry_alerts_active": float(
                session.scalar(select(func.count()).select_from(Alert)) or 0
            ),
        }
        return render_prometheus(gauges)

    @app.post("/v1/events/batch", dependencies=[Depends(require_api_key)])
    def ingest(payload: BatchIn, session: Session = Depends(get_session)):
        if len(payload.events) > settings.max_batch_size:
            raise HTTPException(
                status_code=413,
                detail=f"batch exceeds max_batch_size={settings.max_batch_size}",
            )
        return ingest_batch(session, payload.events, settings, utcnow())

    @app.get("/v1/rollups", dependencies=[Depends(require_api_key)])
    def rollups(
        service: str | None = None,
        metric: str | None = None,
        limit: int = Query(default=500, ge=1, le=5000),
        session: Session = Depends(get_session),
    ):
        stmt = select(MinuteRollup).order_by(MinuteRollup.bucket_start)
        if service:
            stmt = stmt.where(MinuteRollup.service == service)
        if metric:
            stmt = stmt.where(MinuteRollup.metric == metric)
        rows = session.scalars(stmt.limit(limit)).all()
        return [
            {
                "service": r.service,
                "metric": r.metric,
                "bucket_start": r.bucket_start.isoformat() + "Z",
                "count": r.count,
                "sum": r.sum_value,
                "min": r.min_value,
                "max": r.max_value,
                "avg": r.avg_value,
            }
            for r in rows
        ]

    @app.get("/v1/alerts", dependencies=[Depends(require_api_key)])
    def alerts(session: Session = Depends(get_session)):
        rows = session.scalars(
            select(Alert).order_by(Alert.bucket_start.desc()).limit(500)
        ).all()
        return [
            {
                "service": r.service,
                "metric": r.metric,
                "bucket_start": r.bucket_start.isoformat() + "Z",
                "rule": r.rule,
                "observed": r.observed,
                "baseline_median": r.baseline_median,
                "mad": r.mad,
                "robust_z": r.robust_z,
            }
            for r in rows
        ]

    @app.get("/v1/quarantine", dependencies=[Depends(require_api_key)])
    def quarantine(
        status: str = "open", session: Session = Depends(get_session)
    ):
        rows = session.scalars(
            select(QuarantineEvent)
            .where(QuarantineEvent.status == status)
            .order_by(QuarantineEvent.received_at.desc())
            .limit(500)
        ).all()
        return [
            {
                "id": r.id,
                "event_id": r.event_id,
                "source": r.source,
                "reason_code": r.reason_code,
                "detail": r.detail,
                "payload": r.payload,
                "status": r.status,
            }
            for r in rows
        ]

    @app.post(
        "/v1/quarantine/{quarantine_id}/replay",
        dependencies=[Depends(require_api_key)],
    )
    def replay(
        quarantine_id: int,
        payload: ReplayIn,
        session: Session = Depends(get_session),
    ):
        row = session.get(QuarantineEvent, quarantine_id)
        if row is None:
            raise HTTPException(status_code=404, detail="quarantine row not found")
        if row.status != "open":
            raise HTTPException(status_code=409, detail="already replayed")
        report = ingest_batch(
            session,
            [payload.event],
            settings,
            utcnow(),
            ignore_quarantine_ids={quarantine_id},
        )
        result = report["results"][0]
        if result["status"] == "accepted":
            row.status = "replayed"
            row.replayed_event_id = result["event_id"]
            session.commit()
        elif result["status"] == "duplicate":
            raise HTTPException(
                status_code=409,
                detail="corrected event_id already exists in raw events",
            )
        return report

    @app.post("/v1/quality/run", dependencies=[Depends(require_api_key)])
    def quality_run(session: Session = Depends(get_session)):
        return run_quality_checks(session, settings, utcnow())

    @app.get("/v1/quality/latest", dependencies=[Depends(require_api_key)])
    def quality_latest(session: Session = Depends(get_session)):
        latest = session.scalar(
            select(QualityResult).order_by(QualityResult.id.desc())
        )
        if latest is None:
            return {"run_id": None, "checks": []}
        rows = session.scalars(
            select(QualityResult).where(QualityResult.run_id == latest.run_id)
        ).all()
        return {
            "run_id": latest.run_id,
            "checks": [
                {"check": r.check_name, "status": r.status, "detail": r.detail}
                for r in rows
            ],
        }

    @app.post("/v1/backfill", dependencies=[Depends(require_api_key)])
    def backfill_endpoint(
        payload: BackfillIn, session: Session = Depends(get_session)
    ):
        try:
            start = parse_event_time(payload.start)
            end = parse_event_time(payload.end)
        except ContractError as exc:
            raise HTTPException(status_code=422, detail=exc.detail) from exc
        if end <= start:
            raise HTTPException(status_code=422, detail="end must be after start")
        return backfill(session, start, end, settings, utcnow())

    return app
