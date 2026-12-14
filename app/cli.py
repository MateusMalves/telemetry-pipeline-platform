"""Operator CLI: deterministic demo seed, backfill and quality checks.

    python -m app.cli seed --minutes 30
    python -m app.cli backfill --start 2026-12-14T00:00:00Z --end 2026-12-15T00:00:00Z
    python -m app.cli quality
"""

from __future__ import annotations

import argparse
import json
import math
from datetime import timedelta

from app.api import utcnow
from app.config import Settings
from app.contracts import parse_event_time
from app.db import Base, make_session_factory
from app.pipeline import backfill, ingest_batch
from app.quality import run_quality_checks


def _session(settings: Settings):
    engine, factory = make_session_factory(settings.database_url)
    if settings.database_url.startswith("sqlite"):
        from app import models  # noqa: F401

        Base.metadata.create_all(engine)
    return factory()


def synthetic_events(minutes: int, now) -> list[dict]:
    """Deterministic telemetry with one injected CPU spike in the last minute,
    so the anomaly detector has something real to find in the demo."""
    events = []
    start = now - timedelta(minutes=minutes)
    for minute in range(minutes):
        moment = start + timedelta(minutes=minute)
        cpu = 0.40 + 0.03 * math.sin(minute / 3.0)
        if minute == minutes - 1:
            cpu = 0.97  # injected spike
        for service in ("checkout-api", "search-api"):
            events.append(
                {
                    "event_id": f"seed-{service}-cpu-{minute:04d}",
                    "source": f"{service}-agent",
                    "service": service,
                    "metric": "cpu.utilization",
                    "value": round(cpu if service == "checkout-api" else 0.35, 4),
                    "event_time": moment.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "schema_version": 2,
                    "tags": {"env": "demo", "region": "local"},
                }
            )
    return events


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="telemetry")
    sub = parser.add_subparsers(dest="command", required=True)
    seed = sub.add_parser("seed", help="ingest deterministic demo telemetry")
    seed.add_argument("--minutes", type=int, default=30)
    backfill_cmd = sub.add_parser("backfill", help="rebuild rollups in a range")
    backfill_cmd.add_argument("--start", required=True)
    backfill_cmd.add_argument("--end", required=True)
    sub.add_parser("quality", help="run data-quality checks")
    args = parser.parse_args(argv)

    settings = Settings.from_env()
    session = _session(settings)
    now = utcnow()
    try:
        if args.command == "seed":
            report = ingest_batch(
                session, synthetic_events(args.minutes, now), settings, now
            )
            print(json.dumps(report, indent=2))
        elif args.command == "backfill":
            report = backfill(
                session,
                parse_event_time(args.start),
                parse_event_time(args.end),
                settings,
                now,
            )
            print(json.dumps(report, indent=2))
        else:
            print(json.dumps(run_quality_checks(session, settings, now), indent=2))
    finally:
        session.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
