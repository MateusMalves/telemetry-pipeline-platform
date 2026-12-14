"""Real PostgreSQL check, run in CI with TEST_DATABASE_URL set.

SQLite proves the logic; this proves the Alembic schema + JSON columns +
unique constraints behave on the production database engine.
"""

import os
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import text
from sqlalchemy.orm import sessionmaker

from app.config import Settings
from app.db import make_engine
from app.pipeline import ingest_batch

pytestmark = pytest.mark.postgres


@pytest.mark.skipif(
    not os.getenv("TEST_DATABASE_URL"), reason="TEST_DATABASE_URL not set"
)
def test_ingest_and_dedup_on_postgres():
    engine = make_engine(os.environ["TEST_DATABASE_URL"])
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    now = datetime.now(UTC).replace(tzinfo=None)
    moment = (now - timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    event = {
        "event_id": "evt-pg-integration-1",
        "source": "pg-agent",
        "service": "pg-service",
        "metric": "queue.depth",
        "value": 7,
        "event_time": moment,
        "schema_version": 2,
        "tags": {"env": "ci"},
    }
    with factory() as session:
        session.execute(
            text("DELETE FROM raw_events WHERE event_id = :id"),
            {"id": event["event_id"]},
        )
        session.commit()
        settings = Settings(api_key="test")
        assert ingest_batch(session, [event], settings, now)["accepted"] == 1
        assert ingest_batch(session, [event], settings, now)["duplicates"] == 1
