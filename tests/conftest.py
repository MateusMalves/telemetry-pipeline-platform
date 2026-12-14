from __future__ import annotations

from datetime import datetime, timedelta

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.orm import sessionmaker

from app import models  # noqa: F401
from app.api import create_app
from app.config import Settings
from app.db import Base, make_engine

NOW = datetime(2026, 12, 14, 12, 0, 0)  # naive UTC, injected clock


def make_event(event_id="evt-00000001", minutes_ago=0, **overrides):
    moment = NOW - timedelta(minutes=minutes_ago)
    event = {
        "event_id": event_id,
        "source": "checkout-agent",
        "service": "checkout-api",
        "metric": "cpu.utilization",
        "value": 0.42,
        "event_time": moment.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "schema_version": 2,
        "tags": {"env": "test"},
    }
    event.update(overrides)
    return event


@pytest.fixture()
def settings():
    return Settings(
        database_url="sqlite://",
        api_key="test-key",
        expected_sources=("checkout-agent",),
    )


@pytest.fixture()
def session_factory(settings):
    engine = make_engine("sqlite://")
    Base.metadata.create_all(engine)
    return sessionmaker(bind=engine, expire_on_commit=False)


@pytest.fixture()
def session(session_factory):
    with session_factory() as db:
        yield db


@pytest.fixture()
def client(settings, session_factory):
    app = create_app(settings=settings, session_factory=session_factory)
    with TestClient(app) as test_client:
        yield test_client


@pytest.fixture()
def auth():
    return {"x-api-key": "test-key"}
