from app.cli import synthetic_events
from app.pipeline import ingest_batch
from app.ratelimit import InMemoryLimiter
from tests.conftest import NOW


def test_seed_is_deterministic_and_spike_is_detected(session, settings):
    events = synthetic_events(30, NOW)
    assert events == synthetic_events(30, NOW)
    report = ingest_batch(session, events, settings, NOW)
    assert report["accepted"] == 60
    assert report["quarantined"] == 0

    from sqlalchemy import select

    from app.models import Alert

    alerts = session.scalars(select(Alert)).all()
    assert len(alerts) == 1
    assert alerts[0].service == "checkout-api"


def test_seed_redelivery_is_all_duplicates(session, settings):
    events = synthetic_events(5, NOW)
    ingest_batch(session, events, settings, NOW)
    report = ingest_batch(session, events, settings, NOW)
    assert report["duplicates"] == len(events)


def test_in_memory_limiter_fixed_window():
    limiter = InMemoryLimiter(2)
    assert limiter.allow("k", now=120.0)
    assert limiter.allow("k", now=121.0)
    assert not limiter.allow("k", now=122.0)
    assert limiter.allow("other", now=122.0)
    assert limiter.allow("k", now=180.0)  # next minute window
