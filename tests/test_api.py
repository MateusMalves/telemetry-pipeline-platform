from datetime import UTC, datetime, timedelta

from fastapi.testclient import TestClient

from app.api import create_app
from app.config import Settings
from app.ratelimit import InMemoryLimiter
from tests.conftest import make_event


def recent_event(event_id="evt-api-0001", **overrides):
    moment = datetime.now(UTC) - timedelta(minutes=1)
    return make_event(
        event_id,
        event_time=moment.strftime("%Y-%m-%dT%H:%M:%SZ"),
        **overrides,
    )


def test_health_and_ready_are_open(client):
    assert client.get("/health").json()["status"] == "ok"
    assert client.get("/ready").status_code == 200


def test_write_endpoints_require_api_key(client):
    assert client.post("/v1/events/batch", json={"events": []}).status_code == 401
    response = client.post(
        "/v1/events/batch",
        json={"events": [recent_event()]},
        headers={"x-api-key": "wrong"},
    )
    assert response.status_code == 401


def test_ingest_rollup_and_metrics_flow(client, auth):
    response = client.post(
        "/v1/events/batch",
        json={"events": [recent_event(), recent_event("evt-api-0002", value=42)]},
        headers=auth,
    )
    assert response.status_code == 200
    body = response.json()
    assert body["accepted"] == 1
    assert body["quarantined"] == 1

    rollups = client.get("/v1/rollups", headers=auth).json()
    assert len(rollups) == 1
    assert rollups[0]["count"] == 1

    metrics = client.get("/metrics").text
    assert "telemetry_raw_events 1" in metrics
    assert "telemetry_quarantine_open 1" in metrics


def test_oversized_batch_rejected(client, auth):
    events = [recent_event(f"evt-big-{i:05d}") for i in range(1001)]
    response = client.post(
        "/v1/events/batch", json={"events": events}, headers=auth
    )
    assert response.status_code == 413


def test_quarantine_replay_with_corrected_event(client, auth):
    client.post(
        "/v1/events/batch",
        json={"events": [recent_event("evt-fixme-01", value=42)]},
        headers=auth,
    )
    rows = client.get("/v1/quarantine", headers=auth).json()
    assert rows[0]["reason_code"] == "VALUE_OUT_OF_RANGE"

    corrected = recent_event("evt-fixme-01", value=0.42)
    response = client.post(
        f"/v1/quarantine/{rows[0]['id']}/replay",
        json={"event": corrected},
        headers=auth,
    )
    assert response.status_code == 200
    assert response.json()["accepted"] == 1
    assert client.get("/v1/quarantine", headers=auth).json() == []

    again = client.post(
        f"/v1/quarantine/{rows[0]['id']}/replay",
        json={"event": corrected},
        headers=auth,
    )
    assert again.status_code == 409


def test_replay_unknown_row_is_404(client, auth):
    response = client.post(
        "/v1/quarantine/9999/replay",
        json={"event": recent_event()},
        headers=auth,
    )
    assert response.status_code == 404


def test_quality_and_backfill_endpoints(client, auth):
    client.post(
        "/v1/events/batch", json={"events": [recent_event()]}, headers=auth
    )
    report = client.post("/v1/quality/run", headers=auth).json()
    assert report["run_id"]
    latest = client.get("/v1/quality/latest", headers=auth).json()
    assert latest["run_id"] == report["run_id"]

    now = datetime.now(UTC)
    response = client.post(
        "/v1/backfill",
        json={
            "start": (now - timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "end": (now + timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M:%SZ"),
        },
        headers=auth,
    )
    assert response.status_code == 200
    assert response.json()["buckets_rebuilt"] == 1

    bad = client.post(
        "/v1/backfill",
        json={"start": "2026-12-14T12:00:00Z", "end": "2026-12-14T11:00:00Z"},
        headers=auth,
    )
    assert bad.status_code == 422


def test_rate_limit_returns_429(settings, session_factory):
    app = create_app(
        settings=settings,
        session_factory=session_factory,
        limiter=InMemoryLimiter(2),
    )
    with TestClient(app) as limited:
        headers = {"x-api-key": "test-key"}
        assert limited.get("/v1/rollups", headers=headers).status_code == 200
        assert limited.get("/v1/rollups", headers=headers).status_code == 200
        assert limited.get("/v1/rollups", headers=headers).status_code == 429


def test_production_refuses_dev_api_key():
    settings = Settings(environment="production")
    try:
        settings.validate()
    except RuntimeError as exc:
        assert "API_KEY" in str(exc)
    else:  # pragma: no cover
        raise AssertionError("expected RuntimeError")
