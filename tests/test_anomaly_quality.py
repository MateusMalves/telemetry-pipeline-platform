from sqlalchemy import select

from app.anomaly import robust_z
from app.models import Alert, MinuteRollup
from app.pipeline import ingest_batch
from app.quality import run_quality_checks
from tests.conftest import NOW, make_event


def seed_series(session, settings, values):
    """One event per minute, oldest first, ending at NOW."""
    events = [
        make_event(
            f"evt-series-{i:03d}",
            minutes_ago=len(values) - 1 - i,
            value=value,
        )
        for i, value in enumerate(values)
    ]
    return ingest_batch(session, events, settings, NOW)


def test_robust_z_flat_baseline():
    assert robust_z(0.4, 0.4, 0.0) == 0.0
    assert robust_z(0.401, 0.4, 0.0) == 0.0  # immaterial move stays quiet
    assert robust_z(0.97, 0.4, 0.0) == 999.0


def test_spike_creates_explainable_alert(session, settings):
    baseline = [0.40, 0.41, 0.39, 0.40, 0.42, 0.38, 0.40, 0.41, 0.39, 0.40]
    seed_series(session, settings, baseline + [0.97])
    alert = session.scalar(select(Alert))
    assert alert is not None
    assert alert.service == "checkout-api"
    assert alert.observed == 0.97
    assert abs(alert.baseline_median - 0.40) < 1e-9
    assert alert.robust_z > settings.anomaly_z_threshold


def test_normal_series_creates_no_alert(session, settings):
    seed_series(session, settings, [0.40, 0.41, 0.39, 0.40, 0.42] * 3)
    assert session.scalar(select(Alert)) is None


def test_too_little_history_never_alerts(session, settings):
    seed_series(session, settings, [0.40, 0.40, 0.97])
    assert session.scalar(select(Alert)) is None


def test_alert_clears_when_late_events_fix_the_bucket(session, settings):
    baseline = [0.40, 0.41, 0.39, 0.40, 0.42, 0.38, 0.40, 0.41, 0.39, 0.40]
    seed_series(session, settings, baseline + [0.97])
    assert session.scalar(select(Alert)) is not None
    # Many normal events land in the spike minute: average normalizes and
    # re-evaluation must remove the now-stale alert.
    fix = [
        make_event(f"evt-fix-{i:04d}", minutes_ago=0, value=0.40)
        for i in range(30)
    ]
    ingest_batch(session, fix, settings, NOW)
    assert session.scalar(select(Alert)) is None


def test_quality_passes_on_healthy_pipeline(session, settings):
    seed_series(session, settings, [0.40] * 5)
    report = run_quality_checks(session, settings, NOW)
    assert report["status"] == "pass"
    names = {c["check"] for c in report["checks"]}
    assert "freshness:checkout-agent" in names
    assert "rollup_consistency" in names


def test_quality_fails_on_silent_expected_source(session, settings):
    report = run_quality_checks(session, settings, NOW)
    freshness = next(
        c for c in report["checks"] if c["check"] == "freshness:checkout-agent"
    )
    assert freshness["status"] == "fail"
    assert report["status"] == "fail"


def test_quality_fails_when_rollup_drifts_from_raw(session, settings):
    seed_series(session, settings, [0.40] * 3)
    rollup = session.scalar(select(MinuteRollup))
    rollup.count += 5  # simulate a lost/corrupted rebuild
    session.commit()
    report = run_quality_checks(session, settings, NOW)
    check = next(c for c in report["checks"] if c["check"] == "rollup_consistency")
    assert check["status"] == "fail"


def test_quality_fails_on_high_quarantine_rate(session, settings):
    bad = [make_event(f"evt-bad-{i:04d}", value=42) for i in range(10)]
    ingest_batch(session, bad + [make_event("evt-good-999")], settings, NOW)
    report = run_quality_checks(session, settings, NOW)
    check = next(c for c in report["checks"] if c["check"] == "quarantine_rate")
    assert check["status"] == "fail"
