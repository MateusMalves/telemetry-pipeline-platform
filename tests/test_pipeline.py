from datetime import timedelta

from sqlalchemy import func, select

from app.models import MinuteRollup, QuarantineEvent, RawEvent, SourceWatermark
from app.pipeline import backfill, ingest_batch, minute_bucket
from tests.conftest import NOW, make_event


def ingest(session, settings, events, now=NOW):
    return ingest_batch(session, events, settings, now)


def test_batch_partial_success_quarantines_only_the_bad_event(session, settings):
    report = ingest(
        session,
        settings,
        [make_event("evt-good-001"), make_event("evt-bad-0001", value=42)],
    )
    assert report["accepted"] == 1
    assert report["quarantined"] == 1
    row = session.scalar(select(QuarantineEvent))
    assert row.reason_code == "VALUE_OUT_OF_RANGE"
    assert row.status == "open"


def test_redelivery_is_duplicate_and_never_double_counts(session, settings):
    event = make_event()
    assert ingest(session, settings, [event])["accepted"] == 1
    assert ingest(session, settings, [event])["duplicates"] == 1
    rollup = session.scalar(select(MinuteRollup))
    assert rollup.count == 1
    assert session.scalar(select(func.count()).select_from(RawEvent)) == 1


def test_duplicate_inside_same_batch(session, settings):
    event = make_event()
    report = ingest(session, settings, [event, dict(event)])
    assert report["accepted"] == 1
    assert report["duplicates"] == 1


def test_quarantined_redelivery_does_not_pile_up(session, settings):
    bad = make_event("evt-bad-0002", value=42)
    ingest(session, settings, [bad])
    report = ingest(session, settings, [bad])
    assert report["duplicates"] == 1
    assert session.scalar(select(func.count()).select_from(QuarantineEvent)) == 1


def test_out_of_order_within_lateness_updates_rollup(session, settings):
    ingest(session, settings, [make_event("evt-now-0001", minutes_ago=0)])
    # 10 minutes late, allowed lateness is 15: accepted, bucket rebuilt.
    report = ingest(
        session, settings, [make_event("evt-late-001", minutes_ago=10, value=0.6)]
    )
    assert report["accepted"] == 1
    bucket = minute_bucket(NOW - timedelta(minutes=10))
    rollup = session.scalar(
        select(MinuteRollup).where(MinuteRollup.bucket_start == bucket)
    )
    assert rollup.count == 1
    assert rollup.avg_value == 0.6


def test_late_beyond_watermark_is_quarantined(session, settings):
    ingest(session, settings, [make_event("evt-now-0002", minutes_ago=0)])
    report = ingest(
        session, settings, [make_event("evt-old-0001", minutes_ago=60)]
    )
    assert report["quarantined"] == 1
    assert report["results"][0]["reason_code"] == "LATE_BEYOND_WATERMARK"


def test_watermark_is_per_source(session, settings):
    ingest(session, settings, [make_event("evt-now-0003", minutes_ago=0)])
    # Another source has no watermark yet: its old event is not "late".
    report = ingest(
        session,
        settings,
        [make_event("evt-old-0002", minutes_ago=60, source="search-agent")],
    )
    assert report["accepted"] == 1


def test_future_event_beyond_clock_skew_quarantined(session, settings):
    future = make_event("evt-future-1", minutes_ago=-30)
    report = ingest(session, settings, [future])
    assert report["results"][0]["reason_code"] == "FUTURE_EVENT"


def test_watermark_advances_to_max_event_time(session, settings):
    ingest(
        session,
        settings,
        [make_event("evt-a-000001", minutes_ago=5), make_event("evt-b-000001")],
    )
    watermark = session.get(SourceWatermark, "checkout-agent")
    assert watermark.watermark == NOW


def test_rollup_aggregates_count_sum_min_max_avg(session, settings):
    events = [
        make_event(f"evt-agg-{i:04d}", value=v)
        for i, v in enumerate([0.2, 0.4, 0.6])
    ]
    ingest(session, settings, events)
    rollup = session.scalar(select(MinuteRollup))
    assert rollup.count == 3
    assert rollup.min_value == 0.2
    assert rollup.max_value == 0.6
    assert abs(rollup.avg_value - 0.4) < 1e-9
    assert abs(rollup.sum_value - 1.2) < 1e-9


def test_backfill_is_idempotent(session, settings):
    events = [
        make_event(f"evt-bf-{i:04d}", minutes_ago=i, value=0.3 + i / 100)
        for i in range(10)
    ]
    ingest(session, settings, events)
    before = [
        (r.bucket_start, r.count, r.avg_value)
        for r in session.scalars(select(MinuteRollup)).all()
    ]
    start, end = NOW - timedelta(hours=1), NOW + timedelta(minutes=1)
    first = backfill(session, start, end, settings, NOW)
    second = backfill(session, start, end, settings, NOW)
    after = [
        (r.bucket_start, r.count, r.avg_value)
        for r in session.scalars(select(MinuteRollup)).all()
    ]
    assert first["buckets_rebuilt"] == second["buckets_rebuilt"] == 10
    assert sorted(before) == sorted(after)
