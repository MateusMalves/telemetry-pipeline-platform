import pytest

from app.contracts import ContractError, parse_event_time, validate_event
from tests.conftest import make_event


def reason(raw):
    with pytest.raises(ContractError) as exc:
        validate_event(raw)
    return exc.value.reason_code


def test_valid_v2_event_parses_and_normalizes_timezone():
    event = validate_event(
        make_event(event_time="2026-12-14T09:00:00-03:00")
    )
    assert event.event_time.hour == 12  # converted to UTC
    assert event.tags == {"env": "test"}


def test_v1_without_tags_is_accepted():
    raw = make_event(schema_version=1)
    del raw["tags"]
    assert validate_event(raw).tags == {}


def test_v2_requires_tags():
    raw = make_event()
    del raw["tags"]
    assert reason(raw) == "MISSING_FIELD"


def test_unknown_field_rejected_strict_contract():
    assert reason(make_event(hostname="web-1")) == "UNKNOWN_FIELD"


def test_missing_field_rejected():
    raw = make_event()
    del raw["value"]
    assert reason(raw) == "MISSING_FIELD"


def test_unsupported_schema_version():
    assert reason(make_event(schema_version=3)) == "UNSUPPORTED_SCHEMA_VERSION"


def test_unknown_metric_rejected_by_registry():
    assert reason(make_event(metric="cpu.percent")) == "UNKNOWN_METRIC"


def test_percent_instead_of_ratio_is_out_of_range():
    # The classic unit bug: 42 instead of 0.42 must not poison dashboards.
    assert reason(make_event(value=42)) == "VALUE_OUT_OF_RANGE"


def test_bool_is_not_a_number():
    assert reason(make_event(value=True)) == "INVALID_VALUE"


def test_nan_and_inf_rejected():
    assert reason(make_event(value=float("nan"))) == "INVALID_VALUE"
    assert reason(make_event(value=float("inf"))) == "INVALID_VALUE"


def test_naive_timestamp_rejected():
    assert reason(make_event(event_time="2026-12-14T12:00:00")) == (
        "INVALID_EVENT_TIME"
    )


def test_garbage_timestamp_rejected():
    with pytest.raises(ContractError):
        parse_event_time("yesterday-ish")


def test_bad_event_id_and_service_slug():
    assert reason(make_event(event_id="x")) == "INVALID_EVENT_ID"
    assert reason(make_event(service="Checkout API")) == "INVALID_FIELD"


def test_tags_must_be_string_map():
    assert reason(make_event(tags={"env": 3})) == "INVALID_TAGS"


def test_non_object_event_rejected():
    assert reason(["not", "a", "dict"]) == "INVALID_PAYLOAD"
