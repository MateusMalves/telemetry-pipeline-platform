"""Versioned schema contracts for telemetry events.

Validation is deliberately manual (not a single Pydantic model for the whole
batch): a batch must partially succeed. Each event is validated on its own;
failures go to quarantine with a stable, machine-readable reason code instead
of rejecting the other 999 events in the batch.
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass
from datetime import UTC, datetime

SUPPORTED_SCHEMA_VERSIONS = (1, 2)
ALLOWED_FIELDS = {
    "event_id",
    "source",
    "service",
    "metric",
    "value",
    "event_time",
    "schema_version",
    "tags",
}
REQUIRED_FIELDS = {
    "event_id",
    "source",
    "service",
    "metric",
    "value",
    "event_time",
    "schema_version",
}

# Metric registry: the platform contract. A metric that is not registered
# here is rejected, so producers cannot silently invent names/units and
# poison dashboards. Ranges catch unit mistakes (e.g. percent vs ratio).
METRIC_REGISTRY: dict[str, dict] = {
    "cpu.utilization": {"unit": "ratio", "min": 0.0, "max": 1.0},
    "memory.utilization": {"unit": "ratio", "min": 0.0, "max": 1.0},
    "error.rate": {"unit": "ratio", "min": 0.0, "max": 1.0},
    "http.request.duration_ms": {"unit": "ms", "min": 0.0, "max": 600_000.0},
    "db.query.duration_ms": {"unit": "ms", "min": 0.0, "max": 600_000.0},
    "gc.pause_ms": {"unit": "ms", "min": 0.0, "max": 60_000.0},
    "http.requests": {"unit": "count", "min": 0.0, "max": 10_000_000.0},
    "queue.depth": {"unit": "count", "min": 0.0, "max": 10_000_000.0},
}

_EVENT_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{7,127}$")
_SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,127}$")


class ContractError(ValueError):
    def __init__(self, reason_code: str, detail: str):
        super().__init__(detail)
        self.reason_code = reason_code
        self.detail = detail


@dataclass(frozen=True)
class ParsedEvent:
    event_id: str
    source: str
    service: str
    metric: str
    value: float
    event_time: datetime  # naive UTC
    schema_version: int
    tags: dict


def parse_event_time(raw: object) -> datetime:
    """ISO-8601 with an explicit timezone, normalized to naive UTC.

    Naive timestamps are rejected: without an offset the event-time ordering
    (and therefore watermark/lateness) is meaningless across regions.
    """
    if not isinstance(raw, str):
        raise ContractError("INVALID_EVENT_TIME", "event_time must be ISO-8601")
    text = raw.strip()
    if text.endswith(("Z", "z")):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        raise ContractError(
            "INVALID_EVENT_TIME", f"event_time is not ISO-8601: {raw!r}"
        ) from None
    if parsed.tzinfo is None:
        raise ContractError(
            "INVALID_EVENT_TIME", "event_time must carry a timezone offset"
        )
    return parsed.astimezone(UTC).replace(tzinfo=None)


def validate_event(raw: object) -> ParsedEvent:
    if not isinstance(raw, dict):
        raise ContractError("INVALID_PAYLOAD", "event must be a JSON object")

    unknown = set(raw) - ALLOWED_FIELDS
    if unknown:
        raise ContractError(
            "UNKNOWN_FIELD", f"unknown field(s): {', '.join(sorted(unknown))}"
        )
    missing = REQUIRED_FIELDS - set(raw)
    if missing:
        raise ContractError(
            "MISSING_FIELD", f"missing field(s): {', '.join(sorted(missing))}"
        )

    version = raw["schema_version"]
    if version not in SUPPORTED_SCHEMA_VERSIONS or isinstance(version, bool):
        raise ContractError(
            "UNSUPPORTED_SCHEMA_VERSION",
            f"schema_version must be one of {SUPPORTED_SCHEMA_VERSIONS}",
        )

    event_id = raw["event_id"]
    if not isinstance(event_id, str) or not _EVENT_ID_RE.match(event_id):
        raise ContractError(
            "INVALID_EVENT_ID", "event_id must be 8-128 chars [A-Za-z0-9._-]"
        )

    for field_name in ("source", "service"):
        value = raw[field_name]
        if not isinstance(value, str) or not _SLUG_RE.match(value):
            raise ContractError(
                "INVALID_FIELD", f"{field_name} must be a lowercase slug"
            )

    metric = raw["metric"]
    if metric not in METRIC_REGISTRY:
        raise ContractError(
            "UNKNOWN_METRIC", f"metric is not in the registry: {metric!r}"
        )

    value = raw["value"]
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ContractError("INVALID_VALUE", "value must be a number")
    value = float(value)
    if not math.isfinite(value):
        raise ContractError("INVALID_VALUE", "value must be finite")
    spec = METRIC_REGISTRY[metric]
    if value < spec["min"] or value > spec["max"]:
        raise ContractError(
            "VALUE_OUT_OF_RANGE",
            f"{metric}={value} outside [{spec['min']}, {spec['max']}] "
            f"({spec['unit']})",
        )

    tags = raw.get("tags", {})
    if version == 2 and "tags" not in raw:
        raise ContractError(
            "MISSING_FIELD", "schema_version 2 requires tags (may be empty)"
        )
    if not isinstance(tags, dict) or len(tags) > 10:
        raise ContractError("INVALID_TAGS", "tags must be an object, max 10")
    for key, tag_value in tags.items():
        if not isinstance(key, str) or not isinstance(tag_value, str):
            raise ContractError("INVALID_TAGS", "tag keys/values must be strings")
        if len(key) > 64 or len(tag_value) > 128:
            raise ContractError("INVALID_TAGS", "tag key/value too long")

    return ParsedEvent(
        event_id=event_id,
        source=raw["source"],
        service=raw["service"],
        metric=metric,
        value=value,
        event_time=parse_event_time(raw["event_time"]),
        schema_version=version,
        tags=dict(tags),
    )
