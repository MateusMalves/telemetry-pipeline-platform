from __future__ import annotations

import os
from dataclasses import dataclass

DEV_API_KEY = "dev-only-change-me"


@dataclass(frozen=True)
class Settings:
    database_url: str = "sqlite:///./telemetry.db"
    api_key: str = DEV_API_KEY
    environment: str = "development"
    # Event-time semantics
    allowed_lateness_seconds: int = 900  # 15 min behind the source watermark
    max_future_skew_seconds: int = 300  # producer clock may be 5 min ahead
    max_batch_size: int = 1000
    # Rate limiting (requests per API key per fixed minute window)
    rate_limit_per_minute: int = 600
    redis_url: str | None = None
    # Data quality
    expected_sources: tuple[str, ...] = ()
    freshness_sla_seconds: int = 600
    max_quarantine_rate: float = 0.05
    # Anomaly detection (robust z-score over previous minute buckets)
    anomaly_window: int = 20
    anomaly_min_samples: int = 8
    anomaly_z_threshold: float = 3.5

    def validate(self) -> None:
        if self.environment == "production" and self.api_key == DEV_API_KEY:
            raise RuntimeError(
                "API_KEY must be set to a real secret in production"
            )
        if self.allowed_lateness_seconds < 0:
            raise RuntimeError("ALLOWED_LATENESS_SECONDS must be >= 0")
        if self.max_batch_size < 1:
            raise RuntimeError("MAX_BATCH_SIZE must be >= 1")

    @classmethod
    def from_env(cls) -> Settings:
        sources = tuple(
            s.strip()
            for s in os.getenv("EXPECTED_SOURCES", "").split(",")
            if s.strip()
        )
        settings = cls(
            database_url=os.getenv("DATABASE_URL", cls.database_url),
            api_key=os.getenv("API_KEY", DEV_API_KEY),
            environment=os.getenv("ENVIRONMENT", "development"),
            allowed_lateness_seconds=int(
                os.getenv("ALLOWED_LATENESS_SECONDS", "900")
            ),
            max_future_skew_seconds=int(
                os.getenv("MAX_FUTURE_SKEW_SECONDS", "300")
            ),
            max_batch_size=int(os.getenv("MAX_BATCH_SIZE", "1000")),
            rate_limit_per_minute=int(
                os.getenv("RATE_LIMIT_PER_MINUTE", "600")
            ),
            redis_url=os.getenv("REDIS_URL") or None,
            expected_sources=sources,
            freshness_sla_seconds=int(os.getenv("FRESHNESS_SLA_SECONDS", "600")),
        )
        settings.validate()
        return settings
