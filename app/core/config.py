from __future__ import annotations

import logging
from functools import lru_cache
from typing import Optional

from pydantic import SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=True,
        # Do NOT ignore extra env vars — unknown vars are silently ignored, not an error
        extra="ignore",
    )

    # -------------------------------------------------------------------------
    # Required secrets — NO defaults. Startup fails immediately if unset.
    # -------------------------------------------------------------------------
    SECRET_KEY: SecretStr
    DATABASE_URL: str          # Must be postgresql+asyncpg://...
    KAFKA_BOOTSTRAP_SERVERS: str
    REDIS_URL: str

    # -------------------------------------------------------------------------
    # Application behaviour
    # -------------------------------------------------------------------------
    ENVIRONMENT: str = "development"
    LOG_LEVEL: str = "INFO"
    SERVICE_NAME: str = "geostream-api"
    DEBUG: bool = False

    # -------------------------------------------------------------------------
    # JWT / Auth
    # -------------------------------------------------------------------------
    JWT_ALGORITHM: str = "HS256"
    ACCESS_TOKEN_EXPIRE_MINUTES: int = 15
    REFRESH_TOKEN_EXPIRE_DAYS: int = 7

    # -------------------------------------------------------------------------
    # Ingestion limits
    # -------------------------------------------------------------------------
    MAX_BATCH_SIZE: int = 1000
    MAX_EVENTS_PER_MINUTE_PER_TENANT: int = 10000

    # -------------------------------------------------------------------------
    # Event-time processing
    # -------------------------------------------------------------------------
    ALLOWED_LATENESS_SECONDS: int = 60
    MAX_LATENESS_SECONDS: int = 300

    # -------------------------------------------------------------------------
    # Database pool
    # -------------------------------------------------------------------------
    DATABASE_POOL_SIZE: int = 20
    DATABASE_POOL_MAX_OVERFLOW: int = 10
    DATABASE_POOL_TIMEOUT: float = 5.0
    DATABASE_POOL_RECYCLE: int = 1800   # recycle connections every 30 min
    DATABASE_STATEMENT_TIMEOUT_MS: int = 30000  # 30 s max query time

    # -------------------------------------------------------------------------
    # Redis
    # -------------------------------------------------------------------------
    REDIS_MAX_CONNECTIONS: int = 50
    REDIS_SOCKET_TIMEOUT: float = 3.0
    REDIS_CONNECT_TIMEOUT: float = 3.0

    # -------------------------------------------------------------------------
    # Observability
    # -------------------------------------------------------------------------
    OTEL_EXPORTER_OTLP_ENDPOINT: Optional[str] = None
    OTEL_SERVICE_VERSION: str = "0.1.0"
    PROMETHEUS_PORT: int = 9090

    # -------------------------------------------------------------------------
    # Replay / job management
    # -------------------------------------------------------------------------
    STUCK_JOB_TIMEOUT_SECONDS: int = 300
    STUCK_JOB_POLL_INTERVAL_SECONDS: int = 60

    # -------------------------------------------------------------------------
    # Data retention (days)
    # -------------------------------------------------------------------------
    LOCATION_EVENT_RETENTION_DAYS: int = 90
    AGGREGATION_RETENTION_DAYS: int = 365
    DEDUP_RECORD_RETENTION_DAYS: int = 30
    REPLAY_JOB_RETENTION_DAYS: int = 30
    AUDIT_LOG_RETENTION_DAYS: int = 730

    # -------------------------------------------------------------------------
    # Validators
    # -------------------------------------------------------------------------

    @field_validator("SECRET_KEY")
    @classmethod
    def validate_secret_key(cls, v: SecretStr) -> SecretStr:
        # HS256 requires ≥ 256 bits (32 bytes) for cryptographic security.
        if len(v.get_secret_value()) < 32:
            raise ValueError(
                "SECRET_KEY must be at least 32 characters for HS256 security. "
                "Generate one with: python -c \"import secrets; print(secrets.token_hex(32))\""
            )
        return v

    @field_validator("DATABASE_URL")
    @classmethod
    def validate_database_url(cls, v: str) -> str:
        if not v.startswith("postgresql+asyncpg://"):
            raise ValueError(
                "DATABASE_URL must use the postgresql+asyncpg:// scheme. "
                f"Received prefix: {v[:30]!r}. "
                "Example: postgresql+asyncpg://user:pass@host:5432/dbname"
            )
        return v

    @field_validator("LOG_LEVEL")
    @classmethod
    def validate_log_level(cls, v: str) -> str:
        valid = {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}
        upper = v.upper()
        if upper not in valid:
            raise ValueError(f"LOG_LEVEL must be one of {valid}, got {v!r}")
        return upper

    @field_validator("ENVIRONMENT")
    @classmethod
    def validate_environment(cls, v: str) -> str:
        valid = {"development", "testing", "staging", "production"}
        lower = v.lower()
        if lower not in valid:
            raise ValueError(f"ENVIRONMENT must be one of {valid}, got {v!r}")
        return lower

    @field_validator("JWT_ALGORITHM")
    @classmethod
    def validate_jwt_algorithm(cls, v: str) -> str:
        # Only symmetric algorithms accepted. RS256 would need separate key config.
        allowed = {"HS256", "HS384", "HS512"}
        if v not in allowed:
            raise ValueError(f"JWT_ALGORITHM must be one of {allowed}")
        return v

    # -------------------------------------------------------------------------
    # Computed properties
    # -------------------------------------------------------------------------

    @property
    def is_production(self) -> bool:
        return self.ENVIRONMENT == "production"

    @property
    def is_testing(self) -> bool:
        return self.ENVIRONMENT == "testing"

    @property
    def sync_database_url(self) -> str:
        """Synchronous URL for Alembic migrations (uses psycopg2)."""
        return self.DATABASE_URL.replace(
            "postgresql+asyncpg://", "postgresql+psycopg2://"
        )

    @property
    def log_level_int(self) -> int:
        return logging.getLevelName(self.LOG_LEVEL)


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached Settings instance. Fails fast if required vars are missing."""
    return Settings()
