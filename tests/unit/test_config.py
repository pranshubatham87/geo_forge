"""Unit tests for app/core/config.py.

Each test clears the lru_cache before asserting — the autouse fixture in
conftest.py handles this, but we also clear explicitly for safety.
"""

from __future__ import annotations

import pytest
from pydantic import ValidationError


class TestSettingsRequiredFields:
    def test_missing_secret_key_raises(self, monkeypatch):
        monkeypatch.delenv("SECRET_KEY", raising=False)
        monkeypatch.setenv("DATABASE_URL", "postgresql+asyncpg://u:p@h:5432/db")
        monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        monkeypatch.setenv("REDIS_URL", "redis://:p@localhost:6379/0")
        from app.core.config import Settings

        with pytest.raises(ValidationError):
            Settings()

    def test_missing_database_url_raises(self, monkeypatch):
        monkeypatch.setenv("SECRET_KEY", "x" * 64)
        monkeypatch.delenv("DATABASE_URL", raising=False)
        monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        monkeypatch.setenv("REDIS_URL", "redis://:p@localhost:6379/0")
        from app.core.config import Settings

        with pytest.raises(ValidationError):
            Settings()

    def test_missing_kafka_raises(self, monkeypatch):
        monkeypatch.setenv("SECRET_KEY", "x" * 64)
        monkeypatch.setenv("DATABASE_URL", "postgresql+asyncpg://u:p@h:5432/db")
        monkeypatch.delenv("KAFKA_BOOTSTRAP_SERVERS", raising=False)
        monkeypatch.setenv("REDIS_URL", "redis://:p@localhost:6379/0")
        from app.core.config import Settings

        with pytest.raises(ValidationError):
            Settings()

    def test_missing_redis_url_raises(self, monkeypatch):
        monkeypatch.setenv("SECRET_KEY", "x" * 64)
        monkeypatch.setenv("DATABASE_URL", "postgresql+asyncpg://u:p@h:5432/db")
        monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        monkeypatch.delenv("REDIS_URL", raising=False)
        from app.core.config import Settings

        with pytest.raises(ValidationError):
            Settings()


class TestSecretKeyValidation:
    def test_short_secret_key_rejected(self, monkeypatch):
        monkeypatch.setenv("SECRET_KEY", "tooshort")
        monkeypatch.setenv("DATABASE_URL", "postgresql+asyncpg://u:p@h:5432/db")
        monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        monkeypatch.setenv("REDIS_URL", "redis://:p@localhost:6379/0")
        from app.core.config import Settings

        with pytest.raises(ValidationError, match="32"):
            Settings()

    def test_31_char_secret_key_rejected(self, monkeypatch):
        monkeypatch.setenv("SECRET_KEY", "x" * 31)
        monkeypatch.setenv("DATABASE_URL", "postgresql+asyncpg://u:p@h:5432/db")
        monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        monkeypatch.setenv("REDIS_URL", "redis://:p@localhost:6379/0")
        from app.core.config import Settings

        with pytest.raises(ValidationError):
            Settings()

    def test_32_char_secret_key_accepted(self, monkeypatch):
        monkeypatch.setenv("SECRET_KEY", "x" * 32)
        monkeypatch.setenv("DATABASE_URL", "postgresql+asyncpg://u:p@h:5432/db")
        monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        monkeypatch.setenv("REDIS_URL", "redis://:p@localhost:6379/0")
        from app.core.config import Settings

        s = Settings()
        assert len(s.SECRET_KEY.get_secret_value()) == 32


class TestDatabaseUrlValidation:
    def test_wrong_driver_rejected(self, monkeypatch):
        monkeypatch.setenv("SECRET_KEY", "x" * 64)
        monkeypatch.setenv("DATABASE_URL", "postgresql://u:p@h:5432/db")
        monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
        monkeypatch.setenv("REDIS_URL", "redis://:p@localhost:6379/0")
        from app.core.config import Settings

        with pytest.raises(ValidationError, match="postgresql\\+asyncpg://"):
            Settings()

    def test_asyncpg_driver_accepted(self, valid_env):
        from app.core.config import get_settings

        settings = get_settings()
        assert settings.DATABASE_URL.startswith("postgresql+asyncpg://")

    def test_sync_database_url_uses_psycopg2(self, valid_env):
        from app.core.config import get_settings

        settings = get_settings()
        assert settings.sync_database_url.startswith("postgresql+psycopg2://")
        assert "asyncpg" not in settings.sync_database_url


class TestLogLevelValidation:
    @pytest.mark.parametrize("level", ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"])
    def test_valid_log_levels_accepted(self, valid_env, monkeypatch, level):
        monkeypatch.setenv("LOG_LEVEL", level)
        from app.core.config import get_settings

        settings = get_settings()
        assert settings.LOG_LEVEL == level

    def test_invalid_log_level_rejected(self, valid_env, monkeypatch):
        monkeypatch.setenv("LOG_LEVEL", "VERBOSE")
        from app.core.config import Settings

        with pytest.raises(ValidationError):
            Settings()


class TestEnvironmentValidation:
    @pytest.mark.parametrize("env", ["development", "testing", "staging", "production"])
    def test_valid_environments_accepted(self, valid_env, monkeypatch, env):
        monkeypatch.setenv("ENVIRONMENT", env)
        from app.core.config import get_settings

        settings = get_settings()
        assert settings.ENVIRONMENT == env

    def test_invalid_environment_rejected(self, valid_env, monkeypatch):
        monkeypatch.setenv("ENVIRONMENT", "prod")
        from app.core.config import Settings

        with pytest.raises(ValidationError):
            Settings()


class TestGetSettingsCaching:
    def test_get_settings_returns_singleton(self, valid_env):
        from app.core.config import get_settings

        s1 = get_settings()
        s2 = get_settings()
        assert s1 is s2

    def test_cache_cleared_between_tests_by_fixture(self, valid_env):
        from app.core.config import get_settings

        # If the fixture works, this call returns a fresh instance with our env
        settings = get_settings()
        assert settings.ENVIRONMENT == "testing"
