from __future__ import annotations

from collections.abc import AsyncGenerator
from typing import Optional

from sqlalchemy import event, text
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from app.core.logging import get_logger

logger = get_logger(__name__)

# Module-level singletons — initialised in app lifespan, never at import time.
_engine: Optional[AsyncEngine] = None
_session_factory: Optional[async_sessionmaker[AsyncSession]] = None


def init_engine(
    database_url: str,
    pool_size: int = 20,
    max_overflow: int = 10,
    pool_timeout: float = 5.0,
    pool_recycle: int = 1800,
    statement_timeout_ms: int = 30000,
    echo: bool = False,
) -> AsyncEngine:
    """
    Create and configure the async SQLAlchemy engine.
    Called once from the app lifespan; never called at module import time.
    """
    global _engine, _session_factory

    connect_args: dict = {
        # asyncpg: set a per-connection statement timeout via server parameters
        "server_settings": {
            "statement_timeout": str(statement_timeout_ms),
            "application_name": "geostream-api",
        }
    }

    _engine = create_async_engine(
        database_url,
        pool_size=pool_size,
        max_overflow=max_overflow,
        pool_timeout=pool_timeout,
        pool_recycle=pool_recycle,
        pool_pre_ping=True,  # verify connections before use
        echo=echo,
        connect_args=connect_args,
    )

    _session_factory = async_sessionmaker(
        _engine,
        class_=AsyncSession,
        expire_on_commit=False,  # keep ORM objects usable after commit
        autoflush=False,
        autocommit=False,
    )

    logger.info("database_engine_initialized", pool_size=pool_size)
    return _engine


async def close_engine() -> None:
    """Dispose the engine and all pooled connections. Called from lifespan teardown."""
    global _engine, _session_factory
    if _engine is not None:
        await _engine.dispose()
        logger.info("database_engine_disposed")
        _engine = None
        _session_factory = None


async def get_db() -> AsyncGenerator[AsyncSession, None]:
    """
    FastAPI dependency that yields a database session.

    Usage:
        async def my_route(db: AsyncSession = Depends(get_db)):
            ...

    The session is automatically closed after the request completes.
    Transaction management is the caller's responsibility.
    """
    if _session_factory is None:
        raise RuntimeError(
            "Database engine has not been initialized. "
            "Ensure init_engine() is called in the app lifespan."
        )
    async with _session_factory() as session:
        try:
            yield session
        except Exception:
            await session.rollback()
            raise
        finally:
            await session.close()


async def check_database_health() -> bool:
    """
    Lightweight health check: open a connection and execute SELECT 1.
    Returns True if healthy, False if not.
    Does NOT raise — callers interpret the bool.
    """
    if _engine is None:
        return False
    try:
        async with _engine.connect() as conn:
            await conn.execute(text("SELECT 1"))
        return True
    except Exception as exc:
        logger.warning("database_health_check_failed", error=str(exc))
        return False


def get_engine() -> Optional[AsyncEngine]:
    return _engine


def get_session_factory() -> async_sessionmaker[AsyncSession]:
    """Return the session factory for use outside FastAPI (e.g., Kafka workers)."""
    if _session_factory is None:
        raise RuntimeError(
            "Database engine has not been initialized. "
            "Ensure init_engine() is called in the app lifespan."
        )
    return _session_factory
