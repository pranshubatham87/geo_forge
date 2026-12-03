from __future__ import annotations

from typing import Generic, Optional, TypeVar

from pydantic import BaseModel, Field

T = TypeVar("T")


class CursorPage(BaseModel, Generic[T]):
    """
    Cursor-based pagination envelope.

    `next_cursor` is an opaque string the client passes as `?cursor=` on the
    next request. None means there are no more pages.
    """
    items: list[T]
    next_cursor: Optional[str] = None
    total: Optional[int] = None


class PaginationParams(BaseModel):
    """Common query-parameter model for paginated list endpoints."""
    cursor: Optional[str] = None
    limit: int = Field(default=50, ge=1, le=1000)
