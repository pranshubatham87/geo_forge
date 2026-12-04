from __future__ import annotations

import uuid
from typing import Any

from fastapi import FastAPI, HTTPException, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel

# ---------------------------------------------------------------------------
# Standard error response schema
# ---------------------------------------------------------------------------


class ErrorDetail(BaseModel):
    code: str
    message: str
    request_id: str
    details: dict[str, Any] | None = None


class ErrorResponse(BaseModel):
    error: ErrorDetail


def _make_error_response(
    code: str,
    message: str,
    request_id: str,
    status_code: int,
    details: dict[str, Any] | None = None,
) -> JSONResponse:
    body = ErrorResponse(
        error=ErrorDetail(
            code=code,
            message=message,
            request_id=request_id,
            details=details,
        )
    )
    return JSONResponse(
        status_code=status_code,
        content=body.model_dump(exclude_none=True),
    )


def _get_request_id(request: Request) -> str:
    return request.state.request_id if hasattr(request.state, "request_id") else str(uuid.uuid4())


# ---------------------------------------------------------------------------
# Domain exceptions
# ---------------------------------------------------------------------------


class GeoStreamError(Exception):
    """Base class for all application errors."""

    status_code: int = status.HTTP_500_INTERNAL_SERVER_ERROR
    code: str = "INTERNAL_ERROR"

    def __init__(self, message: str, details: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.details = details


class NotFoundError(GeoStreamError):
    status_code = status.HTTP_404_NOT_FOUND
    code = "NOT_FOUND"


class ForbiddenError(GeoStreamError):
    status_code = status.HTTP_403_FORBIDDEN
    code = "FORBIDDEN"


class ConflictError(GeoStreamError):
    status_code = status.HTTP_409_CONFLICT
    code = "CONFLICT"


class ValidationError(GeoStreamError):
    status_code = 422  # HTTP 422 Unprocessable Content
    code = "VALIDATION_ERROR"


class ServiceUnavailableError(GeoStreamError):
    status_code = status.HTTP_503_SERVICE_UNAVAILABLE
    code = "SERVICE_UNAVAILABLE"


class InvalidGeometryError(ValidationError):
    code = "INVALID_GEOMETRY"


class DuplicateEventError(ConflictError):
    code = "DUPLICATE_EVENT"


class BatchTooLargeError(ValidationError):
    code = "BATCH_TOO_LARGE"


class StreamNotFoundError(NotFoundError):
    code = "STREAM_NOT_FOUND"


class ReplayJobNotFoundError(NotFoundError):
    code = "REPLAY_JOB_NOT_FOUND"


class DeviceNotFoundError(NotFoundError):
    code = "DEVICE_NOT_FOUND"


class GeofenceNotFoundError(NotFoundError):
    code = "GEOFENCE_NOT_FOUND"


class RateLimitExceededError(GeoStreamError):
    status_code = status.HTTP_429_TOO_MANY_REQUESTS
    code = "RATE_LIMIT_EXCEEDED"


# ---------------------------------------------------------------------------
# Exception handlers — registered at application startup
# ---------------------------------------------------------------------------


async def geostream_exception_handler(request: Request, exc: GeoStreamError) -> JSONResponse:
    return _make_error_response(
        code=exc.code,
        message=exc.message,
        request_id=_get_request_id(request),
        status_code=exc.status_code,
        details=exc.details,
    )


async def validation_exception_handler(
    request: Request, exc: RequestValidationError
) -> JSONResponse:
    # Flatten Pydantic validation errors into a single readable message.
    # Do NOT expose internal field paths that could reveal schema structure.
    errors = []
    for err in exc.errors():
        loc = " -> ".join(str(p) for p in err["loc"] if p != "body")
        errors.append(f"{loc}: {err['msg']}" if loc else err["msg"])

    return _make_error_response(
        code="INVALID_REQUEST",
        message="Request validation failed",
        request_id=_get_request_id(request),
        status_code=422,  # HTTP 422 Unprocessable Content
        details={"errors": errors},
    )


async def http_exception_handler(request: Request, exc: HTTPException) -> JSONResponse:
    # HTTPBearer(auto_error=True) raises 403 "Not authenticated" when the
    # Authorization header is absent.  Convert that to 401 so clients get the
    # correct status code for missing credentials.
    if exc.status_code == 403 and exc.detail == "Not authenticated":
        return JSONResponse(
            status_code=401,
            content={"detail": "Bearer token required."},
        )
    return JSONResponse(
        status_code=exc.status_code,
        content={"detail": exc.detail},
    )


async def unhandled_exception_handler(request: Request, exc: Exception) -> JSONResponse:
    from app.core.logging import get_logger

    logger = get_logger(__name__)
    logger.error(
        "unhandled_exception",
        exc_type=type(exc).__name__,
        request_id=_get_request_id(request),
        exc_info=True,
    )
    # Never expose exc details to the caller
    return _make_error_response(
        code="INTERNAL_ERROR",
        message="An internal error occurred. Please try again or contact support.",
        request_id=_get_request_id(request),
        status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
    )


def register_exception_handlers(app: FastAPI) -> None:
    app.add_exception_handler(GeoStreamError, geostream_exception_handler)  # type: ignore[arg-type]
    app.add_exception_handler(RequestValidationError, validation_exception_handler)  # type: ignore[arg-type]
    app.add_exception_handler(HTTPException, http_exception_handler)  # type: ignore[arg-type]
    app.add_exception_handler(Exception, unhandled_exception_handler)
