# syntax=docker/dockerfile:1.7
FROM python:3.12.9-slim-bookworm AS base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

RUN apt-get update && apt-get install -y --no-install-recommends \
    libgeos-dev \
    libproj-dev \
    libgdal-dev \
    curl \
    && rm -rf /var/lib/apt/lists/*

# ---- builder ----
FROM base AS builder

WORKDIR /build

COPY requirements.txt .
RUN pip install --prefix=/install -r requirements.txt


# ---- final ----
FROM base AS final

# Non-root user
RUN groupadd --gid 1001 geostream \
    && useradd --uid 1001 --gid geostream --shell /bin/bash --create-home geostream

WORKDIR /app

COPY --from=builder /install /usr/local
COPY --chown=geostream:geostream . /app

USER geostream

EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD curl -f http://localhost:8000/health/live || exit 1

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "2"]
