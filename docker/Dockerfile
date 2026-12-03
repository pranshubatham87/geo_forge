# GeoStream API — multi-stage Dockerfile
#
# Stage 1 (builder): install Python dependencies into /root/.local
# Stage 2 (runtime): copy only the installed packages and application code
#
# Security:
#   - Non-root runtime user (uid/gid 1001)
#   - No development files in production image
#   - No hardcoded secrets
#   - Exec-form CMD for correct signal handling (SIGTERM → graceful shutdown)
#   - python:3.12-slim base (smaller attack surface)

# ── Stage 1: builder ──────────────────────────────────────────────────────────
FROM python:3.12-slim AS builder

WORKDIR /build

# Install build dependencies for packages with C extensions (asyncpg, shapely, etc.)
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    libpq-dev \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir --user -r requirements.txt

# ── Stage 2: runtime ──────────────────────────────────────────────────────────
FROM python:3.12-slim AS runtime

# Install runtime system libraries only (not build tools)
RUN apt-get update && apt-get install -y --no-install-recommends \
    libpq5 \
    && rm -rf /var/lib/apt/lists/*

# Non-root user
RUN groupadd --gid 1001 geostream \
    && useradd --uid 1001 --gid geostream --no-create-home --shell /bin/false geostream

WORKDIR /app

# Copy installed packages from builder
COPY --from=builder /root/.local /home/geostream/.local

# Copy application code (no dev files, no tests)
COPY app/ ./app/

# Alembic migrations are run by the separate migrate service
COPY alembic.ini ./
COPY alembic/ ./alembic/

RUN chown -R geostream:geostream /app

USER geostream

ENV PATH=/home/geostream/.local/bin:$PATH \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

HEALTHCHECK --interval=30s --timeout=10s --start-period=60s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8000/health')" || exit 1

EXPOSE 8000

# Exec form: uvicorn receives SIGTERM directly (not via shell)
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]
