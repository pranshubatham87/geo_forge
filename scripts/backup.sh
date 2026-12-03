#!/usr/bin/env bash
# GeoStream PostgreSQL backup script.
#
# Creates a compressed pg_dump, retains the last KEEP_DAYS days of backups,
# and exits non-zero on any failure.
#
# Required environment variables (set in .env.prod or export before calling):
#   POSTGRES_USER      — database user
#   POSTGRES_PASSWORD  — database password
#   POSTGRES_DB        — database name
#   POSTGRES_HOST      — host (default: postgres)
#   POSTGRES_PORT      — port (default: 5432)
#   BACKUP_DIR         — destination directory (default: /backups/postgres)
#   KEEP_DAYS          — days to retain (default: 7)
#
# Usage (cron example, runs at 03:00 daily):
#   0 3 * * * /app/scripts/backup.sh >> /var/log/geostream-backup.log 2>&1

set -euo pipefail

POSTGRES_HOST="${POSTGRES_HOST:-postgres}"
POSTGRES_PORT="${POSTGRES_PORT:-5432}"
BACKUP_DIR="${BACKUP_DIR:-/backups/postgres}"
KEEP_DAYS="${KEEP_DAYS:-7}"

TIMESTAMP="$(date +%Y%m%dT%H%M%SZ)"
FILENAME="${BACKUP_DIR}/geostream_${TIMESTAMP}.dump.gz"

echo "[$(date -u +%Y-%m-%dT%H:%M:%SZ)] Starting backup → ${FILENAME}"

mkdir -p "${BACKUP_DIR}"

# PGPASSWORD is read by pg_dump automatically
export PGPASSWORD="${POSTGRES_PASSWORD}"

pg_dump \
  --host="${POSTGRES_HOST}" \
  --port="${POSTGRES_PORT}" \
  --username="${POSTGRES_USER}" \
  --dbname="${POSTGRES_DB}" \
  --format=custom \
  --no-acl \
  --no-owner \
  | gzip > "${FILENAME}"

SIZE="$(du -sh "${FILENAME}" | cut -f1)"
echo "[$(date -u +%Y-%m-%dT%H:%M:%SZ)] Backup complete: ${FILENAME} (${SIZE})"

# Rotate: delete backups older than KEEP_DAYS
find "${BACKUP_DIR}" -name "geostream_*.dump.gz" -mtime "+${KEEP_DAYS}" -delete
echo "[$(date -u +%Y-%m-%dT%H:%M:%SZ)] Rotated backups older than ${KEEP_DAYS} days"
