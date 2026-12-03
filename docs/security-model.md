# GeoStream Security Model

## Threat Model

GeoStream processes sensitive location data for thousands of devices. The primary threats are:

1. **Unauthorized access to another tenant's location data** (tenant isolation breach).
2. **Unauthorized device tracking** (device impersonation; reading another tenant's device data).
3. **Data injection** (submitting events on behalf of devices the caller does not own).
4. **Replay attacks** (reusing valid credentials or tokens).
5. **Denial of service** (overwhelming the ingestion API).
6. **Information disclosure** (stack traces, internal IPs, raw location in logs).
7. **Privilege escalation** (a device-role caller performing admin operations).

---

## Authentication Model

### Principals

| Principal | Authentication Method | Token Type | Lifetime |
|---|---|---|---|
| Human user (admin/operator) | Password + Argon2id hash | JWT (access + refresh) | 15 min access / 7 days refresh |
| Service / Device SDK | API key → JWT exchange | JWT access token | 15 min |
| Internal worker ↔ service | Service account JWT (env-injected) | JWT | 1 hour (auto-renew) |

### JWT Claims Structure

```json
{
  "sub": "user-uuid",
  "tenant_id": "tenant-uuid",
  "role": "admin | operator | device_writer | read_only",
  "jti": "token-uuid",
  "iat": 1234567890,
  "exp": 1234568790
}
```

`jti` (JWT ID) is used for token revocation. Revoked JTIs are stored in Redis with TTL = token remaining lifetime. On every authenticated request, `jti` is checked against the revocation set.

### Password Hashing

Argon2id (via `argon2-cffi`). Parameters: `time_cost=3, memory_cost=65536, parallelism=4`.

Bcrypt is not used because Argon2id provides better resistance to GPU/ASIC attacks.

### Refresh Token Rotation

Each refresh token is single-use. After use, it is invalidated and a new refresh token is issued. If a refresh token is used twice (indicating theft), both the old and new refresh tokens are invalidated and all sessions for the user are terminated.

---

## Authorization Model

### Role Definitions

| Role | Permissions |
|---|---|
| `admin` | Full access to tenant resources; create/delete devices, geofences; view all analytics; manage users |
| `operator` | Create/list geofences; view all device locations; view analytics; cannot manage users |
| `device_writer` | Submit events via POST /v1/events/batch; cannot read other devices' data |
| `read_only` | GET endpoints only; no event submission |

### Device Ownership Validation

**Rule:** A `device_id` supplied in a request is NOT trusted as proof of ownership.

Every request that references a `device_id` performs:
```sql
SELECT id FROM devices WHERE id = :device_id AND tenant_id = :current_tenant_id
```

If this returns no row, the request returns `HTTP 403 FORBIDDEN` (not 404, to avoid enumeration).

**Enforcement point:** FastAPI dependency `verify_device_ownership(device_id, current_tenant)` is called at the route level, not inside the service layer. This ensures it cannot be accidentally bypassed by route refactoring.

### Tenant Isolation

Every database query that returns tenant-scoped data includes a `tenant_id` predicate. This is enforced by:

1. All repository methods that accept `tenant_id` as a required parameter (not optional).
2. Integration tests that create two tenants, insert data for each, and verify that queries for tenant A never return data from tenant B.

---

## Input Validation

### Coordinate Validation

```python
latitude: float    # -90.0 <= latitude <= 90.0
longitude: float   # -180.0 <= longitude <= 180.0
```

Both extremes are valid (±90 lat, ±180 lon). Values exactly on the boundary are accepted.

### Timestamp Validation

- `event_timestamp` must be a valid ISO-8601 UTC timestamp.
- Events with `event_timestamp > now() + 10 seconds` (future-dated) are rejected with `FUTURE_TIMESTAMP`.
- Events older than 7 days are rejected at ingestion with `EVENT_TOO_OLD` (configurable).

### Polygon Validation

PostGIS `ST_IsValid()` is called before persisting any geofence. Additional checks:
- Geometry type must be `Polygon` (not `MultiPolygon`).
- Minimum 4 coordinates (3 unique + closing point).
- Maximum 1,000 vertices.
- Maximum area: 10,000 km² (configurable per tenant tier).
- Exterior ring must be counter-clockwise (GeoJSON convention).
- No self-intersections.
- Coordinates within valid lat/lon ranges.

### Request Size Limits

| Endpoint | Limit |
|---|---|
| POST /v1/events/batch | Max 1,000 events; max 1 MB total body |
| POST /v1/geofences | Max 1 MB |
| All other endpoints | Max 64 KB |

Nginx enforces `client_max_body_size 1m` as an upstream limit.

---

## Infrastructure Security

### Secrets Management

- All secrets are injected as environment variables.
- No secrets in source code, Dockerfiles, or Docker Compose files committed to the repository.
- `.env.example` documents required variables with placeholder values.
- Production secrets are managed externally (operator responsibility: Vault, AWS Secrets Manager, or equivalent).
- Application startup fails if any required secret is unset (enforced by `pydantic-settings` with no defaults for secret fields).

### Non-Root Docker Containers

All Dockerfiles:
```dockerfile
RUN groupadd -r geostream && useradd -r -g geostream geostream
USER geostream
```

### Internal Port Exposure

In `docker-compose.prod.yml`:
- PostgreSQL port 5432: **not exposed** externally.
- Redis port 6379: **not exposed** externally.
- Kafka port 9092: **not exposed** externally.
- Prometheus port 9090: **not exposed** externally (scrape-only internal).
- Only Nginx port 443 (HTTPS) is exposed publicly.

### Security Headers (via Nginx)

```nginx
add_header X-Frame-Options DENY;
add_header X-Content-Type-Options nosniff;
add_header X-XSS-Protection "1; mode=block";
add_header Referrer-Policy strict-origin-when-cross-origin;
add_header Permissions-Policy "geolocation=(), microphone=(), camera=()";
add_header Strict-Transport-Security "max-age=31536000; includeSubDomains" always;
```

### Rate Limiting

```nginx
limit_req_zone $binary_remote_addr zone=api:10m rate=100r/s;
limit_req zone=api burst=200 nodelay;
```

Application-level rate limiting per tenant using Redis sliding window for `/v1/events/batch`.

### Trusted Proxy Validation

The FastAPI application is configured with `trusted_proxy` to honor `X-Forwarded-For` only from known Nginx IP addresses. Direct access to the FastAPI port without going through Nginx is blocked at the network level in production.

---

## Location Privacy

### Logging Policy

- Raw latitude/longitude values are **never** written to application logs.
- Event IDs, device IDs, and tenant IDs may be logged for traceability.
- Access logs record `device_id` and `operation` but not payload content.

### Data Retention

- Raw location events: retained for 90 days (configurable per tenant tier).
- Aggregated spatial data: retained for 1 year.
- Audit logs: retained for 2 years.
- Deduplication records: retained for 30 days (sufficient for Kafka consumer replay window).

### Access Auditing

All reads of location data for more than 1,000 events in a single query are recorded in `audit_logs` with the requesting user, time, and query parameters. Geofence queries also generate audit records.

---

## Dependency and Container Security

The CI pipeline includes:
1. `safety check` on `requirements.txt` (Python dependency CVE scan).
2. `trivy` container image scan in GitHub Actions.
3. Dockerfile uses pinned base images (`python:3.12.9-slim-bookworm`).

---

## Known Limitations and Accepted Risks

| Limitation | Risk Level | Mitigation |
|---|---|---|
| WebSocket tokens cannot be revoked mid-session without disconnect | Medium | Short JWT lifetime (15 min); server sends `auth_expired` and closes |
| Bloom filter reset on Redis flush loses short-term dedup | Low | DB unique constraint provides durable dedup |
| Rate limiting not enforced during Redis outage | Low | Per-instance in-memory fallback rate counter (less precise) |
| No field-level encryption for location data at rest | Medium | Accepted in Phase 0; encryption at rest via storage-level (EBS/disk encryption) is operator responsibility |
