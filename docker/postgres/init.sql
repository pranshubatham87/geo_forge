-- GeoStream PostgreSQL initialization script
-- Runs once when the container is first created.
-- Alembic manages the application schema; this file handles extensions and
-- database-level configuration that must exist before alembic runs.

-- Enable PostGIS (required for geospatial queries)
CREATE EXTENSION IF NOT EXISTS postgis;
CREATE EXTENSION IF NOT EXISTS postgis_topology;

-- Enable pg_stat_statements for query performance monitoring
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;

-- Enable uuid-ossp for UUID generation
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- Configure statement timeout to prevent runaway queries (10 minutes)
ALTER DATABASE geostream SET statement_timeout = '600000';

-- Configure lock timeout (30 seconds)
ALTER DATABASE geostream SET lock_timeout = '30000';

-- Ensure timezone is UTC
ALTER DATABASE geostream SET timezone = 'UTC';
