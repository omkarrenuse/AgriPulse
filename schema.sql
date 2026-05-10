-- AgriPulse — TimescaleDB + PostgreSQL schema
-- Run: psql $DATABASE_URL -f schema.sql

-- ── Extensions ────────────────────────────────────────────────────────────────
CREATE EXTENSION IF NOT EXISTS timescaledb;
CREATE EXTENSION IF NOT EXISTS postgis;

-- ── Users / auth (FIRST — referenced by farms FK) ────────────────────────────
CREATE TABLE IF NOT EXISTS users (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    email         TEXT UNIQUE NOT NULL,
    name          TEXT,
    role          TEXT DEFAULT 'farmer' CHECK (role IN ('farmer', 'admin', 'analyst')),
    password_hash TEXT NOT NULL,
    created_at    TIMESTAMPTZ DEFAULT now()
);

-- ── Farms ─────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS farms (
    id         TEXT PRIMARY KEY,
    name       TEXT NOT NULL,
    owner_id   UUID REFERENCES users(id),
    crop       TEXT,
    region     TEXT,
    area_ha    NUMERIC(10, 2),
    location   GEOMETRY(Point, 4326),
    created_at TIMESTAMPTZ DEFAULT now()
);

CREATE INDEX IF NOT EXISTS farms_location_idx ON farms USING GIST(location);

-- Seed 10 virtual farms matching the simulator's FARM-001..010
INSERT INTO farms (id, name, crop, region) VALUES
    ('FARM-001', 'Sharma Farm',  'wheat',     'Punjab'),
    ('FARM-002', 'Patel Fields', 'cotton',    'Maharashtra'),
    ('FARM-003', 'Reddy Acres',  'rice',      'Andhra Pradesh'),
    ('FARM-004', 'Singh Estate', 'sugarcane', 'UP'),
    ('FARM-005', 'Kumar Plots',  'maize',     'Rajasthan'),
    ('FARM-006', 'Joshi Farm',   'wheat',     'Punjab'),
    ('FARM-007', 'Mehta Fields', 'cotton',    'Maharashtra'),
    ('FARM-008', 'Rao Acres',    'rice',      'Andhra Pradesh'),
    ('FARM-009', 'Verma Estate', 'sugarcane', 'UP'),
    ('FARM-010', 'Gupta Plots',  'maize',     'Rajasthan')
ON CONFLICT (id) DO NOTHING;

-- ── Sensor readings (time-series hypertable) ──────────────────────────────────
CREATE TABLE IF NOT EXISTS sensor_readings (
    time          TIMESTAMPTZ NOT NULL,
    farm_id       TEXT        NOT NULL REFERENCES farms(id),
    soil_moisture NUMERIC(6,2),
    temperature   NUMERIC(5,2),
    humidity      NUMERIC(5,2),
    soil_ph       NUMERIC(4,2),
    soil_temp     NUMERIC(5,2),
    light_lux     NUMERIC(10,1),
    anomaly       BOOLEAN DEFAULT false
);

SELECT create_hypertable('sensor_readings', 'time', if_not_exists => TRUE);

CREATE INDEX IF NOT EXISTS sensor_farm_time_idx
    ON sensor_readings (farm_id, time DESC);

ALTER TABLE sensor_readings SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'farm_id'
);
SELECT add_compression_policy('sensor_readings', INTERVAL '7 days');

CREATE MATERIALIZED VIEW IF NOT EXISTS sensor_hourly
WITH (timescaledb.continuous) AS
SELECT
    time_bucket('1 hour', time) AS hour,
    farm_id,
    avg(soil_moisture) AS avg_moisture,
    avg(temperature)   AS avg_temp,
    avg(humidity)      AS avg_humidity,
    avg(soil_ph)       AS avg_ph,
    count(*)           AS reading_count
FROM sensor_readings
GROUP BY hour, farm_id
WITH NO DATA;

SELECT add_continuous_aggregate_policy('sensor_hourly',
    start_offset      => INTERVAL '3 hours',
    end_offset        => INTERVAL '1 hour',
    schedule_interval => INTERVAL '1 hour',
    if_not_exists     => TRUE
);

-- ── Weather events ────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS weather_events (
    time            TIMESTAMPTZ NOT NULL,
    farm_id         TEXT        NOT NULL REFERENCES farms(id),
    condition       TEXT,
    description     TEXT,           -- e.g. "broken clouds", "light rain"
    rainfall_mm     NUMERIC(6,1),
    wind_kmh        NUMERIC(5,1),
    uv_index        NUMERIC(4,1),
    feels_like      NUMERIC(5,2),   -- perceived temperature °C
    humidity_pct    NUMERIC(5,1),   -- ambient humidity %
    pressure_hpa    NUMERIC(7,1),   -- atmospheric pressure hPa
    cloud_pct       NUMERIC(5,1),   -- cloud cover %
    visibility_km   NUMERIC(6,2)    -- visibility km
);

-- Add new columns to existing deployments (safe — IF NOT EXISTS)
ALTER TABLE weather_events ADD COLUMN IF NOT EXISTS description   TEXT;
ALTER TABLE weather_events ADD COLUMN IF NOT EXISTS feels_like    NUMERIC(5,2);
ALTER TABLE weather_events ADD COLUMN IF NOT EXISTS humidity_pct  NUMERIC(5,1);
ALTER TABLE weather_events ADD COLUMN IF NOT EXISTS pressure_hpa  NUMERIC(7,1);
ALTER TABLE weather_events ADD COLUMN IF NOT EXISTS cloud_pct     NUMERIC(5,1);
ALTER TABLE weather_events ADD COLUMN IF NOT EXISTS visibility_km NUMERIC(6,2);

SELECT create_hypertable('weather_events', 'time', if_not_exists => TRUE);

-- ── Alerts ────────────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS alerts (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    farm_id     TEXT        NOT NULL REFERENCES farms(id),
    time        TIMESTAMPTZ NOT NULL DEFAULT now(),
    level       TEXT        NOT NULL CHECK (level IN ('WARNING', 'CRITICAL')),
    rule        TEXT        NOT NULL,
    value       NUMERIC,
    threshold   NUMERIC,
    resolved    BOOLEAN DEFAULT false,
    resolved_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS alerts_farm_time_idx   ON alerts (farm_id, time DESC);
CREATE INDEX IF NOT EXISTS alerts_unresolved_idx  ON alerts (resolved, time DESC)
    WHERE resolved = false;

-- ── Market prices ─────────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS market_prices (
    time        TIMESTAMPTZ NOT NULL,
    commodity   TEXT        NOT NULL,
    market      TEXT        NOT NULL,
    price_inr   NUMERIC(12,2),
    unit        TEXT DEFAULT 'quintal'
);

SELECT create_hypertable('market_prices', 'time', if_not_exists => TRUE);
