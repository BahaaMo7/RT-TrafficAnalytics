CREATE SCHEMA IF NOT EXISTS dw;

CREATE TABLE IF NOT EXISTS dw.dim_road (
    road_key        SERIAL PRIMARY KEY,
    road_id         VARCHAR(64) NOT NULL UNIQUE,
    road_name       VARCHAR(128) NOT NULL,
    speed_limit_kmh DOUBLE PRECISION NOT NULL DEFAULT 80.0,
    road_category   VARCHAR(64) NOT NULL DEFAULT 'Urban Arterial'
);

INSERT INTO dw.dim_road (road_id, road_name, speed_limit_kmh, road_category) VALUES
    ('Road_A', 'Road A — Ring Highway North', 100.0, 'Highway'),
    ('Road_B', 'Road B — Downtown Corridor', 60.0, 'Urban Arterial'),
    ('Road_C', 'Road C — Industrial Bypass', 80.0, 'Expressway'),
    ('Road_D', 'Road D — Central Boulevard', 50.0, 'City Center'),
    ('Road_E', 'Road E — East Connector', 80.0, 'Expressway'),
    ('Road_F', 'Road F — Bridge Crossing', 70.0, 'Arterial Bridge'),
    ('Road_G', 'Road G — Airport Expressway', 110.0, 'Highway')
ON CONFLICT (road_id) DO NOTHING;

CREATE TABLE IF NOT EXISTS dw.dim_date (
    date_key    INTEGER PRIMARY KEY,
    full_date   DATE NOT NULL UNIQUE,
    year        INTEGER NOT NULL,
    month       INTEGER NOT NULL,
    day         INTEGER NOT NULL,
    day_name    VARCHAR(16) NOT NULL,
    is_weekend  BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS dw.dim_time (
    time_key            INTEGER PRIMARY KEY,
    hour                INTEGER NOT NULL CHECK (hour BETWEEN 0 AND 23),
    minute              INTEGER NOT NULL CHECK (minute BETWEEN 0 AND 59),
    time_of_day_bucket  VARCHAR(32) NOT NULL
);

INSERT INTO dw.dim_time (time_key, hour, minute, time_of_day_bucket)
SELECT
    (h * 100) + m AS time_key,
    h AS hour,
    m AS minute,
    CASE
        WHEN h BETWEEN 7 AND 9 THEN 'Morning Rush'
        WHEN h BETWEEN 10 AND 15 THEN 'Midday'
        WHEN h BETWEEN 16 AND 19 THEN 'Evening Rush'
        ELSE 'Night'
    END AS time_of_day_bucket
FROM generate_series(0, 23) AS h
CROSS JOIN generate_series(0, 59) AS m
ON CONFLICT (time_key) DO NOTHING;

CREATE TABLE IF NOT EXISTS dw.dim_alert_type (
    alert_type_key      SERIAL PRIMARY KEY,
    alert_type          VARCHAR(64) NOT NULL UNIQUE,
    default_severity    VARCHAR(32) NOT NULL,
    description         TEXT NOT NULL
);

INSERT INTO dw.dim_alert_type (alert_type, default_severity, description) VALUES
    ('CONGESTION', 'HIGH', 'Road window with average speed below 25 km/h and 5+ vehicles'),
    ('HIGH_SPEED', 'CRITICAL', 'Individual vehicle exceeding 120 km/h speed threshold'),
    ('NEAR_STANDSTILL', 'MEDIUM', 'Vehicle moving at 5 km/h or less indicating severe blockage')
ON CONFLICT (alert_type) DO NOTHING;

CREATE TABLE IF NOT EXISTS dw.fact_traffic_windows (
    window_fact_id      BIGSERIAL PRIMARY KEY,
    road_key            INTEGER NOT NULL REFERENCES dw.dim_road(road_key),
    date_key            INTEGER NOT NULL REFERENCES dw.dim_date(date_key),
    time_key            INTEGER NOT NULL REFERENCES dw.dim_time(time_key),
    window_start        TIMESTAMPTZ NOT NULL,
    window_end          TIMESTAMPTZ NOT NULL,
    vehicle_count       INTEGER NOT NULL,
    avg_speed           DOUBLE PRECISION NOT NULL,
    min_speed           DOUBLE PRECISION NOT NULL,
    max_speed           DOUBLE PRECISION NOT NULL,
    unique_vehicles     INTEGER NOT NULL,
    car_count           INTEGER NOT NULL DEFAULT 0,
    truck_count         INTEGER NOT NULL DEFAULT 0,
    bus_count           INTEGER NOT NULL DEFAULT 0,
    motorcycle_count    INTEGER NOT NULL DEFAULT 0,
    bicycle_count       INTEGER NOT NULL DEFAULT 0,
    is_congested        BOOLEAN GENERATED ALWAYS AS (avg_speed < 25.0 AND vehicle_count >= 5) STORED,
    loaded_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_fact_window UNIQUE (road_key, window_start, window_end)
);

CREATE INDEX IF NOT EXISTS idx_fact_windows_start ON dw.fact_traffic_windows (window_start DESC);
CREATE INDEX IF NOT EXISTS idx_fact_windows_road ON dw.fact_traffic_windows (road_key);
CREATE INDEX IF NOT EXISTS idx_fact_windows_date ON dw.fact_traffic_windows (date_key);

CREATE TABLE IF NOT EXISTS dw.fact_alerts (
    alert_fact_id   BIGSERIAL PRIMARY KEY,
    alert_hash      VARCHAR(64) NOT NULL UNIQUE,
    alert_type_key  INTEGER NOT NULL REFERENCES dw.dim_alert_type(alert_type_key),
    road_key        INTEGER NOT NULL REFERENCES dw.dim_road(road_key),
    date_key        INTEGER NOT NULL REFERENCES dw.dim_date(date_key),
    time_key        INTEGER NOT NULL REFERENCES dw.dim_time(time_key),
    severity        VARCHAR(32) NOT NULL,
    event_id        VARCHAR(128),
    vehicle_id      VARCHAR(128),
    vehicle_type    VARCHAR(64),
    speed           DOUBLE PRECISION,
    avg_speed       DOUBLE PRECISION,
    vehicle_count   INTEGER,
    window_start    TIMESTAMPTZ,
    window_end      TIMESTAMPTZ,
    detected_at     TIMESTAMPTZ NOT NULL,
    loaded_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_fact_alerts_detected ON dw.fact_alerts (detected_at DESC);
CREATE INDEX IF NOT EXISTS idx_fact_alerts_severity ON dw.fact_alerts (severity);
CREATE INDEX IF NOT EXISTS idx_fact_alerts_road ON dw.fact_alerts (road_key);
CREATE INDEX IF NOT EXISTS idx_fact_alerts_type ON dw.fact_alerts (alert_type_key);

CREATE TABLE IF NOT EXISTS dw.etl_watermarks (
    object_key      TEXT PRIMARY KEY,
    zone            VARCHAR(32) NOT NULL,
    rows_loaded     INTEGER NOT NULL DEFAULT 0,
    processed_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE OR REPLACE VIEW dw.vw_gold_windows AS
SELECT
    r.road_id AS road,
    f.window_start,
    f.window_end,
    f.vehicle_count,
    ROUND(f.avg_speed::numeric, 1)::double precision AS avg_speed,
    ROUND(f.min_speed::numeric, 1)::double precision AS min_speed,
    ROUND(f.max_speed::numeric, 1)::double precision AS max_speed,
    f.unique_vehicles,
    f.car_count,
    f.truck_count,
    f.bus_count,
    f.motorcycle_count,
    f.bicycle_count,
    d.full_date AS window_date,
    r.road_category,
    t.time_of_day_bucket,
    f.is_congested
FROM dw.fact_traffic_windows f
JOIN dw.dim_road r ON r.road_key = f.road_key
JOIN dw.dim_date d ON d.date_key = f.date_key
JOIN dw.dim_time t ON t.time_key = f.time_key;

CREATE OR REPLACE VIEW dw.vw_gold_summary AS
SELECT
    r.road_id AS road,
    COUNT(*)::integer AS windows_count,
    COALESCE(SUM(f.vehicle_count), 0)::bigint AS total_vehicles,
    ROUND(AVG(f.avg_speed)::numeric, 1)::double precision AS avg_speed,
    ROUND(MIN(f.min_speed)::numeric, 1)::double precision AS min_speed,
    ROUND(MAX(f.max_speed)::numeric, 1)::double precision AS max_speed,
    COALESCE(SUM(f.car_count), 0)::bigint AS total_cars,
    COALESCE(SUM(f.truck_count), 0)::bigint AS total_trucks,
    COALESCE(SUM(f.bus_count), 0)::bigint AS total_buses,
    COALESCE(SUM(f.motorcycle_count), 0)::bigint AS total_motorcycles,
    COALESCE(SUM(f.bicycle_count), 0)::bigint AS total_bicycles,
    SUM(CASE WHEN f.is_congested THEN 1 ELSE 0 END)::integer AS congested_windows
FROM dw.fact_traffic_windows f
JOIN dw.dim_road r ON r.road_key = f.road_key
GROUP BY r.road_id;

CREATE OR REPLACE VIEW dw.vw_alerts AS
SELECT
    at.alert_type,
    a.severity,
    r.road_id AS road,
    a.event_id,
    a.vehicle_id,
    a.vehicle_type,
    a.speed,
    a.avg_speed,
    a.vehicle_count,
    a.window_start,
    a.window_end,
    a.detected_at
FROM dw.fact_alerts a
JOIN dw.dim_alert_type at ON at.alert_type_key = a.alert_type_key
JOIN dw.dim_road r ON r.road_key = a.road_key;

CREATE OR REPLACE VIEW dw.vw_hourly_traffic_trends AS
SELECT
    r.road_id AS road,
    d.full_date,
    t.hour,
    t.time_of_day_bucket,
    COUNT(*)::integer AS windows_count,
    COALESCE(SUM(f.vehicle_count), 0)::bigint AS total_vehicles,
    ROUND(AVG(f.avg_speed)::numeric, 1)::double precision AS avg_speed,
    SUM(CASE WHEN f.is_congested THEN 1 ELSE 0 END)::integer AS congested_windows
FROM dw.fact_traffic_windows f
JOIN dw.dim_road r ON r.road_key = f.road_key
JOIN dw.dim_date d ON d.date_key = f.date_key
JOIN dw.dim_time t ON t.time_key = f.time_key
GROUP BY r.road_id, d.full_date, t.hour, t.time_of_day_bucket;

CREATE OR REPLACE VIEW dw.vw_vehicle_mix AS
SELECT
    r.road_id AS road,
    v.vehicle_type,
    SUM(v.cnt)::bigint AS total_count
FROM dw.fact_traffic_windows f
JOIN dw.dim_road r ON r.road_key = f.road_key
CROSS JOIN LATERAL (
    VALUES
        ('car', f.car_count),
        ('truck', f.truck_count),
        ('bus', f.bus_count),
        ('motorcycle', f.motorcycle_count),
        ('bicycle', f.bicycle_count)
) AS v(vehicle_type, cnt)
GROUP BY r.road_id, v.vehicle_type;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bi_user') THEN
        CREATE ROLE bi_user WITH LOGIN PASSWORD 'bi_user_pass';
    END IF;
END
$$;

GRANT USAGE ON SCHEMA dw TO bi_user;
GRANT SELECT ON ALL TABLES IN SCHEMA dw TO bi_user;
ALTER DEFAULT PRIVILEGES IN SCHEMA dw GRANT SELECT ON TABLES TO bi_user;
