PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS devices (
    device_id       INTEGER PRIMARY KEY AUTOINCREMENT,
    category        TEXT NOT NULL CHECK (category IN ('sensor', 'meter')),
    topic           TEXT NOT NULL,
    match_key       TEXT NOT NULL DEFAULT '',
    match_value     TEXT NOT NULL DEFAULT '',
    name            TEXT NOT NULL,
    area            TEXT NOT NULL DEFAULT '',
    sub_area        TEXT NOT NULL DEFAULT '',
    precision_tier  TEXT NOT NULL DEFAULT 'primary',
    meter_type      TEXT NOT NULL DEFAULT '',
    unit            TEXT NOT NULL DEFAULT '',
    created_at      TEXT NOT NULL,
    updated_at      TEXT NOT NULL,
    UNIQUE (category, topic, match_key, match_value)
);

CREATE TABLE IF NOT EXISTS sensor_readings (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    device_id       INTEGER NOT NULL REFERENCES devices(device_id) ON DELETE CASCADE,
    ts              TEXT NOT NULL,
    metric          TEXT NOT NULL,
    value           REAL NOT NULL,
    unit            TEXT NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_sensor_readings_dev_metric_ts
    ON sensor_readings(device_id, metric, ts);
CREATE INDEX IF NOT EXISTS idx_sensor_readings_ts
    ON sensor_readings(ts);

CREATE TABLE IF NOT EXISTS sensor_hourly_rollups (
    device_id       INTEGER NOT NULL REFERENCES devices(device_id) ON DELETE CASCADE,
    hour_ts         TEXT NOT NULL,
    metric          TEXT NOT NULL,
    unit            TEXT NOT NULL DEFAULT '',
    sample_count    INTEGER NOT NULL DEFAULT 0,
    val_avg         REAL NOT NULL,
    val_min         REAL NOT NULL,
    val_max         REAL NOT NULL,
    val_sum         REAL NOT NULL,
    PRIMARY KEY (device_id, hour_ts, metric)
);

CREATE INDEX IF NOT EXISTS idx_sensor_hourly_hour_metric
    ON sensor_hourly_rollups(hour_ts, metric);

CREATE TABLE IF NOT EXISTS sensor_daily_rollups (
    device_id       INTEGER NOT NULL REFERENCES devices(device_id) ON DELETE CASCADE,
    day_date        TEXT NOT NULL,
    metric          TEXT NOT NULL,
    unit            TEXT NOT NULL DEFAULT '',
    sample_count    INTEGER NOT NULL DEFAULT 0,
    val_avg         REAL NOT NULL,
    val_min         REAL NOT NULL,
    val_max         REAL NOT NULL,
    val_sum         REAL NOT NULL,
    PRIMARY KEY (device_id, day_date, metric)
);

CREATE INDEX IF NOT EXISTS idx_sensor_daily_day_metric
    ON sensor_daily_rollups(day_date, metric);

CREATE TABLE IF NOT EXISTS meter_readings (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    device_id       INTEGER NOT NULL REFERENCES devices(device_id) ON DELETE CASCADE,
    ts              TEXT NOT NULL,
    reading         REAL NOT NULL,
    delta           REAL NOT NULL DEFAULT 0.0
);

CREATE INDEX IF NOT EXISTS idx_meter_readings_dev_ts
    ON meter_readings(device_id, ts);
CREATE INDEX IF NOT EXISTS idx_meter_readings_ts
    ON meter_readings(ts);

CREATE TABLE IF NOT EXISTS meter_hourly_rollups (
    device_id       INTEGER NOT NULL REFERENCES devices(device_id) ON DELETE CASCADE,
    hour_ts         TEXT NOT NULL,
    start_reading   REAL NOT NULL,
    end_reading     REAL NOT NULL,
    consumption     REAL NOT NULL DEFAULT 0.0,
    PRIMARY KEY (device_id, hour_ts)
);

CREATE TABLE IF NOT EXISTS meter_daily_rollups (
    device_id       INTEGER NOT NULL REFERENCES devices(device_id) ON DELETE CASCADE,
    day_date        TEXT NOT NULL,
    start_reading   REAL NOT NULL,
    end_reading     REAL NOT NULL,
    consumption     REAL NOT NULL DEFAULT 0.0,
    PRIMARY KEY (device_id, day_date)
);

CREATE TABLE IF NOT EXISTS meter_monthly_rollups (
    device_id       INTEGER NOT NULL REFERENCES devices(device_id) ON DELETE CASCADE,
    month_str       TEXT NOT NULL,
    start_reading   REAL NOT NULL,
    end_reading     REAL NOT NULL,
    consumption     REAL NOT NULL DEFAULT 0.0,
    PRIMARY KEY (device_id, month_str)
);

CREATE VIEW IF NOT EXISTS v_sensor_readings AS
SELECT r.id, r.ts, d.name, d.area, d.sub_area, d.precision_tier, d.topic,
       r.metric, r.value, r.unit
FROM sensor_readings r
JOIN devices d ON d.device_id = r.device_id;

CREATE VIEW IF NOT EXISTS v_sensor_hourly_area AS
SELECT h.hour_ts, d.area, d.precision_tier, h.metric, h.unit,
       COUNT(DISTINCT h.device_id) AS sensor_count,
       ROUND(AVG(h.val_avg), 2) AS val_avg,
       ROUND(MIN(h.val_min), 2) AS val_min,
       ROUND(MAX(h.val_max), 2) AS val_max,
       ROUND(SUM(h.val_sum), 2) AS val_sum
FROM sensor_hourly_rollups h
JOIN devices d ON d.device_id = h.device_id
WHERE d.category = 'sensor' AND d.area <> ''
GROUP BY h.hour_ts, d.area, d.precision_tier, h.metric, h.unit;

CREATE TABLE IF NOT EXISTS meter_rolling_buckets (
    device_id       INTEGER NOT NULL REFERENCES devices(device_id) ON DELETE CASCADE,
    bucket_ts       TEXT NOT NULL,              -- bucket start (UTC ISO), e.g. 1-min or 5-min
    consumption     REAL NOT NULL DEFAULT 0.0,  -- non-negative odometer deltas in meter unit
    PRIMARY KEY (device_id, bucket_ts)
);

CREATE INDEX IF NOT EXISTS idx_meter_rolling_buckets_dev_ts
    ON meter_rolling_buckets(device_id, bucket_ts);

