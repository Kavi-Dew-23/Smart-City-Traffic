-- Raw sensor readings
CREATE TABLE IF NOT EXISTS sensor_readings (
    id              SERIAL PRIMARY KEY,
    sensor_id       VARCHAR(20)   NOT NULL,
    junction_name   VARCHAR(50)   NOT NULL,
    timestamp       TIMESTAMPTZ   NOT NULL,
    vehicle_count   INTEGER       NOT NULL,
    avg_speed       NUMERIC(5,2)  NOT NULL,
    ingested_at     TIMESTAMPTZ   DEFAULT NOW()
);

-- Congestion index per 5-minute window
CREATE TABLE IF NOT EXISTS congestion_windows (
    id              SERIAL PRIMARY KEY,
    sensor_id       VARCHAR(20)   NOT NULL,
    window_start    TIMESTAMPTZ   NOT NULL,
    window_end      TIMESTAMPTZ   NOT NULL,
    avg_vehicle_count NUMERIC(7,2),
    avg_speed       NUMERIC(5,2),
    congestion_index NUMERIC(5,2),
    created_at      TIMESTAMPTZ   DEFAULT NOW()
);

-- Critical traffic alerts (avg_speed < 10 km/h)
CREATE TABLE IF NOT EXISTS critical_alerts (
    id              SERIAL PRIMARY KEY,
    sensor_id       VARCHAR(20)   NOT NULL,
    junction_name   VARCHAR(50)   NOT NULL,
    timestamp       TIMESTAMPTZ   NOT NULL,
    vehicle_count   INTEGER,
    avg_speed       NUMERIC(5,2),
    alert_message   TEXT,
    created_at      TIMESTAMPTZ   DEFAULT NOW()
);

-- Nightly batch report output
CREATE TABLE IF NOT EXISTS daily_peak_report (
    id              SERIAL PRIMARY KEY,
    report_date     DATE          NOT NULL,
    sensor_id       VARCHAR(20)   NOT NULL,
    junction_name   VARCHAR(50),
    peak_hour       INTEGER,        -- e.g. 8 = 08:00
    max_vehicle_count INTEGER,
    requires_police BOOLEAN,
    generated_at    TIMESTAMPTZ   DEFAULT NOW()
);
