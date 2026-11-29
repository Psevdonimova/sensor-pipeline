CREATE TABLE raw_measurement (
                                 id          BIGSERIAL PRIMARY KEY,
                                 sensor_id   VARCHAR(50)      NOT NULL,
                                 value       DOUBLE PRECISION NOT NULL,
                                 measured_at TIMESTAMPTZ      NOT NULL
);
CREATE INDEX idx_raw_measured_at ON raw_measurement (measured_at);

CREATE TABLE sensor_minute_stats (
                                     sensor_id     VARCHAR(50)      NOT NULL,
                                     minute_start  TIMESTAMPTZ      NOT NULL,
                                     reading_count INT              NOT NULL,
                                     min_value     DOUBLE PRECISION NOT NULL,
                                     max_value     DOUBLE PRECISION NOT NULL,
                                     sum_value     DOUBLE PRECISION NOT NULL,
                                     PRIMARY KEY (sensor_id, minute_start)
);

CREATE TABLE alert (
                       id          BIGSERIAL PRIMARY KEY,
                       sensor_id   VARCHAR(50)      NOT NULL,
                       value       DOUBLE PRECISION NOT NULL,
                       threshold   DOUBLE PRECISION NOT NULL,
                       measured_at TIMESTAMPTZ      NOT NULL,
                       created_at  TIMESTAMPTZ      NOT NULL DEFAULT now()
);