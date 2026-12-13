CREATE TABLE IF NOT EXISTS weather_daily (
    city TEXT NOT NULL,
    day TEXT NOT NULL,
    max_temp_c REAL NOT NULL,
    rain_mm REAL NOT NULL CHECK (rain_mm >= 0),
    PRIMARY KEY (city, day)
);

CREATE TABLE IF NOT EXISTS etl_runs (
    id INTEGER PRIMARY KEY,
    loaded_at TEXT NOT NULL,
    start_day TEXT NOT NULL,
    end_day TEXT NOT NULL,
    processed_rows INTEGER NOT NULL CHECK (processed_rows > 0)
);

CREATE VIEW IF NOT EXISTS weather_monthly AS
SELECT
    city,
    substr(day, 1, 7) AS month,
    count(*) AS days_loaded,
    round(avg(max_temp_c), 2) AS avg_daily_max_c,
    round(sum(rain_mm), 2) AS total_rain_mm
FROM weather_daily
GROUP BY city, substr(day, 1, 7);
