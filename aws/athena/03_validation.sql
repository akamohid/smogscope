-- Checks that prove the output is correct. Run them in the smogscope workgroup.

-- V1. Every run reconciles: rows in = clean + rejected + out of scope.
SELECT run_date, run_id, source, rows_in, rows_clean, rows_rejected, rows_out_of_scope,
       reject_rate, reconciled
FROM smogscope_db.dq_run_log
ORDER BY run_date DESC, source
LIMIT 20;

-- V2. The data quality gate used by the pipeline (failing_checks must be 0).
SELECT * FROM smogscope_db.vw_dq_checks;

-- V3. Spot check: recompute the worst city-day straight from the clean hourly
--     table and compare it with the curated value. matches must be true.
WITH pick AS (
  SELECT city, obs_date, pm25_avg FROM smogscope_db.vw_city_daily
  WHERE NOT low_coverage ORDER BY pm25_avg DESC LIMIT 1
),
h AS (
  SELECT city, obs_date_pkt, date_trunc('hour', obs_time_pkt) AS hr, avg(value_ugm3) AS v
  FROM smogscope_db.air_clean WHERE parameter = 'pm25' GROUP BY 1, 2, 3
)
SELECT p.city, p.obs_date, p.pm25_avg AS curated, round(avg(h.v), 1) AS recomputed,
       p.pm25_avg = round(avg(h.v), 1) AS matches
FROM pick p JOIN h ON h.city = p.city AND h.obs_date_pkt = p.obs_date
GROUP BY p.city, p.obs_date, p.pm25_avg;

-- V4. No duplicate hourly readings survived cleaning.
SELECT count(*) - count(DISTINCT concat(CAST(location_id AS varchar), '|', CAST(sensor_id AS varchar), '|',
                                       CAST(obs_time_utc AS varchar))) AS duplicate_readings
FROM smogscope_db.air_clean;

-- V5. Row counts and date range per city in the curated table.
SELECT city, count(*) AS days, min(obs_date) AS first_day, max(obs_date) AS last_day,
       count_if(low_coverage) AS low_coverage_days, count_if(temp_c IS NULL) AS days_without_weather
FROM smogscope_db.vw_city_daily
GROUP BY city;

-- V6. Rejected rows by reason across all runs (the rows themselves are in quarantine/).
SELECT source, sum(null_key) AS null_key, sum(bad_unit) AS bad_unit,
       sum(out_of_range) AS out_of_range, sum(duplicate) AS duplicate
FROM smogscope_db.dq_run_log
GROUP BY source;
