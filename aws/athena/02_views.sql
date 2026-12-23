-- Views used by the pipeline, the data quality gate and the dashboard.

-- 1. What goes into each curated snapshot: one row per city per day (PKT),
--    hourly PM readings averaged across all stations in the city, joined to weather.
CREATE OR REPLACE VIEW smogscope_db.vw_city_daily_build AS
WITH hourly AS (
  SELECT city, obs_date_pkt AS obs_date, date_trunc('hour', obs_time_pkt) AS hr, parameter,
         avg(value_ugm3) AS v
  FROM smogscope_db.air_clean
  GROUP BY 1, 2, 3, 4
),
daily AS (
  SELECT city, obs_date,
         avg(CASE WHEN parameter = 'pm25' THEN v END)            AS pm25_avg,
         avg(CASE WHEN parameter = 'pm10' THEN v END)            AS pm10_avg,
         count(DISTINCT CASE WHEN parameter = 'pm25' THEN hr END) AS pm25_hours
  FROM hourly
  GROUP BY 1, 2
)
SELECT d.city,
       d.obs_date,
       round(d.pm25_avg, 1)                     AS pm25_avg,
       round(d.pm10_avg, 1)                     AS pm10_avg,
       d.pm25_hours,
       w.temp_c, w.max_c, w.min_c, w.dewpoint_c, w.humidity_pct,
       w.wind_knots, w.max_wind_knots, w.rain_mm,
       (d.pm25_hours < 18)                      AS low_coverage,
       coalesce(d.pm25_avg > 15, false)         AS over_who
FROM daily d
LEFT JOIN smogscope_db.weather_clean w
  ON w.city = d.city AND w.obs_date = d.obs_date;

-- 2. The latest curated snapshot. Everything downstream reads this.
CREATE OR REPLACE VIEW smogscope_db.vw_city_daily AS
SELECT *
FROM smogscope_db.city_daily
WHERE snapshot_date = (SELECT max(snapshot_date) FROM smogscope_db.city_daily);

-- 3. Data quality gate. failing_checks must be 0 or the pipeline stops.
CREATE OR REPLACE VIEW smogscope_db.vw_dq_checks AS
SELECT
  CAST(
    (CASE WHEN rows_total = 0 THEN 1 ELSE 0 END)
  + (CASE WHEN duplicate_keys > 0 THEN 1 ELSE 0 END)
  + (CASE WHEN null_keys > 0 THEN 1 ELSE 0 END)
  + (CASE WHEN pm25_out_of_range > 0 THEN 1 ELSE 0 END)
  + (CASE WHEN cities < 2 THEN 1 ELSE 0 END)
  AS varchar)                                   AS failing_checks,
  rows_total, duplicate_keys, null_keys, pm25_out_of_range, cities, days_without_weather
FROM (
  SELECT count(*)                                                       AS rows_total,
         count(*) - count(DISTINCT concat(city, '|', CAST(obs_date AS varchar))) AS duplicate_keys,
         count_if(city IS NULL OR obs_date IS NULL)                     AS null_keys,
         count_if(pm25_avg < 0 OR pm25_avg > 1000)                      AS pm25_out_of_range,
         count(DISTINCT city)                                           AS cities,
         count_if(temp_c IS NULL)                                       AS days_without_weather
  FROM smogscope_db.vw_city_daily
);

-- 4. KPI 1: share of days above the WHO 24 hour PM2.5 guideline (15 ug/m3).
CREATE OR REPLACE VIEW smogscope_db.vw_kpi_who_monthly AS
SELECT city,
       date_trunc('month', obs_date)                                        AS month,
       count(*)                                                             AS days_with_data,
       count_if(pm25_avg > 15)                                              AS days_over_who,
       round(100.0 * count_if(pm25_avg > 15) / count(*), 1)                AS pct_days_over_who,
       round(avg(pm25_avg), 1)                                              AS avg_pm25
FROM smogscope_db.vw_city_daily
WHERE NOT low_coverage
GROUP BY 1, 2;

-- 5. KPI 2: average PM2.5 on calm, light and windy days in smog season (Nov to Jan).
CREATE OR REPLACE VIEW smogscope_db.vw_kpi_wind_bands AS
SELECT city,
       CASE WHEN wind_knots < 3 THEN '1 calm (under 3 kn)'
            WHEN wind_knots < 7 THEN '2 light (3 to 7 kn)'
            ELSE '3 windy (7 kn and above)' END                             AS wind_band,
       count(*)                                                             AS days,
       round(avg(pm25_avg), 1)                                              AS avg_pm25
FROM smogscope_db.vw_city_daily
WHERE month(obs_date) IN (11, 12, 1)
  AND NOT low_coverage
  AND wind_knots IS NOT NULL
GROUP BY 1, 2;

-- 6. KPI 3: does today's weather line up with tomorrow's PM2.5?
CREATE OR REPLACE VIEW smogscope_db.vw_kpi_lag_corr AS
WITH d AS (
  SELECT city, obs_date, wind_knots, temp_c, pm25_avg,
         lead(pm25_avg) OVER (PARTITION BY city ORDER BY obs_date) AS pm25_next_day,
         lead(obs_date) OVER (PARTITION BY city ORDER BY obs_date) AS next_date
  FROM smogscope_db.vw_city_daily
  WHERE NOT low_coverage
)
SELECT city,
       count(*)                                            AS day_pairs,
       round(corr(wind_knots, pm25_next_day), 2)           AS corr_wind_vs_next_day_pm25,
       round(corr(temp_c, pm25_next_day), 2)               AS corr_temp_vs_next_day_pm25,
       round(corr(pm25_avg, pm25_next_day), 2)             AS corr_today_vs_next_day_pm25
FROM d
WHERE next_date = date_add('day', 1, obs_date)
GROUP BY city;
