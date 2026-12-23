-- SmogScope Athena tables. ${BUCKET} is filled in by scripts/deploy.sh.
-- All tables use partition projection, so no crawler or MSCK REPAIR is needed
-- and new partitions show up as soon as the files land.

CREATE EXTERNAL TABLE IF NOT EXISTS smogscope_db.air_clean (
  location_id   bigint,
  location_name string,
  sensor_id     bigint,
  parameter     string,
  obs_time_utc  timestamp,
  obs_time_pkt  timestamp,
  obs_date_pkt  date,
  value_ugm3    double,
  lat           double,
  lon           double,
  source_file   string
)
PARTITIONED BY (city string, month string)
STORED AS PARQUET
LOCATION 's3://${BUCKET}/clean/air/'
TBLPROPERTIES (
  'projection.enabled' = 'true',
  'projection.city.type' = 'enum',
  'projection.city.values' = 'Karachi,Lahore',
  'projection.month.type' = 'date',
  'projection.month.format' = 'yyyy-MM',
  'projection.month.range' = '2024-01,NOW',
  'projection.month.interval' = '1',
  'projection.month.interval.unit' = 'MONTHS',
  'storage.location.template' = 's3://${BUCKET}/clean/air/city=${city}/month=${month}/'
);

CREATE EXTERNAL TABLE IF NOT EXISTS smogscope_db.weather_clean (
  obs_date       date,
  temp_c         double,
  max_c          double,
  min_c          double,
  dewpoint_c     double,
  humidity_pct   double,
  wind_knots     double,
  max_wind_knots double,
  rain_mm        double,
  source_file    string
)
PARTITIONED BY (city string, year int)
STORED AS PARQUET
LOCATION 's3://${BUCKET}/clean/weather/'
TBLPROPERTIES (
  'projection.enabled' = 'true',
  'projection.city.type' = 'enum',
  'projection.city.values' = 'Karachi,Lahore',
  'projection.year.type' = 'integer',
  'projection.year.range' = '2024,2030',
  'storage.location.template' = 's3://${BUCKET}/clean/weather/city=${city}/year=${year}/'
);

CREATE EXTERNAL TABLE IF NOT EXISTS smogscope_db.city_daily (
  city           string,
  obs_date       date,
  pm25_avg       double,
  pm10_avg       double,
  pm25_hours     bigint,
  temp_c         double,
  max_c          double,
  min_c          double,
  dewpoint_c     double,
  humidity_pct   double,
  wind_knots     double,
  max_wind_knots double,
  rain_mm        double,
  low_coverage   boolean,
  over_who       boolean
)
PARTITIONED BY (snapshot_date string)
STORED AS PARQUET
LOCATION 's3://${BUCKET}/curated/city_daily/'
TBLPROPERTIES (
  'projection.enabled' = 'true',
  'projection.snapshot_date.type' = 'date',
  'projection.snapshot_date.format' = 'yyyy-MM-dd',
  'projection.snapshot_date.range' = '2026-12-01,NOW',
  'projection.snapshot_date.interval' = '1',
  'projection.snapshot_date.interval.unit' = 'DAYS',
  'storage.location.template' = 's3://${BUCKET}/curated/city_daily/snapshot_date=${snapshot_date}/'
);

CREATE EXTERNAL TABLE IF NOT EXISTS smogscope_db.dq_run_log (
  run_id             string,
  source             string,
  window_start       string,
  window_end         string,
  rows_in            bigint,
  rows_clean         bigint,
  rows_out_of_scope  bigint,
  rows_superseded    bigint,
  rows_rejected      bigint,
  schema_drift_files bigint,
  null_key           bigint,
  bad_unit           bigint,
  out_of_range       bigint,
  duplicate          bigint,
  reject_rate        double,
  reconciled         boolean
)
PARTITIONED BY (run_date string)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
WITH SERDEPROPERTIES ('case.insensitive' = 'true')
LOCATION 's3://${BUCKET}/dq/run_log/'
TBLPROPERTIES (
  'projection.enabled' = 'true',
  'projection.run_date.type' = 'date',
  'projection.run_date.format' = 'yyyy-MM-dd',
  'projection.run_date.range' = '2026-12-01,NOW',
  'projection.run_date.interval' = '1',
  'projection.run_date.interval.unit' = 'DAYS',
  'storage.location.template' = 's3://${BUCKET}/dq/run_log/run_date=${run_date}/'
);

CREATE EXTERNAL TABLE IF NOT EXISTS smogscope_db.stream_events (
  event_id     string,
  location_id  bigint,
  city         string,
  parameter    string,
  value        double,
  event_time   string,
  rolling_1h   double,
  spike        boolean
)
PARTITIONED BY (dt string)
ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'
LOCATION 's3://${BUCKET}/raw/stream/'
TBLPROPERTIES (
  'projection.enabled' = 'true',
  'projection.dt.type' = 'date',
  'projection.dt.format' = 'yyyy-MM-dd',
  'projection.dt.range' = '2026-12-01,NOW',
  'projection.dt.interval' = '1',
  'projection.dt.interval.unit' = 'DAYS',
  'storage.location.template' = 's3://${BUCKET}/raw/stream/dt=${dt}/'
);
