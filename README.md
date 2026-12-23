# SmogScope

**Does weather drive smog?** SmogScope tracks daily PM2.5 in Karachi and Lahore against local
weather, so a city environment or health office can see which conditions come right before the
worst smog days.

PADS course, Cloud Data Platform project.
Group: Mohid Arshad (455977), Mohammad Hasnain (462247).

| Platform | Role | Share of the work |
|---|---|---|
| **AWS (primary)** | Ingest, S3 data lake, cleaning and quality checks, Athena tables and KPIs, Step Functions orchestration, nightly schedule, alerts, dashboard | about 70% |
| Apache Kafka | Simulated live sensor feed, consumer group with a rolling 1 hour average and spike alerts | about 10% |
| Snowflake | Reporting warehouse loaded incrementally from S3 with a Stream and two Tasks | about 10% |
| Databricks | Weekly Delta tables and the multi-day lag analysis | about 10% |

![Architecture](docs/architecture.png)

---

## 1. Data sources and licences

| Dataset | Where | Licence |
|---|---|---|
| OpenAQ air quality archive (hourly PM2.5 from 11 low-cost sensors: 5 in Lahore, 6 in Karachi) | `s3://openaq-data-archive` on the Registry of Open Data on AWS, https://registry.opendata.aws/openaq | Varies by data provider; location IDs are in `config/stations.json` |
| Open-Meteo historical weather API (ERA5 reanalysis, daily temperature, humidity, wind, rain) | https://open-meteo.com, `archive-api.open-meteo.com/v1/archive` | CC BY 4.0, free for non-commercial use |
| Kafka replay stream | Made by `kafka/producer.py` from OpenAQ readings | Synthetic, no personal data |

No personal or confidential data is used anywhere.

## 2. Repository layout

```
config/stations.json          stations, thresholds, backfill start date
aws/lambdas/                  four Lambda functions (ingest x2, clean_validate, publish_dashboard)
aws/stepfunctions/            the pipeline state machine
aws/athena/                   tables (01), views and KPIs (02), validation queries (03)
aws/iam/                      least privilege roles and trust policies
scripts/                      deploy, run, open dashboard, teardown, Snowflake role
kafka/                        docker compose, producer, consumer
snowflake/                    setup, Stream and Tasks pipeline, reporting checks
databricks/                   Delta gold notebook
docs/                         architecture diagram, screenshots, report
```

Naming rule: everything starts with `smogscope`, lowercase with hyphens for AWS resources
(`smogscope-clean-validate`), underscores for tables and views (`smogscope_db.vw_city_daily`),
upper case in Snowflake (`SMOGSCOPE.REPORTING.CITY_DAILY`).

## 3. How the pipeline works

1. **EventBridge Scheduler** starts the **Step Functions** state machine `smogscope-pipeline` every night at 02:00 PKT.
2. Two **Lambda** functions run in parallel. One copies new OpenAQ files from the public archive bucket into `raw/` byte for byte, the other saves the Open-Meteo weather response for each city as JSON. Nothing in `raw/` is ever changed, so any day can be rebuilt.
3. `smogscope-clean-validate` applies six data quality rules (below), writes typed Parquet to `clean/`, sends bad rows to `quarantine/` with a reason code and writes a run summary to `dq/run_log/`.
4. If more than 5% of rows are rejected, or row counts do not reconcile, the run stops and **SNS** emails both of us.
5. **Athena** builds the curated table (one row per city per day, air quality joined to weather) with an `UNLOAD` into `curated/city_daily/snapshot_date=YYYY-MM-DD/`.
6. Athena runs the curated checks (`vw_dq_checks`). Any failure stops the run and sends an email.
7. `smogscope-publish-dashboard` runs the KPI views and writes a self-contained dashboard page to `dashboard/index.html`.

S3 layout:

```
s3://smogscope-dl-455977/
  config/            stations.json
  raw/openaq/        locationid=…/year=…/month=…/location-…-YYYYMMDD.csv.gz   (as published)
  raw/weather/       city=…/ingest_date=…/openmeteo_<start>_<end>_<time>.json (every download kept)
  raw/stream/        dt=…/batch-….json                                        (Kafka consumer output)
  clean/air/         city=…/month=YYYY-MM/location_….parquet
  clean/weather/     city=…/year=…/weather.parquet
  curated/city_daily/snapshot_date=YYYY-MM-DD/   (Athena UNLOAD, Parquet + Snappy)
  quarantine/        air/, weather/, schema_drift/
  dq/run_log/        run_date=…/<run_id>.json
  dashboard/         index.html, data.json
  athena-results/    query results, deleted after 7 days
```

### Data quality rules

| # | Rule | Where | On failure |
|---|---|---|---|
| 1 | Schema: expected columns present | clean_validate | Whole file copied to `quarantine/schema_drift/` |
| 2 | Nulls: station, time, value and date must not be null | clean_validate | Row to quarantine, reason `NULL_KEY` |
| 3 | Ranges: PM 0 to 1000 ug/m3, unit ug/m3, temperature -10 to 55 C, wind 0 to 100 kn, humidity 0 to 100 % | clean_validate | `OUT_OF_RANGE` or `BAD_UNIT` |
| 4 | Duplicates: one reading per location, sensor and hour; one weather row per city and day | clean_validate | `DUPLICATE`, newest copy kept. Overlapping weather downloads are counted as superseded, not rejected |
| 5 | Completeness: a city-day needs 18 of 24 hours | Athena | Row kept, `low_coverage = true`, left out of KPIs |
| 6 | Reconciliation: rows in = clean + rejected + out of scope | clean_validate | Run stops, SNS email |

Curated checks (`vw_dq_checks`): rows exist, no duplicate city-days, no null keys, no PM2.5 out of range, both cities present.

## 4. Deploy it yourself (about 15 minutes)

Everything runs on free tiers. You need an AWS account on the Free plan with a budget alert.

1. Sign in to the AWS console as an IAM user (not root), switch to **us-east-1**, open **CloudShell**.
2. Get the code into CloudShell (`git clone <repo>` or upload the zip and `unzip`), then `cd smogscope`.
3. Pick a globally unique bucket name and deploy:
   ```bash
   export BUCKET=smogscope-dl-<your-id> ALERT_EMAIL=you@example.com
   ./scripts/deploy.sh
   ```
   Click the confirmation link SNS sends to your email.
4. Backfill and run the whole pipeline once from a clean state:
   ```bash
   ./scripts/run_pipeline.sh 2025-06-15 $(date -u +%F)
   ```
5. Check the results and open the dashboard:
   ```bash
   python3 scripts/run_athena.py --file aws/athena/03_validation.sql
   ./scripts/open_dashboard.sh      # prints a private link valid for 12 hours
   ```

### Kafka on Windows (live demo)

1. Install Docker Desktop and Python 3.11 or newer.
2. In PowerShell, from the `kafka` folder:
   ```powershell
   docker compose up -d
   docker exec smogscope-kafka /opt/kafka/bin/kafka-topics.sh --create --topic smog.readings --partitions 3 --replication-factor 1 --bootstrap-server localhost:9092
   py -m pip install -r requirements.txt
   py consumer.py                 # terminal 1
   py consumer.py                 # terminal 2, watch the partitions split between the two
   py producer.py --speed 5       # terminal 3
   ```
3. To land the stream in S3 as well, configure an AWS profile once (`aws configure --profile smogscope`) and run `py consumer.py --sink s3 --flush-seconds 60`. Query it in Athena with `SELECT * FROM smogscope_db.stream_events`.
4. Afterwards: `docker compose down -v`.

### Snowflake (trial, AWS us-east-1)

1. Run `snowflake/01_setup.sql` in a worksheet (replace `<ACCOUNT_ID>` first).
2. From `DESC INTEGRATION S3_SMOGSCOPE`, copy `STORAGE_AWS_IAM_USER_ARN`, then in CloudShell run `./scripts/snowflake_role.sh <arn> smogscope-sf-ext-455977` (the external ID is fixed in the setup script).
3. Run `snowflake/02_pipeline.sql` (creates the Stream and Tasks and runs them once), then `snowflake/03_reporting.sql`.

### Databricks Free Edition

1. Import `databricks/smogscope_gold.py` as a notebook.
2. In CloudShell make a link to the latest curated file:
   ```bash
   KEY=$(aws s3 ls s3://$BUCKET/curated/city_daily/ --recursive | sort | tail -1 | awk '{print $4}')
   aws s3 presign "s3://$BUCKET/$KEY" --expires-in 3600
   ```
   Paste it into the `source_url` widget, or upload the file into the `curated_drop` volume, then **Run all**.

### Live alerts on the dashboard

`scripts/live_alerts.sh` (also run by `deploy.sh`) connects S3 to the dashboard Lambda: every batch the Kafka consumer writes to `raw/stream/` rebuilds the page within seconds. The "Air quality alerts" panel at the top then shows, for each city:

* the current rolling 1 hour PM2.5 from the live feed (or the latest daily average when the feed has been off for 6 hours)
* a level based on WHO limits: Within guideline (under 15), Moderate (15+), High (37.5+), Very high (75+), Severe (150+, our spike rule)
* a spike alert when the rolling average stayed above 150 for 3 readings in a row
* what people and the health office should do at that level
* a next-day outlook: a rule of thumb from the lag analysis (calm air plus high smog today usually means a bad tomorrow), not a forecast model

To show it live: start Kafka, run `python consumer.py --sink s3 --bucket smogscope-dl-455977 --flush-seconds 15`, then `python producer.py --hours 2 --speed 30`, and reload the dashboard after about 30 seconds.

## 5. Results from the first full run (22 December 2026)

Backfill window 15 June 2025 to 22 December 2026. The nightly schedule then ran by itself at 02:00 PKT.

| Check | Result |
|---|---|
| OpenAQ rows read / clean / out of scope / rejected | 208,384 / 69,459 / 138,925 / 0, reconciled |
| Weather rows clean | 1,110 (555 days per city) |
| Curated city-days | 846 (Karachi 448, Lahore 398), 0 duplicates, 0 null keys, 0 out of range, failing checks 0 |
| Spot check, Lahore 3 Dec 2026 | curated 368.9 = recomputed 368.9 |
| Snowflake reporting rows | 846, equal to distinct keys and to the newest snapshot |
| Databricks silver rows | 846, 0 duplicate keys, 0 null keys |
| Kafka replay (3 hours per city) | 180 events per city landed in `raw/stream/` and read by Athena; spike alerts fired for both cities |

What the data says:

* Lahore averaged 197.3 ug/m3 over the last 30 days, about 13 times the WHO 24 hour guideline of 15. Its worst day was 368.9 on 3 December 2026. Karachi averaged 101.6, worst day 164.7 on 19 December 2026.
* In the Nov to Jan smog season, calm days (wind under 3 kn) in Lahore averaged 178.8 against 126.0 on light wind days. Karachi shows the same pattern, 98.5 against 81.9.
* Wind today is negatively related to PM2.5 over the next few days (Lahore r = -0.57 same day, -0.58 one day ahead, -0.47 three days ahead). Temperature behaves the same way, around -0.6 in both cities.
* Lahore's worst 7 day stretch averaged 290.2, ending 4 December 2026.
* Karachi has a gap from May to July 2026 because the sensors stopped reporting. Those days are missing, not filled in.

## 6. Security

* The root user should have MFA turned on and stay unused for daily work; each member works through an IAM user with MFA.
* Lambda, Step Functions and Scheduler use their own least privilege roles (`aws/iam/`), so no access keys exist in code.
* Snowflake reads S3 through a storage integration that assumes a read-only role limited to `curated/`.
* The data bucket blocks all public access; the dashboard is shared with short-lived presigned links.
* `.gitignore` keeps credentials out of the repo. Account IDs are blurred in every screenshot.

## 7. Cost

| Platform | Plan | What keeps it at zero |
|---|---|---|
| AWS | Free account plan (no charges until upgraded) | Zero spend and USD 1 budgets, 100 MB scan cap per Athena query, partition projection instead of crawlers, results expire after 7 days, no EC2, NAT, RDS, Redshift, QuickSight or Glue ETL jobs |
| Kafka | Docker on a laptop | Nothing in the cloud |
| Snowflake | 30 day trial, no card | X-Small warehouse, 60 s auto suspend, 10 credit resource monitor |
| Databricks | Free Edition | Serverless only, no billing |

## 8. Teardown

```bash
./scripts/teardown.sh      # removes everything, asks before deleting the bucket
```
In Snowflake: `ALTER TASK STAGING.LOAD_CURATED SUSPEND;` then drop the database and warehouse, or let the trial lapse.
