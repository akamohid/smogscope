"""Run the KPI views in Athena and publish a self-contained dashboard page.

Writes two objects:
  dashboard/index.html   the page, with the data built in (no other files needed)
  dashboard/data.json    the same numbers as JSON, handy for checks and the slides
Open the page with a presigned URL (see README), the bucket itself stays private.
"""
import datetime as dt
import json
import os
import time

import boto3

BUCKET = os.environ["BUCKET"]
WORKGROUP = os.environ.get("WORKGROUP", "smogscope")
athena = boto3.client("athena")
s3 = boto3.client("s3")

QUERIES = {
    "daily": "SELECT city, CAST(obs_date AS varchar) AS d, pm25_avg, wind_knots, temp_c, low_coverage "
             "FROM smogscope_db.vw_city_daily ORDER BY city, obs_date",
    "who_monthly": "SELECT city, CAST(month AS varchar) AS month, days_with_data, days_over_who, pct_days_over_who, avg_pm25 "
                   "FROM smogscope_db.vw_kpi_who_monthly ORDER BY month, city",
    "wind_bands": "SELECT city, wind_band, days, avg_pm25 FROM smogscope_db.vw_kpi_wind_bands ORDER BY city, wind_band",
    "lag_corr": "SELECT * FROM smogscope_db.vw_kpi_lag_corr ORDER BY city",
    "dq_checks": "SELECT * FROM smogscope_db.vw_dq_checks",
    "dq_last_run": "SELECT run_date, source, rows_in, rows_clean, rows_rejected, reject_rate, reconciled "
                   "FROM smogscope_db.dq_run_log WHERE run_date = (SELECT max(run_date) FROM smogscope_db.dq_run_log) "
                   "ORDER BY source",
}


def run_query(sql):
    qid = athena.start_query_execution(QueryString=sql, WorkGroup=WORKGROUP)["QueryExecutionId"]
    while True:
        st = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
        if st["State"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(1)
    if st["State"] != "SUCCEEDED":
        raise RuntimeError(f"Athena query failed: {st.get('StateChangeReason')} :: {sql[:120]}")
    rows, header, token = [], None, None
    while True:
        kw = {"QueryExecutionId": qid, "MaxResults": 1000}
        if token:
            kw["NextToken"] = token
        page = athena.get_query_results(**kw)
        for r in page["ResultSet"]["Rows"]:
            vals = [c.get("VarCharValue") for c in r["Data"]]
            if header is None:
                header = vals
            else:
                rows.append(dict(zip(header, vals)))
        token = page.get("NextToken")
        if not token:
            return rows


LIVE_SQL = """
WITH s AS (
  SELECT city, rolling_1h, spike, event_time,
         regexp_extract("$path", 'batch-([0-9]{{8}}T[0-9]{{6}})', 1) AS batch
  FROM smogscope_db.stream_events
  WHERE dt IN ('{today}', '{yesterday}')
)
SELECT city,
       round(max_by(rolling_1h, batch || event_time), 1) AS now_1h,
       round(max(rolling_1h), 1) AS peak_1h,
       sum(CASE WHEN spike THEN 1 ELSE 0 END) AS spike_events,
       count(*) AS events,
       max(event_time) AS last_reading,
       max(batch) AS last_batch_utc
FROM s
WHERE batch IS NOT NULL
  AND date_parse(batch, '%Y%m%dT%H%i%s') >= localtimestamp - INTERVAL '{hours}' HOUR
GROUP BY city
ORDER BY city
"""


def live_status(hours=6):
    """Latest Kafka readings that landed in raw/stream/ in the last few hours (empty if the feed is off)."""
    now = dt.datetime.utcnow()
    sql = LIVE_SQL.format(today=f"{now:%Y-%m-%d}", yesterday=f"{now - dt.timedelta(days=1):%Y-%m-%d}", hours=hours)
    try:
        return run_query(sql)
    except Exception as exc:  # the dashboard still publishes without the live panel
        print(f"live query skipped: {exc}")
        return []


def handler(event, context):
    event = event or {}
    from_stream = bool(event.get("Records"))   # S3 event from a new Kafka batch
    data = {k: run_query(q) for k, q in QUERIES.items()}
    data["live"] = live_status()
    data["live_window_hours"] = 6
    data["generated_at"] = dt.datetime.utcnow().strftime("%Y-%m-%d %H:%M UTC")
    data["run_id"] = "live feed update" if from_stream else event.get("run_id", "manual")

    here = os.path.dirname(__file__)
    template = open(os.path.join(here, "dashboard_template.html"), encoding="utf-8").read()
    chart_js = os.path.join(here, "chart.umd.js")   # bundled at deploy time so the page works offline
    if os.path.exists(chart_js):
        tag = "<script>" + open(chart_js, encoding="utf-8").read() + "</script>"
    else:
        tag = '<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.1/dist/chart.umd.js"></script>'
    html = template.replace("<!--__CHARTJS__-->", tag).replace("/*__DATA__*/null", json.dumps(data))
    s3.put_object(Bucket=BUCKET, Key="dashboard/index.html", Body=html.encode("utf-8"),
                  ContentType="text/html; charset=utf-8")
    s3.put_object(Bucket=BUCKET, Key="dashboard/data.json", Body=json.dumps(data, indent=1).encode(),
                  ContentType="application/json")
    summary = {"rows_daily": len(data["daily"]), "dq_failing": data["dq_checks"][0]["failing_checks"] if data["dq_checks"] else None,
               "live_cities": len(data["live"]), "key": "dashboard/index.html"}
    print(json.dumps(summary))
    return summary
