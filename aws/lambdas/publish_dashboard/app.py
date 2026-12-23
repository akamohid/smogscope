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


def handler(event, context):
    event = event or {}
    data = {k: run_query(q) for k, q in QUERIES.items()}
    data["generated_at"] = dt.datetime.utcnow().strftime("%Y-%m-%d %H:%M UTC")
    data["run_id"] = event.get("run_id", "manual")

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
               "key": "dashboard/index.html"}
    print(json.dumps(summary))
    return summary
