"""Clean and validate raw OpenAQ and Open-Meteo files, then write Parquet to clean/.

Rules (same numbering as the project document):
  1 schema drift      file is missing expected columns -> whole file quarantined
  2 nulls             rows with a null key (station, time, value or date) are rejected
  3 range checks      PM 0-1000 ug/m3, unit ug/m3, temp -10..55 C, wind 0..100 kn, humidity 0..100 %
  4 duplicates        one reading per (location, sensor, time), one weather row per (city, date)
  5 completeness      handled later in Athena (needs 18 of 24 hours per city-day)
  6 reconciliation    rows_in == clean + rejected + out of scope + superseded, per source

Weather files overlap on purpose (each nightly run asks for the last 10 days),
so an older value for the same day is "superseded" by the newer file. That is
normal and is counted separately, not as a rejection.

Each partition (location + month for air, city + year for weather) is
rebuilt from all of its raw files every time, so reruns give the same result.
Rejected rows are written to quarantine/ with a reason code and are never
deleted. A run summary goes to dq/run_log/ for Athena.
"""
import datetime as dt
import gzip
import io
import json
import os
import uuid
from concurrent.futures import ThreadPoolExecutor

import boto3
import pandas as pd

BUCKET = os.environ["BUCKET"]
s3 = boto3.client("s3")
PKT = "Asia/Karachi"

AIR_COLS = {"location_id", "sensors_id", "location", "datetime", "lat", "lon", "parameter", "units", "value"}
AIR_RENAME = {"sensor_id": "sensors_id", "unit": "units"}
WX_COLS = {"time", "temperature_2m_mean", "temperature_2m_max", "temperature_2m_min", "dew_point_2m_mean",
           "relative_humidity_2m_mean", "wind_speed_10m_mean", "wind_speed_10m_max", "precipitation_sum"}
UGM3 = {"µg/m³", "ug/m3", "µg/m3", "ug/m³"}


# ---------- S3 helpers ----------
def load_config():
    return json.loads(s3.get_object(Bucket=BUCKET, Key="config/stations.json")["Body"].read())


def list_keys(prefix):
    keys = []
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
        keys += [o["Key"] for o in page.get("Contents", [])]
    return sorted(keys)


def read_bytes(key):
    body = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    return gzip.decompress(body) if key.endswith(".gz") else body


def put_parquet(df, key):
    buf = io.BytesIO()
    df.to_parquet(buf, index=False, engine="pyarrow", coerce_timestamps="ms", allow_truncated_timestamps=True)
    s3.put_object(Bucket=BUCKET, Key=key, Body=buf.getvalue())


def delete_prefix(prefix):
    keys = list_keys(prefix)
    for i in range(0, len(keys), 1000):
        s3.delete_objects(Bucket=BUCKET, Delete={"Objects": [{"Key": k} for k in keys[i:i + 1000]]})


def months_between(start, end):
    y, m = start.year, start.month
    while (y, m) <= (end.year, end.month):
        yield y, m
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)


# ---------- validation logic (pure functions, unit tested locally) ----------
def validate_air(frames, params, city):
    """frames: list of (source_key, DataFrame). Returns clean_df, rejects_df, stats."""
    stats = {"rows_in": 0, "rows_clean": 0, "rows_out_of_scope": 0, "schema_drift_files": 0,
             "NULL_KEY": 0, "BAD_UNIT": 0, "OUT_OF_RANGE": 0, "DUPLICATE": 0}
    good, rejects, drift = [], [], []
    for key, df in frames:
        df = df.rename(columns=AIR_RENAME)
        stats["rows_in"] += len(df)
        if not AIR_COLS.issubset(df.columns):
            stats["schema_drift_files"] += 1
            stats["rows_in"] -= len(df)          # whole file set aside, counted separately
            drift.append(key)
            continue
        df = df.copy()
        df["source_file"] = key.rsplit("/", 1)[-1]
        good.append(df)
    if not good:
        return pd.DataFrame(), pd.DataFrame(), stats, drift

    df = pd.concat(good, ignore_index=True)
    df["parameter"] = df["parameter"].astype(str).str.lower().str.strip()
    in_scope = df["parameter"].isin(params)
    stats["rows_out_of_scope"] = int((~in_scope).sum())
    df = df[in_scope].copy()

    df["value"] = pd.to_numeric(df["value"], errors="coerce")
    df["obs_time_utc"] = pd.to_datetime(df["datetime"], errors="coerce", utc=True)
    df["reason"] = None

    null_key = df[["location_id", "sensors_id", "obs_time_utc", "value"]].isna().any(axis=1)
    df.loc[null_key, "reason"] = "NULL_KEY"
    bad_unit = df["reason"].isna() & ~df["units"].astype(str).str.strip().isin(UGM3)
    df.loc[bad_unit, "reason"] = "BAD_UNIT"
    oor = df["reason"].isna() & ((df["value"] < 0) | (df["value"] > 1000))
    df.loc[oor, "reason"] = "OUT_OF_RANGE"

    ok = df["reason"].isna()
    dup = ok & df.duplicated(subset=["location_id", "sensors_id", "obs_time_utc"], keep="last")
    df.loc[dup, "reason"] = "DUPLICATE"

    for r in ("NULL_KEY", "BAD_UNIT", "OUT_OF_RANGE", "DUPLICATE"):
        stats[r] = int((df["reason"] == r).sum())

    rej = df[df["reason"].notna()].copy()
    clean = df[df["reason"].isna()].copy()
    clean["obs_time_pkt"] = clean["obs_time_utc"].dt.tz_convert(PKT).dt.tz_localize(None)
    clean["obs_date_pkt"] = clean["obs_time_pkt"].dt.date
    clean["obs_time_utc"] = clean["obs_time_utc"].dt.tz_localize(None)
    clean = pd.DataFrame({
        "city": city,
        "location_id": clean["location_id"].astype("int64"),
        "location_name": clean["location"].astype(str),
        "sensor_id": clean["sensors_id"].astype("int64"),
        "parameter": clean["parameter"],
        "obs_time_utc": clean["obs_time_utc"],
        "obs_time_pkt": clean["obs_time_pkt"],
        "obs_date_pkt": clean["obs_date_pkt"],
        "value_ugm3": clean["value"].astype("float64"),
        "lat": pd.to_numeric(clean["lat"], errors="coerce").astype("float64"),
        "lon": pd.to_numeric(clean["lon"], errors="coerce").astype("float64"),
        "source_file": clean["source_file"],
    })
    stats["rows_clean"] = len(clean)
    rej = rej.drop(columns=["obs_time_utc"]).astype(str)
    return clean, rej, stats, drift


def validate_weather(files, city):
    """files: list of (key, parsed JSON) in ingest order. Returns clean_df, rejects_df, stats, drift_keys."""
    stats = {"rows_in": 0, "rows_clean": 0, "rows_out_of_scope": 0, "rows_superseded": 0, "schema_drift_files": 0,
             "NULL_KEY": 0, "BAD_UNIT": 0, "OUT_OF_RANGE": 0, "DUPLICATE": 0}
    frames, drift = [], []
    for order, (key, doc) in enumerate(files):
        daily = doc.get("daily") or {}
        if not WX_COLS.issubset(daily) or len({len(v) for v in daily.values()}) != 1:
            stats["schema_drift_files"] += 1
            drift.append(key)
            continue
        df = pd.DataFrame(daily)
        df["file_order"], df["source_file"] = order, key.rsplit("/", 1)[-1]
        stats["rows_in"] += len(df)
        frames.append(df)
    if not frames:
        return pd.DataFrame(), pd.DataFrame(), stats, drift

    df = pd.concat(frames, ignore_index=True)
    df["obs_date"] = pd.to_datetime(df["time"], errors="coerce").dt.date
    df["reason"] = None
    core = ["temperature_2m_mean", "wind_speed_10m_mean"]
    df.loc[df["obs_date"].isna() | df[core].isna().all(axis=1), "reason"] = "NULL_KEY"
    t, w, h, p = (df["temperature_2m_mean"], df["wind_speed_10m_mean"],
                  df["relative_humidity_2m_mean"], df["precipitation_sum"])
    oor = df["reason"].isna() & ((t.notna() & ((t < -10) | (t > 55))) | (w.notna() & ((w < 0) | (w > 100)))
                                 | (h.notna() & ((h < 0) | (h > 100))) | (p.notna() & (p < 0)))
    df.loc[oor, "reason"] = "OUT_OF_RANGE"
    # same date twice inside one file is a real duplicate
    dup = df["reason"].isna() & df.duplicated(subset=["file_order", "obs_date"], keep="last")
    df.loc[dup, "reason"] = "DUPLICATE"
    # same date in an older file is just superseded by the newer download
    sup = df["reason"].isna() & df.duplicated(subset=["obs_date"], keep="last")
    stats["rows_superseded"] = int(sup.sum())
    for r in ("NULL_KEY", "OUT_OF_RANGE", "DUPLICATE"):
        stats[r] = int((df["reason"] == r).sum())
    rej = df[df["reason"].notna()].astype(str)
    c = df[df["reason"].isna() & ~sup]
    clean = pd.DataFrame({
        "obs_date": c["obs_date"],
        "temp_c": c["temperature_2m_mean"],
        "max_c": c["temperature_2m_max"],
        "min_c": c["temperature_2m_min"],
        "dewpoint_c": c["dew_point_2m_mean"],
        "humidity_pct": c["relative_humidity_2m_mean"],
        "wind_knots": c["wind_speed_10m_mean"],
        "max_wind_knots": c["wind_speed_10m_max"],
        "rain_mm": c["precipitation_sum"],
        "source_file": c["source_file"],
    }).sort_values("obs_date")
    # the API sends whole numbers as ints (humidity especially); Athena expects double everywhere
    num = ["temp_c", "max_c", "min_c", "dewpoint_c", "humidity_pct", "wind_knots", "max_wind_knots", "rain_mm"]
    clean[num] = clean[num].astype("float64")
    clean.insert(0, "city", city)
    stats["rows_clean"] = len(clean)
    return clean, rej, stats, drift


def add(a, b):
    return {k: a.get(k, 0) + b.get(k, 0) for k in set(a) | set(b)}


# ---------- Lambda entry ----------
def handler(event, context):
    event = event or {}
    window = event.get("window", event) or {}
    today = dt.date.today()
    end = dt.date.fromisoformat(window.get("end", today.isoformat()))
    start = dt.date.fromisoformat(window.get("start", (end - dt.timedelta(days=5)).isoformat()))
    run_id = event.get("run_id") or uuid.uuid4().hex[:12]
    run_date = event.get("run_date") or today.isoformat()
    cfg = load_config()
    params = cfg["parameters"]

    air_total, wx_total, drift_files = {}, {}, []
    for city, c in cfg["cities"].items():
        # air quality: rebuild each location-month partition touched by the window
        for loc in c["openaq_location_ids"]:
            for y, m in months_between(start, end):
                keys = list_keys(f"raw/openaq/locationid={loc}/year={y}/month={m:02d}/")
                if not keys:
                    continue
                with ThreadPoolExecutor(max_workers=16) as pool:
                    frames = list(pool.map(lambda k: (k, pd.read_csv(io.BytesIO(read_bytes(k)))), keys))
                clean, rej, st, drift = validate_air(frames, params, city)
                air_total = add(air_total, st)
                for k in drift:
                    s3.copy_object(Bucket=BUCKET, CopySource={"Bucket": BUCKET, "Key": k},
                                   Key=f"quarantine/schema_drift/run_date={run_date}/{k.rsplit('/', 1)[-1]}")
                    drift_files.append(k)
                month = f"{y}-{m:02d}"
                if len(clean):
                    put_parquet(clean, f"clean/air/city={city}/month={month}/location_{loc}.parquet")
                if len(rej):
                    put_parquet(rej, f"quarantine/air/run_date={run_date}/location_{loc}_{month}_{run_id}.parquet")

        # weather: every raw download for the city, newest value per day wins
        keys = [k for k in list_keys(f"raw/weather/city={city}/") if k.endswith(".json")]
        if keys:
            files = [(k, json.loads(read_bytes(k))) for k in keys]
            clean, rej, st, drift = validate_weather(files, city)
            wx_total = add(wx_total, st)
            drift_files += drift
            for k in drift:
                s3.copy_object(Bucket=BUCKET, CopySource={"Bucket": BUCKET, "Key": k},
                               Key=f"quarantine/schema_drift/run_date={run_date}/{k.rsplit('/', 1)[-1]}")
            if len(clean):
                years = pd.to_datetime(clean["obs_date"]).dt.year
                for year in sorted(years.unique()):
                    put_parquet(clean[years == year], f"clean/weather/city={city}/year={year}/weather.parquet")
            if len(rej):
                put_parquet(rej, f"quarantine/weather/run_date={run_date}/{city}_{run_id}.parquet")

    def summary(source, st):
        st = {k: st.get(k, 0) for k in ("rows_in", "rows_clean", "rows_out_of_scope", "rows_superseded",
                                       "schema_drift_files", "NULL_KEY", "BAD_UNIT", "OUT_OF_RANGE", "DUPLICATE")}
        rejected = st["NULL_KEY"] + st["BAD_UNIT"] + st["OUT_OF_RANGE"] + st["DUPLICATE"]
        in_scope = st["rows_in"] - st["rows_out_of_scope"] - st["rows_superseded"]
        return {"run_id": run_id, "run_date": run_date, "source": source,
                "window_start": start.isoformat(), "window_end": end.isoformat(), **st,
                "rows_rejected": rejected,
                "reject_rate": round(rejected / in_scope, 4) if in_scope else 0.0,
                "reconciled": st["rows_in"] == st["rows_clean"] + rejected + st["rows_out_of_scope"] + st["rows_superseded"]}

    logs = [summary("openaq", air_total), summary("open-meteo", wx_total)]
    body = "\n".join(json.dumps(l) for l in logs)
    s3.put_object(Bucket=BUCKET, Key=f"dq/run_log/run_date={run_date}/{run_id}.json", Body=body.encode())

    # make room for today's curated snapshot (Athena UNLOAD needs an empty folder)
    delete_prefix(f"curated/city_daily/snapshot_date={run_date}/")

    worst = max(l["reject_rate"] for l in logs)
    result = {"run_id": run_id, "start": start.isoformat(), "end": end.isoformat(),
              "max_reject_rate": worst, "reconciled": all(l["reconciled"] for l in logs),
              "schema_drift_files": len(drift_files), "logs": logs,
              "dq_ok": worst <= cfg["thresholds"]["reject_rate_alert"] and all(l["reconciled"] for l in logs)}
    print(json.dumps(result))
    return result
