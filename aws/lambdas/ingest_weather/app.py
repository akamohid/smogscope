"""Fetch daily weather for Karachi and Lahore from the Open-Meteo historical API into raw/.

Why Open-Meteo: the NOAA GSOD, ISD and GHCN mirrors on AWS stopped receiving
Pakistani station data after August 2025, which leaves no weather for most of our
air quality period. Open-Meteo serves ERA5 reanalysis (plus ECMWF IFS for the last
few days) for any point, free for non-commercial use, licence CC BY 4.0.

The API response is saved exactly as received (JSON), one file per city per run.
Event (optional): {"start": "2025-06-15", "end": "2026-12-21"}
The daily run asks for the last 10 days, so late corrections replace earlier values.
"""
import datetime as dt
import json
import os
import urllib.parse
import urllib.request

import boto3

BUCKET = os.environ["BUCKET"]
API = "https://archive-api.open-meteo.com/v1/archive"
DAILY = ["temperature_2m_mean", "temperature_2m_max", "temperature_2m_min", "dew_point_2m_mean",
         "relative_humidity_2m_mean", "wind_speed_10m_mean", "wind_speed_10m_max", "precipitation_sum"]
s3 = boto3.client("s3")


def load_config():
    return json.loads(s3.get_object(Bucket=BUCKET, Key="config/stations.json")["Body"].read())


def handler(event, context):
    event = event or {}
    event = event.get("window", event) or {}
    today = dt.date.today()
    end = dt.date.fromisoformat(event.get("end", today.isoformat()))
    start = dt.date.fromisoformat(event.get("start", (end - dt.timedelta(days=10)).isoformat()))
    end = min(end, today - dt.timedelta(days=1))
    cfg = load_config()
    stamp = dt.datetime.utcnow().strftime("%Y-%m-%dT%H%M%S")

    saved = []
    for city, c in cfg["cities"].items():
        q = urllib.parse.urlencode({
            "latitude": c["lat"], "longitude": c["lon"],
            "start_date": start.isoformat(), "end_date": end.isoformat(),
            "daily": ",".join(DAILY), "timezone": "Asia/Karachi", "wind_speed_unit": "kn"})
        with urllib.request.urlopen(f"{API}?{q}", timeout=60) as r:
            body = r.read()
        days = len(json.loads(body).get("daily", {}).get("time", []))
        key = f"raw/weather/city={city}/ingest_date={today}/openmeteo_{start}_{end}_{stamp}.json"
        s3.put_object(Bucket=BUCKET, Key=key, Body=body, ContentType="application/json")
        saved.append({"city": city, "days": days, "key": key})

    result = {"source": "open-meteo", "start": start.isoformat(), "end": end.isoformat(), "files": saved}
    print(json.dumps(result))
    return result
