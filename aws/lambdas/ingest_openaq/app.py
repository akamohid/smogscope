"""Copy OpenAQ daily files for our stations from the public archive into raw/.

The files are copied byte for byte (server-side copy), so raw/ always holds an
untouched copy of what the source published. A file that is already in raw/
with the same size is skipped, which makes reruns safe.

Event (all optional):
  {"start": "2024-10-01", "end": "2026-12-21"}   backfill a date range
  {}                                              daily run: the last 5 days
OpenAQ publishes each location with up to 72 hours of delay, so the daily run
looks back 5 days instead of 1.
"""
import datetime as dt
import json
import os
from concurrent.futures import ThreadPoolExecutor

import boto3

SRC_BUCKET = "openaq-data-archive"
BUCKET = os.environ["BUCKET"]
s3 = boto3.client("s3")


def load_config():
    obj = s3.get_object(Bucket=BUCKET, Key="config/stations.json")
    return json.loads(obj["Body"].read())


def months_between(start, end):
    y, m = start.year, start.month
    while (y, m) <= (end.year, end.month):
        yield y, m
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)


def existing_sizes(prefix):
    sizes = {}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
        for o in page.get("Contents", []):
            sizes[o["Key"].rsplit("/", 1)[-1]] = o["Size"]
    return sizes


def handler(event, context):
    event = event or {}
    event = event.get("window", event) or {}
    today = dt.date.today()
    end = dt.date.fromisoformat(event.get("end", today.isoformat()))
    start = dt.date.fromisoformat(event.get("start", (end - dt.timedelta(days=5)).isoformat()))
    cfg = load_config()

    todo, skipped, touched = [], 0, set()
    for city, c in cfg["cities"].items():
        for loc in c["openaq_location_ids"]:
            for y, m in months_between(start, end):
                src_prefix = f"records/csv.gz/locationid={loc}/year={y}/month={m:02d}/"
                dst_prefix = f"raw/openaq/locationid={loc}/year={y}/month={m:02d}/"
                have = existing_sizes(dst_prefix)
                for page in s3.get_paginator("list_objects_v2").paginate(Bucket=SRC_BUCKET, Prefix=src_prefix):
                    for o in page.get("Contents", []):
                        name = o["Key"].rsplit("/", 1)[-1]
                        day = dt.datetime.strptime(name.split("-")[-1][:8], "%Y%m%d").date()
                        if not (start <= day <= end):
                            continue
                        if have.get(name) == o["Size"]:
                            skipped += 1
                            continue
                        todo.append((o["Key"], dst_prefix + name))
                        touched.add(f"{loc}|{y}-{m:02d}")

    def copy(pair):
        s3.copy_object(Bucket=BUCKET, Key=pair[1], CopySource={"Bucket": SRC_BUCKET, "Key": pair[0]})

    with ThreadPoolExecutor(max_workers=16) as pool:
        list(pool.map(copy, todo))
    copied = len(todo)

    result = {"source": "openaq", "start": start.isoformat(), "end": end.isoformat(),
              "files_copied": copied, "files_skipped": skipped,
              "months_touched": sorted(touched)}
    print(json.dumps(result))
    return result
