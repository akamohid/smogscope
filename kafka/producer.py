"""SmogScope replay producer: turns real OpenAQ hourly readings into a simulated live sensor feed.

It downloads recent days for our stations straight from the public OpenAQ archive
(no AWS account needed), spreads each hourly reading over 60 one-minute events with
a little random noise, and sends them to the Kafka topic smog.readings.
One simulated minute is sent every second per station, so an hour of data plays in a minute.

    python producer.py                       # default: one Lahore and one Karachi sensor, last 3 days
    python producer.py --hours 2 --speed 20  # quick demo: 2 hours of data, 20 events per second
    python producer.py --days 2 --speed 5    # 5 events per second per station
The events are synthetic (derived from real readings), which is stated in the payload.
"""
import argparse
import csv
import datetime as dt
import gzip
import io
import json
import random
import time
import urllib.error
import urllib.request
import uuid

from confluent_kafka import Producer

ARCHIVE = "https://openaq-data-archive.s3.amazonaws.com/records/csv.gz"
# one active sensor per city from config/stations.json
STATIONS = {6135324: "Lahore", 4808325: "Karachi"}


def fetch_day(loc, day):
    url = f"{ARCHIVE}/locationid={loc}/year={day.year}/month={day.month:02d}/location-{loc}-{day:%Y%m%d}.csv.gz"
    try:
        raw = urllib.request.urlopen(url, timeout=20).read()
    except urllib.error.HTTPError:
        return []
    rows = csv.DictReader(io.StringIO(gzip.decompress(raw).decode("utf-8")))
    # one reading per hour (a location can hold more than one PM2.5 sensor)
    by_hour = {}
    for r in rows:
        if r.get("parameter") == "pm25" and r.get("value") not in (None, ""):
            by_hour.setdefault(r["datetime"], r)
    return list(by_hour.values())


def latest_readings(loc, days):
    out, day, tried = [], dt.date.today(), 0
    while len({r["datetime"][:10] for r in out}) < days and tried < 40:
        out += fetch_day(loc, day)
        day -= dt.timedelta(days=1)
        tried += 1
    return sorted(out, key=lambda r: r["datetime"])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--topic", default="smog.readings")
    ap.add_argument("--days", type=int, default=3)
    ap.add_argument("--speed", type=float, default=1.0, help="events per second per station")
    ap.add_argument("--hours", type=int, default=0, help="replay only the last N hours (0 = all)")
    a = ap.parse_args()

    producer = Producer({"bootstrap.servers": a.bootstrap, "linger.ms": 50})
    feeds = {}
    for loc, city in STATIONS.items():
        rows = latest_readings(loc, a.days)
        if a.hours:
            rows = rows[-a.hours:]
        print(f"{city} ({loc}): {len(rows)} hourly PM2.5 readings to replay")
        feeds[loc] = rows

    sent = 0
    longest = max((len(v) for v in feeds.values()), default=0)
    if not longest:
        print("no readings found, check the station IDs")
        return
    for i in range(longest):
        for minute in range(60):
            for loc, rows in feeds.items():
                if i >= len(rows):
                    continue
                r = rows[i]
                base = float(r["value"])
                t = dt.datetime.fromisoformat(r["datetime"]) + dt.timedelta(minutes=minute)
                event = {
                    "event_id": uuid.uuid4().hex,
                    "location_id": loc,
                    "city": STATIONS[loc],
                    "parameter": "pm25",
                    "value": round(max(0.0, base * random.uniform(0.93, 1.07)), 1),
                    "event_time": t.isoformat(),
                    "synthetic": True,
                }
                # key = location, so all events of one station go to the same partition (keeps order)
                producer.produce(a.topic, key=str(loc), value=json.dumps(event))
                sent += 1
            producer.poll(0)
            time.sleep(1.0 / a.speed)
        producer.flush()
        print(f"replayed hour {i + 1}/{longest}, {sent} events sent")
    producer.flush()


if __name__ == "__main__":
    main()
