"""SmogScope stream consumer (consumer group smog-sinks).

For every event it keeps a rolling 1 hour average PM2.5 per station (by event time),
prints a spike alert when the rolling value stays above 150 ug/m3 for 3 events in a row,
and writes small JSON Lines batches either to a local folder or to S3 raw/stream/.

    python consumer.py                          # print + local files in ./stream_out
    python consumer.py --sink s3 --bucket smogscope-dl-455977 --flush-seconds 30
Start a second copy in another terminal to watch Kafka split the 3 partitions between them.
"""
import argparse
import collections
import datetime as dt
import json
import os
import signal
import socket
import time

from confluent_kafka import Consumer

SPIKE = 150.0
RUN = True


class Rolling:
    """Event-time rolling window of 60 minutes for one station."""

    def __init__(self):
        self.q = collections.deque()
        self.total = 0.0
        self.over = 0

    def add(self, t, v):
        self.q.append((t, v))
        self.total += v
        while self.q and self.q[0][0] <= t - dt.timedelta(hours=1):
            self.total -= self.q.popleft()[1]
        avg = self.total / len(self.q)
        self.over = self.over + 1 if avg > SPIKE else 0
        return avg, self.over >= 3


class Sink:
    def __init__(self, a):
        self.a, self.buf, self.last = a, [], time.time()
        if a.sink == "s3":
            import boto3
            self.s3 = boto3.Session(profile_name=a.profile or None).client("s3")
        else:
            os.makedirs(a.out, exist_ok=True)

    def add(self, rec):
        self.buf.append(rec)
        if time.time() - self.last >= self.a.flush_seconds or len(self.buf) >= 5000:
            self.flush()

    def flush(self):
        if not self.buf:
            return
        now = dt.datetime.now(dt.timezone.utc)
        name = f"batch-{now:%Y%m%dT%H%M%S}-{socket.gethostname()}-{os.getpid()}.json"
        body = "\n".join(json.dumps(r) for r in self.buf).encode()
        if self.a.sink == "s3":
            self.s3.put_object(Bucket=self.a.bucket, Key=f"raw/stream/dt={now:%Y-%m-%d}/{name}", Body=body)
            where = f"s3://{self.a.bucket}/raw/stream/dt={now:%Y-%m-%d}/{name}"
        else:
            where = os.path.join(self.a.out, name)
            open(where, "wb").write(body)
        print(f"  wrote {len(self.buf)} events to {where}")
        self.buf, self.last = [], time.time()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--topic", default="smog.readings")
    ap.add_argument("--group", default="smog-sinks")
    ap.add_argument("--sink", choices=["local", "s3"], default="local")
    ap.add_argument("--out", default="stream_out")
    ap.add_argument("--bucket", default="smogscope-dl-455977")
    ap.add_argument("--profile", default="", help="AWS CLI profile (leave empty in CloudShell)")
    ap.add_argument("--flush-seconds", type=int, default=300)
    a = ap.parse_args()

    c = Consumer({"bootstrap.servers": a.bootstrap, "group.id": a.group, "auto.offset.reset": "earliest",
                  "enable.auto.commit": True})
    c.subscribe([a.topic], on_assign=lambda _c, parts: print("assigned partitions:", [p.partition for p in parts]))
    windows, sink, seen = collections.defaultdict(Rolling), Sink(a), 0

    def stop(*_):
        global RUN
        RUN = False
    signal.signal(signal.SIGINT, stop)

    while RUN:
        msg = c.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print("kafka error:", msg.error())
            continue
        e = json.loads(msg.value())
        t = dt.datetime.fromisoformat(e["event_time"])
        avg, spike = windows[e["location_id"]].add(t, float(e["value"]))
        e["rolling_1h"], e["spike"] = round(avg, 1), spike
        sink.add({k: e[k] for k in ("event_id", "location_id", "city", "parameter", "value", "event_time", "rolling_1h", "spike")})
        seen += 1
        if spike:
            print(f"!! SPIKE ALERT {e['city']} {e['event_time']}: rolling 1h PM2.5 {avg:.1f} ug/m3 (above {SPIKE:.0f} for 3+ readings)")
        elif seen % 60 == 0:
            print(f"{e['city']} {e['event_time']}  now {e['value']:6.1f}  rolling 1h {avg:6.1f} ug/m3  (partition {msg.partition()})")
    sink.flush()
    c.close()


if __name__ == "__main__":
    main()
