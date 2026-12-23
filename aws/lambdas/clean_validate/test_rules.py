"""Local tests for the validation rules. Run: python -m pytest -q (or python test_rules.py)"""
import os

import sys
import types

import pandas as pd

try:
    import boto3  # noqa: F401
except ImportError:  # allow running the tests on a laptop without the AWS SDK
    sys.modules["boto3"] = types.SimpleNamespace(client=lambda *a, **k: None)

os.environ.setdefault("BUCKET", "test-bucket")
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
import app  # noqa: E402


def air_frame(rows):
    cols = ["location_id", "sensors_id", "location", "datetime", "lat", "lon", "parameter", "units", "value"]
    return pd.DataFrame(rows, columns=cols)


def test_air_rules():
    rows = [
        [8664, 1, "Lahore", "2025-01-01T00:00:00+00:00", 31.5, 74.3, "pm25", "µg/m³", 180.0],   # good
        [8664, 1, "Lahore", "2025-01-01T00:00:00+00:00", 31.5, 74.3, "pm25", "µg/m³", 181.0],   # duplicate (first copy rejected)
        [8664, 1, "Lahore", "2025-01-01T01:00:00+00:00", 31.5, 74.3, "pm25", "µg/m³", -5.0],    # out of range
        [8664, 1, "Lahore", "2025-01-01T02:00:00+00:00", 31.5, 74.3, "pm25", "ppm", 10.0],      # bad unit
        [8664, 1, "Lahore", None, 31.5, 74.3, "pm25", "µg/m³", 10.0],                           # null key
        [8664, 2, "Lahore", "2025-01-01T00:00:00+00:00", 31.5, 74.3, "temperature", "c", 10.0], # out of scope
        [8664, 3, "Lahore", "2025-01-01T03:00:00+00:00", 31.5, 74.3, "PM10", "µg/m³", 300.0],   # good
    ]
    drift = pd.DataFrame({"foo": [1, 2]})
    clean, rej, st, drift_keys = app.validate_air([("a/f1.csv.gz", air_frame(rows)), ("a/bad.csv.gz", drift)],
                                                  ["pm25", "pm10"], "Lahore")
    assert st["rows_in"] == 7 and st["rows_out_of_scope"] == 1
    assert st["DUPLICATE"] == 1 and st["OUT_OF_RANGE"] == 1 and st["BAD_UNIT"] == 1 and st["NULL_KEY"] == 1
    assert st["rows_clean"] == 2 and len(rej) == 4
    assert st["rows_in"] == st["rows_clean"] + len(rej) + st["rows_out_of_scope"]
    assert drift_keys == ["a/bad.csv.gz"] and st["schema_drift_files"] == 1
    kept = clean[clean.parameter == "pm25"].iloc[0]
    assert kept.value_ugm3 == 181.0                     # latest copy wins
    assert str(kept.obs_date_pkt) == "2025-01-01" and kept.obs_time_pkt.hour == 5   # UTC+5


def test_weather_rules():
    def doc(dates, temps, winds):
        n = len(dates)
        return {"daily": {"time": dates, "temperature_2m_mean": temps, "temperature_2m_max": [20.0] * n,
                          "temperature_2m_min": [10.0] * n, "dew_point_2m_mean": [5.0] * n,
                          "relative_humidity_2m_mean": [60.0] * n, "wind_speed_10m_mean": winds,
                          "wind_speed_10m_max": [9.0] * n, "precipitation_sum": [0.0] * n}}
    older = doc(["2025-12-01", "2025-12-02"], [15.0, 16.0], [3.0, 4.0])
    newer = doc(["2025-12-02", "2025-12-03", "2025-12-04", "2025-12-05"], [16.5, 70.0, None, 14.0], [4.0, 2.0, None, 5.0])
    broken = {"daily": {"time": ["2025-12-01"]}}
    clean, rej, st, drift = app.validate_weather([("a.json", older), ("b.json", newer), ("c.json", broken)], "Lahore")
    assert drift == ["c.json"] and st["schema_drift_files"] == 1
    assert st["rows_in"] == 6 and st["rows_superseded"] == 1
    assert st["OUT_OF_RANGE"] == 1 and st["NULL_KEY"] == 1 and st["rows_clean"] == 3
    assert st["rows_in"] == st["rows_clean"] + len(rej) + st["rows_superseded"]
    assert clean[clean.obs_date.astype(str) == "2025-12-02"].temp_c.iloc[0] == 16.5     # newer file wins


if __name__ == "__main__":
    test_air_rules()
    test_weather_rules()
    print("all tests passed")
