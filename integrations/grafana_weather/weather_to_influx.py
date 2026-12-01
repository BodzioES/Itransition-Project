"""Periodic external job: Open-Meteo -> enrichment -> InfluxDB Cloud.

Runs outside Fabric (GitHub Actions). Fetches the last few days of hourly
weather for New York City, enriches every hour with derived categories and
writes the result to a time-series database. Grafana reads from there.

Credentials come only from environment variables (GitHub Secrets):
    INFLUX_URL, INFLUX_TOKEN, INFLUX_ORG, INFLUX_BUCKET
"""
from __future__ import annotations

import argparse
import os
import sys
from datetime import datetime, timezone

import requests

CITY = "New York City"
LAT, LON = 40.7128, -74.0060
OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
MEASUREMENT = "weather_nyc"
RUNS_MEASUREMENT = "weather_job_runs"


def fetch_hourly(past_days: int) -> list[dict]:
    """Return hourly records (UTC) up to the current hour."""
    params = {
        "latitude": LAT,
        "longitude": LON,
        "hourly": "temperature_2m,precipitation,wind_speed_10m,relative_humidity_2m",
        "past_days": past_days,
        "forecast_days": 1,
        "timezone": "UTC",
    }
    resp = requests.get(OPEN_METEO_URL, params=params, timeout=30)
    resp.raise_for_status()
    h = resp.json()["hourly"]
    now = datetime.now(timezone.utc).replace(tzinfo=None, minute=0, second=0, microsecond=0)
    rows = []
    for i, t in enumerate(h["time"]):
        ts = datetime.fromisoformat(t)
        if ts > now:  # skip forecast hours, keep observations only
            continue
        if h["temperature_2m"][i] is None:
            continue
        rows.append(
            {
                "time": ts.replace(tzinfo=timezone.utc),
                "temperature_c": float(h["temperature_2m"][i]),
                "precipitation_mm": float(h["precipitation"][i] or 0.0),
                "wind_kmh": float(h["wind_speed_10m"][i] or 0.0),
                "humidity_pct": float(h["relative_humidity_2m"][i] or 0.0),
            }
        )
    return rows


def temp_band(t: float) -> str:
    if t < 0:
        return "freezing"
    if t < 10:
        return "cold"
    if t < 20:
        return "mild"
    if t < 28:
        return "warm"
    return "hot"


def wind_category(kmh: float) -> str:
    if kmh < 12:
        return "calm"
    if kmh < 29:
        return "breeze"
    if kmh < 50:
        return "windy"
    return "storm"


def enrich(row: dict) -> dict:
    """Add derived columns: temperature band, rain flag, wind category."""
    out = dict(row)
    out["temp_band"] = temp_band(row["temperature_c"])
    out["rain_flag"] = 1 if row["precipitation_mm"] >= 0.1 else 0
    out["wind_category"] = wind_category(row["wind_kmh"])
    return out


def to_points(rows: list[dict]):
    from influxdb_client import Point, WritePrecision

    points = []
    for r in rows:
        points.append(
            Point(MEASUREMENT)
            .tag("city", CITY)
            .tag("temp_band", r["temp_band"])
            .tag("wind_category", r["wind_category"])
            .field("temperature_c", r["temperature_c"])
            .field("precipitation_mm", r["precipitation_mm"])
            .field("wind_kmh", r["wind_kmh"])
            .field("humidity_pct", r["humidity_pct"])
            .field("rain_flag", r["rain_flag"])
            .time(r["time"], WritePrecision.S)
        )
    return points


def write_to_influx(rows: list[dict]) -> None:
    from influxdb_client import InfluxDBClient, Point, WritePrecision
    from influxdb_client.client.write_api import SYNCHRONOUS

    url = os.environ["INFLUX_URL"]
    token = os.environ["INFLUX_TOKEN"]
    org = os.environ["INFLUX_ORG"]
    bucket = os.environ["INFLUX_BUCKET"]

    with InfluxDBClient(url=url, token=token, org=org) as client:
        write_api = client.write_api(write_options=SYNCHRONOUS)
        write_api.write(bucket=bucket, record=to_points(rows))
        # one point per job run -> lets the dashboard show "last refresh"
        run = (
            Point(RUNS_MEASUREMENT)
            .tag("city", CITY)
            .field("rows_written", len(rows))
            .time(datetime.now(timezone.utc), WritePrecision.S)
        )
        write_api.write(bucket=bucket, record=run)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--past-days", type=int, default=3)
    ap.add_argument("--dry-run", action="store_true", help="print rows, do not write")
    args = ap.parse_args()

    rows = [enrich(r) for r in fetch_hourly(args.past_days)]
    if not rows:
        print("No rows fetched - nothing to write.", file=sys.stderr)
        return 1
    print(f"Fetched and enriched {len(rows)} hourly rows "
          f"({rows[0]['time']:%Y-%m-%d %H:%M} .. {rows[-1]['time']:%Y-%m-%d %H:%M} UTC)")

    if args.dry_run:
        for r in rows[-5:]:
            print(r)
        return 0

    write_to_influx(rows)
    print(f"Wrote {len(rows)} points to InfluxDB bucket '{os.environ['INFLUX_BUCKET']}'.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
