"""Generate a JSON report for a date range and upload it to Dropbox via API.

The upload is what triggers the Power Automate cloud flow ("When a file is
created" in Dropbox). Data: hourly NYC weather from Open-Meteo, enriched with
the same derived columns as the Grafana job (temperature band, rain flag,
wind category).

Usage:
    python export_weather_json.py --start 2026-11-25 --end 2026-12-01
    python export_weather_json.py --start 2026-11-25 --end 2026-12-01 --no-upload

The Dropbox access token is read from the DROPBOX_ACCESS_TOKEN environment
variable and is never stored in the repository.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import date, datetime, timedelta, timezone

import requests

CITY = "New York City"
LAT, LON = 40.7128, -74.0060
OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
DROPBOX_UPLOAD_URL = "https://content.dropboxapi.com/2/files/upload"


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


def fetch_rows(start: date, end: date) -> list[dict]:
    params = {
        "latitude": LAT,
        "longitude": LON,
        "hourly": "temperature_2m,precipitation,wind_speed_10m,relative_humidity_2m",
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "timezone": "UTC",
    }
    resp = requests.get(OPEN_METEO_URL, params=params, timeout=30)
    resp.raise_for_status()
    h = resp.json()["hourly"]
    rows = []
    for i, t in enumerate(h["time"]):
        temp = h["temperature_2m"][i]
        if temp is None:
            continue
        precip = float(h["precipitation"][i] or 0.0)
        wind = float(h["wind_speed_10m"][i] or 0.0)
        rows.append(
            {
                "time": t + ":00Z",
                "temperature_c": float(temp),
                "precipitation_mm": precip,
                "wind_kmh": wind,
                "humidity_pct": float(h["relative_humidity_2m"][i] or 0.0),
                "temp_band": temp_band(float(temp)),
                "rain_flag": 1 if precip >= 0.1 else 0,
                "wind_category": wind_category(wind),
            }
        )
    return rows


def build_report(rows: list[dict], start: date, end: date) -> dict:
    return {
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
        "city": CITY,
        "period": {"start": start.isoformat(), "end": end.isoformat()},
        "row_count": len(rows),
        "rows": rows,
    }


def upload_to_dropbox(payload: bytes, filename: str, token: str) -> dict:
    arg = {
        "path": f"/{filename}",
        "mode": "add",
        "autorename": True,
        "mute": False,
    }
    resp = requests.post(
        DROPBOX_UPLOAD_URL,
        headers={
            "Authorization": f"Bearer {token}",
            "Dropbox-API-Arg": json.dumps(arg),
            "Content-Type": "application/octet-stream",
        },
        data=payload,
        timeout=60,
    )
    resp.raise_for_status()
    return resp.json()


def main() -> int:
    ap = argparse.ArgumentParser()
    yesterday = date.today() - timedelta(days=1)
    ap.add_argument("--start", type=date.fromisoformat, default=yesterday - timedelta(days=6))
    ap.add_argument("--end", type=date.fromisoformat, default=yesterday)
    ap.add_argument("--no-upload", action="store_true", help="only write the JSON locally")
    ap.add_argument(
        "--out-dir",
        default=os.environ.get("EXPORT_DIR", "."),
        help="folder for the local copy of the JSON (default: current folder or $EXPORT_DIR)",
    )
    args = ap.parse_args()

    if args.end < args.start:
        print("--end must not be before --start", file=sys.stderr)
        return 2

    rows = fetch_rows(args.start, args.end)
    if not rows:
        print("No data for this period.", file=sys.stderr)
        return 1

    report = build_report(rows, args.start, args.end)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    filename = f"weather_{args.start}_{args.end}_{stamp}.json"
    payload = json.dumps(report, indent=2).encode("utf-8")

    os.makedirs(args.out_dir, exist_ok=True)
    local_path = os.path.join(args.out_dir, filename)
    with open(local_path, "wb") as f:
        f.write(payload)
    print(f"Wrote {local_path}: {len(rows)} rows for {args.start}..{args.end}")

    if args.no_upload:
        return 0

    token = os.environ.get("DROPBOX_ACCESS_TOKEN")
    if not token:
        print("Set DROPBOX_ACCESS_TOKEN to upload.", file=sys.stderr)
        return 2
    meta = upload_to_dropbox(payload, filename, token)
    print(f"Uploaded to Dropbox as {meta['path_display']} ({meta['size']} bytes)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
