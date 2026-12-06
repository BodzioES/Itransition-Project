"""Data-quality checks for the exported weather JSON, using Great Expectations (1.x).

Usage:
    python dq_check.py                      # newest weather_*.json in the data folder
    python dq_check.py --file weather_x.json
    python dq_check.py --bad                # same data, deliberately corrupted (demo of failures)

The same functions are used by discord_dq_bot.py.
"""
from __future__ import annotations

import argparse
import glob
import json
import os
import sys
from datetime import datetime, timezone

import pandas as pd

EXPECTED_COLUMNS = [
    "time", "temperature_c", "precipitation_mm", "wind_kmh",
    "humidity_pct", "temp_band", "rain_flag", "wind_category",
]


# ----------------------------------------------------------------------------
# Loading data
# ----------------------------------------------------------------------------
def find_latest_file(data_dir: str) -> str:
    files = glob.glob(os.path.join(data_dir, "weather_*.json"))
    if not files:
        raise FileNotFoundError(f"No weather_*.json file found in: {data_dir}")
    return max(files, key=os.path.getmtime)


def load_dataframe(path: str) -> pd.DataFrame:
    with open(path, "r", encoding="utf-8") as f:
        payload = json.load(f)
    return pd.DataFrame(payload["rows"])


def corrupt(df: pd.DataFrame) -> pd.DataFrame:
    """Return a copy with deliberate problems (for the demo)."""
    bad = df.copy()
    n = len(bad)
    # 1) missing values in temperature (~15 %)
    bad.loc[bad.index[:: 7], "temperature_c"] = None
    # 2) impossible humidity and negative wind
    bad.loc[bad.index[3], "humidity_pct"] = 150.0
    bad.loc[bad.index[5], "humidity_pct"] = -10.0
    bad.loc[bad.index[8], "wind_kmh"] = -5.0
    # 3) temperature outliers (shifts mean / stdev)
    for i in range(10, min(n, 40), 3):
        bad.loc[bad.index[i], "temperature_c"] = 99.0
    # 4) duplicated timestamp
    if n > 20:
        bad.loc[bad.index[20], "time"] = bad.loc[bad.index[19], "time"]
    # 5) unknown category
    bad.loc[bad.index[12], "temp_band"] = "boiling"
    return bad


# ----------------------------------------------------------------------------
# Great Expectations
# ----------------------------------------------------------------------------
def build_suite():
    import great_expectations as gx
    import great_expectations.expectations as gxe

    suite = gx.ExpectationSuite(name="weather_dq_suite")
    add = suite.add_expectation

    # --- structure ---
    add(gxe.ExpectTableColumnsToMatchSet(column_set=EXPECTED_COLUMNS, exact_match=True))
    add(gxe.ExpectTableRowCountToBeBetween(min_value=24, max_value=1000))

    # --- nulls ---
    for col in EXPECTED_COLUMNS:
        add(gxe.ExpectColumnValuesToNotBeNull(column=col))

    # --- uniqueness ---
    add(gxe.ExpectColumnValuesToBeUnique(column="time"))

    # --- valid ranges (row level) ---
    add(gxe.ExpectColumnValuesToBeBetween(column="temperature_c", min_value=-40, max_value=45))
    add(gxe.ExpectColumnValuesToBeBetween(column="humidity_pct", min_value=0, max_value=100))
    add(gxe.ExpectColumnValuesToBeBetween(column="wind_kmh", min_value=0, max_value=150))
    add(gxe.ExpectColumnValuesToBeBetween(column="precipitation_mm", min_value=0, max_value=100))

    # --- distributions (column level) ---
    add(gxe.ExpectColumnMeanToBeBetween(column="temperature_c", min_value=-15, max_value=35))
    add(gxe.ExpectColumnStdevToBeBetween(column="temperature_c", min_value=0.5, max_value=12))
    add(gxe.ExpectColumnMeanToBeBetween(column="humidity_pct", min_value=20, max_value=95))
    add(gxe.ExpectColumnMeanToBeBetween(column="wind_kmh", min_value=0, max_value=40))
    add(gxe.ExpectColumnMeanToBeBetween(column="rain_flag", min_value=0, max_value=0.5))

    # --- allowed categories ---
    add(gxe.ExpectColumnValuesToBeInSet(
        column="temp_band", value_set=["freezing", "cold", "mild", "warm", "hot"]))
    add(gxe.ExpectColumnValuesToBeInSet(
        column="wind_category", value_set=["calm", "breeze", "windy", "storm"]))
    add(gxe.ExpectColumnValuesToBeInSet(column="rain_flag", value_set=[0, 1]))
    return suite


def run_validation(df: pd.DataFrame) -> list[dict]:
    """Validate the dataframe, return one simple dict per expectation."""
    import great_expectations as gx

    context = gx.get_context(mode="ephemeral")
    source = context.data_sources.add_pandas("weather_source")
    asset = source.add_dataframe_asset("weather_asset")
    batch_def = asset.add_batch_definition_whole_dataframe("whole_df")
    batch = batch_def.get_batch(batch_parameters={"dataframe": df})

    result = batch.validate(build_suite())

    rows: list[dict] = []
    for r in result.results:
        d = r.to_json_dict()
        cfg = d.get("expectation_config", {})
        kw = cfg.get("kwargs", {})
        res = d.get("result", {}) or {}
        rows.append({
            "check": cfg.get("type", "?"),
            "column": kw.get("column", "(table)"),
            "success": bool(d.get("success")),
            "observed": res.get("observed_value"),
            "unexpected_count": res.get("unexpected_count"),
            "unexpected_percent": res.get("unexpected_percent"),
            "kwargs": {k: v for k, v in kw.items() if k not in ("column", "batch_id")},
        })
    return rows


# ----------------------------------------------------------------------------
# Report
# ----------------------------------------------------------------------------
def _pretty(name: str) -> str:
    name = name.replace("expect_", "").replace("_", " ")
    return name


def format_report(rows: list[dict], source: str, df: pd.DataFrame, bad: bool) -> tuple[str, str]:
    """Return (short_text_for_chat, full_text_for_file)."""
    failed = [r for r in rows if not r["success"]]
    ok = len(rows) - len(failed)
    status = "PASSED" if not failed else "FAILED"
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")

    head = [
        f"DATA QUALITY REPORT - {status}",
        f"File:  {source}{'  [DELIBERATELY CORRUPTED]' if bad else ''}",
        f"Time:  {now}",
        f"Rows:  {len(df)}   Checks: {len(rows)}   Passed: {ok}   Failed: {len(failed)}",
    ]

    def line(r: dict) -> str:
        extra = ""
        if r["unexpected_count"]:
            pct = r["unexpected_percent"]
            extra = f" | bad values: {r['unexpected_count']}" + (f" ({pct:.1f}%)" if pct is not None else "")
        elif r["observed"] is not None and not r["success"]:
            obs = r["observed"]
            if isinstance(obs, float):
                obs = round(obs, 2)
            extra = f" | observed: {obs}"
        limits = {k: v for k, v in r["kwargs"].items() if k in ("min_value", "max_value")}
        lim = f" | limits: {limits}" if limits and not r["success"] else ""
        return f"[{'PASS' if r['success'] else 'FAIL'}] {r['column']}: {_pretty(r['check'])}{extra}{lim}"

    short = head + [""]
    if failed:
        short.append("Failed checks:")
        short += [line(r) for r in failed[:12]]
        if len(failed) > 12:
            short.append(f"... and {len(failed) - 12} more (see attached file)")
    else:
        short.append("All checks passed (nulls, ranges, distributions, categories, uniqueness).")

    full = head + ["", "All checks:"] + [line(r) for r in rows]
    return "\n".join(short), "\n".join(full)


def run_and_report(path: str, bad: bool = False) -> dict:
    df = load_dataframe(path)
    if bad:
        df = corrupt(df)
    rows = run_validation(df)
    short, full = format_report(rows, os.path.basename(path), df, bad)
    return {
        "success": all(r["success"] for r in rows),
        "short": short,
        "full": full,
        "failed": sum(1 for r in rows if not r["success"]),
        "total": len(rows),
    }


# ----------------------------------------------------------------------------
def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--file", help="path to a weather_*.json file")
    ap.add_argument("--data-dir", default=os.environ.get("DQ_DATA_DIR", "data"))
    ap.add_argument("--bad", action="store_true", help="corrupt the data on purpose")
    args = ap.parse_args()

    path = args.file or find_latest_file(args.data_dir)
    out = run_and_report(path, bad=args.bad)
    print(out["full"])
    return 0 if out["success"] else 1


if __name__ == "__main__":
    sys.exit(main())
