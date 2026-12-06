# Integrations (Grafana, Great Expectations, Power Automate)


This document describes three independent integrations built on the project's weather data: hourly
NYC weather from the Open-Meteo API, enriched with derived columns. Each integration is self-contained
and can be run separately from the core Fabric pipeline.

Author: WPISZ IMIĘ I NAZWISKO (Itransition Data Engineering course)

## Overview

| Integration | Goal | Tools | Video |
|-------------|------|-------|-------|
| Grafana | Export enriched weather data periodically to a separate time-series database and visualize it in Grafana | Python, InfluxDB Cloud Serverless, Grafana Cloud, GitHub Actions | https://www.loom.com/share/9bf8074d690546fc9735f9e7b4ba3e72 |
| Great Expectations + Discord | Define data-quality checks with Great Expectations and trigger a data-quality report from a Discord bot | Python 3.12, Great Expectations 1.x, pandas, discord.py | https://www.loom.com/share/11740a1a929b4456bc52e4179bcdc3fc |
| Power Automate | Export a JSON file for a period, upload it via API to Dropbox, and let a cloud flow e-mail the report and send a notification | Python, Dropbox API, Power Automate, Office 365 Outlook, Gmail mobile app | https://www.loom.com/share/6d80401ed0f04d0cbef3ff5025914276 |

## Shared data

All three integrations use the same JSON report structure:

```json
{
  "generated_at": "...",
  "city": "...",
  "period": { "start": "...", "end": "..." },
  "row_count": 0,
  "rows": [
    {
      "time": "...",
      "temperature_c": 0.0,
      "precipitation_mm": 0.0,
      "wind_kmh": 0.0,
      "humidity_pct": 0.0,
      "temp_band": "...",
      "rain_flag": 0,
      "wind_category": "..."
    }
  ]
}
```

Derived columns added by the enrichment step:

| Column | Rule |
|--------|------|
| `temp_band` | `freezing` < 0 C, `cold` < 10, `mild` < 20, `warm` < 28, else `hot` |
| `rain_flag` | `1` if precipitation >= 0.1 mm, else `0` |
| `wind_category` | `calm` < 12 km/h, `breeze` < 29, `windy` < 50, else `storm` |

---

## Integration 1 — Grafana

### Goal

Add weather data, implement an external job that periodically gets and exports enriched weather data
into a separate time-series database, and build a Grafana dashboard.

### How it works

1. The GitHub Actions workflow `.github/workflows/weather_to_influx.yml` runs on the cron schedule
   `17 */3 * * *` (every 3 hours, UTC) and can also be started manually (`workflow_dispatch`).
2. The workflow runs `integrations/grafana_weather/weather_to_influx.py --past-days 3`.
3. The script fetches hourly weather for New York City (lat 40.7128, lon -74.0060) from Open-Meteo
   and enriches it with `temp_band`, `rain_flag` and `wind_category`.
4. It writes the result to InfluxDB Cloud Serverless, bucket `weather`:
   * measurement `weather_nyc` — tags: `city`, `temp_band`, `wind_category`; fields:
     `temperature_c`, `precipitation_mm`, `wind_kmh`, `humidity_pct`, `rain_flag`,
   * measurement `weather_job_runs` — field `rows_written`, one point per run.
5. Grafana Cloud reads the data with SQL (data source "InfluxDB Cloud Serverless"). The dashboard
   "NYC Weather - Urban Analytics" has 5 panels: Temperature (C), Precipitation (mm), Wind speed
   (km/h), Hours by temperature band, Last job runs.

### Secrets

GitHub repository secrets: `INFLUX_URL`, `INFLUX_TOKEN`, `INFLUX_ORG`, `INFLUX_BUCKET`.

### Files

| File | Purpose |
|------|---------|
| `integrations/grafana_weather/weather_to_influx.py` | Fetch, enrich and write weather data to InfluxDB |
| `integrations/grafana_weather/requirements.txt` | `requests`, `influxdb-client` |
| `.github/workflows/weather_to_influx.yml` | Scheduled and manual GitHub Actions workflow |

### How to run

* Scheduled / cloud: GitHub -> Actions -> "Weather to InfluxDB" -> Run workflow.
* Local dry run: `python weather_to_influx.py --past-days 3 --dry-run`.

### Example dashboard SQL

```sql
SELECT time, temperature_c FROM weather_nyc WHERE $__timeFilter(time) ORDER BY time;

SELECT temp_band, COUNT(*) AS hours FROM weather_nyc WHERE $__timeFilter(time)
GROUP BY temp_band ORDER BY hours DESC;

SELECT time, rows_written FROM weather_job_runs ORDER BY time DESC LIMIT 5;
```

### Screenshot

![Grafana dashboard NYC Weather](docs/screenshots/grafana.png)

### What the video shows

* The workflow file with the cron schedule.
* The enrichment code.
* Scheduled runs plus a manual run in GitHub Actions.
* Query results in InfluxDB Data Explorer.
* The Grafana dashboard before and after the run (a new row in "Last job runs").

### Notes / deviations

* InfluxDB Cloud Free keeps data for 30 days, so the job loads a recent window (last 3 days).
* GitHub scheduled runs can be delayed.
* Grafana Cloud was used on a trial.

---

## Integration 2 — Great Expectations + Discord

### Goal

Use Great Expectations to define data-quality checks (distributions, nulls, etc.) and a user-friendly
trigger (a message to a Discord bot) that produces a report on data quality and failures.

### How it works

1. A Discord bot (`integrations/great_expectations_discord/discord_dq_bot.py`, `discord.py`) runs
   locally.
2. The user writes `!dq` in a Discord channel.
3. The bot takes the newest `weather_*.json` file (by file modification time) from the folder given
   in the environment variable `DQ_DATA_DIR` and runs
   `integrations/great_expectations_discord/dq_check.py`.
4. The command `!dq bad` does the same on a deliberately corrupted in-memory copy of the data
   (missing temperatures, impossible humidity and wind values, duplicated timestamp, unknown
   category) to demonstrate failures.
5. `dq_check.py` loads the JSON into a pandas DataFrame and validates it with Great Expectations 1.x
   using an `ExpectationSuite` of 23 expectations:
   * exact column set;
   * row count between 24 and 1000;
   * no nulls in all 8 columns;
   * unique `time`;
   * value ranges (temperature -40..45 C, humidity 0..100, wind 0..150 km/h, precipitation
     0..100 mm);
   * distributions (mean and standard deviation of temperature, mean of humidity, wind and
     `rain_flag` within limits);
   * allowed categories for `temp_band`, `wind_category` and `rain_flag`.
6. The bot replies with a summary (PASSED/FAILED, number of passed checks, list of failed checks
   with bad-value counts and limits) and attaches a full report file `dq_report.txt`. The report is
   about data quality, not the raw weather data.

### Configuration

* `DISCORD_TOKEN` — bot token, read from an environment variable; never stored in the repo.
* `DQ_DATA_DIR` — folder with the weather JSON files.
* The "Message Content Intent" must be enabled for the bot in the Discord Developer Portal.

### Files

`integrations/great_expectations_discord/`:

| File | Purpose |
|------|---------|
| `dq_check.py` | Great Expectations checks over the weather JSON |
| `discord_dq_bot.py` | Discord bot with the `!dq` and `!dq bad` commands |
| `requirements.txt` | `great-expectations`, `pandas`, `discord.py` |

### How to run

```bash
# CLI check without Discord
python dq_check.py --data-dir <folder> [--bad]

# Discord bot
python discord_dq_bot.py
```

### Expected results on the sample data

| Command | Result |
|---------|--------|
| `!dq` | PASSED 23/23 |
| `!dq bad` | FAILED, 16/23 passed, 7 failed checks |

### Screenshot

![Discord bot data quality report](docs/screenshots/discord.png)

### What the video shows

* The data folder.
* The expectation definitions in `dq_check.py`.
* Starting the bot.
* `!dq` and `!dq bad` in Discord with the replies and the attached report.

### Notes / deviations

* Python 3.12 virtual environment was used (Great Expectations supports Python 3.10-3.14).
* On the Windows machine used, Windows Application Control blocked the newest pandas build, so these
  versions were pinned: numpy 2.1.3, pandas 2.2.3, scipy 1.14.1.
* The bot runs locally while the demo is recorded.

---

## Integration 3 — Power Automate

### Goal

Generate a JSON file from the data for some period and upload it via API to Dropbox; a Power Automate
cloud flow triggers on the new file, reads its content as JSON, generates e-mails with the date in
the subject and a formatted body with the first rows, and sends a notification to one fixed account.

### How it works

1. `integrations/power_automate_dropbox/export_weather_json.py` (args: `--start`, `--end`,
   `--out-dir`, `--no-upload`) fetches Open-Meteo data for the period, builds the JSON report, saves
   a local copy and uploads it via the Dropbox API
   (`content.dropboxapi.com/2/files/upload`) into the app folder `/Apps/urban-analytics-export`.
   The access token comes from the environment variable `DROPBOX_ACCESS_TOKEN` (never stored in the
   repo).
2. The Power Automate cloud flow "Weather JSON from Dropbox" runs these steps:
   1. Dropbox "When a file is created" (folder `/Apps/urban-analytics-export`)
   2. Dropbox "Get file content"
   3. "Parse JSON" — content expression:
      `json(base64ToString(body('Get_file_content')?['$content']))`, because Dropbox returns binary
      content
   4. "Create HTML table" — first 5 rows: `take(body('Parse_JSON')?['rows'], 5)`, columns Time,
      Temp (C), Rain (mm), Wind (km/h), Band
   5. Office 365 Outlook "Send an email (V2)" — subject `Weather report <yyyy-MM-dd>`
      (`formatDateTime(utcNow(), 'yyyy-MM-dd')`), the HTML table in the body, sent to the fixed Gmail
      "super-admin" address
   6. A second "Send an email (V2)" — subject `NOTIFICATION: new weather report` and the file name,
      which the Gmail mobile app shows as a push notification on the phone.

### Files

| File | Purpose |
|------|---------|
| `integrations/power_automate_dropbox/export_weather_json.py` | Fetch, build, save and upload the JSON report |

### How to run

```bash
# set DROPBOX_ACCESS_TOKEN first
python export_weather_json.py [--start YYYY-MM-DD --end YYYY-MM-DD] [--out-dir <folder>]
```

Without dates, the script exports the last 7 days ending yesterday.

### Screenshot

![E-mail sent by the Power Automate flow](docs/screenshots/email.png)

### What the video shows

* The Dropbox folder.
* The flow steps and run history.
* Running the export script.
* The new file in Dropbox.
* The flow run (all steps succeeded).
* The e-mail with the date in the subject and the 5-row table.
* The push notification on the phone.

### Notes / deviations

* (a) The Gmail connector could not be used in the flow: Google blocks combining consumer Gmail
  accounts with Dropbox in Power Automate ("Flow violates Google data governance policies"), so the
  university Outlook account sends the e-mails to the Gmail address.
* (b) The Power Automate mobile app was retired on 31 August 2026, so the "Send me a mobile
  notification" action no longer delivers. The instructor confirmed on Discord that skipping it or
  using another service that delivers messages is acceptable; push notifications are delivered by
  the Gmail mobile app instead.
* (c) The Dropbox trigger polls, so the flow starts 1-5 minutes after the upload.
* (d) Dropbox access tokens are short-lived and have to be regenerated before a demo.

---

## Security

* No secrets are stored in the repository.
* Tokens and credentials are read only from environment variables or GitHub Secrets
  (`INFLUX_URL`, `INFLUX_TOKEN`, `INFLUX_ORG`, `INFLUX_BUCKET`, `DISCORD_TOKEN`,
  `DROPBOX_ACCESS_TOKEN`).
* No token value appears in this document or in the integration code.
