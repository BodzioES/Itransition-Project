# Urban Analytics — Microsoft Fabric Data Engineering Platform

An end-to-end **Microsoft Fabric** data engineering project that turns **four public data domains
(plus the NYC TLC taxi zone lookup)** into a single, governed analytical model. Raw data lands in a
Bronze lakehouse, is cleansed and validated in a Silver lakehouse, and is modelled into a **star
schema** in `UrbanAnalyticsWarehouse`, which feeds a **Direct Lake** semantic model and a Power BI
report.

Ingestion, transformation, the data-quality gate, the warehouse load and a daily schedule are
orchestrated by one master pipeline, `pl_master_e2e`.

## Documentation map

| Document | What it covers |
|----------|----------------|
| **README.md** (this file) | Project overview, architecture, orchestration, sources, star schema, report, how to run |
| **[docs/data_dictionary.md](docs/data_dictionary.md)** | Column-by-column dictionary of all eight Gold tables with exact warehouse types and keys |
| **[docs/governance.md](docs/governance.md)** | Target governance policy: RBAC, PII/classification, audit-log retention, secrets |
| **[docs/architecture_decisions.md](docs/architecture_decisions.md)** | Why PySpark instead of Dataflow Gen2, data-scope limits, the DQ gate, and how to add a source |
| **[integrations/weather_timeseries/README.md](integrations/weather_timeseries/README.md)** | Additional integration: Open-Meteo weather enriched with taxi and PM2.5 data, loaded by a scheduled job into a KQL Eventhouse time-series database, with a Real-Time Dashboard |

---

## Architecture

The solution follows the **Medallion architecture** (Bronze → Silver → Gold) and separates compute
from storage: two lakehouses hold Delta tables, while a Fabric Warehouse holds the dimensional model
consumed by Power BI.

```
Public APIs / HTTP endpoints
        │
        ▼
┌──────────────────┐   ┌──────────────────┐   ┌────────────────────────┐
│ Lakehouse_Bronze │──▶│ Lakehouse_Silver │──▶│ UrbanAnalyticsWarehouse│
│  raw Delta/Files │   │ cleansed + DQ    │   │  star schema (T-SQL)   │
└──────────────────┘   └──────────────────┘   └───────────┬────────────┘
                                                         ▼
                                              UrbanAnalytics_SemanticModel (Direct Lake)
                                                         │
                                                         ▼
                                              UrbanAnalytics_Dashboard
```

The Fabric **lineage view** shows the real dependency graph: HTTP sources and notebooks feed
`pl_master_ingest_bronze`, which writes to `Lakehouse_Bronze`; the transformation notebooks and the
quality gate feed `pl_master_transform_silver`, which writes to `Lakehouse_Silver`;
`pl_master_load_gold` executes the T-SQL procedures, and the semantic model / report sit downstream.

![Fabric lineage view of the Urban Analytics workspace: ingestion notebooks and pl_ingest_nyc_taxi feed pl_master_ingest_bronze, transformation notebooks and nb_validate_data_quality feed pl_master_transform_silver, both lakehouses feed pl_master_load_gold, and pl_master_e2e orchestrates all three stages. UrbanAnalyticsWarehouse then feeds the semantic model and the Power BI report.](docs/screenshots/FLOW_TREE.png)

*Figure 1 — End-to-end lineage. `nb_validate_data_quality` sits inside the Silver stage: no Gold table is loaded unless the quality gate passes.*

---

## Orchestration

`pl_master_e2e` is the single entry point. It runs three child pipelines strictly in sequence, each
gated on `Succeeded` of the previous activity:

| Stage | Pipeline | Activities |
|-------|----------|------------|
| 1. Bronze | `pl_master_ingest_bronze` | `Invoke_NYC_Taxi` → `Run_OpenAQ_Ingest` → `Run_GDP_Ingest` → `Run_FX_Ingest` → `Ingest_NYC_Zones` |
| 2. Silver | `pl_master_transform_silver` | `Transform_NYC_Taxi` → `Transform_OpenAQ` → `Transform_FX` → `Transform_GDP` (ends with the DQ gate) |
| 3. Gold | `pl_master_load_gold` | `Load_Gold_Dimensions` → `Load_Gold_Fact_Taxi` and `Load_Gold_Air_Quality` |

`pl_ingest_nyc_taxi` is a parameterised pipeline (`months_list`, default
`["2024-01","2024-02","2024-03"]`) that runs a **parallel ForEach** over the months and copies
`yellow_tripdata_<YYYY-MM>.parquet` from the NYC TLC CloudFront endpoint into
`Lakehouse_Bronze/Files/nyc_taxi`. A failure in the DQ gate stops the run before the warehouse is
touched, and Fabric keeps per-activity status, duration and input/output for every execution.

![Run history of pl_master_e2e in Fabric: Run_Bronze_Ingestion, Run_Silver_Transform and Run_Gold_Warehouse all succeeded, with durations of 4m 19s, 4m 21s and 1m 5s respectively.](docs/screenshots/photo-5.png)

*Figure 2 — A successful end-to-end run. This run history is the project's operational observability view: status, start time, duration and input/output per activity.*

### Scheduled refresh (Phase 5)

`pl_master_e2e` carries an **active daily schedule**:

| Setting | Value |
|---------|-------|
| Frequency | Every day |
| Time of day | **06:00** |
| Time zone | **(UTC+01:00) Brussels, Copenhagen, Madrid, Paris** |
| Job type | Pipeline |
| Status | **Active** |
| Schedule ID | `60bd33aa-29e4-49f1-8575-641ed4ca51a7` |

The core pipeline runs at **06:00**, the weather notebook `nb_ingest_weather_kql` at **07:30** and
the reference dataflow `df_ingest_fx_ecb` at **08:00** — all in **UTC+01:00** — so the three jobs do
not overlap.

Each morning the scheduler runs the full Bronze → Silver → Gold chain, so the warehouse and the
report are refreshed before the working day starts. Because the DQ gate is part of the Silver stage,
a bad nightly load fails the run and leaves the previous Gold snapshot intact. **Failure
notifications are configured: if a scheduled run fails, Fabric sends an e-mail to the project owner**
(the recipient is set in the *Failure notifications* field, visible in the screenshot below).

![Fabric schedule pane for pl_master_e2e: an active schedule named "Every day" running at 06:00 in the (UTC+01:00) Brussels, Copenhagen, Madrid, Paris time zone, job type Pipeline, and the Failure notifications field filled in with the project owner's account.](docs/screenshots/schedule.png)

*Figure 3 — Phase 5: the daily 06:00 (UTC+01:00) schedule with e-mail failure notifications. The
scheduler is the normal operating mode; ad-hoc runs remain available for backfills and testing.*

---

## Data sources

| # | Source | API / endpoint | Granularity | Volume |
|---|--------|----------------|-------------|--------|
| 1 | **NYC TLC Yellow Taxi, Q1 2024** | `https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-0{1,2,3}.parquet` | one row per trip | ≈ **9.55 M** raw rows → **8,576,986** cleaned trips in Gold |
| 2 | **OpenAQ v3 — NYC air quality** | `https://api.openaq.org/v3/locations` + `/v3/sensors/{id}/days` | daily averages per sensor (PM2.5, NO2) | 25 sensors max, 2024-01-01 → 2026-01-01 |
| 3 | **ECB — USD/EUR reference rate** | `https://data-api.ecb.europa.eu/service/data/EXR/D.USD.EUR.SP00.A?format=csvdata` | daily | ≈ 7.1 k daily observations (1999–2026) |
| 4 | **World Bank — US GDP** | `https://api.worldbank.org/v2/country/USA/indicator/NY.GDP.MKTP.CD` | yearly | 66 annual observations (1960–2025) |
| 5 | **NYC TLC taxi zone lookup** | `https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv` | one row per zone | 265 zones |

All sources are public and key-less, except OpenAQ v3, which requires an API key (see
[Security](#security-notes)).

---

## Medallion layers (summary)

| Layer | Item | What it holds |
|-------|------|---------------|
| **Bronze** | `Lakehouse_Bronze` | Raw Parquet files (`Files/nyc_taxi`) and raw Delta tables: `openaq_locations_bronze`, `openaq_measurements_bronze`, `gdp_bronze`, `fx_usd_eur_bronze`, `nyc_taxi_zones_bronze`. Re-runs overwrite with `overwriteSchema`. |
| **Silver** | `Lakehouse_Silver` | Typed, de-duplicated Delta tables: `nyc_taxi_silver`, `openaq_silver`, `openaq_measurements_silver`, `fx_usd_eur_silver`, `gdp_silver`, `nyc_taxi_zones_silver`, plus the audit table `data_quality_logs`. |
| **Gold** | `UrbanAnalyticsWarehouse` | Star schema built by T-SQL stored procedures reading Silver through three-part names (`[Lakehouse_Silver].[dbo].[...]`). |

---

## Data quality gate

`nb_validate_data_quality` runs as the last step of the Silver stage (it is `%run` from
`nb_transform_gdp`). Its `SilverQualitySuite` framework — modelled on Great Expectations — provides
`expect_row_count_between`, `expect_not_null`, `expect_between`, `expect_in_set` and
`expect_unique`, applied to all five Silver tables (taxi, OpenAQ measurements, FX, GDP, zones).

Every run appends **one row per table** to the audit Delta table **`data_quality_logs`**
(`run_timestamp_utc`, `table_name`, `validation_passed`, `evaluated/successful/failed_expectations`,
`details_json`), optionally posts a PASSED/FAILED message to a Discord/Teams webhook, and raises
`RuntimeError` when `fail_pipeline_on_error = True` — which fails the Silver activity and blocks
`pl_master_load_gold`.

![Contents of the data_quality_logs audit table: 30 rows of validation results, one per Silver table per run, with the number of evaluated, successful and failed expectations plus a details_json payload.](docs/screenshots/data_quality_logs.png)

*Figure 4 — The `data_quality_logs` audit table: historical runs side by side, including the earlier
failures on `nyc_taxi_silver` and `nyc_taxi_zones_silver` and the later runs where all five suites
passed.*

---

## Star schema in UrbanAnalyticsWarehouse

A classic **star schema** with five conformed dimensions and three fact tables:

| Dimensions | Facts |
|------------|-------|
| `dim_date` (one row per calendar date) | `fact_taxi_trips` (one row per trip, USD and EUR amounts) |
| `dim_zone` (one row per TLC zone) | `fact_taxi_daily` (one row per day) |
| `dim_fx_daily` (USD per EUR, gaps forward-filled) | `fact_air_quality_daily` (one row per day, PM2.5 + NO2) |
| `dim_gdp_yearly` (one row per year) | |
| `dim_air_quality_sensors` (one row per sensor) | |

The tables are created by `usp_load_gold_dimensions`, `usp_load_gold_fact_taxi` and
`usp_load_gold_air_quality`, which drop and recreate their targets (`CREATE TABLE … AS SELECT`), so a
Gold reload is idempotent. Column-level definitions, types and keys are in
**[docs/data_dictionary.md](docs/data_dictionary.md)**.

![Object explorer of UrbanAnalyticsWarehouse showing the dbo schema with dimensions dim_air_quality_sensors, dim_date, dim_fx_daily, dim_gdp_yearly and dim_zone, facts fact_air_quality_daily, fact_taxi_daily and fact_taxi_trips, and the five saved SQL queries 01–05 under My queries.](docs/screenshots/urbanAnalitycsWarehouseTree.png)

*Figure 5 — The warehouse object tree: five `dim_*` tables, three `fact_*` tables, the stored procedures, and the numbered DDL scripts kept as reusable queries.*

---

## Power BI reporting

`UrbanAnalytics_SemanticModel` is a **Direct Lake** model over the star schema — no import copy, the
report queries the Delta/warehouse data directly. `UrbanAnalytics_Dashboard` has **four analytical
pages** (also exported as `reports/UrbanAnalytics_Dashboard.pdf`):

1. **Mobility overview** — daily trips for Q1 2024, revenue by pickup hour, top pickup zones and KPIs (average fare 18.97 USD, 3.45 mi average distance, 9 M trips, 238.93 M USD revenue).
2. **Mobility vs. air quality** — trips overlaid with PM2.5, plus PM2.5 and NO2 trends for 2024–2026.
3. **Revenue in two currencies** — revenue in USD and EUR against the ECB USD/EUR rate.
4. **Macro context and sensor inventory** — US GDP 1960–2025 next to the sensor count by parameter.

![Power BI mobility page: total trips by date for Q1 2024, total revenue by pickup hour, a bar chart of trips by pickup zone (Upper East Side North leading), and KPI cards for average fare 18.97 USD, 9M trips, 3.45 miles average distance and 238.93M USD revenue.](docs/screenshots/photo-1.png)

*Figure 6 — Page 1: demand is bimodal (morning and evening peaks) and Manhattan's Upper East Side /
Midtown zones dominate pickups.*

![Power BI air-quality page: combined column and line chart of total trips and PM2.5 by date for Q1 2024, plus two line charts of PM2.5 and NO2 daily averages from January 2024 to January 2026.](docs/screenshots/photo-2.png)

*Figure 7 — Page 2: the overlay of daily trips and PM2.5 does not show a strong relationship. Over the 92 days where both series exist (Q1 2024), the Pearson correlation is weak: r ≈ 0.15 for PM2.5 and r ≈ 0.11 for NO2. NO2 stays in a narrow 0.01–0.04 ppm band.*

![Power BI currency page: total revenue in EUR and USD by date for Q1 2024, and the USD per EUR exchange rate from 1999 to 2026.](docs/screenshots/photo-3.png)

*Figure 8 — Page 3: the USD/EUR gap widens exactly where the ECB rate moves, confirming the FX join
and the forward-fill logic in `dim_fx_daily`.*

![Power BI macro page: US GDP by year from 1960 to 2025 in trillions of USD, and a bar chart counting sensors by parameter display name (PM2.5 leading, followed by PM1, temperature, PM0.3 count, RH, PM10, O3, CO, NO2, SO2, NO, NOx).](docs/screenshots/photo-4.png)

*Figure 9 — Page 4: annual GDP gives every trip a macro-economic context year, and the sensor
dimension documents which parameters the NYC stations report.*

---

## Repository structure

```
.
├── notebooks/      # 9 PySpark notebooks: ingest_* (Bronze) and transform_* (Silver) + DQ gate
├── pipelines/      # 5 pipeline definitions, incl. pl_master_e2e
├── sql/            # 01–05: dimensions, facts, stored procedures, Gold refresh
├── dataflows/      # Dataflow Gen2 (Power Query M): df_ingest_fx_ecb – reference ECB ingestion
├── docs/
│   ├── data_dictionary.md
│   ├── governance.md
│   ├── architecture_decisions.md
│   └── screenshots/            # lineage, run history, schedule, DQ log, warehouse tree, report
├── integrations/
│   └── weather_timeseries/     # additional module: weather → Eventhouse (KQL) → Real-Time Dashboard
├── reports/UrbanAnalytics_Dashboard.pdf
├── .gitignore
└── README.md
```

---

## Running the project

1. **Workspace & items** — provision `Lakehouse_Bronze`, `Lakehouse_Silver`, `UrbanAnalyticsWarehouse`, `UrbanAnalytics_SemanticModel` (Direct Lake) and `UrbanAnalytics_Dashboard`.
2. **Notebooks** — import `notebooks/` and update the `workspace_id` / `bronze_lakehouse_id`
   variables at the top of each notebook (they are workspace-specific GUIDs).
3. **API key** — set `OPENAQ_API_KEY` in `nb_ingest_openaq` at runtime (never commit it).
4. **Pipelines** — import `pipelines/`, bind notebook activities, recreate the `HttpServer` /
   `Lakehouse_Bronze` connections.
5. **SQL — run `sql/01` to `sql/05` in order.** This is mandatory, not cosmetic:
   `05_update_gold_dims_and_facts.sql` **overwrites the `usp_load_gold_dimensions` definition** from
   `01` and `03` and **redefines `dim_date`** (it adds OpenAQ measurement dates and the `dim_zone` /
   `dim_fx_daily` dimensions). Running `05` before `01`–`03`, or stopping at `03`, leaves a stale
   procedure and an incomplete `dim_date`.
6. **Run** — start `pl_master_e2e`. On success you get refreshed Bronze/Silver tables, a reloaded
   star schema, new `data_quality_logs` rows and a refreshed report.
7. **Schedule** — add the daily **06:00 (UTC+01:00)** schedule and a failure-notification address (see [Scheduled refresh](#scheduled-refresh-phase-5)).

---

## Integrations (Grafana, Great Expectations, Power Automate)

This document describes three independent integrations built on the project's weather data: hourly
NYC weather from the Open-Meteo API, enriched with derived columns. Each integration is self-contained
and can be run separately from the core Fabric pipeline.

Author: <FULL NAME> (Itransition Data Engineering course)

### Overview

| Integration | Goal | Tools | Video |
|-------------|------|-------|-------|
| Grafana | Export enriched weather data periodically to a separate time-series database and visualize it in Grafana | Python, InfluxDB Cloud Serverless, Grafana Cloud, GitHub Actions | TODO (link) |
| Great Expectations + Discord | Define data-quality checks with Great Expectations and trigger a data-quality report from a Discord bot | Python 3.12, Great Expectations 1.x, pandas, discord.py | TODO (link) |
| Power Automate | Export a JSON file for a period, upload it via API to Dropbox, and let a cloud flow e-mail the report and send a notification | Python, Dropbox API, Power Automate, Office 365 Outlook, Gmail mobile app | TODO (link) |

### Shared data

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

### Integration 1 — Grafana

#### Goal

Add weather data, implement an external job that periodically gets and exports enriched weather data
into a separate time-series database, and build a Grafana dashboard.

#### How it works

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

#### Secrets

GitHub repository secrets: `INFLUX_URL`, `INFLUX_TOKEN`, `INFLUX_ORG`, `INFLUX_BUCKET`.

#### Files

| File | Purpose |
|------|---------|
| `integrations/grafana_weather/weather_to_influx.py` | Fetch, enrich and write weather data to InfluxDB |
| `integrations/grafana_weather/requirements.txt` | `requests`, `influxdb-client` |
| `.github/workflows/weather_to_influx.yml` | Scheduled and manual GitHub Actions workflow |

#### How to run

* Scheduled / cloud: GitHub -> Actions -> "Weather to InfluxDB" -> Run workflow.
* Local dry run: `python weather_to_influx.py --past-days 3 --dry-run`.

#### Example dashboard SQL

```sql
SELECT time, temperature_c FROM weather_nyc WHERE $__timeFilter(time) ORDER BY time;

SELECT temp_band, COUNT(*) AS hours FROM weather_nyc WHERE $__timeFilter(time)
GROUP BY temp_band ORDER BY hours DESC;

SELECT time, rows_written FROM weather_job_runs ORDER BY time DESC LIMIT 5;
```

#### What the video shows

* The workflow file with the cron schedule.
* The enrichment code.
* Scheduled runs plus a manual run in GitHub Actions.
* Query results in InfluxDB Data Explorer.
* The Grafana dashboard before and after the run (a new row in "Last job runs").

#### Notes / deviations

* InfluxDB Cloud Free keeps data for 30 days, so the job loads a recent window (last 3 days).
* GitHub scheduled runs can be delayed.
* Grafana Cloud was used on a trial.

---

### Integration 2 — Great Expectations + Discord

#### Goal

Use Great Expectations to define data-quality checks (distributions, nulls, etc.) and a user-friendly
trigger (a message to a Discord bot) that produces a report on data quality and failures.

#### How it works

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

#### Configuration

* `DISCORD_TOKEN` — bot token, read from an environment variable; never stored in the repo.
* `DQ_DATA_DIR` — folder with the weather JSON files.
* The "Message Content Intent" must be enabled for the bot in the Discord Developer Portal.

#### Files

`integrations/great_expectations_discord/`:

| File | Purpose |
|------|---------|
| `dq_check.py` | Great Expectations checks over the weather JSON |
| `discord_dq_bot.py` | Discord bot with the `!dq` and `!dq bad` commands |
| `requirements.txt` | `great-expectations`, `pandas`, `discord.py` |

#### How to run

```bash
# CLI check without Discord
python dq_check.py --data-dir <folder> [--bad]

# Discord bot
python discord_dq_bot.py
```

#### Expected results on the sample data

| Command | Result |
|---------|--------|
| `!dq` | PASSED 23/23 |
| `!dq bad` | FAILED, 16/23 passed, 7 failed checks |

#### What the video shows

* The data folder.
* The expectation definitions in `dq_check.py`.
* Starting the bot.
* `!dq` and `!dq bad` in Discord with the replies and the attached report.

#### Notes / deviations

* Python 3.12 virtual environment was used (Great Expectations supports Python 3.10-3.14).
* On the Windows machine used, Windows Application Control blocked the newest pandas build, so these
  versions were pinned: numpy 2.1.3, pandas 2.2.3, scipy 1.14.1.
* The bot runs locally while the demo is recorded.

---

### Integration 3 — Power Automate

#### Goal

Generate a JSON file from the data for some period and upload it via API to Dropbox; a Power Automate
cloud flow triggers on the new file, reads its content as JSON, generates e-mails with the date in
the subject and a formatted body with the first rows, and sends a notification to one fixed account.

#### How it works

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

#### Files

| File | Purpose |
|------|---------|
| `integrations/power_automate_dropbox/export_weather_json.py` | Fetch, build, save and upload the JSON report |

#### How to run

```bash
# set DROPBOX_ACCESS_TOKEN first
python export_weather_json.py [--start YYYY-MM-DD --end YYYY-MM-DD] [--out-dir <folder>]
```

Without dates, the script exports the last 7 days ending yesterday.

#### What the video shows

* The Dropbox folder.
* The flow steps and run history.
* Running the export script.
* The new file in Dropbox.
* The flow run (all steps succeeded).
* The e-mail with the date in the subject and the 5-row table.
* The push notification on the phone.

#### Notes / deviations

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

### Security

* No secrets are stored in the repository.
* Tokens and credentials are read only from environment variables or GitHub Secrets
  (`INFLUX_URL`, `INFLUX_TOKEN`, `INFLUX_ORG`, `INFLUX_BUCKET`, `DISCORD_TOKEN`,
  `DROPBOX_ACCESS_TOKEN`).
* No token value appears in this document or in the integration code.

---

## Security notes

* **`OPENAQ_API_KEY` is a placeholder** (`"YOUR_API_KEY"`). No real credential is stored in this
  repository; supply it through a Fabric variable library, a Key Vault-backed connection or an
  environment variable, and never commit it.
* **No other secrets are committed** — NYC TLC, ECB and World Bank are public and key-less.
* `.gitignore` excludes `.ipynb_checkpoints/`, `.jupyter/`, `__pycache__/` and `.env`.
* Notebooks contain only workspace/artifact GUIDs, which are not credentials.
* Access, classification and retention rules are described in **[docs/governance.md](docs/governance.md)**.
