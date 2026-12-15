# Telemetry Logger & Google Sheets Export Pipeline

A timezone-agnostic MQTT-to-SQLite telemetry ingestion, rollup aggregation, and Google Sheets export pipeline designed for Linux / Raspberry Pi hosts.

---

## Overview & Timezone Design

The pipeline is completely **timezone-agnostic** and contains no hardcoded timezone offsets:

- **Configured Local Timezone (`timezone` in `config.yaml`):** Both `telemetry-logger.py` (via `lib/db.py`) and `export_sheets.py` resolve the target IANA timezone dynamically from `config.yaml` (`timezone: America/Toronto`) using Python's standard `zoneinfo.ZoneInfo`, falling back automatically to the host OS local timezone (`datetime.now().astimezone().tzinfo`) or UTC if omitted.
- **Canonical UTC Storage:** All raw timestamps (`ts` in `sensor_readings` and `meter_readings`), `devices` audit timestamps, and hourly rollup buckets (`hour_ts` = `YYYY-MM-DDTHH:00:00Z`) are stored strictly in **UTC ISO-8601**, eliminating DST spring-forward/fall-back collisions or gaps in hourly data.
- **Configured-Timezone Daily & Monthly Boundaries:** Daily (`day_date` = `YYYY-MM-DD`) and monthly (`month_str` = `YYYY-MM`) rollup boundaries—as well as `export_sheets.py`'s `today_local` cutoff—are computed by converting UTC timestamps into the configured `ZoneInfo` timezone so midnight rollovers and billing months align cleanly with local wall-clock time (including automatic DST transitions).
- **Systemd Timer Alignment:** `telemetry-sheets-export.timer` schedules daily exports using `OnCalendar=*-*-* 00:15:00 America/Toronto` (update the IANA zone in the timer unit if moving the deployment to another region).

### Components

1. **MQTT-to-SQLite Telemetry Logger (`telemetry-logger.service`)**
   - Connects to the local Mosquitto MQTT broker (`127.0.0.1:1883`) over MQTT v5 (`protocol_version: 5` by default) and subscribes to topics covering `rtl_433` SDR devices (natural gas meter, outdoor temp/humidity, outdoor anemometer), Midea dehumidifier/humidifiers, Qolsys IQ 4 PowerG sensors, and Open-Meteo weather telemetry.
   - Normalizes incoming values (unit conversion such as °F → °C, scaling, nested JSON extraction) and writes raw metric events into SQLite (`WAL` mode).
   - Maintains real-time **hourly** (UTC) and **daily** (configured timezone) rollups per `(device_id, metric)` for sensors, plus **hourly** (UTC), **daily** (configured timezone), and **monthly** (configured timezone) rollups for utility meters.
   - Publishes throttled per-device summaries and deduplicated area climate summaries back to MQTT (`home/telemetry/...`, retained by default with optional per-entry `retain` and MQTT v5 `expiry_seconds`) for downstream consumers (SmartThings Edge / ESP32 dashboards).
   - Automatically purges raw readings older than `retention_days` under `database:` (default `90` days).

2. **Google Sheets Rollup Exporter (`telemetry-sheets-export.service` / `.timer`)**
   - Optional
   - Runs daily at `00:15:00` in the configured timezone (with up to `60s` randomized delay and `Persistent=true` catch-up on reboot).
   - Opens `/path/to/mqtt-telemetry-logger/db/telemetry.db` in **read-only** mode to avoid lock contention with the live logger.
   - Exports completed hourly and daily rollups to four worksheets (`Sensor_Daily`, `Meter_Daily`, `Sensor_Hourly`, `Meter_Hourly` — looked up by exact tab name regardless of tab order) using Column A sheet-side watermarks so re-runs never create duplicate rows.
   - Automatically prunes hourly rows older than `hourly_retention_days` under `sheets:` (default `180` days) from the Google Sheet.

---

## Directory Structure

```text
/path/to/mqtt-telemetry-logger/
├── config.yaml                      # Timezone, MQTT, DB, Sheets, publishing, sensor/meter mappings, rollups
├── schema.sql                       # SQLite DDL (unified metric tables, indexes, and convenience views)
├── telemetry-logger.py              # Main daemon entrypoint for MQTT ingestion & rollups
├── export_sheets.py                 # Oneshot script to sync completed rollups to Google Sheets
├── requirements.txt                 # Python dependencies (PyYAML, paho-mqtt, gspread, google-auth)
├── google-credentials.json          # Google Cloud service account key (gitignored/redacted)
├── README.md                        # Project documentation
├── db/
│   └── telemetry.db                 # SQLite database (auto-initialized from schema.sql if missing)
├── lib/
│   ├── __init__.py
│   ├── config.py                    # YAML loader, topic/duplicate/option validator, unit/scale normalizer
│   ├── db.py                        # SQLite WAL connection, ZoneInfo bucketing, metric rollups, retention
│   └── mqtt_worker.py               # Paho MQTT v2 client (v5/v3.1.1), throttling, deduplicated publishing
└── venv/                            # Python virtual environment (/path/to/mqtt-telemetry-logger/venv)
```

### Installation & Systemd Setup

1. **Create the virtual environment and install dependencies:**
   ```bash
   # Ensure python3-venv is installed (safe no-op if already present on Debian/Raspberry Pi OS)
   sudo apt update && sudo apt install -y python3-venv

   cd /path/to/mqtt-telemetry-logger
   python3 -m venv venv
   ./venv/bin/pip install -r requirements.txt
   ```

2. **Create your local configuration:**
   ```bash
   cp config.yaml.example config.yaml
   chmod 600 config.yaml
   # Edit config.yaml with your MQTT broker settings, devices, and timezone
   ```

3. **Customize and install the systemd units:**
   Update `User=`, `Group=`, and `/path/to/mqtt-telemetry-logger` in `telemetry-logger.service` and `telemetry-sheets-export.service` (plus the `OnCalendar=` timezone in `telemetry-sheets-export.timer` if not in `America/Toronto`), then copy them into place:
   ```bash
   # Example: replace placeholders for user 'pi' at '/path/to/mqtt-telemetry-logger'
   sed -i 's|YOUR_USER|pi|g; s|/path/to/mqtt-telemetry-logger|/path/to/mqtt-telemetry-logger|g' telemetry-logger.service telemetry-sheets-export.service

   sudo cp telemetry-logger.service telemetry-sheets-export.service telemetry-sheets-export.timer /etc/systemd/system/
   sudo systemctl daemon-reload
   sudo systemctl enable --now telemetry-logger.service
   # Optional: enable daily Google Sheets export timer after completing Google Cloud setup below
   sudo systemctl enable --now telemetry-sheets-export.timer
   ```

---

## Google Cloud & Sheets API Setup (Service Account Key)

_**Optional:** Only required if exporting to Google Sheets._

`export_sheets.py` authenticates headlessly using a **Google Cloud Service Account JSON key** (not a simple browser API key, which only works for read-only public sheets). Each user deploying this script must generate their own service account key and share their target Google Sheet with that service account's email address:

1. **Create a Google Cloud Project**
   - Go to the [Google Cloud Console](https://console.cloud.google.com/), open the project selector at the top, and click **New Project** (e.g., `telemetry-sheets-export`).
2. **Enable the Google Sheets API**
   - In the left menu, navigate to **APIs & Services** → **Library**.
   - Search for **Google Sheets API**, open it, and click **Enable**. *(Note: `export_sheets.py` opens the spreadsheet directly via `open_by_key()`, so the Google Drive API does not need to be enabled.)*
3. **Create a Service Account**
   - Navigate to **APIs & Services** → **Credentials** → **+ Create Credentials** → **Service account**.
   - Enter a name (e.g., `telemetry-sheets-bot`), click **Create and Continue**, skip optional role/access prompts, and click **Done**.
4. **Generate and Download the JSON Key**
   - Under **Service Accounts**, click the newly created service account's email address (`<name>@<project-id>.iam.gserviceaccount.com`).
   - Open the **Keys** tab → **Add Key** → **Create new key**, select **JSON**, and click **Create** to download the `.json` key file.
   - Copy the file to `/path/to/mqtt-telemetry-logger/google-credentials.json` (or your configured `credentials_path` under `sheets:`) and restrict permissions (`chmod 600 /path/to/mqtt-telemetry-logger/google-credentials.json`). **Never commit this JSON file to version control.**
5. **Create & Share the Google Spreadsheet**
   - Create a new Google Sheet and add the four required worksheet tabs (`Sensor_Daily`, `Meter_Daily`, `Sensor_Hourly`, `Meter_Hourly`) with their Row 1 column headers (see below).
   - Click **Share** in the top-right corner of the Google Sheet, paste the service account's `client_email` (`<name>@<project-id>.iam.gserviceaccount.com`) from the JSON key file, grant **Editor** access, and click **Share** (uncheck *Notify people*).
   - Copy the Spreadsheet ID from the browser URL (`https://docs.google.com/spreadsheets/d/<SPREADSHEET_ID>/edit`) into `spreadsheet_id` under `sheets:` in `config.yaml`.

---

## Configuration Reference (`config.yaml`)

Both `telemetry-logger.py` (override path via `TELEMETRY_CONFIG` env var) and `export_sheets.py` read `/path/to/mqtt-telemetry-logger/config.yaml`.

### Top-Level Settings

| Key | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `timezone` | string | Host OS local / `UTC` | IANA timezone name (e.g., `America/Toronto`) used to compute local daily (`YYYY-MM-DD`) and monthly (`YYYY-MM`) rollup boundaries and `export_sheets.py` daily cutoffs. |

### `mqtt:` Section

| Key | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `host` | string | `127.0.0.1` | Mosquitto MQTT broker hostname or IP. |
| `port` | int | `1883` | MQTT broker TCP port. |
| `protocol_version` | int | `5` | MQTT protocol version (`5` for MQTT v5, `3` for MQTT v3.1.1). MQTT v5 is required when using `expiry_seconds` on published summary topics. |
| `user` | string | `""` | Optional MQTT username (`username_pw_set` skipped if empty). |
| `password` | string | `""` | Optional MQTT password. |

### `database:` Section

| Key | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `path` | string | `./db/telemetry.db` | Path to SQLite database file (both `telemetry-logger.py` and `export_sheets.py` default to `./db/telemetry.db` if omitted; the `db/` directory is created automatically). |
| `retention_days` | int | `90` | Days to retain raw rows in `sensor_readings` and `meter_readings` before daily purge. |
| `hourly_retention_days` | int | `0` (`3650` in example) | Optional days to retain rows in `sensor_hourly_rollups` and `meter_hourly_rollups` (`0` or `null` = keep indefinitely). |
| `daily_retention_days` | int | `0` | Optional days to retain rows in `sensor_daily_rollups` and `meter_daily_rollups` (`0` or `null` = keep indefinitely; e.g., `3650` for 10 years). |

> **Storage Footprint (per 10 tracked metrics, including SQLite indexes):**
> - **Raw readings (`retention_days: 90`):** ~15–20 MB at 1 sample/min (~65 MB/year if kept).
> - **Hourly rollups (`hourly_retention_days: 3650`):** ~1.2 MB/year (~12 MB over 10 years).
> - **Daily rollups (`daily_retention_days: 0`):** ~50 KB/year (~0.5 MB over 10 years).
> - SQLite automatically reuses deleted pages for future writes without growing the file; run `sqlite3 db/telemetry.db "VACUUM;"` while the service is stopped only if you want to reclaim disk space after lowering a retention window.

### `logging:` Section

| Key | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `level` | string | `INFO` | Python logging level (`DEBUG`, `INFO`, `WARNING`, `ERROR`). Set to `DEBUG` to log every published summary and area rollup JSON payload. |

### `sheets:` Section

| Key | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `enabled` | bool | `true` | Master toggle for `export_sheets.py`. Exits cleanly with code `0` when `false`. |
| `credentials_path` | string | *(required)* | Path to Google Cloud service account JSON key file with Sheets API access. |
| `spreadsheet_id` | string | *(required)* | Target Google Spreadsheet ID (from the Sheet URL). |
| `hourly_retention_days` | int | `180` | Maximum age (in days) of rows kept in `Sensor_Hourly` and `Meter_Hourly`. Older rows are pruned from the top of the sheet on each run. |

> **Google Sheets Cell Limits (10 Million Cells per Workbook):**
> - Google Sheets enforces a hard **10,000,000-cell limit** across all tabs in a spreadsheet (including `QUERY()` output cells on chart tabs).
> - **`Sensor_Hourly` (16 cols):** 10 metrics generate 240 rows/day (~3,840 cells/day), totaling **~690,000 cells** at the default `180`-day retention—keep `sheets.hourly_retention_days` around `90`–`365` days depending on metric count, and rely on SQLite for multi-year hourly history.
> - **`Sensor_Daily` (15 cols) & `Meter_Daily` (10 cols):** 10 metrics add only ~55,000 cells/year (~0.55M cells over 10 years), making daily tabs safe to retain indefinitely.

### `publishing:` Section (Optional)

`lib/mqtt_worker.py` supports an optional `publishing:` block in `config.yaml` with the following built-in defaults:

| Key | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `rollup_interval_sec` | int | `60` | How often (in seconds) area rollups in `rollups:` are evaluated. |
| `rollup_heartbeat_sec` | int | `1800` | Maximum seconds between publishes for an unchanged area rollup (forces a periodic retained heartbeat every 30 min). |
| `device_summary_throttle_sec` | int | `900` | Minimum interval (in seconds) between retained per-device summary publishes (`summary_topic` on individual sensors/meters). |
| `stale_sensor_sec` | int | `7200` | Age threshold (in seconds) beyond which a sensor's last reading is excluded from live area rollup averages (default 2 hours). |

### `meters:` Section (List)

Each item under `meters:` defines a cumulative counter source:

| Key | Required | Description |
| :--- | :--- | :--- |
| `topic` | Yes | Exact MQTT topic or wildcard pattern to subscribe to (e.g., `rtl_433/devices/SCMplus/103678689`). |
| `name` | No | Human-readable device name stored in `devices.name` and exported to Sheets (defaults to `topic`). |
| `meter_type` | No | Category label such as `gas`, `water`, or `electric` (`devices.meter_type`). |
| `summary_topic` | No | Optional unique MQTT topic where throttled current reading + hourly/daily/monthly consumption summaries are published. Must be unique across all `sensors`, `meters`, and `rollups`, and must not contain `+`/`#` or collide with any ingest topic. |
| `retain` | No | Per-entry boolean controlling the MQTT `RETAIN` flag on `summary_topic` (defaults to `true`; requires `summary_topic`). |
| `expiry_seconds` | No | Optional positive integer setting the MQTT v5 `MessageExpiryInterval` (in seconds) on `summary_topic` so the broker automatically clears stale retained messages if publishing stops (requires `summary_topic` and `protocol_version: 5`). |
| `match:` (`key`, `value`) | No | Optional JSON key filter (supports dot notation like `attributes.id`) so a wildcard topic only matches payloads where `str(value).strip() == str(match.value).strip()`. |
| `fields:` -> `consumption:` (`key`, `scale`, `unit`) | Yes | Maps the cumulative meter counter: `key` (dot-separated JSON path, e.g., `Consumption`), optional `scale` multiplier (e.g., `0.01` to convert raw ticks to `m3`), and canonical `unit` string (e.g., `m3`). |

### `sensors:` Section (List)

Each item under `sensors:` defines an environmental, weather, or telemetry sensor:

| Key | Required | Description |
| :--- | :--- | :--- |
| `topic` | Yes | Exact MQTT topic or wildcard pattern (e.g., `rtl_433/devices/Nexus-TH/+`). |
| `match:` (`key`, `value`) | No | Optional JSON key filter (supports dot notation) for distinguishing channels/sub-devices on wildcard topics. |
| `name` | No | Human-readable sensor name stored in `devices.name` (defaults to `topic`). |
| `area` | No | Logical zone name (e.g., `outside`, `upstairs`, `downstairs`, `basement`, `back porch`) used to group devices into `rollups:`. |
| `sub_area` | No | Optional room/location refinement (e.g., `Back Yard`, `kitchen`, `foyer`). |
| `precision_tier` | No | `primary` (default) or `coarse`. Both tiers log to SQLite and export to Google Sheets, while area `rollups:` filter by `precision_tier` so coarse sensors (e.g., Qolsys PowerG integer °F sensors, Open-Meteo weather API) do not skew high-precision climate averages. |
| `summary_topic` | No | Optional unique MQTT topic for throttled per-device summaries (emits current value, unit, and hourly/daily `avg`, `min`, `max`, `sum`, `period_samples` under `metrics.<metric_name>` for every ingested metric). Must be unique across all entries and free of wildcards/ingest collisions. |
| `retain` | No | Per-entry boolean controlling the MQTT `RETAIN` flag on `summary_topic` (defaults to `true`; requires `summary_topic`). |
| `expiry_seconds` | No | Optional positive integer setting the MQTT v5 `MessageExpiryInterval` (in seconds) on `summary_topic` (requires `summary_topic` and `protocol_version: 5`). |
| `fields:` (`<metric_name>:`) | Yes (≥1) | Maps any metric name (`temperature`, `humidity`, `wind_speed`, `rain`, `atmos_pressure`, `uv_index`, `radiation`, etc.) to a payload key. Each field block accepts: `key` (dot-separated JSON path), `scale` (optional float multiplier), and `unit` (if set to `F` or `f`, automatically converts `(val - 32) * 5/9` to `°C` rounded to 4 decimal places and stores `"C"` as the canonical unit). |

### `rollups:` Section (List)

Each item under `rollups:` aggregates live and period statistics across one or more `area`s and publishes a JSON payload whenever rounded values/sensor count change or `rollup_heartbeat_sec` expires:

| Key | Required | Description |
| :--- | :--- | :--- |
| `name` | No | Friendly name included in the published JSON payload (`name`). |
| `summary_topic` | Yes | Exact unique MQTT topic to publish to (e.g., `home/telemetry/indoor/summary`). Validated at startup against duplicates, wildcards, and ingest topic collisions. |
| `retain` | No | Per-entry boolean controlling the MQTT `RETAIN` flag on `summary_topic` (defaults to `true`). |
| `expiry_seconds` | No | Optional positive integer setting the MQTT v5 `MessageExpiryInterval` (in seconds) on `summary_topic` (requires `summary_topic` and `protocol_version: 5`). |
| `areas` | Yes | List of `area` strings to aggregate across (e.g., `[upstairs, downstairs]`). |
| `precision_tier` | No | Precision tier filter (`primary` by default) matching `devices.precision_tier`. |

---

## Part 1: Telemetry Logger (`telemetry-logger.py`)

### Startup & Validation Flow
On startup (`TELEMETRY_CONFIG` defaults to `./config.yaml`, `TELEMETRY_SCHEMA` defaults to `./schema.sql`):
1. `load_and_validate_config()` parses `config.yaml` and aborts immediately if:
   - `protocol_version` under `mqtt:` is not `3` or `5`.
   - Any entry defines `retain` or `expiry_seconds` without a `summary_topic`, uses invalid types/values, or sets `expiry_seconds` with `protocol_version: 3`.
   - Any `summary_topic` contains MQTT wildcards (`+` or `#`), is duplicated across `sensors`, `meters`, or `rollups`, or matches/overlaps any subscribed sensor or meter ingest topic (`topic_matches_sub`).
2. `TelemetryDB` opens SQLite in `WAL` mode (`foreign_keys = ON`, `busy_timeout = 5000`) and executes `schema.sql` if the `devices` table does not exist.
3. `sync_devices()` upserts every configured sensor and meter into `devices` (keyed by `(category, topic, match_key, match_value)`) and attaches its `device_id`.

### Database Schema (`schema.sql`)
- `devices`: Master device registry (`category`, `topic`, `match_key`, `match_value`, `name`, `area`, `sub_area`, `precision_tier`, `meter_type`, `unit`).
- `sensor_readings`: Unified tall sensor samples (`device_id`, `ts` in UTC ISO-8601 `YYYY-MM-DDTHH:MM:SSZ`, `metric`, `value`, `unit`). Purged after `retention_days` (`database:` section).
- `sensor_hourly_rollups`: Per-`(device_id, hour_ts, metric)` UTC hour buckets (`hour_ts` = `YYYY-MM-DDTHH:00:00Z`) tracking `unit`, `sample_count`, `val_avg`, `val_min`, `val_max`, and `val_sum`.
- `sensor_daily_rollups`: Per-`(device_id, day_date, metric)` configured-timezone day buckets (`day_date` = `YYYY-MM-DD`) with the same aggregate columns.
- `meter_readings`: Raw cumulative meter readings (`ts` in UTC ISO-8601) and computed `delta` (`0.0` on initial reading or counter reset). Purged after `retention_days` (`database:` section).
- `meter_hourly_rollups`, `meter_daily_rollups`, `meter_monthly_rollups`: Track `start_reading`, `end_reading`, and `consumption` across UTC hours, configured-timezone days, and configured-timezone months (`YYYY-MM`).
- Convenience SQL views: `v_sensor_readings` and `v_sensor_hourly_area`.

---

## Part 2: Google Sheets Exporter (`export_sheets.py`)

### How Sync & Watermarking Work
1. Loads `config.yaml` and resolves `timezone` via `ZoneInfo` (with OS local / UTC fallback).
2. Connects to the Google Sheets API (`[https://www.googleapis.com/auth/spreadsheets](https://www.googleapis.com/auth/spreadsheets)`) using `credentials_path` and opens `spreadsheet_id` from the `sheets:` section.
3. Opens `telemetry.db` via SQLite read-only URI with a 5-second `busy_timeout`.
4. Exports only **completed** time buckets so partial hours/days are never written prematurely:
   - Daily tabs export rows where `day_date < today_local` (evaluated in the configured `timezone`).
   - Hourly tabs export rows where `hour_ts < current_hour_utc` (evaluated in UTC).
5. Looks up each worksheet by exact tab title (`Sensor_Daily`, `Meter_Daily`, `Sensor_Hourly`, `Meter_Hourly` — tab position/order does not matter), reads Column A to find the latest exported timestamp (`watermark`), queries SQLite for rows strictly greater than `watermark` and less than the upper bound, and appends them with `USER_ENTERED`.
6. For hourly tabs, deletes contiguous rows from row 2 downward where `hour_ts < (now_utc - hourly_retention_days)` before computing the effective watermark.

### Expected Worksheet Tabs & Column Layouts
Create these four exact tab names in the target Google Spreadsheet with header rows in Row 1:

#### 1. `Sensor_Daily`
- **Column A: (`Date`)** `YYYY-MM-DD` in configured `timezone`
- **Column B: (`Sensor Name`):**
- **Column C: (`Area`)**
- **Column D: (`Sub Area`)**
- **Column E: (`Precision Tier`)**
- **Column F: (`MQTT Topic`)**
- **Column G: (`Match Key`)**
- **Column H: (`Match Value`)**
- **Column I: (`Metric`)**
- **Column J: (`Unit`)**
- **Column K: (`Samples`)**
- **Column L: (`Average`)**
- **Column M: (`Min`)**
- **Column N: (`Max`)**
- **Column O: (`Sum`)**

#### 2. `Sensor_Hourly`
- **Column A: (`Hour (UTC)`)** `YYYY-MM-DDTHH:00:00Z` UTC
- **Column B: (`Sensor Name`):**
- **Column C: (`Area`)**
- **Column D: (`Sub Area`)**
- **Column E: (`Precision Tier`)**
- **Column F: (`MQTT Topic`)**
- **Column G: (`Match Key`)**
- **Column H: (`Match Value`)**
- **Column I: (`Metric`)**
- **Column J: (`Unit`)**
- **Column K: (`Samples`)**
- **Column L: (`Average`)**
- **Column M: (`Min`)**
- **Column N: (`Max`)**
- **Column O: (`Sum`)**
- **Column P: (`Local Time`)** `YYYY-MM-DD hh:mm` in configured `timezone`

#### 3. `Meter_Daily`
- **Column A: (`Date`)** `YYYY-MM-DD` in configured `timezone`
- **Column B: (`Name`)**
- **Column C: (`Meter Type`)**
- **Column D: (`MQTT Topic`)**
- **Column E: (`Match Key`)**
- **Column F: (`Match Value`)**
- **Column G: (`Unit`)**
- **Column H: (`Start Reading`)**
- **Column I: (`End Reading`)**
- **Column J: (`Consumption`)**

#### 4. `Meter_Hourly`
- **Column A: (`Hour (UTC)`)** `YYYY-MM-DDTHH:00:00Z` UTC
- **Column B: (`Name`)**
- **Column C: (`Meter Type`)**
- **Column D: (`MQTT Topic`)**
- **Column E: (`Match Key`)**
- **Column F: (`Match Value`)**
- **Column G: (`Unit`)**
- **Column H: (`Start Reading`)**
- **Column I: (`End Reading`)**
- **Column J: (`Consumption`)**
- **Column K: (`Local Time`)** `YYYY-MM-DD hh:mm` in configured `timezone`

---

## Data Visualization

### 1. Google Sheets Charts (Dedicated Tabs + QUERY)
**Keep `Filter` and `Charts` off the four export tabs (`Sensor_Hourly`, `Sensor_Daily`, `Meter_Hourly`, `Meter_Daily`).** Applying sheet-level filters or placing charts directly on the export tabs can corrupt filter ranges when `export_sheets.py` prunes old rows from the top and clutters append-only logs.

Instead, create a dedicated `Dashboard` or `Charts` tab (and use **Data -> Create a filter view** if you ever need to browse an export tab in the browser):

- **Single Metric with Min/Avg/Max Band (Line Chart):**
  1. On a dedicated `Charts` tab, put this formula in cell `A1` (the output auto-expands as `export_sheets.py` appends and prunes rows):
     ```excel
     =QUERY(Sensor_Hourly!A:P, "SELECT P, L, M, N WHERE B = 'Basement' AND I = 'temperature' ORDER BY A ASC", 1)
     ```
  2. Insert a **Line Chart** on the `Charts` tab using `Local Time` (Column A) as **X-axis** and `Average`, `Min`, `Max` (Columns B–D) as **Series**.

- **Two or More Metrics on One Chart (e.g., `temperature` + `humidity` via `PIVOT`):**
  1. In an empty column on the `Charts` tab, use `PIVOT` to turn each metric into its own aligned column:
     ```excel
     =QUERY(Sensor_Hourly!A:P, "SELECT P, AVG(L) WHERE B = 'Basement' AND (I = 'temperature' OR I = 'humidity') GROUP BY P PIVOT I ORDER BY P ASC", 1)
     ```
  2. Insert a **Line Chart** with `Local Time` as **X-axis** and both metric columns as **Series** (assign the second series to **Axis -> Right axis** if units differ).

- **Same Metric Across Multiple Sensors (Room Comparison via `PIVOT`):**
  - Pivot on Column B (`Sensor Name`) to plot one line per room/device:
    ```excel
    =QUERY(Sensor_Hourly!A:P, "SELECT P, AVG(L) WHERE I = 'temperature' GROUP BY P PIVOT B ORDER BY P ASC", 1)
    ```

- **Daily Utility Consumption (Column Chart):**
  1. In an empty column on the `Charts` tab, add:
     ```excel
     =QUERY(Meter_Daily!A:J, "SELECT A, J WHERE B = 'Natural Gas Meter' ORDER BY A ASC", 1)
     ```
  2. Insert a **Column Chart** on the `Charts` tab using `Date` as **X-axis** and `Consumption` as **Series**.

### 2. Local SQLite Queries (Grafana / Python / CLI)
For multi-year history beyond the `sheets.hourly_retention_days` window, query `telemetry.db` directly (for example via the Grafana SQLite datasource plugin or Python `sqlite3`):

```sql
-- Single metric with min/avg/max joined with device metadata (last 30 days)
SELECT
  r.hour_ts,
  d.name AS sensor_name,
  d.area,
  r.metric,
  r.avg_val,
  r.min_val,
  r.max_val,
  r.unit
FROM sensor_hourly_rollups r
JOIN devices d ON d.id = r.device_id
WHERE r.metric = 'temperature'
  AND r.hour_ts >= strftime('%Y-%m-%dT%H:00:00Z', 'now', '-30 days')
ORDER BY r.hour_ts ASC;

-- Two or more metrics aligned per timestamp for a single sensor (pivoted columns)
SELECT
  r.hour_ts,
  MAX(CASE WHEN r.metric = 'temperature' THEN r.avg_val END) AS temperature_c,
  MAX(CASE WHEN r.metric = 'humidity'    THEN r.avg_val END) AS humidity_pct
FROM sensor_hourly_rollups r
JOIN devices d ON d.id = r.device_id
WHERE d.name = 'Basement'
  AND r.metric IN ('temperature', 'humidity')
  AND r.hour_ts >= strftime('%Y-%m-%dT%H:00:00Z', 'now', '-30 days')
GROUP BY r.hour_ts
ORDER BY r.hour_ts ASC;

-- Daily meter consumption history
SELECT
  r.day_date,
  d.name AS meter_name,
  r.consumption,
  r.unit
FROM meter_daily_rollups r
JOIN devices d ON d.id = r.device_id
ORDER BY r.day_date ASC;
```

---

## Operations & Maintenance Commands

```bash
# Check active state of logger daemon and export timer
systemctl status telemetry-logger.service telemetry-sheets-export.timer --no-pager

# Follow live telemetry logger logs
journalctl -u telemetry-logger.service -f

# Check Google Sheets export execution logs
journalctl -u telemetry-sheets-export.service -n 50 --no-pager

# Reload logger after editing /path/to/mqtt-telemetry-logger/config.yaml
sudo systemctl restart telemetry-logger.service

# Trigger an immediate Google Sheets sync (safe anytime; exports only completed buckets)
sudo systemctl start telemetry-sheets-export.service
```
