#!/usr/bin/env python3
"""Daily Google Sheets export for completed telemetry rollups.

Reads completed hourly (UTC) and daily (configured local timezone) rollups from
SQLite in read-only mode, appends only rows newer than each worksheet's existing
Column A watermark, and prunes hourly rows older than `hourly_retention_days`.
"""

from datetime import datetime, timedelta, timezone, tzinfo
import logging
from pathlib import Path
import sqlite3
import sys
from typing import Any, List, Optional
from zoneinfo import ZoneInfo

import gspread
from google.oauth2.service_account import Credentials
import yaml

BASE_DIR = Path(__file__).resolve().parent
CONFIG_PATH = BASE_DIR / "config.yaml"

SCOPES = ["https://www.googleapis.com/auth/spreadsheets"]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("telemetry-sheets-export")


def resolve_local_tz(tz_name: Optional[str]) -> tzinfo:
    if tz_name:
        try:
            return ZoneInfo(str(tz_name).strip())
        except Exception:
            log.warning("Invalid timezone '%s' in config; falling back to host local timezone", tz_name)
    local_tz = datetime.now().astimezone().tzinfo
    return local_tz if local_tz is not None else timezone.utc


def clean_val(val: Any) -> Any:
    return "" if val is None else val


def get_watermark(ws: gspread.Worksheet) -> str:
    """Return the maximum non-empty value in Column A (excluding header row 1)."""
    col_a = ws.col_values(1)
    if len(col_a) <= 1:
        return ""
    values = [v.strip() for v in col_a[1:] if v and v.strip()]
    return max(values) if values else ""


def prune_old_hourly_rows(ws: gspread.Worksheet, cutoff_hour_iso: str) -> int:
    """Delete contiguous hourly rows at the top of the sheet older than cutoff_hour_iso."""
    col_a = ws.col_values(1)
    if len(col_a) <= 1:
        return 0

    delete_end_row = 1
    for idx, val in enumerate(col_a[1:], start=2):
        ts = val.strip()
        if ts and ts < cutoff_hour_iso:
            delete_end_row = idx
        else:
            break

    if delete_end_row >= 2:
        ws.delete_rows(2, delete_end_row)
        return delete_end_row - 1
    return 0


def utc_iso_to_local_str(utc_iso: str, local_tz: tzinfo) -> str:
    dt_utc = datetime.fromisoformat(utc_iso.strip().replace("Z", "+00:00"))
    return dt_utc.astimezone(local_tz).strftime("%Y-%m-%d %H:%M")


def sync_tab(
    ws: gspread.Worksheet,
    conn: sqlite3.Connection,
    query_sql: str,
    upper_bound: str,
    hourly_cutoff: Optional[str] = None,
    local_tz: Optional[tzinfo] = None,
) -> None:
    if hourly_cutoff:
        pruned = prune_old_hourly_rows(ws, hourly_cutoff)
        if pruned:
            log.info("[%s] Pruned %d rows older than %s", ws.title, pruned, hourly_cutoff)

    watermark = get_watermark(ws)
    rows = conn.execute(query_sql, (watermark, upper_bound)).fetchall()
    if not rows:
        log.info("[%s] Up to date (watermark=%s, upper_bound=%s)", ws.title, watermark or "NONE", upper_bound)
        return

    payload: List[List[Any]] = []
    for row in rows:
        cleaned = [clean_val(cell) for cell in row]
        if local_tz is not None and cleaned:
            cleaned.append(utc_iso_to_local_str(str(cleaned[0]), local_tz))
        payload.append(cleaned)
    ws.append_rows(payload, value_input_option="USER_ENTERED")
    log.info(
        "[%s] Appended %d rows (%s -> %s)",
        ws.title,
        len(payload),
        payload[0][0],
        payload[-1][0],
    )


def main() -> int:
    if not CONFIG_PATH.exists():
        log.error("Config file not found: %s", CONFIG_PATH)
        return 1

    with CONFIG_PATH.open("r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f) or {}

    sheets_cfg = cfg.get("sheets") or {}
    if not sheets_cfg.get("enabled", True):
        log.info("Google Sheets export disabled in config.yaml; exiting.")
        return 0

    creds_path = Path(str(sheets_cfg.get("credentials_path") or "")).expanduser()
    if not creds_path.is_absolute():
        creds_path = (BASE_DIR / creds_path).resolve()
    spreadsheet_id = str(sheets_cfg.get("spreadsheet_id") or "").strip()
    hourly_retention_days = int(sheets_cfg.get("hourly_retention_days") or 180)

    if not spreadsheet_id or not creds_path.exists():
        log.error("Missing spreadsheet_id or credentials file (%s)", creds_path)
        return 1

    db_rel = (cfg.get("database") or {}).get("path") or "./db/telemetry.db"
    db_path = Path(str(db_rel)).expanduser()
    if not db_path.is_absolute():
        db_path = (BASE_DIR / db_path).resolve()
    if not db_path.exists():
        log.error("SQLite database not found: %s", db_path)
        return 1

    local_tz = resolve_local_tz(cfg.get("timezone"))
    now_utc = datetime.now(timezone.utc)
    today_local = now_utc.astimezone(local_tz).strftime("%Y-%m-%d")
    current_hour_utc = now_utc.strftime("%Y-%m-%dT%H:00:00Z")
    hourly_cutoff = (now_utc - timedelta(days=hourly_retention_days)).strftime("%Y-%m-%dT%H:00:00Z")

    creds = Credentials.from_service_account_file(str(creds_path), scopes=SCOPES)
    gc = gspread.authorize(creds)
    sh = gc.open_by_key(spreadsheet_id)

    db_uri = f"file:{db_path}?mode=ro"
    conn = sqlite3.connect(db_uri, uri=True, timeout=30.0)
    conn.execute("PRAGMA busy_timeout = 5000;")

    try:
        sensor_daily_sql = """
            SELECT
                r.day_date,
                d.name,
                d.area,
                d.sub_area,
                d.precision_tier,
                d.topic,
                d.match_key,
                d.match_value,
                r.metric,
                r.unit,
                r.sample_count,
                r.val_avg,
                r.val_min,
                r.val_max,
                r.val_sum
            FROM sensor_daily_rollups r
            JOIN devices d ON d.device_id = r.device_id
            WHERE r.day_date > ? AND r.day_date < ?
            ORDER BY r.day_date ASC, d.name ASC, r.metric ASC
        """

        meter_daily_sql = """
            SELECT
                r.day_date,
                d.name,
                d.meter_type,
                d.topic,
                d.match_key,
                d.match_value,
                d.unit,
                r.start_reading,
                r.end_reading,
                r.consumption
            FROM meter_daily_rollups r
            JOIN devices d ON d.device_id = r.device_id
            WHERE r.day_date > ? AND r.day_date < ?
            ORDER BY r.day_date ASC, d.name ASC
        """

        sensor_hourly_sql = """
            SELECT
                r.hour_ts,
                d.name,
                d.area,
                d.sub_area,
                d.precision_tier,
                d.topic,
                d.match_key,
                d.match_value,
                r.metric,
                r.unit,
                r.sample_count,
                r.val_avg,
                r.val_min,
                r.val_max,
                r.val_sum
            FROM sensor_hourly_rollups r
            JOIN devices d ON d.device_id = r.device_id
            WHERE r.hour_ts > ? AND r.hour_ts < ?
            ORDER BY r.hour_ts ASC, d.name ASC, r.metric ASC
        """

        meter_hourly_sql = """
            SELECT
                r.hour_ts,
                d.name,
                d.meter_type,
                d.topic,
                d.match_key,
                d.match_value,
                d.unit,
                r.start_reading,
                r.end_reading,
                r.consumption
            FROM meter_hourly_rollups r
            JOIN devices d ON d.device_id = r.device_id
            WHERE r.hour_ts > ? AND r.hour_ts < ?
            ORDER BY r.hour_ts ASC, d.name ASC
        """

        sync_tab(sh.worksheet("Sensor_Daily"), conn, sensor_daily_sql, today_local)
        sync_tab(sh.worksheet("Meter_Daily"), conn, meter_daily_sql, today_local)
        sync_tab(sh.worksheet("Sensor_Hourly"), conn, sensor_hourly_sql, current_hour_utc, hourly_cutoff, local_tz)
        sync_tab(sh.worksheet("Meter_Hourly"), conn, meter_hourly_sql, current_hour_utc, hourly_cutoff, local_tz)
    finally:
        conn.close()

    return 0


if __name__ == "__main__":
    sys.exit(main())
