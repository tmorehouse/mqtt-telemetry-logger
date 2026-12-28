"""SQLite database management, timezone-agnostic rollups, and retention."""

from datetime import datetime, timedelta, timezone, tzinfo
import logging
from pathlib import Path
import sqlite3
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

log = logging.getLogger("telemetry-logger.db")


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def iso_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def minute_bucket_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:00Z")


def hour_bucket_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:00:00Z")


def resolve_local_tz(tz_name: Optional[str]) -> tzinfo:
    """Resolve configured IANA timezone, falling back to host OS local timezone."""
    if tz_name:
        try:
            return ZoneInfo(str(tz_name).strip())
        except Exception:
            log.warning("Invalid timezone '%s' in config; falling back to host local timezone", tz_name)
    local_tz = datetime.now().astimezone().tzinfo
    return local_tz if local_tz is not None else timezone.utc


class TelemetryDB:
    def __init__(
        self,
        db_path: Path,
        schema_path: Path,
        retention_days: int,
        tz_name: Optional[str] = None,
        hourly_retention_days: Optional[int] = None,
        daily_retention_days: Optional[int] = None,
    ):
        self.db_path = db_path
        self.schema_path = schema_path
        self.retention_days = max(1, int(retention_days))
        self.hourly_retention_days = int(hourly_retention_days) if hourly_retention_days else 0
        self.daily_retention_days = int(daily_retention_days) if daily_retention_days else 0
        self.local_tz = resolve_local_tz(tz_name)

        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(str(self.db_path), timeout=30.0, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode = WAL;")
        self.conn.execute("PRAGMA synchronous = NORMAL;")
        self.conn.execute("PRAGMA foreign_keys = ON;")
        self.conn.execute("PRAGMA busy_timeout = 5000;")

        self._ensure_schema()

    def _ensure_schema(self) -> None:
        row = self.conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='devices';"
        ).fetchone()
        if row is None:
            if not self.schema_path.exists():
                raise FileNotFoundError(f"Database uninitialized and schema not found: {self.schema_path}")
            log.info("Initializing new SQLite database at %s from %s", self.db_path, self.schema_path)
            with self.schema_path.open("r", encoding="utf-8") as f:
                self.conn.executescript(f.read())
            self.conn.commit()

    def day_bucket_local(self, dt: datetime) -> str:
        return dt.astimezone(self.local_tz).strftime("%Y-%m-%d")

    def month_bucket_local(self, dt: datetime) -> str:
        return dt.astimezone(self.local_tz).strftime("%Y-%m")

    def sync_devices(
        self, sensors: List[Dict[str, Any]], meters: List[Dict[str, Any]]
    ) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
        """Upsert configured sensors and meters into `devices` and return enriched specs."""
        now_str = iso_utc(utc_now())
        sensor_specs: List[Dict[str, Any]] = []
        meter_specs: List[Dict[str, Any]] = []

        with self.conn:
            for s in sensors:
                topic = str(s["topic"]).strip()
                match_cfg = s.get("match") or {}
                match_key = str(match_cfg.get("key") or "").strip()
                match_val = str(match_cfg.get("value") if match_cfg.get("value") is not None else "").strip()
                name = str(s.get("name") or topic).strip()
                area = str(s.get("area") or "").strip()
                sub_area = str(s.get("sub_area") or "").strip()
                tier = str(s.get("precision_tier") or "primary").strip()

                self.conn.execute(
                    """
                    INSERT INTO devices (
                        category, topic, match_key, match_value, name,
                        area, sub_area, precision_tier, meter_type, unit,
                        created_at, updated_at
                    ) VALUES ('sensor', ?, ?, ?, ?, ?, ?, ?, '', '', ?, ?)
                    ON CONFLICT(category, topic, match_key, match_value) DO UPDATE SET
                        name = excluded.name,
                        area = excluded.area,
                        sub_area = excluded.sub_area,
                        precision_tier = excluded.precision_tier,
                        updated_at = excluded.updated_at
                    """,
                    (topic, match_key, match_val, name, area, sub_area, tier, now_str, now_str),
                )
                dev_id = self.conn.execute(
                    """
                    SELECT device_id FROM devices
                    WHERE category='sensor' AND topic=? AND match_key=? AND match_value=?
                    """,
                    (topic, match_key, match_val),
                ).fetchone()["device_id"]

                spec = dict(s)
                spec["device_id"] = int(dev_id)
                spec["topic"] = topic
                spec["match_key"] = match_key
                spec["match_val"] = match_val
                spec["precision_tier"] = tier
                sensor_specs.append(spec)

            for m in meters:
                topic = str(m["topic"]).strip()
                match_cfg = m.get("match") or {}
                match_key = str(match_cfg.get("key") or "").strip()
                match_val = str(match_cfg.get("value") if match_cfg.get("value") is not None else "").strip()
                name = str(m.get("name") or topic).strip()
                meter_type = str(m.get("meter_type") or "").strip()
                cons_cfg = (m.get("fields") or {}).get("consumption") or {}
                unit = str(cons_cfg.get("unit") or "").strip()

                self.conn.execute(
                    """
                    INSERT INTO devices (
                        category, topic, match_key, match_value, name,
                        area, sub_area, precision_tier, meter_type, unit,
                        created_at, updated_at
                    ) VALUES ('meter', ?, ?, ?, ?, '', '', 'primary', ?, ?, ?, ?)
                    ON CONFLICT(category, topic, match_key, match_value) DO UPDATE SET
                        name = excluded.name,
                        meter_type = excluded.meter_type,
                        unit = excluded.unit,
                        updated_at = excluded.updated_at
                    """,
                    (topic, match_key, match_val, name, meter_type, unit, now_str, now_str),
                )
                dev_id = self.conn.execute(
                    """
                    SELECT device_id FROM devices
                    WHERE category='meter' AND topic=? AND match_key=? AND match_value=?
                    """,
                    (topic, match_key, match_val),
                ).fetchone()["device_id"]

                spec = dict(m)
                spec["device_id"] = int(dev_id)
                spec["topic"] = topic
                spec["match_key"] = match_key
                spec["match_val"] = match_val
                meter_specs.append(spec)

        log.info("Synced %d sensors and %d meters into %s", len(sensor_specs), len(meter_specs), self.db_path)
        return sensor_specs, meter_specs

    def record_sensor(
        self, device_id: int, metrics: Dict[str, Tuple[float, str]], now: datetime
    ) -> None:
        """Write raw metric samples and update hourly (UTC) + daily (local) rollups."""
        if not metrics:
            return
        ts_str = iso_utc(now)
        hr_str = hour_bucket_utc(now)
        day_str = self.day_bucket_local(now)

        with self.conn:
            for metric, (val, unit) in metrics.items():
                self.conn.execute(
                    """
                    INSERT INTO sensor_readings (device_id, ts, metric, value, unit)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (device_id, ts_str, metric, val, unit),
                )
                self._upsert_sensor_rollup(
                    table="sensor_hourly_rollups",
                    bucket_col="hour_ts",
                    bucket_val=hr_str,
                    device_id=device_id,
                    metric=metric,
                    unit=unit,
                    val=val,
                )
                self._upsert_sensor_rollup(
                    table="sensor_daily_rollups",
                    bucket_col="day_date",
                    bucket_val=day_str,
                    device_id=device_id,
                    metric=metric,
                    unit=unit,
                    val=val,
                )

    def _upsert_sensor_rollup(
        self,
        table: str,
        bucket_col: str,
        bucket_val: str,
        device_id: int,
        metric: str,
        unit: str,
        val: float,
    ) -> None:
        row = self.conn.execute(
            f"SELECT * FROM {table} WHERE device_id = ? AND {bucket_col} = ? AND metric = ?",
            (device_id, bucket_val, metric),
        ).fetchone()

        if row is None:
            self.conn.execute(
                f"""
                INSERT INTO {table} (
                    device_id, {bucket_col}, metric, unit, sample_count,
                    val_avg, val_min, val_max, val_sum
                ) VALUES (?, ?, ?, ?, 1, ?, ?, ?, ?)
                """,
                (device_id, bucket_val, metric, unit, val, val, val, val),
            )
            return

        n = int(row["sample_count"])
        new_n = n + 1
        new_sum = round(float(row["val_sum"]) + val, 6)
        new_avg = round(new_sum / new_n, 4)
        new_min = min(float(row["val_min"]), val)
        new_max = max(float(row["val_max"]), val)
        eff_unit = unit if unit else str(row["unit"] or "")

        self.conn.execute(
            f"""
            UPDATE {table}
            SET unit = ?, sample_count = ?, val_avg = ?, val_min = ?, val_max = ?, val_sum = ?
            WHERE device_id = ? AND {bucket_col} = ? AND metric = ?
            """,
            (eff_unit, new_n, new_avg, new_min, new_max, new_sum, device_id, bucket_val, metric),
        )

    def record_meter(
        self,
        device_id: int,
        reading: float,
        now: datetime,
        rolling_enabled: bool = False
    ) -> None:
        ts_str = iso_utc(now)
        hr_str = hour_bucket_utc(now)
        day_str = self.day_bucket_local(now)
        mon_str = self.month_bucket_local(now)

        with self.conn:
            prev = self.conn.execute(
                "SELECT reading FROM meter_readings WHERE device_id = ? ORDER BY id DESC LIMIT 1",
                (device_id,),
            ).fetchone()

            if prev is None:
                delta = 0.0
            else:
                diff = round(reading - float(prev["reading"]), 6)
                delta = diff if diff >= 0 else 0.0

            self.conn.execute(
                "INSERT INTO meter_readings (device_id, ts, reading, delta) VALUES (?, ?, ?, ?)",
                (device_id, ts_str, reading, delta),
            )

            for table, col, bval in (
                ("meter_hourly_rollups", "hour_ts", hr_str),
                ("meter_daily_rollups", "day_date", day_str),
                ("meter_monthly_rollups", "month_str", mon_str),
            ):
                self.conn.execute(
                    f"""
                    INSERT INTO {table} (device_id, {col}, start_reading, end_reading, consumption)
                    VALUES (?, ?, ?, ?, ?)
                    ON CONFLICT(device_id, {col}) DO UPDATE SET
                        end_reading = excluded.end_reading,
                        consumption = ROUND({table}.consumption + excluded.consumption, 6)
                    """,
                    (device_id, bval, reading, reading, delta),
                )

            if rolling_enabled and delta > 0:
                min_str = minute_bucket_utc(now)
                self.conn.execute(
                    """
                    INSERT INTO meter_rolling_buckets (device_id, bucket_ts, consumption)
                    VALUES (?, ?, ?)
                    ON CONFLICT(device_id, bucket_ts) DO UPDATE SET
                        consumption = ROUND(meter_rolling_buckets.consumption + excluded.consumption, 6)
                    """,
                    (device_id, min_str, delta),
                )

    def get_meter_rollups(self, device_id: int, now: datetime) -> Dict[str, float]:
        hr_str = hour_bucket_utc(now)
        day_str = self.day_bucket_local(now)
        mon_str = self.month_bucket_local(now)

        hr = self.conn.execute(
            "SELECT consumption FROM meter_hourly_rollups WHERE device_id=? AND hour_ts=?",
            (device_id, hr_str),
        ).fetchone()
        dy = self.conn.execute(
            "SELECT consumption FROM meter_daily_rollups WHERE device_id=? AND day_date=?",
            (device_id, day_str),
        ).fetchone()
        mo = self.conn.execute(
            "SELECT consumption FROM meter_monthly_rollups WHERE device_id=? AND month_str=?",
            (device_id, mon_str),
        ).fetchone()

        return {
            "current_hour": round(float(hr["consumption"]), 3) if hr else 0.0,
            "current_day": round(float(dy["consumption"]), 3) if dy else 0.0,
            "current_month": round(float(mo["consumption"]), 3) if mo else 0.0,
        }

    def get_meter_rolling_windows(self, device_id: int, now: datetime) -> Dict[str, float]:
        utc_now_dt = now.astimezone(timezone.utc)
        cut_1h = iso_utc(utc_now_dt - timedelta(hours=1))
        cut_24h = iso_utc(utc_now_dt - timedelta(hours=24))
        cut_7d = iso_utc(utc_now_dt - timedelta(days=7))

        def _sum_since(cutoff: str) -> float:
            row = self.conn.execute(
                """
                SELECT COALESCE(SUM(consumption), 0.0) AS total
                FROM meter_rolling_buckets
                WHERE device_id = ? AND bucket_ts > ?
                """,
                (device_id, cutoff),
            ).fetchone()
            return round(float(row["total"]), 3) if row else 0.0

        return {
            "rolling_1h": _sum_since(cut_1h),
            "rolling_24h": _sum_since(cut_24h),
            "rolling_7d": _sum_since(cut_7d),
        }

    def get_sensor_metric_rollups(
        self, device_id: int, now: datetime
    ) -> Tuple[Dict[str, sqlite3.Row], Dict[str, sqlite3.Row]]:
        hr_str = hour_bucket_utc(now)
        day_str = self.day_bucket_local(now)
        hr_rows = self.conn.execute(
            "SELECT * FROM sensor_hourly_rollups WHERE device_id=? AND hour_ts=?",
            (device_id, hr_str),
        ).fetchall()
        dy_rows = self.conn.execute(
            "SELECT * FROM sensor_daily_rollups WHERE device_id=? AND day_date=?",
            (device_id, day_str),
        ).fetchall()
        return (
            {str(r["metric"]): r for r in hr_rows},
            {str(r["metric"]): r for r in dy_rows},
        )

    def get_latest_area_readings(
        self, areas: List[str], precision_tier: str, cutoff_iso: str
    ) -> Dict[str, List[float]]:
        """Latest temperature and humidity readings per device in target areas & precision tier."""
        placeholders = ",".join("?" for _ in areas)
        query = f"""
            SELECT r.device_id, r.metric, r.value
            FROM sensor_readings r
            JOIN (
                SELECT sr.device_id, sr.metric, MAX(sr.id) AS max_id
                FROM sensor_readings sr
                JOIN devices d ON d.device_id = sr.device_id
                WHERE d.category = 'sensor'
                  AND d.area IN ({placeholders})
                  AND d.precision_tier = ?
                  AND sr.metric IN ('temperature', 'humidity')
                  AND sr.ts >= ?
                GROUP BY sr.device_id, sr.metric
            ) latest ON latest.max_id = r.id
        """
        rows = self.conn.execute(query, (*areas, precision_tier, cutoff_iso)).fetchall()
        out: Dict[str, List[float]] = {"temperature": [], "humidity": []}
        for row in rows:
            m = str(row["metric"])
            if m in out:
                out[m].append(float(row["value"]))
        return out

    def get_area_period_stats(
        self, areas: List[str], precision_tier: str, now: datetime
    ) -> Dict[str, Optional[float]]:
        day_str = self.day_bucket_local(now)
        placeholders = ",".join("?" for _ in areas)
        query = f"""
            SELECT dr.metric, MIN(dr.val_min) AS min_val, MAX(dr.val_max) AS max_val
            FROM sensor_daily_rollups dr
            JOIN devices d ON d.device_id = dr.device_id
            WHERE d.category = 'sensor'
              AND d.area IN ({placeholders})
              AND d.precision_tier = ?
              AND dr.day_date = ?
              AND dr.metric IN ('temperature', 'humidity')
            GROUP BY dr.metric
        """
        rows = self.conn.execute(query, (*areas, precision_tier, day_str)).fetchall()
        stats: Dict[str, Optional[float]] = {
            "day_temp_min": None,
            "day_temp_max": None,
            "day_humidity_min": None,
            "day_humidity_max": None,
        }
        for row in rows:
            m = str(row["metric"])
            if m == "temperature":
                stats["day_temp_min"] = round(float(row["min_val"]), 1) if row["min_val"] is not None else None
                stats["day_temp_max"] = round(float(row["max_val"]), 1) if row["max_val"] is not None else None
            elif m == "humidity":
                stats["day_humidity_min"] = round(float(row["min_val"]), 1) if row["min_val"] is not None else None
                stats["day_humidity_max"] = round(float(row["max_val"]), 1) if row["max_val"] is not None else None
        return stats

    def purge_old_readings(self) -> None:
        now = utc_now()
        raw_cutoff = iso_utc(now - timedelta(days=self.retention_days))
        rolling_days = max(self.retention_days, 14)
        rolling_cutoff = iso_utc(now - timedelta(days=rolling_days))
        with self.conn:
            s_del = self.conn.execute("DELETE FROM sensor_readings WHERE ts < ?", (raw_cutoff,)).rowcount
            m_del = self.conn.execute("DELETE FROM meter_readings WHERE ts < ?", (raw_cutoff,)).rowcount
            mr_del = self.conn.execute("DELETE FROM meter_rolling_buckets WHERE bucket_ts <= ?", (rolling_cutoff,)).rowcount

            sh_del = mh_del = 0
            if self.hourly_retention_days > 0:
                hourly_cutoff = hour_bucket_utc(now - timedelta(days=self.hourly_retention_days))
                sh_del = self.conn.execute(
                    "DELETE FROM sensor_hourly_rollups WHERE hour_ts < ?", (hourly_cutoff,)
                ).rowcount
                mh_del = self.conn.execute(
                    "DELETE FROM meter_hourly_rollups WHERE hour_ts < ?", (hourly_cutoff,)
                ).rowcount

            sd_del = md_del = 0
            if self.daily_retention_days > 0:
                daily_cutoff = (now.astimezone(self.local_tz) - timedelta(days=self.daily_retention_days)).strftime(
                    "%Y-%m-%d"
                )
                sd_del = self.conn.execute(
                    "DELETE FROM sensor_daily_rollups WHERE day_date < ?", (daily_cutoff,)
                ).rowcount
                md_del = self.conn.execute(
                    "DELETE FROM meter_daily_rollups WHERE day_date < ?", (daily_cutoff,)
                ).rowcount

        if s_del or m_del:
            log.info("Raw retention purge (< %s): removed %d sensor rows, %d meter rows", raw_cutoff, s_del, m_del)
        if mr_del:
            log.info("Rolling bucket retention purge (%d days): removed %d rows", rolling_days, mr_del)
        if sh_del or mh_del:
            log.info(
                "Hourly rollup retention purge (%d days): removed %d sensor rows, %d meter rows",
                self.hourly_retention_days,
                sh_del,
                mh_del,
            )
        if sd_del or md_del:
            log.info(
                "Daily rollup retention purge (%d days): removed %d sensor rows, %d meter rows",
                self.daily_retention_days,
                sd_del,
                md_del,
            )

    def close(self) -> None:
        self.conn.close()
