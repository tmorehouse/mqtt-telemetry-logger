#!/usr/bin/env python3
"""Entry point for MQTT-to-SQLite Telemetry Logger."""

import logging
import os
from pathlib import Path
import signal
import sys
from typing import Any

from lib.config import load_and_validate_config
from lib.db import TelemetryDB
from lib.mqtt_worker import MqttTelemetryWorker

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("telemetry-logger")

BASE_DIR = Path(__file__).resolve().parent
DEFAULT_CONFIG_PATH = BASE_DIR / "config.yaml"
DEFAULT_SCHEMA_PATH = BASE_DIR / "schema.sql"


def main() -> None:
    cfg_path = Path(os.environ.get("TELEMETRY_CONFIG", str(DEFAULT_CONFIG_PATH)))
    schema_path = Path(os.environ.get("TELEMETRY_SCHEMA", str(DEFAULT_SCHEMA_PATH)))

    try:
        cfg = load_and_validate_config(cfg_path)
    except Exception as exc:
        log.critical("Configuration validation failed: %s", exc)
        sys.exit(1)

    log_level_name = str((cfg.get("logging") or {}).get("level") or "INFO").upper()
    logging.getLogger().setLevel(getattr(logging, log_level_name, logging.INFO))

    db_cfg = cfg.get("database") or {}
    db_path = Path(db_cfg.get("path") or (BASE_DIR / "db" / "telemetry.db"))
    retention_days = int(db_cfg.get("retention_days") or 90)
    hourly_retention_days = db_cfg.get("hourly_retention_days")
    daily_retention_days = db_cfg.get("daily_retention_days")

    db = TelemetryDB(
        db_path=db_path,
        schema_path=schema_path,
        retention_days=retention_days,
        tz_name=cfg.get("timezone"),
        hourly_retention_days=hourly_retention_days,
        daily_retention_days=daily_retention_days,
    )
    sensor_specs, meter_specs = db.sync_devices(
        sensors=cfg.get("sensors") or [],
        meters=cfg.get("meters") or [],
    )

    worker = MqttTelemetryWorker(cfg=cfg, db=db, sensor_specs=sensor_specs, meter_specs=meter_specs)

    def _handle_sig(signum: int, frame: Any) -> None:
        worker.stop_event.set()

    signal.signal(signal.SIGINT, _handle_sig)
    signal.signal(signal.SIGTERM, _handle_sig)

    worker.run()


if __name__ == "__main__":
    main()

