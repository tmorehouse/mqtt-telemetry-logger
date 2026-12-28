"""Configuration loading, validation, and payload value normalization."""

import math
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from paho.mqtt.client import topic_matches_sub
import yaml


def extract_nested(payload: Dict[str, Any], dotted_key: str) -> Any:
    """Resolve dot-separated paths like 'attributes.powerg_temperature'."""
    cur: Any = payload
    for part in dotted_key.split("."):
        if isinstance(cur, dict) and part in cur:
            cur = cur[part]
        else:
            return None
    return cur


def normalize_field(raw_val: Any, field_cfg: Dict[str, Any]) -> Tuple[Optional[float], str]:
    """Convert raw numeric payload field into (canonical_float, canonical_unit)."""
    unit = str(field_cfg.get("unit") or "").strip()
    if raw_val is None or isinstance(raw_val, bool):
        return None, unit
    try:
        val = float(raw_val)
    except (TypeError, ValueError):
        return None, unit
    if math.isnan(val) or math.isinf(val):
        return None, unit

    scale = field_cfg.get("scale")
    if scale is not None:
        val *= float(scale)

    if unit.upper() == "F":
        val = (val - 32.0) * (5.0 / 9.0)
        unit = "C"

    return round(val, 4), unit


def normalize_value(raw_val: Any, field_cfg: Dict[str, Any]) -> Optional[float]:
    """Backward-compatible helper returning only the normalized float value."""
    val, _ = normalize_field(raw_val, field_cfg)
    return val


def _validate_entry_publish_opts(
    entry: Dict[str, Any], label: str, summary_topic: str, proto_ver: int
) -> None:
    has_retain = "retain" in entry and entry["retain"] is not None
    has_expiry = "expiry_seconds" in entry and entry["expiry_seconds"] is not None

    if not summary_topic and (has_retain or has_expiry):
        raise ValueError(
            f"Config error: {label} defines 'retain' or 'expiry_seconds' without a 'summary_topic'."
        )

    if has_retain and not isinstance(entry["retain"], bool):
        raise ValueError(f"Config error: {label} 'retain' must be a boolean (true/false).")

    if has_expiry:
        val = entry["expiry_seconds"]
        if isinstance(val, bool) or not isinstance(val, int) or val <= 0:
            raise ValueError(
                f"Config error: {label} 'expiry_seconds' must be a positive integer (seconds)."
            )
        if proto_ver != 5:
            raise ValueError(
                f"Config error: {label} 'expiry_seconds' requires mqtt.protocol_version: 5."
            )


def load_and_validate_config(config_path: Path) -> Dict[str, Any]:
    """Load YAML config and abort if any publish topic collides, duplicates, or has invalid options."""
    if not config_path.exists():
        raise FileNotFoundError(f"Config file not found: {config_path}")

    with config_path.open("r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f) or {}

    mqtt_cfg = cfg.get("mqtt") or {}
    proto_ver = mqtt_cfg.get("protocol_version", 5)
    if isinstance(proto_ver, bool) or proto_ver not in (3, 5):
        raise ValueError("Config error: mqtt.protocol_version must be 3 (MQTT v3.1.1) or 5 (MQTT v5).")

    sensors = cfg.get("sensors") or []
    meters = cfg.get("meters") or []
    rollups = cfg.get("rollups") or []

    ingest_topics: List[str] = []
    for entry in sensors:
        t = str(entry.get("topic") or "").strip()
        if not t:
            raise ValueError(f"Sensor entry missing 'topic': {entry}")
        ingest_topics.append(t)

    for entry in meters:
        t = str(entry.get("topic") or "").strip()
        if not t:
            raise ValueError(f"Meter entry missing 'topic': {entry}")
        ingest_topics.append(t)

    publish_topics: List[Tuple[str, str]] = []
    for entry in sensors:
        st = str(entry.get("summary_topic") or "").strip()
        label = f"sensor '{entry.get('name', entry['topic'])}'"
        _validate_entry_publish_opts(entry, label, st, proto_ver)
        if st:
            publish_topics.append((label, st))

    for entry in meters:
        st = str(entry.get("summary_topic") or "").strip()
        label = f"meter '{entry.get('name', entry['topic'])}'"
        _validate_entry_publish_opts(entry, label, st, proto_ver)
        rolling_windows = entry.get("rolling_windows", False)
        if not isinstance(rolling_windows, bool):
            raise ValueError(f"Config error: {label} 'rolling_windows' must be a boolean (true/false).")
        entry["rolling_windows"] = rolling_windows
        if st:
            publish_topics.append((label, st))

    for entry in rollups:
        st = str(entry.get("summary_topic") or "").strip()
        if not st:
            raise ValueError(f"Rollup entry missing 'summary_topic': {entry}")
        label = f"rollup '{entry.get('name', st)}'"
        _validate_entry_publish_opts(entry, label, st, proto_ver)
        publish_topics.append((label, st))

    seen_publish_topics: Dict[str, str] = {}
    for source_label, pub_topic in publish_topics:
        if "+" in pub_topic or "#" in pub_topic:
            raise ValueError(
                f"Config error: {source_label} summary_topic '{pub_topic}' cannot contain MQTT wildcards."
            )
        if pub_topic in seen_publish_topics:
            raise ValueError(
                f"Config error: duplicate summary_topic '{pub_topic}' defined in both "
                f"{seen_publish_topics[pub_topic]} and {source_label}."
            )
        seen_publish_topics[pub_topic] = source_label

        for in_topic in ingest_topics:
            if pub_topic == in_topic or topic_matches_sub(in_topic, pub_topic):
                raise ValueError(
                    f"Config error: {source_label} summary_topic '{pub_topic}' "
                    f"collides with ingest topic '{in_topic}' (infinite loop risk)."
                )

    db_cfg = cfg.get("database") or {}
    for key in ("retention_days", "hourly_retention_days", "daily_retention_days"):
        if key in db_cfg and db_cfg[key] is not None:
            val = db_cfg[key]
            if isinstance(val, bool) or not isinstance(val, int) or val < 0:
                raise ValueError(
                    f"Config error: database.{key} must be a non-negative integer (0 = keep forever)."
                )
            if key == "retention_days" and val < 1:
                raise ValueError("Config error: database.retention_days must be at least 1.")

    return cfg
