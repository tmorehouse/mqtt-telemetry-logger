"""MQTT ingestion, throttled device summaries, and deduplicated area rollups."""

from datetime import datetime, timedelta
import json
import logging
import threading
import time
from typing import Any, Dict, List, Optional, Tuple

import paho.mqtt.client as mqtt
from paho.mqtt.client import topic_matches_sub
from paho.mqtt.packettypes import PacketTypes
from paho.mqtt.properties import Properties

from lib.config import extract_nested, normalize_field, normalize_value
from lib.db import TelemetryDB, iso_utc, utc_now

log = logging.getLogger("telemetry-logger.mqtt")


class MqttTelemetryWorker:
    def __init__(
        self,
        cfg: Dict[str, Any],
        db: TelemetryDB,
        sensor_specs: List[Dict[str, Any]],
        meter_specs: List[Dict[str, Any]],
    ):
        self.cfg = cfg
        self.db = db
        self.sensor_specs = sensor_specs
        self.meter_specs = meter_specs

        mqtt_cfg = cfg.get("mqtt") or {}
        self.protocol_version = int(mqtt_cfg.get("protocol_version") or 5)

        pub_cfg = cfg.get("publishing") or {}
        self.rollup_interval_sec = int(pub_cfg.get("rollup_interval_sec") or 60)
        self.rollup_heartbeat_sec = int(pub_cfg.get("rollup_heartbeat_sec") or 1800)
        self.device_summary_throttle_sec = int(pub_cfg.get("device_summary_throttle_sec") or 900)
        self.stale_sensor_sec = int(pub_cfg.get("stale_sensor_sec") or 7200)

        self.stop_event = threading.Event()
        self.last_device_summary_ts: Dict[str, float] = {}
        self.last_device_summary_payload: Dict[str, Tuple[Dict[str, Any], Dict[str, Any]]] = {}
        self.device_summary_specs: Dict[str, Dict[str, Any]] = {}
        self.last_rollup_state: Dict[str, Tuple[float, Dict[str, Any]]] = {}
        self.last_retention_check: float = 0.0

        self.client = self._init_mqtt()

    def _init_mqtt(self) -> mqtt.Client:
        mqtt_cfg = self.cfg.get("mqtt") or {}
        host = str(mqtt_cfg.get("host") or "127.0.0.1")
        port = int(mqtt_cfg.get("port") or 1883)
        user = mqtt_cfg.get("user")
        password = mqtt_cfg.get("password")

        proto = mqtt.MQTTv5 if self.protocol_version == 5 else mqtt.MQTTv311
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, protocol=proto)
        if user:
            client.username_pw_set(str(user), str(password or ""))

        client.on_connect = self._on_connect
        client.on_message = self._on_message
        client.reconnect_delay_set(min_delay=1, max_delay=30)

        log.info("Connecting to MQTT broker %s:%d (protocol v%d)", host, port, self.protocol_version)
        client.connect(host, port, keepalive=60)
        return client

    def _publish_entry(self, entry_cfg: Dict[str, Any], topic: str, payload_obj: Dict[str, Any]) -> None:
        retain = True if entry_cfg.get("retain") is None else bool(entry_cfg["retain"])
        expiry = entry_cfg.get("expiry_seconds")

        props: Optional[Properties] = None
        if expiry is not None and self.protocol_version == 5:
            props = Properties(PacketTypes.PUBLISH)
            props.MessageExpiryInterval = int(expiry)

        self.client.publish(
            topic,
            json.dumps(payload_obj),
            qos=0,
            retain=retain,
            properties=props,
        )

    def _on_connect(
        self, client: mqtt.Client, userdata: Any, flags: Any, reason_code: Any, properties: Any = None
    ) -> None:
        if reason_code == 0:
            topics = sorted({s["topic"] for s in self.sensor_specs} | {m["topic"] for m in self.meter_specs})
            for t in topics:
                client.subscribe(t, qos=0)
            log.info("Connected to MQTT broker; subscribed to %d topics", len(topics))
        else:
            log.error("MQTT connection failed: %s", reason_code)

    def _matches_entry(self, spec: Dict[str, Any], topic: str, payload: Dict[str, Any]) -> bool:
        if not topic_matches_sub(spec["topic"], topic):
            return False
        mk = spec["match_key"]
        if not mk:
            return True
        actual = extract_nested(payload, mk)
        if actual is None:
            return False
        return str(actual).strip() == spec["match_val"]

    def _on_message(self, client: mqtt.Client, userdata: Any, msg: mqtt.MQTTMessage) -> None:
        try:
            raw_text = msg.payload.decode("utf-8").strip()
            if not raw_text:
                return
            payload = json.loads(raw_text)
            if not isinstance(payload, dict):
                return
        except (UnicodeDecodeError, json.JSONDecodeError):
            return

        now = utc_now()
        topic = msg.topic

        for spec in self.sensor_specs:
            if self._matches_entry(spec, topic, payload):
                try:
                    self._handle_sensor(spec, payload, now)
                except Exception:
                    log.exception("Failed to ingest sensor '%s' on %s", spec.get("name"), topic)

        for spec in self.meter_specs:
            if self._matches_entry(spec, topic, payload):
                try:
                    self._handle_meter(spec, payload, now)
                except Exception:
                    log.exception("Failed to ingest meter '%s' on %s", spec.get("name"), topic)

    def _handle_sensor(self, spec: Dict[str, Any], payload: Dict[str, Any], now: datetime) -> None:
        fields_cfg = spec.get("fields") or {}
        metrics: Dict[str, Tuple[float, str]] = {}

        for metric_name, f_cfg in fields_cfg.items():
            if not isinstance(f_cfg, dict) or "key" not in f_cfg:
                continue
            norm_val, unit = normalize_field(extract_nested(payload, str(f_cfg["key"])), f_cfg)
            if norm_val is not None:
                metrics[str(metric_name).strip()] = (norm_val, unit)

        if not metrics:
            return

        self.db.record_sensor(spec["device_id"], metrics, now)

        summary_topic = str(spec.get("summary_topic") or "").strip()
        if summary_topic:
            self._maybe_publish_sensor_summary(spec, metrics, now, summary_topic)

    def _handle_meter(self, spec: Dict[str, Any], payload: Dict[str, Any], now: datetime) -> None:
        cons_cfg = (spec.get("fields") or {}).get("consumption")
        if not cons_cfg:
            return

        reading = normalize_value(extract_nested(payload, str(cons_cfg["key"])), cons_cfg)
        if reading is None:
            return

        rolling_enabled = bool(spec.get("rolling_windows", False))
        self.db.record_meter(spec["device_id"], reading, now, rolling_enabled=rolling_enabled)

        summary_topic = str(spec.get("summary_topic") or "").strip()
        if summary_topic:
            self._maybe_publish_meter_summary(spec, reading, now, summary_topic)

    def _maybe_publish_meter_summary(
        self, spec: Dict[str, Any], reading: float, now: datetime, summary_topic: str
    ) -> None:
        mono_now = time.monotonic()
        if (mono_now - self.last_device_summary_ts.get(summary_topic, 0.0)) < self.device_summary_throttle_sec:
            return

        rollups = self.db.get_meter_rollups(spec["device_id"], now)
        rolling = (
            self.db.get_meter_rolling_windows(spec["device_id"], now)
            if spec.get("rolling_windows", False)
            else {}
        )
        cons_cfg = (spec.get("fields") or {}).get("consumption") or {}

        out_payload = {
            "name": spec.get("name"),
            "meter_type": spec.get("meter_type", ""),
            "reading": round(reading, 3),
            "unit": cons_cfg.get("unit", ""),
            **rollups,
            **rolling,
            "updated_at": iso_utc(now),
        }

        self._publish_entry(spec, summary_topic, out_payload)
        self.last_device_summary_ts[summary_topic] = mono_now
        self.device_summary_specs[summary_topic] = spec
        self.last_device_summary_payload[summary_topic] = (spec, out_payload)
        log.debug("Published meter summary -> %s: %s", summary_topic, out_payload)

    def _maybe_publish_sensor_summary(
        self,
        spec: Dict[str, Any],
        metrics: Dict[str, Tuple[float, str]],
        now: datetime,
        summary_topic: str,
    ) -> None:
        mono_now = time.monotonic()
        if (mono_now - self.last_device_summary_ts.get(summary_topic, 0.0)) < self.device_summary_throttle_sec:
            return

        hr_map, dy_map = self.db.get_sensor_metric_rollups(spec["device_id"], now)
        metrics_summary: Dict[str, Any] = {}

        for metric_name, (val, unit) in metrics.items():
            entry: Dict[str, Any] = {"value": round(val, 2)}
            if unit:
                entry["unit"] = unit

            hr_row = hr_map.get(metric_name)
            if hr_row is not None:
                entry["hour_avg"] = round(float(hr_row["val_avg"]), 2)
                entry["hour_min"] = round(float(hr_row["val_min"]), 2)
                entry["hour_max"] = round(float(hr_row["val_max"]), 2)
                entry["hour_sum"] = round(float(hr_row["val_sum"]), 2)
                entry["hour_period_samples"] = int(hr_row["sample_count"])

            dy_row = dy_map.get(metric_name)
            if dy_row is not None:
                entry["day_avg"] = round(float(dy_row["val_avg"]), 2)
                entry["day_min"] = round(float(dy_row["val_min"]), 2)
                entry["day_max"] = round(float(dy_row["val_max"]), 2)
                entry["day_sum"] = round(float(dy_row["val_sum"]), 2)
                entry["day_period_samples"] = int(dy_row["sample_count"])

            metrics_summary[metric_name] = entry

        out_payload: Dict[str, Any] = {
            "name": spec.get("name"),
            "area": spec.get("area", ""),
            "metrics": metrics_summary,
            "updated_at": iso_utc(now),
        }

        self._publish_entry(spec, summary_topic, out_payload)
        self.last_device_summary_ts[summary_topic] = mono_now
        self.device_summary_specs[summary_topic] = spec
        self.last_device_summary_payload[summary_topic] = (spec, out_payload)
        log.debug("Published sensor summary -> %s: %s", summary_topic, out_payload)

    def _heartbeat_device_summaries(self, mono_now: float) -> None:
        now = utc_now()
        for summary_topic, last_ts in list(self.last_device_summary_ts.items()):
            if (mono_now - last_ts) < self.rollup_heartbeat_sec:
                continue
            cached = self.last_device_summary_payload.get(summary_topic)
            if not cached:
                continue
            spec, prev_payload = cached
            payload = dict(prev_payload)
            payload["updated_at"] = iso_utc(now)
            self._publish_entry(spec, summary_topic, payload)
            self.last_device_summary_ts[summary_topic] = mono_now
            log.debug("Heartbeat device summary -> %s", summary_topic)

    def _evaluate_area_rollups(self) -> None:
        rollups = self.cfg.get("rollups") or []
        if not rollups:
            return

        now = utc_now()
        cutoff_str = iso_utc(now - timedelta(seconds=self.stale_sensor_sec))
        mono_now = time.monotonic()

        for r_cfg in rollups:
            summary_topic = str(r_cfg["summary_topic"]).strip()
            areas = [str(a).strip() for a in (r_cfg.get("areas") or []) if str(a).strip()]
            if not areas:
                continue
            tier = str(r_cfg.get("precision_tier") or "primary").strip()

            latest_by_metric = self.db.get_latest_area_readings(areas, tier, cutoff_str)
            temps = latest_by_metric["temperature"]
            hums = latest_by_metric["humidity"]

            if not temps and not hums:
                continue

            period_stats = self.db.get_area_period_stats(areas, tier, now)
            sensor_count = max(len(temps), len(hums))

            comparable: Dict[str, Any] = {
                "sensor_count": sensor_count,
                "temperature": round(sum(temps) / len(temps), 1) if temps else None,
                "humidity": round(sum(hums) / len(hums), 1) if hums else None,
                "day_temp_min": period_stats["day_temp_min"],
                "day_temp_max": period_stats["day_temp_max"],
                "day_humidity_min": period_stats["day_humidity_min"],
                "day_humidity_max": period_stats["day_humidity_max"],
            }

            prev = self.last_rollup_state.get(summary_topic)
            should_publish = (
                prev is None
                or comparable != prev[1]
                or (mono_now - prev[0]) >= self.rollup_heartbeat_sec
            )

            if should_publish:
                out_payload = {
                    "name": r_cfg.get("name", summary_topic),
                    "areas": areas,
                    "sensor_count": comparable["sensor_count"],
                    "temperature": comparable["temperature"],
                    "humidity": comparable["humidity"],
                    **period_stats,
                    "updated_at": iso_utc(now),
                }
                self._publish_entry(r_cfg, summary_topic, out_payload)
                self.last_rollup_state[summary_topic] = (mono_now, comparable)
                log.debug("Published rollup -> %s: %s", summary_topic, out_payload)

    def run(self) -> None:
        self.client.loop_start()
        next_rollup_at = time.monotonic() + 5.0

        try:
            while not self.stop_event.is_set():
                now_mono = time.monotonic()
                if now_mono >= next_rollup_at:
                    try:
                        self._evaluate_area_rollups()
                        self._heartbeat_device_summaries(now_mono)
                        if (now_mono - self.last_retention_check) >= 86400:
                            self.db.purge_old_readings()
                            self.last_retention_check = now_mono
                    except Exception:
                        log.exception("Error during periodic rollup/retention pass")
                    next_rollup_at = now_mono + self.rollup_interval_sec

                self.stop_event.wait(timeout=1.0)
        finally:
            log.info("Shutting down telemetry-logger...")
            self.client.loop_stop()
            self.client.disconnect()
            self.db.close()
