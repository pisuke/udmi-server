#!/usr/bin/env python3
"""UDMI MQTT to InfluxDB v2 Ingestor.

Subscribes to UDMI device topics (/devices/<id>/state, /devices/<id>/events/pointset,
/devices/<id>/events/system) and Mosquitto $SYS/broker/# topics, writing structured
time-series points into InfluxDB v2 for Grafana visualization.
"""

import json
import logging
import os
import signal
import sys
import time
from datetime import datetime, timezone
from typing import Any, Optional

import paho.mqtt.client as mqtt
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import ASYNCHRONOUS

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("udmi-ingestor")

MQTT_HOST = os.getenv("MQTT_HOST", "mosquitto")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_USERNAME = os.getenv("MQTT_USERNAME", "")
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD", "")

INFLUXDB_URL = os.getenv("INFLUXDB_URL", "http://influxdb:8086")
INFLUXDB_TOKEN = os.getenv("INFLUXDB_TOKEN", "udmi-dev-super-secret-token")
INFLUXDB_ORG = os.getenv("INFLUXDB_ORG", "udmi")
INFLUXDB_BUCKET = os.getenv("INFLUXDB_BUCKET", "udmi_telemetry")
DEFAULT_REGISTRY = os.getenv("DEFAULT_REGISTRY", "default")

TOPICS = [
    ("/r/+/d/+/events/pointset", 0),
    ("r/+/d/+/events/pointset", 0),
    ("/r/+/d/+/events/system", 0),
    ("r/+/d/+/events/system", 0),
    ("/r/+/d/+/state", 1),
    ("r/+/d/+/state", 1),
    ("/devices/+/events/pointset", 0),
    ("devices/+/events/pointset", 0),
    ("/devices/+/events/system", 0),
    ("devices/+/events/system", 0),
    ("/devices/+/state", 1),
    ("devices/+/state", 1),
    ("$SYS/broker/#", 0),
]

# Subset of $SYS/broker/* metrics we care about storing
SYS_NUMERIC_PREFIXES = (
    "$SYS/broker/clients/",
    "$SYS/broker/messages/",
    "$SYS/broker/load/",
    "$SYS/broker/bytes/",
    "$SYS/broker/store/messages/",
    "$SYS/broker/subscriptions/count",
    "$SYS/broker/retained messages/count",
    "$SYS/broker/heap/current",
    "$SYS/broker/uptime",
)


def parse_timestamp(ts_str: Optional[str]) -> datetime:
    """Parse an ISO-8601 UDMI timestamp or return current UTC time."""
    if not ts_str or not isinstance(ts_str, str):
        return datetime.now(timezone.utc)
    try:
        normalized = ts_str.replace("Z", "+00:00")
        dt = datetime.fromisoformat(normalized)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    except ValueError:
        return datetime.now(timezone.utc)


def extract_device_topic(topic: str) -> Optional[tuple[str, str, str]]:
    """Return (registry_id, device_id, subtopic) for a UDMI device topic, or None.

    Supports both multi-registry (/r/<registry_id>/d/<device_id>/<subtopic>)
    and single-registry (/devices/<device_id>/<subtopic>) topic layouts.
    """
    parts = topic.lstrip("/").split("/")
    if len(parts) >= 5 and parts[0] == "r" and parts[2] == "d":
        registry_id = parts[1]
        device_id = parts[3]
        subtopic = "/".join(parts[4:])
        return registry_id, device_id, subtopic
    if len(parts) >= 3 and parts[0] == "devices":
        device_id = parts[1]
        subtopic = "/".join(parts[2:])
        return DEFAULT_REGISTRY, device_id, subtopic
    return None


def coerce_numeric(value: Any) -> Optional[float]:
    """Convert bool/int/float to float for uniform time-series plotting."""
    if isinstance(value, bool):
        return 1.0 if value else 0.0
    if isinstance(value, (int, float)):
        return float(value)
    return None


class UdmiIngestor:
    def __init__(self) -> None:
        self.influx_client = InfluxDBClient(
            url=INFLUXDB_URL,
            token=INFLUXDB_TOKEN,
            org=INFLUXDB_ORG,
        )
        self.write_api = self.influx_client.write_api(write_options=ASYNCHRONOUS)
        self.running = True

        self.mqtt_client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id="udmi-ingestor",
        )
        if MQTT_USERNAME:
            self.mqtt_client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)
        self.mqtt_client.on_connect = self.on_connect
        self.mqtt_client.on_disconnect = self.on_disconnect
        self.mqtt_client.on_message = self.on_message

    def write_points(self, points: list[Point]) -> None:
        if not points:
            return
        try:
            self.write_api.write(
                bucket=INFLUXDB_BUCKET,
                org=INFLUXDB_ORG,
                record=points,
                write_precision=WritePrecision.NS,
            )
        except Exception as exc:
            logger.error("Failed to write %d points to InfluxDB: %s", len(points), exc)

    def on_connect(
        self,
        client: mqtt.Client,
        userdata: Any,
        flags: mqtt.ConnectFlags,
        reason_code: mqtt.ReasonCode,
        properties: Any,
    ) -> None:
        if reason_code == 0:
            logger.info("Connected to MQTT broker %s:%d", MQTT_HOST, MQTT_PORT)
            for topic, qos in TOPICS:
                client.subscribe(topic, qos=qos)
        else:
            logger.warning("MQTT connection failed with reason_code=%s", reason_code)

    def on_disconnect(
        self,
        client: mqtt.Client,
        userdata: Any,
        disconnect_flags: mqtt.DisconnectFlags,
        reason_code: mqtt.ReasonCode,
        properties: Any,
    ) -> None:
        logger.warning("Disconnected from MQTT broker (reason_code=%s)", reason_code)

    def on_message(
        self,
        client: mqtt.Client,
        userdata: Any,
        msg: mqtt.MQTTMessage,
    ) -> None:
        topic = msg.topic
        payload_str = msg.payload.decode("utf-8", errors="replace").strip()
        if not payload_str:
            return

        if topic.startswith("$SYS/broker/"):
            self.handle_sys_metric(topic, payload_str)
            return

        parsed = extract_device_topic(topic)
        if not parsed:
            return
        registry_id, device_id, subtopic = parsed

        try:
            data = json.loads(payload_str)
        except json.JSONDecodeError as exc:
            logger.warning("Invalid JSON on %s: %s", topic, exc)
            return

        if not isinstance(data, dict):
            return

        if subtopic == "events/pointset":
            self.handle_pointset_event(registry_id, device_id, data)
        elif subtopic == "state":
            self.handle_state(registry_id, device_id, data)
        elif subtopic == "events/system":
            self.handle_system_event(registry_id, device_id, data)

    def handle_sys_metric(self, topic: str, payload_str: str) -> None:
        if not topic.startswith(SYS_NUMERIC_PREFIXES) and topic != "$SYS/broker/version":
            return

        metric_name = topic.removeprefix("$SYS/broker/")
        now = datetime.now(timezone.utc)
        point = Point("mosquitto_sys").tag("metric", metric_name).time(now)

        if topic == "$SYS/broker/uptime" and payload_str.endswith(" seconds"):
            try:
                seconds = float(payload_str.split()[0])
                point.field("value", seconds)
                self.write_points([point])
                return
            except ValueError:
                pass

        try:
            num_val = float(payload_str)
            point.field("value", num_val)
        except ValueError:
            point.field("value_str", payload_str)

        self.write_points([point])

    def handle_pointset_event(self, registry_id: str, device_id: str, data: dict[str, Any]) -> None:
        ts = parse_timestamp(data.get("timestamp"))
        partial = str(bool(data.get("partial_update", False))).lower()
        points_map = data.get("points")
        if not isinstance(points_map, dict):
            return

        influx_points: list[Point] = []
        for point_name, point_data in points_map.items():
            if not isinstance(point_data, dict) or "present_value" not in point_data:
                continue
            val = point_data["present_value"]
            p = (
                Point("udmi_pointset")
                .tag("registry_id", registry_id)
                .tag("device_id", device_id)
                .tag("point_name", str(point_name))
                .tag("partial_update", partial)
                .time(ts)
            )
            num_val = coerce_numeric(val)
            if num_val is not None:
                p.field("value", num_val)
            else:
                p.field("value_str", str(val))
            influx_points.append(p)

        self.write_points(influx_points)
        logger.debug("Ingested %d pointset values for %s/%s", len(influx_points), registry_id, device_id)

    def handle_state(self, registry_id: str, device_id: str, data: dict[str, Any]) -> None:
        ts = parse_timestamp(data.get("timestamp"))
        influx_points: list[Point] = []

        system = data.get("system") if isinstance(data.get("system"), dict) else {}
        operation = system.get("operation") if isinstance(system.get("operation"), dict) else {}
        hardware = system.get("hardware") if isinstance(system.get("hardware"), dict) else {}
        software = system.get("software") if isinstance(system.get("software"), dict) else {}
        status = system.get("status") if isinstance(system.get("status"), dict) else {}

        pointset = data.get("pointset") if isinstance(data.get("pointset"), dict) else {}
        ps_points = pointset.get("points") if isinstance(pointset.get("points"), dict) else {}

        state_point = (
            Point("udmi_state")
            .tag("registry_id", registry_id)
            .tag("device_id", device_id)
            .field("operational", 1 if operation.get("operational", False) else 0)
            .field("last_config", str(system.get("last_config", "")))
            .field("state_etag", str(pointset.get("state_etag", "")))
            .field("make", str(hardware.get("make", "")))
            .field("model", str(hardware.get("model", "")))
            .field("firmware_version", str(software.get("firmware", "")))
            .field("serial_no", str(system.get("serial_no", "")))
            .field("status_level", int(status.get("level", 200)) if isinstance(status.get("level"), (int, float)) else 200)
            .field("status_category", str(status.get("category", "")))
            .field("status_message", str(status.get("message", "")))
            .field("point_count", len(ps_points))
            .time(ts)
        )
        influx_points.append(state_point)

        for pt_name, pt_state in ps_points.items():
            if not isinstance(pt_state, dict):
                continue
            pt_status = pt_state.get("status") if isinstance(pt_state.get("status"), dict) else {}
            p = (
                Point("udmi_point_state")
                .tag("registry_id", registry_id)
                .tag("device_id", device_id)
                .tag("point_name", str(pt_name))
                .field("value_state", str(pt_state.get("value_state", "")))
                .field("status_level", int(pt_status.get("level", 200)) if isinstance(pt_status.get("level"), (int, float)) else 200)
                .field("status_category", str(pt_status.get("category", "")))
                .field("status_message", str(pt_status.get("message", "")))
                .time(ts)
            )
            influx_points.append(p)

        self.write_points(influx_points)
        logger.debug("Ingested state for %s (%d points)", device_id, len(ps_points))

    def handle_system_event(self, registry_id: str, device_id: str, data: dict[str, Any]) -> None:
        logentries = data.get("logentries")
        if not isinstance(logentries, list):
            return

        influx_points: list[Point] = []
        for idx, entry in enumerate(logentries):
            if not isinstance(entry, dict):
                continue
            ts = parse_timestamp(entry.get("timestamp") or data.get("timestamp"))
            # Add nanosecond offset per entry so multiple logs at the same second don't collide
            ts_ns = int(ts.timestamp() * 1_000_000_000) + idx
            level = entry.get("level", 200)
            category = str(entry.get("category", "system"))
            message = str(entry.get("message", ""))

            p = (
                Point("udmi_system_events")
                .tag("registry_id", registry_id)
                .tag("device_id", device_id)
                .tag("category", category)
                .tag("level", str(level))
                .field("level_num", int(level) if isinstance(level, (int, float)) else 200)
                .field("message", message)
                .time(ts_ns, write_precision=WritePrecision.NS)
            )
            influx_points.append(p)

        self.write_points(influx_points)

    def run(self) -> None:
        while self.running:
            try:
                self.mqtt_client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
                self.mqtt_client.loop_forever()
            except Exception as exc:
                if not self.running:
                    break
                logger.error("MQTT loop error: %s; retrying in 5s...", exc)
                time.sleep(5)

    def stop(self) -> None:
        self.running = False
        try:
            self.mqtt_client.disconnect()
        except Exception:
            pass
        try:
            self.write_api.close()
            self.influx_client.close()
        except Exception:
            pass


def main() -> None:
    ingestor = UdmiIngestor()

    def _shutdown(signum: int, frame: Any) -> None:
        logger.info("Received signal %d, shutting down...", signum)
        ingestor.stop()
        sys.exit(0)

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    logger.info(
        "Starting UDMI Ingestor (MQTT=%s:%d, InfluxDB=%s, bucket=%s)",
        MQTT_HOST,
        MQTT_PORT,
        INFLUXDB_URL,
        INFLUXDB_BUCKET,
    )
    ingestor.run()


if __name__ == "__main__":
    main()
