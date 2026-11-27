#!/usr/bin/env python3
"""Simulated ESP8266 UDMI device for testing udmi-server + Grafana."""

import json
import math
import os
import random
import signal
import sys
import time
from datetime import datetime, timezone

import paho.mqtt.client as mqtt

DEVICE_ID = sys.argv[1] if len(sys.argv) > 1 else os.getenv("DEVICE_ID", "ESP-1")
REGISTRY_ID = sys.argv[2] if len(sys.argv) > 2 else os.getenv("REGISTRY_ID", "")
MQTT_HOST = os.getenv("MQTT_HOST", "mosquitto")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))

TOPIC_PREFIX = (
    f"/r/{REGISTRY_ID}/d/{DEVICE_ID}"
    if REGISTRY_ID and REGISTRY_ID != "default"
    else f"/devices/{DEVICE_ID}"
)

last_config_ts = "1970-01-01T00:00:00Z"
led_status = False
dimmer_level = 512
running = True


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def publish_state(client: mqtt.Client) -> None:
    payload = {
        "version": "1.5.7",
        "timestamp": utc_now(),
        "system": {
            "last_config": last_config_ts,
            "operation": {"operational": True},
            "hardware": {"make": "Espressif", "model": "ESP8266-Sim"},
            "software": {"firmware": "1.0.0-sim"},
            "serial_no": "SIM001",
            "status": {"level": 200, "category": "system.base", "message": "Simulated device operational"},
        },
        "pointset": {
            "state_etag": "sim-etag-1",
            "points": {
                "led_status": {"value_state": "applied"},
                "button_state": {},
                "ambient_light_sensor": {},
                "dimmer_level": {"value_state": "applied"},
            },
        },
    }
    client.publish(f"{TOPIC_PREFIX}/state", json.dumps(payload), qos=1, retain=True)


def on_connect(client, userdata, flags, reason_code, properties):
    print(f"[{DEVICE_ID}] Connected to {MQTT_HOST}:{MQTT_PORT} (prefix={TOPIC_PREFIX}, rc={reason_code})")
    client.subscribe(f"{TOPIC_PREFIX}/config", qos=1)
    publish_state(client)


def on_message(client, userdata, msg):
    global last_config_ts, led_status, dimmer_level
    try:
        cfg = json.loads(msg.payload.decode("utf-8"))
        last_config_ts = cfg.get("timestamp", utc_now())
        points = cfg.get("pointset", {}).get("points", {})
        if "led_status" in points and "set_value" in points["led_status"]:
            led_status = bool(points["led_status"]["set_value"])
        if "dimmer_level" in points and "set_value" in points["dimmer_level"]:
            dimmer_level = int(points["dimmer_level"]["set_value"])
        print(f"[{DEVICE_ID}] Applied config timestamp={last_config_ts}")
        publish_state(client)
    except Exception as exc:
        print(f"[{DEVICE_ID}] Invalid config: {exc}")


def main() -> None:
    global running

    def _stop(signum, frame):
        global running
        running = False

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"{DEVICE_ID}-sim",
    )
    client.on_connect = on_connect
    client.on_message = on_message
    client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
    client.loop_start()

    step = 0
    while running:
        ambient = round(50.0 + 35.0 * math.sin(step / 6.0) + random.uniform(-2.0, 2.0), 2)
        button = 1 if (step % 10 == 0) else 0
        pointset = {
            "version": "1.5.7",
            "timestamp": utc_now(),
            "partial_update": False,
            "points": {
                "ambient_light_sensor": {"present_value": ambient},
                "button_state": {"present_value": button},
                "led_status": {"present_value": 1 if led_status else 0},
                "dimmer_level": {"present_value": dimmer_level},
            },
        }
        client.publish(f"{TOPIC_PREFIX}/events/pointset", json.dumps(pointset), qos=0)

        if step % 6 == 0:
            sys_event = {
                "version": "1.5.7",
                "timestamp": utc_now(),
                "logentries": [
                    {
                        "timestamp": utc_now(),
                        "level": 200,
                        "category": "system.heartbeat",
                        "message": f"Simulated heartbeat #{step // 6} (ambient={ambient}%)",
                    }
                ],
            }
            client.publish(f"{TOPIC_PREFIX}/events/system", json.dumps(sys_event), qos=0)

        print(f"[{DEVICE_ID}] Published pointset ambient={ambient}% button={button}")
        step += 1
        time.sleep(5)

    client.loop_stop()
    client.disconnect()


if __name__ == "__main__":
    main()
