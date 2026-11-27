#!/usr/bin/env python3
"""UDMI Live Web Server.

Subscribes to UDMI MQTT topics (/devices/+/{state,config,events/pointset,events/system})
and streams live messages to connected browsers over WebSockets.
"""

import asyncio
import json
import logging
import os
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

import paho.mqtt.client as mqtt
from aiohttp import WSMsgType, web

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("udmi-web")

MQTT_HOST = os.getenv("MQTT_HOST", "mosquitto")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_USERNAME = os.getenv("MQTT_USERNAME", "")
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD", "")
WEB_PORT = int(os.getenv("WEB_PORT", "8080"))
DEFAULT_REGISTRY = os.getenv("DEFAULT_REGISTRY", "default")

STATIC_DIR = Path(__file__).parent / "static"

TOPICS = [
    ("/r/+/d/+/events/pointset", 0),
    ("r/+/d/+/events/pointset", 0),
    ("/r/+/d/+/events/system", 0),
    ("r/+/d/+/events/system", 0),
    ("/r/+/d/+/state", 1),
    ("r/+/d/+/state", 1),
    ("/r/+/d/+/config", 1),
    ("r/+/d/+/config", 1),
    ("/devices/+/events/pointset", 0),
    ("devices/+/events/pointset", 0),
    ("/devices/+/events/system", 0),
    ("devices/+/events/system", 0),
    ("/devices/+/state", 1),
    ("devices/+/state", 1),
    ("/devices/+/config", 1),
    ("devices/+/config", 1),
]


def extract_device_topic(topic: str) -> Optional[tuple[str, str, str]]:
    """Return (registry_id, device_id, subtopic) for multi-registry or legacy topics."""
    parts = topic.lstrip("/").split("/")
    if len(parts) >= 5 and parts[0] == "r" and parts[2] == "d":
        return parts[1], parts[3], "/".join(parts[4:])
    if len(parts) >= 3 and parts[0] == "devices":
        return DEFAULT_REGISTRY, parts[1], "/".join(parts[2:])
    return None


def classify_subtopic(subtopic: str) -> str:
    if subtopic == "events/pointset":
        return "telemetry"
    if subtopic == "events/system":
        return "system"
    if subtopic == "state":
        return "state"
    if subtopic == "config":
        return "config"
    return subtopic


class UdmiWebState:
    def __init__(self) -> None:
        self.devices: dict[str, dict[str, Any]] = {}
        self.history: deque[dict[str, Any]] = deque(maxlen=250)
        self.ws_clients: set[web.WebSocketResponse] = set()
        self.loop: Optional[asyncio.AbstractEventLoop] = None
        self.mqtt_connected = False

        self.mqtt_client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id="udmi-web",
        )
        if MQTT_USERNAME:
            self.mqtt_client.username_pw_set(MQTT_USERNAME, MQTT_PASSWORD)
        self.mqtt_client.on_connect = self.on_connect
        self.mqtt_client.on_disconnect = self.on_disconnect
        self.mqtt_client.on_message = self.on_message

    def on_connect(self, client, userdata, flags, reason_code, properties) -> None:
        self.mqtt_connected = reason_code == 0
        if self.mqtt_connected:
            logger.info("Connected to MQTT broker %s:%d", MQTT_HOST, MQTT_PORT)
            for topic, qos in TOPICS:
                client.subscribe(topic, qos=qos)
        else:
            logger.warning("MQTT connection failed: %s", reason_code)

    def on_disconnect(self, client, userdata, disconnect_flags, reason_code, properties) -> None:
        self.mqtt_connected = False
        logger.warning("Disconnected from MQTT broker (%s)", reason_code)

    def on_message(self, client, userdata, msg: mqtt.MQTTMessage) -> None:
        parsed = extract_device_topic(msg.topic)
        if not parsed:
            return
        registry_id, device_id, subtopic = parsed
        msg_type = classify_subtopic(subtopic)
        raw = msg.payload.decode("utf-8", errors="replace").strip()
        if not raw:
            return

        try:
            payload: Any = json.loads(raw)
        except json.JSONDecodeError:
            payload = {"raw": raw}

        event = {
            "received_at": datetime.now(timezone.utc).isoformat(),
            "registry_id": registry_id,
            "device_id": device_id,
            "device_key": f"{registry_id}/{device_id}",
            "type": msg_type,
            "topic": msg.topic,
            "retained": bool(msg.retain),
            "payload": payload,
        }

        if self.loop and self.loop.is_running():
            asyncio.run_coroutine_threadsafe(self._record_and_broadcast(event), self.loop)

    async def _record_and_broadcast(self, event: dict[str, Any]) -> None:
        registry_id = event["registry_id"]
        device_id = event["device_id"]
        device_key = event["device_key"]
        msg_type = event["type"]
        dev_entry = self.devices.setdefault(
            device_key,
            {
                "key": device_key,
                "registry_id": registry_id,
                "device_id": device_id,
                "telemetry": None,
                "state": None,
                "config": None,
                "system": None,
            },
        )
        if msg_type in ("telemetry", "state", "config", "system"):
            dev_entry[msg_type] = event

        self.history.appendleft(event)

        if not self.ws_clients:
            return

        msg_text = json.dumps({"kind": "message", "event": event})
        stale: list[web.WebSocketResponse] = []
        for ws in list(self.ws_clients):
            try:
                await ws.send_str(msg_text)
            except Exception:
                stale.append(ws)
        for ws in stale:
            self.ws_clients.discard(ws)

    def snapshot(self) -> dict[str, Any]:
        return {
            "kind": "snapshot",
            "mqtt_connected": self.mqtt_connected,
            "devices": self.devices,
            "history": list(self.history),
        }


state = UdmiWebState()


async def index_handler(request: web.Request) -> web.FileResponse:
    return web.FileResponse(STATIC_DIR / "index.html")


async def snapshot_handler(request: web.Request) -> web.Response:
    return web.json_response(state.snapshot())


async def publish_config_handler(request: web.Request) -> web.Response:
    registry_id = request.match_info.get("registry_id", "").strip()
    device_id = request.match_info.get("device_id", "").strip()
    if not device_id or any(ch in device_id for ch in ("/", "+", "#")):
        return web.json_response({"ok": False, "error": "Invalid device_id"}, status=400)
    if registry_id and any(ch in registry_id for ch in ("/", "+", "#")):
        return web.json_response({"ok": False, "error": "Invalid registry_id"}, status=400)

    if not state.mqtt_connected:
        return web.json_response({"ok": False, "error": "MQTT broker not connected"}, status=503)

    try:
        body = await request.json()
    except json.JSONDecodeError as exc:
        return web.json_response({"ok": False, "error": f"Invalid JSON: {exc}"}, status=400)

    if isinstance(body, dict) and "config" in body and isinstance(body["config"], dict):
        config_obj = body["config"]
        retain = bool(body.get("retain", True))
        if not registry_id and isinstance(body.get("registry_id"), str):
            registry_id = body["registry_id"].strip()
    elif isinstance(body, dict):
        config_obj = body
        retain = request.query.get("retain", "true").lower() != "false"
    else:
        return web.json_response({"ok": False, "error": "Config payload must be a JSON object"}, status=400)

    if registry_id and registry_id != DEFAULT_REGISTRY:
        topic = f"/r/{registry_id}/d/{device_id}/config"
    else:
        topic = f"/devices/{device_id}/config"
    payload_str = json.dumps(config_obj)
    info = state.mqtt_client.publish(topic, payload_str, qos=1, retain=retain)
    if info.rc != mqtt.MQTT_ERR_SUCCESS:
        return web.json_response({"ok": False, "error": f"MQTT publish failed (rc={info.rc})"}, status=500)

    logger.info("Published config to %s (retain=%s)", topic, retain)
    return web.json_response({"ok": True, "topic": topic, "retained": retain})


async def ws_handler(request: web.Request) -> web.WebSocketResponse:
    ws = web.WebSocketResponse(heartbeat=30)
    await ws.prepare(request)
    state.ws_clients.add(ws)
    try:
        await ws.send_str(json.dumps(state.snapshot()))
        async for msg in ws:
            if msg.type == WSMsgType.ERROR:
                logger.debug("WebSocket error: %s", ws.exception())
    finally:
        state.ws_clients.discard(ws)
    return ws


async def on_startup(app: web.Application) -> None:
    state.loop = asyncio.get_running_loop()
    state.mqtt_client.connect_async(MQTT_HOST, MQTT_PORT, keepalive=60)
    state.mqtt_client.loop_start()


async def on_cleanup(app: web.Application) -> None:
    state.mqtt_client.loop_stop()
    state.mqtt_client.disconnect()


def create_app() -> web.Application:
    app = web.Application()
    app.on_startup.append(on_startup)
    app.on_cleanup.append(on_cleanup)
    app.router.add_get("/", index_handler)
    app.router.add_get("/api/snapshot", snapshot_handler)
    app.router.add_post("/api/config/{device_id}", publish_config_handler)
    app.router.add_post("/api/registries/{registry_id}/devices/{device_id}/config", publish_config_handler)
    app.router.add_get("/ws", ws_handler)
    app.router.add_static("/static", STATIC_DIR)
    return app


if __name__ == "__main__":
    logger.info("Starting UDMI Web UI on port %d (MQTT=%s:%d)", WEB_PORT, MQTT_HOST, MQTT_PORT)
    web.run_app(create_app(), host="0.0.0.0", port=WEB_PORT, print=None)
