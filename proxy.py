import json
import os
import re
import signal
import socket
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import paho.mqtt.client as mqtt

MQTT_HOST = os.environ.get("MQTT_HOST", "mosquitto")
MQTT_PORT = int(os.environ.get("MQTT_PORT", "1883"))
MQTT_USER = os.environ.get("MQTT_USER", "")
MQTT_PASS = os.environ.get("MQTT_PASS", "")

HTTP_LISTEN_PORT = int(os.environ.get("LISTEN_PORT", "9091"))
TCP_LISTEN_PORT = int(os.environ.get("TCP_LISTEN_PORT", "9092"))

DEFAULT_DEVICE_ID = os.environ.get("CAMERA_DEVICE_ID", "ef0000000bf4e0bc").lower()
DEFAULT_DEVICE_NAME = os.environ.get("CAMERA_NAME", f"IPCAM {DEFAULT_DEVICE_ID[-6:].upper()}")
DISCOVERY_PREFIX = os.environ.get("MQTT_DISCOVERY_PREFIX", "homeassistant").strip("/")
CLIENT_ID = os.environ.get("MQTT_CLIENT_ID", "hapi_mqtt_proxy")

# Seconds before a triggered HIPC sensor automatically resets to OFF (0 = never auto-clear)
HIPC_OFF_DELAY = int(os.environ.get("HIPC_OFF_DELAY", "15"))

AVAILABILITY_TOPIC = "hapi/proxy/status"

discovered_lock = threading.Lock()
discovered_sensors: dict[str, dict] = {}

timers_lock = threading.Lock()
off_timers: dict[str, threading.Timer] = {}


def sanitize_id(value: str) -> str:
    return re.sub(r"[^a-z0-9_]+", "_", value.lower()).strip("_")


def state_topic_for(entity_key: str) -> str:
    return f"hapi/{entity_key}/motion/state"


def discovery_topic_for(entity_key: str) -> str:
    return f"{DISCOVERY_PREFIX}/binary_sensor/{entity_key}/config"


def publish_discovery(client: mqtt.Client, entity_key: str, meta: dict) -> None:
    payload = {
        "name": meta["sensor_name"],
        "unique_id": f"{entity_key}_motion",
        "device_class": "motion",
        "state_topic": state_topic_for(entity_key),
        "payload_on": "ON",
        "payload_off": "OFF",
        "availability_topic": AVAILABILITY_TOPIC,
        "payload_available": "online",
        "payload_not_available": "offline",
        "device": {
            "identifiers": [meta["device_id"].upper()],
            "name": meta["device_name"],
            "model": meta["model"],
        },
    }
    topic = discovery_topic_for(entity_key)
    client.publish(topic, json.dumps(payload), qos=1, retain=True)
    print(f"[MQTT] Published discovery -> {topic}", flush=True)


def ensure_discovered(client: mqtt.Client, entity_key: str, meta: dict) -> None:
    with discovered_lock:
        if entity_key in discovered_sensors:
            return
        discovered_sensors[entity_key] = meta
    publish_discovery(client, entity_key, meta)


def publish_state(entity_key: str, state_val: str, auto_clear_seconds: int = 0) -> bool:
    topic = state_topic_for(entity_key)
    info = mqtt_client.publish(topic, state_val, qos=1, retain=True)
    if info.rc != mqtt.MQTT_ERR_SUCCESS:
        print(f"[MQTT ERR] publish rc={info.rc}", flush=True)
        return False

    print(f"[MQTT] {topic} -> {state_val}", flush=True)

    with timers_lock:
        existing = off_timers.pop(entity_key, None)
        if existing is not None:
            existing.cancel()

        if state_val == "ON" and auto_clear_seconds > 0:
            def _clear():
                with timers_lock:
                    off_timers.pop(entity_key, None)
                clear_info = mqtt_client.publish(topic, "OFF", qos=1, retain=True)
                if clear_info.rc == mqtt.MQTT_ERR_SUCCESS:
                    print(f"[MQTT] {topic} -> OFF (auto-clear after {auto_clear_seconds}s)", flush=True)

            timer = threading.Timer(auto_clear_seconds, _clear)
            timer.daemon = True
            off_timers[entity_key] = timer
            timer.start()

    return True


def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code == 0:
        print(f"[MQTT] Connected to {MQTT_HOST}:{MQTT_PORT}", flush=True)
        client.publish(AVAILABILITY_TOPIC, "online", qos=1, retain=True)
        with discovered_lock:
            items = list(discovered_sensors.items())
        for entity_key, meta in items:
            publish_discovery(client, entity_key, meta)
    else:
        print(f"[MQTT] Connection failed: {reason_code}", flush=True)


def on_disconnect(client, userdata, disconnect_flags, reason_code, properties):
    print(f"[MQTT] Disconnected ({reason_code}), will auto-reconnect...", flush=True)


mqtt_client = mqtt.Client(
    callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
    client_id=CLIENT_ID,
)
if MQTT_USER:
    mqtt_client.username_pw_set(MQTT_USER, MQTT_PASS)

mqtt_client.will_set(AVAILABILITY_TOPIC, "offline", qos=1, retain=True)
mqtt_client.on_connect = on_connect
mqtt_client.on_disconnect = on_disconnect
mqtt_client.reconnect_delay_set(min_delay=1, max_delay=30)


def parse_camera_event(data: dict, client_ip: str) -> tuple[str, str, dict, int] | None:
    """Return (entity_key, state_val, meta, auto_clear_seconds) or None."""
    # Class 1: HAPI camera (HumanShapeDetect + OccurFlag)
    if data.get("AlarmSubType") == "HumanShapeDetect":
        occur_flag = str(data.get("OccurFlag", "")).lower()
        if occur_flag not in ("true", "false"):
            return None
        raw_id = str(data.get("DeviceID") or f"hapi_{client_ip}")
        device_id = sanitize_id(raw_id)
        type_slug = sanitize_id(str(data.get("AlarmSubType")))
        entity_key = f"{device_id}_{type_slug}"
        meta = {
            "device_id": device_id,
            "device_name": DEFAULT_DEVICE_NAME if device_id == DEFAULT_DEVICE_ID else f"IPCAM {device_id}",
            "model": "A40E_DL_c0_V0",
            "sensor_name": "Human Shape Detection",
        }
        return entity_key, ("ON" if occur_flag == "true" else "OFF"), meta, 0

    # Class 2: HIPC camera (Type + Status + IP + DeviceName, raw TCP)
    if "Status" in data and "Type" in data:
        status = data.get("Status")
        if status in (1, "1", True):
            state_val = "ON"
        elif status in (0, "0", False):
            state_val = "OFF"
        else:
            return None

        cam_ip = str(data.get("IP") or client_ip)
        dev_name = str(data.get("DeviceName") or "HIPC")
        alert_type = str(data.get("Type") or "Alert").strip()
        type_slug = sanitize_id(alert_type) or "alert"

        device_id = sanitize_id(f"{dev_name}_{cam_ip}")
        entity_key = f"{device_id}_{type_slug}"
        meta = {
            "device_id": device_id,
            "device_name": f"{dev_name} ({cam_ip})",
            "model": "HIPC",
            "sensor_name": f"{alert_type} Detection",
        }
        return entity_key, state_val, meta, HIPC_OFF_DELAY

    return None


def process_payload_text(text_body: str, client_ip: str, source: str) -> tuple[int, bytes]:
    cleaned = text_body.lstrip()
    try:
        data, _ = json.JSONDecoder().raw_decode(cleaned)
        if not isinstance(data, dict):
            raise ValueError("JSON root is not an object")
    except Exception as e:
        print(f"[{source} JSON ERR] from={client_ip} {e} | raw={cleaned[:200]!r}", flush=True)
        return 400, b"Invalid JSON"

    event = parse_camera_event(data, client_ip)
    if not event:
        print(f"[{source} SKIP] from={client_ip} payload={data}", flush=True)
        return 200, b"Ignored"

    entity_key, state_val, meta, auto_clear_seconds = event
    ensure_discovered(mqtt_client, entity_key, meta)
    if not publish_state(entity_key, state_val, auto_clear_seconds=auto_clear_seconds):
        return 502, b"MQTT publish failed"

    return 200, b"OK"


class HttpHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        length = int(self.headers.get("Content-Length", 0))
        raw_body = self.rfile.read(length)
        text_body = raw_body.decode("utf-8", errors="replace")
        client_ip = self.client_address[0]
        print(f"[HTTP POST] from={client_ip} path={self.path} bytes={length}", flush=True)
        code, msg = process_payload_text(text_body, client_ip, "HTTP")
        self.send_response(code)
        self.end_headers()
        self.wfile.write(msg)

    def log_message(self, *args):
        pass


def handle_raw_tcp_client(conn: socket.socket, addr: tuple[str, int]) -> None:
    client_ip = addr[0]
    chunks: list[bytes] = []
    with conn:
        conn.settimeout(5)
        while True:
            try:
                data = conn.recv(4096)
            except TimeoutError:
                break
            except OSError:
                break
            if not data:
                break
            chunks.append(data)
            combined = b"".join(chunks).decode("utf-8", errors="replace").lstrip()
            try:
                json.JSONDecoder().raw_decode(combined)
                break
            except json.JSONDecodeError:
                continue

    raw_text = b"".join(chunks).decode("utf-8", errors="replace")
    if not raw_text.strip():
        return
    print(f"[TCP RAW] from={client_ip} bytes={len(raw_text)}", flush=True)
    _, msg = process_payload_text(raw_text, client_ip, "TCP")
    try:
        conn.sendall(msg)
    except OSError:
        pass


def raw_tcp_server_loop(port: int) -> None:
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("0.0.0.0", port))
    srv.listen(32)
    print(f"[TCP] Listening on 0.0.0.0:{port} (raw JSON)", flush=True)
    while True:
        try:
            conn, addr = srv.accept()
            threading.Thread(target=handle_raw_tcp_client, args=(conn, addr), daemon=True).start()
        except OSError:
            break


def shutdown(signum, frame):
    print("[SYS] Shutting down...", flush=True)
    with timers_lock:
        for t in off_timers.values():
            t.cancel()
        off_timers.clear()
    mqtt_client.publish(AVAILABILITY_TOPIC, "offline", qos=1, retain=True)
    mqtt_client.loop_stop()
    mqtt_client.disconnect()
    sys.exit(0)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)

    mqtt_client.connect_async(MQTT_HOST, MQTT_PORT, keepalive=60)
    mqtt_client.loop_start()

    threading.Thread(target=raw_tcp_server_loop, args=(TCP_LISTEN_PORT,), daemon=True).start()

    print(f"[HTTP] Listening on 0.0.0.0:{HTTP_LISTEN_PORT}", flush=True)
    ThreadingHTTPServer(("0.0.0.0", HTTP_LISTEN_PORT), HttpHandler).serve_forever()