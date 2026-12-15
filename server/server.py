"""TEAM01 өрөөний монитор - локал сервер.

ESP32-оос MQTT болон Bluetooth LE-ээр ирсэн хэмжилтийг авч
http://localhost:8000 дээр харуулна.

    python server.py            # бодит төхөөрөмж
    python server.py --demo     # төхөөрөмжгүйгээр дизайныг үзэх
"""
import argparse
import asyncio
import csv
import json
import math
import random
import struct
import time
from collections import deque
from datetime import datetime
from pathlib import Path

from aiohttp import web

HERE = Path(__file__).resolve().parent
LOG_FILE = HERE / "readings.csv"
FIELDS = ["seq", "indoor", "outdoor", "humidity", "pressure", "led"]

BLE_NAME = "TEAM01-ROOM"
BLE_CHAR = "12345678-1234-1234-1234-123456789002"


class Hub:
    """Ирсэн хэмжилтийг хадгалж, нээлттэй хөтчүүд рүү түгээнэ."""

    def __init__(self, demo):
        self.demo = demo
        self.history = {"mqtt": deque(maxlen=3600), "ble": deque(maxlen=3600)}
        self.status = {"mqtt": "Эхэлж байна", "ble": "Эхэлж байна"}
        self.clients = set()

    def broadcast(self, event, data):
        for q in list(self.clients):
            if q.qsize() < 200:
                q.put_nowait((event, data))

    def set_status(self, source, text):
        if self.status[source] != text:
            self.status[source] = text
            print(f"[{source}] {text}")
            self.broadcast("status", self.status)

    def add(self, source, reading):
        rec = {"t": time.time(), "source": source}
        rec.update({k: reading.get(k) for k in FIELDS})
        self.history[source].append(rec)
        self.broadcast("reading", rec)
        if not self.demo:
            self.log(rec)

    def log(self, rec):
        try:
            new = not LOG_FILE.exists()
            with LOG_FILE.open("a", newline="", encoding="utf-8") as f:
                w = csv.writer(f)
                if new:
                    w.writerow(["time", "source"] + FIELDS[:-1] + ["fan"])
                when = datetime.fromtimestamp(rec["t"]).isoformat(timespec="seconds")
                w.writerow([when, rec["source"]] + [rec[k] for k in FIELDS])
        except OSError as e:
            # Excel-д нээлттэй үед бичиж чадахгүй
            print(f"CSV бичиж чадсангүй: {e}")


def number(x):
    if isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x):
        return x
    return None


# ---------------------------------------------------------------- MQTT
def parse_mqtt(payload: bytes):
    d = json.loads(payload.decode("utf-8"))
    return {
        "seq": number(d.get("seq")),
        "indoor": number(d.get("value")),   # NTC
        "outdoor": number(d.get("bme")),    # BME280
        "humidity": number(d.get("humidity")),
        "pressure": number(d.get("pressure")),
        "led": number(d.get("fan", d.get("led"))),
    }


def start_mqtt(hub, host, port, topic, loop):
    import paho.mqtt.client as mqtt

    def on_loop(fn, *args):
        loop.call_soon_threadsafe(fn, *args)

    def on_connect(client, userdata, flags, reason, properties):
        if reason.is_failure:
            on_loop(hub.set_status, "mqtt", f"Broker татгалзлаа: {reason}")
            return
        client.subscribe(topic)
        on_loop(hub.set_status, "mqtt", "Broker холбогдсон")

    def on_disconnect(client, userdata, flags, reason, properties):
        on_loop(hub.set_status, "mqtt", "Broker тасарсан, дахин холбогдож байна")

    def on_message(client, userdata, msg):
        try:
            reading = parse_mqtt(msg.payload)
        except (ValueError, AttributeError):
            print(f"[mqtt] буруу мессеж: {msg.payload[:80]!r}")
            return
        on_loop(hub.add, "mqtt", reading)

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message
    hub.set_status("mqtt", f"{host} руу холбогдож байна")
    client.connect_async(host, port, keepalive=30)
    client.loop_start()
    return client


# ---------------------------------------------------------------- BLE
def parse_ble(data: bytes):
    if len(data) < 14 or data[0] != 2:
        return None
    _, seq, tin, tout, hum, pres, led = struct.unpack("<BIhhHHB", data[:14])
    temp = lambda v: None if v == -32768 else v / 100
    return {
        "seq": seq,
        "indoor": temp(tin),
        "outdoor": temp(tout),
        "humidity": None if hum == 0xFFFF else hum / 100,
        "pressure": None if pres == 0xFFFF else pres / 10,
        "led": led,
    }


async def run_ble(hub):
    try:
        from bleak import BleakClient, BleakScanner
    except ImportError:
        hub.set_status("ble", "bleak суулгаагүй байна")
        return

    warned = False

    def on_notify(_, data):
        nonlocal warned
        reading = parse_ble(bytes(data))
        if reading:
            hub.add("ble", reading)
        elif not warned:
            warned = True
            hub.set_status("ble", "Хуучин firmware байна. Шинэ main.c-г flash хийнэ үү")

    while True:
        try:
            hub.set_status("ble", f"{BLE_NAME} хайж байна")
            device = await BleakScanner.find_device_by_name(BLE_NAME, timeout=8)
            if device is None:
                await asyncio.sleep(3)
                continue
            lost = asyncio.Event()
            async with BleakClient(device, disconnected_callback=lambda _: lost.set()) as client:
                await client.start_notify(BLE_CHAR, on_notify)
                hub.set_status("ble", "Төхөөрөмж холбогдсон")
                await lost.wait()
            hub.set_status("ble", "Холболт тасарсан")
        except asyncio.CancelledError:
            raise
        except Exception as e:  # адаптер унтраалттай, холболт амжилтгүй гэх мэт
            hub.set_status("ble", f"Алдаа: {e or type(e).__name__}")
        await asyncio.sleep(3)


# ---------------------------------------------------------------- DEMO
async def run_demo(hub):
    hub.set_status("mqtt", "Демо өгөгдөл")
    hub.set_status("ble", "Демо өгөгдөл")

    def sample(seq, t):
        return {
            "seq": seq,
            "indoor": round(23.4 + 1.1 * math.sin(t / 140) + random.uniform(-.05, .05), 2),
            "outdoor": round(-18.6 + 1.8 * math.sin(t / 260 + 1) + random.uniform(-.08, .08), 2),
            "humidity": round(62 + 4 * math.sin(t / 190) + random.uniform(-.3, .3), 2),
            "pressure": round(868.4 + .8 * math.sin(t / 420) + random.uniform(-.05, .05), 1),
            "led": 0,
        }

    now = time.time()
    for i in range(900, 0, -1):
        for source in ("mqtt", "ble"):
            rec = {"t": now - i, "source": source, **sample(900 - i, now - i)}
            hub.history[source].append(rec)
    seq = 900
    while True:
        s = sample(seq, time.time())
        hub.add("mqtt", s)
        hub.add("ble", s)
        seq += 1
        await asyncio.sleep(1)


# ---------------------------------------------------------------- HTTP
async def index(request):
    return web.FileResponse(HERE / "index.html")


async def stream(request):
    hub = request.app["hub"]
    resp = web.StreamResponse(headers={
        "Content-Type": "text/event-stream",
        "Cache-Control": "no-cache",
    })
    await resp.prepare(request)
    queue = asyncio.Queue()

    async def send(event, data):
        payload = json.dumps(data, ensure_ascii=False)
        await resp.write(f"event: {event}\ndata: {payload}\n\n".encode())

    snapshot = {
        "now": time.time(),
        "demo": hub.demo,
        "status": hub.status,
        "history": {k: list(v) for k, v in hub.history.items()},
    }
    hub.clients.add(queue)
    try:
        await send("snapshot", snapshot)
        while True:
            try:
                event, data = await asyncio.wait_for(queue.get(), timeout=15)
            except asyncio.TimeoutError:
                await resp.write(b": ping\n\n")
                continue
            await send(event, data)
    except (ConnectionError, OSError):
        pass
    finally:
        hub.clients.discard(queue)
    return resp


async def download(request):
    if not LOG_FILE.exists():
        raise web.HTTPNotFound(text="Хадгалсан хэмжилт одоогоор алга.")
    return web.FileResponse(LOG_FILE, headers={
        "Content-Disposition": 'attachment; filename="readings.csv"'})


def main():
    ap = argparse.ArgumentParser(description="TEAM01 өрөөний монитор")
    ap.add_argument("--port", type=int, default=8000)
    ap.add_argument("--lan", action="store_true", help="утас зэрэг сүлжээний бусад төхөөрөмжөөс нээх")
    ap.add_argument("--mqtt-host", default="broker.emqx.io")
    ap.add_argument("--mqtt-port", type=int, default=1883)
    ap.add_argument("--topic", default="device/team01/telemetry/+",
                    help="Serial дээр хэвлэгдсэн бүтэн topic-оо өгч болно")
    ap.add_argument("--no-mqtt", action="store_true")
    ap.add_argument("--no-ble", action="store_true")
    ap.add_argument("--demo", action="store_true")
    args = ap.parse_args()

    app = web.Application()
    app["hub"] = hub = Hub(args.demo)
    app.add_routes([
        web.get("/", index),
        web.get("/api/stream", stream),
        web.get("/api/log.csv", download),
    ])

    async def background(app):
        tasks, client = [], None
        if args.demo:
            tasks.append(asyncio.create_task(run_demo(hub)))
        else:
            if args.no_mqtt:
                hub.set_status("mqtt", "Унтраасан")
            else:
                client = start_mqtt(hub, args.mqtt_host, args.mqtt_port,
                                    args.topic, asyncio.get_running_loop())
            if args.no_ble:
                hub.set_status("ble", "Унтраасан")
            else:
                tasks.append(asyncio.create_task(run_ble(hub)))
        yield
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if client:
            client.disconnect()
            client.loop_stop()

    app.cleanup_ctx.append(background)
    host = "0.0.0.0" if args.lan else "127.0.0.1"
    print(f"\n  Самбар: http://localhost:{args.port}\n")
    web.run_app(app, host=host, port=args.port, print=None, shutdown_timeout=1)


if __name__ == "__main__":
    main()
