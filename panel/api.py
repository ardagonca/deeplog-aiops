"""UI-01: Panel API. alerts, actions ve logs.raw topic'lerini tüketir, son kayıtları bellekte
tutar ve WebSocket ile panele yayar (docs/01-mimari.md §2, §3.1).

  GET /health         Kafka tüketicisinin son mesaj zamanı
  GET /api/snapshot   son kayıtlar: {"alerts": [...], "actions": [...], "logs": [...]}
  GET /               panel (panel/web/dist; yoksa sunulmaz, bkz. panel/web/README.md)
  WS  /ws             önce {"type": "snapshot", ...}, sonra her kayıt için
                      {"type": "alert"|"action"|"log", "data": {...}, "panel_time": "..."}

İstemci bağlantı koparsa yeniden bağlanır ve snapshot ile boşluğu kapatır; yavaş istemcinin
kuyruğu dolarsa sunucu bağlantıyı 1013 ile kapatır, aynı yol işler. panel_time, K10 (alarm →
ekran) ölçümünde sunucu payını ayırmak içindir.

Ortam değişkenleri:
  KAFKA_BOOTSTRAP     boşsa tüketici başlamaz (testler)
  PANEL_LOG_SOURCES   panele akan logların kaynak deseni (varsayılan ^demo-); HDFS_v1 oynatması
                      5.000 log/sn akar, tarayıcıya hepsi gönderilmez
  PANEL_BUFFER        kanal başına tutulan kayıt sayısı (varsayılan 200)
"""

import asyncio
import json
import os
import re
import threading
import time
import uuid
from collections import deque
from contextlib import asynccontextmanager
from dataclasses import asdict
from pathlib import Path

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.staticfiles import StaticFiles

from ingestion.schemas import ActionEvent, AlertEvent, LogEvent
from remediation.service import log, now_iso

TOPICS = {"alerts": ("alert", AlertEvent), "actions": ("action", ActionEvent),
          "logs.raw": ("log", LogEvent)}  # fmt: skip
CHANNELS = {"alert": "alerts", "action": "actions", "log": "logs"}
KEYS = {"alert": "alert_id", "action": "action_id"}  # Kafka en az bir kez: tekrarlar ayıklanır
CLIENT_QUEUE = 1000
WEB_DIST = Path(__file__).parent / "web" / "dist"


class Hub:
    """Son kayıtlar ve bağlı istemciler. publish() Kafka iş parçacığından çağrılır."""

    def __init__(self, size: int = 200):
        self.buffers = {c: deque(maxlen=size) for c in CHANNELS.values()}
        self.clients: dict[asyncio.Queue, asyncio.AbstractEventLoop] = {}
        self.overflowed: set[asyncio.Queue] = set()
        self.lock = threading.Lock()
        self.last_message: float | None = None

    def snapshot(self) -> dict[str, list]:
        with self.lock:
            return {c: list(b) for c, b in self.buffers.items()}

    def publish(self, kind: str, data: dict) -> None:
        msg = {"type": kind, "data": data, "panel_time": now_iso()}
        key = KEYS.get(kind)
        with self.lock:
            buffer = self.buffers[CHANNELS[kind]]
            if key and any(d[key] == data[key] for d in buffer):
                return
            buffer.append(data)
            self.last_message = time.time()
            clients = list(self.clients.items())
        for q, loop in clients:
            loop.call_soon_threadsafe(self._offer, q, msg)

    def connect(self) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue(CLIENT_QUEUE)
        with self.lock:
            self.clients[q] = asyncio.get_running_loop()
        return q

    def disconnect(self, q: asyncio.Queue) -> None:
        with self.lock:
            self.clients.pop(q, None)
        self.overflowed.discard(q)

    def _offer(self, q: asyncio.Queue, msg: dict) -> None:
        try:
            q.put_nowait(msg)
        except asyncio.QueueFull:  # yavaş istemci: bağlantı kapanır, yeniden bağlanıp snapshot alır
            self.overflowed.add(q)


def route(hub: Hub, topic: str, raw: bytes, log_sources: re.Pattern) -> None:
    """Bir Kafka mesajını doğrulayıp yayar; sözleşmeye uymayan mesaj atlanır."""
    kind, contract = TOPICS[topic]
    if kind == "log":  # yüksek hacim: tam doğrulamadan önce kaynağa bak
        try:
            source = json.loads(raw).get("source", "")
        except (ValueError, AttributeError):
            return
        if not isinstance(source, str) or not log_sources.search(source):
            return
    try:
        event = contract.from_json(raw)
    except ValueError as e:
        if kind != "log":
            log("WARN", "geçersiz mesaj", topic=topic, error=str(e))
        return
    data = asdict(event)
    if kind == "log":
        data.pop("label", None)  # deney etiketi panele sızmasın (RT-05 ile aynı ilke)
    hub.publish(kind, data)


def consume(hub: Hub, bootstrap: str, log_sources: re.Pattern) -> None:
    from confluent_kafka import Consumer

    # Her açılışta yeni grup ve latest: panel canlı akışı gösterir, geçmişi değil.
    # shortcut: yeniden başlayınca son kayıtlar kaybolur; geçmiş gerekirse UI-03 batch görünümü
    c = Consumer({"bootstrap.servers": bootstrap, "group.id": f"panel-api-{uuid.uuid4()}",
                  "auto.offset.reset": "latest", "enable.auto.commit": False})  # fmt: skip
    c.subscribe(list(TOPICS))
    while True:
        msg = c.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            log("WARN", "kafka", error=str(msg.error()))
            continue
        route(hub, msg.topic(), msg.value(), log_sources)


def create_app(hub: Hub | None = None, web_dist: Path = WEB_DIST) -> FastAPI:
    hub = hub or Hub(int(os.environ.get("PANEL_BUFFER", "200")))
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "")
    log_sources = re.compile(os.environ.get("PANEL_LOG_SOURCES", "^demo-"))

    @asynccontextmanager
    async def lifespan(_):
        if bootstrap:
            threading.Thread(target=consume, args=(hub, bootstrap, log_sources),
                             daemon=True).start()  # fmt: skip
        yield

    app = FastAPI(title="DeepLog Panel API", lifespan=lifespan)
    app.state.hub = hub

    @app.get("/health")
    def health() -> dict:
        age = None if hub.last_message is None else round(time.time() - hub.last_message, 1)
        return {"status": "ok", "kafka": bool(bootstrap), "last_message_age_s": age}

    @app.get("/api/snapshot")
    def snapshot() -> dict:
        return hub.snapshot()

    @app.websocket("/ws")
    async def ws(websocket: WebSocket) -> None:
        await websocket.accept()
        q = hub.connect()  # snapshot'tan önce: aradaki kayıt kaçmasın (tekrar gelebilir)
        try:
            await websocket.send_json({"type": "snapshot", "data": hub.snapshot()})
            while True:
                msg = await q.get()
                if q in hub.overflowed:
                    await websocket.close(code=1013)
                    return
                await websocket.send_json(msg)
        except WebSocketDisconnect:
            pass
        finally:
            hub.disconnect(q)

    if web_dist.is_dir():  # en sonda: / altındaki statik dosyalar API yollarını gölgelemesin
        app.mount("/", StaticFiles(directory=web_dist, html=True), name="web")
    return app


app = create_app()
