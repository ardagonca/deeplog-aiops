"""UI-01: Panel API: doğrulama, log süzgeci, tekrar ayıklama, snapshot ve yeniden bağlanma."""

import asyncio
import json
import re

from fastapi.testclient import TestClient

from panel.api import Hub, create_app, route

DEMO = re.compile("^demo-")
T = "2026-12-09T10:00:00.000Z"
ALERT = {"alert_id": "a1", "source": "demo-app", "session_key": "r-1", "kind": "deeplog",
         "risk_score": 0.4, "threshold": 0.2, "event_time": T, "alert_time": T,
         "model_version": "deeplog-demo-v1", "event_id": "E3", "schema_version": 1}  # fmt: skip
ACTION = {"action_id": "x1", "alert_id": "a1", "source": "demo-app", "target": "demo-app",
          "fault_type": "disk_full", "action": "ansible:disk_cleanup", "dry_run": False,
          "status": "success", "alert_time": T, "started_at": T, "finished_at": T,
          "detail": None, "schema_version": 1}  # fmt: skip
LOG = {"id": "l1", "source": "demo-app", "session_key": "r-1", "event_time": T, "level": "INFO",
       "message": "GET /api/orders/1 200", "label": 1, "schema_version": 1}  # fmt: skip


def _raw(d: dict) -> bytes:
    return json.dumps(d).encode()


def test_route_validates_filters_and_dedupes():
    hub = Hub()
    route(hub, "alerts", _raw(ALERT), DEMO)
    route(hub, "alerts", _raw(ALERT), DEMO)  # en az bir kez teslim: tekrar
    route(hub, "alerts", _raw({**ALERT, "alert_id": "a2", "kind": "?"}), DEMO)  # sözleşme dışı
    route(hub, "actions", _raw(ACTION), DEMO)
    route(hub, "logs.raw", _raw(LOG), DEMO)
    route(hub, "logs.raw", _raw({**LOG, "id": "l2", "source": "hdfs-replay"}), DEMO)  # süzülür
    route(hub, "logs.raw", b"not json", DEMO)
    s = hub.snapshot()
    assert [a["alert_id"] for a in s["alerts"]] == ["a1"]
    assert [a["action_id"] for a in s["actions"]] == ["x1"]
    assert [x["id"] for x in s["logs"]] == ["l1"]
    assert "label" not in s["logs"][0]  # deney etiketi panele gitmez


def test_buffer_keeps_only_latest():
    hub = Hub(size=2)
    for i in range(3):
        route(hub, "alerts", _raw({**ALERT, "alert_id": f"a{i}"}), DEMO)
    assert [a["alert_id"] for a in hub.snapshot()["alerts"]] == ["a1", "a2"]


def test_websocket_streams_and_reconnect_gets_snapshot(monkeypatch):
    monkeypatch.delenv("KAFKA_BOOTSTRAP", raising=False)
    hub = Hub()
    with TestClient(create_app(hub)) as client:
        assert client.get("/health").json()["kafka"] is False
        with client.websocket_connect("/ws") as ws:
            empty = {"alerts": [], "actions": [], "logs": []}
            assert ws.receive_json() == {"type": "snapshot", "data": empty}
            route(hub, "alerts", _raw(ALERT), DEMO)
            msg = ws.receive_json()
            assert msg["type"] == "alert" and msg["data"]["alert_id"] == "a1" and msg["panel_time"]
        route(hub, "actions", _raw(ACTION), DEMO)  # bağlantı yokken gelen kayıt
        with client.websocket_connect("/ws") as ws:  # yeniden bağlanan istemci boşluğu kapatır
            data = ws.receive_json()["data"]
            assert data["actions"][0]["action_id"] == "x1" and data["alerts"][0]["alert_id"] == "a1"
        assert not hub.clients  # kopan istemciler bırakıldı


def test_slow_client_is_marked_for_disconnect():
    hub = Hub()
    q: asyncio.Queue = asyncio.Queue(1)
    hub._offer(q, {"n": 1})
    hub._offer(q, {"n": 2})
    assert q in hub.overflowed


def test_serves_built_panel_without_shadowing_api(tmp_path):
    (tmp_path / "index.html").write_text("<p>panel</p>", encoding="utf-8")
    client = TestClient(create_app(Hub(), web_dist=tmp_path))
    assert "panel" in client.get("/").text
    assert client.get("/api/snapshot").json() == {"alerts": [], "actions": [], "logs": []}
    with client.websocket_connect("/ws") as ws:
        assert ws.receive_json()["type"] == "snapshot"
    assert TestClient(create_app(Hub(), web_dist=tmp_path / "yok")).get("/").status_code == 404
