#!/usr/bin/env python3
"""Standalone tests for health/collection alerts and alert_state migration.

Run: python3 tests/test_health_alerts.py   (stdlib only, no network required)
"""
import json
import os
import shutil
import sqlite3
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = tempfile.mkdtemp(prefix="relay-radar-test-")
os.environ["RELAY_RADAR_DATA_DIR"] = DATA_DIR
os.environ["RELAY_RADAR_PROXY"] = ""
os.environ["RELAY_RADAR_PASSWORD"] = "test-pass"
os.environ["RELAY_RADAR_ALERT_COOLDOWN_SECONDS"] = "3600"
os.environ["RELAY_RADAR_ALERT_RETRY_BASE_SECONDS"] = "0"
os.environ["RELAY_RADAR_HEALTH_FAIL_THRESHOLD"] = "2"

# Build a v0.2 database fragment (alert_state without `scope`) before importing.
conn = sqlite3.connect(os.path.join(DATA_DIR, "relay_radar.db"))
conn.executescript("""
CREATE TABLE alert_state (
  station_id INTEGER NOT NULL,
  channel_id INTEGER NOT NULL,
  state TEXT NOT NULL DEFAULT 'ok',
  last_notified_at INTEGER,
  updated_at INTEGER NOT NULL,
  PRIMARY KEY (station_id, channel_id)
);
INSERT INTO alert_state(station_id,channel_id,state,last_notified_at,updated_at)
VALUES (1, 2, 'low', 12345, 12345);
""")
conn.commit()
conn.close()

sys.path.insert(0, ROOT)
import server  # noqa: E402


class HookState:
    def __init__(self):
        self.events = []
        self.attempts = 0


HOOK = HookState()


class Hook(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        n = int(self.headers.get("Content-Length") or 0)
        body = json.loads(self.rfile.read(n).decode("utf-8"))
        HOOK.attempts += 1
        HOOK.events.append(body)
        self.send_response(200)
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.wfile.write(b"ok")


def get_state(conn, station_id, channel_id, scope):
    return conn.execute(
        "SELECT state,last_notified_at FROM alert_state WHERE station_id=? AND channel_id=? AND scope=?",
        (station_id, channel_id, scope),
    ).fetchone()


def main():
    server.init_db()
    conn = server.db()
    cols = [r[1] for r in conn.execute("PRAGMA table_info(alert_state)")]
    assert "scope" in cols, cols
    migrated = conn.execute(
        "SELECT scope,state,last_notified_at FROM alert_state WHERE station_id=1 AND channel_id=2"
    ).fetchone()
    assert tuple(migrated) == ("balance", "low", 12345), tuple(migrated)
    conn.execute("DELETE FROM alert_state")
    conn.commit()
    conn.close()
    print("PASS migration preserves balance alert state")

    hook = ThreadingHTTPServer(("127.0.0.1", 0), Hook)
    threading.Thread(target=hook.serve_forever, daemon=True).start()
    hook_url = "http://127.0.0.1:%d/hook" % hook.server_address[1]

    now = int(time.time())
    conn = server.db()
    cur = conn.execute(
        "INSERT INTO stations(adapter,module,name,base_url,unit,low_threshold,enabled,sort,builtin,created_at,updated_at)"
        " VALUES('newapi','external','HealthTest','http://127.0.0.1:1','$',20,1,99,0,?,?)",
        (now, now),
    )
    sid = int(cur.lastrowid)
    cur = conn.execute(
        "INSERT INTO alert_channels(name,kind,config,enabled,created_at,updated_at) VALUES(?,?,?,1,?,?)",
        ("Health Hook", "webhook", json.dumps({"url": hook_url, "headers": {}}), now, now),
    )
    cid = int(cur.lastrowid)
    # Existing balance low state must remain untouched by health events.
    conn.execute(
        "INSERT INTO alert_state(station_id,channel_id,scope,state,last_notified_at,updated_at)"
        " VALUES(?,?,'balance','low',?,?)",
        (sid, cid, now - 100, now - 100),
    )
    conn.commit()
    conn.close()

    def fail(kind, error, label, ts=None):
        server._store_sample(sid, False, error=error, error_kind=kind)
        server.process_health_event({"type": "health", "station_id": sid, "ok": False,
                                     "error": error, "error_kind": kind, "ts": ts or int(time.time())})

    def success(balance, ts=None):
        server._store_sample(sid, True, balance, {"source": "test"})
        server.process_health_event({"type": "health", "station_id": sid, "ok": True,
                                     "balance": balance, "ts": ts or int(time.time())})

    # 1st non-auth failure: below threshold -> no notification.
    fail("network", "网络请求失败：reset", "1")
    assert len(HOOK.events) == 0, HOOK.events
    conn = server.db()
    assert get_state(conn, sid, cid, "health") is None
    print("PASS first network failure does not notify")

    # 2nd consecutive failure -> collect_failed with attempts payload.
    fail("network", "网络请求失败：reset", "2")
    assert len(HOOK.events) == 1, HOOK.events
    ev = HOOK.events[-1]
    assert ev["event"] == "collect_failed" and ev["consecutive_failures"] == 2, ev
    assert ev["title"] == "读取失败 · HealthTest" and "连续 2 次失败" in ev["message"], ev
    assert ev["error_kind"] == "network"
    log = conn.execute("SELECT * FROM alert_logs ORDER BY id DESC LIMIT 1").fetchone()
    assert log["event"] == "collect_failed" and log["ok"] == 1 and log["attempts"] == 1, dict(log)
    hs = get_state(conn, sid, cid, "health")
    assert hs["state"] == "collect_failed" and hs["last_notified_at"] is not None
    bs = get_state(conn, sid, cid, "balance")
    assert bs["state"] == "low" and bs["last_notified_at"] == now - 100
    print("PASS consecutive failures notify; balance state preserved")

    # 3rd same failure inside cooldown -> suppressed.
    fail("network", "网络请求失败：reset", "3")
    assert len(HOOK.events) == 1
    print("PASS cooldown suppresses repeated failure")

    # Token invalid -> immediate auth_failed even while cooldown active / type changed.
    fail("auth", "登录已失效或 Token 无效（HTTP 401）", "4")
    assert len(HOOK.events) == 2, HOOK.events
    ev = HOOK.events[-1]
    assert ev["event"] == "auth_failed" and ev["title"] == "令牌失效 · HealthTest", ev
    assert "重新填写 Token" in ev["message"]
    conn.close()
    print("PASS token expiry notifies immediately with token hint")

    # Repeated auth failure inside cooldown -> no spam.
    fail("auth", "登录已失效或 Token 无效（HTTP 401）", "5")
    assert len(HOOK.events) == 2
    print("PASS repeated auth failure respects cooldown")

    # Recovery after auth failure.
    success(12.5)
    assert len(HOOK.events) == 3, HOOK.events
    ev = HOOK.events[-1]
    assert ev["event"] == "collect_recovered" and ev["station"]["balance_display"] == "$12.50", ev
    assert "上次错误" in ev["message"] and "401" in ev["message"], ev["message"]
    conn = server.db()
    assert get_state(conn, sid, cid, "health")["state"] == "ok"
    assert get_state(conn, sid, cid, "balance")["state"] == "low"
    conn.close()
    print("PASS recovery notification; states stay independent")

    # Another success must not send recovery again.
    success(13.0)
    assert len(HOOK.events) == 3
    print("PASS repeated success is quiet")

    # Fresh auth failure after healthy period -> immediate (first failure), then recovery next success.
    fail("auth", "登录已失效或 Token 无效（HTTP 401）", "fresh")
    assert len(HOOK.events) == 4 and HOOK.events[-1]["event"] == "auth_failed"
    success(11.0)
    assert len(HOOK.events) == 5 and HOOK.events[-1]["event"] == "collect_recovered"
    print("PASS first-ever auth failure is immediate")

    # refresh_station queues both balance and health events for a healthy and failing collection.
    conn = server.db()
    cur = conn.execute(
        "INSERT INTO stations(adapter,module,name,base_url,token,unit,enabled,sort,builtin,created_at,updated_at)"
        " VALUES('newapi','external','QueueTest','http://127.0.0.1:1','dummy-token','$',1,100,0,?,?)",
        (now, now),
    )
    qsid = int(cur.lastrowid)
    conn.commit()
    conn.close()

    orig_collector = server.COLLECTORS["newapi"]
    try:
        def ok_collector(st):
            return 7.77, {"source": "test"}, "$"
        server.COLLECTORS["newapi"] = ok_collector
        while not server.ALERT_QUEUE.empty():
            server.ALERT_QUEUE.get_nowait()
        assert server.refresh_station(qsid) is True
        kinds = []
        while not server.ALERT_QUEUE.empty():
            e = server.ALERT_QUEUE.get_nowait()
            kinds.append((e.get("type"), e.get("ok")))
        assert ("balance", None) in kinds and ("health", True) in kinds, kinds
        print("PASS refresh_station enqueues balance + health success events")

        def auth_collector(st):
            raise server.AdapterError("登录已失效或 Token 无效（HTTP 401）", "auth", 401)
        server.COLLECTORS["newapi"] = auth_collector
        assert server.refresh_station(qsid) is False
        events = []
        while not server.ALERT_QUEUE.empty():
            events.append(server.ALERT_QUEUE.get_nowait())
        assert any(e.get("type") == "health" and e.get("ok") is False and e.get("error_kind") == "auth" for e in events), events
        assert not any(e.get("type") == "balance" for e in events)
        print("PASS refresh_station enqueues auth failure event")
    finally:
        server.COLLECTORS["newapi"] = orig_collector

    hook.shutdown()
    print("ALL HEALTH ALERT TESTS PASSED")


if __name__ == "__main__":
    try:
        main()
    finally:
        shutil.rmtree(DATA_DIR, ignore_errors=True)
