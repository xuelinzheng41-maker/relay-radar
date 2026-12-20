#!/usr/bin/env python3
"""Tests for NewAPI/Sub2API group-rate collection, diffs, notifications and state."""
import json
import os
import shutil
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = tempfile.mkdtemp(prefix="relay-radar-rates-test-")
os.environ["RELAY_RADAR_DATA_DIR"] = DATA_DIR
os.environ["RELAY_RADAR_PROXY"] = ""
os.environ["RELAY_RADAR_PASSWORD"] = "test-pass"
os.environ["RELAY_RADAR_ALERT_RETRY_BASE_SECONDS"] = "0"

sys.path.insert(0, ROOT)
import server  # noqa: E402

STATE = {
    "revoke": False,
    "newapi": {
        "A": {"ratio": 1.0, "desc": "alpha"},
        "B": {"ratio": 0.6, "desc": "beta"},
        "Auto": {"ratio": "auto", "desc": "automatic"},
    },
    "sub": [
        {"id": 1, "name": "X", "rate_multiplier": 1.2, "platform": "openai"},
        {"id": 2, "name": "Y", "rate_multiplier": 0.8, "platform": "claude"},
    ],
}
HOOK_EVENTS = []


class FakeUpstream(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def _send(self, code, obj):
        raw = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        auth = self.headers.get("Authorization", "")
        if self.path == "/api/user/self/groups":
            if STATE["revoke"] or auth != "Bearer good-token":
                return self._send(401, {"success": False, "message": "unauthorized"})
            return self._send(200, {"success": True, "data": STATE["newapi"]})
        if self.path == "/api/v1/groups/available":
            if STATE["revoke"] or auth != "Bearer good-token":
                return self._send(401, {"code": 401, "message": "unauthorized"})
            return self._send(200, {"code": 0, "data": STATE["sub"]})
        return self._send(404, {"error": "not found"})


class Hook(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        n = int(self.headers.get("Content-Length") or 0)
        HOOK_EVENTS.append(json.loads(self.rfile.read(n).decode("utf-8")))
        self.send_response(200)
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.wfile.write(b"ok")


def drain_rates_events():
    out = []
    while True:
        try:
            ev = server.ALERT_QUEUE.get_nowait()
        except Exception:
            break
        if ev.get("type") == "rates":
            out.append(ev)
    return out


def main():
    server.init_db()
    up = ThreadingHTTPServer(("127.0.0.1", 0), FakeUpstream)
    threading.Thread(target=up.serve_forever, daemon=True).start()
    base = "http://127.0.0.1:%d" % up.server_address[1]
    hook = ThreadingHTTPServer(("127.0.0.1", 0), Hook)
    threading.Thread(target=hook.serve_forever, daemon=True).start()
    hook_url = "http://127.0.0.1:%d/hook" % hook.server_address[1]

    now = int(time.time())
    c = server.db()
    c.execute("UPDATE stations SET enabled=0 WHERE builtin=1")
    c.execute(
        "INSERT INTO alert_channels(name,kind,config,enabled,created_at,updated_at) VALUES(?,?,?,1,?,?)",
        ("Rate Hook", "webhook", json.dumps({"url": hook_url, "headers": {}}), now, now),
    )
    c.commit()
    c.close()
    new_sid = server.create_station({"name": "RateNew", "adapter": "newapi", "base_url": base,
                                    "token": "good-token", "days_threshold": 3})
    sub_sid = server.create_station({"name": "RateSub", "adapter": "sub2api", "base_url": base,
                                    "token": "good-token", "days_threshold": 3})
    assert server.RATE_POLL_SECONDS == 1800
    print("PASS default 30-minute rate poll; generic stations rate_enabled=1")

    # Parsers directly (including non-numeric NewAPI auto ratio).
    c = server.db()
    st = server.station_by_id(c, new_sid)
    c.close()
    groups, meta = server.rates_newapi(st)
    by = {g["name"]: g for g in groups}
    assert len(groups) == 3 and by["A"]["ratio"] == 1.0 and by["Auto"]["ratio"] is None, groups
    assert by["Auto"]["ratio_text"] == "auto"
    st2 = server.station_by_id(server.db(), sub_sid)
    groups2, meta2 = server.rates_sub2api(st2)
    assert [g["name"] for g in groups2] == ["X", "Y"], groups2
    assert groups2[0]["ratio"] == 1.2 and groups2[0]["platform"] == "openai"
    print("PASS NewAPI dict + auto ratio and Sub2API list parsers")

    # First fetch: baseline only, no diff/no notification.
    assert server.sync_station_rates(new_sid, now=now) is True
    assert server.sync_station_rates(sub_sid, now=now) is True
    assert len(drain_rates_events()) == 0
    c = server.db()
    assert c.execute("SELECT COUNT(*) n FROM rate_changes").fetchone()["n"] == 0
    snaps = c.execute("SELECT station_id,ok,groups_count FROM rate_snapshots ORDER BY id").fetchall()
    c.close()
    assert [(r["station_id"], r["ok"], r["groups_count"]) for r in snaps] == [(new_sid, 1, 3), (sub_sid, 1, 2)]
    # Unchanged second fetch stays silent.
    assert server.sync_station_rates(new_sid, now=now + 1800) is True
    assert len(drain_rates_events()) == 0
    print("PASS initial baseline and unchanged sync stay silent")

    # Changes: NewAPI A up, B removed, C added; Sub2API X down, Y removed, Z added.
    STATE["newapi"] = {
        "A": {"ratio": 1.5, "desc": "alpha"},
        "C": {"ratio": 0.35, "desc": "new"},
        "Auto": {"ratio": "auto", "desc": "automatic"},
    }
    STATE["sub"] = [
        {"id": 1, "name": "X", "rate_multiplier": 0.6, "platform": "openai"},
        {"id": 3, "name": "Z", "rate_multiplier": 2.0, "platform": "gemini"},
    ]
    assert server.sync_station_rates(new_sid, now=now + 3600) is True
    assert server.sync_station_rates(sub_sid, now=now + 3600) is True
    events = drain_rates_events()
    assert len(events) == 2, events
    assert [e["station_id"] for e in events] == [new_sid, sub_sid]
    c = server.db()
    ch_new = c.execute(
        "SELECT group_name,change,old_ratio,new_ratio,old_text,new_text FROM rate_changes"
        " WHERE station_id=? ORDER BY id", (new_sid,)
    ).fetchall()
    ch_sub = c.execute(
        "SELECT group_name,change,old_ratio,new_ratio,old_text,new_text FROM rate_changes"
        " WHERE station_id=? ORDER BY id", (sub_sid,)
    ).fetchall()
    c.close()
    assert [(r["group_name"], r["change"], r["old_ratio"], r["new_ratio"], r["old_text"], r["new_text"]) for r in ch_new] == [
        ("A", "changed", 1.0, 1.5, "1", "1.5"),
        ("B", "removed", 0.6, None, "0.6", "—"),
        ("C", "added", None, 0.35, "—", "0.35"),
    ], [dict(r) for r in ch_new]
    assert [(r["group_name"], r["change"], r["old_ratio"], r["new_ratio"]) for r in ch_sub] == [
        ("X", "changed", 1.2, 0.6), ("Y", "removed", 0.8, None), ("Z", "added", None, 2.0),
    ], [dict(r) for r in ch_sub]
    print("PASS rate/number diff: changed + added + removed; auto group ignored")

    # Notifications summarize changes, one message per station.
    for ev in events:
        server.process_rate_event(ev)
    assert len(HOOK_EVENTS) == 2, HOOK_EVENTS
    n1, n2 = HOOK_EVENTS
    assert n1["event"] == "rate_changed" and n1["title"] == "倍率变更 · RateNew", n1
    msg = n1["message"]
    assert "3 项变化" in msg and "↑ A：1 → 1.5" in msg and "－ B：已移除，原倍率 0.6" in msg and "＋ C：新增，倍率 0.35" in msg, msg
    assert n2["title"] == "倍率变更 · RateSub"
    msg2 = n2["message"]
    assert "↓ X：1.2 → 0.6" in msg2 and "－ Y：已移除，原倍率 0.8" in msg2 and "＋ Z：新增，倍率 2" in msg2, msg2
    c = server.db()
    logs = c.execute("SELECT event,station_name,ok,attempts FROM alert_logs ORDER BY id").fetchall()
    c.close()
    assert [(r["event"], r["station_name"], r["ok"], r["attempts"]) for r in logs] == [
        ("rate_changed", "RateNew", 1, 1), ("rate_changed", "RateSub", 1, 1),
    ], [dict(r) for r in logs]
    print("PASS summarized notification content and logs")

    # Unchanged after change -> silent.
    assert server.sync_station_rates(new_sid, now=now + 5400) is True
    assert len(drain_rates_events()) == 0 and len(HOOK_EVENTS) == 2
    print("PASS no notification when nothing changed")

    # Auth error keeps previous success as current groups and records latest error.
    STATE["revoke"] = True
    assert server.sync_station_rates(new_sid, now=now + 7200) is False
    snap = server.rates_payload()
    nv = next(s for s in snap["stations"] if s["id"] == new_sid)
    assert nv["latest_ok"] is False and nv["error"] and len(nv["groups"]) == 3, nv
    assert nv["latest_ts"] == now + 7200 and nv["last_ok_ts"] == now + 5400
    assert len(drain_rates_events()) == 0
    STATE["revoke"] = False
    print("PASS failed fetch keeps last successful baseline and exposes error")

    # Per-station switch disables polling.
    c = server.db()
    c.execute("UPDATE stations SET rate_enabled=0 WHERE id=?", (sub_sid,))
    c.commit()
    count_before = c.execute("SELECT COUNT(*) n FROM rate_snapshots WHERE station_id=?", (sub_sid,)).fetchone()["n"]
    c.close()
    assert server.sync_station_rates(sub_sid, now=now + 9000) is False
    c = server.db()
    count_after = c.execute("SELECT COUNT(*) n FROM rate_snapshots WHERE station_id=?", (sub_sid,)).fetchone()["n"]
    c.close()
    assert count_before == count_after
    payload = server.rates_payload()
    assert payload["poll_seconds"] == 1800
    sub = next(s for s in payload["stations"] if s["id"] == sub_sid)
    assert sub["rate_enabled"] is False and len(sub["changes"]) == 3 and len(sub["groups"]) == 2
    print("PASS per-station switch and rates API payload")

    # Cookie-mode helper still works for NewAPI groups auth header construction.
    headers, mode = server._newapi_auth_headers(json.dumps({"cookie": "session=abc", "user_id": "42"}))
    assert mode == "cookie" and headers == {"Cookie": "session=abc", "New-Api-User": "42"}
    headers, mode = server._newapi_auth_headers("good-token")
    assert mode == "bearer" and headers == {"Authorization": "Bearer good-token"}
    print("PASS NewAPI bearer/cookie auth headers reused for rates")

    up.shutdown()
    hook.shutdown()
    print("ALL RATE MONITOR TESTS PASSED")


if __name__ == "__main__":
    try:
        main()
    finally:
        shutil.rmtree(DATA_DIR, ignore_errors=True)
