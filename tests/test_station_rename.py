#!/usr/bin/env python3
"""Tests for renaming a station in place (keeps id, credentials, thresholds and history)."""
import json
import os
import shutil
import sqlite3
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = tempfile.mkdtemp(prefix="relay-radar-rename-test-")
os.environ["RELAY_RADAR_DATA_DIR"] = DATA_DIR
os.environ["RELAY_RADAR_PROXY"] = ""
os.environ["RELAY_RADAR_PASSWORD"] = "test-pass"

sys.path.insert(0, ROOT)
import server  # noqa: E402


def main():
    server.init_db()
    now = int(time.time())
    conn = server.db()
    cur = conn.execute(
        "INSERT INTO stations(adapter,module,name,base_url,token,refresh_token,unit,low_threshold,"
        "days_threshold,spike_enabled,rate_enabled,enabled,sort,builtin,created_at,updated_at)"
        " VALUES('newapi','external','Wrong Dragon','https://dragon.example','secret-token','', '$',"
        " 12.5, 3.0, 1, 1, 1, 900, 0, ?, ?)",
        (now, now),
    )
    sid = int(cur.lastrowid)
    cur = conn.execute(
        "INSERT INTO stations(adapter,module,name,base_url,token,unit,days_threshold,spike_enabled,"
        "rate_enabled,enabled,sort,builtin,created_at,updated_at)"
        " VALUES('newapi','external','Other Station','https://other.example','x', '$', 3, 1, 1, 1,"
        " 910, 0, ?, ?)",
        (now, now),
    )
    other_id = int(cur.lastrowid)
    # Add a sample so we can prove rename keeps history attached to the same id.
    conn.execute(
        "INSERT INTO samples(station_id,ts,ok,balance,detail,error,error_kind) VALUES(?,?,1,?,?,NULL,NULL)",
        (sid, now - 60, 42.5, None),
    )
    conn.commit()
    conn.close()

    httpd = ThreadingHTTPServer(("127.0.0.1", 0), server.Handler)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    base = "http://127.0.0.1:%d" % httpd.server_address[1]

    def call(path, body=None, token=None):
        headers = {"Content-Type": "application/json"}
        if token:
            headers["Authorization"] = "Bearer " + token
        req = urllib.request.Request(base + path, headers=headers,
                                     data=json.dumps(body).encode() if body is not None else None,
                                     method="POST" if body is not None else "GET")
        try:
            with urllib.request.urlopen(req, timeout=10) as r:
                return r.status, json.loads(r.read().decode())
        except urllib.error.HTTPError as e:
            return e.code, json.loads(e.read().decode() or "{}")

    st, d = call("/api/login", {"password": "test-pass"})
    assert st == 200 and d.get("token")
    token = d["token"]

    def station(sid_):
        c = server.db()
        r = c.execute("SELECT * FROM stations WHERE id=?", (sid_,)).fetchone()
        c.close()
        return r

    before = station(sid)
    st, d = call("/api/stations/%d" % sid, {"name": "  Dragon 主站  "}, token)
    assert st == 200 and d == {"ok": True}, (st, d)
    after = station(sid)
    assert after["name"] == "Dragon 主站", after["name"]
    for field in ("id", "adapter", "base_url", "token", "refresh_token", "unit", "low_threshold",
                  "days_threshold", "spike_enabled", "rate_enabled", "enabled", "sort", "builtin",
                  "created_at"):
        assert after[field] == before[field], (field, before[field], after[field])
    c = server.db()
    assert c.execute("SELECT COUNT(*) n FROM stations WHERE id IN (?,?)", (sid, other_id)).fetchone()["n"] == 2
    assert c.execute("SELECT COUNT(*) n FROM samples WHERE station_id=?", (sid,)).fetchone()["n"] == 1
    c.close()
    st, ov = call("/api/overview", token=token)
    assert st == 200 and any(s["id"] == sid and s["name"] == "Dragon 主站" for s in ov["stations"])
    print("PASS rename in place keeps id/token/settings/history and updates overview")

    # Case-insensitive duplicate rejection.
    st, d = call("/api/stations/%d" % sid, {"name": "other station"}, token)
    assert st == 400 and "同名" in d.get("error", ""), (st, d)
    assert station(sid)["name"] == "Dragon 主站"
    # Empty / too-long names rejected without changes.
    for bad in ("", "   ", "x" * 41):
        st, d = call("/api/stations/%d" % sid, {"name": bad}, token)
        assert st == 400, (st, d)
        assert station(sid)["name"] == "Dragon 主站"
    # The other station can also be renamed without modifying ours.
    st, d = call("/api/stations/%d" % other_id, {"name": "Other Renamed"}, token)
    assert st == 200 and station(other_id)["name"] == "Other Renamed"
    assert station(sid)["name"] == "Dragon 主站"
    print("PASS duplicate/empty/overlong name validation; other station unaffected")

    httpd.shutdown()
    print("ALL STATION RENAME TESTS PASSED")


if __name__ == "__main__":
    try:
        main()
    finally:
        shutil.rmtree(DATA_DIR, ignore_errors=True)
