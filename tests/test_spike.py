#!/usr/bin/env python3
"""Tests for abnormal-consumption detection and notifications."""
import json
import os
import shutil
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = tempfile.mkdtemp(prefix="relay-radar-spike-test-")
os.environ["RELAY_RADAR_DATA_DIR"] = DATA_DIR
os.environ["RELAY_RADAR_PROXY"] = ""
os.environ["RELAY_RADAR_PASSWORD"] = "test-pass"
os.environ["RELAY_RADAR_ALERT_RETRY_BASE_SECONDS"] = "0"
os.environ["RELAY_RADAR_SPIKE_MULTIPLIER"] = "3"
os.environ["RELAY_RADAR_SPIKE_MIN_BALANCE_FRACTION"] = "0.05"
os.environ["RELAY_RADAR_SPIKE_BASELINE_DAYS"] = "7"
os.environ["RELAY_RADAR_SPIKE_MIN_BASELINE_HOURS"] = "24"
os.environ["RELAY_RADAR_SPIKE_COOLDOWN_SECONDS"] = "3600"

sys.path.insert(0, ROOT)
import server  # noqa: E402

EVENTS = []


class Hook(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        n = int(self.headers.get("Content-Length") or 0)
        EVENTS.append(json.loads(self.rfile.read(n).decode("utf-8")))
        self.send_response(200)
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.wfile.write(b"ok")


def main():
    server.init_db()
    hook = ThreadingHTTPServer(("127.0.0.1", 0), Hook)
    threading.Thread(target=hook.serve_forever, daemon=True).start()
    hook_url = "http://127.0.0.1:%d/hook" % hook.server_address[1]
    fake_now = 1_800_000_000  # exact hour boundary, far from real test run
    real_now = int(time.time())

    c = server.db()
    c.execute(
        "INSERT INTO alert_channels(name,kind,config,enabled,created_at,updated_at) VALUES(?,?,?,1,?,?)",
        ("Spike Hook", "webhook", json.dumps({"url": hook_url, "headers": {}}), real_now, real_now),
    )
    c.execute(
        "INSERT INTO stations(adapter,module,name,base_url,token,unit,low_threshold,days_threshold,"
        "spike_enabled,enabled,sort,builtin,created_at,updated_at)"
        " VALUES('newapi','external','SpikeTest','http://127.0.0.1:1','x','$',NULL,3,1,1,100,0,?,?)",
        (real_now, real_now),
    )
    sid = int(c.execute("SELECT last_insert_rowid()").fetchone()[0])
    # 48 full baseline hours: exactly $1 consumed per hour; latest hour: $10 consumed.
    baseline_end = fake_now - 3600
    bucket_start = baseline_end - 48 * 3600
    c.execute(
        "INSERT INTO samples(station_id,ts,ok,balance,detail,error,error_kind) VALUES(?,?,1,?,?,NULL,NULL)",
        (sid, bucket_start - 60, 200.0, None),
    )
    for i in range(48):
        ts = bucket_start + i * 3600 + 60
        bal = 200.0 - (i + 1)
        c.execute(
            "INSERT INTO samples(station_id,ts,ok,balance,detail,error,error_kind) VALUES(?,?,1,?,?,NULL,NULL)",
            (sid, ts, bal, None),
        )
    c.execute(
        "INSERT INTO samples(station_id,ts,ok,balance,detail,error,error_kind) VALUES(?,?,1,?,?,NULL,NULL)",
        (sid, fake_now - 300, 142.0, None),
    )
    c.commit()
    st = server.station_by_id(c, sid)
    det = server.compute_spike(c, st, 142.0, fake_now)
    print("SPIKE_DETECTION", {k: det[k] for k in (
        "reason", "is_spike", "recent_spend", "baseline_hourly", "baseline_hours",
        "baseline_active_hours", "baseline_coverage_hours", "threshold",
        "threshold_by_baseline", "threshold_by_balance")})
    assert det["reason"] == "ok" and det["is_spike"] is True, det
    assert abs(det["recent_spend"] - 10.0) < 1e-9, det
    assert abs(det["baseline_hourly"] - 1.0) < 1e-9, det
    assert det["baseline_hours"] in (48, 49) and det["baseline_active_hours"] == 48, det
    assert abs(det["threshold_by_baseline"] - 3.0) < 1e-9, det
    assert abs(det["threshold_by_balance"] - 7.1) < 1e-9, det
    assert abs(det["threshold"] - 7.1) < 1e-9, det
    assert det["baseline_coverage_hours"] >= 24
    usage = server.compute_consumption(c, st, 142.0, fake_now)
    assert usage["spike"]["is_spike"] and usage["spike"]["reason"] == "ok"
    print("PASS spike detector: median active-hour baseline + 3x + 5% balance threshold")

    # Insufficient baseline (<24h) stays silent.
    c.execute(
        "INSERT INTO stations(adapter,module,name,base_url,token,unit,low_threshold,days_threshold,"
        "spike_enabled,enabled,sort,builtin,created_at,updated_at)"
        " VALUES('newapi','external','ShortSpike','http://127.0.0.1:1','x','$',NULL,3,1,1,101,0,?,?)",
        (real_now, real_now),
    )
    short_sid = int(c.execute("SELECT last_insert_rowid()").fetchone()[0])
    for i in range(3):
        c.execute(
            "INSERT INTO samples(station_id,ts,ok,balance,detail,error,error_kind) VALUES(?,?,1,?,?,NULL,NULL)",
            (short_sid, real_now - (3 - i) * 3600, 100.0 - i * 10.0, None),
        )
    c.commit()
    det_short = server.compute_spike(c, server.station_by_id(c, short_sid), 70.0, real_now)
    assert det_short["reason"] == "insufficient_data" and not det_short["is_spike"], det_short
    assert det_short["baseline_coverage_hours"] < 24, det_short
    print("PASS insufficient baseline does not flag")

    # Disabled station switch -> disabled, no alert.
    c.execute("UPDATE stations SET spike_enabled=0 WHERE id=?", (short_sid,))
    c.commit()
    det_off = server.compute_spike(c, server.station_by_id(c, short_sid), 70.0, real_now)
    assert det_off["reason"] == "disabled" and not det_off["is_spike"], det_off
    c.close()
    print("PASS per-station spike switch")

    # Notification: event, payload, log, state, cooldown.
    server.process_spike_event({"type": "spike", "station_id": sid, "balance": 142.0,
                                "ts": fake_now - 60, "now": fake_now})
    assert len(EVENTS) == 1, EVENTS
    ev = EVENTS[-1]
    assert ev["event"] == "consumption_spike" and ev["event_label"] == "异常消耗", ev
    assert ev["title"] == "异常消耗 · SpikeTest", ev["title"]
    assert "最近 1 小时消耗：−$10.00" in ev["message"], ev["message"]
    assert "过去 7 天活跃小时基线：约 $1.00/小时" in ev["message"], ev["message"]
    assert "触发线：$7.10" in ev["message"] and "3×基线 = $3.00" in ev["message"]
    assert "余额 5% = $7.10" in ev["message"] and "当前余额：$142.00" in ev["message"], ev["message"]
    assert ev["spike"]["is_spike"] and ev["spike"]["baseline_active_hours"] == 48
    c = server.db()
    state = c.execute(
        "SELECT state,last_notified_at FROM alert_state WHERE station_id=? AND scope='spike'", (sid,)
    ).fetchone()
    log = c.execute("SELECT * FROM alert_logs ORDER BY id DESC LIMIT 1").fetchone()
    c.close()
    assert state["state"] == "spike" and state["last_notified_at"] is not None
    assert log["event"] == "consumption_spike" and log["ok"] == 1 and log["attempts"] == 1
    print("PASS spike notification content, log and state")

    # Same spike again inside 60-minute cooldown -> suppressed.
    server.process_spike_event({"type": "spike", "station_id": sid, "balance": 142.0,
                                "ts": fake_now - 60, "now": fake_now + 60})
    assert len(EVENTS) == 1
    print("PASS spike cooldown suppresses duplicate")

    # Disabled after warning -> clears only spike scope; health/balance states preserved.
    c = server.db()
    cid = c.execute("SELECT id FROM alert_channels LIMIT 1").fetchone()["id"]
    c.execute(
        "INSERT INTO alert_state(station_id,channel_id,scope,state,last_notified_at,updated_at)"
        " VALUES(?,?,'health','collect_failed',?,?)", (sid, cid, real_now, real_now),
    )
    c.execute("UPDATE stations SET spike_enabled=0 WHERE id=?", (sid,))
    c.commit()
    c.close()
    server.process_spike_event({"type": "spike", "station_id": sid, "balance": 142.0,
                                "ts": fake_now, "now": fake_now + 7200})
    c = server.db()
    rows = {r["scope"]: r["state"] for r in c.execute(
        "SELECT scope,state FROM alert_state WHERE station_id=?", (sid,))}
    c.close()
    assert rows == {"health": "collect_failed"}, rows
    assert len(EVENTS) == 1
    print("PASS disabling spike clears only spike state")

    # alerts payload exposes rules; health tests remain independent.
    meta = server.alerts_payload()
    assert meta["spike_multiplier"] == 3.0 and abs(meta["spike_min_balance_fraction"] - 0.05) < 1e-9
    assert meta["spike_min_baseline_hours"] == 24 and meta["spike_cooldown_seconds"] == 3600
    print("PASS alerts API exposes spike rule config")

    hook.shutdown()
    print("ALL SPIKE TESTS PASSED")


if __name__ == "__main__":
    try:
        main()
    finally:
        shutil.rmtree(DATA_DIR, ignore_errors=True)
