#!/usr/bin/env python3
"""Tests for consumption ledger, forecast, day-based low-balance alerts,
history ranges/downsampling and CSV export. Stdlib only; no external network.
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
DATA_DIR = tempfile.mkdtemp(prefix="relay-radar-usage-test-")
os.environ["RELAY_RADAR_DATA_DIR"] = DATA_DIR
os.environ["RELAY_RADAR_PROXY"] = ""
os.environ["RELAY_RADAR_PASSWORD"] = "test-pass"
os.environ["RELAY_RADAR_ALERT_COOLDOWN_SECONDS"] = "3600"
os.environ["RELAY_RADAR_ALERT_RETRY_BASE_SECONDS"] = "0"

sys.path.insert(0, ROOT)
import server  # noqa: E402

HOOK_EVENTS = []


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


def main():
    server.init_db()
    conn = server.db()
    now = int(time.time())
    seeds = conn.execute("SELECT adapter,days_threshold FROM stations WHERE builtin=1 ORDER BY id").fetchall()
    assert len(seeds) == 4 and all(abs(r["days_threshold"] - 3.0) < 1e-9 for r in seeds), [dict(r) for r in seeds]
    conn.close()
    print("PASS default days_threshold = 3 for existing/builtin stations")

    hook = ThreadingHTTPServer(("127.0.0.1", 0), Hook)
    threading.Thread(target=hook.serve_forever, daemon=True).start()
    hook_url = "http://127.0.0.1:%d/hook" % hook.server_address[1]

    conn = server.db()
    conn.execute(
        "INSERT INTO alert_channels(name,kind,config,enabled,created_at,updated_at) VALUES(?,?,?,1,?,?)",
        ("Usage Hook", "webhook", json.dumps({"url": hook_url, "headers": {}}), now, now),
    )
    conn.commit()
    conn.close()

    def add_station(name, low=None, days=3.0, unit="$"):
        c = server.db()
        cur = c.execute(
            "INSERT INTO stations(adapter,module,name,base_url,token,unit,low_threshold,days_threshold,"
            "enabled,sort,builtin,created_at,updated_at) VALUES('sub2api','external',?,?,?,?,?,?,1,500,0,?,?)",
            (name, "http://127.0.0.1:1", "dummy", unit, low, days, now, now),
        )
        sid = int(cur.lastrowid)
        c.commit()
        c.close()
        return sid

    def add_sample(sid, ts, balance, ok=1, error=None, error_kind=None):
        c = server.db()
        c.execute(
            "INSERT INTO samples(station_id,ts,ok,balance,detail,error,error_kind) VALUES(?,?,?,?,?,?,?)",
            (sid, ts, ok, balance, None if ok else None, error, error_kind),
        )
        c.commit()
        c.close()

    # --- ledger: drops are consumption, rises are top-ups (never negative spend) ---
    sid = add_station("DaysOnly", low=None, days=3.0)
    start = now - 86400
    add_sample(sid, start - 300, 100.0)
    add_sample(sid, now - 23 * 3600, 90.0)      # -10 consumption before top-up
    add_sample(sid, now - 4 * 3600 - 1800, 110.0)  # +20 top-up; resets burn baseline
    add_sample(sid, now - 3 * 3600, 106.0)      # -4 consumption after top-up
    add_sample(sid, now - 3600, 104.0)          # -2 consumption after top-up
    add_sample(sid, now - 1800, 104.0)          # flat later sample, exact 4h observed after top-up
    c = server.db()
    flow = server._window_flow(c, sid, start, now)
    assert abs(flow["spend"] - 16.0) < 1e-9, flow
    assert abs(flow["increase"] - 20.0) < 1e-9, flow
    assert flow["baseline_used"] and flow["points"] == 6, flow
    fc = server.compute_forecast(c, server.station_by_id(c, sid), 104.0, now)
    c.close()
    assert fc["reason"] == "ok" and fc["eligible_for_alert"] and fc["low_by_days"], fc
    assert fc["flow_basis"] == "post_topup" and fc["topup_ts"] == now - 4 * 3600 - 1800, fc
    assert abs(fc["spend"] - 6.0) < 1e-9 and fc["increase"] == 0.0, fc
    expected_days = 104.0 / (6.0 / fc["observed_hours"]) / 24.0
    assert abs(fc["days_remaining"] - expected_days) < 0.01, (fc, expected_days)
    assert abs(fc["observed_hours"] - 4.0) < 0.01 and fc["confidence"] == "low", fc
    assert fc["daily_burn"] > 0
    print("PASS ledger excludes top-ups; forecast days = %.2f, low_by_days" % fc["days_remaining"])

    # --- zero recent spend / insufficient history ---
    flat = add_station("Flat")
    for ts, bal in [(now - 3 * 3600, 50.0), (now - 2 * 3600, 50.0), (now - 3600, 50.0), (now, 50.0)]:
        add_sample(flat, ts, bal)
    short = add_station("Short")
    add_sample(short, now - 600, 100.0)
    add_sample(short, now, 99.0)
    c = server.db()
    fc_flat = server.compute_forecast(c, server.station_by_id(c, flat), 50.0, now)
    fc_short = server.compute_forecast(c, server.station_by_id(c, short), 99.0, now)
    c.close()
    assert fc_flat["reason"] == "no_recent_consumption" and fc_flat["days_remaining"] is None and not fc_flat["low_by_days"], fc_flat
    assert fc_flat["daily_burn"] == 0
    assert fc_short["reason"] == "insufficient_data" and fc_short["days_remaining"] is None and not fc_short["eligible_for_alert"], fc_short
    print("PASS no-consumption and insufficient-data forecasts do not alert")

    # --- overview reports low by forecasted days even without an amount threshold ---
    ov = server.overview_payload()
    st_view = next(x for x in ov["stations"] if x["id"] == sid)
    assert st_view["status"] == "ok" and st_view["read_status"] == "ok", st_view
    assert st_view["health"] == "triggered" and st_view["days_threshold"] == 3.0, st_view
    assert st_view["notify_active"] is True and st_view["rule_warning"] == "未设金额线 · 当前仅按可用天数提醒", st_view
    assert st_view["consumption"]["forecast"]["days_remaining"] < 3, st_view["consumption"]
    assert st_view["consumption"]["today"]["spend"] > 0 or st_view["consumption"]["today"]["covered_from"] is None
    print("PASS overview marks forecast low-by-days; consumption included")

    # --- low alert by days only, then recovery after top-up ---
    server.process_alert_event({"type": "balance", "station_id": sid, "balance": 104.0, "ts": now})
    assert len(HOOK_EVENTS) == 1, HOOK_EVENTS
    ev = HOOK_EVENTS[-1]
    assert ev["event"] == "low_enter" and ev["station"]["days_remaining"] < 3, ev
    assert ev["triggers"] == ["days"], ev
    assert "余额提醒 · DaysOnly" == ev["title"] and "预计可用" in ev["message"] and "提醒线 3.0 天" in ev["message"], ev
    c = server.db()
    row = c.execute(
        "SELECT state FROM alert_state WHERE station_id=? AND scope='balance'", (sid,)
    ).fetchone()
    assert row["state"] == "low", dict(row)
    c.close()
    add_sample(sid, now, 1000.0)  # top-up after warning -> forecast days increases
    server.process_alert_event({"type": "balance", "station_id": sid, "balance": 1000.0, "ts": now})
    assert len(HOOK_EVENTS) == 2, HOOK_EVENTS
    ev = HOOK_EVENTS[-1]
    assert ev["event"] == "recovered" and ev["triggers"] == [], ev
    assert "余额已恢复 · DaysOnly" == ev["title"] and "充值后已重新开始观察" in ev["message"], ev
    print("PASS day-threshold alert + top-up recovery")

    # --- amount rule still works as fallback with insufficient forecast ---
    amount_sid = add_station("AmountFallback", low=20.0, days=3.0)
    add_sample(amount_sid, now - 60, 25.0)
    add_sample(amount_sid, now, 19.0)
    server.process_alert_event({"type": "balance", "station_id": amount_sid, "balance": 19.0, "ts": now})
    assert len(HOOK_EVENTS) == 3, HOOK_EVENTS
    ev = HOOK_EVENTS[-1]
    assert ev["event"] == "low_enter" and ev["triggers"] == ["amount"], ev
    assert "当前余额" in ev["message"] and "≤ 提醒线" in ev["message"], ev["message"]
    c = server.db()
    fc_amt = server.compute_forecast(c, server.station_by_id(c, amount_sid), 19.0, now)
    assert fc_amt["reason"] == "insufficient_data" or not fc_amt["eligible_for_alert"], fc_amt
    c.close()
    print("PASS fixed amount rule works without sufficient forecast data")

    # --- disabling both balance rules must not wipe independent health state ---
    state_sid = add_station("StateIsolation", low=None, days=None)
    c = server.db()
    cid = c.execute("SELECT id FROM alert_channels LIMIT 1").fetchone()["id"]
    c.execute(
        "INSERT INTO alert_state(station_id,channel_id,scope,state,last_notified_at,updated_at)"
        " VALUES(?,?,'balance','low',?,?)", (state_sid, cid, now - 100, now - 100),
    )
    c.execute(
        "INSERT INTO alert_state(station_id,channel_id,scope,state,last_notified_at,updated_at)"
        " VALUES(?,?,'health','auth_failed',?,?)", (state_sid, cid, now - 100, now - 100),
    )
    c.commit()
    c.close()
    server.process_alert_event({"type": "balance", "station_id": state_sid, "balance": 10.0, "ts": now})
    c = server.db()
    rows = {r["scope"]: r["state"] for r in c.execute(
        "SELECT scope,state FROM alert_state WHERE station_id=?", (state_sid,))}
    c.close()
    assert rows == {"health": "auth_failed"}, rows
    print("PASS balance-rule cleanup preserves health alert state")

    # --- history ranges, downsampling, recent failures, CSV ---
    hs = add_station("History")
    hist_conn = server.db()
    rows = []
    # 500 successful samples over ~25h + one failure
    for i in range(500):
        ts = now - (500 - i) * 180
        rows.append((hs, ts, 1, 100.0 - i * 0.05, None, None, None))
    rows.append((hs, now - 30, 0, None, None, "upstream timeout", "network"))
    hist_conn.executemany(
        "INSERT INTO samples(station_id,ts,ok,balance,detail,error,error_kind) VALUES(?,?,?,?,?,?,?)", rows
    )
    hist_conn.commit()
    hist_conn.close()
    h24 = server.history_payload(hs, "24h")
    h7 = server.history_payload(hs, "7d")
    h30 = server.history_payload(hs, "30d")
    assert h24["range_end"] - h24["range_start"] == 86400, (h24["range_start"], h24["range_end"])
    assert len(h24["failures"]) == 1 and h24["failures"][0]["error_kind"] == "network", h24["failures"]
    assert len(h24["samples"]) <= server.MAX_CHART_POINTS + 1 and len(h7["samples"]) <= server.MAX_CHART_POINTS + 1
    assert len(h24["recent"]) == 16 and h24["recent"][0]["ok"] is False, h24["recent"][0]
    assert h7["consumption"]["attempts"] == 501 and h7["consumption"]["range"] == "7d"
    assert h30["range_label"] == "30 天" and h24["consumption"]["spend"] > 0
    csv_bytes = server.history_csv(hs, "7d")
    assert csv_bytes.startswith(b"\xef\xbb\xbf")
    csv_text = csv_bytes.decode("utf-8-sig")
    assert "时间,时间戳,状态,余额,单位,错误类型,错误信息" in csv_text and "upstream timeout" in csv_text
    assert csv_text.count("\r\n") == 502  # header + 500 success + 1 failure
    try:
        server.history_payload(hs, "90d")
        raise AssertionError("invalid range accepted")
    except ValueError:
        pass
    print("PASS history ranges/downsample/recent/CSV export")

    # --- retention: old samples removed on new write, recent kept ---
    old_sid = add_station("Retention")
    add_sample(old_sid, now - 100 * 86400, 10.0)
    add_sample(old_sid, now - 10, 9.0)
    server._store_sample(old_sid, True, 8.0, {"source": "test"})
    c = server.db()
    left = c.execute("SELECT ts,balance FROM samples WHERE station_id=? ORDER BY ts", (old_sid,)).fetchall()
    c.close()
    assert len(left) == 2 and all(r["ts"] >= now - 90 * 86400 for r in left), [dict(r) for r in left]
    print("PASS 90-day sample retention")

    hook.shutdown()
    print("ALL CONSUMPTION / FORECAST / HISTORY TESTS PASSED")


if __name__ == "__main__":
    try:
        main()
    finally:
        shutil.rmtree(DATA_DIR, ignore_errors=True)
