#!/usr/bin/env python3
"""Tests for read-vs-balance-health separation, warnings, urgency sorting and failure visibility."""
import os
import shutil
import sys
import tempfile
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = tempfile.mkdtemp(prefix="relay-radar-health-test-")
os.environ["RELAY_RADAR_DATA_DIR"] = DATA_DIR
os.environ["RELAY_RADAR_PROXY"] = ""
os.environ["RELAY_RADAR_PASSWORD"] = "test-pass"

sys.path.insert(0, ROOT)
import server  # noqa: E402


def st(low=None, days=3.0, unit="$"):
    return {"low_threshold": low, "days_threshold": days, "unit": unit}


def cons(days=None, reason="ok", eligible=True, observed=4.3):
    return {"forecast": {"days_remaining": days, "reason": reason,
                         "eligible_for_alert": eligible, "observed_hours": observed,
                         "window_hours": 24, "confidence": "low"}}


def helper_cases():
    assert server.suggested_floor_for_unit("$") == 1.0
    assert server.suggested_floor_for_unit("¥") == 1.0
    assert server.suggested_floor_for_unit("CNY") == 1.0
    assert server.suggested_floor_for_unit("积分") == 100.0
    print("PASS suggested default floors: fiat 1 / points 100")
    assert server.fmt_balance(0.07, "¥") == "¥0.07"
    assert server.fmt_balance(9.3, "¥") == "¥9.30"
    assert server.fmt_balance(0.07, "$") == "$0.07"
    assert server.fmt_balance(0.3, "$") == "$0.30"
    assert server.fmt_balance(9169, "积分") == "9,169 积分"
    print("PASS fiat balances consistently use two decimals; points stay integers")

    # Dragon-like: no rules usable, low balance, no alert active.
    h = server.assess_station_health(st(unit="$", low=None), 0.07,
                                     cons(None, "insufficient_data", False, 0.8), "ok")
    assert h["health"] == "unprotected_low" and not h["notify_active"], h
    assert h["rule_warning"] == "未设金额线 · 当前不会提醒" and h["sort_bucket"] == 2, h
    assert h["no_amount_floor"] and h["suggested_floor"] == 1.0
    print("PASS low balance + no usable rule -> unprotected_low, explicit no-notify warning")

    # BearLab-like: days < 1 -> critical even without amount floor.
    h = server.assess_station_health(st(unit="¥", low=None), 9.3, cons(0.3109), "ok")
    assert h["health"] == "critical" and h["days_critical"] and h["sort_bucket"] == 0, h
    assert h["notify_active"] and h["rule_warning"] == "未设金额线 · 当前仅按可用天数提醒", h
    print("PASS usable forecast <1 day -> critical, days-only warning")

    # WorkBuddy-like: 4.63 days vs threshold 3 -> near (threshold + 2 days).
    h = server.assess_station_health(st(unit="积分", low=None), 9169, cons(4.6311), "ok")
    assert h["health"] == "near" and h["days_near"] and h["sort_bucket"] == 4, h
    assert h["suggested_floor"] == 100.0
    print("PASS 4.6 days vs 3-day threshold -> near-yellow tier")

    # Explicit floor: triggered amount is critical; 2x floor with no forecast is sufficient.
    h = server.assess_station_health(st(low=1.0), 0.07, cons(None, "insufficient_data", False), "ok")
    assert h["health"] == "critical" and h["amount_triggered"] and h["notify_active"], h
    assert h["rule_warning"] is None, h
    h = server.assess_station_health(st(low=1.0), 2.0, cons(None, "insufficient_data", False), "ok")
    assert h["health"] == "sufficient" and h["notify_active"] and h["rule_warning"] is None, h
    h = server.assess_station_health(st(low=1.0), 1.2, cons(None, "insufficient_data", False), "ok")
    assert h["health"] == "near" and h["amount_near"] and h["sort_bucket"] == 4, h
    print("PASS explicit amount floor gives critical / near / sufficient and keeps days warning")

    # 1.2 days under threshold 3 -> triggered (not critical because >1 day).
    h = server.assess_station_health(st(low=None), 10, cons(1.2), "ok")
    assert h["health"] == "triggered" and h["sort_bucket"] == 1 and h["days_triggered"], h
    # No rules at all -> unprotected; forecast 0.5 day is still shown critical but never notifies.
    h = server.assess_station_health(st(low=None, days=None), 5, cons(0.5), "ok")
    assert h["health"] == "critical" and not h["notify_active"], h
    assert h["rule_warning"] == "未设金额线 · 当前不会提醒", h
    print("PASS triggered tier, disabled rules never claim notifications are active")


def add_station(conn, name, adapter="sub2api", unit="$", low=None, days=3.0, enabled=1, module="external"):
    now = int(time.time())
    cur = conn.execute(
        "INSERT INTO stations(adapter,module,name,base_url,token,unit,low_threshold,days_threshold,"
        "spike_enabled,rate_enabled,enabled,sort,builtin,created_at,updated_at)"
        " VALUES(?,?,?,?,?,?,?,?,1,1,?,?,0,?,?)",
        (adapter, module, name, "https://example.com", "tok" if module == "external" else "", unit,
         low, days, enabled, 500, now, now),
    )
    return int(cur.lastrowid)


def add_sample(conn, sid, ts, balance, ok=1, error_kind=None, error=None):
    conn.execute(
        "INSERT INTO samples(station_id,ts,ok,balance,detail,error,error_kind) VALUES(?,?,?,?,?,?,?)",
        (sid, ts, ok, balance, None, error, error_kind),
    )


def overview_cases():
    server.init_db()
    now = int(time.time())
    conn = server.db()
    conn.execute("DELETE FROM stations WHERE builtin=1")
    # 1. critical forecast <1 day (unit ¥, no amount floor)
    crit = add_station(conn, "CriticalDays", unit="¥", low=None, days=3.0, adapter="newapi")
    start = now - 86400
    for ts, bal in [(start - 300, 98), (now - 23 * 3600, 90), (now - 22 * 3600, 84),
                    (now - 21 * 3600, 80)]:
        add_sample(conn, crit, ts, float(bal))
    # 2. Dragon-like: low unprotected, recovered read, 1 failure in last 24h
    dragon = add_station(conn, "Dragon", unit="$", low=None, days=3.0)
    add_sample(conn, dragon, now - 120, None, ok=0, error_kind="auth", error="HTTP 401")
    add_sample(conn, dragon, now - 60, 0.07)
    # 3. near threshold (WorkBuddy-like points, 4.56 days)
    near = add_station(conn, "NearPoints", unit="积分", low=None, days=3.0, module="selfhosted", adapter="workbuddy")
    for ts, bal in [(now - 3 * 3600 - 300, 9251.09), (now - 2 * 3600, 9150),
                    (now - 3600, 9050), (now - 120, 9000)]:
        add_sample(conn, near, ts, float(bal))
    # 4. read failure on latest attempt (auth), stale balance exists
    auth = add_station(conn, "AuthDown", unit="$", low=None, days=3.0)
    add_sample(conn, auth, now - 600, 50.0)
    add_sample(conn, auth, now - 60, None, ok=0, error_kind="auth", error="HTTP 401")
    # 5. sufficient: explicit floor and 10x floor balance, no forecast
    ok = add_station(conn, "Funded", unit="$", low=1.0, days=None)
    add_sample(conn, ok, now - 60, 10.0)
    conn.commit()
    conn.close()

    ov = server.overview_payload()
    by_id = {s["id"]: s for s in ov["stations"]}
    c, d, n, a, f = (by_id[x] for x in (crit, dragon, near, auth, ok))
    assert c["read_status"] == "ok" and c["status"] == "ok" and c["health"] == "critical", c
    assert c["consumption"]["forecast"]["days_remaining"] < 1 and c["rule_warning"].startswith("未设金额线 · 当前仅按"), c
    assert d["read_status"] == "ok" and d["health"] == "unprotected_low" and not d["notify_active"], d
    assert d["rule_warning"] == "未设金额线 · 当前不会提醒" and d["balance"] == 0.07
    assert d["recent_failures"] == 1 and d["last_failure"]["error_kind"] == "auth", d
    assert n["read_status"] == "ok" and n["health"] == "near", n
    assert 4.4 < n["consumption"]["forecast"]["days_remaining"] < 4.8
    assert a["read_status"] == "auth" and a["health"] == "unprotected", a
    assert a["error"] == "HTTP 401" and a["recent_failures"] == 1
    assert f["read_status"] == "ok" and f["health"] == "sufficient" and f["notify_active"], f
    # Ordering relative to each other: dangerous first, read auth before near, sufficient last.
    order = [s["id"] for s in ov["stations"]]
    assert order.index(crit) < order.index(dragon) < order.index(auth) < order.index(near) < order.index(ok), order
    assert [s["id"] for s in ov["stations"][:5]] == [crit, dragon, auth, near, ok], order
    sm = ov["summary"]
    assert sm["total"] == 5 and sm["critical"] == 1 and sm["triggered"] == 0 and sm["near"] == 1, sm
    assert sm["unprotected_low"] == 1 and sm["unprotected"] == 1 and sm["sufficient"] == 1, sm
    assert sm["read_ok"] == 4 and sm["read_attention"] == 1 and sm["read_issues"] == 2, sm
    assert sm["no_amount_floor"] == 4, sm
    assert sm["balance_alerts_sent_24h"] == 0, sm
    assert d["consecutive_successes"] == 1 and a["consecutive_successes"] == 0
    # Two successful refreshes after a failure hide the card warning and clear summary read_issues.
    conn = server.db()
    add_sample(conn, dragon, now - 45, 0.07)
    add_sample(conn, dragon, now - 30, 0.07)
    conn.commit()
    conn.close()
    ov2 = server.overview_payload()
    d2 = next(x for x in ov2["stations"] if x["id"] == dragon)
    assert d2["recent_failures"] == 1 and d2["consecutive_successes"] >= 2, d2
    assert ov2["summary"]["read_issues"] == 1, ov2["summary"]
    print("PASS overview: read/health split, recent failures, warnings, urgency order and summary")

    # New stations get default floor 1 when omitted; explicit null remains opt-out.
    now = int(time.time())
    conn = server.db()
    for name in ("DefaultFloorNew", "ExplicitNoFloor"):
        conn.execute("DELETE FROM stations WHERE name=?", (name,))
    conn.commit()
    conn.close()
    sid_default = server.create_station({"name": "DefaultFloorNew", "adapter": "sub2api",
                                         "base_url": "https://example.com", "token": "tok"})
    sid_none = server.create_station({"name": "ExplicitNoFloor", "adapter": "newapi",
                                      "base_url": "https://example.com", "token": "tok",
                                      "low_threshold": None})
    conn = server.db()
    assert server.station_by_id(conn, sid_default)["low_threshold"] == 1.0
    assert server.station_by_id(conn, sid_none)["low_threshold"] is None
    conn.close()
    print("PASS new station default amount floor = 1; explicit null can opt out")


def main():
    helper_cases()
    overview_cases()
    print("ALL HEALTH STATUS TESTS PASSED")


if __name__ == "__main__":
    try:
        main()
    finally:
        shutil.rmtree(DATA_DIR, ignore_errors=True)
