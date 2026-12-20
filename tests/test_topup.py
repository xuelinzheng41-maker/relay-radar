#!/usr/bin/env python3
"""Top-up / recharge resets the forecast burn baseline with a short observation period."""
import os
import shutil
import sys
import tempfile
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = tempfile.mkdtemp(prefix="relay-radar-topup-test-")
os.environ["RELAY_RADAR_DATA_DIR"] = DATA_DIR
os.environ["RELAY_RADAR_PROXY"] = ""
os.environ["RELAY_RADAR_PASSWORD"] = "test-pass"

sys.path.insert(0, ROOT)
import server  # noqa: E402


def add_station(conn, name, unit="$", low=1.0, days=3.0):
    now = int(time.time())
    cur = conn.execute(
        "INSERT INTO stations(adapter,module,name,base_url,token,unit,low_threshold,days_threshold,"
        "spike_enabled,rate_enabled,enabled,sort,builtin,created_at,updated_at)"
        " VALUES('sub2api','external',?,?,?,?,?,?,1,1,1,500,0,?,?)",
        (name, "https://example.com", "tok", unit, low, days, now, now),
    )
    return int(cur.lastrowid)


def add_sample(conn, sid, ts, balance):
    conn.execute(
        "INSERT INTO samples(station_id,ts,ok,balance,detail,error,error_kind) VALUES(?,?,1,?,NULL,NULL,NULL)",
        (sid, ts, balance),
    )


def main():
    server.init_db()
    now = int(time.time())
    conn = server.db()
    # ── recently topped-up station: old burn must not keep it critical ──
    recent = add_station(conn, "Recharged")
    add_sample(conn, recent, now - 10 * 3600, 5.0)
    add_sample(conn, recent, now - 600, 26.29)     # +21.29 top-up (new baseline)
    add_sample(conn, recent, now - 300, 26.00)     # only 5 minutes of post-top-up activity
    conn.commit()
    st = server.station_by_id(conn, recent)
    fc = server.compute_forecast(conn, st, 26.00, now)
    assert fc["reason"] == "post_topup_observing" and fc["days_remaining"] is None, fc
    assert fc["flow_basis"] == "post_topup" and fc["topup_ts"] == now - 600, fc
    assert not fc["eligible_for_alert"] and not fc["low_by_days"], fc
    assert fc["observe_required_seconds"] == 7200 and fc["observed_hours"] < 0.2, fc
    assert abs(fc["spend"] - 0.29) < 1e-9, fc
    cons = server.compute_consumption(conn, st, 26.00, now)
    h = server.assess_station_health(st, 26.00, cons, "ok")
    assert h["health"] == "sufficient" and h["notify_active"] and h["rule_warning"] is None, h
    title, body = server.build_balance_alert("recovered", st, 26.00, now, fc, set())
    assert title == "余额已恢复 · Recharged" and "充值后已重新开始观察" in body, (title, body)
    print("PASS after top-up: observing state, old burn discarded, health clears to sufficient")

    # Real amount-floor critical is not erased by the observation period.
    h_low = server.assess_station_health(
        {"unit": "$", "low_threshold": 5.0, "days_threshold": 3.0}, 4.5,
        {"forecast": fc}, "ok",
    )
    assert h_low["health"] == "critical" and h_low["amount_triggered"], h_low
    print("PASS top-up observation never overrides an explicit amount-floor critical")

    # With a little fresh post-top-up history (>=10 min, 3 points), show a
    # provisional forecast immediately; only the 2h mark enables alert/health use.
    working = add_station(conn, "RechargedWorking")
    add_sample(conn, working, now - 12 * 3600, 8.0)
    add_sample(conn, working, now - 1800, 26.0)       # top-up, new baseline
    add_sample(conn, working, now - 1200, 25.5)       # -0.5
    add_sample(conn, working, now - 600, 25.0)        # -0.5
    add_sample(conn, working, now - 60, 24.8)         # -0.2
    conn.commit()
    stw = server.station_by_id(conn, working)
    fcw = server.compute_forecast(conn, stw, 24.8, now)
    assert fcw["reason"] == "ok" and fcw["flow_basis"] == "post_topup", fcw
    assert fcw["days_remaining"] is not None and fcw["eligible_for_alert"] is False, fcw
    assert not fcw["low_by_days"] and fcw["confidence"] == "low", fcw
    assert abs(fcw["spend"] - 1.2) < 1e-9, fcw
    # Estimate is shown from post-top-up burn only (1.2 spent over ~29 min).
    exp_working = 24.8 / (1.2 / fcw["observed_hours"]) / 24.0
    assert abs(fcw["days_remaining"] - exp_working) < 0.01, (fcw, exp_working)
    cw = server.compute_consumption(conn, stw, 24.8, now)
    hw = server.assess_station_health(stw, 24.8, cw, "ok")
    assert hw["health"] == "sufficient", hw
    print("PASS recharge observation: provisional days shown after 10 min / 3 points; alerts wait for 2h")

    # ── enough post-top-up history: forecast uses only post-top-up spending ──
    post = add_station(conn, "PostTopup")
    start = now - 86400
    add_sample(conn, post, start - 300, 100.0)
    add_sample(conn, post, now - 7 * 3600, 20.0)     # heavy pre-top-up spend: -80 (must be ignored)
    add_sample(conn, post, now - 6 * 3600, 30.0)     # +10 top-up -> baseline reset
    add_sample(conn, post, now - 4 * 3600, 28.0)     # -2
    add_sample(conn, post, now - 2 * 3600, 27.0)     # -1
    add_sample(conn, post, now - 300, 27.0)
    conn.commit()
    st2 = server.station_by_id(conn, post)
    fc2 = server.compute_forecast(conn, st2, 27.0, now)
    assert fc2["reason"] == "ok" and fc2["flow_basis"] == "post_topup", fc2
    assert fc2["topup_ts"] == now - 6 * 3600, fc2
    assert abs(fc2["spend"] - 3.0) < 1e-9 and fc2["increase"] == 0.0, fc2
    assert abs(fc2["observed_hours"] - 5.92) < 0.02, fc2
    obs_h = fc2["observed_hours"]
    expected = 27.0 / (3.0 / obs_h) / 24.0
    assert abs(fc2["days_remaining"] - expected) < 0.01, (fc2, expected)
    assert fc2["eligible_for_alert"] and fc2["low_by_days"], fc2
    cons2 = server.compute_consumption(conn, st2, 27.0, now)
    h2 = server.assess_station_health(st2, 27.0, cons2, "ok")
    assert h2["health"] == "triggered" and h2["days_triggered"], h2

    # Tiny rounding jitter is not treated as a recharge/reset.
    jitter = add_station(conn, "Jitter")
    add_sample(conn, jitter, now - 3 * 3600, 50.0)
    add_sample(conn, jitter, now - 2 * 3600, 49.5)
    add_sample(conn, jitter, now - 3600, 49.504)   # +0.004, below materiality threshold
    add_sample(conn, jitter, now - 60, 49.0)
    conn.commit()
    fc_j = server.compute_forecast(conn, server.station_by_id(conn, jitter), 49.0, now)
    assert fc_j["flow_basis"] == "24h" and fc_j["topup_ts"] is None, fc_j
    conn.close()
    print("PASS post-top-up forecast uses only post-recharge spend; tiny jitter does not reset")
    print("ALL TOP-UP FORECAST TESTS PASSED")


if __name__ == "__main__":
    try:
        main()
    finally:
        shutil.rmtree(DATA_DIR, ignore_errors=True)
