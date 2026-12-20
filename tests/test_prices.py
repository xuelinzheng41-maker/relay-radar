#!/usr/bin/env python3
"""Tests for model-level effective pricing (standard token offers only)."""
import json
import os
import shutil
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = tempfile.mkdtemp(prefix="relay-radar-prices-test-")
os.environ["RELAY_RADAR_DATA_DIR"] = DATA_DIR
os.environ["RELAY_RADAR_PROXY"] = ""
os.environ["RELAY_RADAR_PASSWORD"] = "test-pass"

sys.path.insert(0, ROOT)
import server  # noqa: E402

STATE = {"revoke": False, "plaza_404": False}
NEWAPI = {
    "success": True,
    "data": [
        {"model_name": "m-simple", "quota_type": 0, "model_ratio": 2.5, "completion_ratio": 5,
         "cache_ratio": 0.1, "create_cache_ratio": 1.25, "enable_groups": ["g1", "g2", "missing"]},
        {"model_name": "m-override", "quota_type": 0, "model_ratio": 1.0, "completion_ratio": 2,
         "enable_groups": ["g1", "g2"]},
        {"model_name": "m-nocache", "quota_type": 0, "model_ratio": 1.0, "completion_ratio": 2,
         "enable_groups": ["g1"]},
        {"model_name": "m-expr", "quota_type": 0, "model_ratio": 37.5, "completion_ratio": 1,
         "billing_mode": "tiered_expr", "billing_expr": 'tier("base", fixed(0.01))', "enable_groups": ["g1"]},
        {"model_name": "m-percall", "quota_type": 1, "model_ratio": 0, "model_price": 0.03,
         "completion_ratio": 0, "enable_groups": ["g1"]},
    ],
    "group_ratio": {"g1": 2.0, "g2": 0.5},
    "group_model_ratio": {"g1": {"m-override": 0.75}},
}
SUB = {"data": {"description": "", "groups": [
    {"id": 1, "name": "Standard", "rate_multiplier": 0.05, "subscription_type": "standard",
     "platform": "openai", "peak_rate_enabled": False, "models": [
         {"name": "m-sub", "platform": "openai",
          "pricing": {"billing_mode": "token", "pricing_currency": "USD", "input_price": 1e-5,
                      "output_price": 5e-5, "cache_read_price": 1e-6, "cache_write_price": 1.25e-5,
                      "intervals": [{"min_tokens": 0}, {"min_tokens": 272000}]},
          "official_pricing": {"input_price": 1e-5, "output_price": 5e-5},
          "time_pricing": {"timezone": "Asia/Shanghai", "periods": [
              {"start_time": "09:00", "end_time": "12:00", "multiplier": 2}]}},
         {"name": "m-image", "platform": "openai", "pricing": {"billing_mode": "image"}},
     ]},
    {"id": 2, "name": "SubGroup", "rate_multiplier": 0.1, "subscription_type": "subscription",
     "models": [{"name": "m-subonly", "pricing": {"billing_mode": "token", "input_price": 1e-5,
                                                 "output_price": 5e-5}}]},
    {"id": 3, "name": "Other", "rate_multiplier": 0.2, "subscription_type": "standard",
     "models": [{"name": "m-other", "platform": "claude",
                 "pricing": {"billing_mode": "token", "input_price": 2e-6, "output_price": 1e-5},
                 "official_pricing": {"input_price": 2e-6, "output_price": 1e-5}}]},
    {"id": 4, "name": "UserRate", "rate_multiplier": 0.5, "user_rate_multiplier": 0.1,
     "subscription_type": "standard",
     "models": [{"name": "m-user", "platform": "claude",
                 "pricing": {"billing_mode": "token", "pricing_currency": "USD",
                             "input_price": 1e-5, "output_price": 5e-5}}]},
    {"id": 5, "name": "PerReq", "rate_multiplier": 0.5, "subscription_type": "standard",
     "models": [{"name": "m-perreq", "pricing": {"billing_mode": "per_request",
                                                "per_request_price": 0.01}}]},
    {"id": 6, "name": "EUR", "rate_multiplier": 0.5, "subscription_type": "standard",
     "models": [{"name": "m-eur", "pricing": {"billing_mode": "token", "pricing_currency": "EUR",
                                             "input_price": 1e-5}}]},
]}}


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
        bad_auth = STATE["revoke"] or self.headers.get("Authorization") != "Bearer good-token"
        if self.path == "/api/pricing":
            if bad_auth:
                return self._send(401, {"success": False, "message": "unauthorized"})
            return self._send(200, NEWAPI)
        if self.path == "/api/v1/model-plaza":
            if STATE["plaza_404"]:
                return self._send(404, {"code": 404, "message": "Model plaza is not enabled"})
            if bad_auth:
                return self._send(401, {"code": 401, "message": "unauthorized"})
            return self._send(200, SUB)
        return self._send(404, {"code": 404, "message": "not found"})


def close(a, b, tol=1e-6):
    return a is not None and b is not None and abs(a - b) <= tol


def main():
    server.init_db()
    # Conservative model-key normalization for cross-site grouping.
    assert server.normalize_model_key("claude-haiku-5.5") == "claude-haiku-5-5"
    assert server.normalize_model_key("Claude_Haiku_5_5") == "claude-haiku-5-5"
    assert server.normalize_model_key("claude-haiku-5-5") == "claude-haiku-5-5"
    assert server.normalize_model_key("claude-haiku-5") == "claude-haiku-5"
    assert server.normalize_model_key("claude-haiku-5") != server.normalize_model_key("claude-haiku-5.5")
    assert server.normalize_model_key(" GPT 5.6  Sol ") == "gpt-5-6-sol"
    print("PASS conservative model-key normalization keeps distinct versions apart")
    up = ThreadingHTTPServer(("127.0.0.1", 0), FakeUpstream)
    threading.Thread(target=up.serve_forever, daemon=True).start()
    base = "http://127.0.0.1:%d" % up.server_address[1]
    real_now = int(time.time())
    new_sid = server.create_station({"name": "PriceNew", "adapter": "newapi", "base_url": base,
                                     "token": "good-token", "days_threshold": 3})
    sub_sid = server.create_station({"name": "PriceSub", "adapter": "sub2api", "base_url": base,
                                     "token": "good-token", "days_threshold": 3})
    assert server.PRICE_POLL_SECONDS == 1800
    print("PASS default 30-minute model price poll")

    c = server.db()
    nst = server.station_by_id(c, new_sid)
    sst = server.station_by_id(c, sub_sid)
    c.close()
    assert server.pricing_newapi(nst)["auth"] == "bearer"
    res_new = server.pricing_newapi(nst)
    offers = res_new["offers"]
    assert len(offers) == 5, offers
    assert res_new["models_count"] == 5 and res_new["excluded"] == {"special_expr": 1, "per_call_fixed": 1}
    def find(offers, model, group):
        return next(o for o in offers if o["model"] == model and o["group"] == group)
    o = find(offers, "m-simple", "g1")
    assert close(o["input"], 10.0) and close(o["output"], 50.0) and close(o["cache_read"], 1.0) and close(o["cache_write"], 12.5), o
    assert close(o["base_input"], 5.0) and close(o["group_ratio"], 2.0), o
    o2 = find(offers, "m-simple", "g2")
    assert close(o2["input"], 2.5) and close(o2["output"], 12.5) and close(o2["cache_read"], 0.25) and close(o2["cache_write"], 3.125), o2
    ov = find(offers, "m-override", "g1")
    assert close(ov["group_ratio"], 0.75) and close(ov["input"], 1.5) and close(ov["output"], 3.0) and ov["cache_read"] is None, ov
    assert "模型专属倍率" in ov["flags"]
    assert close(find(offers, "m-override", "g2")["group_ratio"], 0.5)
    no_cache = find(offers, "m-nocache", "g1")
    assert close(no_cache["input"], 4.0) and close(no_cache["output"], 8.0) and no_cache["cache_read"] is None
    print("PASS NewAPI ratio -> USD/1M, cache/completion, group override, excluded expr/per-call")

    res_sub = server.pricing_sub2api(sst)
    sub_offers = res_sub["offers"]
    assert len(sub_offers) == 3, sub_offers
    assert res_sub["models_count"] == 7 and res_sub["group_count"] == 6, res_sub
    assert res_sub["excluded"] == {"image": 1, "subscription_group": 1, "per_request": 1, "non_usd": 1}, res_sub["excluded"]
    ms = find(sub_offers, "m-sub", "Standard")
    assert close(ms["input"], 0.5) and close(ms["output"], 2.5) and close(ms["cache_read"], 0.05) and close(ms["cache_write"], 0.625), ms
    assert close(ms["base_input"], 10.0) and close(ms["group_ratio"], 0.05), ms
    assert close(ms["official_input"], 10.0) and close(ms["official_output"], 50.0), ms
    assert ms["tiers_count"] == 2 and ms["has_tiers"] and ms["time_variable"], ms
    assert "长上下文 2 档" in ms["flags"] and "分时/高峰倍率" in ms["flags"], ms
    mo = find(sub_offers, "m-other", "Other")
    assert close(mo["input"], 0.4) and close(mo["output"], 2.0) and mo["cache_read"] is None and not mo["has_tiers"] and not mo["time_variable"], mo
    mu = find(sub_offers, "m-user", "UserRate")
    assert close(mu["group_ratio"], 0.1) and close(mu["input"], 1.0) and close(mu["output"], 5.0), mu
    assert "用户专属倍率" in mu["flags"]
    assert ms["group_id"] == 1 and mo["group_id"] == 3 and mu["group_id"] == 4, (ms.get("group_id"), mo.get("group_id"), mu.get("group_id"))
    assert all(o["model"] != "m-subonly" for o in sub_offers)
    print("PASS Sub2API Base x user/group rate, flags, subscriptions/images/per-request/non-USD excluded")

    assert server.sync_station_prices(new_sid, now=real_now) is True
    assert server.sync_station_prices(sub_sid, now=real_now) is True
    payload = server.prices_payload()
    assert payload["poll_seconds"] == 1800 and payload["unit"] == "USD / 1M tokens"
    pn = next(s for s in payload["stations"] if s["id"] == new_sid)
    ps = next(s for s in payload["stations"] if s["id"] == sub_sid)
    assert pn["latest_status"] == "ok" and pn["offers_count"] == 5 and len(pn["offers"]) == 5, pn
    assert pn["source"] == "newapi_pricing" and pn["excluded"]["special_expr"] == 1
    assert ps["latest_status"] == "ok" and ps["offers_count"] == 3 and ps["source"] == "sub2api_model_plaza"
    assert pn["latest_ts"] == real_now and pn["latest_ok_ts"] == real_now
    print("PASS price snapshot, excluded counters and prices API payload")

    # Sub2API model plaza disabled -> unavailable, no stale offers exposed.
    STATE["plaza_404"] = True
    assert server.sync_station_prices(sub_sid, now=real_now + 60) is False
    ps2 = next(s for s in server.prices_payload()["stations"] if s["id"] == sub_sid)
    assert ps2["latest_status"] == "unavailable" and "Model Plaza" in ps2["error"], ps2
    assert ps2["offers"] == [] and ps2["latest_ok_ts"] == real_now, ps2
    STATE["plaza_404"] = False
    assert server.sync_station_prices(sub_sid, now=real_now + 120) is True
    ps3 = next(s for s in server.prices_payload()["stations"] if s["id"] == sub_sid)
    assert ps3["latest_status"] == "ok" and len(ps3["offers"]) == 3
    print("PASS Model Plaza 404 -> unavailable with clear error and old baseline timestamp")

    # 401 pricing error -> error status, no stale offers.
    STATE["revoke"] = True
    assert server.sync_station_prices(new_sid, now=real_now + 180) is False
    pn2 = next(s for s in server.prices_payload()["stations"] if s["id"] == new_sid)
    assert pn2["latest_status"] == "error" and pn2["offers"] == [] and pn2["error"], pn2
    STATE["revoke"] = False
    assert server.sync_station_prices(new_sid, now=real_now + 240) is True
    print("PASS 401 pricing error surfaces, does not expose stale offers")

    # Per-station monitor switch halts both rate & model price collection.
    c = server.db()
    c.execute("UPDATE stations SET rate_enabled=0 WHERE id=?", (sub_sid,))
    c.commit()
    count_before = c.execute("SELECT COUNT(*) n FROM price_snapshots WHERE station_id=?", (sub_sid,)).fetchone()["n"]
    c.close()
    assert server.sync_station_prices(sub_sid, now=real_now + 300) is False
    c = server.db()
    count_after = c.execute("SELECT COUNT(*) n FROM price_snapshots WHERE station_id=?", (sub_sid,)).fetchone()["n"]
    c.close()
    assert count_before == count_after
    payload_off = server.prices_payload()
    ps_off = next(s for s in payload_off["stations"] if s["id"] == sub_sid)
    assert ps_off["rate_enabled"] is False
    print("PASS station monitor switch skips model price collection")

    up.shutdown()
    print("ALL MODEL PRICE TESTS PASSED")


if __name__ == "__main__":
    try:
        main()
    finally:
        shutil.rmtree(DATA_DIR, ignore_errors=True)
