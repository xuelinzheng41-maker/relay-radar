#!/usr/bin/env python3
"""Relay Radar — one page to see balances of your AI relay stations.

Stdlib-only Python 3.10+ service. SQLite stores stations, encrypted-at-rest-not-
included tokens (file permissions are the boundary for this single-user MVP),
sessions and balance samples.
"""
from __future__ import annotations

import hmac
import csv
import io
import json
import mimetypes
import os
import queue
import re
import secrets
import socket
import sqlite3
import sys
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse, parse_qs, quote

APP_DIR = Path(__file__).resolve().parent
STATIC_DIR = APP_DIR / "static"
DATA_DIR = Path(os.environ.get("RELAY_RADAR_DATA_DIR", str(APP_DIR / "data")))
DB_PATH = DATA_DIR / "relay_radar.db"
HOST = os.environ.get("RELAY_RADAR_HOST", "0.0.0.0")
PORT = int(os.environ.get("RELAY_RADAR_PORT", "18700"))
PANEL_PASSWORD = os.environ.get("RELAY_RADAR_PASSWORD", "")
POLL_SECONDS = max(60, int(os.environ.get("RELAY_RADAR_POLL_SECONDS", "300")))
PROXY = os.environ.get("RELAY_RADAR_PROXY", "http://127.0.0.1:7890").strip()
WB_CONFIG = Path(os.environ.get("RELAY_RADAR_WB_CONFIG", "/opt/workbuddy2api-panel/config.json"))
WB_URL = os.environ.get("RELAY_RADAR_WB_URL", "http://127.0.0.1:7863").rstrip("/")
QODER_ACCOUNTS_DIR = Path(os.environ.get("RELAY_RADAR_QODER_ACCOUNTS", "/opt/qoder2api-hub/accounts"))
QODER_PING = os.environ.get("RELAY_RADAR_QODER_PING", "http://127.0.0.1:8790/ping")
ZCODE_ROOT = Path(os.environ.get("RELAY_RADAR_ZCODE_ROOT", "/opt/zcode2api"))
ZCODE_URL = os.environ.get("RELAY_RADAR_ZCODE_URL", "http://127.0.0.1:6789").rstrip("/")
TRAE_ROOT = Path(os.environ.get("RELAY_RADAR_TRAE_ROOT", "/opt/trae2api-hub"))
TRAE_URL = os.environ.get("RELAY_RADAR_TRAE_URL", "http://127.0.0.1:8791").rstrip("/")
SESSION_TTL = 14 * 24 * 3600
ALERT_COOLDOWN_SECONDS = max(0, int(os.environ.get("RELAY_RADAR_ALERT_COOLDOWN_SECONDS", "3600")))
ALERT_MAX_ATTEMPTS = 3
ALERT_RETRY_BASE_SECONDS = max(0.0, float(os.environ.get("RELAY_RADAR_ALERT_RETRY_BASE_SECONDS", "0.5")))
EXTERNAL_HTTP_ATTEMPTS = max(1, int(os.environ.get("RELAY_RADAR_NET_RETRIES", "3")))
EXTERNAL_HTTP_BACKOFF_SECONDS = max(0.0, float(os.environ.get("RELAY_RADAR_NET_RETRY_BASE", "0.8")))
HEALTH_FAIL_THRESHOLD = max(1, int(os.environ.get("RELAY_RADAR_HEALTH_FAIL_THRESHOLD", "2")))
FORECAST_WINDOW_SECONDS = 86400
FORECAST_MIN_SPAN_SECONDS = max(600, int(os.environ.get("RELAY_RADAR_FORECAST_MIN_SECONDS", "3600")))
FORECAST_ALERT_MIN_SPAN_SECONDS = max(
    FORECAST_MIN_SPAN_SECONDS,
    int(os.environ.get("RELAY_RADAR_FORECAST_ALERT_MIN_SECONDS", "7200")),
)
FORECAST_TOPUP_OBSERVE_SECONDS = max(
    FORECAST_ALERT_MIN_SPAN_SECONDS,
    int(os.environ.get("RELAY_RADAR_FORECAST_TOPUP_OBSERVE_SECONDS", "7200")),
)
FORECAST_TOPUP_MIN_SPAN_SECONDS = max(
    120,
    int(os.environ.get("RELAY_RADAR_FORECAST_TOPUP_MIN_SECONDS", "600")),
)
SAMPLE_RETENTION_DAYS = max(7, int(os.environ.get("RELAY_RADAR_SAMPLE_RETENTION_DAYS", "90")))
SAMPLE_MAX_PER_STATION = max(5000, int(os.environ.get("RELAY_RADAR_SAMPLE_MAX_PER_STATION", "60000")))
DEFAULT_DAYS_THRESHOLD = 3.0
RANGE_SECONDS = {"24h": 86400, "7d": 7 * 86400, "30d": 30 * 86400}
RANGE_LABELS = {"24h": "24 小时", "7d": "7 天", "30d": "30 天"}
MAX_CHART_POINTS = 360
SPIKE_MULTIPLIER = max(1.01, float(os.environ.get("RELAY_RADAR_SPIKE_MULTIPLIER", "3")))
SPIKE_MIN_BALANCE_FRACTION = min(1.0, max(0.0, float(os.environ.get("RELAY_RADAR_SPIKE_MIN_BALANCE_FRACTION", "0.05"))))
SPIKE_BASELINE_DAYS = max(1, int(os.environ.get("RELAY_RADAR_SPIKE_BASELINE_DAYS", "7")))
SPIKE_MIN_BASELINE_HOURS = min(
    SPIKE_BASELINE_DAYS * 24,
    max(6, int(os.environ.get("RELAY_RADAR_SPIKE_MIN_BASELINE_HOURS", "24"))),
)
SPIKE_COOLDOWN_SECONDS = max(0, int(os.environ.get("RELAY_RADAR_SPIKE_COOLDOWN_SECONDS", "3600")))
RATE_POLL_SECONDS = max(60, int(os.environ.get("RELAY_RADAR_RATE_POLL_SECONDS", "1800")))
RATE_RETENTION_DAYS = 90
PRICE_POLL_SECONDS = max(60, int(os.environ.get("RELAY_RADAR_PRICE_POLL_SECONDS", "1800")))
PRICE_RETENTION_DAYS = 90
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36")
REFRESH_LOCK = threading.Lock()
RATE_LOCK = threading.Lock()
PRICE_LOCK = threading.Lock()
STOP = threading.Event()
ALERT_QUEUE: "queue.Queue[dict]" = queue.Queue()


# --------------------------------------------------------------------------
# storage
# --------------------------------------------------------------------------

SEEDS = [
    # adapter, module, name, base_url, unit, sort, low_threshold
    ("bearlab", "external", "BearLab", "https://bearlab.ai", "¥", 10, None),
    ("tokenfree", "external", "TokenFree", "https://tokenfree.dev", "$", 20, None),
    ("workbuddy", "selfhosted", "WorkBuddy2API", "http://127.0.0.1:7863", "积分", 30, None),
    ("qoder", "selfhosted", "Qoder2API", "http://127.0.0.1:8790", "积分", 40, None),
    # ZCode quota is a per-day token allowance that resets at midnight, so the floor is
    # roughly two accounts' daily grant (~8M tokens each), not one day of spend.
    ("zcode", "selfhosted", "ZCode2API", "http://127.0.0.1:6789", "Token", 45, 16000000.0),
    ("trae", "selfhosted", "Trae2API", "http://127.0.0.1:8791", "积分", 46, 1000.0),
]

BUILTIN_ADAPTERS = {"bearlab", "tokenfree", "workbuddy", "qoder", "zcode", "trae"}
TOKEN_ADAPTERS = {"bearlab", "tokenfree", "newapi", "sub2api"}
GENERIC_ADAPTERS = ("newapi", "sub2api")

STATIONS_DDL = """
CREATE TABLE IF NOT EXISTS stations (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  adapter TEXT NOT NULL,
  module TEXT NOT NULL,
  name TEXT NOT NULL,
  base_url TEXT NOT NULL DEFAULT '',
  token TEXT NOT NULL DEFAULT '',
  refresh_token TEXT NOT NULL DEFAULT '',
  unit TEXT NOT NULL DEFAULT '',
  low_threshold REAL,
  days_threshold REAL DEFAULT 3,
  spike_enabled INTEGER NOT NULL DEFAULT 1,
  rate_enabled INTEGER NOT NULL DEFAULT 1,
  enabled INTEGER NOT NULL DEFAULT 1,
  sort INTEGER NOT NULL DEFAULT 0,
  builtin INTEGER NOT NULL DEFAULT 0,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL
)
"""

SCHEMA = STATIONS_DDL + """;
CREATE TABLE IF NOT EXISTS samples (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  station_id INTEGER NOT NULL,
  ts INTEGER NOT NULL,
  ok INTEGER NOT NULL,
  balance REAL,
  detail TEXT,
  error TEXT,
  error_kind TEXT
);
CREATE INDEX IF NOT EXISTS idx_samples_station_id ON samples(station_id, id DESC);
CREATE INDEX IF NOT EXISTS idx_samples_station_ts ON samples(station_id, ts);
CREATE TABLE IF NOT EXISTS sessions (
  token TEXT PRIMARY KEY,
  created_at INTEGER NOT NULL,
  expires_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS alert_channels (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  name TEXT NOT NULL,
  kind TEXT NOT NULL,
  config TEXT NOT NULL,
  enabled INTEGER NOT NULL DEFAULT 1,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS alert_state (
  station_id INTEGER NOT NULL,
  channel_id INTEGER NOT NULL,
  scope TEXT NOT NULL DEFAULT 'balance',
  state TEXT NOT NULL DEFAULT 'ok',
  last_notified_at INTEGER,
  updated_at INTEGER NOT NULL,
  PRIMARY KEY (station_id, channel_id, scope)
);
CREATE TABLE IF NOT EXISTS alert_logs (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  ts INTEGER NOT NULL,
  channel_id INTEGER,
  channel_name TEXT NOT NULL,
  channel_kind TEXT NOT NULL,
  event TEXT NOT NULL,
  station_id INTEGER,
  station_name TEXT,
  title TEXT,
  ok INTEGER NOT NULL,
  attempts INTEGER NOT NULL DEFAULT 1,
  error TEXT
);
CREATE INDEX IF NOT EXISTS idx_alert_logs_id ON alert_logs(id DESC);
CREATE TABLE IF NOT EXISTS rate_snapshots (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  station_id INTEGER NOT NULL,
  ts INTEGER NOT NULL,
  ok INTEGER NOT NULL,
  groups_json TEXT,
  groups_count INTEGER NOT NULL DEFAULT 0,
  error TEXT
);
CREATE INDEX IF NOT EXISTS idx_rate_snapshots_station ON rate_snapshots(station_id, id DESC);
CREATE TABLE IF NOT EXISTS rate_changes (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  station_id INTEGER NOT NULL,
  ts INTEGER NOT NULL,
  group_name TEXT NOT NULL,
  change TEXT NOT NULL,
  old_ratio REAL,
  new_ratio REAL,
  old_text TEXT,
  new_text TEXT
);
CREATE INDEX IF NOT EXISTS idx_rate_changes_station ON rate_changes(station_id, id DESC);
CREATE TABLE IF NOT EXISTS price_snapshots (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  station_id INTEGER NOT NULL,
  ts INTEGER NOT NULL,
  status TEXT NOT NULL,
  source TEXT,
  currency TEXT,
  offers_json TEXT,
  models_count INTEGER NOT NULL DEFAULT 0,
  offers_count INTEGER NOT NULL DEFAULT 0,
  excluded_json TEXT,
  error TEXT
);
CREATE INDEX IF NOT EXISTS idx_price_snapshots_station ON price_snapshots(station_id, id DESC);
"""


def db() -> sqlite3.Connection:
    conn = sqlite3.connect(str(DB_PATH), timeout=20)
    conn.row_factory = sqlite3.Row
    return conn


def init_db() -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(DATA_DIR, 0o700)
    except OSError:
        pass
    conn = db()
    conn.executescript(SCHEMA)
    # v0.1 had `adapter UNIQUE` (one row per adapter). Generic NewAPI/Sub2API
    # stations need many rows per adapter, so rebuild once and add `builtin`.
    cols = [r[1] for r in conn.execute("PRAGMA table_info(stations)").fetchall()]
    if "builtin" not in cols:
        old_rows = [dict(r) for r in conn.execute("SELECT * FROM stations").fetchall()]
        conn.executescript(
            """
            BEGIN;
            ALTER TABLE stations RENAME TO stations_legacy;
            """ + STATIONS_DDL + """;
            INSERT INTO stations(id,adapter,module,name,base_url,token,refresh_token,unit,
                                 low_threshold,enabled,sort,builtin,created_at,updated_at)
            SELECT id,adapter,module,name,base_url,token,refresh_token,unit,
                   low_threshold,enabled,sort,0,created_at,updated_at FROM stations_legacy;
            DROP TABLE stations_legacy;
            COMMIT;
            """
        )
        conn.execute("DELETE FROM sqlite_sequence WHERE name='stations_legacy'")
        for row in old_rows:
            if row["adapter"] in BUILTIN_ADAPTERS:
                conn.execute("UPDATE stations SET builtin=1 WHERE id=?", (row["id"],))
        conn.commit()
    conn.execute(
        "UPDATE stations SET builtin=1 WHERE builtin=0 AND adapter IN (%s)" %
        ",".join("?" for _ in BUILTIN_ADAPTERS),
        tuple(sorted(BUILTIN_ADAPTERS)),
    )
    # v0.4: optional forecast-based alert threshold (days of remaining balance).
    scols = [r[1] for r in conn.execute("PRAGMA table_info(stations)").fetchall()]
    if "days_threshold" not in scols:
        conn.execute("ALTER TABLE stations ADD COLUMN days_threshold REAL DEFAULT 3")
        conn.commit()
    if "spike_enabled" not in scols:
        conn.execute("ALTER TABLE stations ADD COLUMN spike_enabled INTEGER NOT NULL DEFAULT 1")
        conn.commit()
    if "rate_enabled" not in scols:
        conn.execute("ALTER TABLE stations ADD COLUMN rate_enabled INTEGER NOT NULL DEFAULT 1")
        conn.commit()
    # v0.2 alert_state had one state per (station, channel) for balance alerts.
    # v0.3 adds independent health/collection states, keyed by scope.
    ast_cols = [r[1] for r in conn.execute("PRAGMA table_info(alert_state)").fetchall()]
    if ast_cols and "scope" not in ast_cols:
        conn.executescript(
            """
            BEGIN;
            ALTER TABLE alert_state RENAME TO alert_state_legacy;
            CREATE TABLE alert_state (
              station_id INTEGER NOT NULL,
              channel_id INTEGER NOT NULL,
              scope TEXT NOT NULL DEFAULT 'balance',
              state TEXT NOT NULL DEFAULT 'ok',
              last_notified_at INTEGER,
              updated_at INTEGER NOT NULL,
              PRIMARY KEY (station_id, channel_id, scope)
            );
            INSERT INTO alert_state(station_id,channel_id,scope,state,last_notified_at,updated_at)
            SELECT station_id,channel_id,'balance',state,last_notified_at,updated_at
            FROM alert_state_legacy;
            DROP TABLE alert_state_legacy;
            COMMIT;
            """
        )
        conn.commit()
    now = int(time.time())
    for adapter, module, name, base_url, unit, sort, threshold in SEEDS:
        exists = conn.execute(
            "SELECT 1 FROM stations WHERE adapter=? AND builtin=1", (adapter,)
        ).fetchone()
        if not exists:
            conn.execute(
                "INSERT INTO stations(adapter,module,name,base_url,unit,low_threshold,sort,builtin,"
                "created_at,updated_at) VALUES(?,?,?,?,?,?,?,1,?,?)",
                (adapter, module, name, base_url, unit, threshold, sort, now, now),
            )
    conn.execute(
        "UPDATE stations SET rate_enabled=0 WHERE adapter NOT IN ('bearlab','tokenfree','newapi','sub2api')"
    )
    conn.commit()
    conn.close()
    try:
        os.chmod(DB_PATH, 0o600)
    except OSError:
        pass


def station_by_id(conn: sqlite3.Connection, sid: int):
    return conn.execute("SELECT * FROM stations WHERE id=?", (sid,)).fetchone()


def station_by_adapter(conn: sqlite3.Connection, adapter: str):
    return conn.execute("SELECT * FROM stations WHERE adapter=? ORDER BY builtin DESC,id LIMIT 1", (adapter,)).fetchone()


# --------------------------------------------------------------------------
# parsing helpers
# --------------------------------------------------------------------------

class AdapterError(Exception):
    def __init__(self, message: str, kind: str = "error", status: int | None = None):
        super().__init__(message)
        self.kind = kind
        self.status = status


def _norm_key(k: str) -> str:
    return re.sub(r"[^a-z0-9]", "", str(k).lower())


def _parse_number(v):
    if isinstance(v, bool) or v is None:
        return None
    if isinstance(v, (int, float)):
        return float(v)
    if isinstance(v, str):
        s = v.strip().replace(",", "")
        m = re.fullmatch(r"(?:[$¥￥]\s*)?(-?\d+(?:\.\d+)?)\s*(?:USD|usd|元|人民币|积分|点)?", s)
        if m:
            return float(m.group(1))
    return None


def _find_number(obj, candidates, max_depth=5):
    """Return (number, dotted_path) for the first matching key in priority order."""
    targets = [_norm_key(k) for k in candidates]
    found = {}
    def walk(o, path, depth):
        if depth > max_depth:
            return
        if isinstance(o, dict):
            for k, v in o.items():
                nk = _norm_key(k)
                if nk in targets and nk not in found:
                    n = _parse_number(v)
                    if n is not None:
                        found[nk] = (n, ".".join(str(x) for x in path + [k]))
                if isinstance(v, (dict, list)):
                    walk(v, path + [k], depth + 1)
        elif isinstance(o, list):
            for i, v in enumerate(o[:20]):
                if isinstance(v, (dict, list)):
                    walk(v, path + [i], depth + 1)
    walk(obj, [], 0)
    for t in targets:
        if t in found:
            return found[t]
    return None


def _unwrap(obj):
    """Pull the most meaningful payload out of common API envelopes."""
    if isinstance(obj, dict):
        for key in ("data", "result", "payload"):
            v = obj.get(key)
            if isinstance(v, (dict, list)):
                return v
    return obj


def _top_keys(obj):
    if isinstance(obj, dict):
        return ", ".join(str(k) for k in list(obj.keys())[:12])
    return type(obj).__name__


# --------------------------------------------------------------------------
# network
# --------------------------------------------------------------------------

def _opener(use_proxy: bool):
    if use_proxy and PROXY:
        handler = urllib.request.ProxyHandler({"http": PROXY, "https": PROXY})
    else:
        handler = urllib.request.ProxyHandler({})
    return urllib.request.build_opener(handler)


def _http_json_once(url: str, token: str | None = None, *, use_proxy: bool = False,
                    timeout: float = 20, method: str = "GET", body=None,
                    extra_headers: dict | None = None):
    headers = {
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
        "User-Agent": UA,
    }
    if token:
        headers["Authorization"] = "Bearer " + token
    if extra_headers:
        headers.update(extra_headers)
    data = None
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with _opener(use_proxy).open(req, timeout=timeout) as resp:
            raw = resp.read(5 * 1024 * 1024)
            charset = resp.headers.get_content_charset() or "utf-8"
            text = raw.decode(charset, "replace")
    except urllib.error.HTTPError as e:
        try:
            err_body = e.read(1000).decode("utf-8", "replace")
        except Exception:
            err_body = ""
        status = e.code
        kind = "auth" if status in (401, 403) else "rate" if status == 429 else "error"
        msg = {
            "auth": "登录已失效或 Token 无效（HTTP %d），请重新填写 Token" % status,
            "rate": "站点限流（HTTP 429），稍后再试",
            "error": "站点请求失败（HTTP %d）" % status,
        }[kind]
        raise AdapterError(msg, kind, status) from None
    except (urllib.error.URLError, socket.timeout, TimeoutError) as e:
        reason = getattr(e, "reason", e)
        raise AdapterError("网络请求失败：%s" % str(reason)[:160], "network") from None
    except Exception as e:
        raise AdapterError("请求异常：%s" % type(e).__name__, "network") from None
    try:
        return json.loads(text)
    except Exception:
        raise AdapterError("站点返回的不是 JSON（前 120 字符：%s）" % text[:120].replace("\n", " "), "parse") from None


def http_json(url: str, token: str | None = None, *, use_proxy: bool = False,
              timeout: float = 20, method: str = "GET", body=None,
              extra_headers: dict | None = None, retries: int | None = None):
    """JSON GET helper with short exponential retry for proxied reads.

    The sing-box urltest group occasionally keeps a failing node for a few
    seconds; one reset/timeout should not turn the station card red.
    Non-GET requests (e.g. refresh-token POST) are not retried here.
    """
    attempts = retries
    if attempts is None:
        attempts = EXTERNAL_HTTP_ATTEMPTS if (use_proxy and method.upper() == "GET") else 1
    attempts = max(1, int(attempts))
    last_err = None
    for attempt in range(attempts):
        try:
            return _http_json_once(url, token, use_proxy=use_proxy, timeout=timeout,
                                   method=method, body=body, extra_headers=extra_headers)
        except AdapterError as e:
            if e.kind != "network" or attempt >= attempts - 1:
                raise
            last_err = e
            delay = EXTERNAL_HTTP_BACKOFF_SECONDS * (2 ** attempt)
            print("[net-retry] attempt %d/%d failed (%s); retry in %.1fs" %
                  (attempt + 1, attempts, str(e)[:90], delay), flush=True)
            if delay > 0:
                time.sleep(delay)
    raise last_err if last_err else AdapterError("网络请求失败", "network")


def _clean_token(value: str) -> str:
    v = (value or "").strip()
    if v.lower().startswith("bearer "):
        v = v[7:].strip()
    return v


# --------------------------------------------------------------------------
# collectors
# --------------------------------------------------------------------------

BALANCE_KEYS = [
    "balance", "available_balance", "availableBalance", "remaining_balance",
    "remainingBalance", "wallet_balance", "walletBalance", "remaining_credit",
    "remainingCredit", "credit", "credits", "remaining", "remaining_quota",
]


def normalize_site_url(raw, adapter: str = "") -> str:
    u = str(raw or "").strip().rstrip("/")
    p = urlparse(u)
    if p.scheme not in ("http", "https") or not p.netloc:
        raise AdapterError("站点地址需以 http:// 或 https:// 开头", "input")
    if adapter == "sub2api" and u.endswith("/api/v1"):
        u = u[:-7].rstrip("/")
    return u


def _newapi_currency(quota: float, cfg: dict):
    """Mirror a NewAPI-style frontend's quota -> displayed money conversion."""
    if not isinstance(cfg, dict):
        cfg = {}
    qpu = _parse_number(cfg.get("quota_per_unit")) or 500000.0
    dtype = str(cfg.get("quota_display_type") or "USD").upper()
    usd_rate = _parse_number(cfg.get("usd_exchange_rate")) or 1.0
    rate = usd_rate
    if dtype == "CNY":
        balance, display_unit = quota / qpu * usd_rate, "¥"
    elif dtype == "CUSTOM":
        rate = _parse_number(cfg.get("custom_currency_exchange_rate")) or 1.0
        balance = quota / qpu * rate
        display_unit = str(cfg.get("custom_currency_symbol") or "¤").strip()[:8] or "¤"
    elif dtype == "TOKENS":
        balance, display_unit = quota, "Tokens"
    else:
        balance, display_unit = quota / qpu, "$"
    return balance, display_unit, {
        "raw_quota": quota, "quota_per_unit": qpu, "display_type": dtype,
        "display_unit": display_unit, "exchange_rate": rate,
    }


def collect_bearlab(st):
    token = _clean_token(st["token"])
    if not token:
        raise AdapterError("尚未绑定 Access Token", "unbound")
    base = normalize_site_url(st["base_url"] or "https://bearlab.ai")
    headers = {"Referer": base + "/"}
    # Preferred endpoint: the dedicated balance endpoint used by BearLab's own UI.
    data = http_json(base + "/api/user/self/balance", token, use_proxy=True, extra_headers=headers)
    payload = _unwrap(data)
    quota = None
    path = ""
    if isinstance(payload, dict):
        for key in ("quota", "balance"):
            if key in payload:
                n = _parse_number(payload.get(key))
                if n is not None:
                    quota, path = n, "data." + key
                    break
    if quota is None:
        found = _find_number(data, BALANCE_KEYS + ["quota"])
        if found:
            quota, path = found
    if quota is None:
        raise AdapterError("接口已连通，但未识别余额字段（顶层字段：%s）" % _top_keys(payload), "parse")

    status = http_json(base + "/api/status", None, use_proxy=True, timeout=15,
                       extra_headers={"Referer": base + "/"})
    balance, display_unit, meta = _newapi_currency(quota, _unwrap(status))
    detail = {"source": "balance", "field": path}
    detail.update(meta)
    return balance, detail, display_unit


def _sub2api_refresh(st):
    """Use a Sub2API-style refresh_token to obtain a fresh access token."""
    rt = _clean_token(st["refresh_token"])
    if not rt:
        return None
    base = normalize_site_url(st["base_url"] or "https://tokenfree.dev", "sub2api")
    try:
        resp = http_json(base + "/api/v1/auth/refresh", None, use_proxy=True, method="POST",
                         body={"refresh_token": rt})
    except AdapterError:
        return None
    data = resp.get("data") if isinstance(resp, dict) else None
    if not isinstance(data, dict):
        return None
    at = data.get("access_token")
    if not at:
        return None
    new_rt = data.get("refresh_token") or rt
    conn = db()
    conn.execute("UPDATE stations SET token=?, refresh_token=?, updated_at=? WHERE id=?",
                 (at, new_rt, int(time.time()), st["id"]))
    conn.commit()
    conn.close()
    return at


def _sub2api_get(st, path: str, timeout: float = 20):
    """GET a Sub2API endpoint, transparently refreshing an expired access token once."""
    token = _clean_token(st["token"])
    if not token:
        raise AdapterError("尚未绑定 Access Token", "unbound")
    base = normalize_site_url(st["base_url"] or "https://tokenfree.dev", "sub2api")
    url = base + path
    try:
        return http_json(url, token, use_proxy=True, timeout=timeout,
                         extra_headers={"Referer": base + "/dashboard"})
    except AdapterError as e:
        if e.kind == "auth" and _clean_token(st["refresh_token"]):
            new_tok = _sub2api_refresh(st)
            if new_tok:
                return http_json(url, new_tok, use_proxy=True, timeout=timeout,
                                 extra_headers={"Referer": base + "/dashboard"})
            else:
                raise
        else:
            raise


def _sub2api_collect(st):
    data = _sub2api_get(st, "/api/v1/auth/me")
    payload = _unwrap(data)
    balance = _parse_number(payload.get("balance")) if isinstance(payload, dict) else None
    if balance is None:
        raise AdapterError("接口已连通，但未识别账户余额字段（顶层字段：%s）" % _top_keys(payload), "parse")
    return balance, {"source": "auth_me", "field": "data.balance"}


def collect_tokenfree(st):
    balance, detail = _sub2api_collect(st)
    base = normalize_site_url(st["base_url"] or "https://tokenfree.dev", "sub2api")
    token = _clean_token(st["token"])
    points = None
    if token:
        try:
            pts = _sub2api_get(st, "/lotteryd/v1/me/points", timeout=15)
            pts_payload = _unwrap(pts)
            if isinstance(pts_payload, dict):
                points = _parse_number(pts_payload.get("balance"))
        except AdapterError:
            points = None
    detail["points"] = points
    return balance, detail


def _newapi_auth_headers(raw_token) -> tuple[dict, str]:
    raw = str(raw_token or "").strip()
    if not raw:
        raise AdapterError("尚未绑定 Access Token", "unbound")
    if raw.startswith("{"):
        try:
            cred = json.loads(raw)
        except Exception:
            raise AdapterError("NewAPI Cookie 凭据 JSON 解析失败", "auth")
        if not isinstance(cred, dict) or not str(cred.get("cookie") or "").strip():
            raise AdapterError("NewAPI Cookie 凭据缺少 cookie", "auth")
        cookie = str(cred["cookie"]).strip()
        uid = cred.get("user_id", cred.get("userId", cred.get("uid")))
        if any(c in cookie for c in "\r\n"):
            raise AdapterError("NewAPI Cookie 格式无效", "auth")
        if uid in (None, ""):
            raise AdapterError("NewAPI Cookie 凭据缺少 user_id（请用登录助手重新读取）", "auth")
        return {"Cookie": cookie, "New-Api-User": str(uid).strip()}, "cookie"
    token = _clean_token(raw)
    if not token:
        raise AdapterError("尚未绑定 Access Token", "unbound")
    return {"Authorization": "Bearer " + token}, "bearer"


def collect_newapi(st):
    """Generic NewAPI-style station using a Bearer access token.

    Reads `/api/status` for quota_per_unit + display currency, then
    `/api/user/self` for `quota`. Unlike Upstream Hub, this mirrors CNY
    and custom-currency display so amounts match the site.
    """
    base = normalize_site_url(st["base_url"], "newapi")
    headers = {"Referer": base + "/"}
    status = http_json(base + "/api/status", None, use_proxy=True, timeout=15, extra_headers=headers)
    # NewAPI-family stations accept either a Bearer access token, or a browser
    # session credential JSON: {"cookie":"...", "user_id":"..."} (the format
    # produced by Relay Radar Login Helper for cookie-authenticated deployments).
    auth_headers, auth_mode = _newapi_auth_headers(st["token"])
    self_resp = http_json(base + "/api/user/self", None, use_proxy=True,
                          extra_headers={**headers, **auth_headers})
    if isinstance(self_resp, dict) and self_resp.get("success") is False:
        raise AdapterError("账户接口返回失败：%s" % str(self_resp.get("message") or "未知错误")[:160], "error")
    payload = _unwrap(self_resp)
    quota = _parse_number(payload.get("quota")) if isinstance(payload, dict) else None
    if quota is None:
        found = _find_number(self_resp, BALANCE_KEYS + ["quota", "used_quota"])
        if found:
            quota = found[0]
    if quota is None:
        raise AdapterError("接口已连通，但未识别余额字段（顶层字段：%s）" % _top_keys(payload), "parse")
    balance, display_unit, meta = _newapi_currency(quota, _unwrap(status))
    detail = {"source": "self", "field": "data.quota", "auth": auth_mode}
    detail.update(meta)
    return balance, detail, display_unit


def collect_sub2api(st):
    """Generic Sub2API-style station using a Bearer access_token."""
    balance, detail = _sub2api_collect(st)
    return balance, detail, "$"


def _normalize_ratio(raw) -> tuple[float | None, str]:
    num = _parse_number(raw)
    if num is not None:
        return num, format(num, ".8g")
    if raw is None:
        return None, "—"
    txt = str(raw).strip()[:32]
    return None, txt or "—"


def _parse_group_list(items) -> list[dict]:
    if isinstance(items, dict):
        items = list(items.values())
    if not isinstance(items, list):
        return []
    groups = []
    seen = set()
    for it in items:
        if not isinstance(it, dict):
            continue
        name = it.get("name") or it.get("group_name") or it.get("title")
        if not name:
            continue
        name = str(name).strip()
        if not name or name in seen:
            continue
        raw = it.get("rate_multiplier", it.get("rateMultiplier"))
        if raw is None and "ratio" in it:
            raw = it.get("ratio")
        ratio, text = _normalize_ratio(raw)
        groups.append({
            "name": name[:120], "ratio": ratio, "ratio_text": text,
            "description": str(it.get("description") or it.get("desc") or "")[:240],
            "platform": str(it.get("platform") or "")[:24],
        })
        seen.add(name)
    groups.sort(key=lambda g: g["name"])
    return groups


def rates_newapi(st) -> tuple[list[dict], dict]:
    """Read NewAPI-style user group multipliers (`/api/user/self/groups`)."""
    base = normalize_site_url(st["base_url"], "newapi")
    auth, mode = _newapi_auth_headers(st["token"])
    resp = http_json(base + "/api/user/self/groups", None, use_proxy=True, timeout=20,
                     extra_headers={"Referer": base + "/", **auth})
    if isinstance(resp, dict) and resp.get("success") is False:
        raise AdapterError("分组接口返回失败：%s" % str(resp.get("message") or "未知错误")[:160], "error")
    payload = _unwrap(resp)
    groups = []
    if isinstance(payload, dict):
        for name, v in payload.items():
            if not isinstance(v, dict):
                continue
            raw = v.get("ratio", v.get("rate_multiplier", v.get("rateMultiplier")))
            ratio, text = _normalize_ratio(raw)
            groups.append({
                "name": str(name).strip()[:120], "ratio": ratio, "ratio_text": text,
                "description": str(v.get("desc") or v.get("description") or "")[:240],
                "platform": str(v.get("platform") or "")[:24],
            })
    elif isinstance(payload, list):
        groups = _parse_group_list(payload)
    groups = sorted([g for g in groups if g["name"]], key=lambda g: g["name"])
    if not groups:
        raise AdapterError("分组接口已连通，但没有读到分组（顶层字段：%s）" % _top_keys(payload), "parse")
    if not any(g["ratio"] is not None for g in groups):
        raise AdapterError("分组接口已连通，但未识别倍率字段（分组 %d 个）" % len(groups), "parse")
    return groups, {"source": "user_self_groups", "count": len(groups), "auth": mode}


def rates_sub2api(st) -> tuple[list[dict], dict]:
    """Read Sub2API-style available groups and their rate_multiplier."""
    data = _sub2api_get(st, "/api/v1/groups/available", timeout=20)
    payload = _unwrap(data)
    groups = _parse_group_list(payload)
    if not groups:
        raise AdapterError("分组接口已连通，但没有读到可用分组（顶层字段：%s）" % _top_keys(payload), "parse")
    if not any(g["ratio"] is not None for g in groups):
        raise AdapterError("分组接口已连通，但未识别 rate_multiplier（分组 %d 个）" % len(groups), "parse")
    return groups, {"source": "groups_available", "count": len(groups)}


RATE_COLLECTORS = {
    "bearlab": rates_newapi, "newapi": rates_newapi,
    "tokenfree": rates_sub2api, "sub2api": rates_sub2api,
}


# --------------------------------------------------------------------------
# model effective pricing (standard token offers only)
# --------------------------------------------------------------------------

NEWAPI_RATIO_USD_PER_MILLION = 2.0


def _per_million(v, default=None):
    num = _parse_number(v)
    return round(num * 1_000_000.0, 8) if num is not None else default


def _offer_base(model_name: str, platform: str, group: str, group_ratio: float,
                base_input, base_output, base_cache_read, base_cache_write,
                official_input=None, official_output=None, tiers_count=1,
                time_variable=False, flags=None, currency="USD") -> dict:
    ratio = float(group_ratio)
    def mult(v):
        return round(float(v) * ratio, 8) if v is not None else None
    return {
        "model": str(model_name)[:160], "platform": str(platform or "")[:32],
        "group": str(group)[:120], "group_ratio": round(ratio, 8),
        "currency": currency,
        "base_input": round(float(base_input), 8) if base_input is not None else None,
        "base_output": round(float(base_output), 8) if base_output is not None else None,
        "base_cache_read": round(float(base_cache_read), 8) if base_cache_read is not None else None,
        "base_cache_write": round(float(base_cache_write), 8) if base_cache_write is not None else None,
        "input": mult(base_input), "output": mult(base_output),
        "cache_read": mult(base_cache_read), "cache_write": mult(base_cache_write),
        "official_input": round(float(official_input), 8) if official_input is not None else None,
        "official_output": round(float(official_output), 8) if official_output is not None else None,
        "tiers_count": int(tiers_count), "has_tiers": int(tiers_count) > 1,
        "time_variable": bool(time_variable), "flags": list(flags or []),
    }


def pricing_newapi(st) -> dict:
    """Standard-ratio NewAPI models only; billing expressions are counted, never guessed."""
    base = normalize_site_url(st["base_url"], "newapi")
    auth, mode = _newapi_auth_headers(st["token"])
    resp = http_json(base + "/api/pricing", None, use_proxy=True, timeout=25,
                     extra_headers={"Referer": base + "/", **auth})
    if isinstance(resp, dict) and resp.get("success") is False:
        raise AdapterError("定价接口返回失败：%s" % str(resp.get("message") or "")[:140], "error")
    # Do not use _unwrap here: NewAPI keeps group_ratio/group_model_ratio beside data.
    payload = resp if isinstance(resp, dict) else {}
    data = payload.get("data") if isinstance(payload.get("data"), list) else (resp if isinstance(resp, list) else None)
    if not isinstance(data, list):
        raise AdapterError("定价接口未返回模型列表（顶层字段：%s）" % _top_keys(resp), "parse")
    if not data:
        raise AdapterError("定价接口返回的模型列表为空", "parse")
    raw_gr = payload.get("group_ratio") or {}
    group_ratio = {}
    if isinstance(raw_gr, dict):
        for g, v in raw_gr.items():
            n = _parse_number(v)
            if n is not None and n > 0:
                group_ratio[str(g)] = float(n)
    if not group_ratio:
        raise AdapterError("定价接口未识别到分组倍率 group_ratio", "parse")
    overrides = payload.get("group_model_ratio") or {}
    if not isinstance(overrides, dict):
        overrides = {}
    offers = []
    excluded = {}

    def bump(reason):
        excluded[reason] = excluded.get(reason, 0) + 1

    for m in data:
        if not isinstance(m, dict):
            continue
        name = str(m.get("model_name") or "").strip()
        if not name:
            bump("invalid_model")
            continue
        qt = m.get("quota_type")
        ratio_raw = _parse_number(m.get("model_ratio"))
        model_price = _parse_number(m.get("model_price")) or 0.0
        if qt == 1 or model_price > 0:
            bump("per_call_fixed")
            continue
        if (m.get("billing_mode") or "") == "tiered_expr" or m.get("billing_expr"):
            bump("special_expr")
            continue
        if qt != 0 or ratio_raw is None or ratio_raw <= 0:
            bump("other_billing")
            continue
        ratio = float(ratio_raw)
        completion = _parse_number(m.get("completion_ratio"))
        cache_ratio = _parse_number(m.get("cache_ratio"))
        create_ratio = _parse_number(m.get("create_cache_ratio"))
        base_input = NEWAPI_RATIO_USD_PER_MILLION * ratio
        base_output = base_input * completion if completion is not None and completion > 0 else None
        base_cache_read = base_input * cache_ratio if cache_ratio is not None and cache_ratio >= 0 else None
        base_cache_write = base_input * create_ratio if create_ratio is not None and create_ratio >= 0 else None
        added = False
        for g in (m.get("enable_groups") or []):
            if not isinstance(g, str):
                continue
            effective_ratio = group_ratio.get(g)
            override = None
            gm = overrides.get(g)
            if isinstance(gm, dict) and name in gm:
                override = _parse_number(gm.get(name))
            flags = []
            if override is not None and override > 0:
                effective_ratio = float(override)
                flags.append("模型专属倍率")
            if effective_ratio is None or effective_ratio <= 0:
                continue
            offers.append(_offer_base(
                name, "", g, effective_ratio, base_input, base_output,
                base_cache_read, base_cache_write, flags=flags,
            ))
            added = True
        if not added:
            bump("no_priced_group")
    return {
        "source": "newapi_pricing", "currency": "USD",
        "models_count": len(data), "group_count": len(group_ratio),
        "offers": offers, "excluded": excluded, "auth": mode,
    }


def pricing_sub2api(st) -> dict:
    """Sub2API Model Plaza standard token offers: base pricing x applicable group rate."""
    try:
        raw = _sub2api_get(st, "/api/v1/model-plaza", timeout=25)
    except AdapterError as e:
        if e.status == 404:
            raise AdapterError("站点未开启 Model Plaza（/api/v1/model-plaza 返回 404），无法自动读取模型价格", "unavailable", 404)
        raise
    payload = _unwrap(raw)
    groups = payload.get("groups") if isinstance(payload, dict) else None
    if not isinstance(groups, list):
        raise AdapterError("模型广场未返回 groups", "parse")
    if not groups:
        raise AdapterError("模型广场没有当前账号可见的分组", "parse")
    offers = []
    excluded = {}

    def bump(reason):
        excluded[reason] = excluded.get(reason, 0) + 1

    for g in groups:
        if not isinstance(g, dict):
            continue
        gname = str(g.get("name") or "").strip()
        rate_raw = _parse_number(g.get("rate_multiplier"))
        user_rate = _parse_number(g.get("user_rate_multiplier"))
        eff_rate = user_rate if user_rate is not None else rate_raw
        if not gname or eff_rate is None or eff_rate <= 0:
            bump("invalid_group")
            continue
        sub_type = str(g.get("subscription_type") or "standard")
        for m in (g.get("models") or []):
            if not isinstance(m, dict):
                continue
            name = str(m.get("name") or "").strip()
            p = m.get("pricing")
            if not name or not isinstance(p, dict):
                bump("missing_pricing")
                continue
            mode = str(p.get("billing_mode") or "")
            if mode != "token":
                bump("image" if mode == "image" else ("per_request" if mode == "per_request" else "non_token"))
                continue
            if sub_type != "standard":
                bump("subscription_group")
                continue
            cur = str(p.get("pricing_currency") or g.get("pricing_currency") or "USD")
            if cur.upper() != "USD":
                bump("non_usd")
                continue
            base_input = _per_million(p.get("input_price"))
            if base_input is None or base_input <= 0:
                bump("missing_price")
                continue
            base_output = _per_million(p.get("output_price"))
            base_cache_read = _per_million(p.get("cache_read_price"))
            base_cache_write = _per_million(p.get("cache_write_price"))
            off = m.get("official_pricing") if isinstance(m.get("official_pricing"), dict) else {}
            official_input = _per_million(off.get("input_price"))
            official_output = _per_million(off.get("output_price"))
            intervals = p.get("intervals")
            tiers = len(intervals) if isinstance(intervals, list) and intervals else 1
            time_var = bool(m.get("time_pricing")) or bool(g.get("peak_rate_enabled"))
            flags = []
            if tiers > 1:
                flags.append("长上下文 %d 档" % tiers)
            if time_var:
                flags.append("分时/高峰倍率")
            if user_rate is not None:
                flags.append("用户专属倍率")
            offer = _offer_base(
                name, str(m.get("platform") or ""), gname, eff_rate,
                base_input, base_output, base_cache_read, base_cache_write,
                official_input=official_input, official_output=official_output,
                tiers_count=tiers, time_variable=time_var, flags=flags, currency="USD",
            )
            offer["group_id"] = g.get("id")
            offers.append(offer)
    return {
        "source": "sub2api_model_plaza", "currency": "USD",
        "models_count": len({str(m.get("name")) for g in groups if isinstance(g, dict)
                             for m in (g.get("models") or []) if isinstance(m, dict) and m.get("name")}),
        "group_count": len(groups), "offers": offers, "excluded": excluded,
    }


PRICE_COLLECTORS = {
    "bearlab": pricing_newapi, "newapi": pricing_newapi,
    "tokenfree": pricing_sub2api, "sub2api": pricing_sub2api,
}


def collect_workbuddy(st) -> tuple[float, dict]:
    try:
        cfg = json.loads(WB_CONFIG.read_text(encoding="utf-8"))
    except Exception:
        raise AdapterError("读取不到 WorkBuddy2API 配置（%s）" % WB_CONFIG, "local")
    key = _clean_token(cfg.get("api_key") or "")
    if not key:
        raise AdapterError("WorkBuddy2API 配置里没有 api_key", "local")
    data = http_json(WB_URL + "/panel/api/overview", key, use_proxy=False, timeout=15)
    if not isinstance(data, dict) or not isinstance(data.get("accounts"), list):
        raise AdapterError("WorkBuddy2API 概览响应异常（顶层字段：%s）" % _top_keys(data), "parse")
    accounts = data["accounts"]
    enabled = [a for a in accounts if not a.get("disabled")]
    credits_enabled = sum(float(a.get("credits") or 0) for a in enabled)
    credits_all = sum(float(a.get("credits") or 0) for a in accounts)
    return credits_enabled, {
        "accounts_total": len(accounts),
        "accounts_enabled": len(enabled),
        "accounts_healthy": int(data.get("healthy") or 0),
        "accounts_disabled": int(data.get("disabled") or 0),
        "accounts_cooling": int(data.get("cooling") or 0),
        "credits_enabled": credits_enabled,
        "credits_all": credits_all,
        "version": data.get("version"),
        "last_balance_refresh": data.get("balance_refreshed_at"),
    }


def collect_qoder(st) -> tuple[float, dict]:
    if not QODER_ACCOUNTS_DIR.is_dir():
        raise AdapterError("找不到 Qoder2API 账号目录：%s" % QODER_ACCOUNTS_DIR, "local")
    accounts = []
    for p in sorted(QODER_ACCOUNTS_DIR.glob("*.json")):
        try:
            d = json.loads(p.read_text(encoding="utf-8"))
        except Exception:
            continue
        if not isinstance(d, dict) or "credits" not in d or not d.get("uid"):
            continue
        credits = d.get("credits") or {}
        if not isinstance(credits, dict):
            continue
        accounts.append(d)
    if not accounts:
        raise AdapterError("账号目录里没有找到带 credits 的账号", "local")
    enabled = [a for a in accounts if a.get("enabled", True)]
    def remain(a):
        c = a.get("credits") or {}
        return float(c.get("remain_effective") if c.get("remain_effective") is not None else c.get("remain") or 0)
    balance = sum(remain(a) for a in enabled)
    service_ok = False
    try:
        with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(QODER_PING, timeout=3) as r:
            service_ok = 200 <= r.status < 300
    except Exception:
        pass
    if not service_ok:
        raise AdapterError("Qoder2API 服务无响应（读取到账号文件，余额未更新）", "network")
    updated = max((str((a.get("credits") or {}).get("updated_iso") or "") for a in accounts), default="")
    return balance, {
        "accounts_total": len(accounts),
        "accounts_enabled": len(enabled),
        "service_ok": True,
        "credits_updated": updated or None,
    }


_ZCODE_SESSION = {"token": "", "at": 0.0}
_ZCODE_LOCK = threading.Lock()


def _zcode_admin_password() -> str:
    env_file = ZCODE_ROOT / ".env"
    try:
        text = env_file.read_text(encoding="utf-8")
    except OSError:
        raise AdapterError("读取不到 ZCode2API 配置（%s）" % env_file, "local")
    for line in text.splitlines():
        if line.strip().startswith("ZCODE2API_ADMIN_PASSWORD="):
            pw = line.split("=", 1)[1].strip().strip('"').strip("'")
            if pw:
                return pw
    raise AdapterError("ZCode2API 配置里没有管理员密码，读不到面板余额", "local")


def _zcode_token(force: bool = False) -> str:
    """Admin session for the read-only panel call; cached so polls are not logins."""
    with _ZCODE_LOCK:
        if not force and _ZCODE_SESSION["token"] and time.time() - _ZCODE_SESSION["at"] < 1800:
            return _ZCODE_SESSION["token"]
        try:
            data = http_json(ZCODE_URL + "/api/auth/login", method="POST",
                             body={"password": _zcode_admin_password()},
                             use_proxy=False, timeout=15)
        except AdapterError as e:
            if e.kind == "auth":
                raise AdapterError("ZCode2API 管理员密码不正确，读不到面板余额", "auth") from None
            raise
        token = str((data or {}).get("token") or "") if isinstance(data, dict) else ""
        if not token:
            raise AdapterError("ZCode2API 管理员登录响应异常", "parse")
        _ZCODE_SESSION.update({"token": token, "at": time.time()})
        return token


def _num(v) -> float:
    try:
        return float(v)
    except (TypeError, ValueError):
        return 0.0


def collect_zcode(st) -> tuple[float, dict]:
    """Sum remaining token quota across active ZCode2API accounts (panel view)."""
    token = _zcode_token()
    try:
        data = http_json(ZCODE_URL + "/api/accounts", token, use_proxy=False, timeout=15)
    except AdapterError as e:
        if e.status in (401, 403):
            data = http_json(ZCODE_URL + "/api/accounts", _zcode_token(force=True),
                             use_proxy=False, timeout=15)
        else:
            raise
    if not isinstance(data, list):
        raise AdapterError("ZCode2API 账号列表响应异常（顶层：%s）" % _top_keys(data), "parse")
    accounts = [a for a in data if isinstance(a, dict)]
    active = [a for a in accounts if a.get("status") == "active"]
    if not active:
        raise AdapterError("ZCode2API 没有可用的活跃账号", "local")
    remaining = sum(_num(a.get("remaining")) for a in active)
    checked = max([int(a.get("balance_checked_at") or 0) for a in active] + [0])
    expiries = [int(a.get("card_expires_at") or 0) for a in active if a.get("card_expires_at")]
    return remaining, {
        "source": "zcode2api_panel",
        "accounts_total": len(accounts),
        "accounts_active": len(active),
        "accounts_cooling": sum(1 for a in active if a.get("cooldown_until")),
        "quota_total": sum(_num(a.get("total")) for a in active),
        "quota_pending": sum(_num(a.get("pending_total")) for a in active),
        "balance_checked_at": (checked // 1000) or None,
        "card_expires_at": (min(expiries) // 1000) if expiries else None,
    }


def _trae_api_key() -> str:
    path = TRAE_ROOT / "accounts" / "settings.json"
    try:
        cfg = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        raise AdapterError("读取不到 Trae2API 配置（%s）" % path, "local")
    keys = cfg.get("api_keys") if isinstance(cfg, dict) else None
    for item in keys or []:
        if isinstance(item, str) and item.strip():
            return item.strip()
        if isinstance(item, dict) and str(item.get("key") or "").strip():
            return str(item["key"]).strip()
    raise AdapterError("Trae2API 还没设置面板 API Key，读不到积分汇总", "local")


def collect_trae(st) -> tuple[float, dict]:
    """Read Trae2API's registered credit summary (no upstream refresh on our side)."""
    data = http_json(TRAE_URL + "/credits/summary", _trae_api_key(), use_proxy=False, timeout=15)
    if not isinstance(data, dict) or not isinstance(data.get("accounts"), list):
        raise AdapterError("Trae2API 积分汇总响应异常（顶层：%s）" % _top_keys(data), "parse")
    accounts = [a for a in data["accounts"] if isinstance(a, dict)]
    if not accounts:
        raise AdapterError("Trae2API 还没有登记过账号积分", "local")

    def _eff(a):
        v = a.get("credits_remain_effective")
        return _num(v) if v is not None else _num(a.get("credits_remain"))

    by_realm = data.get("by_realm") if isinstance(data.get("by_realm"), dict) else {}
    return sum(_eff(a) for a in accounts), {
        "source": "trae2api_panel",
        "accounts_total": len(accounts),
        "accounts_checked_in": sum(1 for a in accounts if a.get("checked_in")),
        "credits_by_realm": {str(k): round(_num(v), 2) for k, v in by_realm.items()},
        "credits_updated": max((str(a.get("updated_iso") or "") for a in accounts), default="") or None,
    }


COLLECTORS = {
    "bearlab": collect_bearlab,
    "tokenfree": collect_tokenfree,
    "workbuddy": collect_workbuddy,
    "qoder": collect_qoder,
    "zcode": collect_zcode,
    "trae": collect_trae,
    "newapi": collect_newapi,
    "sub2api": collect_sub2api,
}
EXTERNAL_ADAPTERS = set(TOKEN_ADAPTERS)

ALERT_KINDS = {"bark", "telegram", "webhook"}
EVENT_LABELS = {
    "low_enter": "首次余额提醒",
    "low_remind": "持续余额提醒",
    "recovered": "余额恢复",
    "auth_failed": "令牌失效",
    "collect_failed": "读取失败",
    "collect_recovered": "读取恢复",
    "consumption_spike": "异常消耗",
    "rate_changed": "倍率变更",
    "test": "测试",
}


class AlertSendError(Exception):
    pass


def alert_http(url: str, *, method: str = "GET", headers: dict | None = None, body=None,
               use_proxy: bool = False, timeout: float = 10) -> tuple[int, str]:
    h = {"User-Agent": "RelayRadar/0.2", "Accept": "application/json, text/plain, */*"}
    if headers:
        for k, v in headers.items():
            h[str(k)] = str(v)
    data = None
    if body is not None:
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        h["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=h, method=method)
    try:
        with _opener(use_proxy).open(req, timeout=timeout) as resp:
            raw = resp.read(65536)
            return getattr(resp, "status", 200), raw.decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        try:
            snippet = e.read(300).decode("utf-8", "replace").replace("\n", " ")[:160]
        except Exception:
            snippet = ""
        raise AlertSendError("HTTP %d%s" % (e.code, (": " + snippet) if snippet else "")) from None
    except Exception as e:
        reason = getattr(e, "reason", e)
        raise AlertSendError("网络错误：%s" % str(reason)[:140]) from None


def send_alert_once(channel, title: str, body: str, payload: dict) -> None:
    kind = channel["kind"]
    try:
        cfg = json.loads(channel["config"] or "{}")
    except Exception:
        raise AlertSendError("通知渠道配置损坏")
    if kind == "bark":
        base = str(cfg.get("url") or "").strip()
        if not base:
            raise AlertSendError("Bark 地址未配置")
        url = base.rstrip("/") + "/" + quote(title, safe="") + "/" + quote(body, safe="") + "?group=" + quote("Relay Radar", safe="")
        _status, text = alert_http(url, use_proxy=True, timeout=12)
        try:
            data = json.loads(text)
        except Exception:
            raise AlertSendError("Bark 返回非 JSON")
        if isinstance(data, dict) and data.get("code") not in (None, 200, "200"):
            raise AlertSendError("Bark 返回失败：%s" % str(data.get("message") or data.get("code"))[:140])
        return
    if kind == "telegram":
        bot = str(cfg.get("bot_token") or "").strip()
        chat = str(cfg.get("chat_id") or "").strip()
        if not bot or not chat:
            raise AlertSendError("Telegram Bot Token / Chat ID 未配置")
        url = "https://api.telegram.org/bot%s/sendMessage" % bot
        _status, text = alert_http(url, method="POST", use_proxy=True, timeout=12,
                                   body={"chat_id": chat, "text": title + "\n" + body,
                                         "disable_web_page_preview": True})
        try:
            data = json.loads(text)
        except Exception:
            raise AlertSendError("Telegram 返回非 JSON")
        if not isinstance(data, dict) or not data.get("ok"):
            desc = data.get("description") if isinstance(data, dict) else None
            raise AlertSendError("Telegram 发送失败：%s" % str(desc or "未知错误")[:160])
        return
    if kind == "webhook":
        url = str(cfg.get("url") or "").strip()
        if not url:
            raise AlertSendError("Webhook URL 未配置")
        headers = cfg.get("headers") if isinstance(cfg.get("headers"), dict) else {}
        alert_http(url, method="POST", headers=headers, body=payload, use_proxy=False, timeout=10)
        return
    raise AlertSendError("不支持的通知渠道类型")


def deliver_alert(channel, title: str, body: str, payload: dict) -> tuple[bool, int, str | None]:
    err = None
    for attempt in range(1, ALERT_MAX_ATTEMPTS + 1):
        try:
            send_alert_once(channel, title, body, payload)
            return True, attempt, None
        except AlertSendError as e:
            err = str(e)[:300]
        except Exception as e:
            err = ("发送异常：%s" % type(e).__name__)[:300]
        if attempt < ALERT_MAX_ATTEMPTS and ALERT_RETRY_BASE_SECONDS > 0:
            time.sleep(ALERT_RETRY_BASE_SECONDS * (2 ** (attempt - 1)))
    return False, ALERT_MAX_ATTEMPTS, err or "发送失败"


def _record_alert_log(channel, event: str, station, title: str, ok: bool,
                      attempts: int, error: str | None, ts: int | None = None) -> None:
    conn = db()
    conn.execute(
        "INSERT INTO alert_logs(ts,channel_id,channel_name,channel_kind,event,station_id,station_name,title,ok,attempts,error)"
        " VALUES(?,?,?,?,?,?,?,?,?,?,?)",
        (ts or int(time.time()), channel["id"], channel["name"], channel["kind"], event,
         station["id"] if station is not None else None,
         station["name"] if station is not None else None,
         title, 1 if ok else 0, attempts, error[:300] if error else None),
    )
    conn.execute(
        "DELETE FROM alert_logs WHERE id NOT IN (SELECT id FROM alert_logs ORDER BY id DESC LIMIT 2000)"
    )
    conn.commit()
    conn.close()


def build_balance_alert(event: str, station, balance: float, ts: int,
                        forecast: dict | None = None, reasons: set | None = None) -> tuple[str, str]:
    name = station["name"]
    unit = station["unit"] or ""
    disp = fmt_balance(balance, unit) or fmt_number(balance)
    when = time.strftime("%Y-%m-%d %H:%M", time.localtime(ts))
    forecast = forecast or {}
    reasons = set(reasons or [])
    days = forecast.get("days_remaining")
    amount_thr = station["low_threshold"]
    days_thr = station["days_threshold"]
    if event == "recovered":
        title = "余额已恢复 · " + name
        lines = ["%s 的余额提醒已恢复。" % name, "当前余额：%s" % disp]
        if days is not None:
            lines.append("预计可用：%.1f 天（按近 %d 小时消耗速度）" % (days, forecast.get("window_hours", 24)))
        elif forecast.get("reason") == "post_topup_observing":
            oh = float(forecast.get("observed_hours") or 0)
            obs_txt = ("%.1f 小时" % oh) if oh >= 1 else ("%d 分钟" % max(1, round(oh * 60)))
            lines.append("充值后已重新开始观察消耗：已观察 %s，满 %d 分钟后再估算可用天数" % (
                obs_txt, max(1, round(float(forecast.get("observe_required_seconds") or 7200) / 60))))
        elif forecast.get("reason") == "no_recent_consumption":
            lines.append("近 24 小时无明显消耗")
        else:
            lines.append("预计可用天数：暂无法估算")
        lines.append("时间：%s" % when)
        body = "\n".join(lines)
    else:
        title = ("余额提醒 · " if event == "low_enter" else "余额仍紧张 · ") + name
        parts = []
        if "amount" in reasons and amount_thr is not None:
            parts.append("- 当前余额 %s ≤ 提醒线 %s" % (disp, fmt_balance(amount_thr, unit) or ""))
        if "days" in reasons and days is not None:
            parts.append("- 预计可用 %.1f 天 < 提醒线 %.1f 天" % (days, float(days_thr)))
        lines = ["%s 触发余额提醒：" % name] + parts
        if days is not None:
            lines.append("预计可用：%.1f 天（按近 %d 小时消耗速度）" % (days, forecast.get("window_hours", 24)))
        elif forecast.get("reason") == "post_topup_observing":
            oh = float(forecast.get("observed_hours") or 0)
            obs_txt = ("%.1f 小时" % oh) if oh >= 1 else ("%d 分钟" % max(1, round(oh * 60)))
            lines.append("充值后已重新开始观察消耗：已观察 %s，满 %d 分钟后再估算" % (
                obs_txt, max(1, round(float(forecast.get("observe_required_seconds") or 7200) / 60))))
        lines.append("时间：%s" % when)
        body = "\n".join(lines)
    return title, body


def process_alert_event(ev: dict) -> None:
    """Worker-side handling of one successful balance sample."""
    try:
        station_id = int(ev["station_id"])
        balance = float(ev["balance"])
        ts = int(ev.get("ts") or time.time())
    except Exception:
        return
    conn = db()
    try:
        st = station_by_id(conn, station_id)
        if st is None:
            conn.execute("DELETE FROM alert_state WHERE station_id=?", (station_id,))
            conn.commit()
            return
        if not st["enabled"]:
            conn.execute("DELETE FROM alert_state WHERE station_id=?", (station_id,))
            conn.commit()
            return
        amount_thr = st["low_threshold"]
        days_thr = st["days_threshold"]
        # IMPORTANT: only clear the balance scope here; health alerts have their own scope.
        if amount_thr is None and days_thr is None:
            conn.execute("DELETE FROM alert_state WHERE station_id=? AND scope='balance'", (station_id,))
            conn.commit()
            return
        channels = conn.execute("SELECT * FROM alert_channels WHERE enabled=1 ORDER BY id").fetchall()
        now = int(time.time())
        forecast = compute_forecast(conn, st, balance, now) if days_thr is not None else None
        reasons = []
        if amount_thr is not None and balance <= float(amount_thr):
            reasons.append("amount")
        if days_thr is not None and forecast and forecast.get("low_by_days"):
            reasons.append("days")
        low = bool(reasons)
        for ch in channels:
            row = conn.execute(
                "SELECT state,last_notified_at FROM alert_state WHERE station_id=? AND channel_id=? AND scope='balance'",
                (station_id, ch["id"]),
            ).fetchone()
            state = row["state"] if row else "ok"
            last = row["last_notified_at"] if row else None
            action = None
            if low:
                if state != "low":
                    action = "low_enter"
                elif last is None or (now - last) >= ALERT_COOLDOWN_SECONDS:
                    action = "low_remind"
            elif state == "low":
                action = "recovered"
            if action is None:
                continue
            title, body = build_balance_alert(action, st, balance, ts, forecast, set(reasons) if low else None)
            payload = {
                "event": action, "event_label": EVENT_LABELS.get(action, action),
                "title": title, "message": body,
                "station": {
                    "id": st["id"], "name": st["name"], "adapter": st["adapter"],
                    "balance": balance, "balance_display": fmt_balance(balance, st["unit"]),
                    "threshold": st["low_threshold"], "unit": st["unit"],
                    "days_threshold": st["days_threshold"],
                    "days_remaining": forecast.get("days_remaining") if forecast else None,
                },
                "triggers": reasons if low else [],
                "forecast_confidence": forecast.get("confidence") if forecast else None,
                "forecast_observed_hours": forecast.get("observed_hours") if forecast else None,
                "timestamp": ts,
                "time": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(ts)),
                "source": "relay-radar",
            }
            ok, attempts, err = deliver_alert(ch, title, body, payload)
            _record_alert_log(ch, action, st, title, ok, attempts, err, ts=now)
            print("[alert] %s %s %s attempts=%s%s" % (
                ch["kind"], ch["name"], "ok" if ok else "FAILED", attempts,
                (" error=" + (err or "")) if not ok else ""), flush=True)
            if action == "recovered":
                if ok:
                    new_state, new_last = "ok", now
                else:
                    new_state, new_last = "low", last
            else:
                new_state = "low"
                new_last = now if ok else last
            conn.execute(
                "INSERT INTO alert_state(station_id,channel_id,scope,state,last_notified_at,updated_at)"
                " VALUES(?,?,'balance',?,?,?) ON CONFLICT(station_id,channel_id,scope) DO UPDATE SET"
                " state=excluded.state,last_notified_at=excluded.last_notified_at,updated_at=excluded.updated_at",
                (station_id, ch["id"], new_state, new_last, now),
            )
            conn.commit()
    finally:
        conn.close()


def _consecutive_failures(conn, station_id: int, limit: int = 50) -> int:
    rows = conn.execute(
        "SELECT ok FROM samples WHERE station_id=? ORDER BY id DESC LIMIT ?", (station_id, limit)
    ).fetchall()
    n = 0
    for r in rows:
        if r["ok"]:
            break
        n += 1
    return n


def _upsert_alert_state(conn, station_id: int, channel_id: int, scope: str, state: str,
                        last_notified_at, now: int) -> None:
    conn.execute(
        "INSERT INTO alert_state(station_id,channel_id,scope,state,last_notified_at,updated_at)"
        " VALUES(?,?,?,?,?,?) ON CONFLICT(station_id,channel_id,scope) DO UPDATE SET"
        " state=excluded.state,last_notified_at=excluded.last_notified_at,updated_at=excluded.updated_at",
        (station_id, channel_id, scope, state, last_notified_at, now),
    )


def build_health_alert(action: str, station, error: str, consecutive: int,
                       balance=None, prev_error: str = "", ts: int | None = None) -> tuple[str, str]:
    name = station["name"]
    when = time.strftime("%Y-%m-%d %H:%M", time.localtime(ts or int(time.time())))
    if action == "auth_failed":
        title = "令牌失效 · " + name
        body = "%s 的登录令牌已失效或权限不足，无法读取余额。\n错误：%s\n请到 Relay Radar → 站点设置重新填写 Token。\n时间：%s" % (
            name, error or "登录已失效或 Token 无效", when)
    elif action == "collect_failed":
        title = "读取失败 · " + name
        minutes = max(1, ALERT_COOLDOWN_SECONDS // 60)
        body = "%s 的余额采集已连续 %d 次失败。\n最近错误：%s\n系统会继续重试，并每 %d 分钟最多提醒一次。\n时间：%s" % (
            name, consecutive, error or "未知错误", minutes, when)
    else:
        title = "读取恢复 · " + name
        cur = fmt_balance(balance, station["unit"]) if balance is not None else "—"
        body = "%s 的余额采集已恢复正常。\n当前余额：%s\n上次错误：%s\n时间：%s" % (
            name, cur, (prev_error or "—")[:220], when)
    return title, body


def process_health_event(ev: dict) -> None:
    """Handle collection failure/auth-expiry/recovery notifications separately from balance alerts."""
    try:
        station_id = int(ev["station_id"])
        healthy = bool(ev.get("ok"))
        ts = int(ev.get("ts") or time.time())
        error = str(ev.get("error") or "")
        error_kind = str(ev.get("error_kind") or "")
        balance = float(ev["balance"]) if ev.get("balance") is not None else None
    except Exception:
        return
    conn = db()
    try:
        st = station_by_id(conn, station_id)
        if st is None or not st["enabled"]:
            conn.execute("DELETE FROM alert_state WHERE station_id=? AND scope='health'", (station_id,))
            conn.commit()
            return
        channels = conn.execute("SELECT * FROM alert_channels WHERE enabled=1 ORDER BY id").fetchall()
        if not channels:
            return
        now = int(time.time())
        if healthy:
            prev_row = conn.execute(
                "SELECT error FROM samples WHERE station_id=? AND ok=0 ORDER BY id DESC LIMIT 1",
                (station_id,),
            ).fetchone()
            prev_error = prev_row["error"] if prev_row and prev_row["error"] else ""
            for ch in channels:
                row = conn.execute(
                    "SELECT state,last_notified_at FROM alert_state WHERE station_id=? AND channel_id=? AND scope='health'",
                    (station_id, ch["id"]),
                ).fetchone()
                if not row or row["state"] == "ok":
                    continue
                title, body = build_health_alert("collect_recovered", st, "", 0, balance, prev_error, ts)
                station_payload = {"id": st["id"], "name": st["name"], "adapter": st["adapter"], "unit": st["unit"]}
                if balance is not None:
                    station_payload["balance"] = balance
                    station_payload["balance_display"] = fmt_balance(balance, st["unit"])
                if prev_error:
                    station_payload["error"] = prev_error[:300]
                payload = {
                    "event": "collect_recovered", "event_label": EVENT_LABELS["collect_recovered"],
                    "title": title, "message": body, "station": station_payload,
                    "previous_error": prev_error[:300] or None, "timestamp": ts,
                    "time": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(ts)),
                    "source": "relay-radar",
                }
                ok, attempts, err = deliver_alert(ch, title, body, payload)
                _record_alert_log(ch, "collect_recovered", st, title, ok, attempts, err, ts=now)
                print("[alert] health %s %s %s attempts=%s%s" % (
                    ch["kind"], ch["name"], "ok" if ok else "FAILED", attempts,
                    (" error=" + (err or "")) if not ok else ""), flush=True)
                if ok:
                    _upsert_alert_state(conn, station_id, ch["id"], "health", "ok", now, now)
                    conn.commit()
            return

        consecutive = _consecutive_failures(conn, station_id)
        action = "auth_failed" if error_kind == "auth" else "collect_failed"
        if error_kind != "auth" and consecutive < HEALTH_FAIL_THRESHOLD:
            return
        for ch in channels:
            row = conn.execute(
                "SELECT state,last_notified_at FROM alert_state WHERE station_id=? AND channel_id=? AND scope='health'",
                (station_id, ch["id"]),
            ).fetchone()
            state = row["state"] if row else "ok"
            last = row["last_notified_at"] if row else None
            if state == action:
                if last is not None and (now - last) < ALERT_COOLDOWN_SECONDS:
                    continue
            title, body = build_health_alert(action, st, error, consecutive, None, "", ts)
            payload = {
                "event": action, "event_label": EVENT_LABELS.get(action, action),
                "title": title, "message": body,
                "station": {
                    "id": st["id"], "name": st["name"], "adapter": st["adapter"],
                    "unit": st["unit"], "error": error[:300] if error else None,
                    "error_kind": error_kind, "consecutive_failures": consecutive,
                },
                "error": error[:300] if error else None, "error_kind": error_kind,
                "consecutive_failures": consecutive, "timestamp": ts,
                "time": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(ts)),
                "source": "relay-radar",
            }
            ok, attempts, err = deliver_alert(ch, title, body, payload)
            _record_alert_log(ch, action, st, title, ok, attempts, err, ts=now)
            print("[alert] health %s %s %s attempts=%s%s" % (
                ch["kind"], ch["name"], "ok" if ok else "FAILED", attempts,
                (" error=" + (err or "")) if not ok else ""), flush=True)
            _upsert_alert_state(conn, station_id, ch["id"], "health", action, now if ok else last, now)
            conn.commit()
    finally:
        conn.close()


def build_spike_alert(station, det: dict, balance: float, ts: int,
                      forecast: dict | None = None) -> tuple[str, str]:
    name = station["name"]
    unit = station["unit"] or ""
    disp = fmt_balance(balance, unit) or fmt_number(balance)
    when = time.strftime("%Y-%m-%d %H:%M", time.localtime(ts))
    title = "异常消耗 · " + name
    lines = [
        "%s 最近 1 小时消耗异常偏高：" % name,
        "- 最近 1 小时消耗：−%s" % (fmt_balance(det["recent_spend"], unit) or fmt_number(det["recent_spend"])),
        "- 过去 %d 天活跃小时基线：约 %s/小时（%d 个活跃小时）" % (
            SPIKE_BASELINE_DAYS, fmt_balance(det["baseline_hourly"], unit) or "0",
            det.get("baseline_active_hours") or 0),
        "- 触发线：%s（%g×基线 = %s；余额 %g%% = %s）" % (
            fmt_balance(det["threshold"], unit) or "",
            SPIKE_MULTIPLIER,
            fmt_balance(det["threshold_by_baseline"], unit) or "",
            SPIKE_MIN_BALANCE_FRACTION * 100,
            fmt_balance(det["threshold_by_balance"], unit) or ""),
        "- 当前余额：%s" % disp,
    ]
    if forecast and forecast.get("days_remaining") is not None:
        lines.append("- 预计可用：%.1f 天" % forecast["days_remaining"])
    lines.append("时间：%s" % when)
    return title, "\n".join(lines)


def process_spike_event(ev: dict) -> None:
    """Notify when one hour's consumption is far above the station's own baseline."""
    try:
        station_id = int(ev["station_id"])
        balance = float(ev["balance"])
        ts = int(ev.get("ts") or time.time())
        now = int(ev.get("now") or time.time())
    except Exception:
        return
    conn = db()
    try:
        st = station_by_id(conn, station_id)
        if st is None or not st["enabled"] or not st["spike_enabled"]:
            conn.execute("DELETE FROM alert_state WHERE station_id=? AND scope='spike'", (station_id,))
            conn.commit()
            return
        channels = conn.execute("SELECT * FROM alert_channels WHERE enabled=1 ORDER BY id").fetchall()
        if not channels:
            return
        det = compute_spike(conn, st, balance, now)
        if det.get("reason") != "ok" or not det.get("is_spike"):
            return
        forecast = compute_forecast(conn, st, balance, now)
        title, body = build_spike_alert(st, det, balance, ts, forecast)
        for ch in channels:
            row = conn.execute(
                "SELECT last_notified_at FROM alert_state WHERE station_id=? AND channel_id=? AND scope='spike'",
                (station_id, ch["id"]),
            ).fetchone()
            last = row["last_notified_at"] if row else None
            if last is not None and (now - last) < SPIKE_COOLDOWN_SECONDS:
                continue
            payload = {
                "event": "consumption_spike", "event_label": EVENT_LABELS["consumption_spike"],
                "title": title, "message": body,
                "station": {
                    "id": st["id"], "name": st["name"], "adapter": st["adapter"],
                    "unit": st["unit"], "balance": balance,
                    "balance_display": fmt_balance(balance, st["unit"]),
                },
                "spike": det,
                "days_remaining": forecast.get("days_remaining"),
                "timestamp": ts,
                "time": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(ts)),
                "source": "relay-radar",
            }
            ok, attempts, err = deliver_alert(ch, title, body, payload)
            _record_alert_log(ch, "consumption_spike", st, title, ok, attempts, err, ts=now)
            print("[alert] spike %s %s %s attempts=%s%s" % (
                ch["kind"], ch["name"], "ok" if ok else "FAILED", attempts,
                (" error=" + (err or "")) if not ok else ""), flush=True)
            _upsert_alert_state(conn, station_id, ch["id"], "spike", "spike", now if ok else last, now)
            conn.commit()
    finally:
        conn.close()


def _diff_rate_groups(old_groups, new_groups) -> list[dict]:
    old = {str(g["name"]): g for g in (old_groups or []) if isinstance(g, dict) and g.get("name")}
    new = {str(g["name"]): g for g in (new_groups or []) if isinstance(g, dict) and g.get("name")}
    out = []
    for name in sorted(set(old) | set(new)):
        o, n = old.get(name), new.get(name)
        if o is None and n is not None:
            out.append({"group_name": name, "change": "added", "old_ratio": None,
                        "new_ratio": n.get("ratio"), "old_text": "—",
                        "new_text": str(n.get("ratio_text") or "—")})
        elif n is None and o is not None:
            out.append({"group_name": name, "change": "removed", "old_ratio": o.get("ratio"),
                        "new_ratio": None, "old_text": str(o.get("ratio_text") or "—"),
                        "new_text": "—"})
        elif o is not None and n is not None:
            oa, na = o.get("ratio"), n.get("ratio")
            if oa is not None and na is not None:
                changed = abs(float(oa) - float(na)) > 1e-9
            elif oa is None and na is None:
                changed = str(o.get("ratio_text")) != str(n.get("ratio_text"))
            else:
                changed = True
            if changed:
                out.append({"group_name": name, "change": "changed", "old_ratio": oa,
                            "new_ratio": na, "old_text": str(o.get("ratio_text") or "—"),
                            "new_text": str(n.get("ratio_text") or "—")})
    return out


def _prune_rate_tables(conn, station_id: int, now: int) -> None:
    cutoff = now - RATE_RETENTION_DAYS * 86400
    conn.execute("DELETE FROM rate_snapshots WHERE ts < ?", (cutoff,))
    conn.execute("DELETE FROM rate_changes WHERE ts < ?", (cutoff,))
    conn.execute(
        "DELETE FROM rate_snapshots WHERE station_id=? AND id NOT IN ("
        "SELECT id FROM rate_snapshots WHERE station_id=? ORDER BY id DESC LIMIT 5000)",
        (station_id, station_id),
    )
    conn.execute(
        "DELETE FROM rate_changes WHERE station_id=? AND id NOT IN ("
        "SELECT id FROM rate_changes WHERE station_id=? ORDER BY id DESC LIMIT 5000)",
        (station_id, station_id),
    )


def sync_station_rates(station_id: int, now: int | None = None) -> bool:
    """Read one station's group rates, store snapshot, diff against last success."""
    conn = db()
    st = station_by_id(conn, station_id)
    conn.close()
    if st is None or not st["enabled"] or not st["rate_enabled"]:
        return False
    fn = RATE_COLLECTORS.get(st["adapter"])
    if fn is None:
        return False
    now = int(now or time.time())
    try:
        groups, meta = fn(st)
    except AdapterError as e:
        conn = db()
        conn.execute(
            "INSERT INTO rate_snapshots(station_id,ts,ok,groups_json,groups_count,error)"
            " VALUES(?,?,0,NULL,0,?)", (station_id, now, str(e)[:500]),
        )
        _prune_rate_tables(conn, station_id, now)
        conn.commit()
        conn.close()
        print("[rates] %s FAILED (%s): %s" % (st["adapter"], e.kind, str(e)[:120]), flush=True)
        return False
    except Exception as e:
        conn = db()
        conn.execute(
            "INSERT INTO rate_snapshots(station_id,ts,ok,groups_json,groups_count,error)"
            " VALUES(?,?,0,NULL,0,?)", (station_id, now, "内部倍率采集错误：%s" % type(e).__name__),
        )
        _prune_rate_tables(conn, station_id, now)
        conn.commit()
        conn.close()
        print("[rates] %s unexpected %s" % (st["adapter"], type(e).__name__), flush=True)
        return False
    conn = db()
    try:
        prev = conn.execute(
            "SELECT groups_json,ts FROM rate_snapshots WHERE station_id=? AND ok=1 ORDER BY id DESC LIMIT 1",
            (station_id,),
        ).fetchone()
        old_groups = []
        if prev is not None:
            try:
                old_groups = json.loads(prev["groups_json"] or "[]")
            except Exception:
                old_groups = []
        conn.execute(
            "INSERT INTO rate_snapshots(station_id,ts,ok,groups_json,groups_count,error)"
            " VALUES(?,?,1,?,?,NULL)",
            (station_id, now, json.dumps(groups, ensure_ascii=False), len(groups)),
        )
        changes = _diff_rate_groups(old_groups, groups) if prev is not None else []
        for c in changes:
            conn.execute(
                "INSERT INTO rate_changes(station_id,ts,group_name,change,old_ratio,new_ratio,old_text,new_text)"
                " VALUES(?,?,?,?,?,?,?,?)",
                (station_id, now, c["group_name"], c["change"], c["old_ratio"], c["new_ratio"],
                 c["old_text"], c["new_text"]),
            )
        _prune_rate_tables(conn, station_id, now)
        conn.commit()
    finally:
        conn.close()
    print("[rates] %s ok groups=%d baseline=%s changes=%d" % (
        st["adapter"], len(groups), "yes" if prev is not None else "new", len(changes)), flush=True)
    if changes:
        ALERT_QUEUE.put({"type": "rates", "station_id": station_id, "changes": changes, "ts": now})
    return True


def sync_all_rates(now: int | None = None) -> None:
    conn = db()
    ids = [r["id"] for r in conn.execute(
        "SELECT id FROM stations WHERE enabled=1 AND rate_enabled=1"
        " AND adapter IN ('bearlab','tokenfree','newapi','sub2api') ORDER BY sort,id"
    ).fetchall()]
    conn.close()
    for sid in ids:
        if STOP.is_set():
            break
        sync_station_rates(sid, now=now)


def rate_loop() -> None:
    STOP.wait(5)
    while not STOP.is_set():
        if RATE_LOCK.acquire(timeout=1):
            try:
                sync_all_rates()
            finally:
                RATE_LOCK.release()
        STOP.wait(RATE_POLL_SECONDS)


def process_rate_event(ev: dict) -> None:
    try:
        station_id = int(ev["station_id"])
        changes = list(ev.get("changes") or [])
        ts = int(ev.get("ts") or time.time())
    except Exception:
        return
    if not changes:
        return
    conn = db()
    try:
        st = station_by_id(conn, station_id)
        if st is None or not st["enabled"] or not st["rate_enabled"]:
            return
        channels = conn.execute("SELECT * FROM alert_channels WHERE enabled=1 ORDER BY id").fetchall()
        if not channels:
            return
        title = "倍率变更 · " + st["name"]
        lines = ["%s 的分组倍率有 %d 项变化：" % (st["name"], len(changes))]
        for c in changes[:20]:
            name = c["group_name"]
            if c["change"] == "added":
                lines.append("＋ %s：新增，倍率 %s" % (name, c.get("new_text") or "—"))
            elif c["change"] == "removed":
                lines.append("－ %s：已移除，原倍率 %s" % (name, c.get("old_text") or "—"))
            else:
                oa, na = c.get("old_ratio"), c.get("new_ratio")
                if oa is not None and na is not None:
                    arrow = "↑" if float(na) > float(oa) else "↓"
                else:
                    arrow = "•"
                lines.append("%s %s：%s → %s" % (
                    arrow, name, c.get("old_text") or "—", c.get("new_text") or "—"))
        if len(changes) > 20:
            lines.append("…还有 %d 项变化，请到面板「倍率」查看。" % (len(changes) - 20))
        lines.append("时间：%s" % time.strftime("%Y-%m-%d %H:%M", time.localtime(ts)))
        body = "\n".join(lines)
        payload = {
            "event": "rate_changed", "event_label": EVENT_LABELS["rate_changed"],
            "title": title, "message": body,
            "station": {"id": st["id"], "name": st["name"], "adapter": st["adapter"]},
            "changes": changes[:50], "total_changes": len(changes),
            "timestamp": ts,
            "time": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(ts)),
            "source": "relay-radar",
        }
        now = int(time.time())
        for ch in channels:
            ok, attempts, err = deliver_alert(ch, title, body, payload)
            _record_alert_log(ch, "rate_changed", st, title, ok, attempts, err, ts=now)
            print("[alert] rates %s %s %s attempts=%s%s" % (
                ch["kind"], ch["name"], "ok" if ok else "FAILED", attempts,
                (" error=" + (err or "")) if not ok else ""), flush=True)
    finally:
        conn.close()


def rates_payload() -> dict:
    conn = db()
    supported = tuple(RATE_COLLECTORS.keys())
    rows = conn.execute(
        "SELECT * FROM stations WHERE adapter IN (%s) ORDER BY sort,id" % ",".join("?" for _ in supported),
        supported,
    ).fetchall()
    stations = []
    for st in rows:
        sid = st["id"]
        last = conn.execute(
            "SELECT ts,ok,error FROM rate_snapshots WHERE station_id=? ORDER BY id DESC LIMIT 1", (sid,)
        ).fetchone()
        last_ok = conn.execute(
            "SELECT ts,groups_json FROM rate_snapshots WHERE station_id=? AND ok=1 ORDER BY id DESC LIMIT 1",
            (sid,),
        ).fetchone()
        groups = []
        if last_ok is not None:
            try:
                groups = json.loads(last_ok["groups_json"] or "[]")
            except Exception:
                groups = []
        changes = []
        for r in conn.execute(
            "SELECT ts,group_name,change,old_ratio,new_ratio,old_text,new_text"
            " FROM rate_changes WHERE station_id=? ORDER BY id DESC LIMIT 12", (sid,)
        ):
            changes.append({"ts": r["ts"], "group_name": r["group_name"], "change": r["change"],
                            "old_ratio": r["old_ratio"], "new_ratio": r["new_ratio"],
                            "old_text": r["old_text"], "new_text": r["new_text"]})
        stations.append({
            "id": sid, "name": st["name"], "adapter": st["adapter"], "base_url": st["base_url"],
            "enabled": bool(st["enabled"]), "rate_enabled": bool(st["rate_enabled"]),
            "latest_ts": last["ts"] if last else None,
            "latest_ok": bool(last["ok"]) if last else None,
            "error": last["error"] if (last and not last["ok"]) else None,
            "last_ok_ts": last_ok["ts"] if last_ok else None,
            "groups": groups, "changes": changes,
        })
    conn.close()
    return {"server_time": int(time.time()), "poll_seconds": RATE_POLL_SECONDS, "stations": stations}


def _prune_price_snapshots(conn, station_id: int, now: int) -> None:
    conn.execute("DELETE FROM price_snapshots WHERE ts < ?", (now - PRICE_RETENTION_DAYS * 86400,))
    conn.execute(
        "DELETE FROM price_snapshots WHERE station_id=? AND id NOT IN ("
        "SELECT id FROM price_snapshots WHERE station_id=? ORDER BY id DESC LIMIT 5000)",
        (station_id, station_id),
    )


def sync_station_prices(station_id: int, now: int | None = None) -> bool:
    """Collect standard token offers for one station and store a new snapshot."""
    conn = db()
    st = station_by_id(conn, station_id)
    conn.close()
    if st is None or not st["enabled"] or not st["rate_enabled"]:
        return False
    fn = PRICE_COLLECTORS.get(st["adapter"])
    if fn is None:
        return False
    now = int(now or time.time())
    try:
        result = fn(st)
    except AdapterError as e:
        status = "unavailable" if (e.kind == "unavailable" or e.status == 404) else "error"
        conn = db()
        conn.execute(
            "INSERT INTO price_snapshots(station_id,ts,status,source,currency,offers_json,"
            "models_count,offers_count,excluded_json,error) VALUES(?,?,?,?,?,NULL,0,0,NULL,?)",
            (station_id, now, status, "model_pricing", "USD", str(e)[:500]),
        )
        _prune_price_snapshots(conn, station_id, now)
        conn.commit()
        conn.close()
        print("[prices] %s %s: %s" % (st["adapter"], status, str(e)[:140]), flush=True)
        return False
    except Exception as e:
        conn = db()
        conn.execute(
            "INSERT INTO price_snapshots(station_id,ts,status,source,currency,offers_json,"
            "models_count,offers_count,excluded_json,error) VALUES(?,?,?,?,?,NULL,0,0,NULL,?)",
            (station_id, now, "error", "model_pricing", "USD", "内部定价采集错误：%s" % type(e).__name__),
        )
        _prune_price_snapshots(conn, station_id, now)
        conn.commit()
        conn.close()
        print("[prices] %s unexpected %s" % (st["adapter"], type(e).__name__), flush=True)
        return False
    offers = result.get("offers") or []
    excluded = result.get("excluded") or {}
    conn = db()
    try:
        conn.execute(
            "INSERT INTO price_snapshots(station_id,ts,status,source,currency,offers_json,"
            "models_count,offers_count,excluded_json,error) VALUES(?,?,'ok',?,?,?,?,?,?,NULL)",
            (station_id, now, result.get("source") or "model_pricing",
             result.get("currency") or "USD", json.dumps(offers, ensure_ascii=False),
             int(result.get("models_count") or 0), len(offers),
             json.dumps(excluded, ensure_ascii=False)),
        )
        _prune_price_snapshots(conn, station_id, now)
        conn.commit()
    finally:
        conn.close()
    print("[prices] %s ok models=%d offers=%d excluded=%s" % (
        st["adapter"], int(result.get("models_count") or 0), len(offers),
        ",".join("%s:%s" % (k, v) for k, v in sorted(excluded.items())) or "none"), flush=True)
    return True


def sync_all_prices(now: int | None = None) -> None:
    conn = db()
    ids = [r["id"] for r in conn.execute(
        "SELECT id FROM stations WHERE enabled=1 AND rate_enabled=1"
        " AND adapter IN ('bearlab','tokenfree','newapi','sub2api') ORDER BY sort,id"
    ).fetchall()]
    conn.close()
    for sid in ids:
        if STOP.is_set():
            break
        sync_station_prices(sid, now=now)


def price_loop() -> None:
    STOP.wait(12)
    while not STOP.is_set():
        if PRICE_LOCK.acquire(timeout=1):
            try:
                sync_all_prices()
            finally:
                PRICE_LOCK.release()
        STOP.wait(PRICE_POLL_SECONDS)


def normalize_model_key(name: str) -> str:
    """Conservative display-key normalizer for cross-site model grouping.

    Merges case/whitespace/underscore and numeric-dot spellings
    (`claude-haiku-5.5` == `claude-haiku-5-5`) but never drops a version
    component: `claude-haiku-5` stays distinct from `claude-haiku-5-5`.
    """
    s = str(name or "").strip().lower()
    s = s.replace("_", "-")
    s = re.sub(r"\s+", "-", s)
    s = re.sub(r"(?<=\d)\.(?=\d)", "-", s)
    s = re.sub(r"-+", "-", s).strip("-")
    return s


def prices_payload() -> dict:
    conn = db()
    supported = tuple(PRICE_COLLECTORS.keys())
    rows = conn.execute(
        "SELECT * FROM stations WHERE adapter IN (%s) ORDER BY sort,id" % ",".join("?" for _ in supported),
        supported,
    ).fetchall()
    stations = []
    for st in rows:
        sid = st["id"]
        last = conn.execute(
            "SELECT ts,status,source,currency,offers_json,models_count,offers_count,excluded_json,error"
            " FROM price_snapshots WHERE station_id=? ORDER BY id DESC LIMIT 1", (sid,)
        ).fetchone()
        last_ok = conn.execute(
            "SELECT ts FROM price_snapshots WHERE station_id=? AND status='ok' ORDER BY id DESC LIMIT 1",
            (sid,),
        ).fetchone()
        offers, excluded = [], {}
        status = "pending"
        if last is not None:
            status = last["status"]
            if status == "ok":
                try:
                    offers = json.loads(last["offers_json"] or "[]")
                except Exception:
                    offers = []
                try:
                    excluded = json.loads(last["excluded_json"] or "{}")
                except Exception:
                    excluded = {}
        for o in offers:
            if isinstance(o, dict):
                o["model_key"] = normalize_model_key(o.get("model"))
        stations.append({
            "id": sid, "name": st["name"], "adapter": st["adapter"], "base_url": st["base_url"],
            "enabled": bool(st["enabled"]), "rate_enabled": bool(st["rate_enabled"]),
            "latest_ts": last["ts"] if last is not None else None,
            "latest_status": status,
            "latest_ok_ts": last_ok["ts"] if last_ok is not None else None,
            "source": last["source"] if last is not None else None,
            "currency": last["currency"] if last is not None else "USD",
            "models_count": int(last["models_count"] or 0) if last is not None and status == "ok" else 0,
            "offers_count": len(offers),
            "offers": offers if status == "ok" else [],
            "excluded": excluded if status == "ok" else {},
            "error": last["error"] if last is not None and status != "ok" else None,
        })
    conn.close()
    return {"server_time": int(time.time()), "poll_seconds": PRICE_POLL_SECONDS,
            "unit": "USD / 1M tokens", "stations": stations}


def alert_worker() -> None:
    while not STOP.is_set():
        try:
            ev = ALERT_QUEUE.get(timeout=0.5)
        except queue.Empty:
            continue
        try:
            if ev.get("type") == "health":
                process_health_event(ev)
            elif ev.get("type") == "spike":
                process_spike_event(ev)
            elif ev.get("type") == "rates":
                process_rate_event(ev)
            else:
                process_alert_event(ev)
        except Exception as e:
            print("[alert] worker error: %s: %s" % (type(e).__name__, str(e)[:160]), flush=True)
        finally:
            ALERT_QUEUE.task_done()


def _valid_http_url(u: str) -> bool:
    p = urlparse(u or "")
    return p.scheme in ("http", "https") and bool(p.netloc)


def _mask_middle(v: str) -> str:
    v = str(v or "")
    if len(v) <= 4:
        return "••••"
    return v[:2] + "••••" + v[-2:]


def validate_channel_config(kind: str, incoming, existing: dict | None = None) -> dict:
    if kind not in ALERT_KINDS:
        raise ValueError("不支持的通知渠道类型")
    incoming = incoming if isinstance(incoming, dict) else {}
    base = dict(existing or {})

    def val(key: str) -> str:
        return str(incoming.get(key) or "").strip()

    if kind == "bark":
        url = val("url")
        if url:
            base["url"] = url
        if not _valid_http_url(str(base.get("url") or "")):
            raise ValueError("Bark 推送地址必须是 http(s) URL")
        return {"url": str(base["url"])}
    if kind == "telegram":
        bot_token = val("bot_token")
        chat_id = val("chat_id")
        if bot_token:
            base["bot_token"] = bot_token
        if chat_id:
            base["chat_id"] = chat_id
        if not str(base.get("bot_token") or ""):
            raise ValueError("Telegram 需要 Bot Token")
        if not str(base.get("chat_id") or ""):
            raise ValueError("Telegram 需要 Chat ID")
        return {"bot_token": str(base["bot_token"]), "chat_id": str(base["chat_id"])}
    # webhook
    url = val("url")
    if url:
        base["url"] = url
    if "headers" in incoming:
        h = incoming.get("headers")
        if isinstance(h, str):
            if h.strip():
                try:
                    h = json.loads(h)
                except Exception:
                    raise ValueError("自定义 Headers 需为 JSON 对象")
            else:
                h = None
        if h not in (None, ""):
            if not isinstance(h, dict):
                raise ValueError("自定义 Headers 需为 JSON 对象")
            clean = {}
            for k, v in h.items():
                k, v = str(k).strip(), str(v)
                if not k or not re.fullmatch(r"[!#$%&'*+.^_`|~0-9A-Za-z-]+", k):
                    raise ValueError("请求头名称无效")
                if any(c in v for c in "\r\n"):
                    raise ValueError("请求头值不能包含换行")
                clean[k] = v
            base["headers"] = clean
    if not _valid_http_url(str(base.get("url") or "")):
        raise ValueError("Webhook URL 必须是 http(s) 地址")
    headers = base.get("headers") if isinstance(base.get("headers"), dict) else {}
    return {"url": str(base["url"]), "headers": headers}


def channel_to_public(row) -> dict:
    try:
        cfg = json.loads(row["config"] or "{}")
    except Exception:
        cfg = {}
    kind = row["kind"]
    if kind == "bark":
        summary = "Bark 推送地址已保存 · " + (urlparse(str(cfg.get("url") or "")).hostname or "")
    elif kind == "telegram":
        summary = "Telegram · Chat " + _mask_middle(str(cfg.get("chat_id") or ""))
    elif kind == "webhook":
        headers = cfg.get("headers") if isinstance(cfg.get("headers"), dict) else {}
        summary = "POST → " + (urlparse(str(cfg.get("url") or "")).hostname or "")
        if headers:
            summary += " · 自定义头 %d 个" % len(headers)
    else:
        summary = ""
    return {"id": row["id"], "name": row["name"], "kind": kind, "enabled": bool(row["enabled"]),
            "summary": summary}


def alerts_payload() -> dict:
    conn = db()
    channels = [channel_to_public(r) for r in conn.execute("SELECT * FROM alert_channels ORDER BY id")]
    logs = []
    for r in conn.execute("SELECT * FROM alert_logs ORDER BY id DESC LIMIT 40"):
        logs.append({
            "id": r["id"], "ts": r["ts"], "channel_id": r["channel_id"],
            "channel_name": r["channel_name"], "channel_kind": r["channel_kind"],
            "event": r["event"], "event_label": EVENT_LABELS.get(r["event"], r["event"]),
            "station_id": r["station_id"], "station_name": r["station_name"],
            "ok": bool(r["ok"]), "attempts": r["attempts"], "error": r["error"],
        })
    conn.close()
    return {
        "channels": channels, "logs": logs, "cooldown_seconds": ALERT_COOLDOWN_SECONDS,
        "max_attempts": ALERT_MAX_ATTEMPTS, "health_fail_threshold": HEALTH_FAIL_THRESHOLD,
        "spike_multiplier": SPIKE_MULTIPLIER,
        "spike_min_balance_fraction": SPIKE_MIN_BALANCE_FRACTION,
        "spike_min_baseline_hours": SPIKE_MIN_BASELINE_HOURS,
        "spike_cooldown_seconds": SPIKE_COOLDOWN_SECONDS,
        "rate_poll_seconds": RATE_POLL_SECONDS,
    }


def _store_sample(station_id: int, ok: bool, balance=None, detail=None, error=None, error_kind=None) -> int:
    ts = int(time.time())
    conn = db()
    conn.execute(
        "INSERT INTO samples(station_id,ts,ok,balance,detail,error,error_kind) VALUES(?,?,?,?,?,?,?)",
        (station_id, ts, 1 if ok else 0, balance,
         json.dumps(detail, ensure_ascii=False) if detail is not None else None,
         error[:500] if error else None, error_kind),
    )
    conn.commit()
    # 90-day retention by default, with a generous per-station safety cap.
    conn.execute("DELETE FROM samples WHERE ts < ?", (ts - SAMPLE_RETENTION_DAYS * 86400,))
    conn.execute(
        "DELETE FROM samples WHERE station_id=? AND id NOT IN ("
        "SELECT id FROM samples WHERE station_id=? ORDER BY id DESC LIMIT ?)",
        (station_id, station_id, SAMPLE_MAX_PER_STATION),
    )
    conn.commit()
    conn.close()
    return ts


def refresh_station(station_id: int) -> bool:
    conn = db()
    st = station_by_id(conn, station_id)
    conn.close()
    if not st:
        return False
    adapter = st["adapter"]
    if not st["enabled"]:
        return False
    if adapter in EXTERNAL_ADAPTERS and not _clean_token(st["token"]):
        return False
    fn = COLLECTORS.get(adapter)
    if not fn:
        ts = _store_sample(station_id, False, error="未知适配器", error_kind="local")
        ALERT_QUEUE.put({"type": "health", "station_id": station_id, "ok": False,
                         "error": "未知适配器", "error_kind": "local", "ts": ts})
        return False
    try:
        result = fn(st)
        new_unit = None
        if isinstance(result, tuple) and len(result) == 3:
            balance, detail, new_unit = result
        else:
            balance, detail = result
        ts = _store_sample(station_id, True, float(balance), detail)
        if new_unit and new_unit != st["unit"]:
            conn = db()
            conn.execute("UPDATE stations SET unit=?, updated_at=? WHERE id=?",
                         (str(new_unit)[:16], ts, station_id))
            conn.commit()
            conn.close()
        print("[collect] %s ok balance=%s" % (adapter, balance), flush=True)
        # Notifications are delivered asynchronously so manual refresh stays fast.
        ALERT_QUEUE.put({"type": "balance", "station_id": station_id, "balance": float(balance), "ts": ts})
        ALERT_QUEUE.put({"type": "health", "station_id": station_id, "ok": True,
                         "balance": float(balance), "ts": ts})
        ALERT_QUEUE.put({"type": "spike", "station_id": station_id, "balance": float(balance), "ts": ts})
        return True
    except AdapterError as e:
        ts = _store_sample(station_id, False, error=str(e), error_kind=e.kind)
        ALERT_QUEUE.put({"type": "health", "station_id": station_id, "ok": False,
                         "error": str(e), "error_kind": e.kind, "ts": ts})
        print("[collect] %s FAILED (%s): %s" % (adapter, e.kind, e), flush=True)
        return False
    except Exception as e:
        # Never include the token or arbitrary body in the stored error.
        msg = "内部采集错误：%s" % type(e).__name__
        ts = _store_sample(station_id, False, error=msg, error_kind="local")
        ALERT_QUEUE.put({"type": "health", "station_id": station_id, "ok": False,
                         "error": msg, "error_kind": "local", "ts": ts})
        print("[collect] %s unexpected %s: %s" % (adapter, type(e).__name__, str(e)[:160]), flush=True)
        return False


def refresh_all() -> None:
    conn = db()
    ids = [r["id"] for r in conn.execute("SELECT id FROM stations WHERE enabled=1 ORDER BY sort,id")]
    conn.close()
    for sid in ids:
        if STOP.is_set():
            break
        refresh_station(sid)


def auto_loop() -> None:
    STOP.wait(1.5)
    while not STOP.is_set():
        if REFRESH_LOCK.acquire(timeout=1):
            try:
                refresh_all()
            finally:
                REFRESH_LOCK.release()
        STOP.wait(POLL_SECONDS)


# --------------------------------------------------------------------------
# API views
# --------------------------------------------------------------------------

def fmt_number(v: float) -> str:
    if abs(v - round(v)) < 1e-9:
        return "{:,}".format(int(round(v)))
    return "{:,.2f}".format(v)


def fmt_balance(v, unit: str) -> str | None:
    if v is None:
        return None
    unit = (unit or "").strip()
    if unit.upper() in ("USD", "$"):
        return "${:,.2f}".format(float(v))
    if unit.upper() in ("CNY", "¥", "￥"):
        return "¥{:,.2f}".format(float(v))
    num = fmt_number(float(v))
    return (num + " " + unit).strip() if unit else num


def _local_day_start(ts: int) -> int:
    tm = time.localtime(ts)
    return int(time.mktime((tm.tm_year, tm.tm_mon, tm.tm_mday, 0, 0, 0, 0, 0, -1)))


def _local_month_start(ts: int) -> int:
    tm = time.localtime(ts)
    return int(time.mktime((tm.tm_year, tm.tm_mon, 1, 0, 0, 0, 0, 0, -1)))


def _window_flow(conn, station_id: int, start: int, end: int, base_max_age: int = 7200) -> dict:
    """Compute balance decrease (consumption) and increase (top-ups) in [start, end].

    A sample just before the boundary is used as a baseline when available. If
    it is older than base_max_age (e.g. long pause / app was off), it is ignored
    and coverage starts at the first success inside the window. Positive deltas
    are top-ups / credits, never negative consumption.
    """
    base = conn.execute(
        "SELECT ts,balance FROM samples WHERE station_id=? AND ok=1 AND balance IS NOT NULL"
        " AND ts<? ORDER BY ts DESC,id DESC LIMIT 1",
        (station_id, start),
    ).fetchone()
    if base is not None and (start - int(base["ts"]) > base_max_age or int(base["ts"]) > start):
        base = None
    rows = conn.execute(
        "SELECT ts,balance FROM samples WHERE station_id=? AND ok=1 AND balance IS NOT NULL"
        " AND ts>=? AND ts<=? ORDER BY ts,id",
        (station_id, start, end),
    ).fetchall()
    spend = 0.0
    increase = 0.0
    if base is not None:
        prev = float(base["balance"])
        seq = rows
    else:
        seq = rows[1:] if rows else []
        prev = float(rows[0]["balance"]) if rows else None
    for r in seq:
        b = float(r["balance"])
        if prev is not None:
            if b < prev - 1e-12:
                spend += prev - b
            elif b > prev + 1e-12:
                increase += b - prev
        prev = b
    first_ts = int(rows[0]["ts"]) if rows else None
    last_ts = int(rows[-1]["ts"]) if rows else None
    ref_ts = int(base["ts"]) if base is not None else first_ts
    observed = max(0, last_ts - ref_ts) if (last_ts is not None and ref_ts is not None) else 0
    return {
        "spend": spend, "increase": increase, "observed_seconds": observed,
        "points": len(rows) + (1 if base is not None else 0), "samples": len(rows),
        "first_ts": first_ts, "last_ts": last_ts, "baseline_used": base is not None,
    }


def _flow_summary(flow: dict, start: int) -> dict:
    obs_h = flow["observed_seconds"] / 3600.0
    avg_daily = None
    if obs_h >= 0.5:
        avg_daily = flow["spend"] / (obs_h / 24.0)
    has_rows = flow["first_ts"] is not None
    return {
        "spend": round(flow["spend"], 8), "increase": round(flow["increase"], 8),
        "observed_hours": round(obs_h, 2), "points": flow["points"],
        "avg_daily": round(avg_daily, 6) if avg_daily is not None else None,
        "covered_from": (start if flow["baseline_used"] else flow["first_ts"]) if has_rows else None,
        "complete_from_start": bool(flow["baseline_used"] and has_rows),
    }


def _last_topup(conn, station_id: int, window_start: int, now: int):
    """Latest material balance increase inside the forecast window (recharge/top-up).

    Small rounding/currency jitter is ignored: an increase must exceed both
    0.01 units and 0.5% of the previous balance. A top-up resets the burn-rate
    baseline; pre-top-up spending must not keep the station "critical".
    """
    rows = conn.execute(
        "SELECT id,ts,balance FROM samples WHERE station_id=? AND ok=1 AND balance IS NOT NULL"
        " AND ts>=? AND ts<=? ORDER BY ts,id",
        (station_id, window_start - 3600, now),
    ).fetchall()
    last = None
    for prev, cur in zip(rows, rows[1:]):
        pb, cb = float(prev["balance"]), float(cur["balance"])
        if cb - pb > max(0.01, abs(pb) * 0.005) and int(cur["ts"]) >= window_start:
            last = {"id": int(cur["id"]), "ts": int(cur["ts"]), "balance": cb}
    return last


def _post_topup_flow(conn, station_id: int, topup: dict, now: int) -> dict:
    """Consumption only after the top-up sample, which becomes the new baseline."""
    rows = conn.execute(
        "SELECT ts,balance FROM samples WHERE station_id=? AND ok=1 AND balance IS NOT NULL"
        " AND id>? AND ts<=? ORDER BY ts,id", (station_id, topup["id"], now)
    ).fetchall()
    prev = float(topup["balance"])
    spend = 0.0
    increase = 0.0
    for r in rows:
        b = float(r["balance"])
        if b < prev - 1e-12:
            spend += prev - b
        elif b > prev + 1e-12:
            increase += b - prev
        prev = b
    last_ts = int(rows[-1]["ts"]) if rows else topup["ts"]
    return {
        "spend": spend, "increase": increase, "observed_seconds": max(0, last_ts - topup["ts"]),
        "points": 1 + len(rows), "samples": len(rows),
        "first_ts": int(rows[0]["ts"]) if rows else None, "last_ts": last_ts, "baseline_used": True,
    }


def compute_forecast(conn, st, balance, now: int) -> dict:
    window_start = now - FORECAST_WINDOW_SECONDS
    topup = _last_topup(conn, st["id"], window_start, now)
    if topup is not None:
        flow = _post_topup_flow(conn, st["id"], topup, now)
        basis = "post_topup"
        early_span = FORECAST_TOPUP_MIN_SPAN_SECONDS
        alert_span = FORECAST_TOPUP_OBSERVE_SECONDS
    else:
        flow = _window_flow(conn, st["id"], window_start, now)
        basis = "24h"
        early_span = FORECAST_MIN_SPAN_SECONDS
        alert_span = FORECAST_ALERT_MIN_SPAN_SECONDS
    obs = flow["observed_seconds"]
    points = flow["points"]
    spend = flow["spend"]
    out = {
        "window_hours": FORECAST_WINDOW_SECONDS // 3600, "observed_hours": round(obs / 3600.0, 2),
        "points": points, "spend": round(spend, 8), "increase": round(flow["increase"], 8),
        "hourly_burn": None, "daily_burn": None, "days_remaining": None,
        "reason": "insufficient_data", "confidence": "none", "eligible_for_alert": False,
        "days_threshold": st["days_threshold"], "low_by_days": False,
        "alert_min_hours": FORECAST_ALERT_MIN_SPAN_SECONDS / 3600.0,
        "flow_basis": basis, "topup_ts": topup["ts"] if topup is not None else None,
        "observe_required_seconds": alert_span,
    }
    if points < 3 or obs < early_span:
        if topup is not None:
            out["reason"] = "post_topup_observing"
        return out
    if spend <= 1e-12:
        out.update({"hourly_burn": 0.0, "daily_burn": 0.0, "reason": "no_recent_consumption",
                    "confidence": "high" if obs >= 86400 else "medium" if obs >= 21600 else "low"})
        return out
    hourly = spend / (obs / 3600.0)
    days = None
    if balance is not None:
        days = max(float(balance), 0.0) / hourly / 24.0
    eligible = obs >= alert_span and days is not None
    confidence = "high" if obs >= 86400 else ("medium" if obs >= 21600 else "low")
    out.update({
        "hourly_burn": round(hourly, 8), "daily_burn": round(hourly * 24.0, 6),
        "days_remaining": round(days, 4) if days is not None else None,
        "reason": "ok", "confidence": confidence, "eligible_for_alert": bool(eligible),
    })
    if (eligible and st["days_threshold"] is not None and days is not None
            and days < float(st["days_threshold"])):
        out["low_by_days"] = True
    return out


def _median(values) -> float:
    vals = sorted(values)
    n = len(vals)
    if n == 0:
        return 0.0
    return float(vals[n // 2]) if n % 2 else float((vals[n // 2 - 1] + vals[n // 2]) / 2.0)


def compute_spike(conn, st, balance, now: int) -> dict:
    """Detect an abnormal 1-hour burn versus the median active-hour baseline.

    Baseline = completed hourly buckets over the previous 7d (or available
    coverage), excluding the latest rolling hour. Only positive-consumption
    buckets form the median so a mostly idle station does not get a zero
    baseline that would make every active hour look anomalous.
    """
    sid = st["id"]
    out = {
        "enabled": bool(st["spike_enabled"]), "is_spike": False, "reason": "disabled",
        "recent_spend": 0.0, "baseline_hourly": None, "baseline_hours": 0,
        "baseline_active_hours": 0, "baseline_coverage_hours": 0.0,
        "threshold": None, "threshold_by_baseline": None, "threshold_by_balance": None,
        "multiplier": SPIKE_MULTIPLIER, "min_balance_fraction": SPIKE_MIN_BALANCE_FRACTION,
        "baseline_days": SPIKE_BASELINE_DAYS, "min_baseline_hours": SPIKE_MIN_BASELINE_HOURS,
        "window_minutes": 60,
    }
    if not st["spike_enabled"]:
        return out
    recent_flow = _window_flow(conn, sid, now - 3600, now)
    recent = recent_flow["spend"]
    out["recent_spend"] = round(recent, 8)
    out["reason"] = "insufficient_data"
    earliest_row = conn.execute(
        "SELECT MIN(ts) AS m FROM samples WHERE station_id=? AND ok=1 AND balance IS NOT NULL", (sid,)
    ).fetchone()
    earliest = earliest_row["m"] if earliest_row else None
    baseline_end = ((now - 3600) // 3600) * 3600
    window_start = now - SPIKE_BASELINE_DAYS * 86400
    if earliest is None or baseline_end <= window_start:
        return out
    coverage_start = max(window_start, int(earliest))
    coverage_hours = max(0.0, (baseline_end - coverage_start) / 3600.0)
    out["baseline_coverage_hours"] = round(coverage_hours, 2)
    if coverage_hours < SPIKE_MIN_BASELINE_HOURS:
        return out
    bucket_start = (coverage_start // 3600) * 3600
    base = conn.execute(
        "SELECT ts,balance FROM samples WHERE station_id=? AND ok=1 AND balance IS NOT NULL"
        " AND ts<? ORDER BY ts DESC,id DESC LIMIT 1", (sid, bucket_start)
    ).fetchone()
    rows = conn.execute(
        "SELECT ts,balance FROM samples WHERE station_id=? AND ok=1 AND balance IS NOT NULL"
        " AND ts>=? AND ts<? ORDER BY ts,id", (sid, bucket_start, baseline_end)
    ).fetchall()
    buckets = {}
    if base is not None:
        prev = float(base["balance"])
        seq = rows
    else:
        prev = float(rows[0]["balance"]) if rows else None
        seq = rows[1:] if rows else []
    for r in seq:
        b = float(r["balance"])
        if prev is not None and b < prev - 1e-12:
            h = (int(r["ts"]) // 3600) * 3600
            buckets[h] = buckets.get(h, 0.0) + (prev - b)
        prev = b
    hours = int((baseline_end - bucket_start) // 3600)
    if hours <= 0:
        return out
    vals = [buckets.get(bucket_start + i * 3600, 0.0) for i in range(hours)]
    active = [v for v in vals if v > 1e-12]
    baseline_hourly = _median(active) if active else 0.0
    out.update({
        "baseline_hourly": round(baseline_hourly, 8), "baseline_hours": hours,
        "baseline_active_hours": len(active), "reason": "no_balance" if balance is None else "ok",
    })
    if balance is None:
        return out
    by_baseline = baseline_hourly * SPIKE_MULTIPLIER
    by_balance = max(0.0, float(balance)) * SPIKE_MIN_BALANCE_FRACTION
    threshold = max(by_baseline, by_balance)
    out.update({
        "threshold": round(threshold, 8), "threshold_by_baseline": round(by_baseline, 8),
        "threshold_by_balance": round(by_balance, 8),
        "is_spike": bool(recent > 1e-9 and recent + 1e-9 >= threshold),
    })
    return out


def compute_consumption(conn, st, balance, now: int) -> dict:
    day_start = _local_day_start(now)
    month_start = _local_month_start(now)
    today = _flow_summary(_window_flow(conn, st["id"], day_start, now), day_start)
    month = _flow_summary(_window_flow(conn, st["id"], month_start, now), month_start)
    week_start = now - 7 * 86400
    week = _flow_summary(_window_flow(conn, st["id"], week_start, now), week_start)
    return {
        "unit": st["unit"] or "",
        "forecast": compute_forecast(conn, st, balance, now),
        "spike": compute_spike(conn, st, balance, now),
        "today": today, "month": month, "week": week,
    }


def suggested_floor_for_unit(unit: str) -> float:
    """Suggested amount floor for new/unconfigured stations (assessment only; never auto-alerts)."""
    u = (unit or "").strip().upper()
    if u in ("", "¥", "￥", "CNY", "$", "USD"):
        return 1.0
    return 100.0


def assess_station_health(st, balance, cons: dict, read_status: str) -> dict:
    """Separate balance health from transport/read status.

    Suggested floors only assess unconfigured stations; they never create alerts.
    Health codes: critical / triggered / near / unprotected_low / unprotected / sufficient.
    """
    unit = st["unit"] or ""
    suggested = suggested_floor_for_unit(unit)
    floor = float(st["low_threshold"]) if st["low_threshold"] is not None else None
    days_thr = float(st["days_threshold"]) if st["days_threshold"] is not None else None
    fc = cons.get("forecast") or {}
    days = fc.get("days_remaining") if (fc.get("reason") == "ok" and fc.get("eligible_for_alert")) else None
    bal = float(balance) if balance is not None else None
    amount_trig = floor is not None and bal is not None and bal <= floor + 1e-12
    amount_near = floor is not None and bal is not None and not amount_trig and bal <= floor * 1.5 + 1e-12
    days_trig = days is not None and days_thr is not None and days < days_thr - 1e-12
    days_crit = days is not None and days <= 1.0 + 1e-12
    days_near = days is not None and days_thr is not None and not days_trig and days <= days_thr + 2.0 + 1e-12
    critical = amount_trig or days_crit
    near = (not critical) and (amount_near or days_near)
    notify_active = bool(floor is not None or (days_thr is not None and days is not None))
    low_band = bal is not None and bal <= suggested * 1.5 + 1e-12
    if critical:
        health = "critical"
    elif days_trig:
        health = "triggered"
    elif near:
        health = "near"
    elif floor is None and (days_thr is None or days is None):
        health = "unprotected_low" if low_band else "unprotected"
    elif days is not None or floor is not None:
        health = "sufficient"
    else:
        health = "unprotected"
    if floor is None:
        rule_warning = ("未设金额线 · 当前仅按可用天数提醒" if notify_active
                        else "未设金额线 · 当前不会提醒")
    else:
        rule_warning = None
    # Urgency ordering: dangerous/actionable first, unassessed next, healthy last.
    if read_status in ("paused", "unbound", "pending"):
        bucket = 7
    elif health == "critical":
        bucket = 0
    elif health == "triggered":
        bucket = 1
    elif health == "unprotected_low":
        bucket = 2
    elif read_status in ("auth", "error"):
        bucket = 3
    elif health == "near":
        bucket = 4
    elif health == "unprotected":
        bucket = 5
    else:
        bucket = 6
    if days is not None:
        urgency = float(days)
    elif floor is not None and bal is not None and floor > 0:
        urgency = max(bal, 0.0) / floor
    elif bal is not None:
        urgency = max(bal, 0.0) / suggested
    else:
        urgency = 1e9
    return {
        "health": health, "notify_active": notify_active,
        "no_amount_floor": floor is None, "suggested_floor": suggested,
        "amount_triggered": bool(amount_trig), "amount_near": bool(amount_near),
        "days_triggered": bool(days_trig), "days_near": bool(days_near),
        "days_critical": bool(days_crit), "forecast_days_usable": days is not None,
        "rule_warning": rule_warning,
        "sort_bucket": bucket, "sort_urgency": round(float(urgency), 6),
    }


def overview_payload():
    conn = db()
    rows = conn.execute("SELECT * FROM stations ORDER BY sort,id").fetchall()
    latest_attempt_at = 0
    ranked = []
    now = int(time.time())
    for st in rows:
        sid = st["id"]
        last_attempt = conn.execute(
            "SELECT ts,ok,balance,error,error_kind FROM samples WHERE station_id=? ORDER BY id DESC LIMIT 1",
            (sid,),
        ).fetchone()
        last_ok = conn.execute(
            "SELECT ts,balance,detail FROM samples WHERE station_id=? AND ok=1 ORDER BY id DESC LIMIT 1",
            (sid,),
        ).fetchone()
        count = conn.execute("SELECT COUNT(*) c FROM samples WHERE station_id=?", (sid,)).fetchone()["c"]
        bal = last_ok["balance"] if last_ok else None
        cons = compute_consumption(conn, st, bal, now)
        configured = not (st["adapter"] in EXTERNAL_ADAPTERS and not _clean_token(st["token"]))
        enabled = bool(st["enabled"])
        read_status = "pending"
        error = None
        error_kind = None
        if not enabled:
            read_status = "paused"
        elif not configured:
            read_status = "unbound"
        elif last_attempt is None:
            read_status = "pending"
        elif not last_attempt["ok"]:
            error = last_attempt["error"]
            error_kind = last_attempt["error_kind"]
            read_status = "auth" if error_kind == "auth" else "error"
        else:
            read_status = "ok"
        if last_attempt is not None:
            latest_attempt_at = max(latest_attempt_at, last_attempt["ts"])
        recent_cutoff = now - 86400
        recent_failures = conn.execute(
            "SELECT COUNT(*) n FROM samples WHERE station_id=? AND ok=0 AND ts>=?", (sid, recent_cutoff)
        ).fetchone()["n"]
        last_fail = conn.execute(
            "SELECT ts,error_kind FROM samples WHERE station_id=? AND ok=0 AND ts>=? ORDER BY id DESC LIMIT 1",
            (sid, recent_cutoff),
        ).fetchone()
        recent_rows = conn.execute(
            "SELECT ok FROM samples WHERE station_id=? ORDER BY id DESC LIMIT 50", (sid,)
        ).fetchall()
        consecutive_successes = 0
        for rr in recent_rows:
            if rr["ok"]:
                consecutive_successes += 1
            else:
                break
        health_info = assess_station_health(st, bal, cons, read_status)
        detail = {}
        if last_ok and last_ok["detail"]:
            try:
                detail = json.loads(last_ok["detail"])
            except Exception:
                detail = {}
        view = {
            "id": sid,
            "adapter": st["adapter"],
            "module": st["module"],
            "name": st["name"],
            "base_url": st["base_url"],
            "unit": st["unit"],
            "low_threshold": st["low_threshold"],
            "days_threshold": st["days_threshold"],
            "spike_enabled": bool(st["spike_enabled"]),
            "rate_enabled": bool(st["rate_enabled"]),
            "supports_rates": st["adapter"] in RATE_COLLECTORS,
            "enabled": enabled,
            "builtin": bool(st["builtin"]),
            "configured": configured,
            "has_token": bool(_clean_token(st["token"])),
            "has_refresh_token": bool(_clean_token(st["refresh_token"])),
            # `status` is now explicitly the read/transport status, kept for compatibility.
            "status": read_status, "read_status": read_status,
            "balance": bal,
            "balance_display": fmt_balance(bal, st["unit"]),
            "meta": detail,
            "error": error,
            "error_kind": error_kind,
            "last_attempt": last_attempt["ts"] if last_attempt else None,
            "last_ok": last_ok["ts"] if last_ok else None,
            "samples": count,
            "recent_failures": int(recent_failures),
            "consecutive_successes": consecutive_successes,
            "last_failure": ({"ts": last_fail["ts"], "error_kind": last_fail["error_kind"]}
                             if last_fail is not None else None),
            "consumption": cons,
        }
        view.update(health_info)
        ranked.append(((view["sort_bucket"], view["sort_urgency"], st["sort"], sid), view))
    balance_alerts_sent_24h = int(conn.execute(
        "SELECT COUNT(*) n FROM alert_logs WHERE ok=1 AND ts>=?"
        " AND event IN ('low_enter','low_remind','recovered')", (now - 86400,)
    ).fetchone()["n"])
    conn.close()
    stations = [v for _, v in sorted(ranked, key=lambda x: x[0])]

    def count_health(*names):
        return sum(1 for x in stations if x["health"] in names)
    return {
        "server_time": int(time.time()),
        "poll_seconds": POLL_SECONDS,
        "latest_attempt_at": latest_attempt_at or None,
        "summary": {
            "total": len(stations),
            "critical": count_health("critical"), "triggered": count_health("triggered"),
            "near": count_health("near"), "sufficient": count_health("sufficient"),
            "unprotected": count_health("unprotected"), "unprotected_low": count_health("unprotected_low"),
            "read_ok": sum(1 for x in stations if x["read_status"] == "ok"),
            "read_attention": sum(1 for x in stations if x["read_status"] in ("auth", "error")),
            "read_issues": sum(1 for x in stations if x["recent_failures"] > 0 and x["consecutive_successes"] < 2),
            "no_amount_floor": sum(1 for x in stations if x["low_threshold"] is None),
            "balance_alerts_sent_24h": balance_alerts_sent_24h,
            "unbound": sum(1 for x in stations if x["read_status"] == "unbound"),
            "pending": sum(1 for x in stations if x["read_status"] == "pending"),
            "paused": sum(1 for x in stations if x["read_status"] == "paused"),
        },
        "stations": stations,
    }


def _validate_range(range_key: str) -> str:
    if range_key not in RANGE_SECONDS:
        raise ValueError("range 仅支持 24h / 7d / 30d")
    return range_key


def history_payload(sid: int, range_key: str = "24h"):
    range_key = _validate_range(range_key)
    conn = db()
    st = station_by_id(conn, sid)
    if not st:
        conn.close()
        return None
    now = int(time.time())
    start = now - RANGE_SECONDS[range_key]
    rows = conn.execute(
        "SELECT id,ts,ok,balance,error,error_kind FROM samples WHERE station_id=? AND ts>=? AND ts<=?"
        " ORDER BY ts,id",
        (sid, start, now),
    ).fetchall()
    ok_all = [r for r in rows if r["ok"] and r["balance"] is not None]
    pts = ok_all
    if len(pts) > MAX_CHART_POINTS:
        step = (len(pts) + MAX_CHART_POINTS - 1) // MAX_CHART_POINTS
        pts = pts[::step]
        if pts[-1]["id"] != ok_all[-1]["id"]:
            pts.append(ok_all[-1])
    recent = list(reversed(rows[-16:]))
    stat = _flow_summary(_window_flow(conn, sid, start, now), start)
    conn.close()
    stat.update({"range": range_key, "attempts": len(rows), "successes": len(ok_all)})
    ok_vals = [float(r["balance"]) for r in ok_all]
    return {
        "station": {"id": st["id"], "name": st["name"], "unit": st["unit"], "adapter": st["adapter"],
                    "module": st["module"], "low_threshold": st["low_threshold"],
                    "days_threshold": st["days_threshold"]},
        "range": range_key, "range_label": RANGE_LABELS[range_key],
        "range_start": start, "range_end": now,
        "samples": [{"ts": r["ts"], "ok": True, "balance": r["balance"]} for r in pts],
        "failures": [{"ts": r["ts"], "error_kind": r["error_kind"]} for r in rows if not r["ok"]],
        "recent": [{"ts": r["ts"], "ok": bool(r["ok"]), "balance": r["balance"],
                    "error": r["error"], "error_kind": r["error_kind"]} for r in recent],
        "consumption": stat,
        "low_balance": min(ok_vals) if ok_vals else None,
        "high_balance": max(ok_vals) if ok_vals else None,
    }


def history_csv(sid: int, range_key: str = "24h"):
    range_key = _validate_range(range_key)
    conn = db()
    st = station_by_id(conn, sid)
    if not st:
        conn.close()
        return None
    now = int(time.time())
    start = now - RANGE_SECONDS[range_key]
    rows = conn.execute(
        "SELECT ts,ok,balance,error,error_kind FROM samples WHERE station_id=? AND ts>=? AND ts<=?"
        " ORDER BY ts,id",
        (sid, start, now),
    ).fetchall()
    conn.close()
    buf = io.StringIO(newline="")
    writer = csv.writer(buf, lineterminator="\r\n")
    writer.writerow(["时间", "时间戳", "状态", "余额", "单位", "错误类型", "错误信息"])
    for r in rows:
        bal = "" if r["balance"] is None else format(float(r["balance"]), ".12g")
        writer.writerow([
            time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(r["ts"])),
            r["ts"], "成功" if r["ok"] else "失败", bal, st["unit"] or "",
            r["error_kind"] or "", r["error"] or "",
        ])
    return buf.getvalue().encode("utf-8-sig")


def test_generic_station(data: dict) -> dict:
    adapter = str(data.get("adapter") or "")
    if adapter not in GENERIC_ADAPTERS:
        raise ValueError("请选择站点类型：NewAPI 系或 Sub2API 系")
    base = normalize_site_url(data.get("base_url"), adapter)
    token = _clean_token(str(data.get("token") or ""))
    if not token:
        raise ValueError("请填写 Access Token")
    refresh = _clean_token(str(data.get("refresh_token") or ""))
    tmp = {"id": 0, "adapter": adapter, "base_url": base, "token": token,
           "refresh_token": refresh, "unit": "$", "low_threshold": None, "enabled": 1}
    try:
        result = COLLECTORS[adapter](tmp)
    except AdapterError as e:
        return {"ok": False, "error": str(e)}
    if isinstance(result, tuple) and len(result) == 3:
        balance, detail, unit = result
    else:
        balance, detail = result
        unit = "$"
    return {"ok": True, "balance": float(balance), "unit": unit,
            "balance_display": fmt_balance(float(balance), unit or "$"), "meta": detail}


def create_station(data: dict) -> int:
    name = str(data.get("name") or "").strip()
    if not name:
        raise ValueError("请填写站点名称")
    if len(name) > 40:
        raise ValueError("站点名称最多 40 个字符")
    adapter = str(data.get("adapter") or "")
    if adapter not in GENERIC_ADAPTERS:
        raise ValueError("站点类型只支持 NewAPI 系或 Sub2API 系")
    try:
        base = normalize_site_url(data.get("base_url"), adapter)
    except AdapterError as e:
        raise ValueError(str(e))
    token = _clean_token(str(data.get("token") or ""))
    if not token:
        raise ValueError("请填写 Access Token")
    refresh = _clean_token(str(data.get("refresh_token") or ""))
    if "low_threshold" not in data:
        # New external stations get a conservative default amount floor;
        # existing stations are never backfilled silently. Explicit null/"" disables it.
        threshold = 1.0
    else:
        raw_thr = data.get("low_threshold")
        if raw_thr in (None, ""):
            threshold = None
        else:
            try:
                threshold = float(raw_thr)
            except (TypeError, ValueError):
                raise ValueError("低余额提醒线必须是数字")
            if threshold < 0:
                raise ValueError("低余额提醒线不能为负数")
    raw_days = data.get("days_threshold", DEFAULT_DAYS_THRESHOLD)
    if raw_days in (None, ""):
        days_threshold = None
    else:
        try:
            days_threshold = float(raw_days)
        except (TypeError, ValueError):
            raise ValueError("预计可用天数提醒线必须是数字")
        if days_threshold <= 0 or days_threshold > 365:
            raise ValueError("预计可用天数提醒线需在 0–365 天之间")
    spike_enabled = 1 if data.get("spike_enabled", True) else 0
    rate_enabled = 1 if data.get("rate_enabled", True) else 0
    conn = db()
    try:
        dup = conn.execute("SELECT id FROM stations WHERE lower(name)=lower(?)", (name,)).fetchone()
        if dup:
            raise ValueError("已有同名站点「%s」，请换一个名称" % name)
        sort = int(conn.execute("SELECT COALESCE(MAX(sort),0)+10 FROM stations").fetchone()[0])
        now = int(time.time())
        cur = conn.execute(
            "INSERT INTO stations(adapter,module,name,base_url,token,refresh_token,unit,low_threshold,"
            "days_threshold,spike_enabled,rate_enabled,enabled,sort,builtin,created_at,updated_at)"
            " VALUES(?, 'external', ?, ?, ?, ?, '$', ?, ?, ?, ?, 1, ?, 0, ?, ?)",
            (adapter, name, base, token, refresh, threshold, days_threshold, spike_enabled,
             rate_enabled, sort, now, now),
        )
        conn.commit()
        return int(cur.lastrowid)
    finally:
        conn.close()


def delete_station(sid: int) -> tuple[int, str | None]:
    conn = db()
    try:
        st = station_by_id(conn, sid)
        if st is None:
            return 404, "站点不存在"
        if st["builtin"]:
            return 400, "内置站点不能删除，可以暂停监控"
        conn.execute("DELETE FROM samples WHERE station_id=?", (sid,))
        conn.execute("DELETE FROM alert_state WHERE station_id=?", (sid,))
        conn.execute("DELETE FROM stations WHERE id=?", (sid,))
        conn.commit()
        return 200, None
    finally:
        conn.close()


def test_alert_channel(channel_id: int):
    conn = db()
    ch = conn.execute("SELECT * FROM alert_channels WHERE id=?", (channel_id,)).fetchone()
    conn.close()
    if ch is None:
        return None
    title = "Relay Radar · 测试通知"
    body = "这是一条来自 Relay Radar 的测试通知。收到它说明该通知渠道配置成功。"
    payload = {"event": "test", "event_label": EVENT_LABELS["test"], "title": title, "message": body,
               "station": None, "timestamp": int(time.time()), "source": "relay-radar"}
    ok, attempts, error = deliver_alert(ch, title, body, payload)
    _record_alert_log(ch, "test", None, title, ok, attempts, error)
    return {"ok": ok, "attempts": attempts, "error": error}


def telegram_discover(bot_token: str) -> dict:
    """Use getMe + getUpdates to discover chat IDs the bot has recently seen."""
    token = str(bot_token or "").strip()
    if not token or len(token) > 256 or ":" not in token or any(ch.isspace() for ch in token):
        raise ValueError("Bot Token 格式无效（应类似 123456:ABC...）")

    def call(method: str, query: str = ""):
        try:
            data = http_json("https://api.telegram.org/bot%s/%s%s" % (token, method, query),
                             None, use_proxy=True, timeout=15)
        except AdapterError as e:
            if e.status == 401:
                raise ValueError("Bot Token 无效或已失效（Telegram 401）")
            if e.status == 409:
                raise ValueError("该 Bot 设置了 Webhook，无法用 getUpdates 自动检测；请先在 @BotFather 清除 Webhook，或手动填 Chat ID")
            raise ValueError("Telegram 请求失败：%s" % str(e)[:160])
        if not isinstance(data, dict) or not data.get("ok"):
            desc = data.get("description") if isinstance(data, dict) else "返回异常"
            raise ValueError("Telegram 返回失败：%s" % str(desc)[:180])
        return data.get("result")

    me = call("getMe")
    if not isinstance(me, dict):
        raise ValueError("Telegram getMe 返回异常")
    updates = call("getUpdates", "?timeout=0&limit=100")
    chats = []
    seen = set()
    if isinstance(updates, list):
        for u in reversed(updates):
            if not isinstance(u, dict):
                continue
            msg = (u.get("message") or u.get("edited_message") or u.get("channel_post")
                   or u.get("edited_channel_post") or u.get("my_chat_member") or u.get("chat_member") or {})
            chat = msg.get("chat") if isinstance(msg, dict) else None
            if not isinstance(chat, dict):
                cb = u.get("callback_query")
                chat = ((cb.get("message") or {}).get("chat") if isinstance(cb, dict) else None)
            if not isinstance(chat, dict) or chat.get("id") is None:
                continue
            cid = str(chat["id"])
            if cid in seen:
                continue
            seen.add(cid)
            if chat.get("title"):
                title = str(chat["title"])
            elif chat.get("username"):
                title = "@" + str(chat["username"])
            else:
                title = " ".join(str(x) for x in (chat.get("first_name"), chat.get("last_name")) if x) or cid
            chats.append({"id": cid, "type": str(chat.get("type") or ""),
                          "title": title, "username": str(chat.get("username") or "")})
    chats.sort(key=lambda c: 0 if c["type"] == "private" else 1)
    return {
        "ok": True,
        "bot": {"id": me.get("id"), "username": str(me.get("username") or ""),
                "first_name": str(me.get("first_name") or "")},
        "chats": chats[:20],
    }


# --------------------------------------------------------------------------
# HTTP server
# --------------------------------------------------------------------------

def _json_bytes(obj) -> bytes:
    return json.dumps(obj, ensure_ascii=False).encode("utf-8")


class Handler(BaseHTTPRequestHandler):
    server_version = "RelayRadar/0.2"

    def log_message(self, fmt, *args):
        sys.stderr.write("[http] %s %s\n" % (self.address_string(), fmt % args))

    def _send(self, code: int, body: bytes, ctype: str = "application/json; charset=utf-8", extra=None):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        if extra:
            for k, v in extra.items():
                self.send_header(k, v)
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def _json(self, code: int, obj):
        self._send(code, _json_bytes(obj), extra={"Cache-Control": "no-store"})

    def _error(self, code: int, message: str):
        self._json(code, {"error": message})

    def _read_json(self):
        try:
            n = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            n = 0
        if n <= 0 or n > 64 * 1024:
            return None
        try:
            return json.loads(self.rfile.read(n).decode("utf-8"))
        except Exception:
            return None

    # ---- auth ----
    def _auth(self):
        header = self.headers.get("Authorization") or ""
        if not header.startswith("Bearer "):
            return None
        token = header[7:].strip()
        if not token:
            return None
        conn = db()
        row = conn.execute("SELECT token,expires_at FROM sessions WHERE token=?", (token,)).fetchone()
        conn.close()
        if not row or row["expires_at"] < int(time.time()):
            return None
        return token

    def _require_auth(self):
        if not self._auth():
            self._error(401, "未登录或登录已过期")
            return False
        return True

    # ---- routes ----
    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path
        qs = parse_qs(parsed.query)
        if path == "/api/health":
            self._json(200, {"ok": True, "app": "relay-radar", "version": "0.2.0",
                             "time": int(time.time()), "poll_seconds": POLL_SECONDS})
            return
        if path == "/api/overview":
            if not self._require_auth():
                return
            self._json(200, overview_payload())
            return
        if path == "/api/alerts":
            if not self._require_auth():
                return
            self._json(200, alerts_payload())
            return
        if path == "/api/rates":
            if not self._require_auth():
                return
            self._json(200, rates_payload())
            return
        if path == "/api/prices":
            if not self._require_auth():
                return
            self._json(200, prices_payload())
            return
        m = re.fullmatch(r"/api/stations/(\d+)/history(?:\.csv)?", path)
        if m:
            if not self._require_auth():
                return
            sid = int(m.group(1))
            range_key = (qs.get("range") or ["24h"])[0]
            csv_mode = path.endswith(".csv")
            try:
                data = history_csv(sid, range_key) if csv_mode else history_payload(sid, range_key)
            except ValueError as e:
                self._error(400, str(e))
                return
            if data is None:
                self._error(404, "站点不存在")
            elif csv_mode:
                self._send(200, data, ctype="text/csv; charset=utf-8", extra={
                    "Content-Disposition": 'attachment; filename="relay-radar-%d-%s.csv"' % (sid, range_key)})
            else:
                self._json(200, data)
            return
        # static files
        if path in ("/", "/index.html"):
            rel = "index.html"
        else:
            rel = path.lstrip("/")
        fp = (STATIC_DIR / rel).resolve()
        try:
            fp.relative_to(STATIC_DIR.resolve())
        except ValueError:
            self._error(404, "not found")
            return
        if not fp.is_file():
            self._error(404, "not found")
            return
        ctype = mimetypes.guess_type(str(fp))[0] or "application/octet-stream"
        if ctype.startswith("text/") or ctype in ("application/javascript", "application/json"):
            ctype += "; charset=utf-8"
        body = fp.read_bytes()
        self._send(200, body, ctype=ctype)

    def do_POST(self):
        path = urlparse(self.path).path
        if path == "/api/login":
            data = self._read_json() or {}
            pw = str(data.get("password") or "")
            if not PANEL_PASSWORD or not hmac.compare_digest(pw, PANEL_PASSWORD):
                # tiny delay makes brute-force a bit more expensive
                time.sleep(0.4)
                self._error(401, "口令不正确")
                return
            token = secrets.token_urlsafe(32)
            now = int(time.time())
            conn = db()
            conn.execute("DELETE FROM sessions WHERE expires_at < ?", (now,))
            conn.execute("INSERT INTO sessions(token,created_at,expires_at) VALUES(?,?,?)",
                         (token, now, now + SESSION_TTL))
            conn.commit()
            conn.close()
            self._json(200, {"ok": True, "token": token})
            return
        if path == "/api/logout":
            token = self._auth()
            if token:
                conn = db()
                conn.execute("DELETE FROM sessions WHERE token=?", (token,))
                conn.commit()
                conn.close()
            self._json(200, {"ok": True})
            return
        if path == "/api/refresh":
            if not self._require_auth():
                return
            data = self._read_json() or {}
            sid = data.get("id")
            if not REFRESH_LOCK.acquire(timeout=1):
                self._error(409, "刷新正在进行，请稍后再试")
                return
            try:
                if sid is None:
                    refresh_all()
                else:
                    try:
                        sid = int(sid)
                    except (TypeError, ValueError):
                        self._error(400, "id 无效")
                        return
                    conn = db()
                    exists = station_by_id(conn, sid) is not None
                    conn.close()
                    if not exists:
                        self._error(404, "站点不存在")
                        return
                    refresh_station(sid)
            finally:
                REFRESH_LOCK.release()
            self._json(200, overview_payload())
            return
        # Everything below this line requires an authenticated session.
        if not self._require_auth():
            return
        if path == "/api/rates/refresh":
            data = self._read_json() or {}
            sid = data.get("id")
            if not RATE_LOCK.acquire(timeout=1):
                self._error(409, "倍率刷新正在进行，请稍后再试")
                return
            try:
                if sid is None:
                    sync_all_rates()
                else:
                    try:
                        sid = int(sid)
                    except (TypeError, ValueError):
                        self._error(400, "id 无效")
                        return
                    conn = db()
                    exists = station_by_id(conn, sid) is not None
                    conn.close()
                    if not exists:
                        self._error(404, "站点不存在")
                        return
                    sync_station_rates(sid)
            finally:
                RATE_LOCK.release()
            self._json(200, rates_payload())
            return
        if path == "/api/prices/refresh":
            data = self._read_json() or {}
            sid = data.get("id")
            if not PRICE_LOCK.acquire(timeout=1):
                self._error(409, "模型报价刷新正在进行，请稍后再试")
                return
            try:
                if sid is None:
                    sync_all_prices()
                else:
                    try:
                        sid = int(sid)
                    except (TypeError, ValueError):
                        self._error(400, "id 无效")
                        return
                    conn = db()
                    exists = station_by_id(conn, sid) is not None
                    conn.close()
                    if not exists:
                        self._error(404, "站点不存在")
                        return
                    sync_station_prices(sid)
            finally:
                PRICE_LOCK.release()
            self._json(200, prices_payload())
            return
        if path == "/api/alerts/telegram/discover":
            data = self._read_json()
            if not isinstance(data, dict):
                self._error(400, "请求体无效")
                return
            try:
                result = telegram_discover(data.get("bot_token") or "")
            except ValueError as e:
                self._error(400, str(e))
                return
            self._json(200, result)
            return
        if path == "/api/stations/test":
            data = self._read_json()
            if not isinstance(data, dict):
                self._error(400, "请求体无效")
                return
            try:
                self._json(200, test_generic_station(data))
            except ValueError as e:
                self._error(400, str(e))
            except AdapterError as e:
                self._json(200, {"ok": False, "error": str(e)})
            return
        if path == "/api/stations":
            data = self._read_json()
            if not isinstance(data, dict):
                self._error(400, "请求体无效")
                return
            try:
                sid = create_station(data)
            except ValueError as e:
                self._error(400, str(e))
                return
            self._json(200, {"ok": True, "id": sid})
            return
        if path == "/api/alerts/channels":
            data = self._read_json()
            if not isinstance(data, dict):
                self._error(400, "请求体无效")
                return
            name = str(data.get("name") or "").strip()
            kind = str(data.get("kind") or "").strip().lower()
            if not name or len(name) > 40:
                self._error(400, "通知渠道名称需为 1-40 个字符")
                return
            try:
                cfg = validate_channel_config(kind, data.get("config") or {})
            except ValueError as e:
                self._error(400, str(e))
                return
            enabled = 1 if data.get("enabled", True) else 0
            now = int(time.time())
            conn = db()
            cur = conn.execute(
                "INSERT INTO alert_channels(name,kind,config,enabled,created_at,updated_at) VALUES(?,?,?,?,?,?)",
                (name, kind, json.dumps(cfg, ensure_ascii=False), enabled, now, now),
            )
            conn.commit()
            cid = int(cur.lastrowid)
            conn.close()
            self._json(200, {"ok": True, "id": cid})
            return
        m = re.fullmatch(r"/api/alerts/channels/(\d+)/test", path)
        if m:
            result = test_alert_channel(int(m.group(1)))
            if result is None:
                self._error(404, "通知渠道不存在")
            else:
                self._json(200, result)
            return
        m = re.fullmatch(r"/api/alerts/channels/(\d+)", path)
        if m:
            cid = int(m.group(1))
            data = self._read_json()
            if not isinstance(data, dict):
                self._error(400, "请求体无效")
                return
            conn = db()
            ch = conn.execute("SELECT * FROM alert_channels WHERE id=?", (cid,)).fetchone()
            if ch is None:
                conn.close()
                self._error(404, "通知渠道不存在")
                return
            sets = []
            vals = []
            if "name" in data:
                name = str(data.get("name") or "").strip()
                if not name or len(name) > 40:
                    conn.close()
                    self._error(400, "通知渠道名称需为 1-40 个字符")
                    return
                sets.append("name=?")
                vals.append(name)
            if "enabled" in data:
                enabled = 1 if data.get("enabled") else 0
                sets.append("enabled=?")
                vals.append(enabled)
                if not enabled:
                    conn.execute("DELETE FROM alert_state WHERE channel_id=?", (cid,))
            if "config" in data:
                try:
                    old_cfg = json.loads(ch["config"] or "{}")
                except Exception:
                    old_cfg = {}
                try:
                    new_cfg = validate_channel_config(ch["kind"], data.get("config") or {}, existing=old_cfg)
                except ValueError as e:
                    conn.close()
                    self._error(400, str(e))
                    return
                sets.append("config=?")
                vals.append(json.dumps(new_cfg, ensure_ascii=False))
            if sets:
                sets.append("updated_at=?")
                vals.append(int(time.time()))
                vals.append(cid)
                conn.execute("UPDATE alert_channels SET " + ", ".join(sets) + " WHERE id=?", vals)
                conn.commit()
            conn.close()
            self._json(200, {"ok": True})
            return
        m = re.fullmatch(r"/api/stations/(\d+)", path)
        if m:
            if not self._require_auth():
                return
            data = self._read_json()
            if not isinstance(data, dict):
                self._error(400, "请求体无效")
                return
            sid = int(m.group(1))
            conn = db()
            st = station_by_id(conn, sid)
            if st is None:
                conn.close()
                self._error(404, "站点不存在")
                return
            sets = []
            vals = []
            new_enabled = bool(st["enabled"])
            new_low = st["low_threshold"]
            new_days = st["days_threshold"]
            new_spike = bool(st["spike_enabled"])
            new_rate = bool(st["rate_enabled"])
            if "name" in data:
                name = str(data.get("name") or "").strip()
                if not name or len(name) > 40:
                    conn.close()
                    self._error(400, "站点名称需为 1-40 个字符")
                    return
                dup = conn.execute(
                    "SELECT id FROM stations WHERE lower(name)=lower(?) AND id<>?", (name, sid)
                ).fetchone()
                if dup:
                    conn.close()
                    self._error(400, "已有同名站点「%s」，请换一个名称" % name)
                    return
                sets.append("name=?"); vals.append(name)
            if "enabled" in data:
                new_enabled = bool(data.get("enabled"))
                sets.append("enabled=?"); vals.append(1 if new_enabled else 0)
            if not st["builtin"] and "base_url" in data:
                try:
                    base = normalize_site_url(data.get("base_url"), st["adapter"])
                except AdapterError as e:
                    conn.close()
                    self._error(400, str(e))
                    return
                sets.append("base_url=?"); vals.append(base)
            if "unit" in data:
                unit = str(data.get("unit") or "").strip()[:16]
                sets.append("unit=?"); vals.append(unit)
            if "low_threshold" in data:
                raw = data.get("low_threshold")
                if raw in (None, ""):
                    sets.append("low_threshold=NULL")
                    new_low = None
                else:
                    try:
                        threshold = float(raw)
                        if threshold < 0:
                            raise ValueError
                        sets.append("low_threshold=?"); vals.append(threshold); new_low = threshold
                    except (TypeError, ValueError):
                        self._error(400, "低余额阈值必须是数字")
                        conn.close(); return
            if "days_threshold" in data:
                raw = data.get("days_threshold")
                if raw in (None, ""):
                    sets.append("days_threshold=NULL")
                    new_days = None
                else:
                    try:
                        day_threshold = float(raw)
                        if day_threshold <= 0 or day_threshold > 365:
                            raise ValueError
                        sets.append("days_threshold=?"); vals.append(day_threshold); new_days = day_threshold
                    except (TypeError, ValueError):
                        self._error(400, "预计可用天数提醒线需在 0–365 天之间")
                        conn.close(); return
            if "spike_enabled" in data:
                new_spike = bool(data.get("spike_enabled"))
                sets.append("spike_enabled=?"); vals.append(1 if new_spike else 0)
            if "rate_enabled" in data:
                new_rate = bool(data.get("rate_enabled"))
                sets.append("rate_enabled=?"); vals.append(1 if new_rate else 0)
            if st["adapter"] in EXTERNAL_ADAPTERS:
                if "token" in data and str(data.get("token") or "").strip():
                    sets.append("token=?"); vals.append(_clean_token(str(data["token"])))
                if "refresh_token" in data and str(data.get("refresh_token") or "").strip():
                    sets.append("refresh_token=?"); vals.append(_clean_token(str(data["refresh_token"])))
                if data.get("clear_token"):
                    sets.append("token=''"); sets.append("refresh_token=''")
            if sets:
                sets.append("updated_at=?"); vals.append(int(time.time())); vals.append(sid)
                conn.execute("UPDATE stations SET " + ", ".join(sets) + " WHERE id=?", vals)
            clear_all = not new_enabled
            clear_balance = bool(new_enabled and new_low is None and new_days is None)
            clear_spike = bool(new_enabled and not new_spike)
            if clear_all:
                conn.execute("DELETE FROM alert_state WHERE station_id=?", (sid,))
            else:
                if clear_balance:
                    conn.execute("DELETE FROM alert_state WHERE station_id=? AND scope='balance'", (sid,))
                if clear_spike:
                    conn.execute("DELETE FROM alert_state WHERE station_id=? AND scope='spike'", (sid,))
            if sets or clear_all or clear_balance or clear_spike:
                conn.commit()
            conn.close()
            self._json(200, {"ok": True})
            return
        self._error(404, "not found")

    def do_DELETE(self):
        path = urlparse(self.path).path
        if not self._require_auth():
            return
        m = re.fullmatch(r"/api/stations/(\d+)", path)
        if m:
            code, err = delete_station(int(m.group(1)))
            if err:
                self._error(code, err)
            else:
                self._json(200, {"ok": True})
            return
        m = re.fullmatch(r"/api/alerts/channels/(\d+)", path)
        if m:
            cid = int(m.group(1))
            conn = db()
            ch = conn.execute("SELECT id FROM alert_channels WHERE id=?", (cid,)).fetchone()
            if ch is None:
                conn.close()
                self._error(404, "通知渠道不存在")
                return
            conn.execute("DELETE FROM alert_state WHERE channel_id=?", (cid,))
            conn.execute("DELETE FROM alert_channels WHERE id=?", (cid,))
            conn.commit()
            conn.close()
            self._json(200, {"ok": True})
            return
        self._error(404, "not found")


def main():
    if not PANEL_PASSWORD:
        print("RELAY_RADAR_PASSWORD is required", file=sys.stderr)
        sys.exit(2)
    os.umask(0o077)
    init_db()
    threading.Thread(target=auto_loop, name="auto-collector", daemon=True).start()
    threading.Thread(target=rate_loop, name="rate-monitor", daemon=True).start()
    threading.Thread(target=price_loop, name="price-monitor", daemon=True).start()
    threading.Thread(target=alert_worker, name="alert-worker", daemon=True).start()
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    server.daemon_threads = True
    print("Relay Radar listening on http://%s:%d (poll every %ss)" % (HOST, PORT, POLL_SECONDS), flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        STOP.set()
        server.server_close()


if __name__ == "__main__":
    main()
