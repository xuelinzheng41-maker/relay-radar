"use strict";

const DEFAULT_PANEL = "http://YOUR_SERVER_IP:18700";
const DEFAULT_SITE = "";
const $ = (id) => document.getElementById(id);

function setStatus(text, bad = false) {
  const el = $("status");
  el.textContent = text;
  el.classList.add("show");
  el.classList.toggle("bad", !!bad);
}

function msgOf(e) { return e && e.message ? e.message : String(e); }

function normalizeSite(raw) {
  let s = String(raw || "").trim();
  if (!s) throw new Error("请填写中转站地址");
  if (!/^https?:\/\//i.test(s)) s = "https://" + s;
  let u;
  try { u = new URL(s); } catch (e) { throw new Error("中转站地址格式无效"); }
  if (!["http:", "https:"].includes(u.protocol)) throw new Error("中转站地址只支持 http / https");
  return u;
}

function sameOrigin(a, b) {
  try { return new URL(a).origin === new URL(b).origin; } catch (e) { return false; }
}

function isPanelUrl(url, panelUrl) {
  return sameOrigin(url, panelUrl);
}

async function ensureOriginPermission(url, label) {
  let u;
  try { u = new URL(url); } catch (e) { throw new Error("地址格式无效：" + url); }
  if (!["http:", "https:"].includes(u.protocol)) throw new Error("只支持 http / https 地址");
  // Chrome match patterns do not include ports; host permission covers all ports.
  const pattern = u.protocol + "//" + u.hostname + "/*";
  const has = await chrome.permissions.contains({ origins: [pattern] });
  if (has) return;
  const granted = await chrome.permissions.request({ origins: [pattern] });
  if (!granted) throw new Error("需要允许访问“" + label + "”才能继续");
}

async function loadSettings() {
  const saved = await chrome.storage.local.get([
    "rr_panel", "rr_pass", "rr_site", "rr_type", "rr_name", "rr_uid", "rr_remember"
  ]);
  $("panel").value = saved.rr_panel || DEFAULT_PANEL;
  $("pass").value = saved.rr_pass || "";
  $("site").value = saved.rr_site || DEFAULT_SITE;
  $("type").value = saved.rr_type || "auto";
  $("name").value = saved.rr_name || "";
  $("uid").value = saved.rr_uid || "";
  $("remember").checked = saved.rr_remember !== false;
  try {
    const tabs = await chrome.tabs.query({ active: true, lastFocusedWindow: true });
    const tab = tabs && tabs[0];
    if (tab && tab.url && /^https?:/i.test(tab.url) && !isPanelUrl(tab.url, $("panel").value)) {
      $("site").value = tab.url;
    }
  } catch (e) {}
}

function currentSettings() {
  return {
    panel: $("panel").value.trim().replace(/\/+$/, ""),
    pass: $("pass").value,
    site: $("site").value.trim(),
    type: $("type").value,
    name: $("name").value.trim(),
    uid: $("uid").value.trim(),
  };
}

async function saveSettings() {
  if (!$("remember").checked) {
    await chrome.storage.local.remove(["rr_panel", "rr_pass", "rr_site", "rr_type", "rr_name", "rr_uid"]);
    await chrome.storage.local.set({ rr_remember: false });
    return;
  }
  const s = currentSettings();
  await chrome.storage.local.set({
    rr_panel: s.panel, rr_pass: s.pass, rr_site: s.site, rr_type: s.type,
    rr_name: s.name, rr_uid: s.uid, rr_remember: true
  });
}

async function findSiteTab(u) {
  const tabs = await chrome.tabs.query({});
  const same = tabs.filter(t => t.url && sameOrigin(t.url, u.origin));
  if (!same.length) return null;
  same.sort((a, b) => (Number(b.active) - Number(a.active)) || ((b.lastAccessed || 0) - (a.lastAccessed || 0)));
  return same[0];
}

$("open").addEventListener("click", async () => {
  try {
    const s = currentSettings();
    if (!s.site) throw new Error("请填写中转站地址");
    const u = normalizeSite(s.site);
    await saveSettings();
    await ensureOriginPermission(u.href, u.hostname);
    const tab = await findSiteTab(u);
    if (tab) {
      await chrome.tabs.update(tab.id, { active: true });
      await chrome.windows.update(tab.windowId, { focused: true });
      setStatus("已切到 " + u.hostname + " 标签页。完成登录（含验证码）后，回来点「读取并导入」。");
    } else {
      await chrome.tabs.create({ url: s.site });
      setStatus("已打开 " + u.hostname + "。完成登录后，回来点「读取并导入」。");
    }
  } catch (e) { setStatus("打开失败：" + msgOf(e), true); }
});

// Runs in the page's MAIN world (same-origin fetch carries the site's cookies).
async function pageProbe() {
  const out = { origin: location.origin, href: location.href, storage: {}, refresh: null };
  try {
    for (let i = 0; i < localStorage.length; i++) {
      const k = localStorage.key(i);
      if (!k || !/(token|auth|user|session|uid|account|profile|jwt)/i.test(k)) continue;
      const v = localStorage.getItem(k);
      if (typeof v === "string" && v.length <= 16000) out.storage[k] = v;
    }
  } catch (e) { out.storage_error = String(e); }
  try {
    const r = await fetch("/api/user/auth/refresh", {
      method: "POST", credentials: "include", headers: { "Accept": "application/json" }
    });
    let j = null;
    try { j = await r.json(); } catch (e) {}
    const d = j && j.data ? j.data : null;
    if (r.ok && d && typeof d.access_token === "string" && d.access_token) {
      out.refresh = {
        status: r.status,
        access_token: d.access_token,
        refresh_token: typeof d.refresh_token === "string" ? d.refresh_token : "",
        user_id: (d.user && (d.user.id ?? d.user.userId ?? d.user.user_id)) ?? null
      };
    } else if (!out.refresh) {
      out.refresh = { status: r.status, ok: false };
    }
  } catch (e) {
    out.refresh = { status: 0, error: String(e) };
  }
  return out;
}

async function readPageData(tabId) {
  const out = await chrome.scripting.executeScript({
    target: { tabId }, world: "MAIN", func: pageProbe
  });
  return (out && out[0] && out[0].result) || { origin: "", storage: {}, refresh: null };
}

async function getCookieHeader(origin) {
  const seen = new Map();
  for (const url of [origin + "/api/user/self", origin + "/api/user/auth/refresh", origin + "/"]) {
    try {
      const cookies = await chrome.cookies.getAll({ url });
      for (const c of cookies) seen.set(c.name + "\u0000" + c.path, c);
    } catch (e) {}
  }
  return Array.from(seen.values()).map(c => c.name + "=" + c.value).join("; ");
}

function tryJson(v) {
  try { return JSON.parse(v); } catch (e) { return null; }
}

function looksLikeUserObject(o) {
  if (!o || typeof o !== "object" || Array.isArray(o)) return false;
  const hasId = ["id", "user_id", "userId", "uid"].some(k => k in o);
  const hasUserField = ["username", "email", "display_name", "role", "status", "group"].some(k => k in o);
  return hasId && hasUserField;
}

function collectUserIds(storage) {
  const out = [];
  const add = (v) => {
    if (v === null || v === undefined) return;
    const s = String(v).trim();
    if (/^[1-9]\d{0,18}$/.test(s) && !out.includes(s)) out.push(s);
  };
  const walk = (o, depth) => {
    if (!o || typeof o !== "object" || depth > 4) return;
    if (Array.isArray(o)) { for (const x of o.slice(0, 3)) walk(x, depth + 1); return; }
    if (looksLikeUserObject(o)) {
      for (const k of ["id", "user_id", "userId", "uid"]) if (k in o) add(o[k]);
    }
    for (const [k, v] of Object.entries(o)) {
      const lk = k.toLowerCase().replace(/[_-]/g, "");
      if (["user", "userinfo", "currentuser", "profile", "data", "account", "authuser", "userdata", "session"].includes(lk) || lk.includes("user")) {
        walk(v, depth + 1);
      }
    }
  };
  for (const [k, v] of Object.entries(storage || {})) {
    if (typeof v !== "string") continue;
    const lk = k.toLowerCase().replace(/[_-]/g, "");
    if (["userid", "uid", "newapiuser", "user", "authuser", "userinfo", "currentuser", "profile", "account", "userdata", "session"].includes(lk) || lk.includes("user") || lk.includes("account")) {
      const s = v.trim();
      if (/^[1-9]\d{0,18}$/.test(s)) add(s);
      const p = tryJson(v);
      if (p) walk(p, 0);
    }
  }
  return out;
}

function bearerTokensFromStorage(storage) {
  const out = [];
  const tokenKeys = ["accesstoken", "authtoken", "jwt", "token", "accesskey", "accesstokenvalue"];
  const add = (token, k) => {
    let s = String(token || "").trim();
    if (!s || s.length < 12 || s.length > 4096) return;
    if (s.startsWith('"') && s.endsWith('"')) { const p = tryJson(s); if (typeof p === "string") s = p.trim(); }
    if (!s || /\s/.test(s) || s.startsWith("{") || s.startsWith("[")) return;
    if (!out.some(x => x.token === s)) out.push({ token: s, key: k });
  };
  for (const [k, v0] of Object.entries(storage || {})) {
    if (typeof v0 !== "string") continue;
    const nk = k.toLowerCase().replace(/[_-]/g, "");
    if (nk.includes("refresh") || nk.includes("expire")) continue;
    if (tokenKeys.includes(nk) || nk.includes("accesstoken")) {
      add(v0, k);
      const p = tryJson(v0);
      if (p && typeof p === "object" && !Array.isArray(p)) {
        for (const tk of ["access_token", "accessToken", "token"]) {
          if (typeof p[tk] === "string") add(p[tk], k + "." + tk);
        }
      }
    }
  }
  return out;
}

async function buildCandidates(mode, u, page, uidInput) {
  const origin = u.origin;
  const storage = (page && page.storage) || {};
  const list = [];
  const seen = new Set();
  const add = (c) => {
    const key = c.adapter + "\u0000" + c.token;
    if (!c.token || seen.has(key)) return;
    seen.add(key);
    list.push(c);
  };
  if (mode === "auto" || mode === "sub2api") {
    const at = typeof storage.auth_token === "string" ? storage.auth_token.trim() : "";
    if (at) {
      add({ adapter: "sub2api", token: at, refresh_token: typeof storage.refresh_token === "string" ? storage.refresh_token.trim() : "",
            label: "Sub2API 登录令牌" });
    }
  }
  if (mode === "auto" || mode === "newapi") {
    const uids = [];
    const addUid = (v) => {
      if (v === null || v === undefined) return;
      const s = String(v).trim();
      if (/^[1-9]\d{0,18}$/.test(s) && !uids.includes(s)) uids.push(s);
    };
    if (page && page.refresh) addUid(page.refresh.user_id);
    addUid(uidInput);
    for (const x of collectUserIds(storage)) addUid(x);
    const cookie = await getCookieHeader(origin);
    if (cookie && uids.length) {
      for (const uid of uids.slice(0, 3)) {
        add({ adapter: "newapi", token: JSON.stringify({ cookie, user_id: uid }),
              label: "NewAPI Cookie 凭据（用户 " + uid + "）" });
      }
    }
    if (page && page.refresh && page.refresh.access_token) {
      add({ adapter: "newapi", token: page.refresh.access_token, label: "NewAPI 刷新令牌" });
    }
    for (const t of bearerTokensFromStorage(storage)) {
      add({ adapter: "newapi", token: t.token, label: "NewAPI 本地令牌（" + t.key + "）" });
    }
  }
  return list;
}

async function callPanel(panel, method, path, body, token) {
  const headers = {};
  if (token) headers.Authorization = "Bearer " + token;
  if (body !== undefined) headers["Content-Type"] = "application/json";
  const res = await fetch(panel + path, { method, headers, body: body !== undefined ? JSON.stringify(body) : undefined });
  let data = {};
  try { data = await res.json(); } catch (e) {}
  if (!res.ok) throw new Error(data.error || ("面板返回 HTTP " + res.status));
  return data;
}

$("import").addEventListener("click", async () => {
  const btn = $("import");
  const oldText = btn.textContent;
  btn.disabled = true;
  btn.textContent = "读取中...";
  try {
    const s = currentSettings();
    if (!s.panel || !s.pass) throw new Error("请先填面板地址和访问口令。");
    const u = normalizeSite(s.site);
    const origin = u.origin;
    await saveSettings();
    if (/YOUR_SERVER_IP/i.test(s.panel)) {
      throw new Error("请先把 Relay Radar 面板地址里的 YOUR_SERVER_IP 换成你的服务器地址或域名。");
    }
    let panelUrl;
    try { panelUrl = new URL(s.panel); } catch (e) { throw new Error("面板地址格式无效，请填写完整的 http(s) 地址。"); }
    if (!["http:", "https:"].includes(panelUrl.protocol)) throw new Error("面板地址只支持 http / https");
    await ensureOriginPermission(panelUrl.origin + "/", "Relay Radar 面板");
    await ensureOriginPermission(u.href, u.hostname);
    const tab = await findSiteTab(u);
    if (!tab) throw new Error("没找到 " + u.hostname + " 的标签页。先点左边「打开站点登录」，登录后再来。");
    setStatus("已找到 " + u.hostname + " 标签页，正在读取登录态…");
    const page = await readPageData(tab.id);
    const candidates = await buildCandidates(s.type, u, page, s.uid);
    if (!candidates.length) {
      let hint = "没有读到登录凭据。请确认已在站点完成登录（不是停在登录页），登录后刷新一次页面再点导入。";
      if (s.type === "newapi" || s.type === "auto") {
        hint += "\nNewAPI 系会尝试站内 /api/user/auth/refresh、登录 Cookie + 用户 ID 和本地访问令牌；若自动读不到用户 ID，可在扩展里填用户 ID 后重试。";
      }
      throw new Error(hint);
    }
    setStatus("发现 " + candidates.length + " 个凭据候选，正在让面板验证…");
    const login = await callPanel(s.panel, "POST", "/api/login", { password: s.pass });
    const session = login.token;
    if (!session) throw new Error("面板登录失败：没有拿到会话");
    let chosen = null;
    const errors = [];
    let tried = 0;
    for (const c of candidates) {
      tried++;
      let r;
      try {
        r = await callPanel(s.panel, "POST", "/api/stations/test", {
          adapter: c.adapter, base_url: origin, token: c.token, refresh_token: c.refresh_token || ""
        }, session);
      } catch (e) { r = { ok: false, error: msgOf(e) }; }
      if (r && r.ok) { chosen = Object.assign({ test: r }, c); break; }
      errors.push(c.label + " → " + (r && r.error ? r.error : "测试失败"));
      setStatus("已测试 " + tried + " / " + candidates.length + " 个凭据…");
    }
    if (!chosen) {
      throw new Error("找到了凭据但没有通过面板验证：\n" + errors.slice(0, 4).join("\n") +
        "\n请确认站点已登录；NewAPI 若仍失败，可在扩展里填用户 ID 后重试。");
    }
    const overview = await callPanel(s.panel, "GET", "/api/overview", undefined, session);
    const stations = overview.stations || [];
    let existing = null;
    if (chosen.adapter === "sub2api") {
      existing = stations.find(st => sameOrigin(st.base_url, origin) && (st.adapter === "sub2api" || st.adapter === "tokenfree"));
    } else {
      existing = stations.find(st => sameOrigin(st.base_url, origin) && st.adapter === "newapi");
    }
    let targetId, actionLabel;
    if (existing) {
      targetId = existing.id;
      actionLabel = "已更新站点「" + existing.name + "」";
      const body = { token: chosen.token };
      if (chosen.adapter === "sub2api" && chosen.refresh_token) body.refresh_token = chosen.refresh_token;
      await callPanel(s.panel, "POST", "/api/stations/" + targetId, body, session);
    } else {
      let name = s.name || u.hostname.replace(/^www\./i, "");
      const used = new Set(stations.map(st => String(st.name).toLowerCase()));
      if (used.has(name.toLowerCase())) {
        const base = name + " · " + chosen.adapter;
        name = base;
        let k = 2;
        while (used.has(name.toLowerCase())) name = base + " " + (k++);
      }
      const body = { name, adapter: chosen.adapter, base_url: origin, token: chosen.token };
      if (chosen.adapter === "sub2api" && chosen.refresh_token) body.refresh_token = chosen.refresh_token;
      const created = await callPanel(s.panel, "POST", "/api/stations", body, session);
      targetId = created.id;
      actionLabel = "已添加站点「" + name + "」";
    }
    const result = await callPanel(s.panel, "POST", "/api/refresh", { id: targetId }, session);
    const st = (result.stations || []).find(x => x.id === targetId);
    if (st && st.enabled === false) {
      setStatus("✓ " + actionLabel + "，但该站点当前处于暂停状态；到面板启用后才会自动采集。");
    } else if (st && (st.status === "error" || st.status === "auth" || st.status === "unbound")) {
      setStatus("已导入凭据，但读取余额失败：" + (st.error || "未知错误"), true);
    } else {
      setStatus("✓ " + actionLabel + "！\n当前余额：" + (st && st.balance_display ? st.balance_display : "—") +
        "\n凭据来源：" + chosen.label + "\n面板会自动更新。");
    }
  } catch (e) {
    setStatus(msgOf(e), true);
  } finally {
    btn.disabled = false;
    btn.textContent = oldText;
  }
});

loadSettings();
