# Relay Radar · 中转站余额雷达

一个页面看清多个 AI 中转站的余额，也能同时看自部署网关的账号积分。  
**Python 3.10+ 标准库 + SQLite，零第三方依赖，单个进程即可运行。**

支持外部中转站（NewAPI / Sub2API 系）与自部署服务，内置消耗账本与耗尽预测、可用天数提醒、异常消耗与分组倍率变更提醒、历史曲线、Bark / Telegram / Webhook 推送，以及一个通用的浏览器登录助手。

## 功能特性

- **统一余额总览**：外部站与自部署服务统一紧迫度卡片，5 分钟自动采集，支持单站/全部手动刷新；每个外部站卡片有「去站点 ↗」新标签跳转按钮（只打开站点根地址，不携带 Token/凭据）
- **健康优先总览**：主状态按余额健康度（紧急 / 已触发提醒 / 接近提醒 / 无法判断 / 余额充足）显示，读取状态（读取正常 / 令牌失效 / 读取失败等）单独标识；卡片按紧迫度排序，近 24h 失败即使已恢复也显示；金额线未设直接提示“当前不会提醒”，新建外部站默认金额线 1，不静默修改已有站；预计可用不足 1 天显示小时，正文标出观察时长/早期试算
- **P1 可用性与可信度**：历史范围正文提示实际覆盖、按完整所选时间域绘制、读取失败处断开并标红、非负零轴与完整日期；比价保守归一数字版本写法（`5.5` = `5-5`，但 `5` ≠ `5-5`），逐行显示原始名、带重复分组 ID 与各站排除原因，明确总报价数与当前显示数，重新打开重置搜索；倍率弹窗支持分组搜索、数值升序/降序/名称排序、单层滚动并引导比价；站点设置先选站再显示单站表单，单位受控下拉、内置不可删说明、未设金额线可一键采用默认值；摘要计数与卡片标签一致并显示近 24h 已发余额提醒次数；法币金额统一两位小数
- **充值后立即重算消耗预测**：成功样本余额显著上升（>0.01 且 >0.5%）识别为充值并重置 burn-rate 基线，旧消耗不再计入；充值后积累满 10 分钟且至少 3 个成功点就立即显示充值后的「早期试算」可用天数，默认满 2 小时后才用于自动提醒与紧急分级（金额线始终独立生效）；告警恢复文案同步说明重新观察
- **消耗账本 + 耗尽预测**：相邻成功样本做差，余额下降计为消耗，充值/赠送单独识别且不计入负消耗；展示今日/本月消耗、区间日均、按近 24h 速度估算的预计可用天数（数据不足或无明显消耗时明确标注，不硬算）
- **异常消耗告警**：最近 1 小时消耗 ≥ 3× 活跃小时基线（过去 7 天正消耗桶的中位数）且 ≥ 当前余额 5% 时通知；基线覆盖不足 24h 不判断，充值不计入消耗，独立 60 分钟冷却与每站开关
- **分组倍率监控**：每 30 分钟只读 NewAPI `/api/user/self/groups` 的 `ratio` 与 Sub2API `/api/v1/groups/available` 的 `rate_multiplier`；首次建基线不通知，之后分组倍率涨跌、新增、移除会汇总推送；每站可开关，只 GET 不调用模型
- **模型有效价（比价）**：顶部「比价」按模型聚合标准 token 报价，统一折算为 USD / 1M tokens；NewAPI 自动读 `/api/pricing` 的 `model_ratio`、输出/缓存倍率和 `enable_groups`，Sub2API 在开启 Model Plaza 的站读 `/api/v1/model-plaza` 并乘分组倍率。支持有效输入/输出/混合/90% 缓存读口径；只纳入口径明确的标准 token 计费，特殊计费表达式、按次/图片、订阅分组和非 USD 单独排除
- **通用外部站适配**：
  - `newapi`：`/api/user/self` 的 `quota`，按 `/api/status` 的 `quota_per_unit` + `quota_display_type`（CNY / USD / CUSTOM / TOKENS）换算
  - `sub2api`：`/api/v1/auth/me` 的 `balance`，支持 `refresh_token` 自动续期
  - NewAPI 凭据同时支持 Bearer access_token 与 `{"cookie":"...","user_id":"..."}`（Cookie + `New-Api-User`）
- **自定义管理**：顶部「新增站点」可填地址/Token，先「测试连接」再保存；「站点设置」可直接修改站点显示名称（保留站点 ID、Token、阈值、历史与告警/比价状态，无需删除重建）；支持暂停监控、启用、删除自定义站点
- **通知中心**：
  - 渠道：Bark、Telegram、Webhook
  - 余额：金额 ≤ 阈值 **或** 预计可用天数 < 阈值；首次提醒、持续触发冷却提醒（默认 60 分钟）、恢复提醒。天数规则需足够历史（默认 ≥2h 且≥3 点）；金额线可作为兜底
  - 采集健康：令牌失效（401/403）立即通知；网络/解析等读取失败连续 2 次后通知；恢复正常通知一次；持续失败按冷却时间再提醒
  - 异常消耗：最近 1h 消耗 ≥ 3× 活跃小时基线 且 ≥ 当前余额 5% 时通知（需 ≥24h 历史；默认 60 分钟冷却）
  - 倍率变更：每 30 分钟对比分组倍率，首次只建基线；之后涨跌 / 新增 / 移除汇总为一条「倍率变更」通知
  - 失败重试 3 次（指数退避），发送日志（最近 2000 条），每个渠道可测试发送
  - Telegram 支持自动检测 Chat ID（`getMe` + `getUpdates`）
- **历史曲线与 CSV**：每次采集留快照，卡片「历史」支持 24 小时 / 7 天 / 30 天，展示区间消耗、充值、日均、最低/最高与最近记录，并可导出 CSV（90 天保留）
- **外部请求容错**：代理 GET 网络错误最多重试 3 次（指数退避），鉴权失败不重试
- **通用登录助手（Chrome / Edge，MV3）**：登录 NewAPI / Sub2API 站点后一键识别并导入凭据，不保存令牌
- **内置适配器**：BearLab（quota→CNY 换算）、TokenFree（账户余额与积分分离）、WorkBuddy2API、Qoder2API

## 目录结构

```
relay-radar/
├─ server.py                  # HTTP API、SQLite、采集器、告警队列、鉴权
├─ static/index.html          # 前端面板（暗色、响应式、原生 JS）
├─ login-helper/              # 登录助手 v0.2.1 源码（manifest / popup）
├─ scripts/                   # 登录助手打包脚本（生成 static/login-helper.zip）
├─ deploy/relay-radar.service # systemd 示例
├─ .env.example               # 环境变量模板
└─ README.md
```

运行后会生成 `data/relay_radar.db`（站点、Token、快照、通知配置、告警日志、会话），不要提交到版本库。

## 快速开始

要求：Linux / Windows / macOS 均可，Python 3.10+（无 pip 依赖）。

```bash
cp .env.example .env
# 编辑 .env：至少设置 RELAY_RADAR_PASSWORD（建议随机长口令）
python3 -c "import secrets,string; print(''.join(secrets.choice(string.ascii_letters+string.digits) for _ in range(24)))"
```

前台运行（Linux/macOS）：

```bash
set -a; . ./.env; set +a
python3 server.py
```

或使用 systemd（Linux 示例）：

```bash
sudo mkdir -p /opt/relay-radar
sudo cp -r server.py static login-helper deploy README.md /opt/relay-radar/
sudo cp .env /opt/relay-radar/.env && sudo chmod 600 /opt/relay-radar/.env
sudo cp deploy/relay-radar.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now relay-radar
```

启动后访问 `http://<服务器地址>:18700/`，用 `RELAY_RADAR_PASSWORD` 登录。  
健康检查：`GET /api/health`。

> 如果公网访问，请加 HTTPS 反向代理（Nginx / Caddy 等），不要把 SQLite 文件和数据目录暴露出去。默认监听 `0.0.0.0:18700`，单用户面板，无多租户。

## 环境变量

| 变量 | 默认 | 说明 |
|---|---|---|
| `RELAY_RADAR_PASSWORD` | 必填 | 面板访问口令；服务不会用默认口令 |
| `RELAY_RADAR_HOST` | `0.0.0.0` | 监听地址，建议仅反代访问时改 `127.0.0.1` |
| `RELAY_RADAR_PORT` | `18700` | HTTP 端口 |
| `RELAY_RADAR_DATA_DIR` | `./data` | SQLite 数据目录（程序设 700，数据库 600） |
| `RELAY_RADAR_POLL_SECONDS` | `300` | 自动采集间隔（秒），最小 60 |
| `RELAY_RADAR_PROXY` | `http://127.0.0.1:7890` | 外部中转站请求使用的 HTTP 代理；留空则直连 |
| `RELAY_RADAR_NET_RETRIES` | `3` | 代理 GET 瞬时网络错误重试次数 |
| `RELAY_RADAR_NET_RETRY_BASE` | `0.8` | 外部请求重试退避基数（秒） |
| `RELAY_RADAR_ALERT_COOLDOWN_SECONDS` | `3600` | 持续低余额重复提醒冷却 |
| `RELAY_RADAR_ALERT_RETRY_BASE_SECONDS` | `0.5` | 通知发送失败重试退避基数（秒） |
| `RELAY_RADAR_HEALTH_FAIL_THRESHOLD` | `2` | 非鉴权类读取失败连续多少次后通知 |
| `RELAY_RADAR_FORECAST_MIN_SECONDS` | `3600` | 计算可用天数所需的最短观察时长（秒），且至少 3 个采样点 |
| `RELAY_RADAR_FORECAST_ALERT_MIN_SECONDS` | `7200` | 允许按天数触发提醒的最短观察时长（秒） |
| `RELAY_RADAR_FORECAST_TOPUP_OBSERVE_SECONDS` | `7200` | 识别到充值后重新观察时长（秒），期间忽略充值前消耗、不按天数判紧急 |
| `RELAY_RADAR_FORECAST_TOPUP_MIN_SECONDS` | `600` | 充值后显示早期试算所需的最短新观察时长（秒），同时至少需要 3 个成功点 |
| `RELAY_RADAR_SAMPLE_RETENTION_DAYS` | `90` | 采样历史保留天数 |
| `RELAY_RADAR_SAMPLE_MAX_PER_STATION` | `60000` | 每站最大采样条数安全上限 |
| `RELAY_RADAR_SPIKE_MULTIPLIER` | `3` | 异常消耗倍数阈值（相对活跃小时基线） |
| `RELAY_RADAR_SPIKE_MIN_BALANCE_FRACTION` | `0.05` | 异常消耗至少占当前余额的比例（避免小额误报） |
| `RELAY_RADAR_SPIKE_BASELINE_DAYS` | `7` | 小时基线统计天数 |
| `RELAY_RADAR_SPIKE_MIN_BASELINE_HOURS` | `24` | 至少需要多少小时历史才判断异常 |
| `RELAY_RADAR_SPIKE_COOLDOWN_SECONDS` | `3600` | 同一站异常消耗提醒冷却 |
| `RELAY_RADAR_RATE_POLL_SECONDS` | `1800` | 分组倍率轮询间隔（秒，最小 60） |
| `RELAY_RADAR_PRICE_POLL_SECONDS` | `1800` | 模型有效价轮询间隔（秒，最小 60） |
| `RELAY_RADAR_WB_CONFIG` | `/opt/workbuddy2api-panel/config.json` | WorkBuddy2API 配置文件（读取其中 `api_key`） |
| `RELAY_RADAR_WB_URL` | `http://127.0.0.1:7863` | WorkBuddy2API 网关地址 |
| `RELAY_RADAR_QODER_ACCOUNTS` | `/opt/qoder2api-hub/accounts` | Qoder2API 账号 JSON 目录（读取 `credits`） |
| `RELAY_RADAR_QODER_PING` | `http://127.0.0.1:8790/ping` | Qoder2API 健康检查地址 |
| `RELAY_RADAR_ZCODE_ROOT` | `/opt/zcode2api` | ZCode2API 部署目录（读取 `.env` 里的管理员口令，登录后读账户额度） |
| `RELAY_RADAR_ZCODE_URL` | `http://127.0.0.1:6789` | ZCode2API 网关地址 |
| `RELAY_RADAR_TRAE_ROOT` | `/opt/trae2api-hub` | Trae2API 部署目录（读取 `accounts/settings.json` 里的面板 API Key） |
| `RELAY_RADAR_TRAE_URL` | `http://127.0.0.1:8791` | Trae2API 网关地址 |

六个内置适配器（BearLab、TokenFree、WorkBuddy2API、Qoder2API、ZCode2API、Trae2API）开箱即用；如果不用自部署适配器，可在面板里暂停它们，或只在需要时配置对应环境变量。外部站采集与 Telegram 通知默认经 `RELAY_RADAR_PROXY` 访问。

## 使用方式

### 新增外部站

1. 顶栏「＋ 新增站点」
2. 选择类型（`NewAPI 系` / `Sub2API 系`），填站点根地址（不要带 `/v1` 或 `/api/v1`）和 Access Token
3. 先点「测试连接」，成功后保存
4. 需要提醒时在「站点设置」里填低余额金额线，和/或预计可用天数线（新增站点默认 3 天）
5. 卡片会显示预计可用天数（早期样本会标注“试算”）、今日消耗；点「历史」可切换 24h/7d/30d 并下载 CSV

### 通知中心

1. 「通知」→「＋ 新增渠道」
2. 选择 Bark / Telegram / Webhook，填对应凭据并启用
3. 点「测试」确认收到测试消息
4. 给站点设置提醒规则后：
   - 当前余额 ≤ 金额线，或预计可用天数 < 天数线 → 余额提醒
   - 持续触发 → 冷却时间后再次提醒
   - 恢复到规则以上 → 余额恢复通知
5. 发送记录可在通知中心查看；Webhook payload 包含 `event`、`station`、`balance_display`、`threshold` 等字段

Telegram 配置：先在 Telegram 里给 Bot 发一条 `/start` 消息，面板填 Bot Token 后点「自动检测 Chat ID」，选择会话保存即可。

### 倍率监控

1. 外部站默认开启「分组倍率监控」，可在「站点设置」单独关闭，新增站点时也可选择
2. 顶部「倍率」查看各站最近分组倍率、解析来源、同步状态与最近变化；支持单站刷新 / 全部刷新
3. NewAPI 系读取 `/api/user/self/groups`（`ratio`，非数字如 `auto` 也保留展示但不参与数值涨跌）；Sub2API 系读取 `/api/v1/groups/available`（`rate_multiplier`、平台、说明）；`/api/v1/groups/rates` 为空时不使用
4. 首次成功读取只建基线；与上次成功结果对比，倍率变化、新增、移除写入变更记录并汇总发送一条「倍率变更」通知；仅说明文字变化不通知
5. 读取失败保留上次成功基线并显示错误，不推送重复告警；仅支持 NewAPI / Sub2API 系外部站，自部署和缺少分组倍率的站自动跳过

### 模型有效价（比价）

1. 顶部「比价」打开模型有效价视图；它与顶栏「倍率」的分组倍率监控相互独立，但沿用同一站点监控开关
2. 自动来源：
   - NewAPI 系（BearLab / 通用 `newapi`）：`/api/pricing`，仅纳入 `quota_type=0` 且无特殊 `billing_expr` 的标准比率模型；按 `model_ratio × $2/1M × 生效分组倍率` 折算输入价，再用 `completion_ratio`、`cache_ratio`、`create_cache_ratio` 折算输出/缓存价；若站点返回 `group_model_ratio` 覆盖值则优先使用并标注
   - Sub2API 系：`/api/v1/model-plaza`（仅站点后台启用 Model Plaza 时可用；未开启返回 404，显示「未开放定价」），只纳入 `billing_mode=token`、标准订阅分组、USD 的报价；用实收基础价 × 分组/用户倍率折算，长上下文多档按基础档并标注，分时/高峰倍率只标注不假设当前时段
3. 不参与自动排名：NewAPI `billing_expr` 特殊表达式、按次固定价、图片/视频；Sub2API 图片、按次/请求、订阅分组、非 USD；站点未开放模型定价接口时不会硬凑价格
4. 统一单位 **USD / 1M tokens**，支持按有效输入价、输出价、输入输出各半组合价、90% 缓存读输入价排序；仅用于同模型跨站参考，实际扣费以站点账单为准
5. NewAPI 标准比率折算依赖其通用 `model_ratio` 口径；Sub2API `model-plaza` 的 `pricing` 在实测中未乘分组倍率，故代码显式乘分组倍率/用户专属倍率。站点自定义充值折扣、额外赠送、混合阶梯等不会折算进该参考价
6. 每 30 分钟自动采集；支持「刷新全部报价」。只读 GET，不调用模型、不消耗余额；现有分组倍率监控和告警不受影响

### 通用登录助手 v0.2.1

`login-helper/` 是 Chrome / Edge MV3 扩展源码。仓库不提交二进制 zip；部署前可运行打包脚本生成 `static/login-helper.zip`（面板设置里的下载链接会用到它）：

```bash
bash scripts/build-helper.sh       # Linux / macOS / Git Bash
pwsh scripts/build-helper.ps1      # Windows PowerShell
```

安装：浏览器扩展管理页（`chrome://extensions` / `edge://extensions`）开启开发者模式 → 加载已解压的扩展程序 → 选择 `login-helper` 文件夹；或把生成的 `static/login-helper.zip` 解压后加载。

使用：

1. 在浏览器打开目标中转站并正常登录
2. 点扩展图标，填你的 Relay Radar 面板地址与访问口令（站点地址会自动带入当前标签页）
3. 首次会请求访问该面板/该站点的权限（按 origin 单独授权，不会默认读所有网站）
4. 点「读取并导入」：
   - Sub2API 系读取 localStorage 的 `auth_token` / `refresh_token`
   - NewAPI 系尝试站内 `/api/user/auth/refresh` 获取用户 ID，结合登录 Cookie、本地用户信息或可选「NewAPI 用户 ID」构造 Cookie 凭据
   - 每个候选先由面板 `/api/stations/test` 验证，通过后更新兼容站点或新建站点
5. Token 不保存在扩展里；仅勾选「记住」时在浏览器本地保存面板口令与站点设置

> 首次使用若面板地址未填，需把 `http://YOUR_SERVER_IP:18700` 换成你的实际地址。

## 适配器说明

| adapter | 模块 | 读取方式 |
|---|---|---|
| `bearlab` | 外部内置 | `GET /api/user/self/balance` 取 quota，按 `/api/status` 的 `quota_per_unit` + 币种换算；CNY 显示 `¥` |
| `tokenfree` | 外部内置 | `GET /api/v1/auth/me` 的 `balance`（美元）；`/lotteryd/v1/me/points` 的 `balance` 是积分，仅作辅助信息 |
| `workbuddy` | 自部署内置 | `GET /panel/api/overview`，汇总未禁用账号的 `credits` |
| `qoder` | 自部署内置 | 读取账号 JSON 的 `credits.remain_effective`（或 `remain`），并检查 `/ping` |
| `zcode` | 自部署内置 | `POST /api/auth/login`（口令取自部署 `.env`）后 `GET /api/accounts`，汇总 `status=active` 账号的 `remaining`（Token，每日重置） |
| `trae` | 自部署内置 | `GET /credits/summary`（面板 API Key），汇总各账号 `credits_remain_effective`；不触发上游刷新 |
| `newapi` | 通用外部 | Bearer / Cookie JSON；自动识别 CNY/USD/CUSTOM/TOKENS 显示 |
| `sub2api` | 通用外部 | Bearer access_token + 可选 refresh_token；`balance` 为账户余额 |

新增其他站型：在 `server.py` 的 `COLLECTORS` 中注册适配器即可；通用站型直接走现有新增站点流程。

## 数据与安全

- 单用户设计：登录用管理员口令换随机会话 token，会话存 SQLite，14 天有效
- 站点 Token、通知渠道配置目前**以明文存于 SQLite**（目录 700、数据库 600，接口不回显）；后续版本计划加入主密钥加密
- 登录助手仅在用户授权后访问目标站点/面板 origin；令牌不保存在扩展存储中
- 只调用余额/状态/分组倍率等只读接口，不调用模型或签到接口
- `/api/health` 与 `/api/login` 未鉴权；其余 `/api/*` 都要求 Bearer 会话（`/api/logout` 除外）
- 不支持绕过 Cloudflare Turnstile；请用正常登录后的 Cookie / Token

## 已知限制 / Roadmap

- [ ] 采集失败退避（当前每 5 分钟轮询）
- [ ] Token / 通知凭据主密钥加密与密钥轮换
- [ ] 多用户与角色权限

## 测试

健康告警/状态迁移可以用内置测试脚本验证（不需要网络或真实通知渠道）：

```bash
python3 tests/test_health_alerts.py
python3 tests/test_consumption.py
python3 tests/test_spike.py
python3 tests/test_rates.py
python3 tests/test_prices.py
python3 tests/test_station_rename.py
python3 tests/test_health_status.py
python3 tests/test_topup.py
```

## License

MIT
