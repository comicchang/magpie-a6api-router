![A6API Router](docs/assets/a6api-router-banner.png)

# A6API Router

[English](README.md) · [安装](docs/INSTALL.zh-CN.md) · [配置](docs/CONFIGURATION.md) · [功能](docs/FEATURES.md) · [算法](docs/ALGORITHMS.md) · [架构](docs/ARCHITECTURE.md) · [运维](docs/OPERATIONS.md) · [排障](docs/TROUBLESHOOTING.md) · [术语](docs/GLOSSARY.md) · [Agent 一键安装](docs/AGENT-INSTALL.md)

**Magpie** 的 A6API 插件：一个本地看板，回答三个问题——市场怎么样、我们的路由离最优差多少、实际调用走了哪些渠道。

> **Magpie** 是 macOS 上的模型网关应用（命令行入口 `magpie`）。它把各个编码 Agent 统一接到本机 OpenAI 兼容网关，托管供应商与插件、保存账号登录态、记录用量，并按 Agent 选择模型。Magpie 由用户自行安装；本仓库只提供插件。

---

## 界面预览

*以下截图均为合成演示数据。*

| 看板总览 | 路由偏差与 Pareto 前沿 | 用量与账单证据 |
|---|---|---|
| ![A6API Router 看板](docs/assets/dashboard.png) | ![A6API Router 路由视图](docs/assets/routing.png) | ![A6API Router 用量视图](docs/assets/usage.png) |

---

## 三个问题

### 1. 市场怎么样？

- 每个模型的在售渠道、合格渠道、价格带与有效成本带；
- 最高缓存、最快首字、最低输入价、成功率中位、首字中位；
- 可疑指纹只显示计数，不再占满整屏；
- 未知值保持未知，不把缺数据写成 0。

### 2. 我们的路由离市场最优差多少？

- 每个渠道都有引擎最终分 `S`（越小越好）；
- 当前池内最优渠道 vs 全市场最优合格渠道；
- 偏差比值 `S_pool / S_opt`（页面显示为 ×），差距 `g = 比值 - 1`，`gapPct = g × 100`，替换收益 `R = 1 - S_opt / S_pool`；
- 判定：`g ≤ 5%` 最优带，`R < 10%` 可接受，`R ≥ 10%` `deviated`（页面显示“可优化”），证据不足保持未知；
- 展开模型显示二维分布：灰点=供应商渠道报价，蓝圈=当前池内选中，金色曲线=成本/首字 Pareto 前沿；下方 chips 只列当前选中渠道、成本与首字。

### 3. 实际调用怎么样？

- 每个模型的调用数、已结算费用、实测缓存命中、P50 首字；
- 按扣费行拆出的渠道分流（`#渠道 ×调用数`）；
- 活跃账号钱包余额、账单防护、runway、电路；
- 时间窗 `1h / 6h / 24h / 7d`，默认 `6h`。

设计与公式见 [docs/FEATURES.md](docs/FEATURES.md)、[docs/ALGORITHMS.md](docs/ALGORITHMS.md)。

---

## Magpie 负责什么

- 本机统一网关 `127.0.0.1:3425/v1`；
- 供应商与账号注册表；
- 插件宿主：页面、面板、插件选项、后台任务；
- 本地 `usage.jsonl` 用量账本；
- 按 Agent 配置模型与路由。

## 这个插件补什么

- **市场视图**：渠道、价格/有效成本带、缓存、成功率、延迟。
- **路由视图**：池成员、池内最优、全市场最优、偏差、替换收益、每渠道分数。
- **调用视图**：真实调用、缓存命中、首字、已结算费用、渠道分流、账号余额。
- **自动刷新**：后台每 10 分钟刷新看板快照与账号卡；页面只读本地状态。
- **自动优化**：市场刷新、成员池增删、慢渠道封禁、钓鱼渠道封禁。
- **多账号容灾**：有序账号、冷却、自动切换、严格凭据隔离。
- **账单防护**：被动事件账本、预算闸、熔断、runway 告警。

插件不代理推理流量。数据面仍由 Magpie（或 relay 插件）负责。

---

## 快速开始

前置条件：macOS、已安装 Magpie、Python 3.10+、Node.js 20+（Bun 只用于测试）。

```bash
git clone https://github.com/comicchang/magpie-a6api-router.git
cd magpie-a6api-router

# 1. 把插件装进 Magpie
magpie plugin add "$PWD"

# 2. 建私有环境文件
install -m 600 .env.example ~/.config/magpie/a6api.env
$EDITOR ~/.config/magpie/a6api.env          # 填 A6API_API_KEY 和控制台凭据

# 3. 让插件读取它
magpie plugin options "A6API Router" '{"port":3481,"envFile":"'"$HOME"'/.config/magpie/a6api.env"}'

# 4. 打开 Magpie，重载插件
```

在 Magpie 侧边栏打开 **A6API Router**，或访问 <http://127.0.0.1:3481/>。页面立即显示本地快照；后台每 10 分钟刷新。页面上的刷新按钮会立即跑一次同样的只读快照任务。

完整说明见 [docs/INSTALL.zh-CN.md](docs/INSTALL.zh-CN.md)。

### 让 Agent 帮你装

把 [docs/AGENT-INSTALL.md](docs/AGENT-INSTALL.md) 里的提示词整段复制给编码 Agent。它会检查宿主、安装插件、创建私有环境文件、验证配置，并在任何写侧优化前停下等你确认。

---

## 配置一览

```bash
A6API_API_KEY=sk-...
A6API_CONSOLE_API_KEY=...            # Bearer 控制台密钥
A6API_MODELS=model-a,model-b         # 可选；不填则读 profiles/omp/models.yml
A6API_ACTIVE_MODEL_WINDOW_S=21600
```

插件选项：

```json
{
  "port": 3481,
  "envFile": "~/.config/magpie/a6api.env",
  "models": "model-a,model-b",
  "scheduleOff": false,
  "statusStaleAfterSec": 1800
}
```

完整参考见 [docs/CONFIGURATION.md](docs/CONFIGURATION.md)。

---

## 工作方式

![A6API Router 架构总览](docs/assets/architecture-overview.svg)

```text
Magpie 宿主
  └─ A6API Router 插件（index.mjs）
       ├─ 本机 HTTP 服务 127.0.0.1:3481
       │    ├─ GET  /api/status              只读本地快照
       │    ├─ POST /api/status/refresh      立即跑一次快照任务
       │    ├─ GET  /api/billing-protection  只读本地账单状态
       │    └─ GET  /usage-data.js           本地 usage.jsonl 投影
       ├─ 调度器 ──> a6api_maintenance.py
       │    └─ a6api-status 每 10 分钟       快照 + 账号卡
       └─ Python 引擎（engine/）
            ├─ 账号注册表与容灾
            ├─ 市场刷新与渠道评分
            ├─ 成员池规划与封禁
            └─ 被动账单防护
```

页面只读本地状态，不自动访问 A6API；后台任务由调度器负责。

细节见 [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)。

---

## 评分与偏差

每个渠道只有一个最终分：

```text
S = (eff_cost × cache_bonus) / success × ttft_factor × tps_factor × recent_multiplier
cache_bonus = 1 - 0.15 × h
```

越小越好。`eff_cost` 是标准工作负载（10 万输入、4 千输出、80% 可复用、100% 缓存折扣）下的缓存折合有效成本；`h` 是计分用缓存命中率，命中越高，同一挂牌价下越便宜。`success` 是可靠性后验均值；两个延迟因子都有上限。`recent_multiplier` 可选，是本机近窗实测的有界只降惩罚（`1.0..1.30`，围绕 1.0 再放大 `1.35`）。

路由偏差：

```text
deviation = S_pool / S_opt              # 比值，页面显示为 ×
g = deviation - 1                       # gapPct = g × 100
R = 1 - S_opt / S_pool = g / (1 + g)    # 替换收益
```

`g ≤ 5%` 为最优带。10% 替换收益对应 `g ≥ 11.11%`，不是 10%。

完整公式与阈值见 [docs/ALGORITHMS.md](docs/ALGORITHMS.md)。

---

## 安全边界

- HTTP 服务只监听 `127.0.0.1`，校验 `Host`、`Origin`，写操作需要 CSRF token。
- 密钥只存在环境文件或 Magpie 账号存储中，不写入市场缓存、评分缓存或日志。
- 状态与缓存文件原子写，权限 `0600`。
- `MAGPIE_A6_ROUTE_APPLY=0` 只关闭成员/渠道封禁写入；账单防护另有执行器闸（`--apply --enable-executors` + `~/.cache/magpie/billing-guard.executors-on`）。`scheduleOff` 停调度器；`~/.cache/magpie/billing-guard.disabled` 停账单动作。
- kill switch：`~/.cache/magpie/a6api-maintenance.disabled`、`~/.cache/magpie/billing-guard.disabled`（未显式覆盖路径时，自动兼容既有 `~/.cache/dotai/*.disabled` 与 `~/.local/share/dotai/...`）。
- 自定义站点与兼容配置放在仓外 `~/.config/magpie/stations.json`（或 `MAGPIE_STATIONS_FILE`）；详见 [docs/CONFIGURATION.md](docs/CONFIGURATION.md#9-backward-compatibility)、[docs/stations.schema.json](docs/stations.schema.json) 与 [stations.example.json](stations.example.json)。

详见 [SECURITY.md](SECURITY.md)。

---

## 开发

```bash
bun test index.test.mjs page/usage-panel-logic.test.mjs
python3 -m pytest tests -q
python3 -m compileall -q engine scripts
```

Python 引擎是严格的三层 DAG。见 [CONTRIBUTING.md](CONTRIBUTING.md)。

---

## 许可

MIT。见 [LICENSE](LICENSE) 与 [NOTICE](NOTICE)。A6API 是第三方服务，本项目是独立客户端，与 A6API 无隶属关系。
