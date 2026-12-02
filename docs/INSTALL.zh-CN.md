# 安装

本文把 A6API Router 插件装进 **MacPi**。本文不安装 MacPi。

## 1. MacPi 是什么，它提供什么

MacPi 是 macOS 上的模型网关应用（命令行入口 `magpie`），位于编码 Agent 和模型服务之间：

- **本机网关**：一个 OpenAI 兼容入口 `127.0.0.1:3425/v1`，所有 Agent 共用。
- **供应商与账号注册表**：集中登录模型服务、保存密钥。
- **插件宿主**：页面、面板、插件选项、后台定时任务。
- **用量账本**：本地 `usage.jsonl` 记录每个请求。
- **按 Agent 选模型**：不同 Agent 使用不同模型和思考强度。
- **模型目录**：决定每个 Agent 能看到哪些模型。

MacPi 是独立产品，请先从它自己的发布渠道安装并完成首次设置。本仓库只给它增加一个 A6API 页面、一个用量面板和 A6API 自动化。

## 2. 这个插件补什么

启用后，MacPi 增加：

- **A6API Router 页面**：目录、配额、余额、渠道市场、缓存/延迟排行、账单防护。
- **A6API 用量面板**：按模型和账号拆分完整用量。
- **定时刷新价格**：只覆盖本机最近用过的模型。
- **定时优化路由**：渠道评分、成员池增删、慢渠道封禁、钓鱼渠道封禁。
- **多账号容灾**：冷却、自动切换、严格凭据隔离。
- **被动账单防护**：预算闸、熔断、余额 runway 告警。

插件不承载推理流量。数据面仍由 MacPi（或 relay 插件）负责。

## 3. 前置条件

| 条件 | 说明 |
|---|---|
| macOS | 当前只在 macOS 开发与验证。 |
| MacPi | 已安装并登录；`magpie` 命令在 `PATH` 中。 |
| Python | 3.10+；`python3 --version` 可用。非默认解释器用 `MAGPIE_PYTHON` 指定。 |
| Node.js | 20+，插件宿主需要。Bun 只用于跑测试。 |
| A6API 账号 | 推理 key（`sk-...`）和控制台凭据（Bearer key，或 session cookie + UID）。 |

## 4. 安装插件

```bash
git clone https://github.com/comicchang/magpie-a6api-router.git
cd magpie-a6api-router
magpie plugin add "$PWD"
```

确认 MacPi 看到它：

```bash
magpie plugin list
```

显示名来自 `package.json` 的 `magpie.name`，即 **A6API Router**。如果你的 MacPi 显示包名，用 `magpie-a6api-router` 代替下面命令里的显示名。

## 5. 配置凭据

在仓库外创建私有环境文件：

```bash
install -m 600 .env.example ~/.config/magpie/a6api.env
$EDITOR ~/.config/magpie/a6api.env
```

单账号最小配置：

```bash
A6API_API_KEY=sk-your-inference-key
A6API_CONSOLE_API_KEY=your-console-bearer-key
```

如果控制台用浏览器 cookie 而不是 Bearer key：

```bash
A6API_CONSOLE_SESSION=your-session-cookie
A6API_CONSOLE_UID=10001
```

多账号：

```bash
A6API_ACCOUNTS=primary,backup

A6API_ACCOUNT_PRIMARY_MODEL_TOKEN=sk-primary
A6API_ACCOUNT_PRIMARY_CONSOLE_API_KEY=primary-console-key
A6API_ACCOUNT_PRIMARY_CONSOLE_UID=10001

A6API_ACCOUNT_BACKUP_MODEL_TOKEN=sk-backup
A6API_ACCOUNT_BACKUP_CONSOLE_API_KEY=backup-console-key
A6API_ACCOUNT_BACKUP_CONSOLE_UID=10002
```

备用账号不会继承主账号凭据。完整变量见 [CONFIGURATION.md](CONFIGURATION.md)。

## 6. 让插件读取环境文件

从 Finder 启动的 GUI 应用不会继承 shell 环境，所以用插件选项显式传路径：

```bash
magpie plugin options "A6API Router" '{"port":3481,"envFile":"'"$HOME"'/.config/magpie/a6api.env"}'
```

可选模型范围：

```bash
magpie plugin options "A6API Router" '{
  "port": 3481,
  "envFile": "'"$HOME"'/.config/magpie/a6api.env",
  "models": "model-a,model-b",
  "scheduleOff": false,
  "statusStaleAfterSec": 1800
}'
```

不填 `models` 时读取插件目录下的 `profiles/omp/models.yml`。独立安装建议用 `models` 或 `A6API_MODELS`。

## 7. 启动与验证

1. 打开 MacPi。
2. 重载或重新启用插件（`magpie plugin on "A6API Router"` 是幂等的）。
3. 在侧边栏打开 **A6API Router**，或访问 <http://127.0.0.1:3481/>。

验证本地端点：

```bash
curl -s http://127.0.0.1:3481/api/status | jq
curl -s http://127.0.0.1:3481/api/billing-protection | jq
```

首次快照生成前 `/api/status` 返回 `data: null` 且 `stale: true`。后台 `a6api-status` 阶段每 10 分钟写一次快照；点“刷新账单（远端）”可立即生成。页面自身不出网。

单独验证 Python 引擎：

```bash
export MAGPIE_ENV_FILE="$HOME/.config/magpie/a6api.env"
python3 scripts/a6api_accounts.py status --json
python3 scripts/a6api_status.py --json
```

第一条应显示账号且密钥已脱敏。第二条会访问 A6API；如果某个面失败，页面仍可打开，错误按面外显。

## 8. 可选：启用调度器

调度器寄生在插件进程里。它每 60 秒醒来一次，运行 `a6api_maintenance.py`；内部各阶段按自己的到期间隔执行。

默认开启写侧阶段。前几天的保守做法：

```bash
# 写进环境文件
DOTAI_A6_ROUTE_APPLY=0
```

完全停调度器：

```json
{"scheduleOff": true}
```

阶段与间隔见 [OPERATIONS.md](OPERATIONS.md)。

## 9. 升级

```bash
cd /path/to/magpie-a6api-router
git pull --ff-only
magpie plugin update
```

如果宿主没有热重载，重启或重载 MacPi。环境文件在仓库外，不会被覆盖。

## 10. 卸载

```bash
magpie plugin rm "A6API Router"
```

不再需要环境文件时删除：

```bash
rm ~/.config/magpie/a6api.env
```

运行态与缓存在状态目录下。只有在你想丢弃账号切换状态、账单账本和市场快照时才删除。

## 排障

| 现象 | 检查 |
|---|---|
| 插件列表里没有 | `magpie plugin list`；确认你添加的目录里有 `package.json`。 |
| 页面报“无法启动” | 3481 被占用。改插件选项里的 `port`；插件也会后台重试接管。 |
| 找不到 `python3` | 用 `MAGPIE_PYTHON` 指定绝对路径。 |
| A6API 返回 401/403 | 控制台凭据缺失或过期。刷新 `A6API_CONSOLE_API_KEY`，或 session cookie + UID。 |
| 没有模型 / 范围为空 | 设置 `A6API_MODELS`，或创建 `profiles/omp/models.yml`。 |
| 状态一直是 stale | 点一次刷新。页面不会自动回源。 |
| 调度器不动 | 检查 `scheduleOff`、`DOTAI_A6_JOBS=0`、`~/.cache/dotai/a6api-maintenance.disabled`。 |
| 写阶段不动 | 检查 `DOTAI_A6_ROUTE_APPLY`、池模式，以及维护状态文件里该阶段的 `last_error`。 |

更多见 [OPERATIONS.md](OPERATIONS.md)。
