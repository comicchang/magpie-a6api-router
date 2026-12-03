# Agent install

Copy one prompt below to a coding agent on the Magpie machine.

## English prompt

```text
You are installing the A6API Router plugin for Magpie (the `magpie` app).

Context:
- Magpie is already installed. Do not install, bundle, restart, or modify Magpie itself.
- This repository is a Magpie plugin, not a Magpie installer.
- The plugin never proxies inference traffic. It observes A6API, ranks channels, and maintains A6API pool state.

Steps:
1. Confirm `magpie` is on PATH and `magpie plugin list` works.
2. Clone or locate this repository and run `magpie plugin add "$PWD"`. Confirm the plugin appears with `magpie plugin list`.
3. Create a private env file outside the repository:
   install -m 600 .env.example ~/.config/magpie/a6api.env
4. Ask the user for the A6API credentials and write them to that file. Never invent keys.
   - Single account: A6API_API_KEY and either A6API_CONSOLE_API_KEY or A6API_CONSOLE_SESSION + A6API_CONSOLE_UID.
   - Multiple accounts: A6API_ACCOUNTS plus A6API_ACCOUNT_<ID>_MODEL_TOKEN / _CONSOLE_API_KEY / _CONSOLE_UID.
5. Set plugin options with the env file path:
   magpie plugin options "A6API Router" '{"port":3481,"envFile":"<absolute path>","scheduleOff":true}'
   Keep `scheduleOff:true` until the user explicitly authorizes route writes and scheduler activation.
   If no model scope is configured, copy the shipped example or set A6API_MODELS:
   cp profiles/omp/models.yml.example profiles/omp/models.yml
6. Verify without writing to A6API (the env export is required for the Python CLI):
   export MAGPIE_ENV_FILE="$HOME/.config/magpie/a6api.env"
   - curl -s http://127.0.0.1:3481/api/status
   - curl -s http://127.0.0.1:3481/api/billing-protection
   - python3 scripts/a6api_accounts.py status --json
   - python3 scripts/a6api_status.py --help
7. Trigger one read-only snapshot refresh:
   python3 scripts/a6api_status.py --json --write-snapshot --write-status-snapshot
8. Report: plugin name, env file path, active account (masked), snapshot age, model count, channel count, routing verdict counts, and any per-surface errors.

Safety:
- Do not run `route-members`, `route-latency`, `route-bait`, or `apply`.
- Do not change `DOTAI_A6_ROUTE_APPLY` or enable the scheduler unless the user asks.
- Do not print raw keys, cookies, or account IDs.
- If a step fails, stop and report the exact command, exit code, and stderr. Do not silently switch ports or providers.
```

## 中文提示词

```text
你在 Magpie（命令行 `magpie`）机器上安装 A6API Router 插件。

背景：
- Magpie 已经安装好。不要安装、打包、重启或修改 Magpie 本身。
- 本仓库是 Magpie 插件，不是 Magpie 安装器。
- 插件不代理推理流量，只观察 A6API、给渠道打分、维护 A6API 池状态。

步骤：
1. 确认 `magpie` 在 PATH 中，且 `magpie plugin list` 可用。
2. 克隆或定位本仓库，执行 `magpie plugin add "$PWD"`，再用 `magpie plugin list` 确认插件出现。
3. 在仓库外创建私有环境文件：
   install -m 600 .env.example ~/.config/magpie/a6api.env
4. 向用户索取 A6API 凭据并写入该文件。绝不要编造密钥。
   - 单账号：A6API_API_KEY，以及 A6API_CONSOLE_API_KEY 或 A6API_CONSOLE_SESSION + A6API_CONSOLE_UID。
   - 多账号：A6API_ACCOUNTS，以及 A6API_ACCOUNT_<ID>_MODEL_TOKEN / _CONSOLE_API_KEY / _CONSOLE_UID。
5. 设置插件选项，传入环境文件绝对路径：
   magpie plugin options "A6API Router" '{"port":3481,"envFile":"<绝对路径>","scheduleOff":true}'
   在用户明确授权路由写入并启用调度器之前，保持 `scheduleOff:true`。
   如果没有配置模型范围，复制仓库自带示例，或设置 A6API_MODELS：
   cp profiles/omp/models.yml.example profiles/omp/models.yml
6. 只读验证（Python CLI 需要先导出环境文件）：
   export MAGPIE_ENV_FILE="$HOME/.config/magpie/a6api.env"
   - curl -s http://127.0.0.1:3481/api/status
   - curl -s http://127.0.0.1:3481/api/billing-protection
   - python3 scripts/a6api_accounts.py status --json
   - python3 scripts/a6api_status.py --help
7. 跑一次只读快照：
   python3 scripts/a6api_status.py --json --write-snapshot --write-status-snapshot
8. 汇报：插件名、环境文件路径、活跃账号（脱敏）、快照年龄、模型数、渠道数、路由判定计数、各面错误。

安全：
- 不要执行 route-members、route-latency、route-bait 或 apply。
- 除非用户明确要求，不要修改 DOTAI_A6_ROUTE_APPLY 或启用调度器。
- 不要打印原始 key、cookie 或账号 ID。
- 任一步失败就停下，报告准确命令、退出码和 stderr；不要静默换端口或换供应商。
```
