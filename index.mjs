// magpie-a6api-router —— A6API 关键信息看板（Magpie page 插件）+ 周期任务宿主。
//
// 形态同 station-hub：宿主调 server() 时起 127.0.0.1 本地服务；带路页把窗口导航过去。
// 数据面零重复：服务 spawn python CLI（scripts/a6api_status.py），
// key/console token 从环境（profiles/common/common.sh 约定）读取，不落盘不进响应。
// 2026-11-15 计划 §6.3：GET /api/status 只读本地快照（零 spawn / 零远端），唯一回源入口
// 是 POST /api/status/refresh（人工点击）；页面启动与 5min 定时器都不出网。
// 周期任务也挂本插件（2026-11-13 用户裁定：不设 launchd timer，周期宿主 = magpie
// 插件进程）；2026-11-15 统一被动账单防护计划 §7.2 收敛掉旧的自动远端巡检
// （billing-guard 保留为唯一本地 drain job）；2026-11-18 恢复**只读**巡检：
// spend-watch-readonly（账号级 console 账本：余额/日扣费/缓存命中/渠道挂牌价）与
// a6api-route-peak（峰谷感知 pin 理想集 plan）。写侧（apply / 平台 pin 变更）仍只由
// 人工显式执行；旧 spend-watch / spend-watch-tail / selfheal / channels-refresh 继续退役。

import { execFile } from "node:child_process"
import { createServer } from "node:http"
import { appendFileSync, existsSync, mkdirSync, readFileSync, renameSync, statSync, writeFileSync } from "node:fs"
import { dirname, join, normalize } from "node:path"
import { fileURLToPath } from "node:url"
// 共享运行时与账单防护原语：统一从 _shared/ 引入（消除对 station-hub 的跨插件耦合）。
import {
  bindHostShutdown,
  createCsrfToken,
  defaultCacheBaseDir,
  envGet,
  extractPluginEnv,
  findWorkspaceRoot,
  injectCsrfMeta,
  isLoopbackHost,
  isLoopbackOrigin,
  killSwitchPaths,
  listenWithRetry,
  loadStationsOverlay,
  pyCmd as sharedPyCmd,
  resolveCachePath,
  verifyCsrfToken,
} from "./vendor/magpie-shared/runtime.mjs"
import {
  billingStateDir as sharedBillingStateDir,
  readBillingProtection,
} from "./vendor/magpie-shared/billing-protection.mjs"
import { renderDomainUsageScript } from "./vendor/magpie-shared/usage-jsonl.mjs"

const here = dirname(fileURLToPath(import.meta.url))
const PAGE = join(here, "page")

/** 定位工作区根目录（优先 MAGPIE_WORKSPACE，回退上溯 scripts/a6api_status.py）。 */
function findRepo() {
  return findWorkspaceRoot(join("scripts", "a6api_status.py"), { startDir: here })
}

/** 运行 python CLI 的统一命令形态（_shared/runtime.mjs::PYTHON_SHELL_PREFIX）。 */
export function pyCmd(repo, script, args, opts) {
  return sharedPyCmd(repo, script, args, opts)
}

/** 从 Python 子进程失败结果提取可读错误（优先 stderr → 完成包 JSON 失败阶段摘要 → 去 shell 前缀的 err.message）。 */
export function formatPythonError(err, stdout = "", stderr = "") {
  const errText = String(stderr || "").trim()
  if (errText) return errText.slice(0, 400)
  const raw = String(stdout || "").trim()
  if (raw) {
    try {
      const pkt = JSON.parse(raw)
      if (pkt && typeof pkt === "object" && !Array.isArray(pkt)) {
        const failed = []
        if (pkt.stages && typeof pkt.stages === "object") {
          for (const [name, st] of Object.entries(pkt.stages)) {
            if (st && st.status === "error") {
              const why = String(st.error || st.error_code || "error").trim()
              failed.push(`${name}(${why.slice(0, 100)})`)
            }
          }
        }
        if (failed.length) {
          const head = pkt.error_code ? `${pkt.error_code}: ` : ""
          return `${head}${failed.join("; ")}`.slice(0, 400)
        }
        const msg = String(pkt.error || pkt.reason || pkt.error_code || "").trim()
        if (msg) return msg.slice(0, 400)
      }
    } catch {
      // 非 JSON 输出回退 err.message
    }
  }
  const msg = String(err?.message || err || "python failed")
  const codeTag = err?.code !== undefined ? `exit ${err.code}` : "failed"
  // 去掉 `Command failed: bash -lc [ -d /opt/homebrew/bin ] ...` 避免整条 400 字被 shell 前缀吃满
  if (msg.startsWith("Command failed:")) {
    const lines = msg.split("\n").map((l) => l.trim()).filter(Boolean)
    const detail = lines.length > 1 ? lines.slice(1).join(" | ") : ""
    return (detail ? `${codeTag}: ${detail}` : `${codeTag}（无 stderr 输出）`).slice(0, 400)
  }
  return msg.slice(0, 400)
}

const activeChildren = new Set()

function killActiveChildren() {
  for (const child of activeChildren) {
    try {
      child.kill("SIGTERM")
    } catch {
      /* already exited */
    }
  }
  activeChildren.clear()
}

/** 合并进程 env 与 Magpie 通过插件 options 传入的凭据（options.env / options.a6api）。 */
export function buildChildEnv(options = {}, baseEnv = process.env) {
  const extra = extractPluginEnv(options)
  return Object.keys(extra).length ? { ...baseEnv, ...extra } : { ...baseEnv }
}

function runPython(repo, script, args, timeoutMs = 60_000, options = {}) {
  return new Promise((resolve) => {
    // 使用 bash -c（非 login shell，避免 ~/.bash_profile 输出破坏 JSON stdout），并登记活跃子进程以便宿主退出时清理。
    const cmd = pyCmd(repo, script, args, { envFile: options?.envFile })
    const env = buildChildEnv(options)
    const child = execFile("bash", ["-c", cmd], { timeout: timeoutMs, maxBuffer: 16 * 1024 * 1024, env }, (err, stdout, stderr) => {
      activeChildren.delete(child)
      if (!err) return resolve({ ok: true, stdout, stderr, code: 0 })
      // exit 1 且有 stdout = 脚本「有发现」信号（billing guard: findings → exit 1），
      // 检出≠故障（2026-11-14）
      if (err.code === 1 && stdout) return resolve({ ok: true, stdout, stderr, code: 1 })
      // stdout 透传给完成包校验（exit 2 的 error 包也要能落完成记录）
      resolve({ error: formatPythonError(err, stdout, stderr), code: err.code, stdout, stderr })
    })
    activeChildren.add(child)
  })
}

function runCli(repo, args, timeoutMs = 60_000, options = {}) {
  return runPython(repo, "a6api_status.py", args, timeoutMs, options).then((r) => {
    if (r.error) return { error: r.error }
    try {
      return JSON.parse(r.stdout || "{}")
    } catch {
      return { error: "status CLI 输出非 JSON" }
    }
  })
}

// ---- 状态快照（计划 §6.3）：远端读数只在用户点击「刷新账单（远端）」时产生，
// 落盘成 ~/.cache/magpie/a6api-router/status.json；GET /api/status 只读这份快照。
// 页面启动/定时器因此零 spawn、零远端——自动请求不出网是硬契约。

/** 陈旧线：超过该时长未刷新即 stale（页面显式提示，绝不把陈旧读数伪装成实时）。 */
export const STATUS_STALE_AFTER_S = 30 * 60

/** 快照路径：options.statusSnapshotPath > A6API_ROUTER_STATUS_SNAPSHOT > 默认。
 * env 在请求时求值（已启动服务的 options 闭包不随后续 start 调用变化），排障可临时改道。 */
export function statusSnapshotPath(options = {}) {
  return options?.statusSnapshotPath
    || process.env.A6API_ROUTER_STATUS_SNAPSHOT
    || resolveCachePath(["a6api-router", "status.json"])
}

/** 一键优化冷却：同一台机器 10 分钟内只允许一次全量成员收敛，防手动连点。 */
export const OPTIMIZE_COOLDOWN_S = 600
const optimizeInFlight = new Map()
const OPTIMIZE_BUSY_KEY = "__optimize__"

function optimizeStatePath(options = {}) {
  return join(dirname(statusSnapshotPath(options)), "optimize.json")
}

function readOptimizeState(path) {
  try {
    const data = JSON.parse(readFileSync(path, "utf8"))
    return data && typeof data === "object" ? data : {}
  } catch {
    return {}
  }
}

function writeOptimizeState(path, data) {
  try {
    mkdirSync(dirname(path), { recursive: true, mode: 0o700 })
    const tmp = `${path}.tmp-${process.pid}-${Date.now()}`
    writeFileSync(tmp, JSON.stringify(data), { mode: 0o600 })
    renameSync(tmp, path)
  } catch {
    /* 冷却账本写失败不阻断本次优化 */
  }
}

/** 一键优化冷却态 → 响应字段（纯读 optimize.json；只读，可单测）。
 *
 * 契约：`{cooldown_s, busy, all_remaining_s, models:{<model>: <remaining_s>}}`
 * - 全量冷却看 `last_at`，单模型冷却看 `by_model`；剩余秒数 <= 0 视为空闲（不入表）。
 * - 账号隔离：快照 `data.accountId` 在场时，只认裸键与 `<accountId>:` 前缀键，
 *   其它账号的带前缀键一律不串账；无 accountId 时只认裸键。
 * - `busy` 取进程内单飞标记（同一插件进程），不含跨进程锁。 */
export function optimizeStatus(options = {}, snapshot = null, nowS = Math.floor(Date.now() / 1000)) {
  const state = readOptimizeState(optimizeStatePath(options))
  const rawAccount = String(snapshot?.data?.accountId || "").trim()
  const accountId = /^[A-Za-z0-9._-]{1,64}$/.test(rawAccount) ? rawAccount : ""
  const remaining = (last) => {
    const lastS = Number(last || 0)
    if (!Number.isFinite(lastS) || lastS <= 0) return 0
    return Math.max(0, OPTIMIZE_COOLDOWN_S - (nowS - lastS))
  }
  const models = {}
  const note = (name, last) => {
    const left = remaining(last)
    if (left > 0 && left > (models[name] || 0)) models[name] = left
  }
  const byModel = state.by_model && typeof state.by_model === "object" ? state.by_model : {}
  const accountPrefix = accountId ? `${accountId}:` : ""
  for (const [key, value] of Object.entries(byModel)) {
    if (!key) continue
    if (accountPrefix && key.startsWith(accountPrefix)) {
      for (const name of key.slice(accountPrefix.length).split(",")) {
        const model = name.trim()
        if (model) note(model, value)
      }
      continue
    }
    if (key.includes(":")) continue // 其它账号（或无账号上下文时的带前缀键）：不串账
    for (const name of key.split(",")) {
      const model = name.trim()
      if (model) note(model, value)
    }
  }
  return {
    cooldown_s: OPTIMIZE_COOLDOWN_S,
    busy: optimizeInFlight.has(OPTIMIZE_BUSY_KEY),
    all_remaining_s: remaining(state.last_at),
    models,
  }
}

/** 把 `optimize` 挂到状态快照包上（只读，不改写快照文件；信封其它字段原样）。 */
export function withOptimizeStatus(body, options) {
  if (!body || typeof body !== "object") return body
  return { ...body, optimize: optimizeStatus(options, body) }
}

/** 原子写快照（目录 0700 / 文件 0600）：临时文件 + rename，半写永不成为可读快照。
 * 内容严格等于该次 CLI 的 JSON 输出（不掺服务端元数据；imported_at 取文件 mtime）。 */
function writeStatusSnapshot(path, data) {
  mkdirSync(dirname(path), { recursive: true, mode: 0o700 })
  const tmp = `${path}.tmp-${process.pid}-${Date.now()}`
  writeFileSync(tmp, JSON.stringify(data), { mode: 0o600 })
  renameSync(tmp, path)
}

/** 快照 → 统一响应包（零 CLI / 零远端；纯读，可单测）。
 *
 * 契约：`{ok, stale, imported_at, source:{kind:'local-snapshot', age_s, stale}, data}`
 * - 无快照：200 + `data:null` + `stale:true` + `hint`（不回源）
 * - 快照损坏：`ok:false` + `error`，同样 `stale:true`、`data:null`（不伪装 healthy）
 * - stale 判定只看快照年龄，与快照内容无关；新鲜快照 `stale:false`。 */
export function readStatusSnapshot({ path, now = Date.now(), staleAfterSec = STATUS_STALE_AFTER_S } = {}) {
  const file = path || statusSnapshotPath()
  const missing = {
    ok: true, stale: true, imported_at: null,
    source: { kind: "local-snapshot", age_s: null, stale: true },
    data: null, hint: "点击刷新账单（远端）",
  }
  let st
  try {
    st = statSync(file)
  } catch {
    return missing
  }
  const ageS = Math.max(0, Math.round((now - st.mtimeMs) / 1000))
  const importedAt = new Date(st.mtimeMs).toISOString()
  const source = { kind: "local-snapshot", age_s: ageS, stale: true }
  let data
  try {
    data = JSON.parse(readFileSync(file, "utf8"))
  } catch (err) {
    return {
      ok: false, stale: true, imported_at: importedAt, source, data: null,
      error: `状态快照不可读（${String(err?.message || err).slice(0, 200)}）`,
      hint: "点击刷新账单（远端）",
    }
  }
  const stale = ageS > staleAfterSec
  return { ok: true, stale, imported_at: importedAt, source: { ...source, stale }, data }
}

/** 刷新失败包：保留旧快照读数（不写盘、不改文件），只回错误与旧读数年龄。 */
function refreshFailure(path, error) {
  const old = readStatusSnapshot({ path })
  return {
    ok: false, stale: true, imported_at: old.imported_at, source: old.source, data: null,
    error: String(error).slice(0, 400), hint: "点击刷新账单（远端）",
  }
}

// ---- 周期任务：宿主 = magpie 插件进程（2026-11-13 用户裁定「不要 timer，放到
// magpie 插件中」，取代 launchd）。先例：station-hub alertSweep setInterval。
// 守则：单飞（上一轮未完跳过）、启动延迟抖动（防开机齐射）、任务脚本自身的
// kill switch（~/.cache/magpie/*.disabled）仍是最终权威。scheduleOff / MAGPIE_A6_JOBS=0
// 整组关闭（测试与排障用）——整组过滤只发生在这里，新老任务一视同仁，不得为某个
// job 另开旁路（禁止在任务内部绕开整组开关）。反向的**单**任务停用是叠加的
// （job.killSwitch：文件在场连进程都不起），只会让调度更少出网，不会削弱整组语义。
//
// 2026-11-15 统一被动账单防护计划 §7.2：drain job = billing-guard（检测只消费本地
// routing 日志/账单/价格快照，零远端巡检、零 LLM 探针）。
// 2026-11-18 恢复只读巡检（用户要求）：spend-watch-readonly 与 a6api-route-peak。
// 两条都**只读**——不写平台配置、不带 --apply、不改 pin 集合；写侧（route_pin apply /
// 平台 pin 变更）仍只由人工显式执行，调度器绝不代劳。旧 spend-watch /
// spend-watch-tail / selfheal / channels-refresh 继续退役，不得再加回。

export const JOBS = [
  // 单入口编排（2026-11-18 用户裁定：所有巡检/路由调优合并成一个定时任务）。
  // 一条任务 = 一个编排器脚本 a6api_maintenance.py，内部按各阶段自己的到期间隔调度，
  // 到期阶段**并发**执行（run_stages，互不依赖，各自独立子进程 + 硬超时）：
  //   billing-guard(10min)  ┐
  //   spend-watch(15min)    ├─ 只读/账本巡检并发跑
  //   peak-profile(20min)   │
  //   route-plan(15min)     │
  //   route-members(1h)     ┘ ← 唯一成员写入口（公平无状态手动池增量 add/remove；默认开启，MAGPIE_A6_ROUTE_APPLY=0 急停）
  // 2026-11-26 用户裁定：保留 route-quarantine / route-unblock 退役，恢复定期慢渠道封禁阶段 route-latency（自动 block 病态慢渠道并在匿名市场恢复后自动解封），并新增挂羊头卖狗肉自动巡检阶段 route-bait。
  // 完成包：脚本自报 job="a6api-maintenance"（packetJob 同名），status ∈
  // healthy|findings|degraded|error|disabled|busy；exit 0=healthy/busy/disabled、
  // 1=findings/degraded（findings 语义：跑过且有低于理想的观测，不是故障）、2=error。
  // busy = 另一实例持锁、本轮被让出（不是停用，也不是故障）；disabled 只留给人工
  // kill switch，两者绝不能互相冒充，也绝不能被折成 healthy。
  // protection:false —— 编排包没有 billing-guard 的统一防护字段（armed/guard_coverage/
  // reads…），那套契约只属 billing-guard；其状态经 packet.stages["billing-guard"] 透出。
  // 写侧：route-members 默认启用，设 MAGPIE_A6_ROUTE_APPLY=0 可临时切为只读；宿主永远只跑 `--json`。
  // kill switch：脚本自持 ~/.cache/magpie/a6api-maintenance.disabled（status=disabled，
  // exit 0），宿主不再重复拦截；阶段脚本各自的 *.disabled 仍独立生效。
  // 节奏（2026-11-21 用户裁定「相关业务都改成事件驱动，但不同事件冷却时间不同」）：
  // 宿主 60s 唤醒一次，只做「到期/待办」检查——空闲轮几乎零成本（加载 state + 判 due）。
  // 事件驱动阶段（route-alerts drain 60s、缓存坍塌派生优化）靠这个节拍生效；
  // 常规巡检仍由各阶段自己的 interval 控制（账单/路由 10–20min）。单轮预算 1200s；
  // 上一轮未完时单飞锁让本轮 busy 让出，不会被 60s 节拍叠跑。
  { name: "a6api-maintenance", script: "a6api_maintenance.py", args: ["--json"], everyMs: 60_000, timeoutMs: 2_700_000, packet: true, packetJob: "a6api-maintenance", protection: false },
]

/** 任务表（纯函数）：options.<jobCamel>IntervalSec 可覆盖间隔（billing-guard →
 * billingGuardIntervalSec、spend-watch-readonly → spendWatchReadonlyIntervalSec）；
 * 返回副本不改 JOBS。按名字派生的键只影响自己那条任务，不存在的键不派生任务
 * （已退役的 spendWatchIntervalSec 因此不会凭空复活旧巡检）。 */
export function jobPlan(options = {}) {
  return JOBS.map((j) => {
    const over = Number(options[`${j.name.replace(/-([a-z])/g, (_, c) => c.toUpperCase())}IntervalSec`])
    return Number.isFinite(over) && over > 0 ? { ...j, everyMs: over * 1000 } : { ...j }
  })
}

// ---- 完成协议（2026-11-14 BillingGuard P1-1）：job 以单一 JSON 完成包上岸，
// 宿主校验通过才承认 exit 1=检出——堵住「打印完成包后崩溃 / 非 JSON stdout
// 被当成功」两条假成功面；exit↔status 一致性按 job 类型校验。
// exit↔status 唯一真值表（宿主唯一承认的词汇；表外 status 一律判非法）。
// disabled 只表达**人工**显式停用（kill switch，exit 0）；
// busy 表达「另一实例持锁、本轮让出」（exit 0，不刷水位）；
// degraded 是 findings 语义（exit 1）：跑过且有降级观测，不是故障。
const EXIT_BY_STATUS = { healthy: 0, busy: 0, disabled: 0, findings: 1, degraded: 1, error: 2 }
// 基础协议字段（schema_version=1 不变）
const PACKET_FIELDS = ["schema_version", "job", "run_id", "owner_host", "policy_revision", "started_at", "finished_at", "status", "alerts", "completeness"]
// 统一被动账单防护新增必需字段（计划 §7.3）：缺 armed/dry_run 会把「不知道是否真在执行」
// 当成功；缺 guard_coverage 会掩盖 unguarded carrier（部署没覆盖也报 healthy）；
// reads.remote_detection 必须为 0（自动检测零远端读取，主动探针只允许人工显式命令）。
const PROTECTION_FIELDS = ["armed", "dry_run", "executor_gate", "guard_coverage", "degraded", "new_events", "actions", "reads"]

const isPlainObject = (v) => typeof v === "object" && v !== null && !Array.isArray(v)
const isCount = (v) => Number.isInteger(v) && v >= 0

/** 校验完成包与 exit/status 一致性；非法一律错误完成（不认「检出」）。 */
export function validatePacket(job, r) {
  if (!r) return { error: `${job.name} 无返回` }
  const raw = String(r.stdout ?? "")
  let packet = null
  try { packet = JSON.parse(raw) } catch { packet = null }
  const bad = (why) => ({ ...r, error: why, packet: undefined })
  // 统一防护字段只对声明 protection 的 job 强制（默认开 = fail-closed：新 job 忘了
  // 声明会响，而不是静默漏检）。只读巡检（spend-watch-readonly）的完成包只有基础
  // 协议字段，套防护契约会把「本就没有」判成缺字段，巡检从此记不上成功水位。
  const protection = job.protection !== false
  const packetJob = job.packetJob ?? job.name
  if (!packet || typeof packet !== "object" || Array.isArray(packet)) {
    return bad(r.error || `${job.name} 完成包缺失/非 JSON（stdout ${raw.length}B）`)
  }
  // 兼容旧版编排器自报的 `ok`（历史口径的「全阶段正常」）：归一为 healthy，不判非法。
  // 归一放在 exit 一致性校验之前，因此 `ok` 走 healthy 的 0 码；`ok`+exit1 仍然被拒
  // （不是放行，只是换了个名字），下游水位/日志/健康检查也只见到一套成功词汇。
  if (packet.status === "ok") packet = { ...packet, status: "healthy" }
  for (const f of PACKET_FIELDS) {
    if (!(f in packet)) return bad(`${job.name} 完成包缺字段 ${f}`)
  }
  if (protection) {
    for (const f of PROTECTION_FIELDS) {
      if (!(f in packet)) return bad(`${job.name} 完成包缺字段 ${f}（统一防护完成包契约）`)
    }
  }
  // 类型加固（2026-11-14 BillingGuard）：「字段在场」不等于「字段类型对」——
  // schema_version:"1"（字符串）或 alerts:{} 会在下游 for-of/版本比对时才炸，
  // 错误点离根因太远。在这里一次性收口。
  if (packet.schema_version !== 1) {
    return bad(`${job.name} 完成包 schema_version=${JSON.stringify(packet.schema_version)} 非法（须为数字 1）`)
  }
  if (!Array.isArray(packet.alerts)) {
    return bad(`${job.name} 完成包 alerts 非数组约束不满足`)
  }
  if (typeof packet.started_at !== "string" || typeof packet.finished_at !== "string"
      || typeof packet.completeness !== "string") {
    return bad(`${job.name} 完成包 started_at/finished_at/completeness 须为字符串，约束不满足`)
  }
  // 统一防护字段类型（计划 §7.3）：布尔/非负整数/数组/对象逐项校验，
  // 特别是 reads.remote_detection 必须严格为 0（自动检测零远端读取）。
  // 只读巡检不带这套字段（job.protection === false），整段跳过而不是放宽校验：
  // 防护契约仍对 billing-guard 逐项严格。
  if (protection) {
    if (typeof packet.armed !== "boolean") return bad(`${job.name} 完成包 armed 须为布尔，约束不满足`)
    if (typeof packet.dry_run !== "boolean") return bad(`${job.name} 完成包 dry_run 须为布尔，约束不满足`)
    if (typeof packet.degraded !== "boolean") return bad(`${job.name} 完成包 degraded 须为布尔，约束不满足`)
    if (typeof packet.executor_gate !== "string") return bad(`${job.name} 完成包 executor_gate 须为字符串，约束不满足`)
    if (!isCount(packet.new_events)) return bad(`${job.name} 完成包 new_events 须为非负整数，约束不满足`)
    if (!Array.isArray(packet.actions)) return bad(`${job.name} 完成包 actions 须为数组，约束不满足`)
    const cov = packet.guard_coverage
    if (!isPlainObject(cov)) return bad(`${job.name} 完成包 guard_coverage 须为对象，约束不满足`)
    if (!isCount(cov.protected)) return bad(`${job.name} 完成包 guard_coverage.protected 须为非负整数，约束不满足`)
    if (!isCount(cov.total)) return bad(`${job.name} 完成包 guard_coverage.total 须为非负整数，约束不满足`)
    if (!Array.isArray(cov.unguarded)) return bad(`${job.name} 完成包 guard_coverage.unguarded 须为数组，约束不满足`)
    const reads = packet.reads
    if (!isPlainObject(reads)) return bad(`${job.name} 完成包 reads 须为对象，约束不满足`)
    if (!isCount(reads.local)) return bad(`${job.name} 完成包 reads.local 须为非负整数，约束不满足`)
    if (reads.remote_detection !== 0) {
      return bad(`${job.name} 完成包 reads.remote_detection=${JSON.stringify(reads.remote_detection)} 非法（自动检测须为 0）`)
    }
    if (!isCount(reads.remote_control)) return bad(`${job.name} 完成包 reads.remote_control 须为非负整数，约束不满足`)
  }
  if (packet.job !== packetJob) return bad(`${job.name} 完成包 job=${packet.job} 与任务名不符（应自报 ${packetJob}）`)
  if (!(packet.status in EXIT_BY_STATUS)) return bad(`${job.name} 完成包 status=${packet.status} 非法`)
  const actual = r.error ? (r.code ?? -1) : (r.code ?? 0)
  if (EXIT_BY_STATUS[packet.status] !== actual) {
    return bad(`${job.name} exit ${actual} 与 status ${packet.status} 不一致`)
  }
  if (!r.error && String(r.stderr ?? "").trim()) {
    // 打印完成包后崩溃（traceback 落 stderr）不得被当成合法检出
    return bad(`${job.name} stderr 非空，疑似打印后崩溃：${String(r.stderr).trim().slice(0, 120)}`)
  }
  return { ...r, packet }
}

/** 完成记录（持久消费闭环的最小事实源）；错误不刷新该 job 的成功水位。
 *
 * `packet` 只在完成包解析+校验通过时存在（validatePacket 返回的完整包原样带上）：
 * 健康检查要判 armed/dry_run/degraded/guard_coverage/new_events/actions，摘要字段
 * 不足以判定覆盖与降级；校验失败不造空壳 packet（宁可字段缺席也不伪造取值）。 */
export function completionRecord(job, r, t0, ms) {
  const entry = {
    job: job.name,
    at: new Date(t0).toISOString(),
    ms,
    status: r?.packet?.status ?? (r?.error ? "error" : r?.disabled ? "disabled" : r?.code === 1 ? "findings" : "healthy"),
    run_id: r?.packet?.run_id ?? null,
    error: r?.error ?? null,
  }
  if (isPlainObject(r?.packet)) entry.packet = r.packet
  return entry
}

const COMPLETIONS_DIR = join(defaultCacheBaseDir(), "a6api-sched")
/** 任务级 kill switch 目录（与各脚本自身的 *.disabled 同一处）：文件存在即整轮跳过。 */
const KILL_SWITCH_DIR = defaultCacheBaseDir()

/** 默认 record：追加 completions.jsonl + 仅成功刷该 job 的成功水位（错误不刷新）。
 *
 * 水位文件按 job 分片（`last-success.<job>.json`，计划 §7.3）：多个任务共用目录时
 * 互不覆盖；不保留无人消费的旧共享 `last-success.json`（不做兼容 shim）。
 * completions.jsonl 是 append-only 历史，只落摘要（不带 packet）；完整包只进水位文件。
 *
 * 刷水位的判据是「这一轮真的跑完了」，不是「一切理想」：healthy / findings /
 * degraded 都算跑过（degraded 会以 status=degraded 落盘，消费方据此看降级）；
 * busy（让出，阶段一个都没跑）与 disabled（人工停用）/ error 一律不刷——
 * 否则「本轮被让出」会把水位往前推，把停摆伪装成新鲜。 */
export function appendCompletion(entry, dir = COMPLETIONS_DIR) {
  const job = entry?.job
  if (typeof job !== "string" || !/^[A-Za-z0-9._-]+$/.test(job)) {
    throw new Error(`appendCompletion 需要安全 job 名（[A-Za-z0-9._-]+），得到 ${JSON.stringify(job)}`)
  }
  const { packet: _packet, ...summary } = entry
  mkdirSync(dir, { recursive: true, mode: 0o700 })
  appendFileSync(join(dir, "completions.jsonl"), JSON.stringify(summary) + "\n", { mode: 0o600 })
  if (entry.status === "healthy" || entry.status === "findings" || entry.status === "degraded") {
    const dest = join(dir, `last-success.${job}.json`)
    const tmp = `${dest}.${process.pid}.${Date.now()}.tmp`
    writeFileSync(tmp, JSON.stringify(entry), { encoding: "utf8", mode: 0o600 })
    renameSync(tmp, dest)
  }
}

/** 单飞 tick（可注入 run/log/record 供测试）：上一轮未完直接跳过；kill switch 在场直接停用。 */
export function makeTick(job, deps) {
  const { run, log = console, now = Date.now, record, killSwitchDir = null } = deps
  let running = false
  return async function tick() {
    if (running) {
      log.log(`[a6api-sched] ${job.name} 上一轮未完，跳过本轮`)
      return { skipped: true }
    }
    running = true
    const t0 = now()
    let r
    try {
      // 任务级 kill switch（优先新目录 `~/.cache/magpie/<job>.disabled`，兼容旧目录 `~/.cache/dotai/<job>.disabled`）：
      // 文件在场即不 spawn，落一条 disabled 完成（不刷成功水位——停用不是「刚巡检过且健康」）。
      const ksCandidates = job.killSwitch
        ? (killSwitchDir ? [join(killSwitchDir, job.killSwitch)] : killSwitchPaths(job.killSwitch))
        : []
      const hitKs = ksCandidates.find((p) => existsSync(p))
      if (hitKs) {
        r = { code: 0, disabled: true, kill_switch: hitKs }
        log.log(`[a6api-sched] ${job.name} 已停用（kill switch）：${r.kill_switch}`)
        if (record) record(completionRecord(job, r, t0, now() - t0))
        return r
      }
      r = await run(job)
      if (job.packet) r = validatePacket(job, r)
      const ms = now() - t0
      // 日志级别＝状态语义：busy 是本轮让出（另一实例持锁），info 且绝不写 error——
      // 写成 error 会让「有人在跑」看起来像「巡检坏了」，正是旧口径的假故障；
      // degraded 是 findings 语义（跑过但有降级观测），同样是 info。
      if (r && r.error) log.error(`[a6api-sched] ${job.name} 失败（${ms}ms）：${r.error}`)
      else if (r?.packet?.status === "busy") log.log(`[a6api-sched] ${job.name} 让出本轮（另一实例持锁，busy）${ms}ms`)
      else if (r?.packet?.status === "degraded") {
        const failedNames = r.packet?.failed_stages && typeof r.packet.failed_stages === "object"
          ? Object.keys(r.packet.failed_stages)
          : []
        const detail = failedNames.length ? `（未恢复失败阶段: ${failedNames.join(",")}）` : ""
        log.log(`[a6api-sched] ${job.name} 降级完成（degraded，exit 1≠故障）${detail} ${ms}ms`)
      }
      else if (r && r.code === 1) log.log(`[a6api-sched] ${job.name} ok（检出告警，exit 1≠故障）${ms}ms`)
      else log.log(`[a6api-sched] ${job.name} ok ${ms}ms`)
      if (record) record(completionRecord(job, r, t0, ms))
      return r
    } catch (err) {
      // rejected Promise 也必须落故障完成记录（完成协议）：吞掉=巡检静默停摆
      const ms = now() - t0
      r = { error: String(err?.message || err).slice(0, 400) }
      log.error(`[a6api-sched] ${job.name} 异常（${ms}ms）：${r.error}`)
      if (record) record(completionRecord(job, r, t0, ms))
      return r
    } finally {
      running = false
    }
  }
}

/** 启动整组周期任务；返回 timers（测试可 clearInterval 清场）。 */
export function startScheduler(options = {}, deps = {}) {
  if (options?.scheduleOff || envGet(["MAGPIE_A6_JOBS", "DOTAI_A6_JOBS"]) === "0") return []
  const { run, log = console, timers = { setTimeout, setInterval }, jitter = 30_000 } = deps
  const repo = deps.repo ?? findRepo()
  const runner = run ?? ((job) => (repo ? runPython(repo, job.script, job.args, job.timeoutMs, options) : Promise.resolve({ error: "workspace repo not found（设 MAGPIE_WORKSPACE 或 DOTAI_REPO）" })))
  const record = deps.record ?? appendCompletion
  const out = []
  let spread = 0
  for (const job of jobPlan(options)) {
    const tick = makeTick(job, { run: runner, log, record })
    const delay = jitter ? jitter + spread : 0
    spread += 15_000
    const first = timers.setTimeout(() => {
      void tick()
      const iv = timers.setInterval(() => void tick(), job.everyMs)
      iv?.unref?.()
      out.push(iv)
    }, delay)
    first?.unref?.()
    out.push(first)
  }
  return out
}

// ---- 账单防护只读端点（计划 §6.1）：与 station-hub 同源同语义，只筛 a6api 站。
// 零 spawn、零远端：只读本地 ~/.local/share/magpie/billing-guard（stations.json /
// circuits.json）。鉴权/同源沿用本插件既有形态（只监听 127.0.0.1，无 token 面）。

/** 账单防护状态目录：options.billingStateDir > MAGPIE_BILLING_STATE_DIR > DOTAI_BILLING_STATE_DIR > 共享默认/覆盖。 */
export function billingStateDir(options = {}) {
  return options?.billingStateDir || envGet(["MAGPIE_BILLING_STATE_DIR", "DOTAI_BILLING_STATE_DIR"]) || sharedBillingStateDir()
}

/** A6API 视角的账单防护数据（纯本地读，可单测）：无 a6api 条目 = station:null，不报错。 */
export function readA6apiProtection({ stateDir = null, now = Date.now() } = {}) {
  const dir = stateDir || envGet(["MAGPIE_BILLING_STATE_DIR", "DOTAI_BILLING_STATE_DIR"]) || sharedBillingStateDir()
  const base = readBillingProtection({ stateDir: dir, now, stationFilter: "a6api" })
  return {
    ok: true,
    data: {
      station: base.stations.find((s) => s.station_id === "a6api") || null,
      // 电路只留 a6api 站级 + global（别的站的 open 电路不进本插件）
      global_circuits: base.global_circuits,
      guard_coverage: base.guard_coverage,
      armed: base.armed === true,
      degraded: base.degraded === true,
      disabled: base.disabled?.billing === true,
      generated_at: base.generated_at ?? null,
      // 本地状态损坏只降级为 error 文本（页面显「—」），绝不伪装 healthy
      error: base.error ?? null,
      state_dir: dir,
      // 计数器证明本端点零远端：检测与卡片都只读本地
      reads: { local: base.reads.local, remote_detection: 0, remote_control: 0 },
    },
  }
}

const STATIC_ROUTES = new Map([
  ["/", { file: "app.html", type: "text/html; charset=utf-8", injectCsrf: true }],
  ["/app", { file: "app.html", type: "text/html; charset=utf-8", injectCsrf: true }],
  ["/app.html", { file: "app.html", type: "text/html; charset=utf-8", injectCsrf: true }],
  ["/index.html", { file: "index.html", type: "text/html; charset=utf-8" }],
  ["/app.js", { file: "app.js", type: "text/javascript; charset=utf-8", classic: true }],
  ["/boot.js", { file: "boot.js", type: "text/javascript; charset=utf-8" }],
  ["/style.css", { file: "style.css", type: "text/css; charset=utf-8" }],
  ["/icon.svg", { file: "icon.svg", type: "image/svg+xml" }],
  ["/usage-panel.html", { file: "usage-panel.html", type: "text/html; charset=utf-8" }],
  ["/usage-panel.js", { file: "usage-panel.js", type: "text/javascript; charset=utf-8" }],
  ["/usage-panel-logic.js", { file: "usage-panel-logic.js", type: "text/javascript; charset=utf-8" }],
])

function wantsJsonp(url) {
  const callback = url.searchParams.get("callback") || ""
  return /^[A-Za-z_$][A-Za-z0-9_$]*$/.test(callback) ? callback : ""
}

function sendApiBody(res, url, body, extraHeaders = {}) {
  const callback = wantsJsonp(url)
  if (callback) {
    res.writeHead(200, {
      "content-type": "text/javascript; charset=utf-8",
      "cache-control": "no-store",
      ...extraHeaders,
    }).end(`${callback}(${JSON.stringify(body)})`)
    return
  }
  res.writeHead(200, { "content-type": "application/json", "cache-control": "no-store", ...extraHeaders })
    .end(JSON.stringify(body))
}

function serve(port, options) {
  const csrfToken =
    typeof options?.csrfToken === "string" && options.csrfToken.trim()
      ? options.csrfToken.trim()
      : options?.requireCsrf === false
        ? ""
        : createCsrfToken(24)

  return new Promise((resolve, reject) => {
    const server = createServer(async (req, res) => {
      try {
        if (!isLoopbackHost(req.headers.host)) {
          res.writeHead(403, { "content-type": "application/json" }).end(JSON.stringify({ ok: false, error: "forbidden host" }))
          return
        }
        const url = new URL(req.url || "/", "http://127.0.0.1")
        const origin = req.headers.origin
        if (!isLoopbackOrigin(origin)) {
          res.writeHead(403, { "content-type": "application/json" }).end(JSON.stringify({ ok: false, error: "forbidden origin" }))
          return
        }
        if (req.method === "OPTIONS") {
          res.writeHead(204, {
            "access-control-allow-origin": origin || "null",
            "access-control-allow-headers": "content-type, x-magpie-token",
            "access-control-allow-methods": "GET, POST, OPTIONS",
            vary: "Origin",
          }).end()
          return
        }
        const setApiCors = () => {
          if (origin) {
            res.setHeader("access-control-allow-origin", origin)
            res.setHeader("vary", "Origin")
          }
        }
        if (url.pathname === "/api/billing-protection") {
          setApiCors()
          if (req.method !== "GET") {
            res.writeHead(405, { "content-type": "application/json" })
              .end(JSON.stringify({ ok: false, error: "method not allowed" }))
            return
          }
          let body
          try {
            body = readA6apiProtection({ stateDir: billingStateDir(options) })
          } catch (err) {
            body = { ok: false, error: String(err?.message || err).slice(0, 200), data: null }
          }
          sendApiBody(res, url, body)
          return
        }
        if (url.pathname === "/api/status") {
          setApiCors()
          if (req.method !== "GET") {
            res.writeHead(405, { "content-type": "application/json" }).end(JSON.stringify({ ok: false, error: "method not allowed" }))
            return
          }
          const path = statusSnapshotPath(options)
          let body
          try {
            body = readStatusSnapshot({ path, staleAfterSec: options?.statusStaleAfterSec })
          } catch (err) {
            body = refreshFailure(path, String(err?.message || err))
          }
          sendApiBody(res, url, withOptimizeStatus(body, options))
          return
        }
        if (url.pathname === "/api/status/refresh") {
          setApiCors()
          if (req.method !== "POST" && req.method !== "GET") {
            res.writeHead(405, { "content-type": "application/json" }).end(JSON.stringify({ ok: false, error: "method not allowed" }))
            return
          }
          const refreshToken = req.headers["x-magpie-token"] || url.searchParams.get("t") || ""
          if (csrfToken && !verifyCsrfToken(String(refreshToken), csrfToken)) {
            res.writeHead(403, { "content-type": "application/json" })
              .end(JSON.stringify({ ok: false, error: "forbidden: invalid or missing CSRF token" }))
            return
          }
          const path = statusSnapshotPath(options)
          const repo = findRepo()
          const cli = repo
            ? await runCli(repo, ["--json", "--write-snapshot"], 60_000, options)
            : { error: "workspace repo not found（设 MAGPIE_WORKSPACE）" }
          if (typeof cli?.error === "string" && cli.error !== "") {
            res.writeHead(502, { "content-type": "application/json", "cache-control": "no-store" })
              .end(JSON.stringify(withOptimizeStatus(refreshFailure(path, cli.error), options)))
            return
          }
          try {
            writeStatusSnapshot(path, cli)
          } catch (err) {
            res.writeHead(502, { "content-type": "application/json", "cache-control": "no-store" })
              .end(JSON.stringify(withOptimizeStatus(refreshFailure(path, `快照写入失败：${String(err?.message || err)}`), options)))
            return
          }
          sendApiBody(res, url, withOptimizeStatus(
            readStatusSnapshot({ path, staleAfterSec: options?.statusStaleAfterSec }), options))
          return
        }
        if (url.pathname === "/api/optimize") {
          setApiCors()
          if (req.method !== "POST" && req.method !== "GET") {
            res.writeHead(405, { "content-type": "application/json" }).end(JSON.stringify({ ok: false, error: "method not allowed" }))
            return
          }
          const token = req.headers["x-magpie-token"] || url.searchParams.get("t") || ""
          if (csrfToken && !verifyCsrfToken(String(token), csrfToken)) {
            res.writeHead(403, { "content-type": "application/json" })
              .end(JSON.stringify({ ok: false, error: "forbidden: invalid or missing CSRF token" }))
            return
          }
          const statePath = optimizeStatePath(options)
          const state = readOptimizeState(statePath)
          const nowS = Math.floor(Date.now() / 1000)
          const rawModels = String(url.searchParams.get("models") || "").trim()
          const models = rawModels
            ? rawModels.split(",").map((m) => m.trim()).filter(Boolean).slice(0, 32)
            : []
          if (models.some((m) => !/^[A-Za-z0-9._:\/-]+$/.test(m) || m.length > 128)) {
            sendApiBody(res, url, { ok: false, error: "invalid model" })
            return
          }
          const single = models.length > 0
          const snapPath = statusSnapshotPath(options)
          const snap = readStatusSnapshot({ path: snapPath, staleAfterSec: options?.statusStaleAfterSec })
          const snapAccount = String(snap?.data?.accountId || "").trim()
          const accountId = /^[A-Za-z0-9._-]{1,64}$/.test(snapAccount) ? snapAccount : null
          const accountKey = accountId ? `${accountId}:` : ""
          const stateKey = single ? `${accountKey}${models.join(",")}` : `${accountKey}__all__`
          if (optimizeInFlight.has(OPTIMIZE_BUSY_KEY)) {
            sendApiBody(res, url, { ok: false, error: "busy", message: "该范围正在优化，请等待完成" })
            return
          }
          const last = single
            ? Number((state.by_model || {})[stateKey] || 0)
            : Number(state.last_at || 0)
          const wait = OPTIMIZE_COOLDOWN_S - (nowS - last)
          if (Number.isFinite(last) && last > 0 && wait > 0) {
            sendApiBody(res, url, {
              ok: false, error: "cooldown", retry_after_s: wait,
              message: `刚优化过${single ? ` ${stateKey}` : ""}，${Math.ceil(wait / 60)} 分钟后再试`,
            })
            return
          }
          optimizeInFlight.set(OPTIMIZE_BUSY_KEY, nowS)
          try {
          const repo = findRepo()
          if (!repo) {
            sendApiBody(res, url, { ok: false, error: "workspace repo not found（设 MAGPIE_WORKSPACE）" })
            return
          }
          // 冷+热都收敛：全量用 --all-models；单条用 --models；--demand-window 0 不按请求窗口裁剪。
          const scopeArgs = single
            ? ["--models", models.join(",")]
            : ["--all-models"]
          const accountArgs = accountId ? ["--account", accountId] : []
          const result = await runPython(repo, "a6api_route_pin.py",
            ["apply", ...scopeArgs, ...accountArgs, "--demand-window", "0"],
            300_000, options)
          const exitCode = Number(result.code ?? 0)
          const applyError = result.error
            || (exitCode !== 0 ? `apply 失败（exit ${exitCode}）` : null)
          const failedModels = [...String(result.stdout || "").matchAll(/^\s*-\s+([^:]+):/gm)]
            .map((m) => m[1].trim()).filter(Boolean).slice(0, 32)
          const doneS = Math.floor(Date.now() / 1000)
          const byModel = state.by_model && typeof state.by_model === "object" ? { ...state.by_model } : {}
          if (single && !applyError) byModel[stateKey] = doneS
          const nextState = {
            ...state,
            last_ok: !applyError,
            last_error: applyError ? String(applyError).slice(0, 300) : "",
            last_tail: String(result.stdout || "").slice(-600),
          }
          if (single) nextState.by_model = byModel
          else if (!applyError) nextState.last_at = doneS
          writeOptimizeState(statePath, nextState)
          // 即使 apply 只写入了一部分，也要重建快照，不能把旧池当成优化结果。
          const cli = await runCli(repo, ["--json", "--write-snapshot", ...accountArgs], 120_000, options)
          if (typeof cli?.error === "string" && cli.error !== "") {
            const prefix = applyError ? `${applyError}；` : ""
            sendApiBody(res, url, {
              ok: false,
              partial: Boolean(applyError),
              failedModels,
              error: `${prefix}状态快照刷新失败：${cli.error}`,
            })
            return
          }
          const path = statusSnapshotPath(options)
          try {
            writeStatusSnapshot(path, cli)
          } catch (err) {
            const prefix = applyError ? `${applyError}；` : ""
            sendApiBody(res, url, {
              ok: false,
              partial: Boolean(applyError),
              failedModels,
              error: `${prefix}状态快照写入失败：${String(err?.message || err)}`,
            })
            return
          }
          if (applyError) {
            const detail = failedModels.length ? `：${failedModels.join(", ")}` : ""
            sendApiBody(res, url, {
              ok: false,
              partial: true,
              failedModels,
              error: `${applyError}${detail}`,
              status: withOptimizeStatus(
                readStatusSnapshot({ path, staleAfterSec: options?.statusStaleAfterSec }), options),
            })
            return
          }
          sendApiBody(res, url, {
            ok: true,
            optimize: { last_at: doneS, cooldown_s: OPTIMIZE_COOLDOWN_S, models, accountId },
            status: withOptimizeStatus(
              readStatusSnapshot({ path, staleAfterSec: options?.statusStaleAfterSec }), options),
          })
          return
          } finally {
            optimizeInFlight.delete(OPTIMIZE_BUSY_KEY)
          }
        }
        if (url.pathname === "/usage-data.js") {
          if (req.method !== "GET") {
            res.writeHead(405, { "content-type": "application/json" }).end(JSON.stringify({ ok: false, error: "method not allowed" }))
            return
          }
          const rawDomain = (url.searchParams.get("domain") || "a6api").trim().toLowerCase()
          if (rawDomain === "all" && csrfToken && !verifyCsrfToken(String(req.headers["x-magpie-token"] || ""), csrfToken)) {
            res.writeHead(403, { "content-type": "application/json" })
              .end(JSON.stringify({ ok: false, error: "forbidden: token required for domain=all" }))
            return
          }
          const overlayDomains = new Set(Object.values(loadStationsOverlay().providerDomains || {}))
          const domain = ["a6api", "relay", "all"].includes(rawDomain) || overlayDomains.has(rawDomain)
            ? rawDomain
            : "a6api"
          const { js } = renderDomainUsageScript({ domain })
          res.writeHead(200, {
            "content-type": "text/javascript; charset=utf-8",
            "cache-control": "no-store",
            "x-content-type-options": "nosniff",
          }).end(js)
          return
        }
        const spec = STATIC_ROUTES.get(url.pathname)
        if (!spec) {
          res.writeHead(404).end("not found")
          return
        }
        const assetPath = join(PAGE, spec.file)
        if (!existsSync(assetPath)) {
          res.writeHead(404).end("not found")
          return
        }
        const headers = {
          "content-type": spec.type,
          "cache-control": "no-store",
          "x-content-type-options": "nosniff",
        }
        if (spec.injectCsrf && csrfToken) {
          res.writeHead(200, headers).end(injectCsrfMeta(readFileSync(assetPath, "utf8"), csrfToken))
          return
        }
        let body = readFileSync(assetPath, "utf8")
        if (spec.classic) {
          // Magpie 侧边栏在 sandbox iframe 中打开页面：ES module 会因 opaque origin
          // 触发 CORS 而被拦，普通脚本不会；同一份源码去掉 export 后按 classic 提供。
          body = body.replace(/^export\s+/gm, "")
        }
        res.writeHead(200, headers).end(body)
      } catch (err) {
        if (!res.headersSent) {
          res.writeHead(500, { "content-type": "application/json" })
            .end(JSON.stringify({ ok: false, error: String(err?.message || "internal error") }))
        }
      }
    })
    server._csrfToken = csrfToken
    listenWithRetry(server, {
      port,
      retryMs: options?.listenRetryMs,
      windowMs: options?.listenRetryWindowMs,
      signal: options?.signal,
    }).then(
      () => resolve(server),
      (err) => reject(err)
    )
  })
}

const DEFAULT_TAKEOVER_RETRY_MS = 500
let started = null
let takeoverTimer = null
let activeServerHandle = null
let activeSchedulerTimers = []
let hostShutdownBound = false

function wrapServerHandle(srv) {
  const addr = srv.address()
  const handle = {
    port: addr.port,
    csrfToken: srv._csrfToken || "",
    close: () => new Promise((res) => srv.close(() => res())),
  }
  activeServerHandle = handle
  return handle
}

function cleanupHost() {
  if (takeoverTimer) {
    clearTimeout(takeoverTimer)
    takeoverTimer = null
  }
  for (const t of activeSchedulerTimers) {
    try {
      clearTimeout(t)
      clearInterval(t)
    } catch {
      /* ignore */
    }
  }
  activeSchedulerTimers = []
  killActiveChildren()
  if (activeServerHandle) {
    const h = activeServerHandle
    activeServerHandle = null
    started = null
    try {
      void h.close()
    } catch {
      /* ignore */
    }
  }
}

function ensureHostShutdown() {
  if (hostShutdownBound) return
  hostShutdownBound = true
  bindHostShutdown(cleanupHost)
}

function scheduleBackgroundTakeover(port, options) {
  if (takeoverTimer) return
  const rawRetry = Number(options?.takeoverRetryMs)
  if (rawRetry === 0) return
  const intervalMs = Number.isFinite(rawRetry) && rawRetry > 0 ? rawRetry : DEFAULT_TAKEOVER_RETRY_MS
  takeoverTimer = setTimeout(() => {
    takeoverTimer = null
    serve(port, { ...(options || {}), listenRetryWindowMs: 0 })
      .then((srv) => {
        const handle = wrapServerHandle(srv)
        started = Promise.resolve(handle)
        console.log(`[a6api-router] took over port and listening on http://127.0.0.1:${handle.port}`)
      })
      .catch((err) => {
        if (err?.code === "EADDRINUSE") {
          scheduleBackgroundTakeover(port, options)
        } else {
          console.error("[a6api-router] background takeover stopped:", err?.message || err)
        }
      })
  }, intervalMs)
  if (typeof takeoverTimer.unref === "function") {
    takeoverTimer.unref()
  }
}

/** 取消后台端口接管并释放已接管实例（供单测清理）。 */
export async function stopBackgroundTakeover() {
  if (takeoverTimer) {
    clearTimeout(takeoverTimer)
    takeoverTimer = null
  }
  if (activeServerHandle) {
    const h = activeServerHandle
    activeServerHandle = null
    started = null
    await h.close()
  }
}

/** 启动本地看板服务（导出供测试用 port:0 取临时端口；生产由 server() 调）。 */
export function start(options) {
  if (!started) {
    const rawPort = Number(options?.port)
    const port = Number.isFinite(rawPort) && rawPort >= 0 ? rawPort : 3481
    started = serve(port, options)
      .then((srv) => {
        const handle = wrapServerHandle(srv)
        console.log(`[a6api-router] listening on http://127.0.0.1:${handle.port}`)
        return handle
      })
      .catch((err) => {
        // 结构化 ListenError（含 port/原因）——不抛裸异常，插件宿主存活；
        // 若为热重载端口占用（EADDRINUSE），后台持续重试接管直至旧宿主释放。
        console.error("[a6api-router] could not start:", err?.message || err)
        started = null
        if (err?.code === "EADDRINUSE") {
          console.warn("[a6api-router] port currently in use; scheduling background takeover retry")
          scheduleBackgroundTakeover(port, options)
        }
        return null
      })
  }
  return started
}

// 本插件只承载看板 + 周期任务（server/schedulers/page）：**不声明 auth**。a6api 的
// auth（含独立账号卡）唯一所有者是 a6api 自己的 relay 插件——同一 provider 双声明时宿主
// auths() 后加载者胜（生成插件追加在静态插件之后），本插件的 auth.usage 会被顶掉（卡消失）；
// 反向 prefer 本插件时其 loader 返回的 globalThis.fetch 又会绕过 relay 的缓存/账单 429 guard。
// 账号卡元数据由投影写进 a6api relay manifest 的 usage_options（2026-11-15，计划 §5.1/§6.1）。
export default {
  id: "magpie-a6api-router",
  server: async (input, options) => {
    ensureHostShutdown()
    // Non-blocking startup so Magpie host.js sequential init never stalls during hot-reload.
    void start({ listenRetryWindowMs: 1500, ...(options || {}) })
    if (activeSchedulerTimers.length === 0) {
      activeSchedulerTimers = startScheduler(options)
    }
    return {}
  },
}
