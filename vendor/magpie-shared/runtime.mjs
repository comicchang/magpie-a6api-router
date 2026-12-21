/**
 * _shared/runtime.mjs — Magpie 插件通用运行时原语（零供应商耦合，可独立开源发布）。
 *
 * 统一封装跨插件共用的环境解析、Python CLI 桥接、凭据文件读取与端口重试监听，
 * 消除各插件之间的相对路径互引与对特定仓库目录结构的硬编码依赖。
 *
 * 环境变量优先级（通用名优先，兼容旧变量）：
 *   - 解释器：`MAGPIE_PYTHON` > `DOTAI_PYTHON` > `command -v python3`
 *   - 状态目录：`MAGPIE_STATE_DIR` > `DOTAI_STATE_DIR` > `~/.local/share/magpie` (回退 `~/.local/share/dotai`)
 *   - 缓存目录：`MAGPIE_CACHE_DIR` > `DOTAI_CACHE_DIR` > `~/.cache/magpie` (回退 `~/.cache/dotai`)
 *   - 凭据来源：由 Magpie 宿主通过插件 `options.env` / `auth` 钩子主动传入，或进程环境变量 / 显式 `options.envFile` / `MAGPIE_ENV_FILE`（绝不隐式读取 `profiles/common/common.sh` 或 `~/.config/magpie/`）
 *   - 工作区根：`options.repoRoot` > `MAGPIE_WORKSPACE` > `DOTAI_REPO` > 向上探测 marker
 */

import { randomBytes, timingSafeEqual } from "node:crypto";
import { existsSync, readFileSync } from "node:fs";
import { homedir } from "node:os";
import { dirname, join, resolve } from "node:path";

export const DEFAULT_FILL_SENTINEL = "__FILL_ME__";

const CACHE_MARKERS = [
  "a6api-router",
  "a6api-maintenance",
  "a6api-sched",
  "a6api-peak",
  "a6api-spend-watch",
  "billing-guard",
  "cache-hit-rate",
  "channel_fingerprints.json",
  "a6api-maintenance.disabled",
  "billing-guard.disabled",
  "billing-guard.executors-on",
  "billing-protection.disabled",
];

/** 返回环境变量列表中第一个非空（trim 后）的值。 */
export function envGet(names, env = process.env) {
  const list = Array.isArray(names) ? names : [names];
  for (const name of list) {
    const raw = env?.[name];
    if (typeof raw === "string" && raw.trim() !== "") return raw.trim();
  }
  return "";
}

function cacheRootHasMarkers(dir) {
  if (!dir || !existsSync(dir)) return false;
  return CACHE_MARKERS.some((marker) => existsSync(join(dir, marker)));
}

/** 默认状态根目录：`MAGPIE_STATE_DIR` > `DOTAI_STATE_DIR` > 已存在的新目录 > 已存在的旧目录 > 新目录。 */
export function defaultStateBaseDir(env = process.env) {
  const explicit = envGet(["MAGPIE_STATE_DIR", "DOTAI_STATE_DIR"], env);
  if (explicit) return explicit;
  const newRoot = join(homedir(), ".local", "share", "magpie");
  if (existsSync(newRoot)) return newRoot;
  const legacyRoot = join(homedir(), ".local", "share", "dotai");
  if (existsSync(legacyRoot)) return legacyRoot;
  return newRoot;
}

/** 默认缓存根目录：`MAGPIE_CACHE_DIR` > `DOTAI_CACHE_DIR` > 含插件缓存的新目录 > 已存在的旧目录 > 新目录。 */
export function defaultCacheBaseDir(env = process.env) {
  const explicit = envGet(["MAGPIE_CACHE_DIR", "DOTAI_CACHE_DIR"], env);
  if (explicit) return explicit;
  const newRoot = join(homedir(), ".cache", "magpie");
  if (cacheRootHasMarkers(newRoot)) return newRoot;
  const legacyRoot = join(homedir(), ".cache", "dotai");
  if (existsSync(legacyRoot)) return legacyRoot;
  return newRoot;
}

/** 解析状态根下子路径：显式 env 优先；否则优先已存在的新路径，回退已存在的旧路径。 */
export function resolveStatePath(parts, env = process.env) {
  const segs = Array.isArray(parts) ? parts : [parts];
  const explicit = envGet(["MAGPIE_STATE_DIR", "DOTAI_STATE_DIR"], env);
  if (explicit) return join(explicit, ...segs);
  const newPath = join(homedir(), ".local", "share", "magpie", ...segs);
  if (existsSync(newPath)) return newPath;
  const legacyPath = join(homedir(), ".local", "share", "dotai", ...segs);
  if (existsSync(legacyPath)) return legacyPath;
  return newPath;
}

/** 解析缓存根下子路径：显式 env 优先；否则优先已存在的新路径，回退已存在的旧路径。 */
export function resolveCachePath(parts, env = process.env) {
  const segs = Array.isArray(parts) ? parts : [parts];
  const explicit = envGet(["MAGPIE_CACHE_DIR", "DOTAI_CACHE_DIR"], env);
  if (explicit) return join(explicit, ...segs);
  const newPath = join(homedir(), ".cache", "magpie", ...segs);
  if (existsSync(newPath)) return newPath;
  const legacyPath = join(homedir(), ".cache", "dotai", ...segs);
  if (existsSync(legacyPath)) return legacyPath;
  return newPath;
}

/** 返回需要检查的 kill switch 候选路径列表（显式 env 时仅检查该目录；否则同时检查新旧目录）。 */
export function killSwitchPaths(filename, env = process.env) {
  const explicit = envGet(["MAGPIE_CACHE_DIR", "DOTAI_CACHE_DIR"], env);
  if (explicit) return [join(explicit, filename)];
  return [
    join(homedir(), ".cache", "magpie", filename),
    join(homedir(), ".cache", "dotai", filename),
  ];
}

/** 定位 stations overlay JSON（MAGPIE_STATIONS_FILE > DOTAI_STATIONS_FILE > ~/.config/magpie/stations.json）。 */
export function resolveStationsFile(env = process.env) {
  const explicit = envGet(["MAGPIE_STATIONS_FILE", "DOTAI_STATIONS_FILE"], env);
  if (explicit) return explicit;
  const cfgDir = envGet(["MAGPIE_CONFIG_DIR"], env);
  if (cfgDir) {
    const candidate = join(cfgDir, "stations.json");
    if (existsSync(candidate)) return candidate;
  }
  const xdg = envGet(["XDG_CONFIG_HOME"], env);
  if (xdg && xdg.startsWith("/")) {
    const candidate = join(xdg, "magpie", "stations.json");
    if (existsSync(candidate)) return candidate;
  }
  const fallback = join(homedir(), ".config", "magpie", "stations.json");
  return existsSync(fallback) ? fallback : "";
}

/** 加载并归一化 stations overlay JSON（兼容对象结构与旧裸数组结构；缺失/损坏返回安全空对象）。 */
export function loadStationsOverlay(env = process.env) {
  const empty = {
    path: "",
    schemaVersion: 1,
    defaultFxRmbPerUsd: 6.72,
    privateModelPrefix: "",
    scenarioPriority: {},
    balanceAliases: {},
    providerDomains: {},
    internalStations: new Set(),
    preserveUidStations: new Set(),
    stations: [],
  };
  const file = resolveStationsFile(env);
  if (!file || !existsSync(file)) return empty;
  let raw;
  try {
    raw = JSON.parse(readFileSync(file, "utf8"));
  } catch {
    return empty;
  }
  const meta = raw && typeof raw === "object" && !Array.isArray(raw) ? raw : {};
  const list = Array.isArray(raw) ? raw : Array.isArray(meta.stations) ? meta.stations : [];
  const providerDomains = {};
  if (meta.provider_domains && typeof meta.provider_domains === "object") {
    for (const [k, v] of Object.entries(meta.provider_domains)) {
      const ks = String(k || "").trim().toLowerCase();
      const vs = String(v || "").trim().toLowerCase();
      if (ks && vs) providerDomains[ks] = vs;
    }
  }
  const balanceAliases = {};
  if (meta.balance_aliases && typeof meta.balance_aliases === "object") {
    for (const [k, v] of Object.entries(meta.balance_aliases)) {
      const ks = String(k || "").trim().toLowerCase();
      const vs = String(v || "").trim().toLowerCase();
      if (ks && vs) balanceAliases[ks] = vs;
    }
  }
  const internalStations = new Set();
  const preserveUidStations = new Set();
  if (Array.isArray(meta.preserve_uid_stations)) {
    for (const s of meta.preserve_uid_stations) {
      const k = String(s || "").trim().toLowerCase();
      if (k) preserveUidStations.add(k);
    }
  }
  const aliasCandidates = [];
  const stations = [];
  for (const item of list) {
    if (!item || typeof item !== "object" || !item.id) continue;
    const id = String(item.id).trim().toLowerCase();
    if (!id) continue;
    const aliases = Array.isArray(item.aliases)
      ? item.aliases.map((a) => String(a || "").trim().toLowerCase()).filter((a) => a && a !== id)
      : [];
    const domain = String(item.domain || "").trim().toLowerCase();
    const internal = Boolean(item.internal);
    const preserveUid = Boolean(item.preserve_uid);
    const keyEnvs = [];
    if (typeof item.api_key_env === "string" && item.api_key_env.trim()) keyEnvs.push(item.api_key_env.trim());
    if (Array.isArray(item.key_envs)) {
      for (const k of item.key_envs) {
        const s = String(k || "").trim();
        if (s && !keyEnvs.includes(s)) keyEnvs.push(s);
      }
    }
    const norm = {
      id,
      name: String(item.name || id),
      family: String(item.family || item.kind || "newapi").trim().toLowerCase(),
      api_base: String(item.api_base || item.base_url || "").trim(),
      console_base: String(item.console_base || item.api_base || item.base_url || "").trim(),
      key_envs: keyEnvs,
      aliases,
      internal,
      preserve_uid: preserveUid,
      domain,
      billing_protocol: String(item.billing_protocol || "newapi_billing").trim(),
      recharge_k: Number.isFinite(Number(item.recharge_k)) ? Number(item.recharge_k) : 1.0,
    };
    stations.push(norm);
    if (internal) {
      internalStations.add(id);
      for (const a of aliases) internalStations.add(a);
    }
    if (preserveUid) {
      preserveUidStations.add(id);
      for (const a of aliases) preserveUidStations.add(a);
    }
    if (!internal && !preserveUid) {
      for (const a of aliases) aliasCandidates.push([a, id]);
    }
    if (domain) {
      if (!(id in providerDomains)) providerDomains[id] = domain;
      for (const a of aliases) {
        if (!(a in providerDomains)) providerDomains[a] = domain;
      }
    }
  }
  for (const [a, id] of aliasCandidates) {
    if (internalStations.has(a) || internalStations.has(id) || preserveUidStations.has(a) || preserveUidStations.has(id)) {
      continue;
    }
    if (!(a in balanceAliases)) balanceAliases[a] = id;
  }
  const locAlias = { work: "primary", worklite: "secondary", wfh: "remote", home: "home" };
  const scenarioPriority = {};
  if (meta.scenario_priority && typeof meta.scenario_priority === "object") {
    for (const [k, v] of Object.entries(meta.scenario_priority)) {
      if (!Array.isArray(v)) continue;
      const canon = locAlias[String(k || "").trim().toLowerCase()] || String(k || "").trim().toLowerCase();
      const order = v.map((x) => String(x || "").trim()).filter(Boolean);
      if (canon && order.length) scenarioPriority[canon] = order;
    }
  }
  return {
    path: file,
    schemaVersion: Number.isFinite(Number(meta.schema_version)) ? Number(meta.schema_version) : 1,
    defaultFxRmbPerUsd: Number.isFinite(Number(meta.default_fx_rmb_per_usd)) ? Number(meta.default_fx_rmb_per_usd) : 6.72,
    privateModelPrefix: String(meta.private_model_prefix || "").trim().toLowerCase(),
    scenarioPriority,
    balanceAliases,
    providerDomains,
    internalStations,
    preserveUidStations,
    stations,
  };
}

/** 解析工作区根目录：显式 override > envVars > 从 startDir 向上探测 markerRel。 */
export function findWorkspaceRoot(
  markerRel,
  { override = "", envVars = ["MAGPIE_WORKSPACE", "DOTAI_REPO"], startDir = process.cwd(), maxDepth = 8, env = process.env } = {}
) {
  const check = (dir) => Boolean(dir && existsSync(join(dir, markerRel)));
  if (typeof override === "string" && override.trim() && check(override.trim())) return override.trim();
  for (const name of envVars) {
    const val = typeof env?.[name] === "string" ? env[name].trim() : "";
    if (val && check(val)) return val;
  }
  let cur = resolve(startDir);
  for (let i = 0; i < maxDepth; i++) {
    if (check(cur)) return cur;
    const parent = dirname(cur);
    if (parent === cur) break;
    cur = parent;
  }
  return "";
}

function cleanSecretValue(val, sentinel = DEFAULT_FILL_SENTINEL) {
  if (typeof val !== "string") return "";
  const s = val.trim();
  if (!s || s === sentinel || s.startsWith("__") || (s.startsWith("${") && s.endsWith("}"))) return "";
  return s;
}

/**
 * 从 Magpie 传入的插件 `options` 中提取环境变量表（`options.env` + 可选结构化 `options.a6api`）。
 * 插件不自行读取 `common.sh` 或 `~/.config/magpie/`，所有凭据均由宿主通过 `options` 主动传入。
 */
export function extractPluginEnv(options = {}, { sentinel = DEFAULT_FILL_SENTINEL } = {}) {
  const out = {};
  const rawEnv = options && typeof options === "object" && options.env && typeof options.env === "object" ? options.env : null;
  if (rawEnv && !Array.isArray(rawEnv)) {
    for (const [k, v] of Object.entries(rawEnv)) {
      const key = String(k || "").trim();
      const val = cleanSecretValue(typeof v === "number" ? String(v) : v, sentinel);
      if (key && val) out[key] = val;
    }
  }
  const a6 = options && typeof options === "object" && options.a6api && typeof options.a6api === "object" ? options.a6api : null;
  if (a6 && !Array.isArray(a6)) {
    const apiKey = cleanSecretValue(a6.apiKey ?? a6.modelToken ?? a6.key, sentinel);
    const consoleKey = cleanSecretValue(a6.consoleKey ?? a6.consoleApiKey, sentinel);
    const consoleUid = cleanSecretValue(a6.consoleUid !== undefined ? String(a6.consoleUid) : (a6.uid !== undefined ? String(a6.uid) : ""), sentinel);
    if (apiKey && !out.A6API_API_KEY) out.A6API_API_KEY = apiKey;
    if (consoleKey && !out.A6API_CONSOLE_API_KEY) out.A6API_CONSOLE_API_KEY = consoleKey;
    if (consoleUid && !out.A6API_CONSOLE_UID) out.A6API_CONSOLE_UID = consoleUid;
  }
  return out;
}

/** 解析显式凭据 env 文件路径（仅当显式传入 `envFile` 或设置 `MAGPIE_ENV_FILE` 时返回，绝不隐式读取仓库 `common.sh`）。 */
export function resolveEnvFile({ envFile = "", env = process.env } = {}) {
  if (typeof envFile === "string" && envFile.trim()) return envFile.trim();
  const fromEnv = typeof env?.MAGPIE_ENV_FILE === "string" ? env.MAGPIE_ENV_FILE.trim() : "";
  if (fromEnv) return fromEnv;
  return "";
}

/**
 * 读取敏感变量：优先进程/注入环境变量 → 显式 `envFile`/`MAGPIE_ENV_FILE`（绝不隐式读 `common.sh` 或 Magpie 配置文件）。
 * 命中哨兵值（如 `__FILL_ME__`）视作未配置，返回空串。
 */
export function readSecretFromEnv(
  name,
  { envFile = "", repoRoot = "", sentinel = DEFAULT_FILL_SENTINEL, env = process.env } = {}
) {
  if (!name) return "";
  const fromEnv = cleanSecretValue(env?.[name], sentinel);
  if (fromEnv) return fromEnv;
  const file = resolveEnvFile({ envFile, repoRoot, env });
  if (!file) return "";
  try {
    const text = readFileSync(file, "utf8");
    const escaped = String(name).replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
    const m = text.match(new RegExp(`^(?:export\\s+)?${escaped}=(?:"([^"]*)"|'([^']*)'|([^\\s#]+))`, "m"));
    return cleanSecretValue(m ? (m[1] ?? m[2] ?? m[3] ?? "") : "", sentinel);
  } catch {
    return "";
  }
}

function shDoubleQuote(s) {
  return `"${String(s).replace(/[\\"$`]/g, "\\$&")}"`;
}

/**
 * 通用 Python 解释器解析前缀（POSIX sh，绝不烘焙版本号或绝对路径）：
 *   `MAGPIE_PYTHON` > `DOTAI_PYTHON` > `command -v python3`；缺失显式 exit 127。
 */
export const PYTHON_SHELL_PREFIX = [
  '[ -d /opt/homebrew/bin ] && export PATH="/opt/homebrew/bin:/opt/homebrew/sbin:$PATH"',
  'py="${MAGPIE_PYTHON:-${DOTAI_PYTHON:-}}"; [ -n "$py" ] || py="$(command -v python3)"',
  'if [ -z "$py" ]; then echo "magpie-plugin: python3 不可用（请设 MAGPIE_PYTHON 或 DOTAI_PYTHON 或确保 PATH 有 python3）" >&2; exit 127; fi',
].join("; ");

/** 构造 Python CLI 执行命令：解析解释器 → 可选 source envFile → exec CLI。 */
export function pyCmd(repo, script, args = [], { envFile, scriptsDir } = {}) {
  const quoted = args.map((a) => shDoubleQuote(a)).join(" ");
  const cli = shDoubleQuote(scriptsDir ? join(scriptsDir, script) : join(repo, "scripts", script));
  const envPath = envFile === null ? "" : resolveEnvFile({ envFile, repoRoot: repo });
  const sourcePart = envPath ? `set -a; . ${shDoubleQuote(envPath)} 2>/dev/null; set +a; ` : "";
  return `${PYTHON_SHELL_PREFIX}; ${sourcePart}exec "$py" ${cli}${quoted ? ` ${quoted}` : ""}`;
}

// ---- 本地 HTTP 端口重试监听（宿主热重载防 EADDRINUSE 击穿进程） ----

export const DEFAULT_LISTEN_RETRY_MS = 250;
export const DEFAULT_LISTEN_RETRY_WINDOW_MS = 5000;

export function listenFailure(port, err) {
  const code = typeof err?.code === "string" && err.code !== "" ? err.code : "ELISTENFAILED";
  const reason = String(err?.message || err || "unknown");
  const failure = new Error(`监听 127.0.0.1:${port} 失败（${code}）：${reason}`);
  failure.name = "ListenError";
  failure.code = code;
  failure.port = port;
  failure.reason = reason;
  return failure;
}

export function listenWithRetry(server, { port, host = "127.0.0.1", retryMs, windowMs, signal } = {}) {
  const step = Number.isFinite(Number(retryMs)) && Number(retryMs) >= 0 ? Number(retryMs) : DEFAULT_LISTEN_RETRY_MS;
  const window =
    Number.isFinite(Number(windowMs)) && Number(windowMs) >= 0 ? Number(windowMs) : DEFAULT_LISTEN_RETRY_WINDOW_MS;
  return new Promise((resolvePromise, reject) => {
    if (signal?.aborted) {
      reject(listenFailure(port, new Error("aborted")));
      return;
    }
    const startedAt = Date.now();
    let timer = null;
    const onAbort = () => settle(reject, listenFailure(port, new Error("aborted")));
    const settle = (fn, arg) => {
      if (timer) {
        clearTimeout(timer);
        timer = null;
      }
      signal?.removeEventListener("abort", onAbort);
      server.off?.("error", onError);
      server.off?.("listening", onListening);
      fn(arg);
    };
    const onListening = () => settle(resolvePromise, server.address());
    const onError = (err) => {
      server.off?.("listening", onListening);
      if (err?.code === "EADDRINUSE" && Date.now() - startedAt + step <= window) {
        timer = setTimeout(attempt, step);
        timer.unref?.();
        return;
      }
      settle(reject, listenFailure(port, err));
    };
    const attempt = () => {
      timer = null;
      if (signal?.aborted) {
        settle(reject, listenFailure(port, new Error("aborted")));
        return;
      }
      server.listen(port, host, onListening);
    };
    signal?.addEventListener("abort", onAbort, { once: true });
    server.on("error", onError);
    attempt();
  });
}

// ---- 共享 Magpie 宿主生命周期与本地环回安全原语 ----

export function isLoopbackHost(hostHeader) {
  if (typeof hostHeader !== "string" || !hostHeader.trim()) return false;
  const host = hostHeader.trim().toLowerCase();
  return /^127\.0\.0\.1(?::\d+)?$/.test(host) || /^localhost(?::\d+)?$/.test(host) || /^\[::1\](?::\d+)?$/.test(host);
}

export function isLoopbackOrigin(originHeader) {
  if (!originHeader) return true;
  if (String(originHeader).trim().toLowerCase() === "null") return true;
  try {
    const h = new URL(originHeader).hostname.toLowerCase();
    return h === "127.0.0.1" || h === "localhost" || h === "::1" || h === "[::1]";
  } catch {
    return false;
  }
}

export function createCsrfToken(bytes = 24) {
  return randomBytes(bytes).toString("hex");
}

export function verifyCsrfToken(provided, expected) {
  if (typeof provided !== "string" || typeof expected !== "string" || !provided || !expected) {
    return false;
  }
  const a = Buffer.from(provided, "utf8");
  const b = Buffer.from(expected, "utf8");
  if (a.length !== b.length) return false;
  return timingSafeEqual(a, b);
}

export function injectCsrfMeta(html, token, metaName = "magpie-csrf") {
  const safeToken = String(token || "").replace(/[^A-Za-z0-9._-]/g, "");
  const tag = `<meta name="${metaName}" content="${safeToken}">`;
  const source = String(html || "");
  if (source.includes("</head>")) {
    return source.replace("</head>", `  ${tag}\n</head>`);
  }
  return `${tag}\n${source}`;
}

/**
 * 绑定共享 Magpie 插件宿主（host.js）优雅停机钩子：
 *   - 监听 `process.stdin` 的 `end`/`close`（Magpie 调用 `h.in.Close()` 的第一信号，毫秒级释放端口/子进程）；
 *   - 监听 `beforeExit` / `exit` 兜底；
 *   - 绝不注册 `SIGTERM`/`SIGINT` 监听器，以免吞掉发给共享 `host.js` 的终止信号。
 */
export function bindHostShutdown(onStop, { watchHostStdin = true } = {}) {
  let called = false;
  const runOnce = () => {
    if (called) return;
    called = true;
    try {
      onStop();
    } catch {
      /* ignore shutdown errors */
    }
  };
  process.once("exit", runOnce);
  process.once("beforeExit", runOnce);
  const attachStdin =
    watchHostStdin &&
    process.stdin &&
    !process.stdin.isTTY &&
    !process.stdin.destroyed &&
    process.stdin.readable;
  if (attachStdin) {
    process.stdin.once("end", runOnce);
    process.stdin.once("close", runOnce);
  }
  return () => {
    process.removeListener("exit", runOnce);
    process.removeListener("beforeExit", runOnce);
    if (attachStdin) {
      process.stdin.removeListener("end", runOnce);
      process.stdin.removeListener("close", runOnce);
    }
  };
}
