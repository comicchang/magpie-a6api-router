import { describe, it, expect } from "bun:test";
import { existsSync, chmodSync, mkdirSync, mkdtempSync, readFileSync, rmSync, statSync, utimesSync, writeFileSync } from "node:fs";
import { spawnSync } from "node:child_process";
import { tmpdir } from "node:os";
import { join } from "node:path";
import plugin, { buildChildEnv, pyCmd, formatPythonError, jobPlan, makeTick, startScheduler, start, JOBS, validatePacket, completionRecord, appendCompletion, billingStateDir, readA6apiProtection, readStatusSnapshot, statusSnapshotPath, STATUS_STALE_AFTER_S } from "./index.mjs";
import { esc, protectionRow, statusBanner, ageText, boot, refreshBillingRemote } from "./page/app.js";

// 统一被动账单防护完成包（计划 §7.3）：基础协议字段 + 新必需字段单一口径。
// 2026-11-18 起 JOBS 只剩 a6api-maintenance（编排器内部串行跑 billing-guard 阶段），
// 故这里用**协议夹具**描述 billing-guard 的完成包契约（protection 缺省开 = fail-closed）。
const JOB = { name: "billing-guard", packet: true };
const packetBase = (over = {}) => ({
  schema_version: 1, job: "billing-guard", run_id: "abc123", owner_host: "testhost",
  policy_revision: "abc12345", started_at: "t0", finished_at: "t1",
  status: "findings", alerts: [], completeness: "full",
  armed: true, dry_run: true, executor_gate: "gate: --apply ∧ --enable-executors ∧ executors-on",
  guard_coverage: { protected: 4, total: 4, unguarded: [] },
  degraded: false, new_events: 0, actions: [],
  reads: { local: 3, remote_detection: 0, remote_control: 0 },
  ...over,
});

// a6api 唯一 auth 所有者 = a6api 的 relay 插件（计划 §5.1/§6.1）：本插件只出 server/page。
// 双声明时宿主 auths() 后加载者胜（生成插件追加在静态插件之后）→ 本插件的账号卡被顶掉；
// 反向 prefer 本插件则其 loader 的 globalThis.fetch 会绕过 relay 的 cache/账单 429 guard。
// 不调用 server()（会绑定 3481 端口），只校验导出面与源码面。
describe("a6api-router 不声明 auth（唯一所有者=relay 插件）", () => {
  it("默认导出只有 id/server：无 auth/config/provider 钩子", () => {
    expect(typeof plugin.server).toBe("function");
    expect(plugin.id).toBe("magpie-a6api-router");
    expect(plugin.auth).toBeUndefined();
    expect(plugin.config).toBeUndefined();
    expect(plugin.provider).toBeUndefined();
  });

  it("插件源码不出现 auth 钩子（含 loader/usage），不再自带 buildUsage 依赖", () => {
    const src = readFileSync(join(import.meta.dir, "index.mjs"), "utf8");
    // 去掉行注释再看（文件头注释解释了历史 auth 冲突，不算声明）
    const code = src.replace(/^\s*\/\/.*$/gm, "");
    expect(code).not.toMatch(/\bauth\s*:/);
    expect(code).not.toMatch(/\bauth\.(usage|provider|loader)\b/);
    expect(code).not.toMatch(/relay-plugin\/usage\.mjs/);
  });
});

// 解释器 pin 形态（版本号 / 绝对路径 / Cellar）：任一条出现在命令串里都算烘焙解释器。
const INTERPRETER_PIN = /python3\.\d|\/usr\/bin\/python|\/opt\/homebrew\/[\w.-]*python|Cellar/i;

describe("pyCmd 运行时解释器（禁烘焙 python 版本/路径）", () => {
  it("缺省在 shell 内 command -v python3 解析；brew 仅条件前置；缺失 exit 127", () => {
    delete process.env.MAGPIE_PYTHON;
    const cmd = pyCmd("/repo", "a6api_billing_guard.py", ["--json"]);
    expect(cmd).toContain("command -v python3");
    expect(cmd).toContain("exit 127");
    // brew 路径只允许出现在「目录存在才前置」的条件里，不参与 python 解析
    expect(cmd).toContain('[ -d /opt/homebrew/bin ] && export PATH=');
    expect(cmd).not.toMatch(INTERPRETER_PIN);
    expect(cmd).not.toContain("common.sh");
    expect(cmd).toContain('"/repo/scripts/a6api_billing_guard.py" "--json"');
  });

  it("buildChildEnv: 接收 Magpie 插件 options.env / options.a6api 并过滤占位哨兵", () => {
    const childEnv = buildChildEnv(
      {
        env: { RELAY_GEMINI_API_KEY: "sk-bc", IGNORED: "__FILL_ME__", TMPL: "${UNSET}" },
        a6api: { apiKey: "sk-a6-opt", consoleKey: "ck-opt", consoleUid: 10001 },
      },
      { PATH: "/usr/bin" },
    );
    expect(childEnv).toEqual({
      PATH: "/usr/bin",
      RELAY_GEMINI_API_KEY: "sk-bc",
      A6API_API_KEY: "sk-a6-opt",
      A6API_CONSOLE_API_KEY: "ck-opt",
      A6API_CONSOLE_UID: "10001",
    });
  });

  it("缺 python 时显式 exit 127 + stderr 指引（不静默）", () => {
    delete process.env.MAGPIE_PYTHON;
    // brew 前置会带回测试机上的系统 python3（环境不可控），剥掉该条件语句只验解析/报错链。
    const cmd = pyCmd("/repo", "x.py", []).replace(/\[ -d \/opt\/homebrew\/bin \][^;]*; /, "");
    const r = spawnSync("bash", ["-c", `PATH=/nonexistent; ${cmd}`], { encoding: "utf8" });
    expect(r.status).toBe(127);
    expect(r.stderr).toContain("python3 不可用");
    expect(r.stdout.trim()).toBe("");
  });

  it("MAGPIE_PYTHON 是运行时覆盖（env 是配置不是硬编码，命令串不烘焙它）", () => {
    delete process.env.MAGPIE_PYTHON;
    const cmd = pyCmd("/repo", "x.py", ["--json"]);
    expect(cmd).not.toContain("/opt/custom/bin/python");
    const dir = mkdtempSync(join(tmpdir(), "magpie-py-"));
    const fake = join(dir, "fake-python");
    writeFileSync(fake, '#!/bin/sh\necho "RAN:$@"\n');
    chmodSync(fake, 0o755);
    const r = spawnSync("bash", ["-c", cmd], { encoding: "utf8", env: { ...process.env, MAGPIE_PYTHON: fake } });
    expect(r.status).toBe(0);
    expect(r.stdout).toContain('RAN:/repo/scripts/x.py --json');
    rmSync(dir, { recursive: true, force: true });
  });

  it("未写死 shell 路径（execFile 走 PATH 的 bash）", () => {
    const src = readFileSync(join(import.meta.dir, "index.mjs"), "utf8");
    expect(src).not.toContain('execFile("/bin/bash"');
    expect(src).toContain('execFile("bash"');
  });
});

describe("周期任务表（宿主=magpie 插件，取代 launchd）", () => {
  it("JOBS：单条 a6api-maintenance（60s 唤醒 / 45min 预算 / 写侧默认关）", () => {
    expect(JOBS.map((j) => j.name)).toEqual(["a6api-maintenance"]);
    const job = JOBS[0];
    expect(job.script).toBe("a6api_maintenance.py");
    expect(job.args).toEqual(["--json"]);
    expect(job.everyMs).toBe(60_000);
    expect(job.timeoutMs).toBe(2_700_000);
    expect(job.packet).toBe(true);
    // 编排器自报 job 名与宿主同名；只读包无防护段 → protection:false
    expect(job.packetJob).toBe("a6api-maintenance");
    expect(job.protection).toBe(false);
    // 写侧默认关闭：宿主永不传 apply（平台变更只在 MAGPIE_A6_ROUTE_APPLY=1 时由脚本内部执行）
    for (const arg of job.args) expect(arg).not.toContain("apply");
  });
  it("旧自动远端巡检任务已退役（spend-watch/tail/selfheal/channels-refresh）", () => {
    const names = jobPlan().map((j) => j.name);
    for (const old of ["spend-watch", "spend-watch-tail", "selfheal", "channels-refresh"]) {
      expect(names).not.toContain(old);
    }
    const scripts = JOBS.map((j) => `${j.script} ${j.args.join(" ")}`).join("\n");
    expect(scripts).not.toContain("selfheal");
    expect(scripts).not.toContain("refresh-channels");
    // spend_watch 恢复为只读巡检，但 lazy tail 档继续退役（tail 只跑窗口内模型，
    // 与账号账本全量口径不同，恢复它会静默缩小巡检覆盖面）
    for (const j of JOBS) expect(j.args).not.toContain("--tail");
  });
  it("不自动加 --offline（三重门缺失时 runner 自行退 dry-run，计划 §7.6）", () => {
    expect(JOBS[0].args).not.toContain("--offline");
  });
  it("options 按任务覆盖间隔（秒），不改 JOBS 常量（kebab→camel 自动派生）", () => {
    expect(jobPlan({ a6apiMaintenanceIntervalSec: 900 })[0].everyMs).toBe(900_000);
    expect(JOBS[0].everyMs).toBe(60_000);
    expect(jobPlan({ a6apiMaintenanceIntervalSec: 0 })[0].everyMs).toBe(60_000);
    // 已退役任务的覆盖键不派生任务（不能凭空复活远端巡检）
    expect(jobPlan({ spendWatchIntervalSec: 60 }).map((j) => j.name))
      .toEqual(JOBS.map((j) => j.name));
    expect(jobPlan({ spendWatchReadonlyIntervalSec: 60 }).map((j) => j.name))
      .toEqual(JOBS.map((j) => j.name));
    expect(jobPlan({ a6apiRoutePeakIntervalSec: 60 }).map((j) => j.name))
      .toEqual(JOBS.map((j) => j.name));
  });
});

describe("tick 单飞与日志", () => {
  it("上一轮未完时跳过本轮（单飞）", async () => {
    let release;
    const gate = new Promise((r) => { release = r; });
    const logs = [];
    const tick = makeTick({ name: "j" }, {
      run: () => gate,
      log: { log: (m) => logs.push(m), error: (m) => logs.push(m) },
    });
    const first = tick();
    const second = await tick();
    expect(second).toEqual({ skipped: true });
    release({ ok: true });
    await first;
    const third = await tick();
    expect(third).toEqual({ ok: true });
  });
  it("失败走 error 日志，成功走 ok 日志", async () => {
    const logs = { log: [], error: [] };
    const log = { log: (m) => logs.log.push(m), error: (m) => logs.error.push(m) };
    await makeTick({ name: "bad" }, { run: async () => ({ error: "boom" }), log })();
    await makeTick({ name: "good" }, { run: async () => ({ ok: true }), log })();
    expect(logs.error[0]).toContain("bad 失败");
    expect(logs.log[0]).toContain("good ok");
  });
  it("任务级 kill switch 在场：不 spawn，落 disabled 完成（不刷成功水位）", async () => {
    const dir = mkdtempSync(join(tmpdir(), "a6api-kill-"));
    // 编排器自持 kill switch，宿主机制需合成一条带 killSwitch 的任务来验证（机制本身保留）
    const job = { ...JOBS[0], name: "kill-probe", killSwitch: "a6api-maintenance.disabled", packet: false };
    let ran = 0;
    const logs = [];
    const log = { log: (m) => logs.push(m), error: (m) => logs.push(m) };
    const tick = makeTick(job, {
      run: async () => { ran += 1; return { code: 0 }; }, log, killSwitchDir: dir,
      record: (e) => appendCompletion(e, dir),
    });
    // 无开关文件：正常执行
    await tick();
    expect(ran).toBe(1);
    expect(logs.at(-1)).toContain("ok");
    // 开关文件在场：连进程都不起
    writeFileSync(join(dir, job.killSwitch), "");
    const r = await tick();
    expect(ran).toBe(1);
    expect(r.disabled).toBe(true);
    expect(logs.at(-1)).toContain("已停用");
    expect(existsSync(join(dir, "last-success.kill-probe.json"))).toBe(true); // 上一轮 healthy 的水位保留
    const lines = readFileSync(join(dir, "completions.jsonl"), "utf-8").trim().split("\n").map((l) => JSON.parse(l));
    expect(lines.at(-1).status).toBe("disabled");
  });
});

describe("startScheduler 开关与启动抖动", () => {
  const stubTimers = () => {
    const scheduled = { timeouts: [], intervals: [] };
    return {
      scheduled,
      timers: {
        setTimeout: (fn, ms) => { scheduled.timeouts.push({ fn, ms }); return 1; },
        setInterval: (fn, ms) => { scheduled.intervals.push({ fn, ms }); return 2; },
      },
    };
  };
  it("scheduleOff 或 MAGPIE_A6_JOBS=0 整组关闭", () => {
    const { timers } = stubTimers();
    expect(startScheduler({ scheduleOff: true }, { timers, run: async () => ({}) })).toEqual([]);
    process.env.MAGPIE_A6_JOBS = "0";
    expect(startScheduler({}, { timers, run: async () => ({}) })).toEqual([]);
    delete process.env.MAGPIE_A6_JOBS;
  });
  it("默认排满 JOBS：启动延迟错峰（30s 起）+ 任务自己的间隔计时器", () => {
    const { scheduled, timers } = stubTimers();
    // record 注入空实现：测试不外写 ~/.cache/magpie/a6api-sched
    startScheduler({}, { timers, run: async () => ({}), record: () => {}, jitter: 30_000 });
    expect(scheduled.timeouts.length).toBe(JOBS.length);
    expect(scheduled.timeouts.map((t) => t.ms)).toEqual([30_000]);
    // 触发启动延迟回调后才注册 interval（60s 唤醒，内部按阶段间隔/事件待办执行）
    for (const t of scheduled.timeouts) t.fn();
    expect(scheduled.intervals.map((i) => i.ms)).toEqual([60_000]);
  });
});

// ---- 完成协议（2026-11-14 BillingGuard P1-1）：合法完成包才认 exit 1=检出 ----
describe("完成包校验（堵「打印 JSON 后崩溃 / 非 JSON stdout 被当成功」）", () => {
  const job = JOB;
  const packet = packetBase;

  it("合法 findings 包 + exit1 → 认作检出，packet 上岸", () => {
    const r = validatePacket(job, { ok: true, stdout: JSON.stringify(packet()), code: 1, stderr: "" });
    expect(r.error).toBeUndefined();
    expect(r.packet.status).toBe("findings");
  });

  it("exit1 但非 JSON stdout → 错误完成（不认检出）", () => {
    const r = validatePacket(job, { ok: true, stdout: "Traceback (most recent call last):", code: 1, stderr: "" });
    expect(r.error).toContain("完成包");
  });

  it("打印完成包后崩溃（stderr 非空）不得当成功", () => {
    const r = validatePacket(job, { ok: true, stdout: JSON.stringify(packet()), code: 1, stderr: "Traceback ..." });
    expect(r.error).toContain("stderr");
  });

  it("缺字段 / job 不符 / status 非法 / exit 不一致 全部拒绝", () => {
    const { run_id: _drop, ...missing } = packet();
    expect(validatePacket(job, { ok: true, stdout: JSON.stringify(missing), code: 1, stderr: "" }).error).toContain("缺字段");
    expect(validatePacket(job, { ok: true, stdout: JSON.stringify(packet({ job: "selfheal" })), code: 1, stderr: "" }).error).toContain("不符");
    // 表外词汇才叫「非法」；旧 ok 已归一为 healthy（见编排器 describe 的兼容用例），不再算非法
    expect(validatePacket(job, { ok: true, stdout: JSON.stringify(packet({ status: "bogus" })), code: 1, stderr: "" }).error).toContain("非法");
    expect(validatePacket(job, { ok: true, stdout: JSON.stringify(packet({ status: "healthy" })), code: 1, stderr: "" }).error).toContain("不一致");
  });

  it("error 包 + exit2 → 保留错误并带 packet 落完成记录", () => {
    const r = validatePacket(job, {
      error: "boom", code: 2, stderr: "boom",
      stdout: JSON.stringify(packet({ status: "error", error: "boom" })),
    });
    expect(r.error).toBeTruthy();
    expect(r.packet.status).toBe("error");
  });
});

// ---- validatePacket 类型加固（2026-11-14）：「字段在场」≠「字段类型对」----
describe("完成包类型约束（schema_version/alerts/时间戳/completeness）", () => {
  const job = JOB;
  const packet = packetBase;

  it("schema_version:2 → 拒绝（严格数字 1，不认字符串/浮点/旧版本）", () => {
    const r = validatePacket(job, { ok: true, stdout: JSON.stringify(packet({ schema_version: 2 })), code: 1, stderr: "" });
    expect(r.error).toContain("schema_version");
    expect(r.error).toContain("2");
  });

  it("alerts:{}（非数组）→ 拒绝（下游 for-of 才炸就太晚了）", () => {
    const r = validatePacket(job, { ok: true, stdout: JSON.stringify(packet({ alerts: {} })), code: 1, stderr: "" });
    expect(r.error).toContain("alerts");
    expect(r.packet).toBeUndefined();
  });
});

// ---- 统一防护新必需字段（计划 §7.3）：缺失/类型错都不得当成合法检出 ----
describe("统一防护完成包字段（armed/dry_run/guard_coverage/reads…）", () => {
  const job = JOB;
  const check = (over) => validatePacket(job, { ok: true, stdout: JSON.stringify(packetBase(over)), code: 1, stderr: "" });

  it("新必需字段缺失 → 报缺字段（不认成检出）", () => {
    for (const field of ["armed", "dry_run", "executor_gate", "guard_coverage", "degraded", "new_events", "actions", "reads"]) {
      const { [field]: _drop, ...rest } = packetBase();
      const r = validatePacket(job, { ok: true, stdout: JSON.stringify(rest), code: 1, stderr: "" });
      expect(r.error).toContain(field);
      expect(r.packet).toBeUndefined();
    }
  });

  it("armed:\"yes\" / degraded:\"false\"（非布尔）→ 拒绝", () => {
    expect(check({ armed: "yes" }).error).toContain("armed");
    expect(check({ degraded: "false" }).error).toContain("degraded");
  });

  it("dry_run / executor_gate 类型错 → 拒绝", () => {
    expect(check({ dry_run: "true" }).error).toContain("dry_run");
    expect(check({ executor_gate: 1 }).error).toContain("executor_gate");
  });

  it("guard_coverage.unguarded 非数组 / protected 非整数 → 拒绝", () => {
    expect(check({ guard_coverage: { protected: 4, total: 4, unguarded: "<none>" } }).error).toContain("unguarded");
    expect(check({ guard_coverage: { protected: "4", total: 4, unguarded: [] } }).error).toContain("protected");
    expect(check({ guard_coverage: [] }).error).toContain("guard_coverage");
  });

  it("new_events 非整数 / actions 非数组 → 拒绝", () => {
    expect(check({ new_events: 1.5 }).error).toContain("new_events");
    expect(check({ new_events: -1 }).error).toContain("new_events");
    expect(check({ actions: {} }).error).toContain("actions");
  });

  it("reads.remote_detection 非 0 → 拒绝（自动检测禁止主动探测）", () => {
    expect(check({ reads: { local: 1, remote_detection: 1, remote_control: 0 } }).error).toContain("remote_detection");
    expect(check({ reads: { local: 1, remote_detection: "0", remote_control: 0 } }).error).toContain("remote_detection");
    expect(check({ reads: { local: 1, remote_detection: 0, remote_control: "2" } }).error).toContain("remote_control");
  });

  it("字段齐全的 findings 包 + exit1 → 通过，packet 上岸", () => {
    const r = check({ new_events: 7, actions: [{ kind: "breaker", dry_run: true }], reads: { local: 9, remote_detection: 0, remote_control: 1 } });
    expect(r.error).toBeUndefined();
    expect(r.packet.new_events).toBe(7);
    expect(r.packet.reads.remote_detection).toBe(0);
  });
});

describe("makeTick 故障完成记录与记录器", () => {
  const silentLog = { log: () => {}, error: () => {} };

  it("rejected Promise 落 error 完成记录，不冒泡", async () => {
    const records = [];
    const tick = makeTick({ name: "j" }, {
      run: async () => { throw new Error("boom"); },
      log: silentLog,
      record: (e) => records.push(e),
    });
    const r = await tick();
    expect(r.error).toContain("boom");
    expect(records.length).toBe(1);
    expect(records[0].status).toBe("error");
    expect(records[0].error).toContain("boom");
  });

  it("packet job 的检出/错误状态都入账，错误不冒充成功", async () => {
    const records = [];
    const pk = (over) => JSON.stringify(packetBase({ run_id: "r1", ...over }));
    const tickOk = makeTick(JOB, {
      run: async () => ({ ok: true, stdout: pk({}), code: 1, stderr: "" }),
      log: silentLog, record: (e) => records.push(e),
    });
    await tickOk();
    const tickBad = makeTick(JOB, {
      run: async () => ({ ok: true, stdout: "not json", code: 1, stderr: "" }),
      log: silentLog, record: (e) => records.push(e),
    });
    await tickBad();
    expect(records.map((e) => e.status)).toEqual(["findings", "error"]);
    expect(records[0].run_id).toBe("r1");
    expect(records[1].run_id).toBeNull();
  });

  it("packet job 缺新必需字段 → 落 error，不认成检出", async () => {
    const records = [];
    const { armed: _drop, ...partial } = packetBase();
    const tick = makeTick(JOB, {
      run: async () => ({ ok: true, stdout: JSON.stringify(partial), code: 1, stderr: "" }),
      log: silentLog, record: (e) => records.push(e),
    });
    const r = await tick();
    expect(r.error).toContain("armed");
    expect(records[0].status).toBe("error");
  });

  it("appendCompletion：错误不刷新成功水位，成功才刷，且按 job 分文件互不覆盖", () => {
    const dir = mkdtempSync(join(tmpdir(), "a6api-sched-test-"));
    appendCompletion({ job: "billing-guard", at: "t", ms: 1, status: "error", run_id: null, error: "x" }, dir);
    expect(existsSync(join(dir, "last-success.billing-guard.json"))).toBe(false);
    expect(existsSync(join(dir, "completions.jsonl"))).toBe(true);
    appendCompletion({ job: "billing-guard", at: "t2", ms: 1, status: "findings", run_id: "r", error: null }, dir);
    appendCompletion({ job: "other-job", at: "t3", ms: 2, status: "healthy", run_id: "r2", error: null }, dir);
    const guard = JSON.parse(readFileSync(join(dir, "last-success.billing-guard.json"), "utf-8"));
    const other = JSON.parse(readFileSync(join(dir, "last-success.other-job.json"), "utf-8"));
    expect(guard.run_id).toBe("r");
    expect(guard.status).toBe("findings");
    expect(other.run_id).toBe("r2");
    expect(other.status).toBe("healthy");
    // 旧共享水位文件不再产生（无兼容 shim，消费方读 last-success.<job>.json）
    expect(existsSync(join(dir, "last-success.json"))).toBe(false);
    const lines = readFileSync(join(dir, "completions.jsonl"), "utf-8").trim().split("\n");
    expect(lines.length).toBe(3);
    expect(JSON.parse(lines[0]).status).toBe("error");
    expect(JSON.parse(lines[1]).status).toBe("findings");
  });

  it("appendCompletion：缺/非法 job 名显式报错（不写无主水位文件）", () => {
    const dir = mkdtempSync(join(tmpdir(), "a6api-sched-test-"));
    expect(() => appendCompletion({ at: "t", ms: 1, status: "healthy", run_id: null, error: null }, dir)).toThrow();
    expect(() => appendCompletion({ job: "../evil", at: "t", ms: 1, status: "healthy", run_id: null, error: null }, dir)).toThrow();
    expect(existsSync(join(dir, "completions.jsonl"))).toBe(false);
  });
});

// ---- billing-guard 完成包（2026-11-14）：runner 四出口 {healthy,findings,error,disabled} ----
// 契约源 = scripts/a6api_billing_guard.py::EXIT_BY_STATUS / packet()；job 名与 packet:true
// 单一口径取自 JOBS，避免测试自造 job 定义漂移。
describe("billing-guard 完成包校验（四出口 exit↔status 一致）", () => {
  const job = JOB;
  const packet = packetBase;

  it("job 注册带 packet:true（否则校验被跳过 = 假成功面）", () => {
    expect(job.packet).toBe(true);
  });

  it("healthy/exit0 与 disabled/exit0 都是合法完成（未检出≠故障）", () => {
    const ok = validatePacket(job, { ok: true, stdout: JSON.stringify(packet({ status: "healthy" })), code: 0, stderr: "" });
    expect(ok.error).toBeUndefined();
    expect(ok.packet.status).toBe("healthy");
    const off = validatePacket(job, {
      ok: true, stdout: JSON.stringify(packet({ status: "disabled", completeness: "skipped" })), code: 0, stderr: "",
    });
    expect(off.error).toBeUndefined();
    expect(off.packet.status).toBe("disabled");
  });

  it("findings/exit1 认作检出；findings 配 exit0 → 拒绝（不一致）", () => {
    const hit = validatePacket(job, { ok: true, stdout: JSON.stringify(packet({ status: "findings", alerts: [{ kind: "breaker", reason: "runway_low" }] })), code: 1, stderr: "" });
    expect(hit.error).toBeUndefined();
    expect(hit.packet.alerts[0].reason).toBe("runway_low");
    const bad = validatePacket(job, { ok: true, stdout: JSON.stringify(packet({ status: "findings" })), code: 0, stderr: "" });
    expect(bad.error).toContain("不一致");
  });

  it("error 包 + exit2 → 错误完成但 packet 仍上岸（last-success 不刷新）", () => {
    const r = validatePacket(job, {
      error: "fetch failed", code: 2, stderr: "fetch failed",
      stdout: JSON.stringify(packet({ status: "error", completeness: "none", error: "fetch failed" })),
    });
    expect(r.error).toBeTruthy();
    expect(r.packet.status).toBe("error");
    expect(completionRecord(job, r, 0, 5).status).toBe("error");
  });

  it("job 名不符 / alerts 非数组 → 拒绝（不认成本任务检出）", () => {
    expect(validatePacket(job, { ok: true, stdout: JSON.stringify(packet({ job: "spend-watch" })), code: 0, stderr: "" }).error).toContain("不符");
    expect(validatePacket(job, { ok: true, stdout: JSON.stringify(packet({ alerts: {} })), code: 0, stderr: "" }).error).toContain("alerts");
  });
});

// ---- 编排器完成包（2026-11-18 单任务收口）：基础协议字段即可，防护字段不适用 ----
// a6api_maintenance.py 自报 job="a6api-maintenance" 且**没有** armed/dry_run/guard_coverage/
// reads 这套字段（那套契约只属于 billing-guard 阶段，经 packet.stages 透出）。宿主用
// packetJob 对账、protection:false 跳过防护段；未声明的 job 仍按 fail-closed 拒绝。
describe("编排器完成包（packetJob/protection 分级）", () => {
  const maintJob = JOBS[0];
  // 脚本真实输出形状（a6api_maintenance.py::run 的 packet）
  const maintPacket = (over = {}) => ({
    schema_version: 1, job: "a6api-maintenance", run_id: "r1", owner_host: "testhost",
    policy_revision: "abc12345", started_at: "t0", finished_at: "t1",
    status: "findings", completeness: "full", alerts: [{ kind: "balance", msg: "余额低" }],
    stages: { "billing-guard": { status: "ok", ms: 10, exit_code: 0 } },
    ...over,
  });

  it("合法编排包（无防护字段）上岸：job 按 packetJob 对账，exit1 认作检出", () => {
    const r = validatePacket(maintJob, { ok: true, stdout: JSON.stringify(maintPacket()), code: 1, stderr: "" });
    expect(r.error).toBeUndefined();
    expect(r.packet.status).toBe("findings");
    expect(completionRecord(maintJob, r, 0, 1).job).toBe("a6api-maintenance");
  });

  it("healthy/exit0 与 disabled/exit0（kill switch）都是合法完成", () => {
    const ok = validatePacket(maintJob, { ok: true, stdout: JSON.stringify(maintPacket({ status: "healthy", alerts: [] })), code: 0, stderr: "" });
    expect(ok.error).toBeUndefined();
    const off = validatePacket(maintJob, { ok: true, stdout: JSON.stringify(maintPacket({ status: "disabled", alerts: [], completeness: "none" })), code: 0, stderr: "" });
    expect(off.error).toBeUndefined();
    expect(off.packet.status).toBe("disabled");
  });

  // busy = 另一实例持锁、本轮让出（编排器的单飞锁路径）。它不是停用也不是故障：
  // 宿主必须认它、记它，且**不得**把它当成「跑过一次」去推水位。
  it("busy/exit0（另一实例持锁）：认作让出、不刷水位、日志只写 info", async () => {
    const dir = mkdtempSync(join(tmpdir(), "a6api-busy-"));
    const logs = { log: [], error: [] };
    const log = { log: (m) => logs.log.push(m), error: (m) => logs.error.push(m) };
    const tick = makeTick(maintJob, {
      run: async () => ({ code: 0, stderr: "", stdout: JSON.stringify(maintPacket({ status: "busy", alerts: [], completeness: "none" })) }),
      log, record: (e) => appendCompletion(e, dir),
    });
    const r = await tick();
    expect(r.error).toBeUndefined();
    expect(r.packet.status).toBe("busy");
    expect(completionRecord(maintJob, r, 0, 3).status).toBe("busy");
    // 让出不是故障：error 通道一条都不许有
    expect(logs.error).toEqual([]);
    expect(logs.log.at(-1)).toContain("让出本轮");
    // 让出 ≠ 跑过：不刷成功水位（否则「甲在跑、乙让出」会把停摆伪装成新鲜），但历史要留痕
    expect(existsSync(join(dir, "last-success.a6api-maintenance.json"))).toBe(false);
    const lines = readFileSync(join(dir, "completions.jsonl"), "utf-8").trim().split("\n").map((l) => JSON.parse(l));
    expect(lines.at(-1).status).toBe("busy");
  });

  // degraded = findings 语义（exit 1）：跑过了，只是有降级观测。
  it("degraded/exit1：刷水位且 status=degraded（不被改写成 healthy），日志 info", async () => {
    const dir = mkdtempSync(join(tmpdir(), "a6api-degraded-"));
    const logs = { log: [], error: [] };
    const log = { log: (m) => logs.log.push(m), error: (m) => logs.error.push(m) };
    const stages = { "spend-watch": { status: "degraded", ms: 5, exit_code: 1 } };
    const tick = makeTick(maintJob, {
      run: async () => ({ code: 1, stderr: "", stdout: JSON.stringify(maintPacket({ status: "degraded", completeness: "partial", stages })) }),
      log, record: (e) => appendCompletion(e, dir),
    });
    const r = await tick();
    expect(r.error).toBeUndefined();
    expect(r.packet.status).toBe("degraded");
    expect(logs.error).toEqual([]);
    expect(logs.log.at(-1)).toContain("降级完成");
    // 跑过 → 刷水位；水位里的状态必须是 degraded（降级不得被抹平成 healthy）
    const saved = JSON.parse(readFileSync(join(dir, "last-success.a6api-maintenance.json"), "utf-8"));
    expect(saved.status).toBe("degraded");
    expect(saved.packet.status).toBe("degraded");
    const lines = readFileSync(join(dir, "completions.jsonl"), "utf-8").trim().split("\n").map((l) => JSON.parse(l));
    expect(lines.at(-1).status).toBe("degraded");
  });

  // 兼容旧的 `ok`：归一为 healthy（不判非法），但归一不放宽 exit 一致性。
  it("旧 ok 兼容为 healthy（exit0 通过并归一；ok+exit1 仍按不一致拒绝）", () => {
    const legacy = validatePacket(maintJob, { ok: true, stdout: JSON.stringify(maintPacket({ status: "ok", alerts: [] })), code: 0, stderr: "" });
    expect(legacy.error).toBeUndefined();
    expect(legacy.packet.status).toBe("healthy");
    expect(completionRecord(maintJob, legacy, 0, 1).status).toBe("healthy");
    const wrong = validatePacket(maintJob, { ok: true, stdout: JSON.stringify(maintPacket({ status: "ok", alerts: [] })), code: 1, stderr: "" });
    expect(wrong.error).toContain("不一致");
    expect(wrong.error).not.toContain("非法");
  });

  it("自报 job 名不符 → 拒绝（不能把别的脚本输出算成这次巡检）", () => {
    const r = validatePacket(maintJob, { ok: true, stdout: JSON.stringify(maintPacket({ job: "billing-guard" })), code: 0, stderr: "" });
    expect(r.error).toContain("不符");
    expect(r.packet).toBeUndefined();
  });

  it("验收 fail-closed：billing-guard 仍要求全套防护字段（protection 缺省为开）", () => {
    expect(JOB.protection).toBeUndefined();
    expect(validatePacket(JOB, { ok: true, stdout: JSON.stringify(packetBase({ job: "billing-guard" })), code: 1, stderr: "" }).error).toBeUndefined();
    const { armed: _drop, ...noArmed } = packetBase({ job: "billing-guard" });
    expect(validatePacket(JOB, { ok: true, stdout: JSON.stringify(noArmed), code: 1, stderr: "" }).error).toContain("armed");
  });
});

// ---- 账单防护端点（计划 §6.1）：与 station-hub 同一份本地状态，零 CLI/零远端，只筛 a6api ----
describe("账单防护端点（本地只读，只筛 a6api）", () => {
  const stationA6 = {
    station_id: "a6api", name: "A6API", last_event_at: "2026-11-15T00:00:00+00:00",
    observed_requests: 12, settled_usd: 0.25, estimated_usd: 0.1, balance_usd: 5,
    runway_h: 120, cache_state: "ok", cache_ratio: 62.5, active_circuits: [],
    guard_coverage: { protected: 3, total: 4 }, armed: true, degraded: false,
    evidence_ref: "stations:a6api",
  };
  /** 状态目录夹具：stations.json（a6api + 别的站）+ circuits.json（global / a6api / 别的站）。 */
  const writeState = (dir) => {
    writeFileSync(join(dir, "stations.json"), JSON.stringify({
      schema_version: 2, generated_at: "2026-11-15T00:05:00+00:00", armed: true, degraded: false,
      guard_coverage: { protected: 3, total: 4, unguarded: ["legacy-relay"] },
      stations: [stationA6, { ...stationA6, station_id: "other", name: "Other" }],
    }));
    writeFileSync(join(dir, "circuits.json"), JSON.stringify({
      schema_version: 2, revision: 3, written_at: "2026-11-15T00:05:00+00:00",
      entries: [
        { scope: "global", station_id: null, provider_id: null, model: null, state: "open", reason: "station_balance", opened_at: "2026-11-15T00:00:00+00:00", expires_at: null },
        { scope: "model", station_id: "a6api", provider_id: "a6api", model: "glm-5.3", state: "open", reason: "price_deviation", opened_at: "2026-11-15T00:00:00+00:00", expires_at: null },
        { scope: "station", station_id: "other", provider_id: "other", model: null, state: "open", reason: "runway", opened_at: "2026-11-15T00:00:00+00:00", expires_at: null },
      ],
    }));
  };

  it("缺文件不报错：station=null、ok:true、remote_* 全 0", () => {
    const dir = mkdtempSync(join(tmpdir(), "a6api-bp-empty-"));
    const r = readA6apiProtection({ stateDir: dir });
    expect(r.ok).toBe(true);
    expect(r.data.station).toBeNull();
    expect(r.data.global_circuits).toEqual([]);
    expect(r.data.reads.remote_detection).toBe(0);
    expect(r.data.reads.remote_control).toBe(0);
  });

  it("只筛 a6api：别的站的站点条目/电路不混入，global 电路保留", () => {
    const dir = mkdtempSync(join(tmpdir(), "a6api-bp-filter-"));
    writeState(dir);
    const d = readA6apiProtection({ stateDir: dir }).data;
    expect(d.station.station_id).toBe("a6api");
    expect(d.station.name).toBe("A6API");
    expect(d.station.active_circuits.map((c) => c.reason)).toEqual(["price_deviation"]);
    expect(d.global_circuits.map((c) => c.reason)).toEqual(["station_balance"]);
    expect(JSON.stringify(d.station)).not.toContain("Other");
    expect(d.guard_coverage.unguarded).toEqual(["legacy-relay"]);
    expect(d.reads.remote_detection).toBe(0);
    expect(d.reads.remote_control).toBe(0);
  });

  it("billingStateDir：options > MAGPIE_BILLING_STATE_DIR > 共享默认", () => {
    expect(billingStateDir({ billingStateDir: "/tmp/opt" })).toBe("/tmp/opt");
    process.env.MAGPIE_BILLING_STATE_DIR = "/tmp/env-dir";
    expect(billingStateDir()).toBe("/tmp/env-dir");
    expect(billingStateDir({ billingStateDir: "/tmp/opt" })).toBe("/tmp/opt");
    delete process.env.MAGPIE_BILLING_STATE_DIR;
    expect(billingStateDir()).toContain("billing-guard");
  });

  it("GET /api/billing-protection：缺文件也 200，且全程零 spawn（spawn 计数 0）", async () => {
    const dir = mkdtempSync(join(tmpdir(), "a6api-bp-http-"));
    const repo = mkdtempSync(join(tmpdir(), "a6api-bp-repo-"));
    mkdirSync(join(repo, "scripts"), { recursive: true });
    const marker = join(repo, "spawned.marker");
    // 哨兵 CLI：被执行就落 marker（证明「零 spawn」不是靠猜）
    writeFileSync(join(repo, "scripts", "a6api_status.py"),
      `import json, pathlib\npathlib.Path(${JSON.stringify(marker)}).write_text("1")\nprint(json.dumps({"ok": True}))\n`);
    const prevRepo = process.env.MAGPIE_WORKSPACE;
    process.env.MAGPIE_WORKSPACE = repo;
    try {
      const srv = await start({ port: 0, billingStateDir: dir });
      expect(srv && srv.port > 0).toBe(true);
      const base = `http://127.0.0.1:${srv.port}`;

      const empty = await fetch(`${base}/api/billing-protection`);
      expect(empty.status).toBe(200);
      const emptyBody = await empty.json();
      expect(emptyBody.ok).toBe(true);
      expect(emptyBody.data.station).toBeNull();
      expect(existsSync(marker)).toBe(false); // 缺文件路径也没有 CLI 调用

      writeState(dir);
      const res = await fetch(`${base}/api/billing-protection`);
      expect(res.status).toBe(200);
      const body = await res.json();
      expect(body.data.station.station_id).toBe("a6api");
      expect(body.data.reads.remote_detection).toBe(0);
      expect(body.data.reads.remote_control).toBe(0);
      expect(existsSync(marker)).toBe(false); // 有数据也不 spawn

      // /api/status 同样只读本地（计划 §6.3）：同一哨兵也不落 marker（零 spawn）
      const snap = join(repo, "status.json");
      process.env.A6API_ROUTER_STATUS_SNAPSHOT = snap;
      const stRes = await fetch(`${base}/api/status`);
      expect(stRes.status).toBe(200);
      const stBody = await stRes.json();
      expect(stBody.data).toBeNull();
      expect(stBody.stale).toBe(true);
      expect(existsSync(marker)).toBe(false);
    } finally {
      if (prevRepo === undefined) delete process.env.MAGPIE_WORKSPACE;
      else process.env.MAGPIE_WORKSPACE = prevRepo;
      delete process.env.A6API_ROUTER_STATUS_SNAPSHOT;
    }
  });

  it("侧边栏兼容：/app.js 以 classic 提供（去掉 export），页面不再用 module", async () => {
    const srv = await start({ port: 0 });
    try {
      const base = `http://127.0.0.1:${srv.port}`;
      const html = await (await fetch(`${base}/app`)).text();
      const js = await (await fetch(`${base}/app.js`)).text();
      expect(html).not.toContain('type="module"');
      expect(js).not.toMatch(/^export\s/m);
      expect(js).toContain("function esc(");
      const cb = await fetch(`${base}/api/status?callback=cb`);
      expect(cb.headers.get("content-type")).toContain("text/javascript");
      expect(await cb.text()).toMatch(/^cb\(/);
    } finally {
      // shared singleton：不要在这里 close，后续用例还要复用
    }
  });

  it("/api/optimize：一键全部 + 单模型 + 冷却，不执行真实平台写之外的分支", async () => {
    const repo = mkdtempSync(join(tmpdir(), "a6api-opt-repo-"));
    mkdirSync(join(repo, "scripts"), { recursive: true });
    const argvFile = join(repo, "argv.json");
    writeFileSync(join(repo, "scripts", "a6api_route_pin.py"),
      `import json, pathlib, sys\npathlib.Path(${JSON.stringify(argvFile)}).write_text(json.dumps(sys.argv[1:]))\nprint("apply ok")\n`);
    writeFileSync(join(repo, "scripts", "a6api_status.py"), `import json\nprint(json.dumps({"routing": {"byModel": {}}}))\n`);
    const prevRepo = process.env.MAGPIE_WORKSPACE;
    const prevSnap = process.env.A6API_ROUTER_STATUS_SNAPSHOT;
    process.env.MAGPIE_WORKSPACE = repo;
    process.env.A6API_ROUTER_STATUS_SNAPSHOT = join(repo, "status.json");
    try {
      const srv = await start({ port: 0 });
      const base = `http://127.0.0.1:${srv.port}`;
      const all = await (await fetch(`${base}/api/optimize?t=${srv.csrfToken}`)).json();
      expect(all.ok).toBe(true);
      const argv = JSON.parse(readFileSync(argvFile, "utf8"));
      expect(argv).toContain("apply");
      expect(argv).toContain("--all-models");
      expect(argv).toContain("--demand-window");
      const again = await (await fetch(`${base}/api/optimize?t=${srv.csrfToken}`)).json();
      expect(again.ok).toBe(false);
      expect(again.error).toBe("cooldown");
      const one = await (await fetch(`${base}/api/optimize?models=model-a&t=${srv.csrfToken}`)).json();
      expect(one.ok).toBe(true);
      const singleArgv = JSON.parse(readFileSync(argvFile, "utf8"));
      expect(singleArgv).toContain("--models");
      expect(singleArgv).toContain("model-a");
    } finally {
      if (prevRepo === undefined) delete process.env.MAGPIE_WORKSPACE;
      else process.env.MAGPIE_WORKSPACE = prevRepo;
      if (prevSnap === undefined) delete process.env.A6API_ROUTER_STATUS_SNAPSHOT;
      else process.env.A6API_ROUTER_STATUS_SNAPSHOT = prevSnap;
    }
  });

  it("/api/optimize：apply 非零退出不得伪装成功，失败不消耗成功冷却", async () => {
    const repo = mkdtempSync(join(tmpdir(), "a6api-opt-fail-repo-"));
    mkdirSync(join(repo, "scripts"), { recursive: true });
    writeFileSync(join(repo, "scripts", "a6api_route_pin.py"),
      `import sys\nprint("FAILED 1 个:")\nprint("  - model-a: boom")\nsys.exit(1)\n`);
    writeFileSync(join(repo, "scripts", "a6api_status.py"), `import json\nprint(json.dumps({"routing": {"byModel": {}}}))\n`);
    const prevRepo = process.env.MAGPIE_WORKSPACE;
    const prevSnap = process.env.A6API_ROUTER_STATUS_SNAPSHOT;
    process.env.MAGPIE_WORKSPACE = repo;
    process.env.A6API_ROUTER_STATUS_SNAPSHOT = join(repo, "status.json");
    try {
      const srv = await start({ port: 0 });
      const base = `http://127.0.0.1:${srv.port}`;
      const first = await (await fetch(`${base}/api/optimize?t=${srv.csrfToken}`)).json();
      expect(first.ok).toBe(false);
      expect(first.partial).toBe(true);
      expect(first.error).toContain("apply 失败");
      expect(first.failedModels).toContain("model-a");
      const state = JSON.parse(readFileSync(join(repo, "optimize.json"), "utf8"));
      expect(state.last_ok).toBe(false);
      expect(state.last_at).toBeUndefined();
      const second = await (await fetch(`${base}/api/optimize?t=${srv.csrfToken}`)).json();
      expect(second.ok).toBe(false);
      expect(second.error).not.toBe("cooldown");
    } finally {
      if (prevRepo === undefined) delete process.env.MAGPIE_WORKSPACE;
      else process.env.MAGPIE_WORKSPACE = prevRepo;
      if (prevSnap === undefined) delete process.env.A6API_ROUTER_STATUS_SNAPSHOT;
      else process.env.A6API_ROUTER_STATUS_SNAPSHOT = prevSnap;
      rmSync(repo, { recursive: true, force: true });
    }
  });

  it("/api/status：全量优化成功后带 optimize 冷却（cooldown_s=600，all_remaining_s>0）", async () => {
    const repo = mkdtempSync(join(tmpdir(), "a6api-opt-status-"));
    mkdirSync(join(repo, "scripts"), { recursive: true });
    writeFileSync(join(repo, "scripts", "a6api_route_pin.py"), `print("apply ok")\n`);
    writeFileSync(join(repo, "scripts", "a6api_status.py"), `import json\nprint(json.dumps({"routing": {"byModel": {}}}))\n`);
    const prevRepo = process.env.MAGPIE_WORKSPACE;
    const prevSnap = process.env.A6API_ROUTER_STATUS_SNAPSHOT;
    process.env.MAGPIE_WORKSPACE = repo;
    process.env.A6API_ROUTER_STATUS_SNAPSHOT = join(repo, "status.json");
    try {
      const srv = await start({ port: 0 });
      const base = `http://127.0.0.1:${srv.port}`;
      const all = await (await fetch(`${base}/api/optimize?t=${srv.csrfToken}`)).json();
      expect(all.ok).toBe(true);
      expect(all.status.optimize.all_remaining_s).toBeGreaterThan(0);
      const status = await (await fetch(`${base}/api/status`)).json();
      expect(status.optimize.cooldown_s).toBe(600);
      expect(status.optimize.busy).toBe(false);
      expect(status.optimize.all_remaining_s).toBeGreaterThan(0);
    } finally {
      if (prevRepo === undefined) delete process.env.MAGPIE_WORKSPACE;
      else process.env.MAGPIE_WORKSPACE = prevRepo;
      if (prevSnap === undefined) delete process.env.A6API_ROUTER_STATUS_SNAPSHOT;
      else process.env.A6API_ROUTER_STATUS_SNAPSHOT = prevSnap;
      rmSync(repo, { recursive: true, force: true });
    }
  });

  it("/api/status：单模型优化成功后 models 带该模型剩余冷却", async () => {
    const repo = mkdtempSync(join(tmpdir(), "a6api-opt-single-"));
    mkdirSync(join(repo, "scripts"), { recursive: true });
    writeFileSync(join(repo, "scripts", "a6api_route_pin.py"), `print("apply ok")\n`);
    writeFileSync(join(repo, "scripts", "a6api_status.py"), `import json\nprint(json.dumps({"routing": {"byModel": {}}}))\n`);
    const prevRepo = process.env.MAGPIE_WORKSPACE;
    const prevSnap = process.env.A6API_ROUTER_STATUS_SNAPSHOT;
    process.env.MAGPIE_WORKSPACE = repo;
    process.env.A6API_ROUTER_STATUS_SNAPSHOT = join(repo, "status.json");
    try {
      const srv = await start({ port: 0 });
      const base = `http://127.0.0.1:${srv.port}`;
      const one = await (await fetch(`${base}/api/optimize?models=model-a&t=${srv.csrfToken}`)).json();
      expect(one.ok).toBe(true);
      const status = await (await fetch(`${base}/api/status`)).json();
      expect(status.optimize.models["model-a"]).toBeGreaterThan(0);
    } finally {
      if (prevRepo === undefined) delete process.env.MAGPIE_WORKSPACE;
      else process.env.MAGPIE_WORKSPACE = prevRepo;
      if (prevSnap === undefined) delete process.env.A6API_ROUTER_STATUS_SNAPSHOT;
      else process.env.A6API_ROUTER_STATUS_SNAPSHOT = prevSnap;
      rmSync(repo, { recursive: true, force: true });
    }
  });

  it("/api/status：optimize.models 按快照 accountId 隔离，不串别的账号冷却", async () => {
    const dir = mkdtempSync(join(tmpdir(), "a6api-opt-acct-"));
    const snap = join(dir, "status.json");
    const nowS = Math.floor(Date.now() / 1000);
    writeFileSync(snap, JSON.stringify({ accountId: "acct-a" }));
    writeFileSync(join(dir, "optimize.json"),
      JSON.stringify({ by_model: { "acct-a:model-a": nowS, "acct-b:model-b": nowS } }));
    const prevSnap = process.env.A6API_ROUTER_STATUS_SNAPSHOT;
    process.env.A6API_ROUTER_STATUS_SNAPSHOT = snap;
    try {
      const srv = await start({ port: 0 });
      const base = `http://127.0.0.1:${srv.port}`;
      const status = await (await fetch(`${base}/api/status`)).json();
      expect(Object.keys(status.optimize.models)).toEqual(["model-a"]);
      expect(status.optimize.models["model-a"]).toBeGreaterThan(0);
    } finally {
      if (prevSnap === undefined) delete process.env.A6API_ROUTER_STATUS_SNAPSHOT;
      else process.env.A6API_ROUTER_STATUS_SNAPSHOT = prevSnap;
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("POST /api/status/refresh：唯一回源入口（GET 零 spawn，POST 带 --write-snapshot）", async () => {
    const repo = mkdtempSync(join(tmpdir(), "a6api-status-repo-"));
    mkdirSync(join(repo, "scripts"), { recursive: true });
    const argvFile = join(repo, "argv.json");
    const snap = join(repo, "cache", "status.json");
    writeFileSync(
      join(repo, "scripts", "a6api_status.py"),
      `import json, pathlib, sys\npathlib.Path(${JSON.stringify(argvFile)}).write_text(json.dumps(sys.argv[1:]))\nprint(json.dumps({"catalog": {"modelCount": 7}, "market": {"channelCount": 3}}))\n`
    );
    const prevRepo = process.env.MAGPIE_WORKSPACE;
    process.env.MAGPIE_WORKSPACE = repo;
    process.env.A6API_ROUTER_STATUS_SNAPSHOT = snap;
    try {
      const srv = await start({ port: 0 });
      const base = `http://127.0.0.1:${srv.port}`;

      // GET 只读快照：无快照也不 spawn（argv 文件根本不产生）
      const getRes = await fetch(`${base}/api/status`);
      expect(getRes.status).toBe(200);
      expect((await getRes.json()).data).toBeNull();
      expect(existsSync(argvFile)).toBe(false);

      // 未携带 CSRF token 的 POST 必须返回 403，且不触发 spawn
      const unauthPost = await fetch(`${base}/api/status/refresh`, { method: "POST" });
      expect(unauthPost.status).toBe(403);
      expect(existsSync(argvFile)).toBe(false);

      // 非本机 Host 与静态白名单拦截（防 DNS Rebinding / 目录遍历 / 非白名单文件读取）
      const badHost = await fetch(`${base}/app`, { headers: { host: "evil.example:3481" } });
      expect(badHost.status).toBe(403);
      const traversal = await fetch(`${base}/..%2findex.mjs`);
      expect(traversal.status).toBe(404);
      const nonAllowlist = await fetch(`${base}/index.mjs`);
      expect(nonAllowlist.status).toBe(404);

      const postRes = await fetch(`${base}/api/status/refresh`, {
        method: "POST",
        headers: { "x-magpie-token": srv.csrfToken },
      });
      expect(postRes.status).toBe(200);
      const posted = await postRes.json();
      expect(posted.ok).toBe(true);
      expect(posted.stale).toBe(false);
      expect(posted.source.kind).toBe("local-snapshot");
      const argv = JSON.parse(readFileSync(argvFile, "utf8"));
      expect(argv).toContain("--json");
      expect(argv).toContain("--write-snapshot");

      // 快照内容 = 该次 CLI 输出；文件 0600
      expect(JSON.parse(readFileSync(snap, "utf8"))).toEqual({ catalog: { modelCount: 7 }, market: { channelCount: 3 } });
      expect(statSync(snap).mode & 0o777).toBe(0o600);

      // GET 读回同一份快照：stale=false，data 就是 CLI 输出
      const back = await (await fetch(`${base}/api/status`)).json();
      expect(back.ok).toBe(true);
      expect(back.stale).toBe(false);
      expect(back.data).toEqual({ catalog: { modelCount: 7 }, market: { channelCount: 3 } });
      expect(back.source.age_s).toBeLessThan(60);

      // GET 打 refresh 端点但无 token → 403，且不再 spawn（argv 不被改写）
      const before = readFileSync(argvFile, "utf8");
      const bad = await fetch(`${base}/api/status/refresh`);
      expect(bad.status).toBe(403);
      expect(readFileSync(argvFile, "utf8")).toBe(before);

      // 带 CSRF 的 GET 供 sandbox iframe 的 JSONP 使用
      const getRefresh = await fetch(`${base}/api/status/refresh?t=${srv.csrfToken}`);
      expect(getRefresh.status).toBe(200);
      expect((await getRefresh.json()).ok).toBe(true);
    } finally {
      if (prevRepo === undefined) delete process.env.MAGPIE_WORKSPACE;
      else process.env.MAGPIE_WORKSPACE = prevRepo;
      delete process.env.A6API_ROUTER_STATUS_SNAPSHOT;
    }
  });

  it("非 GET 方法 → 405（不读状态、不写响应体之外的副作用）", async () => {
    const srv = await start({ port: 0 });
    const res = await fetch(`http://127.0.0.1:${srv.port}/api/billing-protection`, { method: "POST" });
    expect(res.status).toBe(405);
    expect((await res.json()).ok).toBe(false);
  });
});

// ---- 状态快照（计划 §6.3）：GET 只读本地、POST 是唯一回源 ----
// 契约：`{ok, stale, imported_at, source:{kind:'local-snapshot',age_s,stale}, data}`；
// 无快照 200 + data:null + stale:true + hint；快照损坏 ok:false 仍 stale；陈旧只由年龄判。
describe("状态快照契约（GET 零 spawn / 零远端）", () => {
  const sandbox = (tag) => mkdtempSync(join(tmpdir(), `a6api-snap-${tag}-`));

  it("statusSnapshotPath：options > A6API_ROUTER_STATUS_SNAPSHOT > 默认 ~/.cache/magpie/a6api-router", () => {
    const prev = process.env.A6API_ROUTER_STATUS_SNAPSHOT;
    try {
      process.env.A6API_ROUTER_STATUS_SNAPSHOT = "/tmp/env-snap.json";
      expect(statusSnapshotPath()).toBe("/tmp/env-snap.json");
      expect(statusSnapshotPath({ statusSnapshotPath: "/tmp/opt-snap.json" })).toBe("/tmp/opt-snap.json");
      delete process.env.A6API_ROUTER_STATUS_SNAPSHOT;
      const defaultSnap = statusSnapshotPath();
      expect(
        defaultSnap.includes(join(".cache", "magpie", "a6api-router", "status.json")) ||
        defaultSnap.includes(join(".cache", "dotai", "a6api-router", "status.json"))
      ).toBe(true);
    } finally {
      if (prev === undefined) delete process.env.A6API_ROUTER_STATUS_SNAPSHOT;
      else process.env.A6API_ROUTER_STATUS_SNAPSHOT = prev;
    }
  });

  it("无快照 → ok:true / stale:true / data:null / hint（不回源）", () => {
    const r = readStatusSnapshot({ path: join(sandbox("missing"), "status.json") });
    expect(r.ok).toBe(true);
    expect(r.stale).toBe(true);
    expect(r.data).toBeNull();
    expect(r.imported_at).toBeNull();
    expect(r.hint).toContain("刷新账单（远端）");
    expect(r.source).toEqual({ kind: "local-snapshot", age_s: null, stale: true });
  });

  it("新鲜快照 stale:false 且 data 原样；跨过陈旧线 → stale:true（age_s 取文件 mtime）", () => {
    const dir = sandbox("age");
    const path = join(dir, "status.json");
    const payload = { catalog: { modelCount: 7 }, market: { channelCount: 3 } };
    writeFileSync(path, JSON.stringify(payload));
    const now = Date.now();
    const fresh = readStatusSnapshot({ path, now });
    expect(fresh.ok).toBe(true);
    expect(fresh.stale).toBe(false);
    expect(fresh.data).toEqual(payload);
    expect(fresh.imported_at).toBe(new Date(statSync(path).mtimeMs).toISOString());
    expect(fresh.source.kind).toBe("local-snapshot");
    expect(fresh.source.age_s).toBeLessThan(60);

    const old = new Date(now - (STATUS_STALE_AFTER_S + 3600) * 1000);
    utimesSync(path, old, old);
    const aged = readStatusSnapshot({ path, now });
    expect(aged.stale).toBe(true);
    expect(aged.source.stale).toBe(true);
    expect(aged.source.age_s).toBeGreaterThan(STATUS_STALE_AFTER_S);
    // 陈旧仍交出旧读数（页面显式标陈旧，不丢数据也不伪装实时）
    expect(aged.data).toEqual(payload);
  });

  it("快照损坏 → ok:false + error，data 保持 null（不伪装 healthy）", () => {
    const path = join(sandbox("corrupt"), "status.json");
    writeFileSync(path, "{not json");
    const r = readStatusSnapshot({ path });
    expect(r.ok).toBe(false);
    expect(r.stale).toBe(true);
    expect(r.data).toBeNull();
    expect(r.error).toContain("不可读");
    expect(r.source.kind).toBe("local-snapshot");
  });

  it("refresh 失败（CLI exit 2）→ 502 保留旧快照（字节不变），回 stale/error", async () => {
    const repo = mkdtempSync(join(tmpdir(), "a6api-refresh-fail-"));
    mkdirSync(join(repo, "scripts"), { recursive: true });
    writeFileSync(join(repo, "scripts", "a6api_status.py"),
      `import sys\nprint("console 读取失败", file=sys.stderr)\nsys.exit(2)\n`);
    const snapDir = sandbox("keep");
    const snap = join(snapDir, "status.json");
    const oldPayload = { catalog: { modelCount: 1 }, market: { channelCount: 9 } };
    writeFileSync(snap, JSON.stringify(oldPayload));
    const before = readFileSync(snap);
    const prevRepo = process.env.MAGPIE_WORKSPACE;
    process.env.MAGPIE_WORKSPACE = repo;
    process.env.A6API_ROUTER_STATUS_SNAPSHOT = snap;
    try {
      const srv = await start({ port: 0 });
      const base = `http://127.0.0.1:${srv.port}`;
      const res = await fetch(`${base}/api/status/refresh`, {
        method: "POST",
        headers: { "x-magpie-token": srv.csrfToken },
      });
      expect(res.status).toBe(502);
      const body = await res.json();
      expect(body.ok).toBe(false);
      expect(body.stale).toBe(true);
      expect(body.error).toContain("console 读取失败");
      expect(readFileSync(snap)).toEqual(before); // 旧快照原样保留
      // 旧读数仍可读（页面保留旧读数 + stale 提示）
      const back = await (await fetch(`${base}/api/status`)).json();
      expect(back.data).toEqual(oldPayload);
    } finally {
      if (prevRepo === undefined) delete process.env.MAGPIE_WORKSPACE;
      else process.env.MAGPIE_WORKSPACE = prevRepo;
      delete process.env.A6API_ROUTER_STATUS_SNAPSHOT;
    }
  });

  it("refresh 输出非 JSON → 502（不拿半截文本刷新快照）", async () => {
    const repo = mkdtempSync(join(tmpdir(), "a6api-refresh-junk-"));
    mkdirSync(join(repo, "scripts"), { recursive: true });
    writeFileSync(join(repo, "scripts", "a6api_status.py"), `print("这不是 JSON")\n`);
    const snap = join(sandbox("junk"), "status.json");
    const prevRepo = process.env.MAGPIE_WORKSPACE;
    process.env.MAGPIE_WORKSPACE = repo;
    process.env.A6API_ROUTER_STATUS_SNAPSHOT = snap;
    try {
      const srv = await start({ port: 0 });
      const res = await fetch(`http://127.0.0.1:${srv.port}/api/status/refresh`, {
        method: "POST",
        headers: { "x-magpie-token": srv.csrfToken },
      });
      expect(res.status).toBe(502);
      expect((await res.json()).error).toContain("非 JSON");
      expect(existsSync(snap)).toBe(false); // 没有快照被半截输出污染
    } finally {
      if (prevRepo === undefined) delete process.env.MAGPIE_WORKSPACE;
      else process.env.MAGPIE_WORKSPACE = prevRepo;
      delete process.env.A6API_ROUTER_STATUS_SNAPSHOT;
    }
  });

  it("GET /api/status 非 GET 方法 → 405", async () => {
    const srv = await start({ port: 0 });
    const res = await fetch(`http://127.0.0.1:${srv.port}/api/status`, { method: "POST" });
    expect(res.status).toBe(405);
    expect((await res.json()).ok).toBe(false);
  });
});

// ---- 页面：启动零 POST（只读本地端点）+ 快照新鲜度显式提示 ----
describe("页面启动（零远端）与快照新鲜度", () => {
  /** 桩 DOM：记录 click 绑定与文本/HTML，避免真浏览器依赖。 */
  const stubDocument = () => {
    const els = new Map();
    const clicks = [];
    const el = (id) => {
      if (!els.has(id)) {
        els.set(id, {
          id, textContent: "", innerHTML: "", title: "", dataset: {},
          setAttribute() {}, getAttribute() { return null }, removeAttribute() {},
          addEventListener: (ev, fn) => clicks.push({ id, ev, fn }),
        });
      }
      return els.get(id);
    };
    return {
      el, clicks,
      doc: { getElementById: el, querySelector: () => ({ tbody: el("tbody") }) },
    };
  };

  /** 记录型 fetch：断言「启动零 POST」不靠读源码。 */
  const fakeFetch = (handler) => {
    const calls = [];
    const f = async (url, init) => {
      calls.push([url, init?.method || "GET"]);
      const out = (await handler(url, init)) || {};
      const status = out.status ?? 200;
      return { ok: status < 400, status, json: async () => out.body };
    };
    return { f, calls };
  };

  const withStubDocument = async (fn) => {
    const stub = stubDocument();
    const prev = globalThis.document;
    globalThis.document = stub.doc;
    try {
      return await fn(stub);
    } finally {
      if (prev === undefined) delete globalThis.document;
      else globalThis.document = prev;
    }
  };

  const freshEnv = () => ({
    ok: true, stale: false, imported_at: new Date().toISOString(),
    source: { kind: "local-snapshot", age_s: 5, stale: false },
    data: { catalog: { modelCount: 1 }, market: {} },
  });
  const missingEnv = () => ({
    ok: true, stale: true, imported_at: null,
    source: { kind: "local-snapshot", age_s: null, stale: true },
    data: null, hint: "点击刷新账单（远端）",
  });

  it("statusBanner：新鲜/陈旧/缺失/损坏四态显式（不把旧读数当实时）", () => {
    const fresh = statusBanner(freshEnv());
    expect(fresh.level).toBe("ok");
    expect(fresh.ready).toBe(true);
    expect(fresh.text).toContain("本地快照");
    expect(fresh.text).toContain("刷新账单（远端）");

    const stale = statusBanner({
      ok: true, stale: true, imported_at: "2026-11-14T00:00:00Z",
      source: { kind: "local-snapshot", age_s: 7200, stale: true },
      data: { catalog: {} },
    });
    expect(stale.level).toBe("warn");
    expect(stale.ready).toBe(true);
    expect(stale.text).toContain("陈旧");
    expect(stale.text).toContain("2.0 小时");

    const missing = statusBanner(missingEnv());
    expect(missing.level).toBe("warn");
    expect(missing.ready).toBe(false);
    expect(missing.text).toContain("无状态快照");

    const broken = statusBanner({ ok: false, stale: true, data: null, error: "boom" });
    expect(broken.level).toBe("error");
    expect(broken.ready).toBe(false);
    expect(broken.text).toContain("boom");

    expect(ageText(12)).toBe("12 秒");
    expect(ageText(600)).toBe("10 分钟");
    expect(ageText(7200)).toBe("2.0 小时");
    expect(ageText(null)).toBe("未知时长");
  });

  it("boot：只 GET /api/status + /api/billing-protection，零 POST，5min 轮询", async () => {
    await withStubDocument(async (stub) => {
      const { f, calls } = fakeFetch((url) =>
        url === "/api/status" ? { body: missingEnv() } : { body: { ok: true, data: { station: null } } });
      const timers = [];
      boot(f, { setInterval: (fn, ms) => timers.push({ fn, ms }) });
      await new Promise((r) => setTimeout(r, 0));

      expect(calls.some(([, method]) => method !== "GET")).toBe(false); // 启动零 POST
      expect(calls.map(([u]) => u).sort()).toEqual(["/api/billing-protection", "/api/status"]);
      expect(timers.map((t) => t.ms)).toEqual([300000]);
      // 两个按钮都只绑本地动作
      expect(stub.clicks.map((c) => c.id).sort()).toEqual(["optimize", "refresh", "refresh-billing", "routing"]);

      // 无快照：显式提示 + 占位卡片（不伪装实时）
      expect(stub.el("status-freshness").textContent).toContain("无状态快照");
      expect(stub.el("status-freshness").textContent).toContain("刷新账单（远端）");
      expect(stub.el("cards").innerHTML).toContain("刷新账单（远端）");

      // 定时器 tick 也只读本地
      timers[0].fn();
      await new Promise((r) => setTimeout(r, 0));
      expect(calls.some(([, method]) => method !== "GET")).toBe(false);
      expect(calls.filter(([u]) => u === "/api/status").length).toBe(2);
    });
  });

  it("点击刷新：唯一 POST，成功后重读本地快照并渲染", async () => {
    await withStubDocument(async (stub) => {
      const env = freshEnv();
      const { f, calls } = fakeFetch((url) =>
        url === "/api/status/refresh" || url === "/api/status"
          ? { body: env }
          : { body: { ok: true, data: { station: null } } });
      stub.el("refresh-billing").textContent = "刷新账单（远端）";
      await refreshBillingRemote(f);

      expect(calls.filter(([, method]) => method === "POST")).toEqual([["/api/status/refresh", "POST"]]);
      expect(calls.some(([u, m]) => u === "/api/status" && m === "GET")).toBe(true); // 刷新后重读本地
      expect(stub.el("refresh-billing").textContent).toBe("刷新账单（远端）");
      expect(stub.el("status-freshness").textContent).toContain("本地快照");
      expect(stub.el("cards").innerHTML).toContain("模型目录");
    });
  });

  it("刷新失败：不重读快照、保留旧读数并显式报错", async () => {
    await withStubDocument(async (stub) => {
      const { f, calls } = fakeFetch((url) =>
        url === "/api/status/refresh"
          ? { status: 502, body: { ok: false, stale: true, data: null, error: "快照写入失败：disk full" } }
          : { body: freshEnv() });
      stub.el("refresh-billing").textContent = "刷新账单（远端）";
      await refreshBillingRemote(f);

      expect(calls).toEqual([["/api/status/refresh", "POST"]]); // 失败不追加 GET
      expect(stub.el("billing-refresh-status").textContent).toContain("刷新失败（保留旧快照）");
      expect(stub.el("billing-refresh-status").textContent).toContain("disk full");
      expect(stub.el("refresh-billing").textContent).toBe("刷新账单（远端）");
    });
  });

  it("旧后端无 refresh 端点（404 非 JSON）→ 按钮显「后端未就绪」", async () => {
    await withStubDocument(async (stub) => {
      const f = async () => ({ ok: false, status: 404, json: async () => { throw new Error("no body") } });
      stub.el("refresh-billing").textContent = "刷新账单（远端）";
      await refreshBillingRemote(f);
      expect(stub.el("refresh-billing").textContent).toBe("后端未就绪");
    });
  });
});

// ---- 页面防护行：动态字段全部 HTML 转义（计划 §6.4） ----
describe("账单防护行渲染（字段转义 + 口径）", () => {
  it("esc 覆盖 & < > \" '，null 显「—」", () => {
    expect(esc(`<a href="x">&'`)).toBe("&lt;a href=&quot;x&quot;&gt;&amp;&#39;");
    expect(esc(null)).toBe("—");
  });

  it("站名/电路原因/未覆盖 carrier/最后事件 全部转义", () => {
    const html = protectionRow({
      ok: true,
      data: {
        station: {
          station_id: "a6api",
          name: '<img src=x onerror="alert(1)">',
          status: "circuit_open",
          armed: true, degraded: true, balance_stale: false,
          settled_usd: 1.5, estimated_usd: null, balance_usd: 2, runway_h: 10,
          cache_state: "<b>collapse</b>", cache_ratio: 12.5,
          active_circuits: [{ scope: "model", reason: "<script>alert(1)</script>", model: "<svg onload=alert(1)>" }],
          guard_coverage: { protected: 1, total: 2, unguarded: ["<iframe src=//evil>"] },
          observed_requests: 3,
          last_event_at: '<span onclick="x">t</span>',
        },
        global_circuits: [], guard_coverage: {}, armed: true, degraded: true, disabled: false,
        generated_at: null, reads: { local: 2, remote_detection: 0, remote_control: 0 },
      },
    });
    for (const raw of ["<img", "<script", "<b>", "<svg", "<iframe", 'onclick="']) {
      expect(html).not.toContain(raw);
    }
    expect(html).toContain("&lt;script&gt;");
  });

  it("无 a6api 条目/读取错误 → 占位文案，错误文本同样转义", () => {
    const html = protectionRow({ ok: true, data: { station: null, error: "<bad>" } });
    expect(html).toContain("&lt;bad&gt;");
    expect(html).not.toContain("<bad>");
  });

  it("结算与估算分列（永不相加），陈旧余额显「—」", () => {
    const html = protectionRow({
      ok: true,
      data: {
        station: {
          station_id: "a6api", name: "A6API", status: "healthy", armed: true, degraded: false,
          settled_usd: 0.25, estimated_usd: 0.1, balance_usd: 5, balance_stale: true,
          runway_h: 3.5, cache_state: "ok", cache_ratio: 60, active_circuits: [],
          guard_coverage: { protected: 4, total: 4, unguarded: [] },
          observed_requests: 12, last_event_at: "2026-11-15T00:00:00+00:00",
        },
        global_circuits: [], guard_coverage: { protected: 4, total: 4, unguarded: [] },
        armed: true, degraded: false, disabled: false, generated_at: null,
        reads: { local: 2, remote_detection: 0, remote_control: 0 },
      },
    });
    expect(html).toContain("$0.2500");
    expect(html).toContain("$0.1000");
    expect(html).not.toContain("$5.0000"); // 余额陈旧 → 「—」
    expect(html).toContain("3.5h");
    expect(html).toContain("4/4");
  });
});

describe("防护行覆盖口径（站级只有 protected/total，缺口取顶层 coverage）", () => {
  const base = (cov, topCov) => ({
    ok: true,
    data: {
      station: {
        station_id: "a6api", name: "A6API", status: "healthy", armed: true, degraded: false,
        settled_usd: null, estimated_usd: 0.5, balance_usd: null, balance_stale: false,
        runway_h: null, cache_state: null, cache_ratio: null, active_circuits: [],
        guard_coverage: cov, observed_requests: 1, last_event_at: null,
      },
      global_circuits: [], guard_coverage: topCov, armed: true, degraded: false, disabled: false,
      generated_at: null, reads: { local: 2, remote_detection: 0, remote_control: 0 },
    },
  });

  it("顶层 unguarded 缺口上卡（站级无 unguarded 字段也不丢）", () => {
    const html = protectionRow(base({ protected: 3, total: 4 }, { protected: 3, total: 4, unguarded: ["legacy-relay"] }));
    expect(html).toContain("3/4");
    expect(html).toContain("未覆盖 legacy-relay");
  });

  it("无缺口时只显比例；未知金额显「—」", () => {
    const html = protectionRow(base(undefined, { protected: 2, total: 2, unguarded: [] }));
    expect(html).toContain("2/2");
    expect(html).not.toContain("未覆盖");
    expect(html).toContain("—");
  });

  it("对象形态的 unguarded 项格式化为 carrier/model（绝不出现 [object Object]）且超 6 项折叠", () => {
    const objs = Array.from({ length: 8 }, (_, i) => ({ carrier: "a6api", model: `m-${i}` }));
    const html = protectionRow(base({ protected: 0, total: 8 }, { protected: 0, total: 8, unguarded: objs }));
    expect(html).not.toContain("[object Object]");
    expect(html).toContain("a6api/m-0");
    expect(html).toContain("…等 8 项");
  });

  it("readA6apiProtection 对 stations.json 中对象形态 unguarded 正确归一化为 carrier/model", () => {
    const dir = mkdtempSync(join(tmpdir(), "a6api-bp-obj-"));
    try {
      writeFileSync(
        join(dir, "stations.json"),
        JSON.stringify({
          schema_version: 1,
          generated_at: new Date().toISOString(),
          armed: false,
          degraded: true,
          guard_coverage: {
            protected: 0,
            total: 2,
            unguarded: [
              { carrier: "a6api", model: "glm-5.4" },
              { carrier: "other-relay", model: "deepseek/deepseek-v4-flash" },
            ],
          },
          stations: { a6api: { station_id: "a6api", name: "a6api", status: "degraded", guard_coverage: { protected: 0, total: 1 } } },
        }),
      );
      const res = readA6apiProtection({ stateDir: dir });
      expect(res.data.guard_coverage.unguarded).toEqual(["a6api/glm-5.4"]);
      expect(JSON.stringify(res)).not.toContain("[object Object]");
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("readA6apiProtection 站级过滤隔离他站 unguarded，不把 other-relay 缺口污染到 a6api 卡片", () => {
    const dir = mkdtempSync(join(tmpdir(), "a6api-bp-iso-"));
    try {
      writeFileSync(
        join(dir, "stations.json"),
        JSON.stringify({
          schema_version: 1,
          generated_at: new Date().toISOString(),
          armed: true,
          degraded: true,
          guard_coverage: {
            protected: 10,
            total: 11,
            unguarded: [{ carrier: "other-relay", model: "glm-5.3" }],
          },
          stations: [
            {
              station_id: "a6api",
              name: "a6api",
              status: "healthy",
              armed: true,
              degraded: false,
              guard_coverage: { protected: 10, total: 10 },
            },
          ],
        }),
      );
      const res = readA6apiProtection({ stateDir: dir });
      expect(res.data.guard_coverage).toEqual({ protected: 10, total: 10, unguarded: [] });
      expect(res.data.degraded).toBe(false);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});

// ---- live 健康检查数据源（2026-11-15 收尾）：last-success.<job>.json 带完整完成包 ----
// runtime_health._check_billing_guard 需要 armed/dry_run/degraded/guard_coverage/
// new_events/actions 才能判覆盖与降级；摘要字段不够，故水位文件必须原样携带 packet。
describe("last-success 携带完整完成包（健康检查唯一数据源）", () => {
  const silentLog = { log: () => {}, error: () => {} };
  const runPacket = (over = {}) => ({ ok: true, stdout: JSON.stringify(packetBase(over)), code: 1, stderr: "" });
  const newDir = (tag) => mkdtempSync(join(tmpdir(), `a6api-sched-${tag}-`));

  it("校验通过的包：统一防护字段在 last-success 中原样可取，jsonl 仍是摘要", async () => {
    const dir = newDir("pkt");
    const tick = makeTick(JOB, {
      run: async () => runPacket({
        new_events: 9, degraded: true, actions: [{ kind: "breaker", scope: "model" }],
        guard_coverage: { protected: 2, total: 3, unguarded: ["legacy"] },
        reads: { local: 7, remote_detection: 0, remote_control: 1 },
      }),
      log: silentLog, record: (e) => appendCompletion(e, dir),
    });
    const r = await tick();
    expect(r.error).toBeUndefined();
    const saved = JSON.parse(readFileSync(join(dir, "last-success.billing-guard.json"), "utf-8"));
    expect(saved.status).toBe("findings");
    expect(saved.packet.armed).toBe(true);
    expect(saved.packet.dry_run).toBe(true);
    expect(saved.packet.degraded).toBe(true);
    expect(saved.packet.guard_coverage).toEqual({ protected: 2, total: 3, unguarded: ["legacy"] });
    expect(saved.packet.new_events).toBe(9);
    expect(saved.packet.actions).toEqual([{ kind: "breaker", scope: "model" }]);
    expect(saved.packet.reads).toEqual({ local: 7, remote_detection: 0, remote_control: 1 });
    // completions.jsonl 是 append-only 历史：只落摘要
    const line = JSON.parse(readFileSync(join(dir, "completions.jsonl"), "utf-8").trim());
    expect(line.packet).toBeUndefined();
    expect(line.status).toBe("findings");
    expect(line.run_id).toBe("abc123");
  });

  it("error 包（schema 合法 + exit2）不刷新水位，jsonl 只落摘要", async () => {
    const dir = newDir("err");
    const tick = makeTick(JOB, {
      run: async () => ({
        error: "boom", code: 2, stderr: "boom",
        stdout: JSON.stringify(packetBase({ status: "error", completeness: "none", error: "boom" })),
      }),
      log: silentLog, record: (e) => appendCompletion(e, dir),
    });
    const r = await tick();
    expect(r.error).toBeTruthy();
    expect(existsSync(join(dir, "last-success.billing-guard.json"))).toBe(false);
    const line = JSON.parse(readFileSync(join(dir, "completions.jsonl"), "utf-8").trim());
    expect(line.status).toBe("error");
    expect(line.packet).toBeUndefined();
  });

  it("校验失败（缺新必需字段）不覆盖已有成功水位", async () => {
    const dir = newDir("keep");
    await makeTick(JOB, {
      run: async () => runPacket(), log: silentLog, record: (e) => appendCompletion(e, dir),
    })();
    const before = readFileSync(join(dir, "last-success.billing-guard.json"), "utf-8");
    const { guard_coverage: _drop, ...bad } = packetBase();
    const r = await makeTick(JOB, {
      run: async () => ({ ok: true, stdout: JSON.stringify(bad), code: 1, stderr: "" }),
      log: silentLog, record: (e) => appendCompletion(e, dir),
    })();
    expect(r.error).toContain("guard_coverage");
    expect(readFileSync(join(dir, "last-success.billing-guard.json"), "utf-8")).toBe(before);
    const lines = readFileSync(join(dir, "completions.jsonl"), "utf-8").trim().split("\n");
    expect(lines.length).toBe(2);
    expect(JSON.parse(lines[1]).status).toBe("error");
    expect(JSON.parse(lines[1]).packet).toBeUndefined();
  });

  it("completionRecord：只有校验通过才带 packet 键", () => {
    const ok = validatePacket(JOB, runPacket());
    expect(completionRecord(JOB, ok, 0, 1).packet.armed).toBe(true);
    const bad = validatePacket(JOB, { ok: true, stdout: "not json", code: 1, stderr: "" });
    expect("packet" in completionRecord(JOB, bad, 0, 1)).toBe(false);
  });
});

// 热重载抢端口（2026-11-15 round2 观察：两实例短暂同端口 → "could not start: port in use"，
// 重启才恢复）。监听启动收敛到 station-hub 的统一重试原语：只有 EADDRINUSE 退避重试，
// 后者等前者释放后接管；仍失败则结构化错误（含端口）记日志并返回 null，不击穿宿主。
describe("start — 监听抢占（热重载 EADDRINUSE）", () => {
  function occupy(port) {
    const s = Bun.listen({ hostname: "127.0.0.1", port, socket: { data() {}, error() {} } });
    return s;
  }

  function freePort() {
    const s = Bun.listen({ hostname: "127.0.0.1", port: 0, socket: { data() {}, error() {} } });
    const port = s.port;
    s.stop(true);
    return port;
  }

  it("端口先被占后释放：后启实例退避重试后接管，并真实应答请求", async () => {
    const port = freePort();
    const holder = occupy(port);
    const timer = setTimeout(() => holder.stop(true), 80);
    // 独立模块实例 = 插件的「后启者」（start 内部 started 单飞按模块实例计）
    const mod = await import(`./index.mjs?listen-retry=${Date.now()}`);
    const info = await mod.start({ port, listenRetryMs: 20, listenRetryWindowMs: 3000 });
    try {
      expect(info?.port).toBe(port);
      const res = await fetch(`http://127.0.0.1:${port}/api/status`);
      expect(res.status).toBe(200);
    } finally {
      clearTimeout(timer);
      await info?.close?.();
      holder.stop(true);
    }
  });

  it("端口一直被占：不抛裸异常，返回 null 且日志是带端口的结构化原因", async () => {
    const port = freePort();
    const holder = occupy(port);
    const logs = [];
    const origError = console.error;
    console.error = (...args) => logs.push(args.map((a) => String(a)).join(" "));
    try {
      const mod = await import(`./index.mjs?listen-blocked=${Date.now()}`);
      const info = await mod.start({ port, listenRetryMs: 20, listenRetryWindowMs: 80, takeoverRetryMs: 0 });
      expect(info).toBeNull();
      const joined = logs.join("\n");
      expect(joined).toContain("could not start");
      expect(joined).toContain("127.0.0.1:" + port);
      expect(joined).toContain("EADDRINUSE");
    } finally {
      console.error = origError;
      holder.stop(true);
    }
  });

  it("端口占用超过初始重试窗后调度后台接管：旧宿主稍后释放即自动恢复监听", async () => {
    const port = freePort();
    const holder = occupy(port);
    const mod = await import(`./index.mjs?listen-takeover=${Date.now()}`);
    try {
      const info = await mod.start({ port, listenRetryMs: 15, listenRetryWindowMs: 40, takeoverRetryMs: 25 });
      expect(info).toBeNull();
      // 模拟旧宿主在初始窗口结束 60ms 后退出释放端口
      setTimeout(() => holder.stop(true), 60);
      let ok = false;
      for (let i = 0; i < 40; i++) {
        await new Promise((r) => setTimeout(r, 30));
        try {
          const res = await fetch(`http://127.0.0.1:${port}/api/status`);
          if (res.status === 200) {
            ok = true;
            break;
          }
        } catch {}
      }
      expect(ok).toBe(true);
    } finally {
      holder.stop(true);
      await mod.stopBackgroundTakeover();
    }
  });
});

describe("防静默失败：formatPythonError 与 degraded 阶段详情日志", () => {
  it("stderr 为空且 stdout 是 error 完成包时，提取真实失败阶段与原因而非 bash 前缀", () => {
    const pkt = JSON.stringify({
      error_code: "MAINT-STAGE-ERROR",
      stages: {
        "spend-watch": { status: "error", error: "URLError: proxy connection refused" },
        "route-alerts": { status: "ok" },
      },
    });
    const fakeErr = { code: 2, message: "Command failed: bash -lc [ -d /opt/homebrew/bin ] && export PATH=..." };
    const msg = formatPythonError(fakeErr, pkt, "");
    expect(msg).toContain("MAINT-STAGE-ERROR");
    expect(msg).toContain("spend-watch");
    expect(msg).toContain("proxy connection refused");
    expect(msg).not.toContain("Command failed: bash -lc");
  });

  it("非 JSON 且无 stderr 时剥离巨长 bash -lc 命令行前缀", () => {
    const fakeErr = { code: 2, message: "Command failed: bash -lc [ -d /opt/homebrew/bin ] && ..." };
    const msg = formatPythonError(fakeErr, "", "");
    expect(msg).toContain("exit 2");
    expect(msg).not.toContain("Command failed: bash -lc");
  });

  it("makeTick 在 degraded 且存在 failed_stages 时把未恢复阶段名打进日志", async () => {
    const logs = [];
    const job = { name: "a6api-maintenance", packet: true, packetJob: "a6api-maintenance", protection: false };
    const degradedPkt = {
      schema_version: 1, job: "a6api-maintenance", run_id: "r1", owner_host: "h",
      policy_revision: "p1", started_at: "t0", finished_at: "t1", status: "degraded",
      alerts: [{ stage: "spend-watch", kind: "stage_error_persistent", key: "A6API-SPEND-ERROR" }],
      completeness: "full",
      failed_stages: { "spend-watch": { fail_streak: 2, error: "URLError" } },
    };
    const tick = makeTick(job, {
      run: async () => ({ ok: true, code: 1, stdout: JSON.stringify(degradedPkt), stderr: "" }),
      log: { log: (m) => logs.push(m), error: (m) => logs.push(m) },
    });
    await tick();
    expect(logs.at(-1)).toContain("降级完成");
    expect(logs.at(-1)).toContain("spend-watch");
  });
});

describe("billing-protection 站级视图隔离（R2-P1-4）", () => {
  it("他站 unguarded 致全局 degraded=true 时，a6api 站级 out.degraded=false 且 stations[0].status=healthy", async () => {
    const { readBillingProtection } = await import("./vendor/magpie-shared/billing-protection.mjs");
    const tmp = mkdtempSync(join(tmpdir(), "bp-station-iso-"));
    try {
      const nowIso = new Date().toISOString();
      writeFileSync(
        join(tmp, "stations.json"),
        JSON.stringify({
          generated_at: nowIso,
          armed: true,
          degraded: true,
          guard_coverage: {
            protected: 10,
            total: 11,
            unguarded: [{ carrier: "openrouter", model: "meta/free" }],
          },
          stations: [
            {
              station_id: "a6api",
              name: "A6API",
              armed: true,
              degraded: false,
              last_event_at: nowIso,
              observed_requests: 50,
              guard_coverage: { protected: 10, total: 10, unguarded: [] },
            },
          ],
        }),
        "utf8"
      );
      const view = readBillingProtection({ stateDir: tmp, stationFilter: "a6api" });
      expect(view.degraded).toBe(false);
      expect(view.guard_coverage.unguarded).toEqual([]);
      expect(view.guard_coverage.protected).toBe(10);
      expect(view.stations.length).toBe(1);
      expect(view.stations[0].status).toBe("healthy");
    } finally {
      rmSync(tmp, { recursive: true, force: true });
    }
  });

  it("裸他站名 other-relay（无 /model）不污染 a6api，且大小写不敏感匹配 A6API/glm-5.4（R4-P2-2）", async () => {
    const { readBillingProtection } = await import("./vendor/magpie-shared/billing-protection.mjs");
    const tmp = mkdtempSync(join(tmpdir(), "bp-station-case-"));
    try {
      const nowIso = new Date().toISOString();
      writeFileSync(
        join(tmp, "stations.json"),
        JSON.stringify({
          generated_at: nowIso,
          armed: false,
          degraded: true,
          guard_coverage: {
            protected: 10,
            total: 12,
            unguarded: [
              { carrier: "other-relay", model: "" },
              { carrier: "A6API", model: "glm-5.4" },
            ],
          },
          stations: [
            {
              station_id: "a6api",
              name: "A6API",
              armed: true,
              degraded: false,
              last_event_at: nowIso,
              observed_requests: 50,
              guard_coverage: { protected: 10, total: 11, unguarded: [] },
            },
            {
              station_id: "other-relay",
              name: "OtherRelay",
              armed: false,
              degraded: true,
              last_event_at: nowIso,
              observed_requests: 10,
              guard_coverage: { protected: 0, total: 1, unguarded: [] },
            },
          ],
        }),
        "utf8"
      );
      const view = readBillingProtection({ stateDir: tmp, stationFilter: "a6api" });
      expect(view.guard_coverage.unguarded).toEqual(["A6API/glm-5.4"]);
      expect(view.degraded).toBe(true);
    } finally {
      rmSync(tmp, { recursive: true, force: true });
    }
  });
});

describe("向后兼容（DOTAI_* env / 旧状态缓存目录 / stations overlay）", () => {
  it("DOTAI_PYTHON / DOTAI_A6_JOBS / DOTAI_BILLING_STATE_DIR 兜底且 MAGPIE_* 优先", async () => {
    const rt = await import("./vendor/magpie-shared/runtime.mjs");
    expect(rt.envGet(["MAGPIE_TEST_KEY", "DOTAI_TEST_KEY"], { DOTAI_TEST_KEY: "legacy" })).toBe("legacy");
    expect(
      rt.envGet(["MAGPIE_TEST_KEY", "DOTAI_TEST_KEY"], { MAGPIE_TEST_KEY: "new", DOTAI_TEST_KEY: "legacy" })
    ).toBe("new");

    const dir = mkdtempSync(join(tmpdir(), "compat-py-"));
    try {
      const fakePy = join(dir, "py.sh");
      writeFileSync(fakePy, "#!/bin/sh\necho LEGACY_PY_OK\n", { mode: 0o755 });
      const cmd = rt.pyCmd("/tmp/r", "s.py", []);
      const r = spawnSync("bash", ["-c", cmd], {
        encoding: "utf8",
        env: { ...process.env, MAGPIE_PYTHON: "", DOTAI_PYTHON: fakePy },
      });
      expect(r.status).toBe(0);
      expect(r.stdout.trim()).toBe("LEGACY_PY_OK");
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }

    const prevMagpieJobs = process.env.MAGPIE_A6_JOBS;
    const prevDotaiJobs = process.env.DOTAI_A6_JOBS;
    const prevMagpieBilling = process.env.MAGPIE_BILLING_STATE_DIR;
    const prevDotaiBilling = process.env.DOTAI_BILLING_STATE_DIR;
    try {
      delete process.env.MAGPIE_A6_JOBS;
      process.env.DOTAI_A6_JOBS = "0";
      expect(startScheduler({}, { repo: "/tmp/no-repo" })).toEqual([]);

      delete process.env.MAGPIE_BILLING_STATE_DIR;
      process.env.DOTAI_BILLING_STATE_DIR = "/tmp/dotai-billing-fallback";
      expect(billingStateDir({})).toBe("/tmp/dotai-billing-fallback");
      process.env.MAGPIE_BILLING_STATE_DIR = "/tmp/magpie-billing-primary";
      expect(billingStateDir({})).toBe("/tmp/magpie-billing-primary");
    } finally {
      if (prevMagpieJobs === undefined) delete process.env.MAGPIE_A6_JOBS;
      else process.env.MAGPIE_A6_JOBS = prevMagpieJobs;
      if (prevDotaiJobs === undefined) delete process.env.DOTAI_A6_JOBS;
      else process.env.DOTAI_A6_JOBS = prevDotaiJobs;
      if (prevMagpieBilling === undefined) delete process.env.MAGPIE_BILLING_STATE_DIR;
      else process.env.MAGPIE_BILLING_STATE_DIR = prevMagpieBilling;
      if (prevDotaiBilling === undefined) delete process.env.DOTAI_BILLING_STATE_DIR;
      else process.env.DOTAI_BILLING_STATE_DIR = prevDotaiBilling;
    }
  });

  it("defaultStateBaseDir / defaultCacheBaseDir / resolveStatePath / resolveCachePath / killSwitchPaths 兼容旧目录", async () => {
    const rt = await import("./vendor/magpie-shared/runtime.mjs");
    const fakeHome = mkdtempSync(join(tmpdir(), "compat-home-"));
    const prevHome = process.env.HOME;
    try {
      process.env.HOME = fakeHome;
      expect(rt.defaultStateBaseDir({ DOTAI_STATE_DIR: "/tmp/old-s" })).toBe("/tmp/old-s");
      expect(rt.defaultStateBaseDir({ MAGPIE_STATE_DIR: "/tmp/new-s", DOTAI_STATE_DIR: "/tmp/old-s" })).toBe("/tmp/new-s");
      expect(rt.defaultCacheBaseDir({ DOTAI_CACHE_DIR: "/tmp/old-c" })).toBe("/tmp/old-c");
      expect(rt.defaultCacheBaseDir({ MAGPIE_CACHE_DIR: "/tmp/new-c", DOTAI_CACHE_DIR: "/tmp/old-c" })).toBe("/tmp/new-c");

      // Note: homedir() in Node caches on process start or reads HOME dynamically; check killSwitchPaths / env fallback cleanly
      const ks = rt.killSwitchPaths("a6api-maintenance.disabled", { DOTAI_CACHE_DIR: fakeHome });
      expect(ks).toEqual([join(fakeHome, "a6api-maintenance.disabled")]);
    } finally {
      if (prevHome === undefined) delete process.env.HOME;
      else process.env.HOME = prevHome;
      rmSync(fakeHome, { recursive: true, force: true });
    }
  });

  it("loadStationsOverlay 与 usage-jsonl.mjs 支持自定义 stations overlay 与 domain 分类", async () => {
    const rt = await import("./vendor/magpie-shared/runtime.mjs");
    const uj = await import("./vendor/magpie-shared/usage-jsonl.mjs");
    const dir = mkdtempSync(join(tmpdir(), "compat-stations-"));
    try {
      expect(rt.loadStationsOverlay({ MAGPIE_STATIONS_FILE: join(dir, "missing.json") }).stations).toEqual([]);

      const overlayPath = join(dir, "stations.json");
      writeFileSync(
        overlayPath,
        JSON.stringify({
          schema_version: 1,
          provider_domains: { "corp-gw": "corp" },
          scenario_priority: { work: ["corp-gw", "a6api", "relay-one"] },
          stations: [
            {
              id: "corp-gw",
              name: "Corp GW",
              family: "private",
              api_base: "http://corp.local",
              aliases: ["corp-remote"],
              internal: true,
              domain: "corp",
              key_envs: ["CORP_API_KEY"],
            },
            {
              id: "relay-one",
              name: "Relay One",
              api_key_env: "RELAY_ONE_KEY",
              aliases: ["relay-1"],
              domain: "relay",
            },
          ],
        }),
        "utf8"
      );

      const overlay = rt.loadStationsOverlay({ DOTAI_STATIONS_FILE: overlayPath });
      expect(overlay.stations.length).toBe(2);
      expect(overlay.scenarioPriority.primary).toEqual(["corp-gw", "a6api", "relay-one"]);
      expect(overlay.internalStations.has("corp-remote")).toBe(true);
      expect(overlay.balanceAliases["relay-1"]).toBe("relay-one");
      expect(overlay.balanceAliases["corp-remote"]).toBeUndefined();
      expect(overlay.providerDomains["corp-remote"]).toBe("corp");

      const domainCfg = uj.loadDomainConfig({ MAGPIE_STATIONS_FILE: overlayPath });
      expect(uj.classifyDomain("corp-gw", domainCfg)).toBe("corp");
      expect(uj.classifyDomain("corp-remote", domainCfg)).toBe("corp");
      expect(uj.matchesDomain("corp-remote", "corp", domainCfg)).toBe(true);
      expect(uj.matchesDomain("corp-remote", "relay", domainCfg)).toBe(false);
      expect(uj.classifyDomain("a6api", domainCfg)).toBe("a6api");
      expect(uj.classifyDomain("relay-one", domainCfg)).toBe("relay");

      // P1-2: lazy load domainConfig automatically when omitted
      const prevStationsFile = process.env.MAGPIE_STATIONS_FILE;
      try {
        process.env.MAGPIE_STATIONS_FILE = overlayPath;
        uj.clearUsageJsonlCaches();
        expect(uj.classifyDomain("corp-gw")).toBe("corp");
        expect(uj.classifyDomain("corp-remote")).toBe("corp");
        expect(uj.matchesDomain("corp-remote", "corp")).toBe(true);
        expect(uj.matchesDomain("corp-remote", "relay")).toBe(false);
        expect(uj.classifyDomain("a6api")).toBe("a6api");
        expect(uj.classifyDomain("relay-one")).toBe("relay");
      } finally {
        if (prevStationsFile === undefined) delete process.env.MAGPIE_STATIONS_FILE;
        else process.env.MAGPIE_STATIONS_FILE = prevStationsFile;
        uj.clearUsageJsonlCaches();
      }
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
