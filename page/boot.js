"use strict";
// External boot script (Magpie plugin page CSP `script-src <own>` forbids inline <script>).
(async () => {
  const DEFAULT_PORT = 3481;
  let port = DEFAULT_PORT;
  let theme = "";
  let service = "";

  try {
    const t = await window.magpie?.ready;
    if (t && typeof t.dark === "boolean") theme = t.dark ? "dark" : "light";
  } catch { /* standalone */ }
  try {
    const s = window.magpie?.service;
    if (typeof s === "string" && /^https?:\/\//.test(s)) service = s;
  } catch { /* desktop window */ }
  try {
    const o = await window.magpie?.options?.get?.();
    if (o && Number.isFinite(Number(o.port)) && Number(o.port) > 0) port = Number(o.port);
  } catch { /* default */ }

  const q = new URLSearchParams();
  if (theme) q.set("theme", theme);
  // 子页面由 service 代理托管，bridge.js 不在其路径下；把服务基址显式传过去。
  if (service) q.set("service", service);
  const qs = q.toString();
  const base = service ? service.replace(/\/$/, "") + "/app" : "http://127.0.0.1:" + port + "/app";
  const target = qs ? base + "?" + qs : base;

  setTimeout(() => {
    const said = document.getElementById("said");
    if (!said) return;
    said.textContent = "本地 A6API 路由服务未响应（127.0.0.1:" + port + "）";
    if (document.getElementById("boot-retry")) return;
    const btn = document.createElement("button");
    btn.id = "boot-retry";
    btn.type = "button";
    btn.textContent = "重试";
    btn.addEventListener("click", () => location.reload());
    said.parentNode.appendChild(btn);
  }, 5000);

  location.replace(target);
})();
