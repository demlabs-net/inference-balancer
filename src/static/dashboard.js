"use strict";
/* Inference Balancer dashboard: a gridstack board of widgets.
 *
 * The page owns the layout; the server stores it as opaque JSON in the shared
 * KV bucket, so every balancer opens the same boards. Data comes from three
 * endpoints: /api/dashboard (1 Hz fleet payload), /api/fleet/queue and
 * /api/fleet/requests (2 Hz, local + peer balancers). */

const $ = (sel) => document.querySelector(sel);

function esc(value) {
  return String(value ?? "").replace(/[&<>"']/g, (ch) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
  }[ch]));
}

function fmt(value, digits = 1) {
  return typeof value === "number" && Number.isFinite(value) ? value.toFixed(digits) : "—";
}

function pct(value) {
  return typeof value === "number" ? `${Math.round(value * 100)}%` : "—";
}

/// 1234567 -> "1.23M": token counters are large and nobody reads six digits.
function fmtNumber(value) {
  const n = Number(value);
  if (!Number.isFinite(n) || n === 0) return "0";
  if (n >= 1e9) return (n / 1e9).toFixed(2) + "G";
  if (n >= 1e6) return (n / 1e6).toFixed(2) + "M";
  if (n >= 1e4) return (n / 1e3).toFixed(1) + "K";
  return String(Math.round(n));
}

/// Token usage snapshots keyed by window: two usage widgets (today + month)
/// must not overwrite each other's payload.
const usageByWindow = new Map();

function clock(seconds) {
  if (!seconds) return "—";
  const date = new Date(seconds * 1000);
  const pad = (n) => String(n).padStart(2, "0");
  return `${pad(date.getHours())}:${pad(date.getMinutes())}:${pad(date.getSeconds())}`;
}

function flash(text, bad) {
  const box = $("#flash");
  box.textContent = text;
  box.className = "flash show" + (bad ? " bad" : "");
  clearTimeout(flash._timer);
  flash._timer = setTimeout(() => { box.className = "flash"; }, 2500);
}

const PALETTES = {
  auto: ["#38d9f5", "#a78bfa", "#3ee08f", "#ffc857", "#ff5b6e", "#7dd3fc", "#f472b6", "#facc15"],
  vivid: ["#ff2d95", "#00e5ff", "#7cff00", "#ffb300", "#8a2bff", "#00ffa3"],
  cool: ["#38d9f5", "#4aa8ff", "#7c8cff", "#a78bfa", "#5eead4", "#67e8f9"],
  warm: ["#ffc857", "#ff8a5b", "#ff5b6e", "#f472b6", "#facc15", "#fb7185"],
  mono: ["#d7e3f4", "#a8b7cc", "#7f93ac", "#5c6f8a", "#93a9c4", "#c3d2e6"],
};

function colorFor(name, palette) {
  const list = PALETTES[palette] || PALETTES.auto;
  let hash = 0;
  for (const ch of String(name)) hash = (hash * 31 + ch.charCodeAt(0)) >>> 0;
  return list[hash % list.length];
}

// ── state ───────────────────────────────────────────────────────────────
let data = null;
let fleetQueue = null;
let fleetRequests = null;
let fleetEngines = null;
let grid = null;
let dashName = "main";
let dashNames = [];
let dashStore = false;
let dashDefault = null;
let boardPinned = false;
const meta = new Map();   // widget id -> {type, settings}
const live = new Map();   // widget id -> {update(data), resize?}
const observers = new Map(); // widget id -> ResizeObserver
let saveTimer = null;
// A board is (re)built widget by widget; each `makeWidget` fires `change`, and
// a save that lands mid-build would persist a partial board. Since boards are
// shared, that would corrupt the layout for the whole fleet — the bug that
// flattened "main" once.
let loadingBoard = false;
let firstPaint = false;

// ── widgets ─────────────────────────────────────────────────────────────
const REGISTRY = {};

/// Columns a widget shows: `settings.columns` (array of keys) or all of them.
function visibleCols(all, settings) {
  const wanted = settings && Array.isArray(settings.columns) ? settings.columns : null;
  if (!wanted || !wanted.length) return all;
  const kept = all.filter((col) => wanted.includes(col.key));
  return kept.length ? kept : all;
}

/// One table renderer for every widget: each column knows its label, class and
/// how to render a row, so the settings modal can list the same columns.
function renderTable(all, settings, rows, emptyText) {
  const cols = visibleCols(all, settings);
  const head = cols.map((c) => `<th>${esc(c.label)}</th>`).join("");
  const body = rows.length
    ? rows.map((row) => `<tr>${cols.map((c) => `<td class="${c.cls || ""}">${c.render(row)}</td>`).join("")}</tr>`).join("")
    : `<tr><td colspan="${cols.length}" class="muted">${emptyText}</td></tr>`;
  return `<table><thead><tr>${head}</tr></thead><tbody>${body}</tbody></table>`;
}

/// A 0..1 bar: the visual weight a number alone does not carry.
function bar(value, max, extraClass) {
  const ratio = max > 0 ? Math.max(0, Math.min(1, value / max)) : 0;
  const cls = extraClass || (ratio >= 0.9 ? "bad" : ratio >= 0.6 ? "warn" : "");
  return `<div class="bar ${cls}"><i style="width:${(ratio * 100).toFixed(1)}%"></i></div>`;
}

function columnsSchema(all, extra) {
  return {
    key: "columns",
    label: "columns",
    type: "columns",
    options: all.map((c) => [c.key, c.label]),
    def: all.map((c) => c.key),
    ...(extra || {}),
  };
}

/// Client-facing model aliases (`auto-big`, `auto-medium`) are what the agents
/// ask for; the dashboard shows the backend's display label — the full model
/// name with its quantization. One model must read the same in every widget.
let modelLabels = new Map();
function rememberModels(models) {
  const next = new Map();
  for (const group of models || []) {
    if (!group || !group.label) continue;
    next.set(group.label, group.label);
    for (const name of group.models || []) next.set(name, group.label);
  }
  modelLabels = next;
}
function modelName(name) {
  return (name && modelLabels.get(name)) || name || "—";
}

REGISTRY.models = {
  title: "Models",
  size: { w: 12, h: 3 },
  describe: "one row per model: engines, throughput, slots, queue, context, cache hit",
  columns: [
    { key: "model", label: "model", render: (r) => `<b>${esc(r.label)}</b>` },
    { key: "engines", label: "engines", cls: "muted", render: (r) => esc((r.engines || []).join(", ") || "—") },
    { key: "tps", label: "tok/s", render: (r) => r.tps ? fmt(r.tps, 1) : (r.busy > 0 ? `<span class="loader"></span><span class="dots"><i></i><i></i><i></i></span>` : "—") },
    { key: "slots", label: "busy", render: (r) => `${r.busy ?? 0}/${r.capacity ?? 0} ${bar(r.busy ?? 0, r.capacity ?? 0)}` },
    { key: "queue", label: "queue", render: (r) => r.waiting ?? 0 },
    { key: "ctx", label: "ctx", cls: "muted", render: (r) => r.max_context ? Math.round(r.max_context / 1024) + "K" : "—" },
    { key: "hit", label: "hit", render: (r) => {
      if (!r.hit || r.hit.value == null) return "—";
      // "hit" means different things per engine: vLLM publishes lifetime
      // prefix-cache counters (they restart with the engine and climb back),
      // Strata publishes per-request expert-cache hit rates (last requests).
      const hint = r.hit.kind === "prefix"
        ? "prefix-кэш, за всё время с запуска движка (после рестарта растёт с нуля)"
        : r.hit.kind === "expert"
          ? "expert-кэш, среднее по последним 12 запросам"
          : "смешанный показатель кэша по узлам модели";
      return `<span class="${r.hit.value > 0.6 ? "ok" : r.hit.value > 0.2 ? "warnc" : ""}" title="${esc(hint)}">${pct(r.hit.value)}</span>`;
    } },
  ],
  schema() { return [columnsSchema(this.columns)]; },
  mount(body, settings) {
    const self = REGISTRY.models;
    return {
      update(d) {
        body.innerHTML = renderTable(self.columns, settings, d.models || [], "нет моделей");
      },
    };
  },
};

/// Bytes → "236G" / "1.2G": hardware numbers are huge and unreadable raw.
function fmtBytes(value) {
  const n = Number(value);
  if (!Number.isFinite(n) || n <= 0) return "—";
  if (n >= 1024 ** 4) return (n / 1024 ** 4).toFixed(1) + "T";
  if (n >= 1024 ** 3) return (n / 1024 ** 3).toFixed(0) + "G";
  if (n >= 1024 ** 2) return (n / 1024 ** 2).toFixed(0) + "M";
  return Math.round(n / 1024) + "K";
}

/// The same request must look the same on every widget: the queue lists it with
/// a colour chip and the routing lane is drawn in that colour. The hue is
/// derived from the request id, so no state has to be shared between widgets.
function requestColor(node, id) {
  // Balancer + request id: ids are per balancer ("proxy-4" exists on all three),
  // and two different requests must not share a colour.
  const text = `${node || ""}:${id || ""}`;
  // FNV-1a plus an avalanche step: sequential ids ("queue-2", "queue-3") must
  // land on distant hues, not on neighbouring ones that all read as orange.
  let hash = 2166136261;
  for (let i = 0; i < text.length; i += 1) {
    hash ^= text.charCodeAt(i);
    hash = Math.imul(hash, 16777619) >>> 0;
  }
  hash ^= hash >>> 13;
  hash = Math.imul(hash, 0x5bd1e995) >>> 0;
  hash ^= hash >>> 15;
  return `hsl(${hash % 360} 72% 60%)`;
}

function requestChip(node, id) {
  return `<i class="reqdot" style="background:${requestColor(node, id)}"></i>`;
}

function stateBadge(state) {
  if (state === "queued") return `<span class="pill">queued</span>`;
  if (state === "reading") return `<span class="warnc">prefill</span>`;
  if (state === "decoding") return `<span class="ok">decode</span>`;
  return `<span class="muted">${esc(state || "—")}</span>`;
}

/// A request that has been admitted but has no measured rate yet is in a stage,
/// not at "0.0 tok/s": prefill (reading the prompt), the first decode step, or
/// waiting for a slot. The widget shows that stage instead of a fake zero.
function stageWord(stage) {
  if (stage === "reading") return "prefill";
  if (stage === "generating") return "decode";
  if (stage === "queued") return "queued";
  return "busy";
}

function stageLoader(stage, label) {
  const word = label || stageWord(stage);
  const cls = stage === "reading" ? "prefill" : stage === "generating" ? "decode" : "queued";
  const color = cls === "prefill" ? "warnc" : cls === "decode" ? "ok" : "muted";
  // The dots sit inside the coloured span so they inherit the stage colour.
  return `<span class="loader ${cls}"></span><span class="${color}"> ${word}<span class="dots"><i></i><i></i><i></i></span></span>`;
}

/// Engine throughput for one engine block. Strata 0.1.70 reports a null
/// aggregate while a fresh prefill resets its window (`state: "reading"`), yet
/// the decoding slots still publish their own rates: the sum is then the honest
/// reading. An engine-published aggregate wins whenever it is positive, so a
/// vLLM node (which has no per-slot rows) is unaffected.
function liveTokS(live) {
  const own = live && typeof live.tok_s === "number" && Number.isFinite(live.tok_s) ? live.tok_s : null;
  if (own != null && own > 0) return own;
  let sum = 0;
  for (const slot of (live && live.slots) || []) {
    if (typeof slot.tok_s === "number" && Number.isFinite(slot.tok_s)) sum += slot.tok_s;
  }
  if (sum > 0) return sum;
  return own;
}

/// One shape for local telemetry and for the fleet rows, so a card renders the
/// same whether it came from `/api/dashboard` or `/api/fleet/engines`.
function flatEngine(name, e, node) {
  const metrics = e.metrics || {};
  const hw = metrics.hardware || {};
  const vllm = metrics.vllm || {};
  const live = metrics.live || {};
  const gpu0 = (hw.gpus || [])[0] || {};
  // The Mac sidecar reports GiB under memory/swap; Linux sidecars report bytes.
  const gib = 1024 ** 3;
  const mem = hw.memory || {};
  const swapInfo = hw.swap || {};
  const cpu = typeof hw.cpu === "number"
    ? hw.cpu
    : typeof (hw.load || {}).load1_norm === "number"
      ? hw.load.load1_norm * 100
      : (typeof e.cpu === "number" ? e.cpu : null);
  const num = (...values) => {
    for (const value of values) if (typeof value === "number" && Number.isFinite(value)) return value;
    return null;
  };
  const queries = num(vllm.prefix_cache_queries);
  const hits = num(vllm.prefix_cache_hits);
  const busyNow = num(e.busy_max, e.busy) || 0;
  return {
    name: name || e.name,
    node: node || null,
    up: e.up === true,
    enabled: e.enabled !== false,
    draining: e.draining === true,
    cloud: e.cloud === true,
    model: e.model || null,
    engine: e.engine || null,
    label: e.label || null,
    busy: num(e.busy) || 0,
    gate_slots: num(e.gate_slots) || 0,
    queued: num(e.queued) || 0,
    waiting: num(e.waiting) || 0,
    tok_s: liveTokS(live) ?? num(e.tok_s),
    // An engine without per-request telemetry (MTPLX) reports `idle` even
    // while it serves: the proxy's own rows then say whether it prefills or
    // decodes. An engine-reported stage wins whenever it is not idle.
    stage: live.state && live.state !== "idle"
      ? live.state
      : (e.stage && e.stage !== "idle"
        ? e.stage
        : (live.requests || e.live || []).length
          ? ((live.requests || e.live || []).some((r) => r.state === "reading") ? "reading" : "generating")
          // A slot is reserved but the engine has not sent response headers
          // yet (MTPLX buffers them until its first token): the request can
          // only be reading its prompt, so "prefill" is the honest stage.
          : (busyNow > 0 ? "reading" : null)),
    live_count: (live.requests || e.live || []).length,
    live: live.requests || e.live || [],
    // Rows the engine itself reports that this balancer never proxied: a peer
    // balancer's request (it draws its own lane there) or a direct call.
    engine_only: num(live.engine_only, e.engine_only) || 0,
    kv: num(vllm.kv_cache_usage, e.kv),
    cache: queries && queries > 0 && hits != null ? hits / queries : num(e.cache),
    cpu,
    ram_used: num(hw.ram_used, e.ram_used, mem.used_gib != null ? mem.used_gib * gib : null),
    ram_total: num(hw.ram_total, e.ram_total, mem.total_gib != null ? mem.total_gib * gib : null),
    swap_used: num(hw.swap_used, e.swap_used, swapInfo.used_gib != null ? swapInfo.used_gib * gib : null),
    swap_total: num(hw.swap_total, e.swap_total, swapInfo.total_gib != null ? swapInfo.total_gib * gib : null),
    gpu_util: num(hw.gpu_util, gpu0.util, e.gpu_util),
    gpu_temp: num(hw.gpu_temp, gpu0.temp, e.gpu_temp),
    gpu_power: num(hw.gpu_power, gpu0.power, e.gpu_power),
    vram_used: num(hw.gpu_mem_used, gpu0.mem_used, e.gpu_mem_used),
    vram_total: num(hw.gpu_mem_total, gpu0.mem_total, e.gpu_mem_total),
    error: e.error || null,
  };
}

/// The fleet view must not repeat an engine per balancer: every balancer holds
/// the same roster (the store is shared), so the same four engines showed up
/// three times. Merge rows per engine, summing what each balancer keeps
/// separately (its own slot reservations and queue) and taking the largest
/// engine-level reading (throughput, KV, hardware) — that is the same number on
/// every balancer.
function mergeEngines(rows, localNode) {
  // A request is served by one balancer, but engine-side telemetry can show the
  // same in-flight row on every balancer: de-duplicate by id when merging lanes.
  const liveKey = (r) => r.id || [r.state, r.started_at || r.at, r.prompt_tokens, r.user || r.ip].join("|");
  // Engines without their own per-request telemetry (MTPLX) derive the stage
  // from the proxy rows, so the stage differs per balancer: an active stage on
  // any balancer must win over another balancer's idle.
  const stageRank = (s) => (s === "generating" ? 3 : s === "reading" ? 2 : s === "idle" ? 1 : 0);
  const byName = new Map();
  for (const row of rows) {
    const current = byName.get(row.name);
    if (!current) {
      const live = (row.live || []).map((r) => ({ ...r, node: row.node || "" }));
      byName.set(row.name, {
        ...row,
        live,
        live_count: live.length,
        busy_max: row.busy || 0,
        engine_only: row.engine_only || 0,
        nodes: row.node ? [row.node] : [],
        local_node: localNode || null,
        _liveKeys: new Set(live.map(liveKey)),
      });
      continue;
    }
    if (row.node && !current.nodes.includes(row.node)) current.nodes.push(row.node);
    current.busy += row.busy;
    current.busy_max = Math.max(current.busy_max || 0, row.busy || 0);
    if (stageRank(row.stage) > stageRank(current.stage)) current.stage = row.stage;
    current.queued += row.queued;
    current.waiting += row.waiting;
    for (const request of row.live || []) {
      const key = liveKey(request);
      if (current._liveKeys.has(key)) continue;
      current._liveKeys.add(key);
      // Remember which balancer reported the request: its colour key is
      // `node:request_id`, the same one the queue chip uses.
      current.live.push({ ...request, node: row.node || "" });
    }
    current.live_count = Math.max(current.live_count, current.live.length);
    // Each balancer reports the rows it did NOT proxy; the same foreign request
    // is seen by every balancer, so take the largest count, not the sum.
    current.engine_only = Math.max(current.engine_only || 0, row.engine_only || 0);
    current.tok_s = Math.max(current.tok_s || 0, row.tok_s || 0);
    current.gate_slots = Math.max(current.gate_slots || 0, row.gate_slots || 0);
    for (const key of ["kv", "cache", "cpu", "gpu_util", "gpu_temp", "gpu_power",
                       "ram_used", "ram_total", "swap_used", "swap_total", "vram_used", "vram_total"]) {
      if (row[key] != null) current[key] = current[key] == null ? row[key] : Math.max(current[key], row[key]);
    }
    current.up = current.up || row.up;
    current.enabled = current.enabled || row.enabled;
    current.draining = current.draining || row.draining;
    if (!current.error && row.error) current.error = row.error;
  }
  const out = Array.from(byName.values());
  for (const row of out) delete row._liveKeys;
  return out;
}

REGISTRY.engines = {
  title: "Engines",
  size: { w: 7, h: 7 },
  describe: "engine cards: slots, KV, throughput and hardware — cpu, ram, swap, gpu, vram",
  schema() {
    return [
      { key: "source", label: "source", type: "select", options: ["local", "all"], def: "local" },
      { key: "limit", label: "max cards", type: "number", def: 10 },
      { key: "history", label: "sparkline samples", type: "number", def: 40 },
      { key: "compact", label: "compact cards", type: "select", options: ["auto", "no", "yes"], def: "auto" },
    ];
  },
  mount(body, settings) {
    const source = settings.source || "local";
    // A fleet view lists a dozen engines: default to the compact card there so
    // the widget does not turn into a two-screen scroll.
    const compactChoice = settings.compact || "auto";
    const compact = compactChoice === "auto" ? source === "all" : compactChoice === "yes";
    const limit = Math.max(1, Math.min(64, Number(settings.limit) || 16));
    const capacity = Math.max(10, Math.min(200, Number(settings.history) || 40));
    const history = new Map();

    const spark = (name, value) => {
      const series = history.get(name) || [];
      series.push(value);
      while (series.length > capacity) series.shift();
      history.set(name, series);
      const peak = Math.max(1, ...series);
      return `<div class="spark">${series.map((v) => `<i style="height:${Math.max(1, Math.round((v / peak) * 16))}px"></i>`).join("")}</div>`;
    };

    const card = (e) => {
      const badge = !e.enabled ? "disabled" : e.draining ? "drain" : e.up ? "up" : "down";
      const tokS = e.tok_s || 0;
      const slots = e.gate_slots || 0;
      const inflight = (e.busy_max ?? e.busy) || 0;
      // An engine can be working with no measured rate yet (prefill, first
      // decode step, or traffic this balancer did not proxy). The stage is the
      // honest reading then — a "0.0" would say "idle" and be wrong.
      const pending = tokS <= 0 && (e.live_count > 0 || inflight > 0);
      const stage = e.stage === "reading" ? "prefill" : e.stage === "generating" || e.live_count > 0 ? "generate" : "idle";
      const tempCls = e.gpu_temp == null ? "" : e.gpu_temp >= 80 ? "bad" : e.gpu_temp >= 65 ? "warnc" : "ok";
      const ramRatio = e.ram_total ? e.ram_used / e.ram_total : null;
      const swapRatio = e.swap_total ? e.swap_used / e.swap_total : null;
      const vramRatio = e.vram_total ? e.vram_used / e.vram_total : null;
      const row = (label, value, ratio, cls) => `<div><span class="k">${label}</span> ${value}${ratio == null ? "" : bar(ratio, 1, cls)}</div>`;
      return `<div class="card">
        <div class="row"><span class="name">${esc(e.name)}</span>
          <span class="pill ${badge}">${badge}</span>
          ${e.cloud ? '<span class="pill">cloud</span>' : ""}
          <span class="muted" style="margin-left:auto">${esc(e.label || e.model || "—")}</span></div>
        ${e.nodes && e.nodes.length ? `<div class="muted" style="margin:1px 0 3px">served by ${e.nodes
          .map((n) => (n === e.local_node ? `<b>${esc(n)}</b>` : esc(n))).join(" · ")}</div>` : ""}
        ${compact ? "" : `<div class="muted" style="margin:2px 0 4px">${esc(e.engine || "—")}${e.label ? " · " + esc(e.label) : ""}</div>`}
        <div class="kv" style="margin-top:2px">
          ${row("slots", `${e.nodes && e.nodes.length > 1 ? (e.busy_max || 0) : e.busy}/${slots}${e.nodes && e.nodes.length > 1 ? ` <span class="muted">· ${e.busy_max || 0} in flight</span>` : ""}`, slots ? (e.nodes && e.nodes.length > 1 ? (e.busy_max || 0) : e.busy) / slots : null, (e.busy_max || e.busy) >= slots && slots > 0 ? "bad" : "")}
          <div><span class="k">live tok/s</span> <b>${tokS > 0 ? fmt(tokS, 1) : (pending ? stageLoader(e.stage) : "—")}</b>${compact ? "" : spark(e.node + "/" + e.name, tokS)}</div>
          ${e.kv == null ? "" : row("kv", pct(e.kv), e.kv, e.kv >= 0.9 ? "bad" : e.kv >= 0.7 ? "warn" : "")}
          <div><span class="k">queue</span> ${e.queued}${e.waiting ? ` · wait ${e.waiting}` : ""}</div>
          ${e.engine_only > 0 ? `<div><span class="k">вне балансера</span> ${e.engine_only} <span class="muted" title="движок видит запросы, которых не проксировал этот балансер: трафик другого балансера или прямой вызов мимо гейта">ⓘ</span></div>` : ""}
          ${compact ? "" : `<div><span class="k">stage</span> <span class="${stage === "prefill" ? "warnc" : stage === "generate" ? "ok" : "muted"}">${stage}</span> (${e.live_count})</div>`}
          ${e.cpu == null ? "" : row("cpu", `${Math.round(e.cpu)}%`, e.cpu / 100, e.cpu >= 90 ? "bad" : e.cpu >= 70 ? "warn" : "")}
          ${e.ram_total ? row("ram", `${fmtBytes(e.ram_used)}/${fmtBytes(e.ram_total)}`, ramRatio, ramRatio >= 0.92 ? "bad" : ramRatio >= 0.8 ? "warn" : "") : ""}
          ${e.swap_total ? row("swap", `${fmtBytes(e.swap_used)}/${fmtBytes(e.swap_total)}`, swapRatio, swapRatio >= 0.5 ? "warn" : "") : ""}
          ${e.gpu_util == null && e.vram_total == null ? "" : `<div><span class="k">gpu</span> ${e.gpu_util == null ? "—" : Math.round(e.gpu_util) + "%"}${e.vram_total ? ` · vram ${fmtBytes(e.vram_used)}/${fmtBytes(e.vram_total)}` : ""} <span class="${tempCls}">${e.gpu_temp == null ? "" : Math.round(e.gpu_temp) + "°"}</span>${e.gpu_power == null ? "" : " · " + Math.round(e.gpu_power) + "W"}</div>`}
          ${e.vram_total ? bar(vramRatio, 1, vramRatio >= 0.95 ? "bad" : vramRatio >= 0.85 ? "warn" : "") : ""}
          ${e.cache == null ? "" : `<div><span class="k">cache</span> <span class="${e.cache > 0.6 ? "ok" : e.cache > 0.2 ? "warnc" : ""}">${pct(e.cache)}</span></div>`}
        </div>
        ${e.error ? `<div class="bad" style="margin-top:4px">${esc(String(e.error).slice(0, 90))}</div>` : ""}
      </div>`;
    };

    return {
      update(d) {
        let rows;
        if (source === "all") {
          const fleet = fleetEngineRows();
          if (!fleet) {
            body.innerHTML = `<div class="muted">флот недоступен</div>`;
            return;
          }
          // Every balancer reports the same roster: one card per engine, with the
          // balanceers that serve it listed on the card.
          const flat = fleet.map((e) => flatEngine(e.name, e, e.node));
          rows = mergeEngines(flat, fleetEngines && fleetEngines.node).slice(0, limit);
        } else {
          rows = Object.entries(d.engines || {}).map(([name, e]) => flatEngine(name, e, null));
        }
        if (!rows.length) {
          body.innerHTML = `<div class="muted">нет узлов</div>`;
          return;
        }
        body.innerHTML = rows.map(card).join("");
      },
    };
  },
};

REGISTRY.chart = {
  title: "Chart",
  size: { w: 6, h: 4 },
  describe: "a time series per engine: metric, palette, fixed or automatic scale, area fill",
  schema() {
    return [
      { key: "metric", label: "metric", type: "select", options: ["tps", "queue", "busy", "temp", "cpu", "mem"], def: "tps" },
      { key: "limit", label: "samples", type: "number", def: 120 },
      { key: "palette", label: "palette", type: "select", options: ["auto", "vivid", "cool", "warm", "mono"], def: "auto" },
      { key: "scale", label: "scale", type: "select", options: ["auto", "fixed"], def: "auto" },
      { key: "max", label: "scale max (fixed)", type: "number", def: 0 },
      { key: "fill", label: "area fill", type: "select", options: ["on", "off"], def: "on" },
      { key: "legend", label: "legend", type: "select", options: ["on", "off"], def: "on" },
    ];
  },
  mount(body, settings) {
    const metric = settings.metric || "tps";
    const capacity = Math.max(20, Math.min(600, Number(settings.limit) || 120));
    const history = new Map();
    body.innerHTML = `<canvas height="120"></canvas><div class="legend" style="margin-top:4px"></div>`;
    const canvas = body.querySelector("canvas");
    const legend = body.querySelector(".legend");

    const sample = (d) => {
      const points = new Map();
      for (const [name, e] of Object.entries(d.engines || {})) {
        // One normalisation (flatEngine) for every widget: the Mac sidecar's
        // GiB-shaped memory block and Strata's null tok_s must read the same
        // here as on the engine card.
        const fe = flatEngine(name, e, null);
        let value = 0;
        if (metric === "tps") value = fe.tok_s || 0;
        else if (metric === "queue") value = fe.queued || 0;
        else if (metric === "busy") value = fe.busy || 0;
        else if (metric === "temp") value = fe.gpu_temp || 0;
        else if (metric === "cpu") value = fe.cpu || 0;
        else if (metric === "mem") value = fe.ram_used || 0;
        points.set(name, value);
      }
      return points;
    };

    const draw = () => {
      const dpr = window.devicePixelRatio || 1;
      /* clientWidth/clientHeight include the body padding — subtract it so the
         canvas never spills and the widget body keeps scrollbar-free */
      const style = getComputedStyle(body);
      const padX = parseFloat(style.paddingLeft) + parseFloat(style.paddingRight);
      const padY = parseFloat(style.paddingTop) + parseFloat(style.paddingBottom);
      const width = Math.max(80, Math.floor(body.clientWidth - padX - 6));
      const height = Math.max(60, Math.floor(body.clientHeight - padY - 34));
      canvas.width = Math.round(width * dpr);
      canvas.height = Math.round(height * dpr);
      canvas.style.width = `${width}px`;
      canvas.style.height = `${height}px`;
      const ctx = canvas.getContext("2d");
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
      ctx.clearRect(0, 0, width, height);
      let peak = 1;
      for (const series of history.values()) for (const value of series) peak = Math.max(peak, value);
      const fixed = settings.scale === "fixed" ? Number(settings.max) || 0 : 0;
      const max = fixed > 0 ? fixed : peak;
      // grid
      ctx.strokeStyle = "rgba(29,42,61,.8)";
      ctx.beginPath();
      for (let i = 0; i <= 3; i++) {
        const y = (height / 3) * i + 0.5;
        ctx.moveTo(0, y);
        ctx.lineTo(width, y);
      }
      ctx.stroke();
      for (const [name, series] of history) {
        const color = colorFor(name, settings.palette || "auto");
        // Right-aligned: a fresh board would otherwise draw a short line in
        // the left corner, and the newest sample must always touch the edge.
        const step = width / Math.max(1, capacity - 1);
        const offset = width - (series.length - 1) * step;
        const point = (value, index) => {
          const x = offset + index * step;
          const y = height - (Math.min(value, max) / max) * (height - 6) - 3;
          return [x, y];
        };
        if (settings.fill !== "off") {
          const gradient = ctx.createLinearGradient(0, 0, 0, height);
          gradient.addColorStop(0, color + "55");
          gradient.addColorStop(1, color + "00");
          ctx.fillStyle = gradient;
          ctx.beginPath();
          series.forEach((value, index) => {
            const [x, y] = point(value, index);
            if (index === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
          });
          const [lastX] = point(series[series.length - 1] || 0, series.length - 1);
          ctx.lineTo(lastX, height);
          ctx.lineTo(offset, height);
          ctx.closePath();
          ctx.fill();
        }
        ctx.strokeStyle = color;
        ctx.lineWidth = 1.6;
        ctx.beginPath();
        series.forEach((value, index) => {
          const [x, y] = point(value, index);
          if (index === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
        });
        ctx.stroke();
      }
      ctx.fillStyle = "rgba(127,147,172,.9)";
      ctx.font = "10px ui-sans-serif, system-ui";
      ctx.fillText(`${metric} · max ${max.toFixed(max >= 10 ? 0 : 1)}${fixed ? " (fixed)" : ""}`, 4, 11);
      if (settings.legend !== "off") {
        legend.innerHTML = Array.from(history.keys())
          .map((name) => `<span><i style="background:${colorFor(name, settings.palette || "auto")}"></i>${esc(name)}</span>`)
          .join("");
      } else {
        legend.innerHTML = "";
      }
    };

    return {
      update(d) {
        // A backend removed from the roster must not keep a dead flat line in
        // the legend forever.
        for (const name of Array.from(history.keys())) {
          if (!Object.prototype.hasOwnProperty.call(d.engines || {}, name)) history.delete(name);
        }
        for (const [name, value] of sample(d)) {
          const series = history.get(name) || [];
          series.push(value);
          while (series.length > capacity) series.shift();
          history.set(name, series);
        }
        draw();
      },
      resize: draw,
    };
  },
};

REGISTRY.queue = {
  title: "Queue",
  size: { w: 7, h: 5 },
  describe: "current requests: who waits for a slot (queued) and what is already running — the colours match the routing lanes",
  columns: [
    { key: "chip", label: "", render: (r) => requestChip(r.node, r.request_id) },
    { key: "state", label: "state", render: (r) => stateBadge(r.state) },
    { key: "client", label: "client", cls: "muted", render: (r) => esc(r.client) },
    { key: "model", label: "model", cls: "muted", render: (r) => esc(modelName(r.model)) },
    { key: "engine", label: "engine", render: (r) => esc(r.engine || "—") },
    { key: "waited", label: "s", render: (r) => fmt(r.elapsed_s, 0) },
    { key: "tps", label: "tok/s", render: (r) => (r.state === "queued"
      ? "—"
      : (typeof r.tok_s === "number" && r.tok_s > 0
        ? fmt(r.tok_s, 1)
        : `<span class="loader ${r.state === "decoding" ? "decode" : "prefill"}"></span>`)) },
    { key: "node", label: "balancer", cls: "muted", render: (r) => esc(r.node || "—") },
  ],
  schema() {
    return [
      { key: "source", label: "source", type: "select", options: ["local", "all"], def: "local" },
      { key: "limit", label: "rows", type: "number", def: 14 },
      columnsSchema(this.columns),
    ];
  },
  mount(body, settings) {
    const source = settings.source || "local";
    const limit = Math.max(3, Math.min(80, Number(settings.limit) || 14));
    const self = REGISTRY.queue;
    const decorate = (row, node) => ({
      ...row,
      node,
      client: row.user || row.ip || "anonymous",
      model: row.model || "—",
    });
    return {
      update() {
        // `/api/fleet/queue` carries every balancer's own live snapshot (self and
        // peers), so one payload feeds both modes.
        const waiting = [];
        const running = [];
        let queuedTotal = 0;
        let runningTotal = 0;
        const collect = (live, node) => {
          if (!live) return;
          const counts = live.counts || {};
          // Server counts, not row lengths: a peer caps its list at 200 rows.
          queuedTotal += typeof counts.waiting === "number" ? counts.waiting : (live.waiting || []).length;
          runningTotal += typeof counts.running === "number" ? counts.running : (live.running || []).length;
          for (const row of live.waiting || []) waiting.push(decorate(row, node));
          for (const row of live.running || []) running.push(decorate(row, node));
        };
        const own = (fleetQueue && fleetQueue.self) || null;
        if (own) {
          collect(own.live, own.node);
          if (source === "all") {
            for (const peer of fleetQueue.peers || []) collect(peer.live, peer.node || peer.url);
          }
        }
        if (!own) {
          body.innerHTML = `<div class="muted">загружаю очередь…</div>`;
          return;
        }
        waiting.sort((a, b) => (b.elapsed_s || 0) - (a.elapsed_s || 0));
        running.sort((a, b) => (b.elapsed_s || 0) - (a.elapsed_s || 0));
        // Serving rows first: with a deep queue the `limit` would otherwise cut
        // exactly the requests the user wants to see moving.
        const rows = running.concat(waiting).slice(0, limit);
        const head = `<div class="row" style="margin-bottom:4px">
            <span class="pill">queued ${queuedTotal}</span>
            <span class="muted">·</span><span class="ok">running ${runningTotal}</span>
            <span class="muted">·</span><span class="muted">цвет = запрос (те же цвета в Routing)</span>
          </div>`;
        body.innerHTML = head + renderTable(self.columns, settings, rows, "очередь пуста: все запросы сразу получили слот");
      },
    };
  },
};

REGISTRY.live = {
  title: "Live requests",
  size: { w: 6, h: 4 },
  describe: "requests in flight right now, with the client behind each one",
  columns: [
    { key: "chip", label: "", render: (r) => requestChip(r.node, r.request_id) },
    { key: "engine", label: "engine", render: (r) => `<b>${esc(r.engine)}</b>` },
    { key: "client", label: "client", cls: "muted", render: (r) => esc(r.client) },
    { key: "model", label: "model", cls: "muted", render: (r) => esc(modelName(r.model)) },
    { key: "stage", label: "stage", render: (r) => `<span class="${r.stage === "reading" ? "warnc" : "ok"}">${r.stage === "reading" ? "prefill" : "decode"}</span>` },
    { key: "prompt", label: "prompt", render: (r) => r.prompt ?? "—" },
    { key: "gen", label: "gen", render: (r) => r.generated ?? "—" },
    { key: "tps", label: "tok/s", render: (r) => (typeof r.tok_s === "number" && r.tok_s > 0
      ? fmt(r.tok_s, 1)
      : `<span class="loader ${r.stage === "reading" ? "prefill" : "decode"}"></span>`) },
    { key: "s", label: "s", cls: "muted", render: (r) => fmt(r.elapsed_s, 0) },
  ],
  schema() {
    return [
      { key: "limit", label: "rows", type: "number", def: 12 },
      columnsSchema(this.columns),
    ];
  },
  mount(body, settings) {
    const limit = Math.max(3, Math.min(50, Number(settings.limit) || 12));
    const self = REGISTRY.live;
    return {
      update(d) {
        const rows = [];
        for (const [name, e] of Object.entries(d.engines || {})) {
          const liveInfo = (e.metrics && e.metrics.live) || {};
          for (const request of (liveInfo.requests || [])) {
            rows.push({
              request_id: request.request_id,
              node: (d.health && d.health.node) || request.node || "",
              engine: name, model: request.model || "—",
              client: request.user || request.ip || "—",
              stage: request.state || "reading",
              prompt: request.prompt_tokens, generated: request.generated,
              tok_s: request.tok_s, elapsed_s: request.elapsed_s,
            });
          }
        }
        rows.sort((a, b) => (b.elapsed_s || 0) - (a.elapsed_s || 0));
        body.innerHTML = renderTable(self.columns, settings, rows.slice(0, limit), "нет активных запросов");
      },
    };
  },
};

/// Sidecars do not share one record schema: Strata/Infernix write `time`
/// (epoch seconds) and `output_tokens`, the Mac MTPLX sidecar writes `ts`
/// (ISO local time) and `completion_tokens`. The history table speaks one
/// language, so map the alternatives here instead of letting a column read "—".
function requestTime(row) {
  if (typeof row.time === "number" && Number.isFinite(row.time)) return row.time;
  if (typeof row.ts === "string") {
    const ms = Date.parse(row.ts);
    if (Number.isFinite(ms)) return ms / 1000;
  }
  return null;
}

REGISTRY.requests = {
  title: "Request history",
  size: { w: 8, h: 5 },
  describe: "finished requests with identity, tokens and speed (local or the whole fleet)",
  columns: [
    { key: "time", label: "time", render: (r) => clock(r.at) },
    { key: "node", label: "node", cls: "muted", render: (r) => esc(r.node || "—") },
    { key: "engine", label: "engine", render: (r) => esc(r.engine) },
    { key: "ip", label: "ip", cls: "muted", render: (r) => esc(r.ip || "—") },
    { key: "user", label: "user", cls: "muted", render: (r) => `<span title="${esc(r.hint || "")}">${esc(r.user || r.hint || "—")}</span>` },
    { key: "prompt", label: "prompt", render: (r) => r.prompt ?? "—" },
    { key: "out", label: "out", render: (r) => r.out ?? "—" },
    { key: "tps", label: "tok/s", render: (r) => fmt(r.tps, 1) },
    { key: "finish", label: "finish", render: (r) => `<span class="${String(r.finish || "").startsWith("HTTP 5") ? "bad" : String(r.finish || "").startsWith("HTTP 4") ? "warnc" : "muted"}">${esc(r.finish || "—")}</span>` },
  ],
  schema() {
    return [
      { key: "source", label: "source", type: "select", options: ["local", "all"], def: "local" },
      { key: "limit", label: "rows", type: "number", def: 20 },
      columnsSchema(this.columns),
    ];
  },
  mount(body, settings) {
    const source = settings.source || "local";
    const limit = Math.max(5, Math.min(100, Number(settings.limit) || 20));
    const self = REGISTRY.requests;

    const identityFor = (recent, backend, at) => {
      let best = null;
      let bestDelta = Infinity;
      for (const row of recent) {
        if (row.backend !== backend) continue;
        const delta = Math.abs((row.at || 0) - (at || 0));
        if (delta < bestDelta && delta <= 5) { best = row; bestDelta = delta; }
      }
      return best;
    };

    // Engine-side request history and the balancer's own log describe the same
    // request twice: merge them by backend+time so the table shows one row
    // (identity from the log, engine numbers and finish reason from telemetry).
    const localRows = (d) => {
      const rows = [];
      const recent = d.recent || [];
      const consumed = new Set();
      for (const [name, e] of Object.entries(d.engines || {})) {
        for (const r of ((e.metrics && e.metrics.requests) || [])) {
          const at = requestTime(r);
          const ident = identityFor(recent, name, at);
          if (ident) consumed.add(ident);
          rows.push({
            at, node: null, engine: name, model: e.label || e.model || "—",
            ip: ident && ident.client_ip, user: ident && ident.user, hint: ident && ident.token_hint,
            prompt: r.prompt_tokens ?? r.prompt_total,
            out: r.output_tokens ?? r.completion_tokens,
            tps: r.decode_tok_s ?? r.tok_s,
            finish: r.finish ?? r.finish_reason,
          });
        }
      }
      for (const r of recent) {
        if (consumed.has(r)) continue;
        const path = (r.path || "").split("?")[0];
        if (path !== "/v1/chat/completions" && path !== "/v1/messages") continue;
        rows.push({
          at: r.at, node: null, engine: r.backend, model: r.model || "—",
          ip: r.client_ip, user: r.user, hint: r.token_hint,
          prompt: r.prompt_tokens, out: r.output_tokens, tps: r.decode_tok_s,
          finish: r.finish || (r.status ? `HTTP ${r.status}` : "—"),
        });
      }
      return rows;
    };

    return {
      update(d) {
        let rows = [];
        if (source === "all" && fleetRequests) {
          const collect = (payload, node) => {
            for (const r of (payload.recent || [])) {
              const path = (r.path || "").split("?")[0];
              if (path !== "/v1/chat/completions" && path !== "/v1/messages") continue;
              rows.push({
                at: r.at, node, engine: r.backend, model: r.model || "—",
                ip: r.client_ip, user: r.user, hint: r.token_hint,
                prompt: r.prompt_tokens, out: r.output_tokens, tps: r.decode_tok_s,
                finish: r.finish || (r.status ? `HTTP ${r.status}` : "—"),
              });
            }
          };
          const own = fleetRequests.self || {};
          collect(own, `${own.node || "—"} · this`);
          for (const peer of fleetRequests.peers || []) collect(peer, peer.node || peer.url || "—");
        } else {
          rows = localRows(d);
        }
        rows.sort((a, b) => (b.at || 0) - (a.at || 0));
        body.innerHTML = renderTable(self.columns, settings, rows.slice(0, limit), "нет запросов");
      },
    };
  },
};

REGISTRY.log = {
  title: "Balancer log",
  size: { w: 5, h: 5 },
  describe: "every request the proxy handled, with status colouring",
  columns: [
    { key: "time", label: "time", render: (r) => clock(r.at) },
    { key: "engine", label: "engine", render: (r) => esc(r.backend || "—") },
    { key: "path", label: "path", cls: "muted", render: (r) => esc(r.path || "—") },
    { key: "status", label: "status", render: (r) => {
      const status = r.status || 0;
      const cls = status >= 500 ? "bad" : status >= 400 ? "warnc" : status >= 200 ? "ok" : "muted";
      return `<span class="${cls}">${r.status ?? "—"}</span>`;
    } },
    { key: "ms", label: "ms", cls: "muted", render: (r) => r.ms ?? "—" },
  ],
  schema() {
    return [
      { key: "limit", label: "rows", type: "number", def: 20 },
      columnsSchema(this.columns),
    ];
  },
  mount(body, settings) {
    const limit = Math.max(5, Math.min(100, Number(settings.limit) || 20));
    const self = REGISTRY.log;
    return {
      update(d) {
        body.innerHTML = renderTable(self.columns, settings, (d.recent || []).slice(0, limit), "пусто");
      },
    };
  },
};

REGISTRY.cloud = {
  title: "Cloud endpoints",
  size: { w: 4, h: 3 },
  describe: "upstream providers outside this fleet: state, models, latency",
  columns: [
    { key: "node", label: "node", render: (r) => `<b>${esc(r.node)}</b>` },
    { key: "state", label: "state", render: (r) => `<span class="${r.up ? "ok" : "bad"}">${r.up ? "up" : "down"}</span>` },
    { key: "models", label: "models", cls: "muted", render: (r) => esc((r.models || []).slice(0, 3).join(", ") || "—") },
    { key: "tps", label: "tok/s", render: (r) => fmt(r.tps, 1) },
  ],
  schema() {
    return [columnsSchema(this.columns)];
  },
  mount(body, settings) {
    const self = REGISTRY.cloud;
    return {
      update(d) {
        const rows = Object.entries(d.engines || {})
          .filter(([, e]) => e.cloud)
          .map(([name, e]) => ({ node: name, up: e.up, models: e.models || [], tps: liveTokS((e.metrics || {}).live || {}) }));
        body.innerHTML = renderTable(self.columns, settings, rows, "облачных точек нет");
      },
    };
  },
};

REGISTRY.usage = {
  title: "Token usage",
  size: { w: 6, h: 5 },
  describe: "spent tokens per user/key for a window (today or the month), with shares",
  columns: [
    { key: "user", label: "user", render: (r) => `<b>${esc(r.user || "— unassigned —")}</b>` },
    { key: "hint", label: "token", cls: "muted", render: (r) => (r.tokens_count
      ? `${r.tokens_count} token(s)`
      : `<code>${esc(r.hint || r.token_id)}</code>`) },
    { key: "requests", label: "req", render: (r) => r.requests ?? 0 },
    { key: "prompt", label: "prompt", render: (r) => fmtNumber(r.prompt) },
    { key: "completion", label: "out", render: (r) => fmtNumber(r.completion) },
    { key: "tokens", label: "tokens", render: (r) => `<b>${fmtNumber(r.tokens)}</b> ${bar(r.tokens, r.peak || 1)}` },
    { key: "share", label: "share", cls: "muted", render: (r) => (r.share == null ? "—" : pct(r.share)) },
  ],
  schema() {
    return [
      { key: "window", label: "window", type: "select", options: ["today", "month"], def: "today" },
      // By user, or by token (one row per key).
      { key: "group", label: "group by", type: "select", options: ["user", "token"], def: "user" },
      { key: "limit", label: "rows", type: "number", def: 12 },
      columnsSchema(this.columns),
    ];
  },
  mount(body, settings) {
    const window = settings.window || "today";
    const groupBy = settings.group || "user";
    const limit = Math.max(3, Math.min(50, Number(settings.limit) || 12));
    const self = REGISTRY.usage;
    return {
      update(d) {
        // pollUsage keeps one payload per window; the widget only renders.
        const payload = usageByWindow.get(window) || null;
        if (!payload) {
          body.innerHTML = `<div class="muted">загружаю расход токенов…</div>`;
          return;
        }
        if (payload.store === false) {
          body.innerHTML = `<div class="muted">${esc(payload.message || "нет общего стора")}</div>`;
          return;
        }
        let all = payload.rows || [];
        const total = payload.total || {};
        if (groupBy === "user") {
          // One row per user: sum every key they own.
          const byUser = new Map();
          for (const row of all) {
            const key = row.user || "";
            const acc = byUser.get(key) || {
              user: row.user || null, requests: 0, prompt: 0, completion: 0, tokens: 0, tokens_count: 0,
            };
            acc.requests += row.requests || 0;
            acc.prompt += row.prompt || 0;
            acc.completion += row.completion || 0;
            acc.tokens += row.tokens || 0;
            acc.tokens_count += 1;
            byUser.set(key, acc);
          }
          all = Array.from(byUser.values());
        }
        all.sort((a, b) => (b.tokens || 0) - (a.tokens || 0));
        const rows = all.slice(0, limit).map((row) => ({
          ...row,
          peak: payload.peak || 1,
          share: total.tokens > 0 ? (row.tokens || 0) / total.tokens : null,
        }));
        // In "by token" mode the key column is the whole point: without it two
        // keys of one user read as duplicate rows with unexplained numbers, so
        // a saved column set that hides it gets it back for this mode only.
        const shown = visibleCols(self.columns, settings);
        const tableSettings = groupBy === "token" && !shown.some((c) => c.key === "hint")
          ? { ...settings, columns: [...shown.map((c) => c.key), "hint"] }
          : settings;
        body.innerHTML = `<div class="row" style="margin-bottom:4px">
            <span class="muted">${esc(window === "month" ? "this month · UTC" : "today · UTC")}</span>
            <span class="pill">${groupBy === "user" ? "by user" : "by token"}</span>
            <span class="muted">·</span><span>${fmtNumber(total.tokens)} tok</span>
            <span class="muted">·</span><span class="muted">${fmtNumber(total.completion)} out / ${fmtNumber(total.prompt)} in</span>
            <span class="muted">·</span><span class="muted">${total.requests ?? 0} req</span>
          </div>` + renderTable(self.columns, tableSettings, rows, "за период расхода нет");
      },
    };
  },
};

REGISTRY.routing = {
  title: "Routing",
  size: { w: 8, h: 6 },
  describe: "client → engine lanes with the live stage (prefill / decode) and cache share",
  schema() {
    return [
      { key: "source", label: "source", type: "select", options: ["local", "all"], def: "local" },
      { key: "clients", label: "max clients", type: "number", def: 6 },
      { key: "animate", label: "flow animation", type: "select", options: ["on", "off"], def: "on" },
    ];
  },
  mount(body, settings) {
    const source = settings.source || "local";
    const maxClients = Math.max(2, Math.min(12, Number(settings.clients) || 6));
    const animate = settings.animate !== "off";
    let last = null;
    return {
      resize() { if (last) this.update(last); },
      update(d) {
        last = d;
        // Too narrow means the grid has not sized us yet: drawing now would
        // freeze a squeezed picture until the next tick.
        if (body.clientWidth < 240) return;
        // Local or whole fleet, flattened to one shape.
        let engines;
        const localNode = (d.health && d.health.node) || "";
        if (source === "all") {
          const fleet = fleetEngineRows();
          if (!fleet) {
            body.innerHTML = `<div class="muted">флот недоступен</div>`;
            return;
          }
          engines = mergeEngines(fleet.map((e) => flatEngine(e.name, e, e.node)),
            fleetEngines && fleetEngines.node).map((e) => [e.name, e]);
        } else {
          engines = Object.entries(d.engines || {}).map(([name, e]) => [name, flatEngine(name, e, null)]);
        }
        // In-flight work per engine: the proxy knows the client, the engine
        // telemetry knows the stage.
        const lanes = [];
        for (const [name, e] of engines) {
          for (const request of (e.live || [])) {
            // Only lanes we can attribute: the backend reports its own proxied
            // rows. An engine-native row with no client/ip would otherwise draw
            // as an "anonymous" lane for traffic a peer balancer proxied.
            if (!request.user && !request.ip) continue;
            lanes.push({
              engine: name,
              // Keep the (balancer, request id) pair apart: the colour hash is
              // built from `${node}:${id}`, and passing a pre-joined id here
              // appended a second colon, so the lane hue never matched the
              // Queue chip it is supposed to mirror.
              node: request.node || localNode,
              request_id: request.request_id,
              client: request.user || request.ip,
              stage: request.state === "decoding" ? "decode" : "prefill",
              tok_s: request.tok_s, prompt: request.prompt_tokens, generated: request.generated,
            });
          }
        }
        const clients = [];
        for (const lane of lanes) if (!clients.includes(lane.client)) clients.push(lane.client);
        clients.sort((a, b) => lanes.filter((l) => l.client === b).length - lanes.filter((l) => l.client === a).length);

        // Draw at the real pixel size: a fixed viewBox scaled into a wide or
        // tall widget clipped the engine cards and produced scrollbars.
        const style = getComputedStyle(body);
        const padX = parseFloat(style.paddingLeft) + parseFloat(style.paddingRight);
        const padY = parseFloat(style.paddingTop) + parseFloat(style.paddingBottom);
        const width = Math.max(320, Math.floor(body.clientWidth - padX));
        const height = Math.max(120, Math.floor(body.clientHeight - padY - 24));
        const rows = Math.max(1, Math.max(engines.length, Math.min(clients.length, maxClients)));
        const rowHeight = Math.max(28, Math.min(56, (height - 26) / rows));
        const cardWidth = Math.min(220, Math.max(140, width * 0.34));
        const engineY = new Map();
        engines.forEach(([name], index) => engineY.set(name, 26 + index * rowHeight + rowHeight / 2));
        const clientY = new Map();
        clients.slice(0, maxClients).forEach((name, index) => clientY.set(name, 26 + index * rowHeight + rowHeight / 2));

        const paths = lanes
          .filter((lane) => clientY.has(lane.client))
          .map((lane) => {
            const y0 = clientY.get(lane.client);
            const y1 = engineY.get(lane.engine);
            if (y1 == null) return "";
            // The lane wears the request's colour (the same chip the queue
            // shows); the stage is the line style — dashed prefill, solid decode.
            const color = requestColor(lane.node, lane.request_id);
            const dash = lane.stage === "prefill" ? ' stroke-dasharray="5 4"' : "";
            const cx = width * 0.45;
            return `<path class="lane${animate ? "" : " static"}" d="M ${Math.round(width * 0.22)} ${y0} C ${cx} ${y0}, ${cx} ${y1}, ${width - cardWidth - 8} ${y1}"
              stroke="${color}" stroke-width="${lane.tok_s > 40 ? 2.4 : 1.6}" fill="none" opacity=".9"${dash}/>`;
          }).join("");

        const clientLabels = clients.slice(0, maxClients).map((name) => {
          const y = clientY.get(name);
          const count = lanes.filter((l) => l.client === name).length;
          return `<g><circle cx="${Math.round(width * 0.22)}" cy="${y}" r="5" fill="#38d9f5"/>
            <text x="${Math.round(width * 0.22) - 10}" y="${y + 2}" text-anchor="end" fill="#d7e3f4" font-size="11">${esc(name)}</text>
            <text x="${Math.round(width * 0.22) - 10}" y="${y + 13}" text-anchor="end" fill="#7f93ac" font-size="9">${count} lane(s)</text></g>`;
        }).join("");

        const engineCards = engines.map(([name, e]) => {
          const y = engineY.get(name);
          const mine = lanes.filter((l) => l.engine === name);
          const prefill = mine.filter((l) => l.stage === "prefill").length;
          const decode = mine.length - prefill;
          const cache = e.cache;
          const tokS = e.tok_s || 0;
          // In the fleet view each balancer reports the same engine-level busy
          // count: the maximum is the engine's load, the sum would be a
          // multiple of it.
          const slotRatio = ((e.busy_max ?? e.busy) || 0) / Math.max(1, e.gate_slots || 1);
          // No measured rate yet (prefill / first decode step): "0.0 tok/s"
          // reads as idle. Show the stage instead, pulsing in the stage colour.
          const stageColor = e.stage === "reading" ? "#ffc857" : e.stage === "generating" ? "#3ee08f" : "#7f93ac";
          const active = prefill + decode > 0 || ((e.busy_max ?? e.busy) || 0) > 0;
          const rateText = tokS > 0
            ? `${fmt(tokS, 1)} tok/s`
            : (active ? `<tspan fill="${stageColor}" class="pulse">${stageWord(e.stage)}…</tspan>` : "idle");
          const x = width - cardWidth;
          return `<g>
            <rect x="${x}" y="${y - 17}" width="${cardWidth - 4}" height="34" rx="8"
              fill="rgba(13,21,34,.95)" stroke="${e.up ? "#24374f" : "#4a2430"}"/>
            <text x="${x + 8}" y="${y - 3}" fill="#d7e3f4" font-size="11">${esc(name)}${e.up ? "" : " · down"}</text>
            <text x="${x + 8}" y="${y + 9}" fill="#7f93ac" font-size="9">${rateText} · ${prefill} prefill · ${decode} decode${cache == null ? "" : " · cache " + pct(cache)}</text>
            <rect x="${x}" y="${y + 20}" width="${cardWidth - 4}" height="3" rx="1.5" fill="#0a1019"/>
            <rect x="${x}" y="${y + 20}" width="${Math.round((cardWidth - 4) * Math.min(1, slotRatio))}" height="3" rx="1.5"
              fill="${slotRatio >= 0.9 ? "#ff5b6e" : slotRatio >= 0.6 ? "#ffc857" : "#3ee08f"}"/>
          </g>`;
        }).join("");

        const idle = lanes.length === 0;
        body.innerHTML = `<div style="position:relative">
            <svg viewBox="0 0 ${width} ${height}" width="${width}" height="${height}" style="display:block">
              <text x="0" y="12" fill="#7f93ac" font-size="9">CLIENTS</text>
              <text x="${width - cardWidth}" y="12" fill="#7f93ac" font-size="9">ENGINES</text>
              ${clientLabels}
              ${paths}
              ${engineCards}
            </svg>
            <div class="legend" style="margin-top:6px">
              <span class="muted">цвет линии = запрос (как в Queue)</span>
              <span><i style="background:#7f93ac"></i>пунктир — prefill</span>
              <span><i style="background:#7f93ac"></i>сплошная — decode</span>
              ${idle ? '<span class="muted">нет активных запросов</span>' : ""}
            </div>
          </div>`;
      },
    };
  },
};

// ── board ───────────────────────────────────────────────────────────────
function defaultLayout() {
  // Fewer columns by default: at 150% zoom a 12-column board leaves ~86 CSS px
  // per column and every table started to scroll horizontally.
  return [
    { id: "models", type: "models", x: 0, y: 0, w: 12, h: 3,
      settings: { columns: ["model", "engines", "tps", "slots", "hit"] } },
    { id: "engines", type: "engines", x: 0, y: 3, w: 7, h: 8, settings: { source: "all" } },
    { id: "chart-tps", type: "chart", x: 7, y: 3, w: 5, h: 4, settings: { metric: "tps" } },
    { id: "queue", type: "queue", x: 7, y: 7, w: 5, h: 6,
      settings: { source: "all", columns: ["chip", "state", "client", "model", "engine", "waited", "node"] } },
    { id: "routing", type: "routing", x: 0, y: 11, w: 7, h: 6,
      settings: { source: "all", clients: 5 } },
    { id: "usage", type: "usage", x: 7, y: 11, w: 5, h: 6,
      settings: { window: "today", limit: 8, columns: ["user", "token", "tokens", "share"] } },
    { id: "requests", type: "requests", x: 0, y: 17, w: 8, h: 6,
      settings: { source: "all", limit: 20,
        columns: ["time", "node", "engine", "user", "out", "finish"] } },
    { id: "log", type: "log", x: 8, y: 17, w: 4, h: 6,
      settings: { limit: 20, columns: ["time", "engine", "path", "status"] } },
  ];
}

function clearBoard() {
  if (grid) grid.removeAll(false);
  for (const observer of observers.values()) observer.disconnect();
  observers.clear();
  meta.clear();
  live.clear();
  $("#grid").innerHTML = "";
}

function addWidget(type, item) {
  const def = REGISTRY[type] || REGISTRY.models;
  const id = item?.id || `${type}-${Math.random().toString(36).slice(2, 8)}`;
  if (meta.has(id)) return null;
  const size = def.size || { w: 4, h: 3 };
  const wrapper = document.createElement("div");
  wrapper.className = "grid-stack-item";
  wrapper.setAttribute("gs-id", id);
  wrapper.setAttribute("gs-x", String(item?.x ?? 0));
  wrapper.setAttribute("gs-y", String(item?.y ?? 0));
  wrapper.setAttribute("gs-w", String(item?.w ?? size.w));
  wrapper.setAttribute("gs-h", String(item?.h ?? size.h));
  wrapper.innerHTML = `<div class="grid-stack-item-content">
      <div class="w-head">
        <span class="w-title"></span>
        <span class="w-tools">
          <button class="w-set" title="настройки виджета">⚙</button>
          <button class="w-del" title="убрать виджет">✕</button>
        </span>
      </div>
      <div class="w-body"></div>
    </div>`;
  $("#grid").appendChild(wrapper);
  grid.makeWidget(wrapper);

  const settings = item?.settings || {};
  meta.set(id, { type, settings });
  const title = def.title || type;
  wrapper.querySelector(".w-title").textContent = settings.title ? `${title} · ${settings.title}` : title;
  const body = wrapper.querySelector(".w-body");
  live.set(id, def.mount(body, settings));
  // Keep the header buttons out of gridstack's drag entirely: it takes the
  // mousedown on the handle (.w-head), calls preventDefault and the click on
  // ⚙/✕ never happens. `draggable.cancel` alone was not enough.
  const tools = wrapper.querySelector(".w-tools");
  for (const type of ["mousedown", "touchstart", "pointerdown"]) {
    tools.addEventListener(type, (event) => event.stopPropagation());
  }
  wrapper.querySelector(".w-del").addEventListener("click", (event) => {
    event.stopPropagation();
    removeWidget(id);
  });
  wrapper.querySelector(".w-set").addEventListener("click", (event) => {
    event.stopPropagation();
    openSettings(id);
  });
  if (data) live.get(id).update(data);
  if (type === "usage") pollUsage();
  // First paint happens before the grid has given the item its final width.
  // A ResizeObserver fires exactly when the body gets its real size, which is
  // more reliable than guessing a delay.
  if (typeof ResizeObserver === "function") {
    const bodyEl = wrapper.querySelector(".w-body");
    const observer = new ResizeObserver(() => {
      const widget = live.get(id);
      if (!widget) return;
      if (widget.resize) widget.resize();
      else if (data) widget.update(data);
    });
    observer.observe(bodyEl);
    observers.set(id, observer);
  }
  return id;
}

function removeWidget(id) {
  const wrapper = document.querySelector(`.grid-stack-item[gs-id="${CSS.escape(id)}"]`);
  // The second argument of removeWidget() is `removeDOM`: passing false left
  // the element on screen while the widget lost its metadata, so ✕ looked
  // completely dead.
  if (wrapper && grid) grid.removeWidget(wrapper, true);
  else if (wrapper) wrapper.remove();
  const observer = observers.get(id);
  if (observer) { observer.disconnect(); observers.delete(id); }
  meta.delete(id);
  live.delete(id);
  schedulePersist();
}

function remount(id) {
  const info = meta.get(id);
  const wrapper = document.querySelector(`.grid-stack-item[gs-id="${CSS.escape(id)}"]`);
  if (!info || !wrapper) return;
  const def = REGISTRY[info.type] || REGISTRY.models;
  wrapper.querySelector(".w-title").textContent = info.settings.title
    ? `${def.title || info.type} · ${info.settings.title}`
    : (def.title || info.type);
  const body = wrapper.querySelector(".w-body");
  body.innerHTML = "";
  live.set(id, def.mount(body, info.settings));
  if (data) live.get(id).update(data);
}

function saveLayout() {
  if (!grid) return { version: 1, widgets: [] };
  const items = grid.save(false).map((node) => {
    const info = meta.get(node.id) || {};
    return {
      id: node.id, x: node.x, y: node.y,
      w: Math.max(2, Math.min(12, node.w || 4)),
      h: Math.max(2, Math.min(20, node.h || 3)),
      type: info.type || "models", settings: info.settings || {},
    };
  });
  return { version: 1, widgets: items };
}

function schedulePersist() {
  clearTimeout(saveTimer);
  saveTimer = setTimeout(persist, 800);
}

async function persist() {
  if (!dashStore) return;
  // A hidden tab lays out at ~0 width; whatever gridstack computes there is
  // not a layout anyone wants saved.
  if (loadingBoard || document.hidden) return;
  const layout = saveLayout();
  try {
    const response = await fetch(`/api/dashboards/${encodeURIComponent(dashName)}`, {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(layout),
    });
    const payload = await response.json().catch(() => ({}));
    if (!response.ok || payload.ok === false) throw new Error(payload.error || `HTTP ${response.status}`);
  } catch (err) {
    flash(`не сохранено: ${err.message || err}`, true);
  }
}

async function loadBoard(name) {
  loadingBoard = true;
  dashName = name;
  localStorage.setItem("ib-dash", name);
  history.replaceState(null, "", `#${name}`);
  let layout = null;
  try {
    const response = await fetch(`/api/dashboards/${encodeURIComponent(name)}`, { cache: "no-store" });
    const payload = await response.json();
    layout = payload.layout;
  } catch (err) {
    layout = null;
  }
  clearBoard();
  const widgets = (layout && Array.isArray(layout.widgets) && layout.widgets.length)
    ? layout.widgets
    : defaultLayout();
  for (const item of widgets) addWidget(item.type || "models", item);
  renderDashSelect();
  loadingBoard = false;
  // Widgets measure their own body (canvas, SVG lanes). Right after a load the
  // grid is still animating into place, so draw once more when it settles.
  requestAnimationFrame(() => setTimeout(redrawAll, 250));
}

/// Re-run every widget's update with the last payload (no network needed).
function redrawAll() {
  if (!data) return;
  rememberModels(data.models);
  for (const widget of live.values()) if (widget && widget.update) widget.update(data);
}

function renderDashSelect() {
  const select = $("#dashSel");
  const options = dashNames.length ? dashNames : ["main"];
  select.innerHTML = options
    .map((name) => `<option value="${esc(name)}">${esc(name)}${name === dashDefault ? " ★" : ""}</option>`)
    .join("");
  select.value = options.includes(dashName) ? dashName : options[0];
}

async function refreshDashboards() {
  try {
    const payload = await fetch("/api/dashboards", { cache: "no-store" }).then((r) => r.json());
    dashStore = payload.store === true;
    dashNames = payload.names || [];
    dashDefault = payload.default || null;
    const hint = $("#noStore");
    if (hint) {
      hint.style.display = dashStore ? "none" : "inline-block";
      hint.title = "no shared store: this board lives in the browser tab only and is lost on reload";
      hint.textContent = "layouts not saved";
    }
    /* a fresh browser (no #board in the url, nothing remembered) opens the
       board the team marked as default */
    if (!boardPinned && payload.default) {
      await loadBoard(payload.default);
      return;
    }
    if (!dashNames.includes(dashName)) {
      await loadBoard(payload.default && dashNames.includes(payload.default) ? payload.default : (dashNames[0] || "main"));
      return;
    }
  } catch (err) {
    /* the board still works from the default layout */
  }
  renderDashSelect();
}

// ── settings modal ──────────────────────────────────────────────────────
let settingsTarget = null;

/// A widget describes its settings as a list or as a function of its columns.
function schemaOf(def) {
  if (typeof def.schema === "function") return def.schema();
  return def.schema || [];
}

function openSettings(id) {
  const info = meta.get(id);
  if (!info) return;
  const def = REGISTRY[info.type] || REGISTRY.models;
  const fields = [{ key: "title", label: "заголовок (необязательно)", type: "text" }, ...schemaOf(def)];
  settingsTarget = id;
  $("#modalTitle").textContent = `${def.title || info.type} — настройки`;
  const describe = def.describe ? `<div class="muted" style="margin-bottom:8px">${esc(def.describe)}</div>` : "";
  $("#modalFields").innerHTML = describe + fields.map((field) => {
    const value = info.settings[field.key] ?? field.def ?? "";
    if (field.type === "select") {
      return `<label>${esc(field.label || field.key)}</label>
        <select data-key="${esc(field.key)}">${field.options.map((option) =>
          `<option value="${esc(option)}"${String(option) === String(value) ? " selected" : ""}>${esc(option)}</option>`).join("")}</select>`;
    }
    if (field.type === "columns") {
      // Which columns a table shows. Everything checked (or nothing) = all.
      const chosen = Array.isArray(info.settings.columns) && info.settings.columns.length
        ? info.settings.columns
        : (field.options || []).map(([key]) => key);
      const boxes = (field.options || []).map(([key, label]) => `<label class="colbox">
          <input type="checkbox" data-col="${esc(key)}"${chosen.includes(key) ? " checked" : ""}> ${esc(label)}</label>`).join("");
      return `<label>${esc(field.label || "columns")}</label><div class="colgrid" data-key="columns">${boxes}</div>`;
    }
    const type = field.type === "number" ? "number" : "text";
    return `<label>${esc(field.label || field.key)}</label>
      <input type="${type}" data-key="${esc(field.key)}" value="${esc(value)}">`;
  }).join("");
  $("#modal").classList.add("open");
}

function closeSettings() {
  settingsTarget = null;
  $("#modal").classList.remove("open");
}

function saveSettings() {
  if (!settingsTarget) return closeSettings();
  const info = meta.get(settingsTarget);
  const def = REGISTRY[info.type] || REGISTRY.models;
  const fields = [{ key: "title", type: "text" }, ...schemaOf(def)];
  for (const field of fields) {
    if (field.type === "columns") {
      const box = document.querySelector('#modalFields [data-key="columns"]');
      if (!box) continue;
      const all = Array.from(box.querySelectorAll("input[data-col]"));
      const chosen = all.filter((el) => el.checked).map((el) => el.dataset.col);
      // All selected is the default: store nothing so new columns appear later.
      if (chosen.length === all.length) delete info.settings.columns;
      else info.settings.columns = chosen;
      continue;
    }
    const input = document.querySelector(`#modalFields [data-key="${CSS.escape(field.key)}"]`);
    if (!input) continue;
    if (field.type === "number") {
      const value = Number(input.value);
      if (Number.isFinite(value) && value > 0) info.settings[field.key] = value;
      else delete info.settings[field.key];
    } else if (input.value) {
      info.settings[field.key] = input.value;
    } else {
      delete info.settings[field.key];
    }
  }
  const id = settingsTarget;
  closeSettings();
  remount(id);
  schedulePersist();
  pollFleet();
}

// ── polling ─────────────────────────────────────────────────────────────
function updateChips(d) {
  const health = d.health || {};
  const backends = health.backends || [];
  const busy = backends.reduce((n, b) => n + (b.busy || 0), 0);
  const slots = backends.reduce((n, b) => n + (b.gate_slots || 0), 0);
  const engines = Object.values(data.engines || {});
  const tps = engines.reduce((sum, e) => sum + (liveTokS((e.metrics || {}).live || {}) || 0), 0);
  const active = engines.reduce((sum, e) => sum + ((((e.metrics || {}).live || {}).requests || []).length), 0);
  // While every engine is still prefilling, the fleet rate has no value yet:
  // a pulsing ellipsis says "measuring" where "0.0" would say "idle".
  const tpsPending = tps <= 0 && active > 0;
  const chips = [
    ["tok/s", tpsPending ? "…" : tps.toFixed(1), tpsPending],
    ["active", active],
    ["queue", health.queue_waiting ?? 0],
    ["slots", `${busy}/${slots}`],
    ["sticky", health.sticky_conversations ?? 0],
    ["uptime", `${Math.round((health.uptime_s || 0) / 60)}m`],
  ];
  $("#chips").innerHTML = chips
    .map(([key, value, pulse]) => `<span class="chip">${esc(key)} <b class="${pulse ? "pulse" : ""}">${esc(value)}</b></span>`).join("");
}

async function pollDashboard() {
  try {
    const response = await fetch("/api/dashboard", { cache: "no-store" });
    if (response.status === 401) { location.replace("/dashboard"); return; }
    data = await response.json();
    rememberModels(data.models);
    $("#conn").classList.add("ok");
    updateChips(data);
    // The very first payload arrives while the grid is still animating into
    // place: widgets that measure themselves would keep that cold frame until
    // the next tick. Redraw once the layout has settled.
    if (!firstPaint) {
      firstPaint = true;
      requestAnimationFrame(() => setTimeout(redrawAll, 400));
    }
    for (const widget of live.values()) {
      if (widget && widget.update) widget.update(data);
    }
  } catch (err) {
    $("#conn").classList.remove("ok");
  }
}

/// Fleet queue/history endpoints fan out to every peer, so they are polled
/// only while a widget actually shows fleet data.
function needsFleet() {
  for (const info of meta.values()) {
    // The queue view lists requests, and its rows live in `/api/fleet/queue`
    // (self + peers) even in local mode.
    if (info.type === "queue") return true;
    if (["requests", "engines", "routing"].includes(info.type)
        && (info.settings.source || "local") === "all") return true;
  }
  return false;
}

/// Every engine of the fleet, flattened: `{node, ...engine}` so a widget can
/// group by node without caring where the row came from.
function fleetEngineRows() {
  if (!fleetEngines) return null;
  const rows = (fleetEngines.engines || []).map((e) => ({ ...e, node: fleetEngines.node }));
  for (const peer of fleetEngines.peers || []) {
    for (const e of peer.engines || []) rows.push({ ...e, node: peer.node });
  }
  return rows;
}

function needsUsage() {
  for (const info of meta.values()) if (info.type === "usage") return true;
  return false;
}

/// Usage is a store aggregate, not a hot-path number: 5 s is plenty.
async function pollUsage() {
  if (!needsUsage()) return;
  const windows = new Set();
  for (const info of meta.values()) if (info.type === "usage") windows.add(info.settings.window || "today");
  for (const window of windows) {
    try {
      const payload = await fetch(`/api/token-usage?window=${encodeURIComponent(window)}`, { cache: "no-store" }).then((r) => r.json());
      if (payload && payload.ok !== false) {
        payload.window = payload.window || window;
        payload.peak = Math.max(1, ...(payload.rows || []).map((r) => r.tokens || 0));
        usageByWindow.set(window, payload);
        // Only the usage widgets re-render on this slow (5 s) poll: rebuilding
        // every table from the last dashboard snapshot swallowed clicks and
        // flashed the same numbers the 1 Hz poll had already drawn.
        if (data) for (const [id, widget] of live) {
          const info = meta.get(id);
          if (widget && widget.update && info && info.type === "usage") widget.update(data);
        }
      }
    } catch (err) { /* keep the last snapshot */ }
  }
}

let fleetPolling = false;
async function pollFleet() {
  // The fan-out can take ~1.5 s; the interval is 2 s, so a slow fleet must not
  // stack a second poll on top of the first.
  if (fleetPolling || !needsFleet()) return;
  fleetPolling = true;
  try {
    const [queue, requests, engines] = await Promise.all([
      fetch("/api/fleet/queue", { cache: "no-store" }).then((r) => (r.ok ? r.json() : null)),
      fetch("/api/fleet/requests", { cache: "no-store" }).then((r) => (r.ok ? r.json() : null)),
      fetch("/api/fleet/engines", { cache: "no-store" }).then((r) => (r.ok ? r.json() : null)),
    ]);
    fleetQueue = queue;
    fleetRequests = requests;
    if (engines) fleetEngines = engines;
  } catch (err) {
    /* keep the last fleet snapshot */
  } finally {
    fleetPolling = false;
  }
}

// ── boot ────────────────────────────────────────────────────────────────
function boot() {
  const fromHash = location.hash.replace(/^#/, "");
  const remembered = localStorage.getItem("ib-dash");
  boardPinned = Boolean(fromHash || remembered);
  dashName = fromHash || remembered || "main";

  $("#addSel").innerHTML = Object.entries(REGISTRY)
    .map(([type, def]) => `<option value="${esc(type)}">${esc(def.title)}</option>`).join("");

  grid = GridStack.init({
    column: 12,
    cellHeight: 56,
    margin: 6,
    mode: "top",
    // The whole header is the drag handle, so a mousedown on ⚙/✕ started a
    // drag and the click never fired: widgets could not be configured or
    // removed at all. `cancel` keeps the buttons out of the drag.
    draggable: { handle: ".w-head", cancel: ".w-tools" },
    resizable: { handles: "e,se,s,sw,w" },
    alwaysShowResizeHandle: true,
  });
  grid.on("change", () => { schedulePersist(); requestAnimationFrame(redrawAll); });
  // A widget that owns a canvas has to redraw when its box changes; the poll
  // above would fix it a second later, which looks like a glitch.
  grid.on("resizestop", (_event, element) => {
    const id = element.getAttribute("gs-id");
    const widget = live.get(id);
    if (widget && widget.resize) widget.resize();
  });

  $("#dashSel").addEventListener("change", (event) => {
    if (event.target.value) loadBoard(event.target.value);
  });

  $("#dashNew").addEventListener("click", async () => {
    const name = prompt("Имя нового дашборда (латиница, цифры, - _):", "board-2");
    if (!name) return;
    const clean = name.trim().replace(/[^A-Za-z0-9._-]+/g, "-").slice(0, 40);
    if (!clean) return;
    await fetch(`/api/dashboards/${encodeURIComponent(clean)}`, {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ version: 1, widgets: defaultLayout() }),
    });
    if (!dashNames.includes(clean)) dashNames.push(clean);
    await loadBoard(clean);
  });

  $("#dashDel").addEventListener("click", async () => {
    if (!confirm(`Удалить дашборд «${dashName}»?`)) return;
    const removed = dashName;
    await fetch(`/api/dashboards/${encodeURIComponent(removed)}`, { method: "DELETE" });
    dashNames = dashNames.filter((name) => name !== removed);
    const next = dashNames[0] || "main";
    // A deleted board must not stay "the default" for everyone else.
    if (dashDefault === removed) {
      await fetch("/api/dashboards/default", {
        method: "POST", headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ name: next }),
      });
      dashDefault = next;
    }
    await refreshDashboards().catch(() => {});
    await loadBoard(next);
    flash(`«${removed}» удалён`);
  });

  $("#dashDefault").addEventListener("click", async () => {
    await fetch("/api/dashboards/default", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ name: dashName }),
    });
    flash(`«${dashName}» открывается по умолчанию`);
  });

  $("#addBtn").addEventListener("click", () => {
    addWidget($("#addSel").value, {});
    schedulePersist();
  });

  $("#modalCancel").addEventListener("click", closeSettings);
  $("#modalSave").addEventListener("click", saveSettings);
  $("#modal").addEventListener("click", (event) => {
    if (event.target === $("#modal")) closeSettings();
  });

  refreshDashboards()
    .then(() => loadBoard(dashName))
    .then(() => { pollDashboard(); pollUsage(); });
  // Another balancer may add, rename or delete a board while this tab is open.
  setInterval(() => { if (!document.hidden) refreshDashboards().catch(() => {}); }, 30000);
  document.addEventListener("visibilitychange", () => { if (!document.hidden) refreshDashboards().catch(() => {}); });
  setInterval(pollDashboard, 1000);
  pollFleet();
  setInterval(pollFleet, 2000);
  setInterval(pollUsage, 5000);
}

document.addEventListener("DOMContentLoaded", boot);
