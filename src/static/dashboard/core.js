/* Dashboard core: shared state, model labels, engine normalisation and the
 * 1 Hz /api/dashboard poll. Formatting itself lives in /static/ui.js (IBUI),
 * widgets live in widgets/*, the board lifecycle in boards.js. */

import { esc } from "/static/ui.js";
import { live, meta } from "/static/dash-registry.js";

/// Mutable module state shared by every dashboard module.
export const S = {
  data: null,            // last /api/dashboard payload
  dashName: "main",
  dashNames: [],
  dashStore: false,
  dashDefault: null,
  boardPinned: false,
  // A board is (re)built widget by widget; each `makeWidget` fires `change`, and
  // a save that lands mid-build would persist a partial board. Since boards are
  // shared, that would corrupt the layout for the whole fleet — the bug that
  // flattened "main" once.
  loadingBoard: false,
  firstPaint: false,
  modelLabels: new Map(),
  /// Token usage snapshots keyed by window: two usage widgets (today + month)
  /// must not overwrite each other's payload.
  usageByWindow: new Map(),
};

// ── model display names ─────────────────────────────────────────────────

/// Client-facing model aliases (`auto-big`, `auto-medium`) are what the agents
/// ask for; the dashboard shows the backend's display label — the full model
/// name with its quantization. One model must read the same in every widget.
export function rememberModels(models) {
  const next = new Map();
  for (const group of models || []) {
    if (!group || !group.label) continue;
    next.set(group.label, group.label);
    for (const name of group.models || []) next.set(name, group.label);
  }
  S.modelLabels = next;
}

export function modelName(name) {
  return (name && S.modelLabels.get(name)) || name || "—";
}

// ── small formatting helpers not worth a ui.js entry ────────────────────

export function clock(seconds) {
  if (!seconds) return "—";
  const date = new Date(seconds * 1000);
  const pad = (n) => String(n).padStart(2, "0");
  return `${pad(date.getHours())}:${pad(date.getMinutes())}:${pad(date.getSeconds())}`;
}

export function flash(text, bad) {
  const box = document.querySelector("#flash");
  if (!box) return;
  box.textContent = text;
  box.className = "flash show" + (bad ? " bad" : "");
  clearTimeout(flash._timer);
  flash._timer = setTimeout(() => { box.className = "flash"; }, 2500);
}

// ── engine telemetry normalisation ──────────────────────────────────────

export function liveTokS(liveData) {
  const own = liveData && typeof liveData.tok_s === "number" && Number.isFinite(liveData.tok_s) ? liveData.tok_s : null;
  if (own != null && own > 0) return own;
  let sum = 0;
  for (const slot of (liveData && liveData.slots) || []) {
    if (typeof slot.tok_s === "number" && Number.isFinite(slot.tok_s)) sum += slot.tok_s;
  }
  if (sum > 0) return sum;
  return own;
}

/// One shape for local telemetry and for the fleet rows, so a card renders the
/// same whether it came from `/api/dashboard` or `/api/fleet/engines`.
export function flatEngine(name, e, node) {
  const metrics = e.metrics || {};
  const hw = metrics.hardware || {};
  const vllm = metrics.vllm || {};
  const liveData = metrics.live || {};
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
    // Physical machine grouping from the config: several engines on one host
    // are one compute node (the `node` field above is the reporting balancer).
    compute_node: e.compute_node || null,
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
    tok_s: liveTokS(liveData) ?? num(e.tok_s),
    // An engine without per-request telemetry (MTPLX) reports `idle` even
    // while it serves: the proxy's own rows then say whether it prefills or
    // decodes. An engine-reported stage wins whenever it is not idle.
    stage: liveData.state && liveData.state !== "idle"
      ? liveData.state
      : (e.stage && e.stage !== "idle"
        ? e.stage
        : (liveData.requests || e.live || []).length
          ? ((liveData.requests || e.live || []).some((r) => r.state === "reading") ? "reading" : "generating")
          // A slot is reserved but the engine has not sent response headers
          // yet (MTPLX buffers them until its first token): the request can
          // only be reading its prompt, so "prefill" is the honest stage.
          : (busyNow > 0 ? "reading" : null)),
    live_count: (liveData.requests || e.live || []).length,
    live: liveData.requests || e.live || [],
    // Rows the engine itself reports that this balancer never proxied: a peer
    // balancer's request (it draws its own lane there) or a direct call.
    engine_only: num(liveData.engine_only, e.engine_only) || 0,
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
export function mergeEngines(rows, localNode) {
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
      const mergedLive = (row.live || []).map((r) => ({ ...r, node: row.node || "" }));
      byName.set(row.name, {
        ...row,
        live: mergedLive,
        live_count: mergedLive.length,
        busy_max: row.busy || 0,
        engine_only: row.engine_only || 0,
        nodes: row.node ? [row.node] : [],
        local_node: localNode || null,
        _liveKeys: new Set(mergedLive.map(liveKey)),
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

// ── header chips ────────────────────────────────────────────────────────

function updateChips(d) {
  const health = d.health || {};
  const backends = health.backends || [];
  const busy = backends.reduce((n, b) => n + (b.busy || 0), 0);
  const slots = backends.reduce((n, b) => n + (b.gate_slots || 0), 0);
  const engines = Object.values(d.engines || {});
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
  document.querySelector("#chips").innerHTML = chips
    .map(([key, value, pulse]) => `<span class="chip">${esc(key)} <b class="${pulse ? "pulse" : ""}">${esc(value)}</b></span>`).join("");
}

// ── polling ─────────────────────────────────────────────────────────────

export async function pollDashboard() {
  try {
    const response = await fetch("/api/dashboard", { cache: "no-store" });
    if (response.status === 401) { location.replace("/dashboard"); return; }
    S.data = await response.json();
    rememberModels(S.data.models);
    document.querySelector("#conn").classList.add("ok");
    updateChips(S.data);
    // The very first payload arrives while the grid is still animating into
    // place: widgets that measure themselves would keep that cold frame until
    // the next tick. Redraw once the layout has settled.
    if (!S.firstPaint) {
      S.firstPaint = true;
      requestAnimationFrame(() => setTimeout(redrawAll, 400));
    }
    for (const widget of live.values()) {
      if (widget && widget.update) widget.update(S.data);
    }
  } catch (err) {
    document.querySelector("#conn").classList.remove("ok");
  }
}

/// Re-run every widget's update with the last payload (no network needed).
export function redrawAll() {
  if (!S.data) return;
  rememberModels(S.data.models);
  for (const widget of live.values()) if (widget && widget.update) widget.update(S.data);
}

// ── token usage polling (5 s) ───────────────────────────────────────────

export function needsUsage() {
  for (const info of meta.values()) if (info.type === "usage") return true;
  return false;
}

/// Usage is a store aggregate, not a hot-path number: 5 s is plenty.
export async function pollUsage() {
  if (!needsUsage()) return;
  const windows = new Set();
  for (const info of meta.values()) if (info.type === "usage") windows.add(info.settings.window || "today");
  for (const window of windows) {
    try {
      const payload = await fetch(`/api/token-usage?window=${encodeURIComponent(window)}`, { cache: "no-store" }).then((r) => r.json());
      if (payload && payload.ok !== false) {
        payload.window = payload.window || window;
        payload.peak = Math.max(1, ...(payload.rows || []).map((r) => r.tokens || 0));
        S.usageByWindow.set(window, payload);
        // Only the usage widgets re-render on this slow (5 s) poll: rebuilding
        // every table from the last dashboard snapshot swallowed clicks and
        // flashed the same numbers the 1 Hz poll had already drawn.
        if (S.data) for (const [id, widget] of live) {
          const info = meta.get(id);
          if (widget && widget.update && info && info.type === "usage") widget.update(S.data);
        }
      }
    } catch (err) { /* keep the last snapshot */ }
  }
}
