/* "Compute Nodes" widget: one card per compute node — its engines with slots,
 * KV, throughput and stage, and the machine's hardware (cpu, ram, swap, gpu,
 * vram) shown once; local or merged over the fleet. Engines without a
 * `compute_node` in the config keep their own card. The widget id stays
 * "engines" so saved board layouts keep resolving. */

import { esc, fmtBytes, fmtFixed, fmtPct } from "/static/ui.js";
import { flatEngine, mergeEngines } from "/static/dash-core.js";
import { registerWidget, bar, stageLoader } from "/static/dash-registry.js";
import { F, fleetEngineRows } from "/static/dash-fleet.js";

registerWidget("engines", {
  title: "Compute Nodes",
  size: { w: 7, h: 7 },
  describe: "one card per compute node — its engines, slots, throughput and hardware — cpu, ram, swap, gpu, vram",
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

    const row = (label, value, ratio, cls) => `<div><span class="k">${label}</span> ${value}${ratio == null ? "" : bar(ratio, 1, cls)}</div>`;
    // An engine can be working with no measured rate yet (prefill, first
    // decode step, or traffic this balancer did not proxy). The stage is the
    // honest reading then — a "0.0" would say "idle" and be wrong.
    const stageOf = (e) => e.stage === "reading" ? "prefill" : e.stage === "generating" || (e.live_count || 0) > 0 ? "generate" : "idle";
    const stagePill = (e) => {
      const stage = stageOf(e);
      return `<span class="${stage === "prefill" ? "warnc" : stage === "generate" ? "ok" : "muted"}">${stage}</span>`;
    };
    // Machine-level telemetry. A compute node is one box: on a grouped card
    // this renders once, from whichever engine actually carries the numbers.
    const machine = (e) => {
      const tempCls = e.gpu_temp == null ? "" : e.gpu_temp >= 80 ? "bad" : e.gpu_temp >= 65 ? "warnc" : "ok";
      const ramRatio = e.ram_total ? e.ram_used / e.ram_total : null;
      const swapRatio = e.swap_total ? e.swap_used / e.swap_total : null;
      const vramRatio = e.vram_total ? e.vram_used / e.vram_total : null;
      return `${e.cpu == null ? "" : row("cpu", `${Math.round(e.cpu)}%`, e.cpu / 100, e.cpu >= 90 ? "bad" : e.cpu >= 70 ? "warn" : "")}
        ${e.ram_total ? row("ram", `${fmtBytes(e.ram_used)}/${fmtBytes(e.ram_total)}`, ramRatio, ramRatio >= 0.92 ? "bad" : ramRatio >= 0.8 ? "warn" : "") : ""}
        ${e.swap_total ? row("swap", `${fmtBytes(e.swap_used)}/${fmtBytes(e.swap_total)}`, swapRatio, swapRatio >= 0.5 ? "warn" : "") : ""}
        ${e.gpu_util == null && e.vram_total == null ? "" : `<div><span class="k">gpu</span> ${e.gpu_util == null ? "—" : Math.round(e.gpu_util) + "%"}${e.vram_total ? ` · vram ${fmtBytes(e.vram_used)}/${fmtBytes(e.vram_total)}` : ""} <span class="${tempCls}">${e.gpu_temp == null ? "" : Math.round(e.gpu_temp) + "°"}</span>${e.gpu_power == null ? "" : " · " + Math.round(e.gpu_power) + "W"}</div>`}
        ${e.vram_total ? bar(vramRatio, 1, vramRatio >= 0.95 ? "bad" : vramRatio >= 0.85 ? "warn" : "") : ""}
        ${e.cache == null ? "" : `<div><span class="k">cache</span> <span class="${e.cache > 0.6 ? "ok" : e.cache > 0.2 ? "warnc" : ""}">${fmtPct(e.cache)}</span></div>`}`;
    };

    const card = (e) => {
      const badge = !e.enabled ? "disabled" : e.draining ? "drain" : e.up ? "up" : "down";
      const tokS = e.tok_s || 0;
      const slots = e.gate_slots || 0;
      const inflight = (e.busy_max ?? e.busy) || 0;
      const pending = tokS <= 0 && (e.live_count > 0 || inflight > 0);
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
          <div><span class="k">live tok/s</span> <b>${tokS > 0 ? fmtFixed(tokS, 1) : (pending ? stageLoader(e.stage) : "—")}</b>${compact ? "" : spark(e.node + "/" + e.name, tokS)}</div>
          ${e.kv == null ? "" : row("kv", fmtPct(e.kv), e.kv, e.kv >= 0.9 ? "bad" : e.kv >= 0.7 ? "warn" : "")}
          <div><span class="k">queue</span> ${e.queued}${e.waiting ? ` · wait ${e.waiting}` : ""}</div>
          ${e.engine_only > 0 ? `<div><span class="k">outside balancer</span> ${e.engine_only} <span class="muted" title="the engine sees requests this balancer did not proxy: peer balancer traffic or direct calls bypassing the gate">ⓘ</span></div>` : ""}
          ${compact ? "" : `<div><span class="k">stage</span> ${stagePill(e)} (${e.live_count})</div>`}
          ${machine(e)}
        </div>
        ${e.error ? `<div class="bad" style="margin-top:4px">${esc(String(e.error).slice(0, 90))}</div>` : ""}
      </div>`;
    };

    // One physical machine running several engines (config `compute_node`):
    // one card, the engines listed inside it, the hardware shown once.
    const nodeCard = (g) => {
      const es = g.engines;
      const anyEnabled = es.some((e) => e.enabled);
      const anyUp = es.some((e) => e.up);
      const badge = !anyEnabled ? "disabled" : anyEnabled && es.every((e) => e.draining) ? "drain" : anyUp ? "up" : "down";
      const slots = es.reduce((s, e) => s + (e.gate_slots || 0), 0);
      const busy = es.reduce((s, e) => s + (e.busy || 0), 0);
      const tokS = es.reduce((s, e) => s + (e.tok_s || 0), 0);
      const queued = es.reduce((s, e) => s + (e.queued || 0), 0);
      const waiting = es.reduce((s, e) => s + (e.waiting || 0), 0);
      const models = [...new Set(es.map((e) => e.label || e.model).filter(Boolean))];
      const hwSrc = es.find((e) => e.cpu != null || e.ram_total || e.vram_total) || es[0];
      const engines = es.map((e) => {
        const eTok = e.tok_s || 0;
        const active = (e.busy || 0) > 0 || (e.live_count || 0) > 0;
        return `<div><span class="k">${esc(e.name)}</span> ${e.busy}/${e.gate_slots || 0} · <b>${eTok > 0 ? fmtFixed(eTok, 1) : (active ? stageLoader(e.stage) : "—")}</b>${active ? ` ${stagePill(e)}` : ""}${e.kv == null ? "" : ` · kv ${fmtPct(e.kv)}`}${e.queued ? ` · q ${e.queued}` : ""}${e.label ? ` <span class="muted">${esc(e.label)}</span>` : ""}</div>`;
      }).join("");
      return `<div class="card">
        <div class="row"><span class="name">${esc(g.node)}</span>
          <span class="pill ${badge}">${badge}</span>
          <span class="pill">${es.length} engines</span>
          <span class="muted" style="margin-left:auto">${esc(models.join(" · ") || "—")}</span></div>
        <div class="kv" style="margin-top:2px">
          ${row("slots", `${busy}/${slots}`, slots ? busy / slots : null, busy >= slots && slots > 0 ? "bad" : "")}
          <div><span class="k">live tok/s</span> <b>${tokS > 0 ? fmtFixed(tokS, 1) : "—"}</b>${spark("node/" + g.node, tokS)}</div>
          <div><span class="k">queue</span> ${queued}${waiting ? ` · wait ${waiting}` : ""}</div>
          ${engines}
          ${machine(hwSrc)}
        </div>
        ${es.filter((e) => e.error).map((e) => `<div class="bad" style="margin-top:4px">${esc(e.name)}: ${esc(String(e.error).slice(0, 80))}</div>`).join("")}
      </div>`;
    };

    return {
      update(d) {
        let rows;
        if (source === "all") {
          const fleet = fleetEngineRows();
          if (!fleet) {
            body.innerHTML = `<div class="muted">fleet unavailable</div>`;
            return;
          }
          // Every balancer reports the same roster: one card per engine, with the
          // balancers that serve it listed on the card.
          const flat = fleet.map((e) => flatEngine(e.name, e, e.node));
          rows = mergeEngines(flat, F.engines && F.engines.node).slice(0, limit);
        } else {
          rows = Object.entries(d.engines || {}).map(([name, e]) => flatEngine(name, e, null));
        }
        if (!rows.length) {
          body.innerHTML = `<div class="muted">no nodes</div>`;
          return;
        }
        // Group by compute node: a machine with several engines is ONE card
        // (its engines inside, models summed). Ungrouped engines keep the
        // per-engine card they always had — the fleet stays backwards readable.
        const groups = new Map();
        for (const r of rows) {
          const key = r.compute_node ? "n:" + r.compute_node : "e:" + r.name;
          if (!groups.has(key)) groups.set(key, { node: r.compute_node || null, engines: [] });
          groups.get(key).engines.push(r);
        }
        const cards = [];
        for (const g of groups.values()) {
          cards.push(g.node && g.engines.length > 1 ? nodeCard(g) : card(g.engines[0]));
        }
        body.innerHTML = cards.slice(0, limit).join("");
      },
    };
  },
});
