/* "Models" widget: one row per model — engines, throughput, slots, queue,
 * context and cache hit. */

import { esc, fmtFixed, fmtPct } from "/static/ui.js";
import { registerWidget, renderTable, columnsSchema, bar } from "/static/dash-registry.js";

const columns = [
  { key: "model", label: "model", render: (r) => `<b>${esc(r.label)}</b>` },
  { key: "engines", label: "engines", cls: "muted", render: (r) => esc((r.engines || []).join(", ") || "—") },
  { key: "tps", label: "tok/s", render: (r) => r.tps ? fmtFixed(r.tps, 1) : (r.busy > 0 ? `<span class="loader"></span><span class="dots"><i></i><i></i><i></i></span>` : "—") },
  { key: "slots", label: "busy", render: (r) => `${r.busy ?? 0}/${r.capacity ?? 0} ${bar(r.busy ?? 0, r.capacity ?? 0)}` },
  { key: "queue", label: "queue", render: (r) => r.waiting ?? 0 },
  { key: "ctx", label: "ctx", cls: "muted", render: (r) => r.max_context ? Math.round(r.max_context / 1024) + "K" : "—" },
  { key: "hit", label: "hit", render: (r) => {
    if (!r.hit || r.hit.value == null) return "—";
    // "hit" means different things per engine: vLLM publishes lifetime
    // prefix-cache counters (they restart with the engine and climb back),
    // Strata publishes per-request expert-cache hit rates (last requests).
    const hint = r.hit.kind === "prefix"
      ? "prefix cache, lifetime since engine start (climbs from zero after a restart)"
      : r.hit.kind === "expert"
        ? "expert cache, average over the last 12 requests"
        : "mixed cache metric across the model's engines";
    return `<span class="${r.hit.value > 0.6 ? "ok" : r.hit.value > 0.2 ? "warnc" : ""}" title="${esc(hint)}">${fmtPct(r.hit.value)}</span>`;
  } },
];

registerWidget("models", {
  title: "Models",
  size: { w: 12, h: 3 },
  describe: "one row per model: engines, throughput, slots, queue, context, cache hit",
  columns,
  schema() { return [columnsSchema(columns)]; },
  mount(body, settings) {
    return {
      update(d) {
        body.innerHTML = renderTable(columns, settings, d.models || [], "no models");
      },
    };
  },
});
