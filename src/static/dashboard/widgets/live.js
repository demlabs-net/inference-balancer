/* "Live requests" widget: requests in flight right now, with the client behind
 * each one. */

import { esc, fmtFixed } from "/static/ui.js";
import { modelName } from "/static/dash-core.js";
import { registerWidget, renderTable, columnsSchema, requestChip } from "/static/dash-registry.js";

const columns = [
  { key: "chip", label: "", render: (r) => requestChip(r.node, r.request_id) },
  { key: "engine", label: "engine", render: (r) => `<b>${esc(r.engine)}</b>` },
  { key: "client", label: "client", cls: "muted", render: (r) => esc(r.client) },
  { key: "model", label: "model", cls: "muted", render: (r) => esc(modelName(r.model)) },
  { key: "stage", label: "stage", render: (r) => `<span class="${r.stage === "reading" ? "warnc" : "ok"}">${r.stage === "reading" ? "prefill" : "decode"}</span>` },
  { key: "prompt", label: "prompt", render: (r) => r.prompt ?? "—" },
  { key: "gen", label: "gen", render: (r) => r.generated ?? "—" },
  { key: "tps", label: "tok/s", render: (r) => (typeof r.tok_s === "number" && r.tok_s > 0
    ? fmtFixed(r.tok_s, 1)
    : `<span class="loader ${r.stage === "reading" ? "prefill" : "decode"}"></span>`) },
  { key: "s", label: "s", cls: "muted", render: (r) => fmtFixed(r.elapsed_s, 0) },
];

registerWidget("live", {
  title: "Live requests",
  size: { w: 6, h: 4 },
  describe: "requests in flight right now, with the client behind each one",
  columns,
  schema() {
    return [
      { key: "limit", label: "rows", type: "number", def: 12 },
      columnsSchema(columns),
    ];
  },
  mount(body, settings) {
    const limit = Math.max(3, Math.min(50, Number(settings.limit) || 12));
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
        body.innerHTML = renderTable(columns, settings, rows.slice(0, limit), "no active requests");
      },
    };
  },
});
