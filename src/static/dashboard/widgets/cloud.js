/* "Cloud endpoints" widget: upstream providers outside this fleet — state,
 * models, latency. */

import { esc, fmtFixed } from "/static/ui.js";
import { liveTokS } from "/static/dash-core.js";
import { registerWidget, renderTable, columnsSchema } from "/static/dash-registry.js";

const columns = [
  { key: "node", label: "node", render: (r) => `<b>${esc(r.node)}</b>` },
  { key: "state", label: "state", render: (r) => `<span class="${r.up ? "ok" : "bad"}">${r.up ? "up" : "down"}</span>` },
  { key: "models", label: "models", cls: "muted", render: (r) => esc((r.models || []).slice(0, 3).join(", ") || "—") },
  { key: "tps", label: "tok/s", render: (r) => fmtFixed(r.tps, 1) },
];

registerWidget("cloud", {
  title: "Cloud endpoints",
  size: { w: 4, h: 3 },
  describe: "upstream providers outside this fleet: state, models, latency",
  columns,
  schema() {
    return [columnsSchema(columns)];
  },
  mount(body, settings) {
    return {
      update(d) {
        const rows = Object.entries(d.engines || {})
          .filter(([, e]) => e.cloud)
          .map(([name, e]) => ({ node: name, up: e.up, models: e.models || [], tps: liveTokS((e.metrics || {}).live || {}) }));
        body.innerHTML = renderTable(columns, settings, rows, "no cloud endpoints");
      },
    };
  },
});
