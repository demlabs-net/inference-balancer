/* "Balancer log" widget: every request the proxy handled, with status
 * colouring. */

import { esc } from "/static/ui.js";
import { clock } from "/static/dash-core.js";
import { registerWidget, renderTable, columnsSchema } from "/static/dash-registry.js";

const columns = [
  { key: "time", label: "time", render: (r) => clock(r.at) },
  { key: "engine", label: "engine", render: (r) => esc(r.backend || "—") },
  { key: "path", label: "path", cls: "muted", render: (r) => esc(r.path || "—") },
  { key: "status", label: "status", render: (r) => {
    const status = r.status || 0;
    const cls = status >= 500 ? "bad" : status >= 400 ? "warnc" : status >= 200 ? "ok" : "muted";
    return `<span class="${cls}">${r.status ?? "—"}</span>`;
  } },
  { key: "ms", label: "ms", cls: "muted", render: (r) => r.ms ?? "—" },
];

registerWidget("log", {
  title: "Balancer log",
  size: { w: 5, h: 5 },
  describe: "every request the proxy handled, with status colouring",
  columns,
  schema() {
    return [
      { key: "limit", label: "rows", type: "number", def: 20 },
      columnsSchema(columns),
    ];
  },
  mount(body, settings) {
    const limit = Math.max(5, Math.min(100, Number(settings.limit) || 20));
    return {
      update(d) {
        body.innerHTML = renderTable(columns, settings, (d.recent || []).slice(0, limit), "empty");
      },
    };
  },
});
