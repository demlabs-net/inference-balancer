/* "Queue" widget: current requests — who waits for a slot (queued) and what is
 * already running, local or across the fleet; colours match Routing lanes. */

import { esc, fmtFixed } from "/static/ui.js";
import { modelName } from "/static/dash-core.js";
import { registerWidget, renderTable, columnsSchema, requestChip, stateBadge } from "/static/dash-registry.js";
import { F } from "/static/dash-fleet.js";

const columns = [
  { key: "chip", label: "", render: (r) => requestChip(r.node, r.request_id) },
  { key: "state", label: "state", render: (r) => stateBadge(r.state) },
  { key: "client", label: "client", cls: "muted", render: (r) => esc(r.client) },
  { key: "model", label: "model", cls: "muted", render: (r) => esc(modelName(r.model)) },
  { key: "engine", label: "engine", render: (r) => esc(r.engine || "—") },
  { key: "waited", label: "s", render: (r) => fmtFixed(r.elapsed_s, 0) },
  { key: "tps", label: "tok/s", render: (r) => (r.state === "queued"
    ? "—"
    : (typeof r.tok_s === "number" && r.tok_s > 0
      ? fmtFixed(r.tok_s, 1)
      : `<span class="loader ${r.state === "decoding" ? "decode" : "prefill"}"></span>`)) },
  { key: "node", label: "balancer", cls: "muted", render: (r) => esc(r.node || "—") },
];

registerWidget("queue", {
  title: "Queue",
  size: { w: 7, h: 5 },
  describe: "current requests: who waits for a slot (queued) and what is already running — the colours match the routing lanes",
  columns,
  schema() {
    return [
      { key: "source", label: "source", type: "select", options: ["local", "all"], def: "local" },
      { key: "limit", label: "rows", type: "number", def: 14 },
      columnsSchema(columns),
    ];
  },
  mount(body, settings) {
    const source = settings.source || "local";
    const limit = Math.max(3, Math.min(80, Number(settings.limit) || 14));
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
        const own = (F.queue && F.queue.self) || null;
        if (own) {
          collect(own.live, own.node);
          if (source === "all") {
            for (const peer of F.queue.peers || []) collect(peer.live, peer.node || peer.url);
          }
        }
        if (!own) {
          body.innerHTML = `<div class="muted">loading queue…</div>`;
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
            <span class="muted">·</span><span class="muted">colour = request (same colours in Routing)</span>
          </div>`;
        body.innerHTML = head + renderTable(columns, settings, rows, "queue is empty: every request got a slot immediately");
      },
    };
  },
});
