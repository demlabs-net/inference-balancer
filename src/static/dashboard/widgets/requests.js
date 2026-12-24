/* "Request history" widget: finished requests with identity, tokens and speed
 * (local merge of engine telemetry + balancer log, or the whole fleet). */

import { esc, fmtFixed } from "/static/ui.js";
import { clock } from "/static/dash-core.js";
import { registerWidget, renderTable, columnsSchema } from "/static/dash-registry.js";
import { F } from "/static/dash-fleet.js";

const columns = [
  { key: "time", label: "time", render: (r) => clock(r.at) },
  { key: "node", label: "node", cls: "muted", render: (r) => esc(r.node || "—") },
  { key: "engine", label: "engine", render: (r) => esc(r.engine) },
  { key: "ip", label: "ip", cls: "muted", render: (r) => esc(r.ip || "—") },
  { key: "user", label: "user", cls: "muted", render: (r) => `<span title="${esc(r.hint || "")}">${esc(r.user || r.hint || "—")}</span>` },
  { key: "prompt", label: "prompt", render: (r) => r.prompt ?? "—" },
  { key: "out", label: "out", render: (r) => r.out ?? "—" },
  { key: "tps", label: "tok/s", render: (r) => fmtFixed(r.tps, 1) },
  { key: "finish", label: "finish", render: (r) => `<span class="${String(r.finish || "").startsWith("HTTP 5") ? "bad" : String(r.finish || "").startsWith("HTTP 4") ? "warnc" : "muted"}">${esc(r.finish || "—")}</span>` },
];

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

registerWidget("requests", {
  title: "Request history",
  size: { w: 8, h: 5 },
  describe: "finished requests with identity, tokens and speed (local or the whole fleet)",
  columns,
  schema() {
    return [
      { key: "source", label: "source", type: "select", options: ["local", "all"], def: "local" },
      { key: "limit", label: "rows", type: "number", def: 20 },
      columnsSchema(columns),
    ];
  },
  mount(body, settings) {
    const source = settings.source || "local";
    const limit = Math.max(5, Math.min(100, Number(settings.limit) || 20));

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
        if (source === "all" && F.requests) {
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
          const own = F.requests.self || {};
          collect(own, `${own.node || "—"} · this`);
          for (const peer of F.requests.peers || []) collect(peer, peer.node || peer.url || "—");
        } else {
          rows = localRows(d);
        }
        rows.sort((a, b) => (b.at || 0) - (a.at || 0));
        body.innerHTML = renderTable(columns, settings, rows.slice(0, limit), "no requests");
      },
    };
  },
});
