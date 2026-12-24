/* "Token usage" widget: spent tokens per user/key for a window (today or the
 * month), with shares and a group-by toggle. The payload itself is polled by
 * core.pollUsage — this widget only renders. */

import { esc, fmtCompact, fmtPct } from "/static/ui.js";
import { S } from "/static/dash-core.js";
import { registerWidget, renderTable, visibleCols, columnsSchema, bar } from "/static/dash-registry.js";

const columns = [
  { key: "user", label: "user", render: (r) => `<b>${esc(r.user || "— unassigned —")}</b>` },
  { key: "hint", label: "token", cls: "muted", render: (r) => (r.tokens_count
    ? `${r.tokens_count} token(s)`
    : `<code>${esc(r.hint || r.token_id)}</code>`) },
  { key: "requests", label: "req", render: (r) => r.requests ?? 0 },
  { key: "prompt", label: "prompt", render: (r) => fmtCompact(r.prompt) },
  { key: "completion", label: "out", render: (r) => fmtCompact(r.completion) },
  { key: "tokens", label: "tokens", render: (r) => `<b>${fmtCompact(r.tokens)}</b> ${bar(r.tokens, r.peak || 1)}` },
  { key: "share", label: "share", cls: "muted", render: (r) => (r.share == null ? "—" : fmtPct(r.share)) },
];

registerWidget("usage", {
  title: "Token usage",
  size: { w: 6, h: 5 },
  describe: "spent tokens per user/key for a window (today or the month), with shares",
  columns,
  schema() {
    return [
      { key: "window", label: "window", type: "select", options: ["today", "month"], def: "today" },
      // By user, or by token (one row per key).
      { key: "group", label: "group by", type: "select", options: ["user", "token"], def: "user" },
      { key: "limit", label: "rows", type: "number", def: 12 },
      columnsSchema(columns),
    ];
  },
  mount(body, settings) {
    const window = settings.window || "today";
    const groupBy = settings.group || "user";
    const limit = Math.max(3, Math.min(50, Number(settings.limit) || 12));
    return {
      update() {
        // pollUsage keeps one payload per window; the widget only renders.
        const payload = S.usageByWindow.get(window) || null;
        if (!payload) {
          body.innerHTML = `<div class="muted">loading token usage…</div>`;
          return;
        }
        if (payload.store === false) {
          body.innerHTML = `<div class="muted">${esc(payload.message || "no shared store")}</div>`;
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
        const shown = visibleCols(columns, settings);
        const tableSettings = groupBy === "token" && !shown.some((c) => c.key === "hint")
          ? { ...settings, columns: [...shown.map((c) => c.key), "hint"] }
          : settings;
        body.innerHTML = `<div class="row" style="margin-bottom:4px">
            <span class="muted">${esc(window === "month" ? "this month · UTC" : "today · UTC")}</span>
            <span class="pill">${groupBy === "user" ? "by user" : "by token"}</span>
            <span class="muted">·</span><span>${fmtCompact(total.tokens)} tok</span>
            <span class="muted">·</span><span class="muted">${fmtCompact(total.completion)} out / ${fmtCompact(total.prompt)} in</span>
            <span class="muted">·</span><span class="muted">${total.requests ?? 0} req</span>
          </div>` + renderTable(columns, tableSettings, rows, "no usage in this window");
      },
    };
  },
});
