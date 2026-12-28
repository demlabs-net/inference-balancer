/* Admin "Diagnostics" tab: balancer cards, shared store state, per-node poll
 * table, the admin audit log and config backups with rollback. */

import { esc } from "/static/ui.js";
import { C, api, toast, setHtml, waitForRestart } from "/static/admin-core.js";
import { registerTab } from "/static/admin-tabs.js";

const $ = (sel) => document.querySelector(sel);

function renderDiagnostics() {
  if (!C.state) return;
  const cards = [
    ["version", C.state.version],
    ["uptime", Math.floor((C.state.uptime_s || 0) / 60) + " min"],
    ["queue", C.state.queue_waiting ?? 0],
    ["paused", C.state.paused ? "yes" : "no"],
    ["config", C.state.config_path || "—"],
    ["backups", (C.state.backups || []).length],
  ];
  setHtml("#diagCards", cards.map(([k, v]) =>
    `<div class="cell"><div class="k">${esc(k)}</div><div class="v">${esc(v)}</div></div>`).join(""));
  const st = C.state.store || {};
  const storeCards = st.bucket
    ? [
        ["bucket", st.bucket],
        ["this node", st.node_id || "—"],
        ["state", st.connected ? "connected" : "DISCONNECTED"],
        ["revision", st.revision ?? 0],
        ["nodes", st.backends ?? 0],
        ["users / tokens", `${st.users ?? 0} / ${st.tokens ?? 0}`],
        ["servers", (st.servers || []).length],
        ["cache", st.cache_path ? "on disk" : "none"],
      ]
    : [
        ["mode", "file"],
        ["config", C.state.config_path || "—"],
      ];
  setHtml("#storeCards", storeCards.map(([k, v]) =>
    `<div class="cell"><div class="k">${esc(k)}</div><div class="v">${esc(v)}</div></div>`).join(""));
  $("#storeNote").innerHTML = st.bucket
    ? (st.connected
        ? `Every balancer reads this bucket: a save here is live on the fleet in about a second. Servers: ${esc((st.servers || []).join(", "))}${st.error ? " · last error: " + esc(st.error) : ""}`
        : `The store is unreachable (${esc(st.error || "no error reported")}); this balancer keeps serving from the last snapshot and changes cannot be saved until it returns.`)
    : "No <code>store</code> section: this balancer saves its own config.json and needs a restart to apply it.";
  setHtml("#diagRows", (C.state.backends || []).map((b) => `
    <tr><td><b>${esc(b.name)}</b> <span class="muted">${esc(b.kind)}</span></td>
      <td class="${b.up ? "ok" : "bad"}">${b.up ? "up" : "down"}</td>
      <td class="${b.draining ? "warnc" : "muted"}">${b.draining ? "yes" : "no"}</td>
      <td>${b.inflight ?? 0}</td><td>${b.serving ?? 0}</td><td>${b.max_context || "—"}</td>
      <td>${b.checked_ago_s != null ? b.checked_ago_s.toFixed(1) + "s" : "—"}</td>
      <td class="bad">${esc(b.error || "")}</td></tr>`).join("")
    || `<tr><td colspan="8" class="muted">no nodes</td></tr>`);
  setHtml("#auditRows", (C.state.admin_log || []).map((e) => `
    <tr><td>${new Date((e.at || 0) * 1000).toLocaleString()}</td>
      <td class="${e.action === "login_failed" ? "bad" : e.action === "token_rejected" ? "warnc" : "muted"}">${esc(e.action)}</td>
      <td class="muted">${esc(JSON.stringify(e.details || {}))}</td></tr>`).join("")
    || `<tr><td colspan="3" class="muted">no admin actions yet</td></tr>`);
  setHtml("#backupRows", (C.state.backups || []).map((b) => `
    <tr><td>${esc(b.file)}</td><td>${b.bytes}</td>
      <td>${new Date((b.at || 0) * 1000).toLocaleString()}</td>
      <td><button class="danger" data-rollback="${esc(b.file)}" title="Restore this config and restart">rollback</button></td></tr>`).join("")
    || `<tr><td colspan="4" class="muted">no backups yet</td></tr>`);
}

registerTab({
  id: "diagnostics",
  title: "Diagnostics",
  order: 40,
  mount(section) {
    section.innerHTML = `
    <div class="panel">
      <h2>Balancer</h2>
      <div class="kv" id="diagCards"></div>
    </div>
    <div class="panel">
      <h2>Shared store</h2>
      <div class="kv" id="storeCards"></div>
      <div class="muted" id="storeNote" style="margin-top:6px"></div>
    </div>
    <div class="panel">
      <h2>Nodes</h2>
      <table><thead><tr><th>node</th><th>up</th><th>draining</th><th>inflight</th><th>serving</th><th>context</th><th>poll</th><th>error</th></tr></thead>
        <tbody id="diagRows"></tbody></table>
    </div>
    <div class="panel">
      <h2>Admin audit log</h2>
      <div class="muted">Passwords and keys are never written here.</div>
      <table><thead><tr><th>time</th><th>action</th><th>details</th></tr></thead><tbody id="auditRows"></tbody></table>
    </div>
    <div class="panel">
      <h2>Config backups</h2>
      <div class="muted">A backup is written before every save or rollback. The balancer prunes its own files to the last ten; backups created by a deploy are left alone.</div>
      <table><thead><tr><th>file</th><th>size</th><th>time</th><th></th></tr></thead><tbody id="backupRows"></tbody></table>
    </div>`;

    // Rollback buttons live in a re-rendered table: delegate from the table.
    section.querySelector("#backupRows").addEventListener("click", async (ev) => {
      const btn = ev.target.closest("button[data-rollback]");
      if (!btn) return;
      if (!confirm("Restore " + btn.dataset.rollback + " and restart?")) return;
      try {
        await api("/api/admin/rollback", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ file: btn.dataset.rollback }) });
        waitForRestart();
      } catch (e) { toast(String(e.message || e), true); }
    });
  },
  refresh: renderDiagnostics,
});
