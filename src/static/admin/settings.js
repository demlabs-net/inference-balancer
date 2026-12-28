/* Admin "Settings" tab: routing/limits form, dashboard token, admin password,
 * fleet peers — plus the raw config editor (validate / load / use). */

import { C, api, showErr, showOk, storeMode, saveConfig } from "/static/admin-core.js";
import { registerTab, refreshTab } from "/static/admin-tabs.js";

const $ = (sel) => document.querySelector(sel);

function renderSettings() {
  const c = C.draft || {};
  $("#sPeers").value = (c.peers || []).join("\n");
  $("#sListen").value = c.listen || "0.0.0.0";
  $("#sPort").value = c.port || 20129;
  $("#sPoll").value = c.poll_interval_s ?? 1;
  $("#sSticky").value = c.stick_ttl_s ?? 1800;
  $("#sQueue").value = c.queue_timeout_s ?? 1800;
  $("#sCooldown").value = c.down_cooldown_s ?? 10;
  $("#sConnect").value = c.connect_timeout_s ?? 5;
  $("#sRead").value = c.read_timeout_s ?? 1800;
  $("#sToken").value = c.dashboard_token || "";
  $("#sAdminPw").value = c.admin_password || "";
  const live = storeMode();
  $("#saveSettingsBtn").textContent = live ? "save & apply (fleet-wide)" : "save settings";
  $("#applySettingsBtn").style.display = live ? "none" : "";
  $("#settingsNote").innerHTML = live
    ? "Saved into the shared store and applied on every balancer without a restart; only listen/port take effect after a restart."
    : "Saved into the same config file; structural changes (listen/port/token) take effect after a restart.";
}

function renderRaw() {
  $("#rawConfig").value = JSON.stringify(C.draft, null, 2);
}

function saveSettings(apply) {
  C.draft.peers = String($("#sPeers").value || "")
    .split("\n").map((line) => line.trim()).filter(Boolean);
  C.draft.listen = $("#sListen").value.trim() || "0.0.0.0";
  C.draft.port = Number($("#sPort").value || 20129);
  C.draft.poll_interval_s = Number($("#sPoll").value || 1);
  C.draft.stick_ttl_s = Number($("#sSticky").value || 0);
  C.draft.queue_timeout_s = Number($("#sQueue").value || 0);
  C.draft.down_cooldown_s = Number($("#sCooldown").value || 0);
  C.draft.connect_timeout_s = Number($("#sConnect").value || 0);
  C.draft.read_timeout_s = Number($("#sRead").value || 0);
  const token = $("#sToken").value.trim();
  if (token) C.draft.dashboard_token = token; else delete C.draft.dashboard_token;
  const adminPw = $("#sAdminPw").value.trim();
  if (adminPw) C.draft.admin_password = adminPw; else delete C.draft.admin_password;
  C.dirty = true;
  renderRaw();
  saveConfig(apply);
}

registerTab({
  id: "settings",
  title: "Settings",
  order: 20,
  mount(section) {
    section.innerHTML = `
    <div class="panel">
      <h2>Routing and limits</h2>
      <div class="grid3">
        <div class="field"><label>Listen address <span class="hint" data-tip="Interface for the balancer itself. Requires restart.">?</span></label><input id="sListen"></div>
        <div class="field"><label>Port <span class="hint" data-tip="TCP port for the balancer API. Requires restart.">?</span></label><input id="sPort" type="number"></div>
        <div class="field"><label>Poll interval, s <span class="hint" data-tip="How often each node's telemetry is read. 1s is a good default.">?</span></label><input id="sPoll" type="number" step="0.1" min="0.2"></div>
        <div class="field"><label>Sticky TTL, s <span class="hint" data-tip="How long a conversation stays pinned to its node to reuse its prompt/prefix cache. 1800s default.">?</span></label><input id="sSticky" type="number" min="0"></div>
        <div class="field"><label>Queue timeout, s <span class="hint" data-tip="How long a request may wait in the balancer queue for a free slot before 504. The request is never sent to a busy engine.">?</span></label><input id="sQueue" type="number" min="0"></div>
        <div class="field"><label>Down cooldown, s <span class="hint" data-tip="After a failed request the node is skipped this long while health probes decide whether it recovered.">?</span></label><input id="sCooldown" type="number" min="0"></div>
        <div class="field"><label>Connect timeout, s <span class="hint" data-tip="TCP/socket connect timeout to a node.">?</span></label><input id="sConnect" type="number" min="0"></div>
        <div class="field"><label>Read timeout, s <span class="hint" data-tip="How long a streaming response may stay idle before it is considered failed.">?</span></label><input id="sRead" type="number" min="0"></div>
        <div class="field"><label>Dashboard token <span class="hint" data-tip="Protects /dashboard and /api/dashboard with a token (URL ?token=..., cookie, or Authorization: Bearer). Empty = open. Changing it requires restart and ?token= on the new URL.">?</span></label><input id="sToken" type="password" placeholder="*** = keep current, empty = open"></div>
        <div class="field"><label>Admin password <span class="hint" data-tip="Password-only login for /admin (no username). Empty = admin open (dashboard token still applies). Changing it requires restart; sessions end on restart.">?</span></label><input id="sAdminPw" type="password" placeholder="*** = keep current, empty = no password"></div>
      </div>
      <div class="field" style="margin-top:8px">
        <label>Fleet peers <span class="hint" data-tip="Other balancers of this fleet, one URL per line (http://host:20129). The roster is shared: every node polls the others for queue, health and history, and skips its own entry. Empty = stand-alone balancer.">?</span></label>
        <textarea id="sPeers" rows="3" placeholder="http://10.0.44.6:20129&#10;http://10.0.44.10:20129"></textarea>
      </div>
      <div class="row" style="margin-top:8px">
        <button id="saveSettingsBtn" class="primary">save settings</button>
        <button id="applySettingsBtn" class="warn">apply &amp; restart</button>
      </div>
      <div class="muted" id="settingsNote" style="margin-top:6px"></div>
    </div>
    <div class="panel">
      <h2>Raw config (advanced)</h2>
      <div class="muted">The exact JSON written to disk. Useful for fields the forms do not expose; validate before applying.</div>
      <textarea id="rawConfig" spellcheck="false"></textarea>
      <div class="row">
        <button id="validateRawBtn">validate</button>
        <button id="loadRawBtn">load from file</button>
        <button id="useRawBtn" class="primary">use this JSON</button>
      </div>
      <div id="rawErr" class="errbox"></div>
    </div>`;

    $("#saveSettingsBtn").addEventListener("click", () => saveSettings(false));
    $("#applySettingsBtn").addEventListener("click", () => {
      const confirmText = storeMode()
        ? "Save the config into the shared store? Every balancer applies it in about a second; nothing restarts."
        : "Save the config and restart the balancer? In-flight requests will be interrupted.";
      if (confirm(confirmText)) saveSettings(true);
    });

    $("#validateRawBtn").addEventListener("click", async () => {
      $("#rawErr").style.display = "none";
      try {
        const cfg = JSON.parse($("#rawConfig").value);
        const r = await api("/api/admin/validate", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(cfg) });
        if (r.ok) showOk("config is valid" + ((r.warnings || []).length ? "\nwarnings: " + r.warnings.join("; ") : ""));
        else showErr((r.errors || []).join("\n"));
      } catch (e) { showErr("invalid JSON: " + (e.message || e)); }
    });
    $("#useRawBtn").addEventListener("click", () => {
      try {
        const cfg = JSON.parse($("#rawConfig").value);
        C.draft = cfg;
        if (!C.draft.backends) C.draft.backends = [];
        C.dirty = true;
        refreshTab("nodes");
        renderSettings();
        showOk("raw JSON loaded into the editor");
      } catch (e) { showErr("invalid JSON: " + (e.message || e)); }
    });
    $("#loadRawBtn").addEventListener("click", () => {
      C.draft = JSON.parse(JSON.stringify(C.state.config || {}));
      if (!C.draft.backends) C.draft.backends = [];
      C.dirty = true;
      renderRaw();
      refreshTab("nodes");
      renderSettings();
      showOk("loaded the file on disk");
    });

    // Edits mark the draft dirty so the 5 s poll cannot refill the fields.
    section.querySelectorAll("input, textarea, select").forEach((el) => {
      el.addEventListener("input", () => { C.dirty = true; });
      el.addEventListener("change", () => { C.dirty = true; });
    });
  },
  refresh() {
    renderSettings();
    renderRaw();
  },
});
