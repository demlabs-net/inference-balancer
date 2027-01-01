/* Admin "Nodes" tab: the backend roster table, the node editor (add/edit,
 * check connection), and the apply / restart / pause / sticky controls. */

import { esc } from "/static/ui.js";
import {
  C, api, toast, showErr, setHtml, splitList, nodeType, backendFromRuntime,
  storeMode, saveConfig, waitForRestart, loadState,
} from "/static/admin-core.js";
import { registerTab, refreshTab } from "/static/admin-tabs.js";

function transportOf(b) {
  return b.base_url && (b.base_url.startsWith("unix:") || b.base_url.startsWith("ipc:")) ? "unix" : "http";
}
function endpointOf(b) { return b.base_url || ""; }
function slotsOf(b) {
  const rt = backendFromRuntime(b.name) || {};
  return typeof rt.slots === "number" && rt.slots > 0 ? rt.slots : "auto";
}

const $ = (sel) => document.querySelector(sel);

function renderNodes() {
  const runtime = new Map((C.state.backends || []).map((b) => [b.name, b]));
  const rows = (C.draft.backends || []).map((b, i) => {
    const rt = runtime.get(b.name) || {};
    const up = rt.up === true;
    const enabled = rt.enabled !== false;
    const drain = rt.draining === true;
    const models = (rt.models || []).slice(0, 3).join(", ");
    return `<tr>
      <td><b>${esc(b.name)}</b>${b.label ? ` <span class="muted">${esc(b.label)}</span>` : ""}${b.compute_node ? ` <span class="muted"> · node: ${esc(b.compute_node)}</span>` : ""}</td>
      <td>${esc(b.kind || "")}${nodeType(b.kind).protocol !== b.kind ? `<span class="muted"> · ${esc(nodeType(b.kind).protocol)}</span>` : ""}${b.unified_memory === true ? `<span class="muted"> · unified</span>` : b.unified_memory === false ? `<span class="muted"> · discrete</span>` : ""}</td>
      <td>${b.base_url && (b.base_url.startsWith("unix:") || b.base_url.startsWith("ipc:")) ? "IPC" : "network"}</td>
      <td class="mono">${esc(b.base_url || "")}</td>
      <td class="mono">${slotsOf(b)}</td>
      <td class="mono">${b.priority || 0}</td>
      <td><span class="pill ${!enabled ? "down" : drain ? "drain" : up ? "up" : "down"}">${!enabled ? "disabled" : drain ? "drained" : up ? "up" : "down"}</span>
        ${rt.checked_ago_s != null ? `<span class="muted"> ${rt.checked_ago_s.toFixed(1)}s</span>` : ""}</td>
      <td class="muted">${esc(models)}${(rt.models || []).length > 3 ? " …" : ""}</td>
      <td>
        <a class="pill" href="/node/${encodeURIComponent(b.name)}/" target="_blank" rel="noreferrer"
           title="Open the engine's own UI/API through the balancer (works for IPC nodes too)">open</a>
        <button data-act="test" data-i="${i}" title="Probe this node now">check</button>
        <button data-act="toggle" data-i="${i}" data-name="${esc(b.name)}" class="${enabled ? "danger" : ""}"
          title="${enabled ? "Stop routing to this node and persist it in the config" : "Enable this node again and persist it"}">${enabled ? "disable" : "enable"}</button>
        <button data-act="drain" data-i="${i}" data-name="${esc(b.name)}" title="Stop admitting new requests to this node">${drain ? "undrain" : "drain"}</button>
        <button data-act="edit" data-i="${i}">edit</button>
        <button class="danger" data-act="remove" data-i="${i}">remove</button>
      </td></tr>`;
  });
  setHtml("#nodeRows", rows.join("") || `<tr><td colspan="9" class="muted">no nodes configured</td></tr>`);
  $("#runtimeNote").textContent = `${(C.draft.backends || []).length} nodes · paused=${C.state.paused ? "yes" : "no"} · queue=${C.state.queue_waiting ?? 0}`;
  $("#pauseBtn").textContent = C.state.paused ? "resume admissions" : "pause admissions";
  $("#pauseBtn").className = C.state.paused ? "warn" : "";
  // Wording follows the mode: "apply & restart" is a lie once the store is the
  // source of truth, and so is "in-flight requests will be interrupted".
  const live = storeMode();
  for (const id of ["#applyBtn", "#applyBtn2"]) {
    const el = $(id);
    if (el) el.textContent = live ? "save & apply (fleet-wide)" : "apply & restart";
  }
  $("#nodesNote").innerHTML = live
    ? "Each row is one backend the balancer can route to. Tests: <b>check</b> probes the node live. Edits are local until <b>save &amp; apply</b>, which writes the shared store and reaches every balancer in about a second — no restart."
    : "Each row is one backend the balancer can route to. Tests: <b>check</b> probes the node live. Edits are local until <b>apply &amp; restart</b>.";
  $("#applyNote").innerHTML = live
    ? "Store mode: the config lives in the bucket as the fleet's source of truth. Saving applies it live on every balancer; only <b>listen/port</b> needs a restart."
    : "File mode: no shared store configured, this balancer saves its own config.json and restarts to apply it.";
}

function fillKindSelect(selected) {
  const sel = $("#fKind");
  sel.innerHTML = C.nodeTypes.map((t) => `<option value="${esc(t.id)}">${esc(t.title)}</option>`).join("");
  sel.value = selected || (C.nodeTypes[0] && C.nodeTypes[0].id) || "strata";
  sel.onchange = () => {
    const t = C.nodeTypes.find((x) => x.id === sel.value);
    if (t && t.unified && !$("#fUnified").value) $("#fUnified").value = "true";
  };
}

function openEditor(index) {
  C.editing = index;
  const b = index == null
    ? { name: "", kind: (C.nodeTypes[0] || {}).id || "strata", base_url: "http://127.0.0.1:8000", label: "", max_context: 0, hw_url: "", api_key: "" }
    : (C.draft.backends[index] || {});
  const transport = transportOf(b);
  $("#editorTitle").textContent = index == null ? "Add node" : "Edit node — " + (b.name || "");
  fillKindSelect(b.kind);
  $("#fName").value = b.name || "";
  $("#fTransport").value = transport;
  $("#fEndpoint").value = endpointOf(b);
  $("#fPriority").value = b.priority || 0;
  $("#fCompute").value = b.compute_node || "";
  $("#fSlots").value = b.engine_slots || 0;
  $("#fLabel").value = b.label || "";
  $("#fModels").value = (b.models || []).join(", ");
  $("#fModelMap").value = Object.entries(b.model_map || {}).map(([from, to]) => `${from}: ${to}`).join("\n");
  $("#fCloud").checked = b.cloud === true || b.kind === "cloud";
  $("#fVision").checked = b.vision === true;
  $("#fCtxSlots").value = (b.context_slots || []).map((r) => `${r.min_tokens}: ${r.slots}`).join("\n");
  $("#fMaxCtx").value = b.max_context || 0;
  $("#fHw").value = b.hw_url || "";
  $("#fRequests").value = b.requests_url || "";
  $("#fTelemetryToken").value = b.telemetry_token || "";
  $("#fUnified").value = b.unified_memory === true ? "true" : b.unified_memory === false ? "false" : "";
  $("#fKey").value = b.api_key || "";
  updateEndpointHint();
  $("#editorErr").style.display = "none";
  $("#testResult").textContent = "";
  $("#editorPanel").style.display = "block";
  $("#editorPanel").scrollIntoView({ behavior: "smooth", block: "nearest" });
}

function closeEditor() {
  $("#editorPanel").style.display = "none";
  C.editing = null;
}

function isEditorOpen() {
  return $("#editorPanel") && $("#editorPanel").style.display === "block";
}

function updateEndpointHint() {
  const unix = $("#fTransport").value === "unix";
  const ep = $("#fEndpoint");
  ep.placeholder = unix ? "unix:/run/inference.sock" : "http://127.0.0.1:8000";
  if (unix && ep.value.startsWith("http")) ep.value = "unix:/run/inference.sock";
  if (!unix && ep.value.startsWith("unix:")) ep.value = "http://127.0.0.1:8000";
}

function collectNode() {
  const transport = $("#fTransport").value;
  let ep = $("#fEndpoint").value.trim();
  if (transport === "unix" && !ep.startsWith("unix:") && !ep.startsWith("ipc:")) ep = "unix:" + ep;
  const node = {
    name: $("#fName").value.trim(),
    kind: $("#fKind").value,
    base_url: ep,
    priority: Number($("#fPriority").value || 0),
    compute_node: $("#fCompute").value.trim() || undefined,
    engine_slots: Number($("#fSlots").value || 0) || undefined,
    label: $("#fLabel").value.trim() || undefined,
    max_context: Number($("#fMaxCtx").value || 0) || undefined,
    hw_url: $("#fHw").value.trim() || undefined,
    requests_url: $("#fRequests").value.trim() || undefined,
    telemetry_token: $("#fTelemetryToken").value || undefined,
    unified_memory: $("#fUnified").value === "" ? undefined : $("#fUnified").value === "true",
    api_key: $("#fKey").value || undefined,
    models: splitList($("#fModels").value),
    model_map: parseModelMap($("#fModelMap").value),
    cloud: $("#fCloud").checked || $("#fKind").value === "cloud" ? true : undefined,
    vision: $("#fVision").checked || undefined,
    context_slots: parseContextSlots($("#fCtxSlots").value),
  };
  Object.keys(node).forEach((k) => { if (node[k] === undefined) delete node[k]; });
  return node;
}

/// "from: to" per line → object; blank lines are ignored.
function parseModelMap(text) {
  const map = {};
  for (const line of String(text || "").split("\n")) {
    const trimmed = line.trim();
    if (!trimmed) continue;
    const [from, ...rest] = trimmed.split(":");
    const to = rest.join(":").trim();
    if (from.trim() && to) map[from.trim()] = to;
  }
  return Object.keys(map).length ? map : undefined;
}

/// "min_tokens: slots" per line -> [{min_tokens, slots}]; blank lines ignored.
function parseContextSlots(text) {
  const rows = [];
  for (const line of String(text || "").split("\n")) {
    const m = line.trim().match(/^(\d+)\s*:\s*(\d+)$/);
    if (m) rows.push({ min_tokens: Number(m[1]), slots: Number(m[2]) });
  }
  rows.sort((a, b) => a.min_tokens - b.min_tokens);
  return rows.length ? rows : undefined;
}

function saveNode() {
  const node = collectNode();
  if (!node.name) { $("#editorErr").textContent = "Name is required"; $("#editorErr").style.display = "block"; return; }
  if (!C.draft.backends) C.draft.backends = [];
  const clash = C.draft.backends.findIndex((b, i) => b.name === node.name && i !== C.editing);
  if (clash >= 0) { $("#editorErr").textContent = "Another node already uses this name"; $("#editorErr").style.display = "block"; return; }
  if (C.editing == null) C.draft.backends.push(node);
  else C.draft.backends[C.editing] = Object.assign({}, C.draft.backends[C.editing], node);
  closeEditor();
  C.dirty = true;
  renderNodes();
  refreshTab("settings");   // raw JSON follows the draft
  toast(storeMode() ? "node saved locally — save & apply to roll it out" : "node saved locally — press apply & restart to activate");
}

registerTab({
  id: "nodes",
  title: "Nodes",
  order: 10,
  mount(section) {
    section.innerHTML = `
    <div class="panel">
      <div class="row">
        <h2 style="margin:0 auto 0 0">Nodes — inference backends</h2>
        <button id="addNodeBtn" class="primary" title="Add a new engine to the routing pool">+ add node</button>
        <button id="applyBtn" class="warn" title="Save the edited config and restart the balancer (about 5 seconds of downtime)">apply &amp; restart</button>
      </div>
      <div class="muted" style="margin:6px 0" id="nodesNote"></div>
      <table>
        <thead><tr><th>node</th><th>type</th><th>transport</th><th>endpoint</th><th>slots live</th><th>prio</th><th>status</th><th>models</th><th>actions</th></tr></thead>
        <tbody id="nodeRows"></tbody>
      </table>
    </div>

    <div class="panel" id="editorPanel" style="display:none">
      <h2 id="editorTitle">Node editor</h2>
      <div class="grid3">
        <div class="field"><label>Name <span class="hint" data-tip="Short unique name used in logs, routing and the dashboard (letters, digits, '-', '_', '.').">?</span></label>
          <input id="fName" placeholder="swarm-0"></div>
        <div class="field"><label>Type <span class="hint" data-tip="Wire protocol family. Strata/Inference Server expose /v1/status and JSON /metrics; vLLM/LM Studio/MLX-VLM/HyperQwen/OpenAI use /v1/models and optional Prometheus /metrics.">?</span></label>
          <select id="fKind"></select></div>
        <div class="field"><label>Transport <span class="hint" data-tip="Network = http(s):// URL. IPC = HTTP over a local Unix domain socket (unix:/run/name.sock), no TCP port needed.">?</span></label>
          <select id="fTransport"><option value="http">Network (http/https)</option><option value="unix">Local IPC (Unix socket)</option></select></div>
        <div class="field" id="endpointField"><label>Endpoint <span class="hint" data-tip="Base URL without /v1: http://host:port or https://host. For IPC use the socket path, e.g. unix:/run/inference.sock.">?</span></label>
          <input id="fEndpoint" placeholder="http://127.0.0.1:8000"></div>
        <div class="field"><label>Priority <span class="hint" data-tip="Higher priority wins for new conversations when several nodes have a free slot. Stickiness still keeps an existing conversation where it is. 0 = normal.">?</span></label>
          <input id="fPriority" type="number" min="0" max="1000" value="0"></div>
        <div class="field"><label>Compute node <span class="hint" data-tip="Physical machine this engine runs on. Backends sharing the same name are shown as ONE compute node on the dashboard: one card, its engines listed inside, the machine hardware once. Empty = the engine is its own node.">?</span></label>
          <input id="fCompute" placeholder="Mac Studio"></div>
        <div class="field"><label>Engine slots pin <span class="hint" data-tip="Pin the slot count for an engine that reports capacity nowhere (e.g. muse: /health is just status ok and there is no /metrics). 0 = discover live: sidecar /hw, then engine /health, then vLLM KV metrics. Any live source still wins over the pin.">?</span></label>
          <input id="fSlots" type="number" min="0" value="0"></div>
        <div class="field"><label>Model label <span class="hint" data-tip="Optional display/model group name used by the dashboard. Empty = use the first model the node advertises.">?</span></label>
          <input id="fLabel" placeholder="model-0"></div>
        <div class="field"><label>Static models <span class="hint" data-tip="Cloud providers often expose no /v1/models: list the model ids here (comma-separated). They are advertised and routed exactly like engine-reported ones.">?</span></label>
          <input id="fModels" placeholder="model-0, model-1"></div>
        <div class="field"><label>Model map <span class="hint" data-tip="Client model → upstream model, one per line (client: provider-id). Lets your token model ride on the provider's own id; the response keeps the provider's name.">?</span></label>
          <textarea id="fModelMap" rows="2" placeholder="model-0: vendor/model-0"></textarea></div>
        <div class="field"><label>Cloud node <span class="hint" data-tip="Marks an upstream provider this fleet does not run: the dashboard groups it as a cloud point. Routing is the same as openai.">?</span></label>
          <input type="checkbox" id="fCloud"></div>
        <div class="field"><label>Accepts media (vision) <span class="hint" data-tip="Requests carrying images or video are routed only to nodes with this flag; a text-only engine would burn a slot and answer 400. With no vision node enabled the balancer answers 400 no_vision_backend immediately.">?</span></label>
          <input type="checkbox" id="fVision"></div>
        <div class="field"><label>Long-context slots <span class="hint" data-tip="Optional side pool for long prompts: 'min_tokens:slots' per line, e.g. 20000:2. A request whose prompt estimate reaches min_tokens may use only that many slots of this node, so one long prefill cannot stall every short request.">?</span></label>
          <textarea id="fCtxSlots" rows="2" placeholder="20000: 2"></textarea></div>
        <div class="field"><label>Max context override <span class="hint" data-tip="Only for engines that do not report a context window (LM Studio, MLX-VLM, plain OpenAI). 0 = read from telemetry. Requests longer than this are never routed here.">?</span></label>
          <input id="fMaxCtx" type="number" min="0" value="0"></div>
        <div class="field"><label>Hardware telemetry URL <span class="hint" data-tip="Optional JSON endpoint returning cpu/ram/gpu/temp/power for the dashboard (see telemetry/hw.py). Leave empty if the engine reports its own.">?</span></label>
          <input id="fHw" placeholder="http://host:8097/hw"></div>
        <div class="field"><label>Request telemetry URL <span class="hint" data-tip="Optional JSON array of completed requests from an engine-log sidecar. Fills per-request cached tokens, TTFT, decode rate and finish reason.">?</span></label>
          <input id="fRequests" placeholder="http://host:8097/requests"></div>
        <div class="field"><label>Telemetry token <span class="hint" data-tip="Optional bearer token for hw_url/requests_url. \${ENV_NAME} is resolved from /etc/inference-balancer.env; keep the secret out of config.json.">?</span></label>
          <input id="fTelemetryToken" type="password" placeholder="*** = keep current, empty = remove"></div>
        <div class="field"><label>Memory model <span class="hint" data-tip="Auto uses telemetry (VRAM and RAM sharing one pool = unified). Force unified for GB10/Apple/Strix Halo if telemetry is partial; force discrete to always show RAM and VRAM separately.">?</span></label>
          <select id="fUnified">
            <option value="">auto-detect</option>
            <option value="true">unified (CPU+GPU shared)</option>
            <option value="false">discrete (separate VRAM)</option>
          </select></div>
        <div class="field"><label>API key <span class="hint" data-tip="Optional bearer token sent to this node on every probe and proxied request. A value like \${ENV_NAME} is resolved from the balancer's environment (/etc/inference-balancer.env), so the config file keeps no secret.">?</span></label>
          <input id="fKey" type="password" placeholder="*** = keep current, empty = remove"></div>
      </div>
      <div class="row" style="margin-top:8px">
        <button id="testNodeBtn" title="Probe the node without saving: /v1/models, plus /v1/status or /metrics">check connection</button>
        <button id="saveNodeBtn" class="primary">save node</button>
        <button id="cancelNodeBtn">cancel</button>
        <span id="testResult" class="muted"></span>
      </div>
      <div id="editorErr" class="errbox"></div>
    </div>

    <div class="panel">
      <h2>Apply / runtime</h2>
      <div class="row">
        <button id="applyBtn2" class="warn" title="Write config.json and restart the balancer">apply &amp; restart</button>
        <button id="restartBtn" class="danger" title="Restart the balancer without saving config changes">restart process</button>
        <button id="pauseBtn" title="Stop admitting new inference requests; in-flight requests finish">pause admissions</button>
        <button id="stickyBtn" title="Forget conversation-to-node pins; clients get rebalanced on their next request">clear sticky</button>
        <span class="muted" id="runtimeNote"></span>
      </div>
      <div class="muted" id="applyNote" style="margin-top:6px"></div>
    </div>`;

    // ── handlers ────────────────────────────────────────────────────────
    $("#addNodeBtn").addEventListener("click", () => openEditor(null));
    $("#saveNodeBtn").addEventListener("click", saveNode);
    $("#cancelNodeBtn").addEventListener("click", closeEditor);
    $("#fTransport").addEventListener("change", updateEndpointHint);

    $("#testNodeBtn").addEventListener("click", async () => {
      const node = collectNode();
      $("#testResult").textContent = "checking…";
      $("#editorErr").style.display = "none";
      try {
        const r = await api("/api/admin/test", {
          method: "POST", headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ node }),
        });
        $("#testResult").innerHTML = r.ok
          ? `<span class="ok">ok</span> · ${r.latency_ms} ms · models: ${esc((r.models || []).join(", ") || "—")}`
          : `<span class="bad">failed</span> · ${esc(r.error || "no models")}`;
      } catch (e) {
        $("#testResult").innerHTML = `<span class="bad">${esc(e.message || e)}</span>`;
      }
    });

    const applyConfirm = () => storeMode()
      ? "Save the config into the shared store? Every balancer applies it in about a second; nothing restarts."
      : "Save the config and restart the balancer? In-flight requests will be interrupted.";
    $("#applyBtn").addEventListener("click", () => { if (confirm(applyConfirm())) saveConfig(true); });
    $("#applyBtn2").addEventListener("click", () => { if (confirm(applyConfirm())) saveConfig(true); });

    $("#nodeRows").addEventListener("click", async (ev) => {
      const btn = ev.target.closest("button[data-act]");
      if (!btn) return;
      const i = Number(btn.dataset.i);
      const act = btn.dataset.act;
      if (act === "edit") return openEditor(i);
      if (act === "remove") {
        if (!confirm("Remove node '" + (C.draft.backends[i] || {}).name + "' from the config?" + (storeMode() ? " Save & apply to roll it out." : " Apply & restart to activate."))) return;
        C.draft.backends.splice(i, 1); C.dirty = true; renderNodes(); refreshTab("settings"); return;
      }
      if (act === "drain") {
        const b = C.draft.backends[i] || {};
        const target = backendFromRuntime(b.name);
        const drain = !(target && target.draining);
        try {
          await api("/api/admin/drain", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ name: b.name, drain }) });
          toast(b.name + (drain ? " drained" : " accepting work again"));
          await loadState();
        } catch (e) { toast(String(e.message || e), true); }
        return;
      }
      if (act === "toggle") {
        const b = C.draft.backends[i] || {};
        const rt = backendFromRuntime(b.name);
        const enabled = !(rt && rt.enabled !== false);
        try {
          const r = await api("/api/admin/enable", {
            method: "POST", headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ name: b.name, enabled }),
          });
          toast(b.name + (enabled ? " enabled" : " disabled") + (r.persisted ? " (saved)" : " (runtime only)"), !r.ok);
          if (!r.persisted) toast("config file not writable: the change is runtime-only", true);
          await loadState();
        } catch (e) { toast(String(e.message || e), true); }
        return;
      }
      if (act === "test") {
        const b = C.draft.backends[i] || {};
        toast("checking " + b.name + "…");
        try {
          const r = await api("/api/admin/test", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ name: b.name }) });
          toast(b.name + ": " + (r.ok ? "ok, " + r.latency_ms + " ms, models " + ((r.models || []).join(", ") || "—") : "failed: " + (r.error || "no models")), !r.ok);
        } catch (e) { toast(String(e.message || e), true); }
      }
    });

    $("#restartBtn").addEventListener("click", async () => {
      if (!confirm("Restart the balancer process now (without saving config)?")) return;
      try { await api("/api/admin/restart", { method: "POST" }); waitForRestart(); }
      catch (e) { showErr(String(e.message || e)); }
    });
    $("#pauseBtn").addEventListener("click", async () => {
      try {
        const r = await api("/api/admin/pause", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ paused: !C.state.paused }) });
        toast(r.paused ? "admissions paused" : "admissions resumed");
        await loadState();
      } catch (e) { toast(String(e.message || e), true); }
    });
    $("#stickyBtn").addEventListener("click", async () => {
      try { await api("/api/admin/sticky/clear", { method: "POST" }); toast("sticky conversations cleared"); await loadState(); }
      catch (e) { toast(String(e.message || e), true); }
    });

    // Any edit in the editor marks the draft dirty: the 5 s poll must not
    // refill the forms (and inputs) underneath the user.
    section.querySelectorAll("#editorPanel input, #editorPanel select, #editorPanel textarea").forEach((el) => {
      el.addEventListener("input", () => { C.dirty = true; });
      el.addEventListener("change", () => { C.dirty = true; });
    });

    // ESC closes the editor panel.
    document.addEventListener("keydown", (event) => {
      if (event.key === "Escape" && isEditorOpen()) closeEditor();
    });
  },
  refresh: renderNodes,
  pollGuard: isEditorOpen,
});

/// Used by main.js for the /admin#add deep link.
export { openEditor };
