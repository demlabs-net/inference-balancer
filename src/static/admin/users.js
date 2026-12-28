/* Admin "Users & tokens" tab: auth mode, fleet model-lane defaults, users CRUD
 * and tokens CRUD (create/edit/rotate/delete/filter). Secrets are shown once
 * and copied via IBUI.copy. */

import { esc, copy } from "/static/ui.js";
import { C, api, toast, showErr, showOk, setHtml, splitList } from "/static/admin-core.js";
import { registerTab } from "/static/admin-tabs.js";

const $ = (sel) => document.querySelector(sel);

// ── small parse/format helpers ──────────────────────────────────────────

function numOrZero(text) {
  const value = Number(text);
  return Number.isFinite(value) && value > 0 ? value : 0;
}

/// "model-0: 2" per line -> {model-0: 2}. Zero is allowed: it is an
/// explicit "no cap" that overrides a fleet default.
function parseLanes(text) {
  const out = {};
  for (const raw of String(text || "").split("\n")) {
    const line = raw.trim();
    if (!line) continue;
    const match = line.match(/^(.+?)\s*[:=]\s*(\d+)$/);
    if (match) out[match[1].trim()] = Number(match[2]);
  }
  return out;
}

function formatLanes(map) {
  return Object.entries(map || {}).map(([model, lanes]) => `${model}: ${lanes}`).join("\n");
}

function lanesSummary(map) {
  const rows = Object.entries(map || {});
  if (!rows.length) return "default";
  return rows.map(([model, lanes]) => `${model}: ${lanes}`).join(" · ");
}

function lanesNowSummary(map) {
  const rows = Object.entries(map || {}).filter(([, lanes]) => lanes);
  return rows.length ? rows.map(([model, lanes]) => `${model}: ${lanes}`).join(" · ") : "—";
}

/// The first malformed "model: lanes" line, or null. Silent dropping would
/// let a typo look like a saved cap that never applies.
function lanesInvalid(text) {
  const bad = String(text || "").split("\n").map((line) => line.trim()).filter(Boolean)
    .find((line) => !/^(.+?)\s*[:=]\s*(\d+)$/.test(line));
  return bad || null;
}

// ── secret box ──────────────────────────────────────────────────────────

function showSecret(label, token, autoCopy) {
  const box = $("#tokenSecret");
  box.style.display = "block";
  box.innerHTML = `<b>${esc(label)}</b> <code>${esc(token)}</code> <button id="copySecretBtn">copy</button> <span class="muted">shown once — store it now</span>`;
  $("#copySecretBtn").addEventListener("click", async () => {
    const ok = await copy(token);
    toast(ok ? "token copied to the clipboard" : "copy failed — select the token and press Ctrl+C", !ok);
  });
  // A freshly created/rotated token is useless if it is not saved, so put it
  // on the clipboard right away (and say whether that worked).
  if (autoCopy !== false) {
    copy(token).then((ok) => {
      if (ok) toast("fresh token copied to the clipboard — paste it somewhere safe");
    });
  }
}

// ── loading + rendering ─────────────────────────────────────────────────

async function loadUsers() {
  if (!C.state || !C.state.store || !C.state.store.bucket) {
    $("#userRows").innerHTML = '<tr><td colspan="9" class="muted">this balancer runs without a shared store: users and tokens are unavailable</td></tr>';
    $("#tokenRows").innerHTML = '<tr><td colspan="13" class="muted">—</td></tr>';
    return;
  }
  try {
    C.usersData = await api("/api/admin/users");
  } catch (e) {
    showErr("cannot load users: " + (e.message || e));
    return;
  }
  const users = C.usersData.users || [];
  const mode = C.usersData.auth_mode || "open";
  $("#authMode").value = mode;
  $("#authModeHint").textContent = mode === "token" ? "every call needs a token" : "anonymous calls are allowed; recognised tokens still get their limits";
  const select = $("#tokUser");
  const keep = select.value;
  select.innerHTML = '<option value="">— unassigned —</option>' +
    users.map((u) => `<option value="${esc(u.name)}">${esc(u.display || u.name)}</option>`).join("");
  select.value = keep;

  // Fleet-wide defaults for the lane caps (live, no restart).
  $("#lanesDefault").value = C.usersData.model_lanes_default || 0;
  $("#lanesModels").value = formatLanes(C.usersData.model_lanes);
  $("#lanesTotalDefault").value = C.usersData.model_lanes_total_default || 0;
  $("#lanesTotals").value = formatLanes(C.usersData.model_lanes_total);
  $("#lanesPolicy").value = C.usersData.lane_store_policy || "local";
  $("#lanesDegraded").textContent = C.usersData.lane_store_degraded
    ? "⚠ counter store unavailable: fleet caps are degraded right now"
    : "";
  $("#lanesHint").textContent = (C.usersData.model_lanes || C.usersData.model_lanes_default)
    ? "active: " + (C.usersData.model_lanes_default ? `unlisted ≤ ${C.usersData.model_lanes_default}` : "per-model only")
    : "no fleet defaults: lanes are unlimited unless a user sets them";
  const totalNow = lanesNowSummary(C.usersData.model_lanes_total_now);
  $("#lanesTotalNow").textContent = "fleet total now: " + (totalNow === "—" ? "none" : totalNow);
  const anon = C.usersData.anonymous_lanes || [];
  $("#anonLanes").textContent = anon.length
    ? "anonymous right now: " + anon.map((r) => `${r.ip} ${r.model}: ${r.lanes}`).join(" · ")
    : "anonymous right now: none";

  setHtml("#userRows", users.map((u) => {
    const used = (u.tokens || []).reduce((sum, t) => sum + ((t.day && t.day.tokens) || 0), 0);
    return `<tr>
      <td>${esc(u.name)}</td>
      <td class="muted">${esc(u.display || "")}</td>
      <td class="${u.enabled ? "ok" : "bad"}">${u.enabled ? "on" : "off"}</td>
      <td class="muted">${u.commercial ? esc("billed · " + (u.plan || "default")) : "internal"}</td>
      <td>${(u.tokens || []).length}</td>
      <td>${used}</td>
      <td class="muted">${esc(lanesSummary(u.model_lanes))}</td>
      <td class="muted">${esc(lanesNowSummary(u.lanes_now))}</td>
      <td class="row">
        <button data-user-edit="${esc(u.name)}">edit</button>
        <button data-user-toggle="${esc(u.name)}" data-enabled="${u.enabled ? "0" : "1"}">${u.enabled ? "disable" : "enable"}</button>
        <button class="danger" data-user-delete="${esc(u.name)}">delete</button>
      </td></tr>`;
  }).join("") || '<tr><td colspan="9" class="muted">no users yet</td></tr>');

  renderTokenTable();
}

/// Tokens grouped by user, filtered by the box above the table. The user header
/// row carries the group's token count and the tokens used today.
function renderTokenTable() {
  const data = C.usersData || {};
  const filter = String(($("#tokFilter") || {}).value || "").trim().toLowerCase();
  const groups = [];
  for (const u of data.users || []) groups.push({ name: u.name, label: u.display || u.name, enabled: u.enabled !== false, tokens: u.tokens || [] });
  if ((data.unassigned || []).length) groups.push({ name: "", label: "unassigned", enabled: true, tokens: data.unassigned });

  const matches = (t, g) => {
    if (!filter) return true;
    const haystack = [g.label, g.name, t.hint, t.note, (t.models || []).join(" "), (t.backends || []).join(" ")]
      .filter(Boolean).join(" ").toLowerCase();
    return haystack.includes(filter);
  };

  let total = 0;
  let shown = 0;
  const html = [];
  for (const group of groups) {
    total += group.tokens.length;
    const kept = group.tokens.filter((t) => matches(t, group));
    shown += kept.length;
    if (filter && !kept.length) continue;
    const usedToday = group.tokens.reduce((sum, t) => sum + ((t.day && t.day.tokens) || 0), 0);
    html.push(`<tr><td colspan="13" style="background:rgba(56,217,245,.05);color:var(--muted)">
      <b style="color:var(--text)">${esc(group.label)}</b>
      ${group.name && group.label !== group.name ? `<span class="muted">· ${esc(group.name)}</span>` : ""}
      ${group.enabled ? "" : '<span class="pill down">disabled</span>'}
      <span class="muted">· ${group.tokens.length} token(s) · ${usedToday} tokens today</span></td></tr>`);
    for (const t of kept) html.push(tokenRow(t, group.name));
  }
  setHtml("#tokenRows", html.join("") || `<tr><td colspan="13" class="muted">${total ? "nothing matches the filter" : "no tokens yet"}</td></tr>`);
  if ($("#tokSummary")) $("#tokSummary").textContent = filter ? `${shown} of ${total} token(s)` : `${total} token(s) in ${groups.length} group(s)`;
}

function tokenRow(t, groupName) {
  // The API nests tokens under their user without repeating the name.
  const user = t.user || groupName || "";
  return `<tr>
    <td><code>${esc(t.hint)}</code></td>
    <td>${esc(user || "—")}</td>
    <td class="muted">${esc(t.note || "")}</td>
    <td class="${t.enabled ? "ok" : "bad"}">${t.enabled ? "on" : "off"}</td>
    <td class="muted">${esc((t.models || []).join(", ") || "all")}</td>
    <td class="muted">${esc((t.backends || []).join(", ") || "all")}</td>
    <td>${t.rpm || "—"}</td>
    <td>${t.concurrency || "—"}</td>
    <td class="muted">${esc(lanesNowSummary(t.lanes_now))}</td>
    <td>${(t.day && t.day.tokens) || 0}</td>
    <td>${(t.month && t.month.tokens) || 0}</td>
    <td class="muted">${esc(t.last_used || "—")}</td>
    <td class="row">
      <button data-token-edit="${esc(t.id)}">edit</button>
      <button data-token-toggle="${esc(t.id)}" data-enabled="${t.enabled ? "0" : "1"}">${t.enabled ? "disable" : "enable"}</button>
      <button data-token-rotate="${esc(t.id)}">rotate</button>
      <button class="danger" data-token-delete="${esc(t.id)}">delete</button>
    </td></tr>`;
}

// ── token editor ────────────────────────────────────────────────────────

let editingToken = null;

function openTokenEditor(id) {
  // The state nests a token under its user without repeating the name, so the
  // owner has to be recovered from the nesting — otherwise saving the editor
  // (which posts the whole record) would move the token to "unassigned".
  let token = null;
  let owner = "";
  for (const u of (C.usersData && C.usersData.users) || []) {
    const found = (u.tokens || []).find((t) => t.id === id);
    if (found) { token = found; owner = u.name; break; }
  }
  if (!token) token = ((C.usersData && C.usersData.unassigned) || []).find((t) => t.id === id);
  if (!token) return;
  editingToken = token;
  const select = $("#eTokUser");
  select.innerHTML = '<option value="">— unassigned —</option>' +
    ((C.usersData.users || []).map((u) => `<option value="${esc(u.name)}">${esc(u.display || u.name)}</option>`).join(""));
  select.value = token.user || owner;
  $("#tokEditTitle").textContent = "Edit token " + token.hint;
  $("#tokEditHint").textContent = token.last_used ? "last used " + token.last_used : "never used";
  $("#eTokNote").value = token.note || "";
  $("#eTokModels").value = (token.models || []).join(", ");
  $("#eTokBackends").value = (token.backends || []).join(", ");
  $("#eTokRpm").value = token.rpm || 0;
  $("#eTokConc").value = token.concurrency || 0;
  $("#eTokLanes").value = formatLanes(token.model_lanes);
  $("#eTokDay").value = token.daily_tokens || 0;
  $("#eTokMonth").value = token.monthly_tokens || 0;
  $("#eTokAdmin").checked = token.admin === true;
  $("#tokEditErr").style.display = "none";
  $("#tokenEditPanel").style.display = "block";
  $("#tokenEditPanel").scrollIntoView({ behavior: "smooth", block: "nearest" });
}

async function saveToken() {
  if (!editingToken) return;
  const badLine = lanesInvalid($("#eTokLanes").value);
  if (badLine) {
    $("#tokEditErr").textContent = `model lanes: cannot parse "${badLine}" (expected model: number)`;
    $("#tokEditErr").style.display = "block";
    return;
  }
  const body = {
    user: $("#eTokUser").value || "",
    note: $("#eTokNote").value.trim(),
    models: splitList($("#eTokModels").value),
    backends: splitList($("#eTokBackends").value),
    rpm: numOrZero($("#eTokRpm").value),
    concurrency: numOrZero($("#eTokConc").value),
    model_lanes: parseLanes($("#eTokLanes").value),
    daily_tokens: numOrZero($("#eTokDay").value),
    monthly_tokens: numOrZero($("#eTokMonth").value),
    admin: $("#eTokAdmin").checked,
  };
  try {
    await api("/api/admin/tokens/" + encodeURIComponent(editingToken.id), {
      method: "PATCH", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body),
    });
    $("#tokenEditPanel").style.display = "none";
    editingToken = null;
    showOk("token updated fleet-wide");
    loadUsers();
  } catch (e) {
    $("#tokEditErr").textContent = String(e.message || e);
    $("#tokEditErr").style.display = "block";
  }
}

// ── user editor ─────────────────────────────────────────────────────────

let editingUser = null;

function openUserEditor(name) {
  const user = ((C.usersData && C.usersData.users) || []).find((u) => u.name === name);
  if (!user) return;
  editingUser = user;
  $("#userEditTitle").textContent = "Edit user " + user.name;
  $("#userEditHint").textContent = `${(user.tokens || []).length} token(s) · ${user.enabled ? "enabled" : "disabled"}`;
  $("#eUserName").value = user.name;
  $("#eUserDisplay").value = user.display || "";
  $("#eUserNote").value = user.note || "";
  $("#eUserEnabled").checked = user.enabled !== false;
  $("#eUserCommercial").checked = user.commercial === true;
  $("#eUserPlan").value = user.plan || "";
  $("#eUserLanes").value = formatLanes(user.model_lanes);
  $("#userEditErr").style.display = "none";
  $("#userEditPanel").style.display = "block";
  $("#userEditPanel").scrollIntoView({ behavior: "smooth", block: "nearest" });
}

async function saveUser() {
  if (!editingUser) return;
  const badLine = lanesInvalid($("#eUserLanes").value);
  if (badLine) {
    $("#userEditErr").textContent = `model lanes: cannot parse "${badLine}" (expected model: number)`;
    $("#userEditErr").style.display = "block";
    return;
  }
  const body = {
    name: editingUser.name,
    display: $("#eUserDisplay").value.trim() || null,
    note: $("#eUserNote").value.trim() || null,
    enabled: $("#eUserEnabled").checked,
    commercial: $("#eUserCommercial").checked,
    plan: $("#eUserPlan").value.trim(),
    model_lanes: parseLanes($("#eUserLanes").value),
  };
  try {
    await api("/api/admin/users", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
    $("#userEditPanel").style.display = "none";
    editingUser = null;
    showOk("user updated fleet-wide");
    loadUsers();
  } catch (e) {
    $("#userEditErr").textContent = String(e.message || e);
    $("#userEditErr").style.display = "block";
  }
}

// ── the tab ─────────────────────────────────────────────────────────────

function isEditorOpen() {
  return ($("#userEditPanel") && $("#userEditPanel").style.display === "block")
    || ($("#tokenEditPanel") && $("#tokenEditPanel").style.display === "block");
}

registerTab({
  id: "users",
  title: "Users & tokens",
  order: 30,
  mount(section) {
    section.innerHTML = `
    <div class="panel">
      <div class="row">
        <h2 style="margin:0 auto 0 0">Client authentication</h2>
        <span class="muted">fleet-wide · applied without a restart</span>
      </div>
      <div class="row" style="margin-top:8px">
        <label>Mode
          <select id="authMode">
            <option value="open">open — no token required (tokens still recognised)</option>
            <option value="token">token — every call needs an API token</option>
          </select>
        </label>
        <button class="primary" id="saveAuthModeBtn">apply</button>
        <span class="muted" id="authModeHint"></span>
      </div>
    </div>

    <div class="panel">
      <div class="row">
        <h2 style="margin:0 auto 0 0">Model lanes — defaults</h2>
        <span class="muted">max concurrent requests per user to each model · fleet-wide · live</span>
      </div>
      <div class="muted" style="margin:6px 0">
        A lane is one in-flight inference request. The default applies to every user of the fleet;
        a user's own map (Users → edit) or a token's map overrides it. Anonymous calls get the
        defaults too, counted per TCP peer address. Over the cap a request waits in the queue for a
        lane (queue timeout, like a backend slot). Counted fleet-wide (one KV counter for all
        balancers), queue time included;
        0 = unlimited. Engine aliases of one model (e.g. model-0 and model-1) share the pool.
      </div>
      <div class="row">
        <label>default for unlisted models
          <input id="lanesDefault" type="number" min="0" placeholder="0 = unlimited" style="width:130px"></label>
        <button class="primary" id="saveLanesBtn">save defaults</button>
        <button id="refreshLanesBtn">refresh now</button>
        <span class="muted" id="lanesHint"></span>
      </div>
      <div class="field" style="margin-top:6px">
        <label>per-model defaults <span class="hint" data-tip="One per line: model: max lanes, e.g. model-0: 2. A user override replaces the value; 0 removes the cap. Engine aliases of one model share a pool.">?</span></label>
        <textarea id="lanesModels" rows="3" placeholder="model-0: 2&#10;model-1: 3"></textarea>
      </div>
      <div class="row" style="margin-top:8px">
        <label>total per unlisted model, all users
          <input id="lanesTotalDefault" type="number" min="0" placeholder="0 = unlimited" style="width:130px"></label>
        <span class="muted" id="lanesTotalNow"></span>
      </div>
      <div class="field" style="margin-top:6px">
        <label>fleet totals per model <span class="hint" data-tip="The ceiling for the model itself, all users together; one per line, model: lanes. Independent of the per-user defaults above; 0 removes it.">?</span></label>
        <textarea id="lanesTotals" rows="2" placeholder="model-0: 4"></textarea>
      </div>
      <div class="row" style="margin-top:8px">
        <label>if the counter store is unreachable
          <select id="lanesPolicy">
            <option value="local">local fallback — keep serving (caps per balancer)</option>
            <option value="closed">park requests until it returns (strict)</option>
          </select>
        </label>
        <span class="muted" id="lanesDegraded"></span>
      </div>
      <div class="muted" id="anonLanes" style="margin-top:4px"></div>
    </div>

    <div class="panel">
      <div class="row">
        <h2 style="margin:0 auto 0 0">Users</h2>
        <input id="newUserName" placeholder="name (login-like)" size="18">
        <input id="newUserDisplay" placeholder="display name" size="20">
        <button id="addUserBtn">add user</button>
      </div>
      <table style="margin-top:8px"><thead><tr>
        <th>user</th><th>display</th><th>enabled</th><th>billing</th><th>tokens</th><th>used today</th><th>model lanes</th><th>lanes now</th><th></th>
      </tr></thead><tbody id="userRows"></tbody></table>
    </div>

    <div class="panel" id="userEditPanel" style="display:none">
      <div class="row"><h2 style="margin:0 auto 0 0" id="userEditTitle">Edit user</h2>
        <span class="muted" id="userEditHint"></span></div>
      <div class="grid3" style="margin-top:8px">
        <div class="field"><label>user</label><input id="eUserName" disabled></div>
        <div class="field"><label>display name</label><input id="eUserDisplay"></div>
        <div class="field"><label>note</label><input id="eUserNote"></div>
        <div class="field"><label>enabled</label><input type="checkbox" id="eUserEnabled"></div>
        <div class="field"><label>commercial <span class="hint" data-tip="A commercial user is billed by the price list (Price list tab). Internal usage is computed the same way but shown as informational.">?</span></label><input type="checkbox" id="eUserCommercial"></div>
        <div class="field"><label>plan <span class="hint" data-tip="Name of the subscription set from the price list that prices this user. Empty or an unknown name falls back to the plan named default.">?</span></label><input id="eUserPlan" placeholder="default"></div>
      </div>
      <div class="field" style="margin-top:6px">
        <label>model lanes <span class="hint" data-tip="Per-model override, one per line: model: max lanes. 0 = unlimited for this user; a model omitted here uses the fleet default.">?</span></label>
        <textarea id="eUserLanes" rows="3" placeholder="model-0: 2"></textarea>
      </div>
      <div class="row" style="margin-top:8px">
        <button id="saveUserBtn" class="primary">save user</button>
        <button id="cancelUserBtn">cancel</button>
        <span class="muted">applies to every token of this user fleet-wide</span>
      </div>
      <div id="userEditErr" class="errbox"></div>
    </div>

    <div class="panel">
      <div class="row">
        <h2 style="margin:0 auto 0 0">Tokens</h2>
        <span class="muted">secrets are shown once at creation; only a hint is stored</span>
      </div>
      <div class="row" style="margin-top:8px">
        <label>user <select id="tokUser"><option value="">— unassigned —</option></select></label>
        <input id="tokNote" placeholder="note" size="16">
        <label>models <input id="tokModels" placeholder="model-* (empty = all)" size="20"></label>
        <label>nodes <input id="tokBackends" placeholder="swarm-0,swarm-1 (empty = all)" size="18"></label>
      </div>
      <div class="row" style="margin-top:6px">
        <label>rpm <input id="tokRpm" type="number" min="0" placeholder="0" style="width:70px"></label>
        <label>concurrency <input id="tokConc" type="number" min="0" placeholder="0" style="width:70px"></label>
        <label>tokens/day <input id="tokDay" type="number" min="0" placeholder="0" style="width:100px"></label>
        <label>tokens/month <input id="tokMonth" type="number" min="0" placeholder="0" style="width:100px"></label>
        <label><input type="checkbox" id="tokAdmin"> admin (may open this admin with the token)</label>
        <button class="primary" id="createTokenBtn">create token</button>
      </div>
      <div class="row" style="margin-top:10px">
        <input id="tokFilter" placeholder="filter: user, hint, note, model, node" size="34">
        <span class="muted" id="tokSummary"></span>
      </div>
      <table style="margin-top:6px"><thead><tr>
        <th>hint</th><th>user</th><th>note</th><th>enabled</th><th>models</th><th>nodes</th>
        <th>rpm</th><th>conc</th><th>lanes now</th><th>today</th><th>month</th><th>last used</th><th></th>
      </tr></thead><tbody id="tokenRows"></tbody></table>
      <div id="tokenSecret" class="okbox" style="display:none;margin-top:8px"></div>
    </div>

    <div class="panel" id="tokenEditPanel" style="display:none">
      <div class="row"><h2 style="margin:0 auto 0 0" id="tokEditTitle">Edit token</h2>
        <span class="muted" id="tokEditHint"></span></div>
      <div class="grid3" style="margin-top:8px">
        <div class="field"><label>user <span class="hint" data-tip="Tokens may be unassigned; a user only groups them and can be disabled fleet-wide.">?</span></label>
          <select id="eTokUser"></select></div>
        <div class="field"><label>note</label><input id="eTokNote" placeholder="who/what uses it"></div>
        <div class="field"><label>models (glob, empty = all)</label><input id="eTokModels" placeholder="model-*"></div>
        <div class="field"><label>nodes (empty = all)</label><input id="eTokBackends" placeholder="swarm-0, swarm-1"></div>
        <div class="field"><label>rpm (0 = no limit)</label><input id="eTokRpm" type="number" min="0"></div>
        <div class="field"><label>concurrency (0 = no limit)</label><input id="eTokConc" type="number" min="0"></div>
        <div class="field"><label>model lanes <span class="hint" data-tip="Token (role) own cap, one per line: model: max lanes. Tighter than the user's; 0 = no token-level cap. Empty = inherit the user/fleet map.">?</span></label>
          <textarea id="eTokLanes" rows="2" placeholder="model-0: 1"></textarea></div>
        <div class="field"><label>tokens/day (0 = no limit)</label><input id="eTokDay" type="number" min="0"></div>
        <div class="field"><label>tokens/month (0 = no limit)</label><input id="eTokMonth" type="number" min="0"></div>
        <div class="field"><label>admin access</label><input type="checkbox" id="eTokAdmin"></div>
      </div>
      <div class="row" style="margin-top:8px">
        <button id="saveTokenBtn" class="primary">save token</button>
        <button id="cancelTokenBtn">cancel</button>
        <span class="muted">the secret does not change; use rotate for that</span>
      </div>
      <div id="tokEditErr" class="errbox"></div>
    </div>`;

    // ── handlers ────────────────────────────────────────────────────────
    $("#refreshLanesBtn").addEventListener("click", () => loadUsers());

    $("#saveLanesBtn").addEventListener("click", async () => {
      const badLine = lanesInvalid($("#lanesModels").value) || lanesInvalid($("#lanesTotals").value);
      if (badLine) {
        showErr(`model lanes: cannot parse "${badLine}" (expected model: number)`);
        return;
      }
      try {
        await api("/api/admin/model_lanes", {
          method: "POST", headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            default: numOrZero($("#lanesDefault").value),
            models: parseLanes($("#lanesModels").value),
            total_default: numOrZero($("#lanesTotalDefault").value),
            totals: parseLanes($("#lanesTotals").value),
            policy: $("#lanesPolicy").value,
          }),
        });
        showOk("lane defaults applied fleet-wide");
        loadUsers();
      } catch (e) {
        showErr(e.message || String(e));
      }
    });

    $("#saveAuthModeBtn").addEventListener("click", async () => {
      try {
        await api("/api/admin/auth", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ mode: $("#authMode").value }) });
        showOk("auth mode applied fleet-wide");
        loadUsers();
      } catch (e) {
        showErr(e.message || String(e));
      }
    });

    $("#addUserBtn").addEventListener("click", async () => {
      const name = $("#newUserName").value.trim();
      if (!name) { toast("a user needs a name", true); return; }
      // Disabled while the request is in flight: a double click would create
      // the user twice (the second POST just overwrites, but the toast and
      // the reload imply two distinct successes).
      const btn = $("#addUserBtn");
      btn.disabled = true;
      try {
        await api("/api/admin/users", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ name, display: $("#newUserDisplay").value.trim() || null, enabled: true }) });
        $("#newUserName").value = "";
        $("#newUserDisplay").value = "";
        showOk("user added");
        loadUsers();
      } catch (e) {
        showErr(e.message || String(e));
      } finally {
        btn.disabled = false;
      }
    });

    $("#createTokenBtn").addEventListener("click", async () => {
      const btn = $("#createTokenBtn");
      if (btn.disabled) return;
      btn.disabled = true;
      const body = {
        user: $("#tokUser").value || null,
        note: $("#tokNote").value.trim() || null,
        models: splitList($("#tokModels").value),
        backends: splitList($("#tokBackends").value),
        rpm: numOrZero($("#tokRpm").value),
        concurrency: numOrZero($("#tokConc").value),
        daily_tokens: numOrZero($("#tokDay").value),
        monthly_tokens: numOrZero($("#tokMonth").value),
        admin: $("#tokAdmin").checked,
      };
      try {
        const res = await api("/api/admin/tokens", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) });
        showSecret("token for " + (body.user || "unassigned"), res.token);
        $("#tokNote").value = "";
        loadUsers();
      } catch (e) {
        showErr(e.message || String(e));
      } finally {
        btn.disabled = false;
      }
    });

    section.addEventListener("click", async (event) => {
      const el = event.target.closest("button");
      if (!el) return;
      try {
        if (el.dataset.tokenEdit) {
          openTokenEditor(el.dataset.tokenEdit);
        } else if (el.dataset.tokenToggle) {
          await api("/api/admin/tokens/" + encodeURIComponent(el.dataset.tokenToggle), { method: "PATCH", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ enabled: el.dataset.enabled === "1" }) });
          loadUsers();
        } else if (el.dataset.tokenRotate) {
          const res = await api("/api/admin/tokens/" + encodeURIComponent(el.dataset.tokenRotate) + "/rotate", { method: "POST" });
          showSecret("new secret", res.token);
          loadUsers();
        } else if (el.dataset.tokenDelete) {
          if (!confirm("delete this token? its secret stops working immediately")) return;
          await api("/api/admin/tokens/" + encodeURIComponent(el.dataset.tokenDelete), { method: "DELETE" });
          loadUsers();
        } else if (el.dataset.userEdit) {
          openUserEditor(el.dataset.userEdit);
        } else if (el.dataset.userToggle) {
          const user = ((C.usersData && C.usersData.users) || []).find((u) => u.name === el.dataset.userToggle);
          if (!user) { toast("users changed — reopen the tab first", true); return; }
          // The save replaces the whole user: keep its lane map on a toggle.
          await api("/api/admin/users", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ name: user.name, display: user.display, note: user.note, enabled: el.dataset.enabled === "1", commercial: user.commercial === true, plan: user.plan || null, model_lanes: user.model_lanes || {} }) });
          loadUsers();
        } else if (el.dataset.userDelete) {
          if (!confirm("delete this user? their tokens stay but become user-less")) return;
          await api("/api/admin/users/" + encodeURIComponent(el.dataset.userDelete), { method: "DELETE" });
          loadUsers();
        }
      } catch (e) {
        showErr(e.message || String(e));
      }
    });

    $("#saveTokenBtn").addEventListener("click", saveToken);
    $("#cancelTokenBtn").addEventListener("click", () => { $("#tokenEditPanel").style.display = "none"; editingToken = null; });
    $("#saveUserBtn").addEventListener("click", saveUser);
    $("#cancelUserBtn").addEventListener("click", () => { $("#userEditPanel").style.display = "none"; editingUser = null; });
    $("#tokFilter").addEventListener("input", renderTokenTable);

    // ESC closes an open editor panel.
    document.addEventListener("keydown", (event) => {
      if (event.key !== "Escape") return;
      if ($("#userEditPanel").style.display === "block") { $("#userEditPanel").style.display = "none"; editingUser = null; }
      if ($("#tokenEditPanel").style.display === "block") { $("#tokenEditPanel").style.display = "none"; editingToken = null; }
    });
  },
  onShow: loadUsers,
  refresh() { /* users data is fetched on show, not on the config poll */ },
  pollGuard: isEditorOpen,
});
