/* Admin core: shared state, the strict api() wrapper, toasts/error boxes,
 * the store pill, config save/restart and the 5 s state polling. Tab bodies
 * live in their own modules (nodes/settings/users/diagnostics/help). */

import { fetchJson } from "/static/ui.js";
import { refreshAll, someTabBlocksPoll } from "/static/admin-tabs.js";

/// Mutable module state shared by every admin module.
export const C = {
  state: null,
  draft: null,       // working copy of the config being edited
  editing: null,     // index in draft.backends, null = new node
  nodeTypes: [],
  dirty: false,      // unsaved edits: the poll must not clobber them
  usersData: null,
};

/// Same contract as IBUI.fetchJson, plus the admin-specific re-login: a 401
/// means the session expired → back to the login page.
export function api(path, opts) {
  return fetchJson(path, opts).catch((err) => {
    if (err && err.status === 401) {
      location.replace("/admin");
      throw new Error("session expired");
    }
    throw err;
  });
}

export function toast(msg, bad) {
  const el = document.querySelector("#toast");
  el.textContent = msg;
  el.className = "toast" + (bad ? " bad" : "");
  el.style.display = "block";
  clearTimeout(toast.t);
  toast.t = setTimeout(() => { el.style.display = "none"; }, 5000);
}

export function showErr(msg) {
  const el = document.querySelector("#err");
  el.textContent = msg || "";
  el.style.display = msg ? "block" : "none";
}

export function showOk(msg) {
  const el = document.querySelector("#okmsg");
  el.textContent = msg || "";
  el.style.display = msg ? "block" : "none";
  if (msg) setTimeout(() => { el.style.display = "none"; }, 5000);
}

/// Write markup only when it differs: a blind innerHTML assignment on every
/// poll replaces the buttons under the cursor and swallows clicks.
export function setHtml(selector, html) {
  const el = document.querySelector(selector);
  if (el && el.innerHTML !== html) el.innerHTML = html;
}

/// "a, b , c" -> ["a","b","c"] — shared by the node editor and the token form.
export function splitList(text) {
  return String(text || "").split(",").map((part) => part.trim()).filter(Boolean);
}

export function nodeType(id) {
  return C.nodeTypes.find((t) => t.id === id) || C.nodeTypes[0] || { id: "strata", protocol: "strata" };
}

export function backendFromRuntime(name) {
  return (C.state.backends || []).find((b) => b.name === name);
}

/// True when this balancer applies config through the shared store: saves go
/// live fleet-wide, only listen/port still need a restart.
export function storeMode() {
  return Boolean(C.state && C.state.store && C.state.store.connected);
}

function renderWarn() {
  const auth = C.state.auth || {};
  const notes = [];
  if (auth.warning) notes.push(auth.warning);
  if (C.state.config_error) notes.push(C.state.config_error);
  const warn = document.querySelector("#warn");
  if (notes.length) { warn.textContent = "⚠ " + notes.join(" · "); warn.style.display = "block"; }
  else warn.style.display = "none";
  const protectedAdmin = C.state.admin_password_set === true;
  const pill = document.querySelector("#authPill");
  pill.textContent = protectedAdmin ? "password on" : auth.token_required ? "token on" : "open";
  pill.className = "pill " + (protectedAdmin || auth.token_required ? "up" : "warnc");
}

function renderStore() {
  const el = document.querySelector("#storePill");
  const s = C.state && C.state.store;
  if (!s || !s.bucket) {
    el.textContent = "store: file mode";
    el.className = "pill drain";
    el.title = "no shared store configured: this balancer saves its own config.json";
    return;
  }
  if (s.connected) {
    el.textContent = `store: ${s.node_id} · ${s.backends} nodes`;
    el.className = "pill up";
    el.title = `${s.bucket} @ ${(s.servers || []).join(", ")} · revision ${s.revision || 0} · changes apply on every balancer`;
  } else {
    el.textContent = "store: DISCONNECTED";
    el.className = "pill down";
    el.title = (s.error || "the store is unreachable") + " — running from the last snapshot";
  }
}

export async function loadState() {
  try {
    C.state = await api("/api/admin/state");
    C.draft = JSON.parse(JSON.stringify(C.state.config || {}));
    if (!C.draft.backends) C.draft.backends = [];
    C.nodeTypes = C.state.node_types || [];
    renderWarn();
    renderStore();
    refreshAll();
    // open editors (node/user/token) are preserved: they are DOM state and are
    // not re-rendered by refreshAll — the poll guards keep it that way.
  } catch (e) {
    showErr("cannot load admin state: " + (e.message || e));
  }
}

export async function saveConfig(apply) {
  const errors = [];
  // basic client-side checks before the round trip
  if (!(C.draft.backends || []).length) errors.push("at least one node is required");
  if (errors.length) { showErr(errors.join("\n")); return; }
  try {
    showErr("");
    const r = await api("/api/admin/config", {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ config: C.draft, apply: !!apply }),
    });
    C.dirty = false;
    showOk(r.message || "saved");
    toast((r.message || "saved") + (r.backup ? "\nbackup: " + r.backup : ""));
    if (r.restarting) waitForRestart();
    else await loadState();
  } catch (e) {
    showErr(String(e.message || e));
  }
}

export async function waitForRestart() {
  showOk("restarting the balancer…");
  for (let i = 0; i < 30; i++) {
    await new Promise((r) => setTimeout(r, 1000));
    try {
      const res = await fetch("/healthz", { cache: "no-store" });
      if (res.ok) { await loadState(); showOk("balancer is back with the new config"); return; }
    } catch (e) { /* still down */ }
  }
  showErr("the balancer did not come back within 30 s — check systemctl status inference-balancer");
}

/// The 5 s refresh. It must never clobber an open editor or unsaved input:
/// skip while edits are pending (dirty) or a tab reports an open editor.
export function startPolling() {
  setInterval(() => {
    if (!C.state || document.visibilityState === "hidden") return;
    if (C.dirty) return;
    if (someTabBlocksPoll()) return;
    loadState();
  }, 5000);
}
