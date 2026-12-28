/* Board lifecycle: building the gridstack board from widgets, persisting
 * layouts to /api/dashboards (shared across the fleet), the board selector
 * (+ / − / ★, #name switching) and the per-widget settings modal. */

import { esc } from "/static/ui.js";
import { S, flash, redrawAll, pollUsage } from "/static/dash-core.js";
import { REGISTRY, meta, live, observers } from "/static/dash-registry.js";
import { pollFleet } from "/static/dash-fleet.js";

const $ = (sel) => document.querySelector(sel);
let grid = null;
let saveTimer = null;
let settingsTarget = null;

/// Create the gridstack instance and wire its events. main.js calls this once
/// before any widget is added; the instance stays module-private here.
export function initGrid(options) {
  grid = window.GridStack.init(options);
  grid.on("change", () => { schedulePersist(); requestAnimationFrame(redrawAll); });
  // A widget that owns a canvas has to redraw when its box changes; the poll
  // above would fix it a second later, which looks like a glitch.
  grid.on("resizestop", (_event, element) => {
    const id = element.getAttribute("gs-id");
    if (id) requestAnimationFrame(() => resizeWidget(id));
  });
  return grid;
}

export function defaultLayout() {
  // Fewer columns by default: at 150% zoom a 12-column board leaves ~86 CSS px
  // per column and every table started to scroll horizontally.
  return [
    { id: "models", type: "models", x: 0, y: 0, w: 12, h: 3,
      settings: { columns: ["model", "engines", "tps", "slots", "hit"] } },
    { id: "engines", type: "engines", x: 0, y: 3, w: 7, h: 8, settings: { source: "all" } },
    { id: "chart-tps", type: "chart", x: 7, y: 3, w: 5, h: 4, settings: { metric: "tps" } },
    { id: "queue", type: "queue", x: 7, y: 7, w: 5, h: 6,
      settings: { source: "all", columns: ["chip", "state", "client", "model", "engine", "waited", "node"] } },
    { id: "routing", type: "routing", x: 0, y: 11, w: 7, h: 6,
      settings: { source: "all", clients: 5 } },
    { id: "usage", type: "usage", x: 7, y: 11, w: 5, h: 6,
      settings: { window: "today", limit: 8, columns: ["user", "token", "tokens", "share"] } },
    { id: "requests", type: "requests", x: 0, y: 17, w: 8, h: 6,
      settings: { source: "all", limit: 20,
        columns: ["time", "node", "engine", "user", "out", "finish"] } },
    { id: "log", type: "log", x: 8, y: 17, w: 4, h: 6,
      settings: { limit: 20, columns: ["time", "engine", "path", "status"] } },
  ];
}

export function clearBoard() {
  if (grid) grid.removeAll(false);
  for (const observer of observers.values()) observer.disconnect();
  observers.clear();
  meta.clear();
  live.clear();
  $("#grid").innerHTML = "";
}

export function addWidget(type, item) {
  const def = REGISTRY[type] || REGISTRY.models;
  const id = item?.id || `${type}-${Math.random().toString(36).slice(2, 8)}`;
  if (meta.has(id)) return null;
  const size = def.size || { w: 4, h: 3 };
  const wrapper = document.createElement("div");
  wrapper.className = "grid-stack-item";
  wrapper.setAttribute("gs-id", id);
  wrapper.setAttribute("gs-x", String(item?.x ?? 0));
  wrapper.setAttribute("gs-y", String(item?.y ?? 0));
  wrapper.setAttribute("gs-w", String(item?.w ?? size.w));
  wrapper.setAttribute("gs-h", String(item?.h ?? size.h));
  wrapper.innerHTML = `<div class="grid-stack-item-content">
      <div class="w-head">
        <span class="w-title"></span>
        <span class="w-tools">
          <button class="w-set" title="widget settings" aria-label="widget settings">⚙</button>
          <button class="w-del" title="remove widget" aria-label="remove widget">✕</button>
        </span>
      </div>
      <div class="w-body"></div>
    </div>`;
  $("#grid").appendChild(wrapper);
  grid.makeWidget(wrapper);

  const settings = item?.settings || {};
  meta.set(id, { type, settings });
  const title = def.title || type;
  wrapper.querySelector(".w-title").textContent = settings.title ? `${title} · ${settings.title}` : title;
  const body = wrapper.querySelector(".w-body");
  live.set(id, def.mount(body, settings));
  // Keep the header buttons out of gridstack's drag entirely: it takes the
  // mousedown on the handle (.w-head), calls preventDefault and the click on
  // ⚙/✕ never happens. `draggable.cancel` alone was not enough.
  const tools = wrapper.querySelector(".w-tools");
  for (const kind of ["mousedown", "touchstart", "pointerdown"]) {
    tools.addEventListener(kind, (event) => event.stopPropagation());
  }
  wrapper.querySelector(".w-del").addEventListener("click", (event) => {
    event.stopPropagation();
    removeWidget(id);
  });
  wrapper.querySelector(".w-set").addEventListener("click", (event) => {
    event.stopPropagation();
    openSettings(id);
  });
  if (S.data) live.get(id).update(S.data);
  if (type === "usage") pollUsage();
  // First paint happens before the grid has given the item its final width.
  // A ResizeObserver fires exactly when the body gets its real size, which is
  // more reliable than guessing a delay.
  if (typeof ResizeObserver === "function") {
    const bodyEl = wrapper.querySelector(".w-body");
    const observer = new ResizeObserver(() => {
      const widget = live.get(id);
      if (!widget) return;
      if (widget.resize) widget.resize();
      else if (S.data) widget.update(S.data);
    });
    observer.observe(bodyEl);
    observers.set(id, observer);
  }
  return id;
}

export function removeWidget(id) {
  const wrapper = document.querySelector(`.grid-stack-item[gs-id="${CSS.escape(id)}"]`);
  // The second argument of removeWidget() is `removeDOM`: passing false left
  // the element on screen while the widget lost its metadata, so ✕ looked
  // completely dead.
  if (wrapper && grid) grid.removeWidget(wrapper, true);
  else if (wrapper) wrapper.remove();
  const observer = observers.get(id);
  if (observer) { observer.disconnect(); observers.delete(id); }
  meta.delete(id);
  live.delete(id);
  schedulePersist();
}

export function remount(id) {
  const info = meta.get(id);
  const wrapper = document.querySelector(`.grid-stack-item[gs-id="${CSS.escape(id)}"]`);
  if (!info || !wrapper) return;
  const def = REGISTRY[info.type] || REGISTRY.models;
  wrapper.querySelector(".w-title").textContent = info.settings.title
    ? `${def.title || info.type} · ${info.settings.title}`
    : (def.title || info.type);
  const body = wrapper.querySelector(".w-body");
  body.innerHTML = "";
  live.set(id, def.mount(body, info.settings));
  if (S.data) live.get(id).update(S.data);
}

/// One widget got resized (drag handle, window): give measuring widgets a
/// chance to redraw at the new size.
export function resizeWidget(id) {
  const widget = live.get(id);
  if (!widget) return;
  if (widget.resize) widget.resize();
  else if (S.data) widget.update(S.data);
}

// ── persistence ─────────────────────────────────────────────────────────

export function saveLayout() {
  if (!grid) return { version: 1, widgets: [] };
  const items = grid.save(false).map((node) => {
    const info = meta.get(node.id) || {};
    return {
      id: node.id, x: node.x, y: node.y,
      w: Math.max(2, Math.min(12, node.w || 4)),
      h: Math.max(2, Math.min(20, node.h || 3)),
      type: info.type || "models", settings: info.settings || {},
    };
  });
  return { version: 1, widgets: items };
}

export function schedulePersist() {
  clearTimeout(saveTimer);
  saveTimer = setTimeout(persist, 800);
}

async function persist() {
  if (!S.dashStore) return;
  // A hidden tab lays out at ~0 width; whatever gridstack computes there is
  // not a layout anyone wants saved.
  if (S.loadingBoard || document.hidden) return;
  const layout = saveLayout();
  try {
    const response = await fetch(`/api/dashboards/${encodeURIComponent(S.dashName)}`, {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(layout),
    });
    const payload = await response.json().catch(() => ({}));
    if (!response.ok || payload.ok === false) throw new Error(payload.error || `HTTP ${response.status}`);
  } catch (err) {
    flash(`not saved: ${err.message || err}`, true);
  }
}

export async function loadBoard(name) {
  S.loadingBoard = true;
  S.dashName = name;
  localStorage.setItem("ib-dash", name);
  history.replaceState(null, "", `#${name}`);
  let layout = null;
  try {
    const response = await fetch(`/api/dashboards/${encodeURIComponent(name)}`, { cache: "no-store" });
    const payload = await response.json();
    layout = payload.layout;
  } catch (err) {
    layout = null;
  }
  clearBoard();
  const widgets = (layout && Array.isArray(layout.widgets) && layout.widgets.length)
    ? layout.widgets
    : defaultLayout();
  for (const item of widgets) addWidget(item.type || "models", item);
  renderDashSelect();
  S.loadingBoard = false;
  // Widgets measure their own body (canvas, SVG lanes). Right after a load the
  // grid is still animating into place, so draw once more when it settles.
  requestAnimationFrame(() => setTimeout(redrawAll, 250));
}

export function renderDashSelect() {
  const select = $("#dashSel");
  const options = S.dashNames.length ? S.dashNames : ["main"];
  select.innerHTML = options
    .map((name) => `<option value="${esc(name)}">${esc(name)}${name === S.dashDefault ? " ★" : ""}</option>`)
    .join("");
  select.value = options.includes(S.dashName) ? S.dashName : options[0];
}

export async function refreshDashboards() {
  try {
    const payload = await fetch("/api/dashboards", { cache: "no-store" }).then((r) => r.json());
    S.dashStore = payload.store === true;
    S.dashNames = payload.names || [];
    S.dashDefault = payload.default || null;
    const hint = $("#noStore");
    if (hint) {
      hint.style.display = S.dashStore ? "none" : "inline-block";
      hint.title = "no shared store: this board lives in the browser tab only and is lost on reload";
      hint.textContent = "layouts not saved";
    }
    /* a fresh browser (no #board in the url, nothing remembered) opens the
       board the team marked as default — but only when that is not already the
       board on screen: this runs on a 30 s interval, and reloading an unchanged
       board flickers and (tab-only, no shared store) throws away the user's
       unsaved edits */
    if (!S.boardPinned && payload.default && S.dashName !== payload.default) {
      await loadBoard(payload.default);
      return true;
    }
    if (!S.dashNames.includes(S.dashName)) {
      await loadBoard(S.dashDefault && S.dashNames.includes(S.dashDefault) ? S.dashDefault : (S.dashNames[0] || "main"));
      return true;
    }
  } catch (err) {
    /* the board still works from the default layout */
  }
  renderDashSelect();
  return false;
}

// ── settings modal ──────────────────────────────────────────────────────

/// A widget describes its settings as a list or as a function of its columns.
function schemaOf(def) {
  if (typeof def.schema === "function") return def.schema();
  return def.schema || [];
}

export function openSettings(id) {
  const info = meta.get(id);
  if (!info) return;
  const def = REGISTRY[info.type] || REGISTRY.models;
  const fields = [{ key: "title", label: "title (optional)", type: "text" }, ...schemaOf(def)];
  settingsTarget = id;
  $("#modalTitle").textContent = `${def.title || info.type} — settings`;
  const describe = def.describe ? `<div class="muted" style="margin-bottom:8px">${esc(def.describe)}</div>` : "";
  $("#modalFields").innerHTML = describe + fields.map((field) => {
    const value = info.settings[field.key] ?? field.def ?? "";
    if (field.type === "select") {
      return `<label>${esc(field.label || field.key)}</label>
        <select data-key="${esc(field.key)}">${field.options.map((option) =>
          `<option value="${esc(option)}"${String(option) === String(value) ? " selected" : ""}>${esc(option)}</option>`).join("")}</select>`;
    }
    if (field.type === "columns") {
      // Which columns a table shows. Everything checked (or nothing) = all.
      const chosen = Array.isArray(info.settings.columns) && info.settings.columns.length
        ? info.settings.columns
        : (field.options || []).map(([key]) => key);
      const boxes = (field.options || []).map(([key, label]) => `<label class="colbox">
          <input type="checkbox" data-col="${esc(key)}"${chosen.includes(key) ? " checked" : ""}> ${esc(label)}</label>`).join("");
      return `<label>${esc(field.label || "columns")}</label><div class="colgrid" data-key="columns">${boxes}</div>`;
    }
    const type = field.type === "number" ? "number" : "text";
    return `<label>${esc(field.label || field.key)}</label>
      <input type="${type}" data-key="${esc(field.key)}" value="${esc(value)}">`;
  }).join("");
  $("#modal").classList.add("open");
  // Focus the first field so keyboard users land inside the dialog; ESC keeps
  // working from there.
  const first = $("#modalFields input, #modalFields select");
  if (first) first.focus();
}

export function isSettingsOpen() {
  return settingsTarget != null && $("#modal").classList.contains("open");
}

export function closeSettings() {
  settingsTarget = null;
  $("#modal").classList.remove("open");
}

export function saveSettings() {
  if (!settingsTarget) return closeSettings();
  const info = meta.get(settingsTarget);
  const def = REGISTRY[info.type] || REGISTRY.models;
  const fields = [{ key: "title", type: "text" }, ...schemaOf(def)];
  for (const field of fields) {
    if (field.type === "columns") {
      const box = document.querySelector('#modalFields [data-key="columns"]');
      if (!box) continue;
      const all = Array.from(box.querySelectorAll("input[data-col]"));
      const chosen = all.filter((el) => el.checked).map((el) => el.dataset.col);
      // All selected is the default: store nothing so new columns appear later.
      if (chosen.length === all.length) delete info.settings.columns;
      else info.settings.columns = chosen;
      continue;
    }
    const input = document.querySelector(`#modalFields [data-key="${CSS.escape(field.key)}"]`);
    if (!input) continue;
    if (field.type === "number") {
      const value = Number(input.value);
      if (Number.isFinite(value) && value > 0) info.settings[field.key] = value;
      else delete info.settings[field.key];
    } else if (input.value) {
      info.settings[field.key] = input.value;
    } else {
      delete info.settings[field.key];
    }
  }
  const id = settingsTarget;
  closeSettings();
  remount(id);
  schedulePersist();
  pollFleet();
}
