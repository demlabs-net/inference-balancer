/* Dashboard bootstrap: imports every widget (each registers itself), wires the
 * header controls and starts the polling loops. Adding a widget type = create
 * widgets/foo.js (it calls registerWidget), add one import here and list the
 * file in `embedded_assets!` in src/dashboard.rs. */

import { esc } from "/static/ui.js";
import { S, pollDashboard, pollUsage, redrawAll, flash } from "/static/dash-core.js";
import { REGISTRY } from "/static/dash-registry.js";
import { pollFleet } from "/static/dash-fleet.js";
import {
  addWidget, initGrid, loadBoard, refreshDashboards,
  schedulePersist, closeSettings, saveSettings, defaultLayout, isSettingsOpen, resizeWidget,
} from "/static/dash-boards.js";

// Widget modules register themselves on import.
import "/static/dash-w-models.js";
import "/static/dash-w-engines.js";
import "/static/dash-w-chart.js";
import "/static/dash-w-queue.js";
import "/static/dash-w-live.js";
import "/static/dash-w-requests.js";
import "/static/dash-w-log.js";
import "/static/dash-w-cloud.js";
import "/static/dash-w-routing.js";
import "/static/dash-w-usage.js";

const $ = (sel) => document.querySelector(sel);

function boot() {
  const fromHash = location.hash.replace(/^#/, "");
  const remembered = localStorage.getItem("ib-dash");
  S.boardPinned = Boolean(fromHash || remembered);
  S.dashName = fromHash || remembered || "main";

  $("#addSel").innerHTML = Object.entries(REGISTRY)
    .map(([type, def]) => `<option value="${esc(type)}">${esc(def.title)}</option>`).join("");

  initGrid({
    column: 12,
    cellHeight: 56,
    margin: 6,
    mode: "top",
    // The whole header is the drag handle, so a mousedown on ⚙/✕ started a
    // drag and the click never fired: widgets could not be configured or
    // removed at all. `cancel` keeps the buttons out of the drag.
    draggable: { handle: ".w-head", cancel: ".w-tools" },
    resizable: { handles: "e,se,s,sw,w" },
    alwaysShowResizeHandle: true,
  });
  const grid = window.GridStack.get();
  grid.on("change", () => { schedulePersist(); requestAnimationFrame(redrawAll); });
  // A widget that owns a canvas has to redraw when its box changes; the poll
  // above would fix it a second later, which looks like a glitch.
  grid.on("resizestop", (_event, element) => {
    const id = element.getAttribute("gs-id");
    if (id) requestAnimationFrame(() => resizeWidget(id));
  });

  $("#dashSel").addEventListener("change", (event) => {
    if (event.target.value) loadBoard(event.target.value);
  });

  $("#dashNew").addEventListener("click", async () => {
    const name = prompt("New dashboard name (letters, digits, - _):", "board-2");
    if (!name) return;
    const clean = name.trim().replace(/[^A-Za-z0-9._-]+/g, "-").slice(0, 40);
    if (!clean) return;
    await fetch(`/api/dashboards/${encodeURIComponent(clean)}`, {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ version: 1, widgets: defaultLayout() }),
    });
    if (!S.dashNames.includes(clean)) S.dashNames.push(clean);
    await loadBoard(clean);
  });

  $("#dashDel").addEventListener("click", async () => {
    if (!confirm(`Delete dashboard "${S.dashName}"?`)) return;
    const removed = S.dashName;
    await fetch(`/api/dashboards/${encodeURIComponent(removed)}`, { method: "DELETE" });
    S.dashNames = S.dashNames.filter((name) => name !== removed);
    const next = S.dashNames[0] || "main";
    // A deleted board must not stay "the default" for everyone else.
    if (S.dashDefault === removed) {
      await fetch("/api/dashboards/default", {
        method: "POST", headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ name: next }),
      });
      S.dashDefault = next;
    }
    await refreshDashboards().catch(() => {});
    await loadBoard(next);
    flash(`"${removed}" removed`);
  });

  $("#dashDefault").addEventListener("click", async () => {
    await fetch("/api/dashboards/default", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ name: S.dashName }),
    });
    flash(`«${S.dashName}» opens by default`);
  });

  $("#addBtn").addEventListener("click", () => {
    addWidget($("#addSel").value, {});
    schedulePersist();
  });

  $("#modalCancel").addEventListener("click", closeSettings);
  $("#modalSave").addEventListener("click", saveSettings);
  $("#modal").addEventListener("click", (event) => {
    if (event.target === $("#modal")) closeSettings();
  });
  // ESC closes the widget settings dialog.
  document.addEventListener("keydown", (event) => {
    if (event.key === "Escape" && isSettingsOpen()) closeSettings();
  });

  refreshDashboards()
    .then(() => loadBoard(S.dashName))
    .then(() => { pollDashboard(); pollUsage(); });
  // Another balancer may add, rename or delete a board while this tab is open.
  setInterval(() => { if (!document.hidden) refreshDashboards().catch(() => {}); }, 30000);
  document.addEventListener("visibilitychange", () => { if (!document.hidden) refreshDashboards().catch(() => {}); });
  setInterval(pollDashboard, 1000);
  pollFleet();
  setInterval(pollFleet, 2000);
  setInterval(pollUsage, 5000);
}

document.addEventListener("DOMContentLoaded", boot);
