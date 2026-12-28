/* Dashboard bootstrap: imports every widget (each registers itself), wires the
 * header controls and starts the polling loops. Adding a widget type = create
 * widgets/foo.js (it calls registerWidget), add one import here and list the
 * file in `embedded_assets!` in src/dashboard.rs. */

import { esc } from "/static/ui.js";
import { S, pollDashboard, pollUsage, flash } from "/static/dash-core.js";
import { REGISTRY } from "/static/dash-registry.js";
import { pollFleet } from "/static/dash-fleet.js";
import {
  addWidget, initGrid, loadBoard, refreshDashboards,
  schedulePersist, closeSettings, saveSettings, defaultLayout, isSettingsOpen,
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

  $("#dashSel").addEventListener("change", (event) => {
    // A manual switch pins the board for this tab: the periodic default-board
    // follow-up in refreshDashboards must not pull an unpinned tab back.
    S.boardPinned = true;
    if (event.target.value) loadBoard(event.target.value);
  });

  // Boards are stored per fleet in the shared store. Without one, +/−/★ only
  // affect this browser tab — the board chip already says that, so the toolbar
  // must not claim more than that.
  const tabOnly = () => (S.dashStore ? null : " (this tab only: no shared store)");

  $("#dashNew").addEventListener("click", async () => {
    const name = prompt("New dashboard name (letters, digits, - _):", "board-2");
    if (!name) return;
    const clean = name.trim().replace(/[^A-Za-z0-9._-]+/g, "-").slice(0, 40);
    if (!clean) return;
    const response = await fetch(`/api/dashboards/${encodeURIComponent(clean)}`, {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ version: 1, widgets: defaultLayout() }),
    });
    if (S.dashStore && !response.ok) {
      const payload = await response.json().catch(() => ({}));
      flash(`could not create "${clean}": ${payload.error || `HTTP ${response.status}`}`, true);
      return;
    }
    if (!S.dashNames.includes(clean)) S.dashNames.push(clean);
    S.boardPinned = true;
    await loadBoard(clean);
    if (!S.dashStore) flash(`"${clean}" is a tab-only board${tabOnly()}`, true);
  });

  $("#dashDel").addEventListener("click", async () => {
    if (!confirm(`Delete dashboard "${S.dashName}"${S.dashStore ? "" : " (this tab only)"}?`)) return;
    const removed = S.dashName;
    const response = await fetch(`/api/dashboards/${encodeURIComponent(removed)}`, { method: "DELETE" });
    if (S.dashStore && !response.ok) {
      const payload = await response.json().catch(() => ({}));
      flash(`could not delete "${removed}": ${payload.error || `HTTP ${response.status}`}`, true);
      return;
    }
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
    flash(`"${removed}" removed${tabOnly()}`);
  });

  $("#dashDefault").addEventListener("click", async () => {
    if (!S.dashStore) {
      flash("no shared store: there is nothing to make the default board for the fleet", true);
      return;
    }
    const response = await fetch("/api/dashboards/default", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ name: S.dashName }),
    });
    if (!response.ok) {
      const payload = await response.json().catch(() => ({}));
      flash(`could not set the default: ${payload.error || `HTTP ${response.status}`}`, true);
      return;
    }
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
    .then((loaded) => { if (!loaded) loadBoard(S.dashName); })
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
