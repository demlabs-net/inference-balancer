/* Admin bootstrap: registers all tabs (each in its own module), builds the tab
 * bar, loads the state and starts the 5 s poll. Adding a tab = create
 * admin-<tab>.js that calls registerTab, add one import here and list the file
 * in `embedded_assets!` in src/dashboard.rs. */

import { C, api, loadState, startPolling } from "/static/admin-core.js";
import { initTabs, activateTab } from "/static/admin-tabs.js";
import { openEditor } from "/static/admin-nodes.js";

// Tab modules register themselves on import. (New tabs, e.g. a future stats
// or billing page, plug in here the same way — the registry takes them.)
import "/static/admin-nodes.js";
import "/static/admin-settings.js";
import "/static/admin-users.js";
import "/static/admin-pricing.js";
import "/static/admin-stats.js";
import "/static/admin-diagnostics.js";
import "/static/admin-help.js";

function boot() {
  initTabs();

  document.querySelector("#reloadBtn").addEventListener("click", () => {
    // "reload" means "drop my draft and re-read the balancer". With staged
    // node or settings edits that silently throws away work, so ask first.
    if (C.dirty && !confirm("Reload discards your unsaved edits in this admin session. Continue?")) return;
    C.dirty = false;
    loadState();
  });
  document.querySelector("#logoutBtn").addEventListener("click", async () => {
    try { await api("/admin/logout", { method: "POST" }); } catch (e) { /* cookie may already be gone */ }
    location.replace("/admin");
  });

  loadState().then(() => {
    // initTabs already restored a registered #tab hash; "add" is the deep link
    // for opening the node editor.
    const hash = (location.hash || "").replace("#", "");
    if (hash === "add") { activateTab("nodes"); openEditor(null); }
  });
  // The same deep link when the page is already open (a link pasted into the
  // running admin, a bookmark): tabs.js walks registered tabs, "add" is ours.
  window.addEventListener("hashchange", () => {
    if ((location.hash || "").replace("#", "") === "add") { activateTab("nodes"); openEditor(null); }
  });
  startPolling();
}

boot();
