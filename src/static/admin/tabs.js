/* Declarative tab registry for the admin page.
 *
 * Each tab lives in its own module and registers itself:
 *   registerTab({ id, title, order, mount(section), onShow?, refresh?, pollGuard? })
 * The bar, the sections and the #hash restoration are built from the
 * registry, so opening /admin#users lands on Users and adding a new tab is a
 * one-file change (create admin-<tab>.js + one import in main.js). */

const tabs = new Map();   // id -> definition
let active = null;

export function registerTab(def) {
  if (!def || !def.id || typeof def.mount !== "function") {
    throw new Error("registerTab: id and mount(section) are required");
  }
  tabs.set(def.id, def);
}

export function registeredTabs() {
  return Array.from(tabs.values()).sort((a, b) => (a.order ?? 100) - (b.order ?? 100));
}

export function activeTab() { return active; }

/// Build the tab bar and mount every registered tab into .page, then restore
/// the location hash (if it names a registered tab).
export function initTabs() {
  const bar = document.getElementById("tabBar");
  const page = document.querySelector(".page");
  for (const def of registeredTabs()) {
    const btn = document.createElement("button");
    btn.className = "tab";
    btn.dataset.tab = def.id;
    btn.textContent = def.title;
    btn.addEventListener("click", () => activateTab(def.id));
    bar.appendChild(btn);

    const section = document.createElement("section");
    section.id = "tab-" + def.id;
    section.style.display = "none";
    page.appendChild(section);
    def.mount(section);
  }
  const hash = (location.hash || "").replace("#", "");
  // Restore the #tab from the URL, or open the first tab (Nodes) — the old
  // static markup always showed one section, a blank page is a regression.
  // replaceState (not push) so the initial tab is not a history entry.
  activateTab(hash && tabs.has(hash) ? hash : registeredTabs()[0].id, { fromUrl: true });
  // A hash that changes without a page load — a pasted link, browser Back, a
  // link from another page of the app — must move the page too, and Back must
  // walk the tabs the user visited.
  window.addEventListener("hashchange", () => {
    const h = (location.hash || "").replace("#", "");
    if (h && tabs.has(h) && h !== active) activateTab(h, { fromUrl: true });
  });
}

/// Show one tab, hide the rest, keep the hash in sync and let the tab load
/// its own data (onShow). A switch the user made through the tab bar pushes a
/// history entry (so Back returns to the previous tab); a switch that came FROM
/// the URL replaces instead, or Back would bounce between the same two tabs.
export function activateTab(id, { fromUrl = false } = {}) {
  const def = tabs.get(id);
  if (!def) return;
  for (const t of tabs.values()) {
    const section = document.getElementById("tab-" + t.id);
    if (section) section.style.display = t.id === id ? "" : "none";
  }
  for (const btn of document.querySelectorAll("[data-tab]")) {
    btn.classList.toggle("active", btn.dataset.tab === id);
  }
  if (location.hash !== "#" + id) {
    if (fromUrl) history.replaceState(null, "", "#" + id);
    else history.pushState(null, "", "#" + id);
  }
  active = id;
  if (typeof def.onShow === "function") def.onShow();
}

/// Re-render every mounted tab from the current state (one /api/admin/state
/// refresh). Tabs re-render hidden sections too — setHtml keeps that cheap.
export function refreshAll() {
  for (const def of registeredTabs()) {
    if (typeof def.refresh === "function") {
      try { def.refresh(); } catch (err) { /* a broken tab must not stop the others */ }
    }
  }
}

/// Re-render one tab by id (used cross-tab, e.g. after a node edit changes the
/// raw config JSON shown on the Settings tab).
export function refreshTab(id) {
  const def = tabs.get(id);
  if (def && typeof def.refresh === "function") def.refresh();
}

/// True when any mounted tab holds unsaved UI that the 5 s poll must not
/// clobber (open editors, focused inputs).
export function someTabBlocksPoll() {
  for (const def of tabs.values()) {
    if (typeof def.pollGuard === "function" && def.pollGuard()) return true;
  }
  return false;
}
