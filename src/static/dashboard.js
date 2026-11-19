"use strict";
/* Inference Balancer dashboard: a gridstack board of widgets.
 *
 * The page owns the layout; the server stores it as opaque JSON in the shared
 * KV bucket, so every balancer opens the same boards. Data comes from three
 * endpoints: /api/dashboard (1 Hz fleet payload), /api/fleet/queue and
 * /api/fleet/requests (2 Hz, local + peer balancers). */

const $ = (sel) => document.querySelector(sel);

function esc(value) {
  return String(value ?? "").replace(/[&<>"']/g, (ch) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
  }[ch]));
}

function fmt(value, digits = 1) {
  return typeof value === "number" && Number.isFinite(value) ? value.toFixed(digits) : "—";
}

function pct(value) {
  return typeof value === "number" ? `${Math.round(value * 100)}%` : "—";
}

function emptyRow(cols, text = "нет данных") {
  return `<tr><td colspan="${cols}" class="muted">${text}</td></tr>`;
}

function clock(seconds) {
  if (!seconds) return "—";
  const date = new Date(seconds * 1000);
  const pad = (n) => String(n).padStart(2, "0");
  return `${pad(date.getHours())}:${pad(date.getMinutes())}:${pad(date.getSeconds())}`;
}

function flash(text, bad) {
  const box = $("#flash");
  box.textContent = text;
  box.className = "flash show" + (bad ? " bad" : "");
  clearTimeout(flash._timer);
  flash._timer = setTimeout(() => { box.className = "flash"; }, 2500);
}

function colorFor(name) {
  const palette = ["#38d9f5", "#a78bfa", "#3ee08f", "#ffc857", "#ff5b6e", "#7dd3fc", "#f472b6", "#facc15"];
  let hash = 0;
  for (const ch of String(name)) hash = (hash * 31 + ch.charCodeAt(0)) >>> 0;
  return palette[hash % palette.length];
}

// ── state ───────────────────────────────────────────────────────────────
let data = null;
let fleetQueue = null;
let fleetRequests = null;
let grid = null;
let dashName = "main";
let dashNames = [];
let dashStore = false;
let boardPinned = false;
const meta = new Map();   // widget id -> {type, settings}
const live = new Map();   // widget id -> {update(data)}
let saveTimer = null;

// ── widgets ─────────────────────────────────────────────────────────────
const REGISTRY = {};

REGISTRY.models = {
  title: "Models",
  size: { w: 12, h: 3 },
  schema: [],
  mount(body) {
    return {
      update(d) {
        const rows = (d.models || []).map((m) => `<tr>
          <td>${esc(m.label)}</td>
          <td class="muted">${esc((m.engines || []).join(", "))}</td>
          <td>${m.tps ? fmt(m.tps, 1) : "—"}</td>
          <td>${m.busy ?? 0}/${m.capacity ?? 0}</td>
          <td>${m.waiting ?? 0}</td>
          <td class="muted">${m.max_context ? Math.round(m.max_context / 1024) + "K" : "—"}</td>
          <td class="muted">${m.hit ? pct(m.hit.value) : "—"}</td>
        </tr>`).join("");
        body.innerHTML = `<table><thead><tr><th>model</th><th>engines</th><th>tok/s</th>
          <th>busy</th><th>queue</th><th>ctx</th><th>hit</th></tr></thead>
          <tbody>${rows || emptyRow(7, "нет моделей")}</tbody></table>`;
      },
    };
  },
};

REGISTRY.engines = {
  title: "Engines",
  size: { w: 6, h: 4 },
  schema: [],
  mount(body) {
    return {
      update(d) {
        const cards = Object.entries(d.engines || {}).map(([name, e]) => {
          const badge = !e.enabled ? "disabled" : e.draining ? "drain" : e.up ? "up" : "down";
          const liveInfo = (e.metrics && e.metrics.live) || {};
          const hw = (e.metrics && e.metrics.hardware) || {};
          const gpu = typeof hw.gpu_util === "number" ? `${Math.round(hw.gpu_util)}%` : "—";
          const temp = typeof hw.gpu_temp === "number" ? `${Math.round(hw.gpu_temp)}°` : "—";
          return `<div class="card">
            <div class="row"><span class="name">${esc(name)}</span>
              <span class="pill ${badge}">${badge}</span>
              ${e.cloud ? '<span class="pill">cloud</span>' : ""}
              <span class="muted" style="margin-left:auto">${esc(e.model || "—")}</span></div>
            <div class="kv">
              <div><span class="k">slots</span> ${e.busy ?? 0}/${e.gate_slots ?? 0}</div>
              <div><span class="k">live tok/s</span> ${fmt(liveInfo.tok_s, 1)}</div>
              <div><span class="k">queue</span> ${e.queued ?? 0}</div>
              <div><span class="k">engine</span> ${esc(e.engine || "—")}</div>
              <div><span class="k">gpu</span> ${gpu}</div>
              <div><span class="k">temp</span> ${temp}</div>
            </div>
            ${e.error ? `<div class="bad" style="margin-top:4px">${esc(String(e.error).slice(0, 90))}</div>` : ""}
          </div>`;
        }).join("");
        body.innerHTML = cards || `<div class="muted">нет узлов</div>`;
      },
    };
  },
};

REGISTRY.chart = {
  title: "Chart",
  size: { w: 6, h: 4 },
  schema: [
    { key: "metric", label: "metric", type: "select", options: ["tps", "queue", "busy", "temp", "cpu", "mem"], def: "tps" },
    { key: "limit", label: "samples", type: "number", def: 120 },
  ],
  mount(body, settings) {
    const metric = settings.metric || "tps";
    const capacity = Math.max(20, Math.min(600, Number(settings.limit) || 120));
    const history = new Map();
    body.innerHTML = `<canvas height="120"></canvas>`;
    const canvas = body.querySelector("canvas");

    const sample = (d) => {
      const points = new Map();
      for (const [name, e] of Object.entries(d.engines || {})) {
        const hw = (e.metrics && e.metrics.hardware) || {};
        const liveInfo = (e.metrics && e.metrics.live) || {};
        let value = 0;
        if (metric === "tps") value = Number(liveInfo.tok_s) || 0;
        else if (metric === "queue") value = Number(e.queued) || 0;
        else if (metric === "busy") value = Number(e.busy) || 0;
        else if (metric === "temp") value = Number(hw.gpu_temp) || 0;
        else if (metric === "cpu") value = Number(hw.cpu) || 0;
        else if (metric === "mem") value = Number(hw.ram_used) || 0;
        points.set(name, value);
      }
      return points;
    };

    const draw = () => {
      const dpr = window.devicePixelRatio || 1;
      /* clientWidth/clientHeight include the body padding — subtract it so the
         canvas never spills and the widget body keeps scrollbar-free */
      const style = getComputedStyle(body);
      const padX = parseFloat(style.paddingLeft) + parseFloat(style.paddingRight);
      const padY = parseFloat(style.paddingTop) + parseFloat(style.paddingBottom);
      const width = Math.max(80, Math.floor(body.clientWidth - padX));
      const height = Math.max(60, Math.floor(body.clientHeight - padY));
      canvas.width = Math.round(width * dpr);
      canvas.height = Math.round(height * dpr);
      canvas.style.width = `${width}px`;
      canvas.style.height = `${height}px`;
      const ctx = canvas.getContext("2d");
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
      ctx.clearRect(0, 0, width, height);
      let max = 1;
      for (const series of history.values()) for (const value of series) max = Math.max(max, value);
      ctx.strokeStyle = "rgba(29,42,61,.8)";
      ctx.beginPath();
      for (let i = 0; i <= 3; i++) {
        const y = (height / 3) * i + 0.5;
        ctx.moveTo(0, y);
        ctx.lineTo(width, y);
      }
      ctx.stroke();
      for (const [name, series] of history) {
        ctx.strokeStyle = colorFor(name);
        ctx.lineWidth = 1.5;
        ctx.beginPath();
        series.forEach((value, index) => {
          const x = (index / Math.max(1, capacity - 1)) * width;
          const y = height - (value / max) * (height - 6) - 3;
          if (index === 0) ctx.moveTo(x, y); else ctx.lineTo(x, y);
        });
        ctx.stroke();
      }
      ctx.fillStyle = "rgba(127,147,172,.9)";
      ctx.font = "10px ui-sans-serif, system-ui";
      ctx.fillText(`${metric} · max ${max.toFixed(max >= 10 ? 0 : 1)}`, 4, 11);
    };

    return {
      update(d) {
        for (const [name, value] of sample(d)) {
          const series = history.get(name) || [];
          series.push(value);
          while (series.length > capacity) series.shift();
          history.set(name, series);
        }
        draw();
      },
      resize: draw,
    };
  },
};

REGISTRY.queue = {
  title: "Queue",
  size: { w: 6, h: 4 },
  schema: [
    { key: "source", label: "source", type: "select", options: ["local", "all"], def: "local" },
    { key: "limit", label: "rows", type: "number", def: 12 },
  ],
  mount(body, settings) {
    const source = settings.source || "local";
    const limit = Math.max(3, Math.min(50, Number(settings.limit) || 12));
    return {
      update(d) {
        if (source === "all" && fleetQueue) {
          const self = fleetQueue.self || {};
          const rows = [{
            node: self.node || "—", self: true,
            queue: self.queue_waiting ?? 0,
            busy: (self.backends || []).reduce((n, b) => n + (b.busy || 0), 0),
            slots: (self.backends || []).reduce((n, b) => n + (b.gate_slots || 0), 0),
            backends: (self.backends || []).length,
            age: 0,
          }];
          for (const peer of fleetQueue.peers || []) {
            rows.push({
              node: peer.node || peer.url || "—", self: false,
              queue: peer.queue_waiting ?? 0,
              busy: peer.busy ?? 0, slots: peer.slots ?? 0,
              backends: peer.up_backends ?? 0,
              age: peer.seen_ago_s ?? 0,
            });
          }
          body.innerHTML = `<table><thead><tr><th>balancer</th><th>queue</th>
            <th>busy</th><th>nodes</th><th>seen</th></tr></thead><tbody>
            ${rows.slice(0, limit).map((r) => `<tr style="${r.self ? "background:rgba(56,217,245,.06)" : ""}">
              <td>${esc(r.node)}${r.self ? ' <span class="pill up">this</span>' : ""}</td>
              <td>${r.queue}</td>
              <td>${r.busy}/${r.slots}</td>
              <td>${r.backends}</td>
              <td class="muted">${fmt(r.age, 0)}s</td>
            </tr>`).join("")}</tbody></table>`;
          return;
        }
        const rows = Object.entries(d.engines || {}).map(([name, e]) => `<tr>
          <td>${esc(name)}</td>
          <td>${e.queued ?? 0}</td>
          <td>${e.waiting ?? 0}</td>
          <td>${e.outside_slots ?? 0}</td>
          <td>${e.busy ?? 0}/${e.gate_slots ?? 0}</td>
        </tr>`).slice(0, limit).join("");
        body.innerHTML = `<table><thead><tr><th>engine</th><th>queued</th>
          <th>waiting</th><th>over</th><th>busy</th></tr></thead>
          <tbody>${rows || emptyRow(5)}</tbody></table>`;
      },
    };
  },
};

REGISTRY.live = {
  title: "Live requests",
  size: { w: 6, h: 4 },
  schema: [{ key: "limit", label: "rows", type: "number", def: 12 }],
  mount(body, settings) {
    const limit = Math.max(3, Math.min(50, Number(settings.limit) || 12));
    return {
      update(d) {
        const rows = [];
        for (const [name, e] of Object.entries(d.engines || {})) {
          const liveInfo = (e.metrics && e.metrics.live) || {};
          for (const request of (liveInfo.requests || [])) rows.push({ name, request });
        }
        body.innerHTML = `<table><thead><tr><th>engine</th><th>model</th><th>state</th>
          <th>prompt</th><th>gen</th><th>tok/s</th><th>s</th></tr></thead><tbody>
          ${rows.slice(0, limit).map(({ name, request }) => `<tr>
            <td>${esc(name)}</td>
            <td class="muted">${esc(request.model || "—")}</td>
            <td class="warnc">${esc(request.state || "—")}</td>
            <td>${request.prompt_tokens ?? "—"}</td>
            <td>${request.generated ?? "—"}</td>
            <td>${fmt(request.tok_s, 1)}</td>
            <td class="muted">${fmt(request.elapsed_s, 0)}</td>
          </tr>`).join("") || emptyRow(7, "нет активных запросов")}</tbody></table>`;
      },
    };
  },
};

REGISTRY.requests = {
  title: "Request history",
  size: { w: 8, h: 5 },
  schema: [
    { key: "source", label: "source", type: "select", options: ["local", "all"], def: "local" },
    { key: "limit", label: "rows", type: "number", def: 20 },
  ],
  mount(body, settings) {
    const source = settings.source || "local";
    const limit = Math.max(5, Math.min(100, Number(settings.limit) || 20));

    const identityFor = (recent, backend, at) => {
      let best = null;
      let bestDelta = Infinity;
      for (const row of recent) {
        if (row.backend !== backend) continue;
        const delta = Math.abs((row.at || 0) - (at || 0));
        if (delta < bestDelta && delta <= 5) { best = row; bestDelta = delta; }
      }
      return best;
    };

    const localRows = (d) => {
      const rows = [];
      const recent = d.recent || [];
      for (const [name, e] of Object.entries(d.engines || {})) {
        for (const r of ((e.metrics && e.metrics.requests) || [])) {
          const ident = identityFor(recent, name, r.time);
          rows.push({
            at: r.time, node: null, engine: name, model: e.label || e.model || "—",
            ip: ident && ident.client_ip, user: ident && ident.user, hint: ident && ident.token_hint,
            prompt: r.prompt_tokens, out: r.output_tokens, tps: r.decode_tok_s, finish: r.finish,
          });
        }
      }
      for (const r of recent) {
        const path = (r.path || "").split("?")[0];
        if (path !== "/v1/chat/completions" && path !== "/v1/messages") continue;
        rows.push({
          at: r.at, node: null, engine: r.backend, model: r.model || "—",
          ip: r.client_ip, user: r.user, hint: r.token_hint,
          prompt: r.prompt_tokens, out: r.output_tokens, tps: r.decode_tok_s,
          finish: r.finish || (r.status ? `HTTP ${r.status}` : "—"),
        });
      }
      return rows;
    };

    return {
      update(d) {
        let rows = [];
        if (source === "all" && fleetRequests) {
          const collect = (payload, node) => {
            for (const r of (payload.recent || [])) {
              const path = (r.path || "").split("?")[0];
              if (path !== "/v1/chat/completions" && path !== "/v1/messages") continue;
              rows.push({
                at: r.at, node, engine: r.backend, model: r.model || "—",
                ip: r.client_ip, user: r.user, hint: r.token_hint,
                prompt: r.prompt_tokens, out: r.output_tokens, tps: r.decode_tok_s,
                finish: r.finish || (r.status ? `HTTP ${r.status}` : "—"),
              });
            }
          };
          const self = fleetRequests.self || {};
          collect(self, `${self.node || "—"} · this`);
          for (const peer of fleetRequests.peers || []) collect(peer, peer.node || peer.url || "—");
        } else {
          rows = localRows(d);
        }
        rows.sort((a, b) => (b.at || 0) - (a.at || 0));
        body.innerHTML = `<table><thead><tr><th>time</th><th>node</th><th>engine</th><th>ip</th>
          <th>user</th><th>prompt</th><th>out</th><th>tok/s</th><th>finish</th></tr></thead><tbody>
          ${rows.slice(0, limit).map((r) => `<tr>
            <td>${clock(r.at)}</td>
            <td class="muted">${esc(r.node || "—")}</td>
            <td>${esc(r.engine)}</td>
            <td class="muted">${esc(r.ip || "—")}</td>
            <td class="muted" title="${esc(r.hint || "")}">${esc(r.user || r.hint || "—")}</td>
            <td>${r.prompt ?? "—"}</td>
            <td>${r.out ?? "—"}</td>
            <td>${fmt(r.tps, 1)}</td>
            <td>${esc(r.finish || "—")}</td>
          </tr>`).join("") || emptyRow(9, "нет запросов")}</tbody></table>`;
      },
    };
  },
};

REGISTRY.log = {
  title: "Balancer log",
  size: { w: 4, h: 5 },
  schema: [{ key: "limit", label: "rows", type: "number", def: 20 }],
  mount(body, settings) {
    const limit = Math.max(5, Math.min(100, Number(settings.limit) || 20));
    return {
      update(d) {
        body.innerHTML = `<table><thead><tr><th>time</th><th>engine</th><th>path</th>
          <th>status</th><th>ms</th></tr></thead><tbody>
          ${(d.recent || []).slice(0, limit).map((r) => `<tr>
            <td>${clock(r.at)}</td>
            <td>${esc(r.backend || "—")}</td>
            <td class="muted">${esc((r.path || "").replace("/v1/", ""))}</td>
            <td class="${(r.status || 0) >= 500 ? "bad" : "ok"}">${r.status ?? "—"}</td>
            <td class="muted">${r.ms ?? "—"}</td>
          </tr>`).join("") || emptyRow(5, "пусто")}</tbody></table>`;
      },
    };
  },
};

REGISTRY.cloud = {
  title: "Cloud endpoints",
  size: { w: 4, h: 3 },
  schema: [],
  mount(body) {
    return {
      update(d) {
        const rows = Object.entries(d.engines || {})
          .filter(([, e]) => e.cloud)
          .map(([name, e]) => `<tr>
            <td>${esc(name)}</td>
            <td class="${e.up ? "ok" : "bad"}">${e.up ? "up" : "down"}</td>
            <td class="muted">${esc((e.models || []).slice(0, 3).join(", ") || "—")}</td>
          </tr>`).join("");
        body.innerHTML = `<table><thead><tr><th>node</th><th>state</th><th>models</th></tr></thead>
          <tbody>${rows || emptyRow(3, "облачных точек нет")}</tbody></table>`;
      },
    };
  },
};

// ── board ───────────────────────────────────────────────────────────────
function defaultLayout() {
  return [
    { id: "models", type: "models", x: 0, y: 0, w: 12, h: 3, settings: {} },
    { id: "engines", type: "engines", x: 0, y: 3, w: 6, h: 5, settings: {} },
    { id: "chart-tps", type: "chart", x: 6, y: 3, w: 6, h: 3, settings: { metric: "tps" } },
    { id: "queue", type: "queue", x: 6, y: 6, w: 6, h: 3, settings: { source: "local" } },
    { id: "requests", type: "requests", x: 0, y: 8, w: 8, h: 5, settings: { source: "local" } },
    { id: "log", type: "log", x: 8, y: 8, w: 4, h: 5, settings: {} },
  ];
}

function clearBoard() {
  if (grid) grid.removeAll(false);
  meta.clear();
  live.clear();
  $("#grid").innerHTML = "";
}

function addWidget(type, item) {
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
          <button class="w-set" title="настройки виджета">⚙</button>
          <button class="w-del" title="убрать виджет">✕</button>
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
  wrapper.querySelector(".w-del").addEventListener("click", (event) => {
    event.stopPropagation();
    removeWidget(id);
  });
  wrapper.querySelector(".w-set").addEventListener("click", (event) => {
    event.stopPropagation();
    openSettings(id);
  });
  if (data) live.get(id).update(data);
  return id;
}

function removeWidget(id) {
  const wrapper = document.querySelector(`.grid-stack-item[gs-id="${CSS.escape(id)}"]`);
  if (wrapper && grid) grid.removeWidget(wrapper, false);
  meta.delete(id);
  live.delete(id);
  schedulePersist();
}

function remount(id) {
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
  if (data) live.get(id).update(data);
}

function saveLayout() {
  if (!grid) return { version: 1, widgets: [] };
  const items = grid.save(false).map((node) => {
    const info = meta.get(node.id) || {};
    return {
      id: node.id, x: node.x, y: node.y, w: node.w, h: node.h,
      type: info.type || "models", settings: info.settings || {},
    };
  });
  return { version: 1, widgets: items };
}

function schedulePersist() {
  clearTimeout(saveTimer);
  saveTimer = setTimeout(persist, 800);
}

async function persist() {
  if (!dashStore) return;
  const layout = saveLayout();
  try {
    const response = await fetch(`/api/dashboards/${encodeURIComponent(dashName)}`, {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(layout),
    });
    const payload = await response.json().catch(() => ({}));
    if (!response.ok || payload.ok === false) throw new Error(payload.error || `HTTP ${response.status}`);
  } catch (err) {
    flash(`не сохранено: ${err.message || err}`, true);
  }
}

async function loadBoard(name) {
  dashName = name;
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
}

function renderDashSelect() {
  const select = $("#dashSel");
  const options = dashNames.length ? dashNames : ["main"];
  select.innerHTML = options.map((name) => `<option value="${esc(name)}">${esc(name)}</option>`).join("");
  select.value = options.includes(dashName) ? dashName : options[0];
}

async function refreshDashboards() {
  try {
    const payload = await fetch("/api/dashboards", { cache: "no-store" }).then((r) => r.json());
    dashStore = payload.store === true;
    dashNames = payload.names || [];
    /* a fresh browser (no #board in the url, nothing remembered) opens the
       board the team marked as default */
    if (!boardPinned && payload.default) {
      await loadBoard(payload.default);
      return;
    }
    if (!dashNames.includes(dashName)) {
      await loadBoard(payload.default && dashNames.includes(payload.default) ? payload.default : (dashNames[0] || "main"));
      return;
    }
  } catch (err) {
    /* the board still works from the default layout */
  }
  renderDashSelect();
}

// ── settings modal ──────────────────────────────────────────────────────
let settingsTarget = null;

function openSettings(id) {
  const info = meta.get(id);
  if (!info) return;
  const def = REGISTRY[info.type] || REGISTRY.models;
  const fields = [{ key: "title", label: "заголовок (необязательно)", type: "text" }, ...(def.schema || [])];
  settingsTarget = id;
  $("#modalTitle").textContent = `${def.title || info.type} — настройки`;
  $("#modalFields").innerHTML = fields.map((field) => {
    const value = info.settings[field.key] ?? field.def ?? "";
    if (field.type === "select") {
      return `<label>${esc(field.label || field.key)}</label>
        <select data-key="${esc(field.key)}">${field.options.map((option) =>
          `<option value="${esc(option)}"${String(option) === String(value) ? " selected" : ""}>${esc(option)}</option>`).join("")}</select>`;
    }
    const type = field.type === "number" ? "number" : "text";
    return `<label>${esc(field.label || field.key)}</label>
      <input type="${type}" data-key="${esc(field.key)}" value="${esc(value)}">`;
  }).join("");
  $("#modal").classList.add("open");
}

function closeSettings() {
  settingsTarget = null;
  $("#modal").classList.remove("open");
}

function saveSettings() {
  if (!settingsTarget) return closeSettings();
  const info = meta.get(settingsTarget);
  const def = REGISTRY[info.type] || REGISTRY.models;
  const fields = [{ key: "title", type: "text" }, ...(def.schema || [])];
  for (const field of fields) {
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
}

// ── polling ─────────────────────────────────────────────────────────────
function updateChips(d) {
  const health = d.health || {};
  const backends = health.backends || [];
  const busy = backends.reduce((n, b) => n + (b.busy || 0), 0);
  const slots = backends.reduce((n, b) => n + (b.gate_slots || 0), 0);
  const chips = [
    ["queue", health.queue_waiting ?? 0],
    ["slots", `${busy}/${slots}`],
    ["sticky", health.sticky_conversations ?? 0],
    ["uptime", `${Math.round((health.uptime_s || 0) / 60)}m`],
  ];
  $("#chips").innerHTML = chips
    .map(([key, value]) => `<span class="chip">${esc(key)} <b>${esc(value)}</b></span>`).join("");
}

async function pollDashboard() {
  try {
    const response = await fetch("/api/dashboard", { cache: "no-store" });
    if (response.status === 401) { location.replace("/dashboard"); return; }
    data = await response.json();
    $("#conn").classList.add("ok");
    updateChips(data);
    for (const widget of live.values()) {
      if (widget && widget.update) widget.update(data);
    }
  } catch (err) {
    $("#conn").classList.remove("ok");
  }
}

async function pollFleet() {
  try {
    const [queue, requests] = await Promise.all([
      fetch("/api/fleet/queue", { cache: "no-store" }).then((r) => (r.ok ? r.json() : null)),
      fetch("/api/fleet/requests", { cache: "no-store" }).then((r) => (r.ok ? r.json() : null)),
    ]);
    fleetQueue = queue;
    fleetRequests = requests;
  } catch (err) {
    /* keep the last fleet snapshot */
  }
}

// ── boot ────────────────────────────────────────────────────────────────
function boot() {
  const fromHash = location.hash.replace(/^#/, "");
  const remembered = localStorage.getItem("ib-dash");
  boardPinned = Boolean(fromHash || remembered);
  dashName = fromHash || remembered || "main";

  $("#addSel").innerHTML = Object.entries(REGISTRY)
    .map(([type, def]) => `<option value="${esc(type)}">${esc(def.title)}</option>`).join("");

  grid = GridStack.init({
    column: 12,
    cellHeight: 56,
    margin: 6,
    mode: "top",
    handle: ".w-head",
    resizable: { handles: "e,se,s,sw,w" },
    alwaysShowResizeHandle: true,
  });
  grid.on("change", () => schedulePersist());

  $("#dashSel").addEventListener("change", (event) => {
    if (event.target.value) loadBoard(event.target.value);
  });

  $("#dashNew").addEventListener("click", async () => {
    const name = prompt("Имя нового дашборда (латиница, цифры, - _):", "board-2");
    if (!name) return;
    const clean = name.trim().replace(/[^A-Za-z0-9._-]+/g, "-").slice(0, 40);
    if (!clean) return;
    await fetch(`/api/dashboards/${encodeURIComponent(clean)}`, {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ version: 1, widgets: defaultLayout() }),
    });
    if (!dashNames.includes(clean)) dashNames.push(clean);
    await loadBoard(clean);
  });

  $("#dashDel").addEventListener("click", async () => {
    if (!confirm(`Удалить дашборд «${dashName}»?`)) return;
    await fetch(`/api/dashboards/${encodeURIComponent(dashName)}`, { method: "DELETE" });
    dashNames = dashNames.filter((name) => name !== dashName);
    await loadBoard(dashNames[0] || "main");
  });

  $("#dashDefault").addEventListener("click", async () => {
    await fetch("/api/dashboards/default", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ name: dashName }),
    });
    flash(`«${dashName}» открывается по умолчанию`);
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

  refreshDashboards()
    .then(() => loadBoard(dashName))
    .then(() => pollDashboard());
  setInterval(pollDashboard, 1000);
  pollFleet();
  setInterval(pollFleet, 2000);
}

document.addEventListener("DOMContentLoaded", boot);
