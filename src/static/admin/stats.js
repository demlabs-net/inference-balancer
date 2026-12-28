/* Admin "Statistics" tab: the fleet usage ledger (same numbers as the quota
 * counters) split per user/token/model/node and time bucket, with filters and
 * a CSV export. Data comes from /api/stats over the shared store. */

import { esc } from "/static/ui.js";
import { api, showErr, showOk, setHtml } from "/static/admin-core.js";
import { registerTab } from "/static/admin-tabs.js";

const $ = (sel) => document.querySelector(sel);

const fmt = (n) => (Number(n) || 0).toLocaleString("en-US");

function query() {
  const dims = [...document.querySelectorAll("#stDims input:checked")].map((i) => i.value);
  const p = new URLSearchParams();
  p.set("window", $("#stWindow").value);
  if ($("#stGran").value) p.set("granularity", $("#stGran").value);
  p.set("group_by", dims.join(","));
  for (const [id, key] of [["#stUser", "user"], ["#stToken", "token"], ["#stModel", "model"]]) {
    const value = $(id).value.trim();
    if (value) p.set(key, value);
  }
  return p;
}

async function loadStats() {
  const btn = $("#stLoad");
  btn.disabled = true;
  // Capture dims at request time: the checkboxes may move while the fetch is
  // in flight, and rendering the rows against the NEW selection mislabels
  // columns. Header colspan must follow the same captured set.
  const params = query();
  const dims = (params.get("group_by") || "").split(",").filter(Boolean);
  const show = (dim) => dims.includes(dim);
  const cols = dims.length + 6;
  try {
    const d = await api("/api/stats?" + params.toString());
    if (!d.store) {
      setHtml("#stHead", "");
      setHtml("#stRows", `<tr><td colspan="${cols}" class="muted">this balancer runs without a shared store: statistics are unavailable</td></tr>`);
      return;
    }
    const t = d.total || {};
    $("#stTotal").textContent =
      `${d.granularity === "hour" ? "hourly" : "daily"} · ${d.rows.length} rows · ` +
      `${fmt(t.requests)} req · prompt ${fmt(t.prompt)} · completion ${fmt(t.completion)} · ` +
      `cached ${fmt(t.cached)} · reasoning ${fmt(t.reasoning)} · ${fmt(t.tokens)} tokens`;
    const head = [
      show("bucket") ? "<th>bucket</th>" : "",
      show("user") ? "<th>user</th>" : "",
      show("token") ? "<th>token</th>" : "",
      show("model") ? "<th>model</th>" : "",
      show("node") ? "<th>node</th>" : "",
      "<th>req</th><th>prompt</th><th>completion</th><th>cached</th><th>reasoning</th><th>tokens</th>",
    ].join("");
    const body = d.rows.map((r) => `<tr>
      ${show("bucket") ? `<td class="muted">${esc(r.bucket)}</td>` : ""}
      ${show("user") ? `<td>${esc(r.user || "—")}</td>` : ""}
      ${show("token") ? `<td><code>${esc(r.token)}</code></td>` : ""}
      ${show("model") ? `<td>${esc(r.model)}</td>` : ""}
      ${show("node") ? `<td class="muted">${esc(r.node)}</td>` : ""}
      <td>${fmt(r.requests)}</td><td>${fmt(r.prompt)}</td><td>${fmt(r.completion)}</td>
      <td>${fmt(r.cached)}</td><td>${fmt(r.reasoning)}</td><td>${fmt(r.tokens)}</td>
    </tr>`).join("") || `<tr><td colspan="${cols}" class="muted">no usage in this window</td></tr>`;
    setHtml("#stHead", head);
    setHtml("#stRows", body);
  } catch (e) {
    showErr("statistics: " + (e.message || e));
  } finally {
    btn.disabled = false;
  }
}

function exportCsv() {
  // The CSV carries every column regardless of group_by; Excel opens it fine.
  const a = document.createElement("a");
  a.href = "/api/stats?" + query().toString() + "&format=csv";
  a.download = "balancer-stats.csv";
  a.click();
  showOk("csv requested");
}

registerTab({
  id: "stats",
  title: "Statistics",
  order: 40,
  mount(section) {
    section.innerHTML = `
    <div class="panel">
      <div class="row">
        <h2 style="margin:0 auto 0 0">Fleet usage</h2>
        <span class="muted" id="stTotal">—</span>
      </div>
      <div class="row" style="margin-top:8px">
        <label>window
          <select id="stWindow">
            <option value="24h">last 24 h</option>
            <option value="3d">last 3 days</option>
            <option value="7d" selected>last 7 days</option>
            <option value="31d">last 31 days</option>
            <option value="365d">last year</option>
          </select>
        </label>
        <label>granularity
          <select id="stGran">
            <option value="">auto (hour for ≤2 days)</option>
            <option value="hour">hour (last 2 days only)</option>
            <option value="day">day</option>
          </select>
        </label>
        <span id="stDims" style="display:inline-flex;gap:10px;align-items:center">
          group by
          <label><input type="checkbox" value="bucket" checked> bucket</label>
          <label><input type="checkbox" value="user"> user</label>
          <label><input type="checkbox" value="token" checked> token</label>
          <label><input type="checkbox" value="model"> model</label>
          <label><input type="checkbox" value="node"> node</label>
        </span>
      </div>
      <div class="row" style="margin-top:6px">
        <label>user <input id="stUser" size="14"></label>
        <label>token <input id="stToken" size="14"></label>
        <label>model (substring) <input id="stModel" size="18"></label>
        <button class="primary" id="stLoad">load</button>
        <button id="stCsv">csv</button>
      </div>
      <div class="muted" style="margin-top:6px">
        cached and reasoning are parts of prompt/completion, not extra totals;
        tokens = prompt + completion. Hour buckets live 48 h.
      </div>
    </div>
    <div class="panel">
      <table><thead><tr id="stHead"></tr></thead><tbody id="stRows"></tbody></table>
    </div>`;
    $("#stLoad").addEventListener("click", loadStats);
    $("#stCsv").addEventListener("click", exportCsv);
    for (const id of ["#stWindow", "#stGran"]) $(id).addEventListener("change", loadStats);
    for (const input of document.querySelectorAll("#stDims input")) input.addEventListener("change", loadStats);
  },
  onShow: () => { if (!$("#stHead").children.length) loadStats(); },
  refresh() { /* on demand: the ledger is heavy, no auto-poll here */ },
});
