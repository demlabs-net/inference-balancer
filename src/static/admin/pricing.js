/* Admin "Price list" tab: subscription sets (monthly allowance + flat price +
 * per-model overage tariffs) stored in the fleet KV, and the monthly bills
 * computed from the usage ledger. Prices are per 1M tokens; "*" is the
 * catch-all tariff of a plan. */

import { esc } from "/static/ui.js";
import { api, showErr, showOk, setHtml } from "/static/admin-core.js";
import { registerTab } from "/static/admin-tabs.js";

const $ = (sel) => document.querySelector(sel);

const fmt = (n) => (Number(n) || 0).toLocaleString("en-US");
const money = (n) => (Number(n) || 0).toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 });

let PL = { currency: "", plans: [] }; // editor state: array keeps row order

async function loadPricing() {
  try {
    const d = await api("/api/admin/pricing");
    const p = d.pricing;
    PL = {
      currency: (p && p.currency) || "RUB",
      plans: p
        ? Object.entries(p.plans || {}).map(([name, plan]) => ({
            name,
            monthly_tokens: plan.monthly_tokens || 0,
            price: plan.price || 0,
            rates: Object.entries(plan.overage || {}).map(([model, r]) => ({ model, ...r })),
          }))
        : [],
    };
    $("#plCurrency").value = PL.currency;
    renderPlans();
    $("#plHint").textContent = p ? "loaded from the fleet store" : "no price list yet — billing shows raw usage only";
  } catch (e) {
    showErr("pricing: " + (e.message || e));
  }
}

function renderPlans() {
  setHtml("#plPlans", PL.plans.map((plan, pi) => `
    <div class="panel" data-plan="${pi}" style="margin:8px 0">
      <div class="row">
        <label>plan name <input data-pf="name" value="${esc(plan.name)}" size="14"></label>
        <label>monthly tokens <input data-pf="monthly" type="number" min="0" value="${plan.monthly_tokens}" style="width:120px"></label>
        <label>flat price <input data-pf="price" type="number" min="0" step="0.01" value="${plan.price}" style="width:110px"></label>
        <button data-act="add-rate" data-plan="${pi}">+ rate</button>
        <button class="danger" data-act="del-plan" data-plan="${pi}">delete plan</button>
      </div>
      <table style="margin-top:6px"><thead><tr>
        <th>model ("*" = all others)</th><th>prompt</th><th>completion</th><th>cached</th><th>reasoning</th><th></th>
      </tr></thead><tbody>
        ${plan.rates.map((r, ri) => `<tr>
          <td><input data-rf="model" data-plan="${pi}" data-rate="${ri}" value="${esc(r.model)}" size="18"></td>
          <td><input data-rf="prompt" data-plan="${pi}" data-rate="${ri}" type="number" min="0" step="0.01" value="${r.prompt}" style="width:90px"></td>
          <td><input data-rf="completion" data-plan="${pi}" data-rate="${ri}" type="number" min="0" step="0.01" value="${r.completion}" style="width:90px"></td>
          <td><input data-rf="cached" data-plan="${pi}" data-rate="${ri}" type="number" min="0" step="0.01" value="${r.cached}" style="width:90px"></td>
          <td><input data-rf="reasoning" data-plan="${pi}" data-rate="${ri}" type="number" min="0" step="0.01" value="${r.reasoning}" style="width:90px"></td>
          <td><button class="danger" data-act="del-rate" data-plan="${pi}" data-rate="${ri}">×</button></td>
        </tr>`).join("") || '<tr><td colspan="6" class="muted">no tariffs: overage stays unpriced</td></tr>'}
      </tbody></table>
    </div>`).join("") || '<div class="muted">no plans</div>');
}

// Inputs edit the in-memory model directly; rows are keyed by position.
function bindPlanInput(event) {
  const el = event.target;
  const pi = Number(el.dataset.plan);
  if (el.dataset.pf) {
    const plan = PL.plans[pi];
    plan[el.dataset.pf === "monthly" ? "monthly_tokens" : el.dataset.pf === "price" ? "price" : "name"] =
      el.dataset.pf === "name" ? el.value : Number(el.value) || 0;
  } else if (el.dataset.rf) {
    PL.plans[pi].rates[Number(el.dataset.rate)][el.dataset.rf] =
      el.dataset.rf === "model" ? el.value : Number(el.value) || 0;
  }
}

async function savePricing() {
  const plans = {};
  for (const plan of PL.plans) {
    const name = String(plan.name || "").trim();
    if (!name) { showErr("every plan needs a name"); return; }
    if (plans[name]) { showErr(`duplicate plan "${name}"`); return; }
    const overage = {};
    for (const r of plan.rates) {
      const model = String(r.model || "").trim();
      if (!model) continue;
      overage[model] = {
        prompt: Number(r.prompt) || 0,
        completion: Number(r.completion) || 0,
        cached: Number(r.cached) || 0,
        reasoning: Number(r.reasoning) || 0,
      };
    }
    plans[name] = { monthly_tokens: Number(plan.monthly_tokens) || 0, price: Number(plan.price) || 0, overage };
  }
  try {
    await api("/api/admin/pricing", {
      method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ currency: $("#plCurrency").value.trim() || "RUB", plans }),
    });
    showOk("price list saved fleet-wide");
    loadPricing();
    loadBills();
  } catch (e) {
    showErr("pricing: " + (e.message || e));
  }
}

async function loadBills() {
  const month = $("#blMonth").value.trim() || new Date().toISOString().slice(0, 7);
  $("#blMonth").value = month;
  try {
    const d = await api("/api/billing?month=" + encodeURIComponent(month));
    if (!d.store) {
      setHtml("#billRows", '<tr><td colspan="8" class="muted">no shared store: billing is unavailable</td></tr>');
      return;
    }
    $("#blTotals").textContent = d.has_price_list
      ? `${month} · commercial ${money(d.totals.commercial)} ${d.currency} · internal ${money(d.totals.internal)} ${d.currency}`
      : `${month} · no price list — totals are zero, usage shown raw`;
    setHtml("#billRows", d.users.map((u) => `
      <tr>
        <td>${esc(u.user)}${u.display ? ` <span class="muted">${esc(u.display)}</span>` : ""}</td>
        <td class="muted">${u.commercial ? "billed" : "internal"} · ${esc(u.plan || "—")}</td>
        <td>${fmt(u.used)}</td>
        <td>${fmt(u.included)}</td>
        <td>${fmt(u.overage_used)}${u.unpriced_tokens ? ` <span class="bad">(unpriced ${fmt(u.unpriced_tokens)})</span>` : ""}</td>
        <td>${money(u.base)}</td>
        <td>${money(u.overage_cost)}</td>
        <td><b>${money(u.total)}</b></td>
      </tr>
      ${u.by_model.map((m) => `<tr class="muted"><td style="padding-left:22px">${esc(m.model)}</td>
        <td>${fmt(m.requests)} req</td><td>${fmt(m.tokens)}</td>
        <td>prompt ${fmt(m.prompt)} · completion ${fmt(m.completion)}</td>
        <td>${fmt(m.overage_tokens)}</td><td colspan="2">cached ${fmt(m.cached)} · reasoning ${fmt(m.reasoning)}</td>
        <td>${money(m.overage_cost)}</td></tr>`).join("")}
    `).join("") || '<tr><td colspan="8" class="muted">nothing to bill this month</td></tr>');
    setHtml("#blCurrency", d.currency || "");
  } catch (e) {
    showErr("billing: " + (e.message || e));
  }
}

registerTab({
  id: "pricing",
  title: "Price list",
  order: 35,
  mount(section) {
    section.innerHTML = `
    <div class="panel">
      <div class="row">
        <h2 style="margin:0 auto 0 0">Subscription sets</h2>
        <span class="muted" id="plHint"></span>
      </div>
      <div class="muted" style="margin:6px 0">
        A plan gives <i>monthly tokens</i> for a <i>flat price</i>; everything above the allowance is
        charged per 1M tokens at the plan's tariffs (the <code>*</code> row catches unlisted models).
        The allowance is consumed model by model in name order; cached and reasoning parts are priced
        apart. A user without a plan (or with an unknown one) falls back to the plan named
        <code>default</code>. Users are marked commercial on the Users &amp; tokens tab.
      </div>
      <div class="row" style="margin-top:6px">
        <label>currency <input id="plCurrency" size="6"></label>
        <button id="plAdd">+ plan</button>
        <button class="primary" id="plSave">save price list</button>
      </div>
      <div id="plPlans" style="margin-top:8px"></div>
    </div>
    <div class="panel">
      <div class="row">
        <h2 style="margin:0 auto 0 0">Monthly bills</h2>
        <span class="muted" id="blTotals">—</span>
      </div>
      <div class="row" style="margin-top:8px">
        <label>month <input id="blMonth" placeholder="YYYY-MM" size="10"></label>
        <button class="primary" id="blLoad">load</button>
        <span class="muted">currency: <span id="blCurrency"></span></span>
      </div>
      <table style="margin-top:6px"><thead><tr>
        <th>user</th><th>billing · plan</th><th>tokens used</th><th>included</th>
        <th>overage</th><th>flat</th><th>overage cost</th><th>total</th>
      </tr></thead><tbody id="billRows"></tbody></table>
    </div>`;
    $("#plAdd").addEventListener("click", () => {
      PL.plans.push({ name: "plan-" + (PL.plans.length + 1), monthly_tokens: 0, price: 0, rates: [{ model: "*", prompt: 0, completion: 0, cached: 0, reasoning: 0 }] });
      renderPlans();
    });
    $("#plSave").addEventListener("click", savePricing);
    $("#blLoad").addEventListener("click", loadBills);
    $("#plPlans").addEventListener("input", bindPlanInput);
    $("#plPlans").addEventListener("click", (event) => {
      const el = event.target.closest("button");
      if (!el) return;
      const pi = Number(el.dataset.plan);
      if (el.dataset.act === "del-plan") { PL.plans.splice(pi, 1); renderPlans(); }
      if (el.dataset.act === "add-rate") { PL.plans[pi].rates.push({ model: "", prompt: 0, completion: 0, cached: 0, reasoning: 0 }); renderPlans(); }
      if (el.dataset.act === "del-rate") { PL.plans[pi].rates.splice(Number(el.dataset.rate), 1); renderPlans(); }
    });
  },
  onShow() {
    if (!PL.plans.length && !$("#plCurrency").value) { loadPricing(); }
    if (!$("#billRows").children.length) { loadBills(); }
  },
  refresh() { /* on demand */ },
});
