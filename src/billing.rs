//! Billing: the price list applied to the monthly rollup ledger. A plan
//! bundles a monthly token allowance for a flat price; what a user spends
//! above the allowance is charged per model at the plan's overage tariffs
//! (prompt / completion / cached / reasoning parts priced apart). Commercial
//! users are the ones actually billed; internal usage is computed the same
//! way and marked informational, so the owner sees what the fleet really
//! costs.

use super::*;
use std::collections::BTreeSet;

/// One user's bill for one month.
pub(crate) struct UserBill {
    pub user: String,
    pub display: String,
    pub commercial: bool,
    /// The plan that priced this bill ("" when the price list cannot).
    pub plan: String,
    pub used: u64,
    pub included: u64,
    pub overage_used: u64,
    pub base: f64,
    pub overage_cost: f64,
    pub total: f64,
    /// Tokens above the allowance for which the plan carries no tariff.
    pub unpriced_tokens: u64,
    pub by_model: Vec<Value>,
}

/// The plan a user is priced on: their own if it exists, else `default`.
fn effective_plan<'a>(
    pricing: Option<&'a store::PriceList>,
    user_plan: Option<&'a str>,
) -> Option<(&'a str, &'a store::Plan)> {
    let pricing = pricing?;
    if let Some(name) = user_plan {
        if let Some(plan) = pricing.plans.get(name) {
            return Some((name, plan));
        }
    }
    pricing.plans.get("default").map(|plan| ("default", plan))
}

/// Cost of one model's usage at one tariff, per-million rates.
fn model_cost(rate: &store::ModelPrice, usage: &store::Usage) -> f64 {
    let prompt = usage.prompt.saturating_sub(usage.cached) as f64 * rate.prompt;
    let cached = usage.cached as f64 * rate.cached;
    let completion = usage.completion.saturating_sub(usage.reasoning) as f64 * rate.completion;
    let reasoning = usage.reasoning as f64 * rate.reasoning;
    (prompt + cached + completion + reasoning) / 1e6
}

/// `YYYY-MM` with a real month number, nothing else.
pub(crate) fn valid_month(month: &str) -> bool {
    month.len() == 7
        && month.bytes().enumerate().all(|(i, c)| match i {
            0..=3 => c.is_ascii_digit(),
            4 => c == b'-',
            5..=6 => c.is_ascii_digit(),
            _ => false,
        })
        && matches!(month[5..].parse::<u32>(), Ok(m) if (1..=12).contains(&m))
}

pub(crate) fn next_month(month: &str) -> String {
    let year: i64 = month[..4].parse().unwrap_or(1970);
    let m: u32 = month[5..].parse().unwrap_or(1);
    if m == 12 {
        format!("{:04}-01", year + 1)
    } else {
        format!("{year:04}-{:02}", m + 1)
    }
}

/// Price every user's month. `rows` come from the statistics ledger
/// (already fleet-merged), so billing and the stats tab never disagree.
pub(crate) fn compute_user_bills(snapshot: &store::Snapshot, rows: &[StatRow]) -> Vec<UserBill> {
    // user -> (model -> summed usage)
    let mut per_user: BTreeMap<String, BTreeMap<String, store::Usage>> = Default::default();
    for row in rows {
        let usage = store::Usage {
            prompt: row.prompt,
            completion: row.completion,
            requests: row.requests,
            cached: row.cached,
            reasoning: row.reasoning,
        };
        let by_model = per_user.entry(row.user.clone()).or_default();
        let entry = by_model.entry(row.model.clone()).or_default();
        entry.merge(&usage);
    }

    let pricing = snapshot.pricing.as_ref();

    // Users seen in the ledger plus every configured user (so an idle
    // subscriber still shows their flat price).
    let mut names: BTreeSet<String> = per_user.keys().cloned().collect();
    names.extend(snapshot.users.keys().cloned());

    names
        .into_iter()
        .map(|name| {
            let cfg = snapshot.users.get(&name);
            let models = per_user.remove(&name).unwrap_or_default();
            let used: u64 = models
                .values()
                .map(|u| u.tokens())
                .fold(0u64, u64::saturating_add);
            let (plan_name, plan): (&str, Option<&store::Plan>) =
                match effective_plan(pricing, cfg.and_then(|u| u.plan.as_deref())) {
                    Some((name, plan)) => (name, Some(plan)),
                    None => ("", None),
                };
            let mut overage_cost = 0.0;
            let mut unpriced_tokens = 0u64;
            let mut overage_used = 0u64;
            let mut remaining = plan.map(|p| p.monthly_tokens).unwrap_or(0);
            let by_model: Vec<Value> = models
                .iter()
                // Deterministic allowance consumption: models in name order.
                .map(|(model, usage)| {
                    let tokens = usage.tokens();
                    let inside = remaining.min(tokens);
                    remaining -= inside;
                    let overage = tokens - inside;
                    overage_used = overage_used.saturating_add(overage);
                    let rate =
                        plan.and_then(|p| p.overage.get(model).or_else(|| p.overage.get("*")));
                    let cost = match rate {
                        Some(rate) if tokens > 0 => {
                            // The allowance consumed a `inside/tokens` slice of
                            // every part of this model's usage; price what is
                            // left proportionally, keeping the part split.
                            let factor = overage as f64 / tokens as f64;
                            let scaled = store::Usage {
                                prompt: (usage.prompt as f64 * factor) as u64,
                                completion: (usage.completion as f64 * factor) as u64,
                                requests: usage.requests,
                                cached: (usage.cached as f64 * factor) as u64,
                                reasoning: (usage.reasoning as f64 * factor) as u64,
                            };
                            model_cost(rate, &scaled)
                        }
                        Some(_) => 0.0,
                        None => {
                            unpriced_tokens += overage;
                            0.0
                        }
                    };
                    overage_cost += cost;
                    json!({
                        "model": model,
                        "requests": usage.requests,
                        "prompt": usage.prompt,
                        "completion": usage.completion,
                        "cached": usage.cached,
                        "reasoning": usage.reasoning,
                        "tokens": tokens,
                        "overage_tokens": overage,
                        "overage_cost": (cost * 100.0).round() / 100.0,
                    })
                })
                .collect();
            let base = plan.map(|p| p.price).unwrap_or(0.0);
            UserBill {
                commercial: cfg.and_then(|u| u.commercial).unwrap_or(false),
                display: cfg.and_then(|u| u.display.clone()).unwrap_or_default(),
                plan: plan_name.to_string(),
                used,
                included: plan.map(|p| p.monthly_tokens).unwrap_or(0),
                overage_used,
                base,
                overage_cost,
                total: base + overage_cost,
                unpriced_tokens,
                user: name,
                by_model,
            }
        })
        .collect()
}

#[derive(Deserialize)]
pub(crate) struct BillingQuery {
    /// `YYYY-MM`; defaults to the current UTC month.
    #[serde(default)]
    month: Option<String>,
}

/// Monthly bills for the whole fleet: one row per user with the plan applied,
/// the included/overage split, per-model detail and the totals.
pub(crate) async fn billing_api(
    State(balancer): State<Arc<Balancer>>,
    Query(query): Query<BillingQuery>,
    headers: HeaderMap,
) -> Response {
    // The admin Price list tab calls this with the admin session cookie, the
    // dashboard with its configured token — either principal is fine.
    if !balancer.admin_or_dashboard_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let Some(store) = balancer.store.as_ref() else {
        return axum::Json(json!({
            "ok": true, "store": false, "users": [],
            "message": "no shared store: billing needs the fleet bucket"
        }))
        .into_response();
    };
    let month = match query.month.as_deref() {
        // A malformed month is a caller bug, not a request for "this month":
        // answering with the current month would hide a typo behind numbers.
        Some(m) if !valid_month(m) => {
            return (
                StatusCode::BAD_REQUEST,
                axum::Json(json!({"ok": false, "error": "month must be YYYY-MM"})),
            )
                .into_response();
        }
        Some(m) => m.to_string(),
        None => utc_month(),
    };
    let dims: HashSet<String> = ["user", "model"].iter().map(|s| s.to_string()).collect();
    let own = balancer
        .rollup_local
        .read()
        .unwrap_or_else(|p| p.into_inner())
        .clone();
    let snapshot = store.snapshot();
    let node = balancer.store_node_id();
    let filter = LedgerFilter {
        hourly: false,
        from: format!("{month}-01"),
        to: format!("{}-01", next_month(&month)),
        dims,
        user: None,
        token: None,
        model: None,
    };
    let rows = collect_stat_rows(&snapshot, &own, &node, &filter);
    // A future month has no usage and must not bill configured subscribers
    // their flat base price yet (the ledger has nothing for it anyway).
    let mut bills = if month.as_str() > utc_month().as_str() {
        Vec::new()
    } else {
        compute_user_bills(&snapshot, &rows)
    };
    bills.sort_by(|a, b| {
        b.total
            .partial_cmp(&a.total)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| a.user.cmp(&b.user))
    });
    let users: Vec<Value> = bills
        .iter()
        .map(|b| {
            json!({
                "user": b.user, "display": b.display, "commercial": b.commercial,
                "plan": b.plan, "used": b.used, "included": b.included,
                "overage_used": b.overage_used,
                "base": (b.base * 100.0).round() / 100.0,
                "overage_cost": (b.overage_cost * 100.0).round() / 100.0,
                "total": (b.total * 100.0).round() / 100.0,
                "unpriced_tokens": b.unpriced_tokens,
                "by_model": b.by_model,
            })
        })
        .collect();
    let commercial_total: f64 = bills.iter().filter(|b| b.commercial).map(|b| b.total).sum();
    let internal_total: f64 = bills
        .iter()
        .filter(|b| !b.commercial)
        .map(|b| b.total)
        .sum();
    axum::Json(json!({
        "ok": true,
        "store": true,
        "month": month,
        "currency": snapshot.pricing.as_ref().map(|p| p.currency.clone()).unwrap_or_default(),
        "has_price_list": snapshot.pricing.is_some(),
        "users": users,
        "totals": {
            "commercial": (commercial_total * 100.0).round() / 100.0,
            "internal": (internal_total * 100.0).round() / 100.0,
        },
        "now": unix_now(),
    }))
    .into_response()
}

/// The price list as stored (null until the admin sets one).
pub(crate) async fn admin_pricing_get(
    State(balancer): State<Arc<Balancer>>,
    _gate: AdminGate,
) -> Response {
    let Some(store) = balancer.store.as_ref() else {
        return no_store("billing needs one");
    };
    let pricing = store.snapshot().pricing;
    axum::Json(json!({ "ok": true, "pricing": pricing })).into_response()
}

/// Replace the price list. Rates must be finite and non-negative; plan names
/// and model keys are free text (a `"*"` model key is the catch-all tariff).
pub(crate) async fn admin_pricing_save(
    State(balancer): State<Arc<Balancer>>,
    _gate: AdminGate,
    axum::Json(body): axum::Json<store::PriceList>,
) -> Response {
    let Some(store) = balancer.store.as_ref() else {
        return no_store("billing needs one");
    };
    let bad = body.plans.values().any(|plan| {
        !plan.price.is_finite()
            || plan.price < 0.0
            || plan.overage.values().any(|rate| {
                [rate.prompt, rate.completion, rate.cached, rate.reasoning]
                    .iter()
                    .any(|v| !v.is_finite() || *v < 0.0)
            })
    });
    if bad {
        return (
            StatusCode::BAD_REQUEST,
            axum::Json(json!({"ok": false, "error": "prices must be finite and non-negative"})),
        )
            .into_response();
    }
    match store.put_pricing(&body).await {
        Ok(revision) => {
            balancer.audit(
                "pricing_saved",
                json!({"plans": body.plans.keys().collect::<Vec<_>>()}),
            );
            axum::Json(json!({"ok": true, "revision": revision})).into_response()
        }
        Err(err) => store_err(&err),
    }
}
