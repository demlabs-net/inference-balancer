//! Tests: price-list resolution and monthly bill math.

use super::*;

fn row(
    user: &str,
    model: &str,
    prompt: u64,
    completion: u64,
    cached: u64,
    reasoning: u64,
) -> StatRow {
    StatRow {
        user: user.to_string(),
        model: model.to_string(),
        token: format!("tok-{user}"),
        requests: 1,
        prompt,
        completion,
        cached,
        reasoning,
        ..Default::default()
    }
}

fn user_cfg(name: &str, commercial: bool, plan: Option<&str>) -> store::UserCfg {
    store::UserCfg {
        name: name.to_string(),
        commercial: Some(commercial),
        plan: plan.map(|p| p.to_string()),
        ..Default::default()
    }
}

fn start_plan() -> store::Plan {
    store::Plan {
        monthly_tokens: 1_000_000,
        price: 1000.0,
        overage: BTreeMap::from([(
            "*".to_string(),
            store::ModelPrice {
                prompt: 100.0,
                completion: 200.0,
                cached: 20.0,
                reasoning: 40.0,
            },
        )]),
    }
}

fn priced_snapshot() -> store::Snapshot {
    let mut snapshot = store::Snapshot {
        pricing: Some(store::PriceList {
            currency: "RUB".to_string(),
            plans: BTreeMap::from([
                ("start".to_string(), start_plan()),
                (
                    "default".to_string(),
                    store::Plan {
                        monthly_tokens: 0,
                        price: 0.0,
                        overage: start_plan().overage,
                    },
                ),
            ]),
        }),
        ..Default::default()
    };
    snapshot.users.insert(
        "sales-1".to_string(),
        user_cfg("sales-1", true, Some("start")),
    );
    snapshot
        .users
        .insert("mgmt".to_string(), user_cfg("mgmt", false, Some("default")));
    snapshot
}

#[test]
fn month_helpers() {
    assert!(valid_month("2026-12"));
    assert!(!valid_month("2026-1"));
    assert!(!valid_month("2026-12-01"));
    assert!(!valid_month("dec"));
    assert_eq!(next_month("2026-11"), "2026-12");
    assert_eq!(next_month("2026-12"), "2027-01");
    assert_eq!(next_month("2026-01"), "2026-02");
}

#[test]
fn allowance_absorbs_models_in_name_order_then_overage_is_prorated() {
    let mut snapshot = priced_snapshot();
    snapshot
        .pricing
        .as_mut()
        .unwrap()
        .plans
        .get_mut("start")
        .unwrap()
        .monthly_tokens = 1_000;
    // "auto-medium" is first alphabetically and eats the whole allowance;
    // everything "b-model" spends is overage.
    let rows = vec![
        row("sales-1", "b-model", 300, 200, 0, 0),
        row("sales-1", "auto-medium", 1_000, 0, 0, 0),
    ];
    let bills = compute_user_bills(&snapshot, &rows);
    let bill = bills.iter().find(|b| b.user == "sales-1").expect("bill");
    assert_eq!(
        (bill.included, bill.used, bill.overage_used),
        (1_000, 1_500, 500)
    );
    let medium = bill
        .by_model
        .iter()
        .find(|m| m["model"] == "auto-medium")
        .unwrap();
    let bmodel = bill
        .by_model
        .iter()
        .find(|m| m["model"] == "b-model")
        .unwrap();
    assert_eq!(medium["overage_tokens"], 0);
    assert_eq!(bmodel["overage_tokens"], 500);
    // Overage: prompt 300*100/1e6 + completion 200*200/1e6 = 0.03 + 0.04.
    assert!((bill.overage_cost - 0.07).abs() < 1e-9);
    assert!((bill.total - 1000.07).abs() < 1e-9);
    assert!(bill.commercial);
    assert_eq!(bill.plan, "start");
}

#[test]
fn part_rates_price_cached_and_reasoning_inside_the_overage_slice() {
    let snapshot = priced_snapshot();
    // 1.2M tokens on one model: 200k overage = factor 1/6 of every part.
    let rows = vec![row(
        "sales-1",
        "auto-medium",
        900_000,
        300_000,
        100_000,
        100_000,
    )];
    let bill = compute_user_bills(&snapshot, &rows)
        .into_iter()
        .find(|b| b.user == "sales-1")
        .unwrap();
    // Mirror the production split: the overage slice is a share of every part.
    let tokens = 1_200_000.0f64;
    let factor = 200_000.0 / tokens;
    let scaled_prompt = (900_000.0 * factor) as u64;
    let scaled_completion = (300_000.0 * factor) as u64;
    let scaled_cached = (100_000.0 * factor) as u64;
    let scaled_reasoning = (100_000.0 * factor) as u64;
    let expected = ((scaled_prompt - scaled_cached) as f64 * 100.0
        + scaled_cached as f64 * 20.0
        + (scaled_completion - scaled_reasoning) as f64 * 200.0
        + scaled_reasoning as f64 * 40.0)
        / 1e6;
    assert!(
        (bill.overage_cost - expected).abs() < 1e-6,
        "got {}",
        bill.overage_cost
    );
    assert_eq!(bill.overage_used, 200_000);
}

#[test]
fn model_specific_rate_wins_over_catch_all() {
    let mut snapshot = priced_snapshot();
    let plan = snapshot
        .pricing
        .as_mut()
        .unwrap()
        .plans
        .get_mut("start")
        .unwrap();
    plan.monthly_tokens = 0;
    plan.overage.insert(
        "auto-medium".to_string(),
        store::ModelPrice {
            prompt: 1.0,
            completion: 1.0,
            cached: 0.0,
            reasoning: 0.0,
        },
    );
    let rows = vec![row("sales-1", "auto-medium", 1_000_000, 0, 0, 0)];
    let bill = compute_user_bills(&snapshot, &rows)
        .into_iter()
        .find(|b| b.user == "sales-1")
        .unwrap();
    // auto-medium at its own rate: 1M * 1 / 1M = 1, plus the flat price.
    assert!((bill.overage_cost - 1.0).abs() < 1e-9);
    assert_eq!(bill.unpriced_tokens, 0);
}

#[test]
fn overage_without_a_tariff_is_reported_not_invented() {
    let mut snapshot = priced_snapshot();
    snapshot
        .pricing
        .as_mut()
        .unwrap()
        .plans
        .get_mut("start")
        .unwrap()
        .overage
        .remove("*");
    let rows = vec![row("sales-1", "auto-medium", 1_500_000, 0, 0, 0)];
    let bill = compute_user_bills(&snapshot, &rows)
        .into_iter()
        .find(|b| b.user == "sales-1")
        .unwrap();
    assert_eq!(bill.unpriced_tokens, 500_000);
    assert!((bill.total - 1000.0).abs() < 1e-9, "only the flat price");
}

#[test]
fn unknown_plan_falls_back_to_default_and_no_price_list_prices_nothing() {
    let mut snapshot = priced_snapshot();
    snapshot
        .users
        .insert("ghost".to_string(), user_cfg("ghost", true, Some("vip")));
    // ghost: no "vip" plan -> billed on "default" (pay-as-you-go, no allowance).
    let rows = vec![row("ghost", "auto-medium", 2_000_000, 0, 0, 0)];
    let bill = compute_user_bills(&snapshot, &rows)
        .into_iter()
        .find(|b| b.user == "ghost")
        .unwrap();
    assert_eq!(bill.plan, "default");
    assert_eq!((bill.included, bill.overage_used), (0, 2_000_000));
    assert!((bill.overage_cost - 200.0).abs() < 1e-9); // 2M * 100 / 1M

    // No price list at all: the bill still shows usage, priced nothing.
    let bare = store::Snapshot::default();
    let bill = compute_user_bills(&bare, &rows)
        .into_iter()
        .find(|b| b.user == "ghost")
        .unwrap();
    assert_eq!(bill.plan, "");
    assert_eq!((bill.total as u64, bill.unpriced_tokens), (0, 2_000_000));
}

#[test]
fn idle_configured_users_still_carry_their_flat_price() {
    let snapshot = priced_snapshot();
    let bills = compute_user_bills(&snapshot, &[]);
    let by_user: BTreeMap<&str, &UserBill> = bills.iter().map(|b| (b.user.as_str(), b)).collect();
    assert_eq!(by_user.len(), 2, "ledger-less configured users included");
    assert!((by_user["sales-1"].total - 1000.0).abs() < 1e-9);
    assert_eq!(by_user["sales-1"].used, 0);
    assert!(
        !by_user["mgmt"].commercial,
        "internal user marked informational"
    );
    assert!((by_user["mgmt"].total - 0.0).abs() < 1e-9);
}

#[test]
fn month_helpers_cover_previous_month_and_retention() {
    assert_eq!(prev_month("2026-01"), "2025-12");
    assert_eq!(prev_month("2026-12"), "2026-11");
    assert!(month_within_retention("2026-12", "2025-11-25"));
    assert!(month_within_retention("2025-12", "2025-11-25"));
    // November 2025 starts before the 2025-11-25 cutoff: partial, reject.
    assert!(!month_within_retention("2025-11", "2025-11-25"));
    assert!(!month_within_retention("2025-10", "2025-11-25"));
}

#[test]
fn frozen_month_terms_win_over_later_price_and_plan_changes() {
    let mut snapshot = priced_snapshot();
    // Freeze November with the original plan (1000 flat, 1M included).
    let frozen = billing_month_from_snapshot(&snapshot);
    snapshot.billing.insert("2026-11".to_string(), frozen);
    // December: prices doubled and the user's plan changed.
    snapshot
        .pricing
        .as_mut()
        .unwrap()
        .plans
        .get_mut("start")
        .unwrap()
        .price = 2000.0;
    snapshot.users.insert(
        "sales-1".to_string(),
        user_cfg("sales-1", true, Some("default")),
    );
    let rows = vec![row("sales-1", "b-model", 300, 200, 0, 0)];

    let frozen_month = &snapshot.billing["2026-11"];
    let frozen_users: BTreeMap<String, store::UserCfg> = frozen_month
        .users
        .iter()
        .map(|(name, user)| {
            (
                name.clone(),
                store::UserCfg {
                    name: name.clone(),
                    display: user.display.clone(),
                    commercial: user.commercial,
                    plan: user.plan.clone(),
                    enabled: true,
                    ..Default::default()
                },
            )
        })
        .collect();
    let old_bill = compute_user_bills_with(
        frozen_month.pricing.as_ref(),
        &frozen_users,
        &rows,
    );
    let old = old_bill.iter().find(|b| b.user == "sales-1").unwrap();
    assert_eq!(old.plan, "start");
    assert!((old.base - 1000.0).abs() < 1e-9);
    assert!(old.total < 1000.1);

    // The live (December) computation uses the new price/plan.
    let live = compute_user_bills(&snapshot, &rows);
    let now = live.iter().find(|b| b.user == "sales-1").unwrap();
    assert_eq!(now.plan, "default");
    assert!(now.total > 0.03, "default plan is pay-as-you-go");
    assert!(now.base < 1e-9);
}
