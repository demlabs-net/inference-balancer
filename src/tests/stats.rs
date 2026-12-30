//! Tests: statistics aggregation over the rollup ledger.

use super::*;

fn snap_with_ledger() -> store::Snapshot {
    let mut snapshot = store::Snapshot::default();
    let mut tok = plain_token("aaa", "secret-aaa");
    tok.user = Some("sales-1".to_string());
    tok.hint = "ib_aaa…h".to_string();
    snapshot.tokens.insert("aaa".to_string(), tok);
    for (key, model, prompt, completion, cached, reasoning, requests) in [
        // day buckets, two nodes, one model
        (
            "rollup.zeus.aaa.2026-12-27.qwen4",
            "auto-medium",
            100,
            10,
            40,
            4,
            2,
        ),
        (
            "rollup.atlant.aaa.2026-12-27.qwen4",
            "auto-medium",
            50,
            5,
            0,
            0,
            1,
        ),
        // hour buckets would double-count day rows
        (
            "rollup.zeus.aaa.2026-12-27T10.qwen4",
            "auto-medium",
            60,
            6,
            20,
            2,
            1,
        ),
        // other window and another token/model
        (
            "rollup.zeus.aaa.2026-12-01.qwen4",
            "auto-medium",
            999,
            99,
            0,
            0,
            7,
        ),
    ] {
        snapshot.rollup.insert(
            key.to_string(),
            store::Rollup {
                model: model.to_string(),
                user: None,
                usage: store::Usage {
                    prompt,
                    completion,
                    requests,
                    cached,
                    reasoning,
                },
            },
        );
    }
    let mut other = plain_token("bbb", "secret-bbb");
    other.user = Some("writer".to_string());
    snapshot.tokens.insert("bbb".to_string(), other);
    snapshot.rollup.insert(
        "rollup.mac.bbb.2026-12-27.qwen3_8_27b-lr".to_string(),
        store::Rollup {
            model: "qwen3.8-27b-lr".to_string(),
            user: None,
            usage: store::Usage {
                prompt: 7,
                completion: 3,
                requests: 1,
                cached: 0,
                reasoning: 0,
            },
        },
    );
    snapshot
}

#[test]
fn stats_day_granularity_sums_the_fleet_without_double_counting() {
    let snapshot = snap_with_ledger();
    let own = HashMap::new(); // zeus publishes nothing live here
    let dims: HashSet<String> = ["bucket", "token"].iter().map(|s| s.to_string()).collect();
    let filter = LedgerFilter {
        hourly: false,
        from: "2026-12-20".to_string(),
        to: String::new(),
        dims,
        user: None,
        token: None,
        model: None,
    };
    let rows = collect_stat_rows(&snapshot, &own, "zeus", &filter);
    // "zeus" published rows are skipped (its local ledger owns those), so only
    // atlant+mac remain in the window; hour rows are a different granularity.
    assert_eq!(rows.len(), 2);
    let aaa = rows.iter().find(|r| r.token == "aaa").expect("aaa present");
    assert_eq!((aaa.prompt, aaa.completion, aaa.requests), (50, 5, 1));
    assert_eq!(aaa.bucket, "2026-12-27");
    assert_eq!(
        aaa.user, "",
        "user is aggregated away by group_by=bucket,token"
    );
    assert_eq!(aaa.node, "", "node is aggregated away by group_by");
}

#[test]
fn stats_merges_this_nodes_live_ledger_over_its_published_rows() {
    let snapshot = snap_with_ledger();
    let own = HashMap::from([(
        format!("aaa{ROLLUP_SEP}2026-12-27{ROLLUP_SEP}auto-medium"),
        store::Rollup {
            model: "auto-medium".to_string(),
            user: None,
            usage: store::Usage {
                prompt: 30,
                completion: 2,
                requests: 1,
                cached: 10,
                reasoning: 1,
            },
        },
    )]);
    let dims: HashSet<String> = ["token", "model"].iter().map(|s| s.to_string()).collect();
    let filter = LedgerFilter {
        hourly: false,
        from: "2026-12-20".to_string(),
        to: String::new(),
        dims,
        user: None,
        token: None,
        model: None,
    };
    let rows = collect_stat_rows(&snapshot, &own, "zeus", &filter);
    let aaa: Vec<&StatRow> = rows.iter().filter(|r| r.token == "aaa").collect();
    assert_eq!(aaa.len(), 1, "grouped without bucket");
    // atlant's published day row + this node's live row (published zeus row ignored)
    assert_eq!(aaa[0].prompt, 80);
    assert_eq!(aaa[0].cached, 10);
    assert_eq!(aaa[0].bucket, "");
    assert_eq!(aaa[0].model, "auto-medium");
}

#[test]
fn stats_hour_granularity_and_filters() {
    let snapshot = snap_with_ledger();
    let own = HashMap::new();
    let dims: HashSet<String> = ["bucket", "user", "token", "model", "node"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    let filter = LedgerFilter {
        hourly: true,
        from: "2026-12-27T00".to_string(),
        to: String::new(),
        dims: dims.clone(),
        user: None,
        token: None,
        model: None,
    };
    let rows = collect_stat_rows(&snapshot, &own, "spark", &filter);
    assert_eq!(rows.len(), 1, "only hour rows in the window");
    assert_eq!(rows[0].node, "zeus");
    assert_eq!(rows[0].cached, 20);

    let writer_only = collect_stat_rows(
        &snapshot,
        &HashMap::new(),
        "spark",
        &LedgerFilter {
            hourly: false,
            from: "2026-12-20".to_string(),
            to: String::new(),
            dims: dims.clone(),
            user: Some("writer".to_string()),
            token: None,
            model: None,
        },
    );
    assert_eq!(writer_only.len(), 1);
    assert_eq!(writer_only[0].token, "bbb");
    assert_eq!(writer_only[0].user, "writer");

    let model_filter = collect_stat_rows(
        &snapshot,
        &HashMap::new(),
        "spark",
        &LedgerFilter {
            hourly: false,
            from: "2026-12-20".to_string(),
            to: String::new(),
            dims,
            user: None,
            token: None,
            model: Some("27b".to_string()),
        },
    );
    assert_eq!(model_filter.len(), 1);
    assert_eq!(model_filter[0].model, "qwen3.8-27b-lr");
}

#[test]
fn stats_row_user_wins_over_the_tokens_current_owner() {
    let mut snapshot = snap_with_ledger();
    // `aaa` belongs to "sales-1" in the snapshot; a row booked while it was
    // still owned by "oldowner" must keep reporting oldowner — closed periods
    // are not rewritten when a token moves between users.
    snapshot.rollup.insert(
        "rollup.mac.aaa.2026-12-26.qwen4".to_string(),
        store::Rollup {
            model: "auto-medium".to_string(),
            user: Some("oldowner".to_string()),
            usage: store::Usage {
                prompt: 5,
                completion: 1,
                requests: 1,
                cached: 0,
                reasoning: 0,
            },
        },
    );
    let dims: HashSet<String> = ["user"].iter().map(|s| s.to_string()).collect();
    let old = collect_stat_rows(
        &snapshot,
        &HashMap::new(),
        "spark",
        &LedgerFilter {
            hourly: false,
            from: "2026-12-20".to_string(),
            to: String::new(),
            dims: dims.clone(),
            user: Some("oldowner".to_string()),
            token: None,
            model: None,
        },
    );
    assert_eq!(old.len(), 1);
    assert_eq!(old[0].prompt, 5);
    // Rows without a booked user still fall back to the snapshot owner.
    let now = collect_stat_rows(
        &snapshot,
        &HashMap::new(),
        "spark",
        &LedgerFilter {
            hourly: false,
            from: "2026-12-20".to_string(),
            to: String::new(),
            dims,
            user: Some("sales-1".to_string()),
            token: None,
            model: None,
        },
    );
    assert_eq!(now.len(), 1);
    assert_eq!(
        now[0].prompt, 150,
        "zeus+atlant day rows, not the oldowner row"
    );
}

#[test]
fn csv_cells_neutralize_formulas_and_quote_control_chars() {
    assert_eq!(crate::stats::csv_cell("plain"), "plain");
    assert_eq!(
        crate::stats::csv_cell("=HYPERLINK(\"x\")"),
        "\"'=HYPERLINK(\"\"x\"\")\""
    );
    assert_eq!(crate::stats::csv_cell("@cmd"), "'@cmd");
    assert_eq!(crate::stats::csv_cell("a,b"), "\"a,b\"");
    assert_eq!(crate::stats::csv_cell("a\rb"), "\"a\rb\"");
}

#[test]
fn stats_windows_and_group_by_are_normalised() {
    assert_eq!(window_bounds(None), (0, 7));
    assert_eq!(window_bounds(Some("24h")), (24, 0));
    assert_eq!(window_bounds(Some("3d")), (0, 3));
    assert_eq!(window_bounds(Some("junk")), (0, 7));
    let default_dims = wanted_dimensions(None);
    assert_eq!(default_dims.len(), 2);
    assert!(default_dims.contains("bucket") && default_dims.contains("token"));
    let junk = wanted_dimensions(Some("user,side,token"));
    assert_eq!(junk.len(), 2);
    assert!(junk.contains("user") && junk.contains("token"));
}
