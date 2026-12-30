//! Tests: Token usage counters and their fleet-wide sums.

use super::*;

#[test]
fn utc_calendar_matches_known_dates() {
    assert_eq!(civil_from_days(0), (1970, 1, 1));
    assert_eq!(civil_from_days(20_000), (2024, 10, 4));
}

#[tokio::test]
async fn daily_quota_sums_this_nodes_usage() {
    let balancer = test_balancer();
    let mut token = plain_token("t1", "secret-1");
    token.daily_tokens = Some(100);
    seed_token(&balancer, token);
    let identity = balancer.identify(&bearer("secret-1")).unwrap().unwrap();
    assert!(balancer.admit(&identity, None).is_ok());
    balancer.usage_local.write().unwrap().insert(
        format!("t1.{}", utc_day()),
        store::Usage {
            prompt: 60,
            completion: 50,
            requests: 1,
            ..Default::default()
        },
    );
    assert_eq!(
        balancer.admit(&identity, None).unwrap_err().status(),
        StatusCode::TOO_MANY_REQUESTS
    );
}

#[tokio::test]
async fn a_restart_continues_the_usage_counters_from_the_store() {
    let balancer = test_balancer(); // no store: store_node_id() is empty
    let mut snapshot = store::Snapshot::default();
    snapshot.usage.insert(
        "usage.self.aaa.2026-11-19".to_string(),
        store::Usage {
            prompt: 500,
            completion: 50,
            requests: 5,
            ..Default::default()
        },
    );
    balancer.seed_usage_from_snapshot(&snapshot);
    assert!(
        balancer.usage_local.read().unwrap().is_empty(),
        "without a node id nothing is seeded"
    );

    // With a node id the own counters are restored and keep counting up.
    let mut cfg: Config = serde_json::from_str(
        r#"{"backends":[{"name":"n","base_url":"http://n.test","default_slots":1}]}"#,
    )
    .unwrap();
    cfg.store = Some(store::StoreSection {
        servers: vec!["nats://127.0.0.1:4222".to_string()],
        user: None,
        password: None,
        bucket: "ib-config".to_string(),
        node_id: Some("atlant".to_string()),
        seed_from_config: false,
        cache_path: None,
        replicas: None,
    });
    let balancer = Balancer::new(cfg).unwrap();
    let mut snapshot = store::Snapshot::default();
    snapshot.usage.insert(
        "usage.atlant.aaa.2026-11-19".to_string(),
        store::Usage {
            prompt: 500,
            completion: 50,
            requests: 5,
            ..Default::default()
        },
    );
    snapshot.usage.insert(
        "usage.zeus.aaa.2026-11-19".to_string(),
        store::Usage {
            prompt: 999,
            completion: 1,
            requests: 1,
            ..Default::default()
        },
    );
    balancer.seed_usage_from_snapshot(&snapshot);
    {
        let local = balancer.usage_local.read().unwrap();
        let own = local.get("aaa.2026-11-19").expect("own counter seeded");
        assert_eq!(own.prompt, 500, "only this node's keys are seeded");
        assert_eq!(own.requests, 5);
    }
    balancer
        .usage_local
        .write()
        .unwrap()
        .entry("aaa.2026-11-19".to_string())
        .or_default()
        .add(100, 10, 0, 0);
    let local = balancer.usage_local.read().unwrap();
    assert_eq!(local.get("aaa.2026-11-19").unwrap().prompt, 600);
}

#[test]
fn token_usage_sums_the_fleet_and_ignores_other_windows() {
    let mut snapshot = store::Snapshot::default();
    let day = "2026-11-19";
    let month = "2026-11";
    for (node, token, window, prompt, completion, requests) in [
        ("atlant", "aaa", day, 100u64, 10u64, 2u64),
        ("zeus", "aaa", day, 50, 5, 1),
        ("atlant", "bbb", day, 7, 0, 1),
        // a different window must not leak into "today"
        ("atlant", "aaa", month, 1000, 100, 9),
        // a node name with a slug hash must still resolve to the token
        ("mira_mac_studio-d1c49fd4", "aaa", day, 3, 1, 1),
    ] {
        snapshot.usage.insert(
            format!("usage.{node}.{token}.{window}"),
            store::Usage {
                prompt,
                completion,
                requests,
                ..Default::default()
            },
        );
    }
    let per_token = usage_by_token(&snapshot, day);
    assert_eq!(per_token.len(), 2, "one entry per token in this window");
    let aaa = per_token.get("aaa").expect("token aaa");
    assert_eq!(aaa.prompt, 153);
    assert_eq!(aaa.completion, 16);
    assert_eq!(aaa.requests, 4);
    assert_eq!(aaa.tokens(), 169);
    assert_eq!(per_token.get("bbb").map(|u| u.tokens()), Some(7));
    // the month window keeps its own totals
    let monthly = usage_by_token(&snapshot, month);
    assert_eq!(monthly.get("aaa").map(|u| u.prompt), Some(1000));
    assert!(usage_by_token(&snapshot, "2026-12").is_empty());
    // The dashboard replaces the caller's own published key with its live
    // counter: excluding one node must drop exactly that node's share.
    let without_atlant = usage_by_token_excluding(&snapshot, day, "atlant");
    assert_eq!(without_atlant.get("aaa").map(|u| u.prompt), Some(53));
    assert_eq!(without_atlant.get("bbb").map(|u| u.tokens()), Some(0));
}

#[test]
fn rollup_sink_records_hour_and_day_buckets_per_model() {
    let map: Arc<StdRwLock<HashMap<String, store::Rollup>>> =
        Arc::new(StdRwLock::new(HashMap::new()));
    let dirty: Arc<StdRwLock<HashSet<String>>> = Arc::new(StdRwLock::new(HashSet::new()));
    let sink = UsageSink {
        map: Arc::new(StdRwLock::new(HashMap::new())),
        token: "tok".to_string(),
        day: utc_day(),
        month: utc_month(),
        rollup: Some(RollupSink {
            map: Arc::clone(&map),
            dirty: Arc::clone(&dirty),
            token: "tok".to_string(),
            hour: utc_hour(),
            day: utc_day(),
            user: Some("writer".to_string()),
        }),
    };
    sink.record(100, 40, 25, 10, Some("cx/gpt-6.2-astra"));
    sink.record(10, 5, 0, 0, Some("cx/gpt-6.2-astra"));
    sink.record(7, 1, 0, 0, Some("auto-medium"));

    let rows = map.read().unwrap();
    assert_eq!(rows.len(), 4, "two models x (hour, day)");
    for (key, row) in rows.iter() {
        let (token, bucket, model) = split_rollup_key(key).expect("local key shape");
        assert_eq!(token, "tok");
        assert_eq!(row.model, model, "display name lives in the value");
        if bucket.contains('T') {
            assert_eq!(bucket, utc_hour());
        } else {
            assert_eq!(bucket, utc_day());
        }
    }
    let day_big = &rows[&crate::usage::rollup_local_key(
        "tok",
        &utc_day(),
        "cx/gpt-6.2-astra",
        Some("writer"),
    )];
    assert_eq!(day_big.usage.requests, 2);
    assert_eq!(day_big.usage.prompt, 110);
    assert_eq!(day_big.usage.cached, 25);
    assert_eq!(day_big.usage.reasoning, 10);
    let day_small = &rows[&crate::usage::rollup_local_key(
        "tok",
        &utc_day(),
        "auto-medium",
        Some("writer"),
    )];
    assert_eq!(day_small.usage.requests, 1);
    assert_eq!(day_small.usage.prompt, 7);
    assert!(rows.contains_key(&crate::usage::rollup_local_key(
        "tok",
        &utc_hour(),
        "auto-medium",
        Some("writer"),
    )));
    assert_eq!(
        dirty.read().unwrap().len(),
        4,
        "every touched row waits for the publisher"
    );

    // The legacy quota counters still see the same totals (plus cached/reasoning).
    let legacy = sink.map.read().unwrap();
    let day = legacy.get(&format!("tok.{}", utc_day())).unwrap();
    assert_eq!(day.prompt, 117);
    assert_eq!(day.cached, 25);
    assert_eq!(day.reasoning, 10);
    assert_eq!(day.requests, 3);
    drop(rows);
    drop(legacy);

    // A token reassigned mid-day starts its own row for the new owner instead
    // of merging into the old owner's row.
    let second = UsageSink {
        map: Arc::new(StdRwLock::new(HashMap::new())),
        token: "tok".to_string(),
        day: utc_day(),
        month: utc_month(),
        rollup: Some(RollupSink {
            map: Arc::clone(&map),
            dirty: Arc::clone(&dirty),
            token: "tok".to_string(),
            hour: utc_hour(),
            day: utc_day(),
            user: Some("editor".to_string()),
        }),
    };
    second.record(50, 20, 0, 0, Some("auto-medium"));
    let rows = map.read().unwrap();
    let old = &rows[&crate::usage::rollup_local_key(
        "tok",
        &utc_day(),
        "auto-medium",
        Some("writer"),
    )];
    let new = &rows[&crate::usage::rollup_local_key(
        "tok",
        &utc_day(),
        "auto-medium",
        Some("editor"),
    )];
    assert_eq!(old.user.as_deref(), Some("writer"));
    assert_eq!(new.user.as_deref(), Some("editor"));
    assert_eq!(new.usage.prompt, 50);
    assert_eq!(old.usage.prompt, 7);
    let key = crate::usage::rollup_local_key("tok", "2026-12-30", "auto-medium", Some("editor"));
    assert_eq!(
        split_rollup_key_full(&key),
        Some(("tok", "2026-12-30", "auto-medium", Some("editor")))
    );
    // Keys written by an older process (no user suffix) still parse.
    assert_eq!(
        split_rollup_key_full("tok\u{1f}2026-12-30\u{1f}auto-medium"),
        Some(("tok", "2026-12-30", "auto-medium", None))
    );
}

#[test]
fn stale_usage_windows_of_any_node_are_detected() {
    assert!(stale_usage_window(
        "usage.mira.abc123.2026-12-09",
        "2026-12-30",
        "2026-12"
    ));
    assert!(stale_usage_window(
        "usage.zeus.abc123.2026-11",
        "2026-12-30",
        "2026-12"
    ));
    assert!(!stale_usage_window(
        "usage.zeus.abc123.2026-12-30",
        "2026-12-30",
        "2026-12"
    ));
    assert!(!stale_usage_window(
        "usage.zeus.abc123.2026-12",
        "2026-12-30",
        "2026-12"
    ));
    assert!(!stale_usage_window(
        "rollup.zeus.abc123.2026-12-30.m",
        "2026-12-30",
        "2026-12"
    ));
}

#[test]
fn rollup_keys_round_trip_and_retention_fences() {
    let key = "rollup.zeus.tok1.2026-12-28T03.qwen3_8_27b-1a2b3c4d";
    assert_eq!(
        store::parse_rollup_key(key),
        Some(("zeus", "tok1", "2026-12-28T03", "qwen3_8_27b-1a2b3c4d"))
    );
    assert_eq!(store::parse_rollup_key("rollup.zeus.tok1.2026-12-28"), None);
    assert_eq!(store::parse_rollup_key("usage.zeus.tok1.2026-12-28"), None);
    // The current key has a trailing user slug; the identity quadruple is the
    // same, and only extra segments beyond five are malformed.
    assert_eq!(
        store::parse_rollup_key("rollup.zeus.tok1.2026-12-28T03.slug.u_editor"),
        Some(("zeus", "tok1", "2026-12-28T03", "slug"))
    );
    assert_eq!(
        store::parse_rollup_key("rollup.zeus.tok1.2026-12-28T03.slug.u_editor.extra"),
        None
    );

    // ISO buckets compare lexicographically; equal-to-cutoff stays (>= kept).
    assert!(rollup_expired(
        "2026-12-26T10",
        "2026-12-27T00",
        "2026-01-01"
    ));
    assert!(!rollup_expired(
        "2026-12-27T00",
        "2026-12-27T00",
        "2026-01-01"
    ));
    assert!(!rollup_expired("2026-12-28", "2026-12-27T00", "2026-01-01"));
    assert!(rollup_expired("2025-12-01", "2026-12-27T00", "2026-01-01"));
}
