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
        },
    );
    snapshot.usage.insert(
        "usage.zeus.aaa.2026-11-19".to_string(),
        store::Usage {
            prompt: 999,
            completion: 1,
            requests: 1,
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
        .add(100, 10);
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
