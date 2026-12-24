//! Tests: Fleet-wide model lanes: caps per user/token and the CAS counters behind them.

use super::*;

#[tokio::test]
async fn concurrency_limit_uses_a_cas_slot() {
    let balancer = test_balancer();
    let mut token = plain_token("t1", "secret-1");
    token.concurrency = Some(1);
    seed_token(&balancer, token);
    let identity = balancer.identify(&bearer("secret-1")).unwrap().unwrap();
    assert!(balancer.admit(&identity, None).is_ok());
    let cap = LaneCap {
        subject: "c:t1".to_string(),
        pool: "all".to_string(),
        cap: 1,
        source: "concurrency",
    };
    let first = balancer.acquire_one_lane(&cap).await.unwrap();
    // The second parallel request cannot pass the same limit of one.
    assert!(balancer.acquire_one_lane(&cap).await.is_none());
    drop(first);
    assert!(balancer.acquire_one_lane(&cap).await.is_some());
}

#[tokio::test]
async fn model_lane_defaults_are_per_user_and_model() {
    let balancer = test_balancer();
    {
        let mut hot = balancer.hot.write().unwrap();
        hot.model_lanes.insert("auto-medium".to_string(), 1);
        hot.model_lanes_default = Some(2);
    }
    let mut token = plain_token("t1", "secret-1");
    token.user = Some("alice".to_string());
    seed_token(&balancer, token);
    balancer.users.write().unwrap().insert(
        "alice".to_string(),
        store::UserCfg {
            name: "alice".to_string(),
            enabled: true,
            ..Default::default()
        },
    );
    let identity = balancer.identify(&bearer("secret-1")).unwrap().unwrap();

    // auto-medium allows one lane, a second request is blocked.
    let first = acquire(&balancer, Some(&identity), None, Some("auto-medium"))
        .await
        .unwrap();
    assert_eq!(first.len(), 1);
    assert!(matches!(
        acquire(&balancer, Some(&identity), None, Some("auto-medium")).await,
        Err(LaneBlock { cap: 1, .. })
    ));
    // The default for unlisted models is two lanes.
    let a = acquire(&balancer, Some(&identity), None, Some("auto-big"))
        .await
        .unwrap();
    let b = acquire(&balancer, Some(&identity), None, Some("auto-big"))
        .await
        .unwrap();
    assert_eq!(a.len() + b.len(), 2);
    assert!(acquire(&balancer, Some(&identity), None, Some("auto-big"))
        .await
        .is_err());
    // Releasing a lane lets the next request in.
    drop(first);
    assert!(
        acquire(&balancer, Some(&identity), None, Some("auto-medium"))
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn user_lane_map_overrides_the_fleet_default() {
    let balancer = test_balancer();
    balancer
        .hot
        .write()
        .unwrap()
        .model_lanes
        .insert("auto-medium".to_string(), 2);
    let mut token = plain_token("t1", "secret-1");
    token.user = Some("alice".to_string());
    seed_token(&balancer, token);
    let mut lanes = BTreeMap::new();
    lanes.insert("auto-medium".to_string(), 1);
    balancer.users.write().unwrap().insert(
        "alice".to_string(),
        store::UserCfg {
            name: "alice".to_string(),
            enabled: true,
            model_lanes: Some(lanes),
            ..Default::default()
        },
    );
    let identity = balancer.identify(&bearer("secret-1")).unwrap().unwrap();
    let held = acquire(&balancer, Some(&identity), None, Some("auto-medium"))
        .await
        .unwrap();
    assert_eq!(held.len(), 1);
    // The user's 1 replaces the fleet's 2.
    assert!(
        acquire(&balancer, Some(&identity), None, Some("auto-medium"))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn zero_in_the_user_map_removes_the_fleet_cap() {
    let balancer = test_balancer();
    balancer
        .hot
        .write()
        .unwrap()
        .model_lanes
        .insert("auto-medium".to_string(), 2);
    let mut token = plain_token("t1", "secret-1");
    token.user = Some("alice".to_string());
    seed_token(&balancer, token);
    let mut lanes = BTreeMap::new();
    lanes.insert("auto-medium".to_string(), 0);
    balancer.users.write().unwrap().insert(
        "alice".to_string(),
        store::UserCfg {
            name: "alice".to_string(),
            enabled: true,
            model_lanes: Some(lanes),
            ..Default::default()
        },
    );
    let identity = balancer.identify(&bearer("secret-1")).unwrap().unwrap();
    // An explicit 0 stops the fallback: no guard at all for this user.
    assert!(
        acquire(&balancer, Some(&identity), None, Some("auto-medium"))
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn a_fleet_total_cap_is_shared_by_all_users() {
    let balancer = test_balancer();
    balancer
        .hot
        .write()
        .unwrap()
        .model_lanes_total
        .insert("auto-medium".to_string(), 1);
    for (user, secret) in [("alice", "secret-a"), ("bob", "secret-b")] {
        let mut token = plain_token(&format!("t-{user}"), secret);
        token.user = Some(user.to_string());
        seed_token(&balancer, token);
        balancer.users.write().unwrap().insert(
            user.to_string(),
            store::UserCfg {
                name: user.to_string(),
                enabled: true,
                ..Default::default()
            },
        );
    }
    let alice = balancer.identify(&bearer("secret-a")).unwrap().unwrap();
    let bob = balancer.identify(&bearer("secret-b")).unwrap().unwrap();
    // The fleet total is one counter for the model: alice's lane blocks
    // bob even though neither has a personal cap.
    let held = acquire(&balancer, Some(&alice), None, Some("auto-medium"))
        .await
        .unwrap();
    assert_eq!(held.len(), 1);
    assert!(acquire(&balancer, Some(&bob), None, Some("auto-medium"))
        .await
        .is_err());
    drop(held);
    assert!(acquire(&balancer, Some(&bob), None, Some("auto-medium"))
        .await
        .is_ok());
}

#[tokio::test]
async fn anonymous_callers_get_the_fleet_default_per_ip() {
    let balancer = test_balancer();
    {
        let mut hot = balancer.hot.write().unwrap();
        hot.model_lanes.insert("auto-medium".to_string(), 1);
    }
    let first = acquire(&balancer, None, Some("10.0.0.5"), Some("auto-medium"))
        .await
        .unwrap();
    assert_eq!(first.len(), 1);
    assert!(matches!(
        acquire(&balancer, None, Some("10.0.0.5"), Some("auto-medium")).await,
        Err(LaneBlock { cap: 1, .. })
    ));
    // Another address has its own pool.
    assert!(
        acquire(&balancer, None, Some("10.0.0.6"), Some("auto-medium"))
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn a_request_without_a_model_hits_the_fleet_default() {
    let balancer = test_balancer();
    balancer.hot.write().unwrap().model_lanes_default = Some(1);
    let mut token = plain_token("t1", "secret-1");
    token.user = Some("alice".to_string());
    seed_token(&balancer, token);
    balancer.users.write().unwrap().insert(
        "alice".to_string(),
        store::UserCfg {
            name: "alice".to_string(),
            enabled: true,
            ..Default::default()
        },
    );
    let identity = balancer.identify(&bearer("secret-1")).unwrap().unwrap();
    let first = acquire(&balancer, Some(&identity), None, None)
        .await
        .unwrap();
    assert_eq!(first.len(), 1);
    assert!(acquire(&balancer, Some(&identity), None, None)
        .await
        .is_err());
}

#[tokio::test]
async fn token_lane_cap_is_tighter_and_aliases_share_the_pool() {
    let balancer = balancer_from_test_json(
        r#"{"backends":[{"name":"spark","base_url":"http://spark.test","default_slots":4,
            "models":["Qwen4-35B-A3B-NVFP4"],
            "model_map":{"Qwen4-35B-A3B-NVFP4":"auto-medium"}}]}"#,
    );
    balancer
        .hot
        .write()
        .unwrap()
        .model_lanes
        .insert("auto-medium".to_string(), 3);
    let mut token = plain_token("t1", "secret-1");
    token.user = Some("alice".to_string());
    let mut lanes = BTreeMap::new();
    lanes.insert("auto-medium".to_string(), 1);
    token.model_lanes = Some(lanes);
    seed_token(&balancer, token);
    balancer.users.write().unwrap().insert(
        "alice".to_string(),
        store::UserCfg {
            name: "alice".to_string(),
            enabled: true,
            ..Default::default()
        },
    );
    let identity = balancer.identify(&bearer("secret-1")).unwrap().unwrap();
    // The token's own cap (1) is tighter than the fleet's 3: the guards
    // are the token lane plus the user lane, and both are held.
    let held = acquire(&balancer, Some(&identity), None, Some("auto-medium"))
        .await
        .unwrap();
    assert!(!held.is_empty());
    assert!(
        acquire(&balancer, Some(&identity), None, Some("auto-medium"))
            .await
            .is_err()
    );
    // The display id maps to the same canonical model, so it hits the
    // same lane pool instead of bypassing the cap.
    assert!(acquire(
        &balancer,
        Some(&identity),
        None,
        Some("Qwen4-35B-A3B-NVFP4")
    )
    .await
    .is_err());
}

#[tokio::test]
async fn strates_aliases_share_a_pool_through_the_backend_label() {
    let balancer = balancer_from_test_json(
        r#"{"backends":[{"name":"zeus","base_url":"http://zeus.test","default_slots":4,
            "label":"Flash-Next"}]}"#,
    );
    {
        let mut states = balancer.states.write().await;
        states.get_mut("zeus").unwrap().models = vec![
            "auto-big".to_string(),
            "qwen3.8-flash-next".to_string(),
            "Qwen3.8-Flash-Next-Abliterated-IQ3_S".to_string(),
        ];
    }
    balancer
        .hot
        .write()
        .unwrap()
        .model_lanes
        .insert("auto-big".to_string(), 1);
    let mut token = plain_token("t1", "secret-1");
    token.user = Some("alice".to_string());
    seed_token(&balancer, token);
    balancer.users.write().unwrap().insert(
        "alice".to_string(),
        store::UserCfg {
            name: "alice".to_string(),
            enabled: true,
            ..Default::default()
        },
    );
    let identity = balancer.identify(&bearer("secret-1")).unwrap().unwrap();
    let held = acquire(&balancer, Some(&identity), None, Some("auto-big"))
        .await
        .unwrap();
    assert_eq!(held.len(), 1);
    // An engine alias must not become a second lane pool.
    assert!(
        acquire(&balancer, Some(&identity), None, Some("qwen3.8-flash-next"))
            .await
            .is_err()
    );
    assert!(acquire(
        &balancer,
        Some(&identity),
        None,
        Some("Qwen3.8-Flash-Next-Abliterated-IQ3_S")
    )
    .await
    .is_err());
}

#[tokio::test]
async fn a_lane_waiter_is_woken_when_the_lane_frees() {
    let balancer = test_balancer();
    for backend in ["atlant", "zeus"] {
        set(&balancer, backend, 1, 0).await;
    }
    {
        let mut hot = balancer.hot.write().unwrap();
        hot.model_lanes.insert("auto-medium".to_string(), 1);
        hot.queue_timeout_s = 2.0;
    }
    let mut token = plain_token("t1", "secret-1");
    token.user = Some("alice".to_string());
    seed_token(&balancer, token);
    balancer.users.write().unwrap().insert(
        "alice".to_string(),
        store::UserCfg {
            name: "alice".to_string(),
            enabled: true,
            ..Default::default()
        },
    );
    let identity = balancer.identify(&bearer("secret-1")).unwrap().unwrap();
    let first = admit_with_lanes(
        &balancer,
        Some(&identity),
        None,
        Some("auto-medium"),
        None,
        10,
        false,
        None,
        None,
    )
    .await;
    let first = match first {
        Ok(done) => done,
        Err(reason) => panic!("the first request was not admitted: {reason:?}"),
    };
    let waiting = Arc::clone(&balancer);
    let task = tokio::spawn(async move {
        let identity = waiting.identify(&bearer("secret-1")).unwrap().unwrap();
        let started = Instant::now();
        let result = admit_with_lanes(
            &waiting,
            Some(&identity),
            None,
            Some("auto-medium"),
            None,
            10,
            false,
            None,
            None,
        )
        .await;
        (result.is_ok(), started.elapsed())
    });
    // Let the second request reach the lane wait, then free the lane.
    tokio::time::sleep(Duration::from_millis(150)).await;
    drop(first);
    let (admitted, elapsed) = task.await.unwrap();
    assert!(
        admitted,
        "the parked request was not admitted after a lane freed"
    );
    assert!(elapsed < Duration::from_secs(2));
}

#[tokio::test]
async fn a_parked_request_times_out_with_a_lane_reason() {
    let balancer = test_balancer();
    for backend in ["atlant", "zeus"] {
        set(&balancer, backend, 1, 0).await;
    }
    {
        let mut hot = balancer.hot.write().unwrap();
        hot.model_lanes.insert("auto-medium".to_string(), 1);
        hot.queue_timeout_s = 0.2;
    }
    let mut token = plain_token("t1", "secret-1");
    token.user = Some("alice".to_string());
    seed_token(&balancer, token);
    balancer.users.write().unwrap().insert(
        "alice".to_string(),
        store::UserCfg {
            name: "alice".to_string(),
            enabled: true,
            ..Default::default()
        },
    );
    let identity = balancer.identify(&bearer("secret-1")).unwrap().unwrap();
    let _first = admit_with_lanes(
        &balancer,
        Some(&identity),
        None,
        Some("auto-medium"),
        None,
        10,
        false,
        None,
        None,
    )
    .await
    .unwrap();
    let second = admit_with_lanes(
        &balancer,
        Some(&identity),
        None,
        Some("auto-medium"),
        None,
        10,
        false,
        None,
        None,
    )
    .await;
    assert!(matches!(
        second,
        Err(WaitReason::Lanes(LaneBlock { cap: 1, .. }))
    ));
}

#[tokio::test]
async fn a_token_backend_allowlist_filters_the_gate() {
    let balancer = balancer_from_test_json(
        r#"{"backends":[{"name":"a","base_url":"http://127.0.0.1:1"},
                         {"name":"b","base_url":"http://127.0.0.1:2"}]}"#,
    );
    let allow: HashSet<String> = ["b".to_string()].into_iter().collect();
    let (name, _guard) = balancer
        .try_reserve_for_with(None, 0, None, None, false, Some(&allow))
        .await
        .expect("b has a free slot");
    assert_eq!(name, "b");
    let empty: HashSet<String> = HashSet::new();
    assert!(balancer
        .try_reserve_for_with(None, 0, None, None, false, Some(&empty))
        .await
        .is_none());
}
