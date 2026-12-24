//! Tests: The slot gate, the wait queue, selection and shutdown drain.

use super::*;

/// A peer balancer's in-flight request is visible in the engine's own
/// /metrics, but this balancer never proxied it. It must not surface here
/// as a live row — Routing drew those as "anonymous" lanes — only as a
/// count (`engine_only`), and the engine's other live fields must survive.
#[test]
fn engine_native_rows_never_become_anonymous_live_rows() {
    let mut detail = Some(json!({
        "live": {
            "running": 2,
            "requests": [
                {"request_id": "61fe9d34a85e", "prompt_tokens": 81606},
                {"request_id": "0f915a73fc8c", "prompt_tokens": 40436}
            ]
        }
    }));
    let ours = vec![json!({
        "request_id": "proxy-1", "user": "sales-0", "ip": "192.168.122.248"
    })];
    let unaccounted = replace_engine_live(&mut detail, ours);
    assert_eq!(unaccounted, 1, "one engine row had no proxy row behind it");
    let live = detail.as_ref().unwrap().get("live").unwrap();
    assert_eq!(live.get("engine_only").and_then(Value::as_u64), Some(1));
    assert_eq!(live.get("running").and_then(Value::as_u64), Some(2));
    let rows = live
        .get("requests")
        .and_then(Value::as_array)
        .cloned()
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("user").and_then(Value::as_str), Some("sales-0"));
    assert!(rows
        .iter()
        .all(|r| r.get("user").is_some() || r.get("ip").is_some()));
}

/// With no proxied rows at all (every request came through a peer), the
/// engine's rows are dropped and only counted.
#[test]
fn engine_native_rows_are_dropped_when_nothing_was_proxied_here() {
    let mut detail = Some(json!({"live": {"requests": [{"request_id": "native-1"}]}}));
    let unaccounted = replace_engine_live(&mut detail, Vec::new());
    assert_eq!(unaccounted, 1);
    let live = detail.as_ref().unwrap().get("live").unwrap();
    assert_eq!(
        live.get("requests").and_then(Value::as_array).map(Vec::len),
        Some(0)
    );
    assert_eq!(live.get("engine_only").and_then(Value::as_u64), Some(1));
}

/// An engine that reported no live block gains ours instead of panicking,
/// and its other sections are left alone.
#[test]
fn missing_live_block_gains_our_rows() {
    let mut detail = Some(json!({"hardware": {"cpu": 3}}));
    replace_engine_live(
        &mut detail,
        vec![json!({"request_id": "proxy-2", "user": "mgmt"})],
    );
    let live = detail.as_ref().unwrap().get("live").unwrap();
    assert_eq!(
        live.get("requests").and_then(Value::as_array).map(Vec::len),
        Some(1)
    );
    assert_eq!(live.get("engine_only").and_then(Value::as_u64), Some(0));
    assert!(detail.as_ref().unwrap().get("hardware").is_some());
}

#[tokio::test]
async fn routes_to_the_backend_with_a_free_slot() {
    let balancer = test_balancer();
    set(&balancer, "atlant", 0, 0).await;
    set(&balancer, "zeus", 4, 0).await;
    assert_eq!(pick(&balancer, Some("k1")).await, Some("zeus".into()));
}

#[tokio::test]
async fn keeps_the_conversation_while_it_has_room() {
    let balancer = test_balancer();
    set(&balancer, "atlant", 1, 0).await;
    set(&balancer, "zeus", 2, 0).await;
    let first = pick(&balancer, Some("k2")).await.unwrap();
    let second = pick(&balancer, Some("k2")).await.unwrap();
    assert_eq!(first, second);
}

#[tokio::test]
async fn refuses_to_over_admit_a_full_backend() {
    // The core of the hard gate: every slot busy in the engine AND every
    // guard in hand -> try_reserve yields nothing; the request waits in
    // the proxy queue instead of joining an engine-side outside queue.
    let balancer = test_balancer();
    set(&balancer, "atlant", 0, 0).await; // 3/3 serving
    set(&balancer, "zeus", 0, 0).await; // 4/4 serving
    assert_eq!(pick(&balancer, None).await, None);
}

#[tokio::test]
async fn a_full_backend_queues_the_request_until_a_slot_is_released() {
    let balancer = balancer_from_test_json(
        r#"{"queue_timeout_s":2.0,"poll_interval_s":0.05,
            "backends":[{"name":"only","base_url":"http://only.test","default_slots":1}]}"#,
    );
    set(&balancer, "only", 1, 0).await;

    let (name, guard) = balancer.try_reserve(None, 0, None).await.unwrap();
    assert_eq!(name, "only");
    let waiting = {
        let balancer = Arc::clone(&balancer);
        tokio::spawn(async move {
            balancer
                .reserve_for(None, 0, None, None, false)
                .await
                .map(|(name, _guard)| name)
        })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !waiting.is_finished(),
        "request must wait in the proxy queue"
    );

    drop(guard);
    let picked = tokio::time::timeout(Duration::from_secs(1), waiting)
        .await
        .expect("queued request must wake on release")
        .unwrap();
    assert_eq!(picked, Some("only".into()));
}

#[tokio::test]
async fn shutdown_stops_new_admissions() {
    let balancer = test_balancer();
    set(&balancer, "atlant", 3, 0).await;
    set(&balancer, "zeus", 4, 0).await;
    balancer.shutting_down.store(true, Ordering::Release);
    assert!(balancer.try_reserve(None, 0, None).await.is_none());
    balancer.shutting_down.store(false, Ordering::Release);
    assert!(balancer.try_reserve(None, 0, None).await.is_some());
}

#[tokio::test]
async fn long_requests_share_a_capped_side_pool() {
    // A context_slots rule gives long contexts only part of the node:
    // the third long request waits although general slots remain, while
    // short work keeps streaming through the rest of the gate.
    let balancer = balancer_from_test_json(
        r#"{"backends":[{"name":"only","base_url":"http://only.test","default_slots":4,
            "context_slots":[{"min_tokens":20000,"slots":2}]}]}"#,
    );
    set(&balancer, "only", 4, 0).await;

    let first = balancer.try_reserve(None, 30000, None).await.unwrap();
    let second = balancer.try_reserve(None, 30000, None).await.unwrap();
    assert!(
        balancer.try_reserve(None, 30000, None).await.is_none(),
        "the side pool is full; the third long request must wait"
    );
    let short = balancer.try_reserve(None, 5000, None).await;
    assert!(short.is_some(), "short work still passes the gate");

    drop(second);
    assert!(
        balancer.try_reserve(None, 30000, None).await.is_some(),
        "releasing a long slot reopens the side pool"
    );
    drop(first);
    drop(short);
}

#[tokio::test]
async fn a_long_request_falls_through_to_an_open_node() {
    // The rule shapes one node, not the fleet: with the gated node's side
    // pool full, a long request lands on the open node of the same model.
    let balancer = balancer_from_test_json(
        r#"{"backends":[
            {"name":"gated","base_url":"http://gated.test","default_slots":4,
             "context_slots":[{"min_tokens":20000,"slots":1}]},
            {"name":"open","base_url":"http://open.test","default_slots":4}
        ]}"#,
    );
    // Nodes start `up` before their first poll; park the open node so the
    // first long request lands on the gated one deterministically.
    {
        let mut states = balancer.states.write().await;
        states.get_mut("open").unwrap().up = false;
    }
    set(&balancer, "gated", 4, 0).await;

    let (name, guard) = balancer.try_reserve(None, 30000, None).await.unwrap();
    assert_eq!(name, "gated");
    // A second node appears; the gated node still has general slots, but
    // its side pool is full, so long work must spill to the open node.
    set(&balancer, "open", 4, 0).await;
    let (name, _spill) = balancer.try_reserve(None, 30000, None).await.unwrap();
    assert_eq!(name, "open", "long work spills to the open node");
    drop(guard);
}

#[test]
fn media_requests_are_detected_across_api_shapes() {
    // OpenAI chat: image_url part.
    assert!(body_needs_vision(
        br#"{"model":"m","messages":[{"role":"user","content":[
            {"type":"text","text":"look"},
            {"type":"image_url","image_url":{"url":"data:image/png;base64,..."}}]}]}"#
    ));
    // Anthropic: source block inside an image part.
    assert!(body_needs_vision(
        br#"{"model":"m","messages":[{"role":"user","content":[
            {"type":"image","source":{"type":"base64","media_type":"image/png","data":"..."}}]}]}"#
    ));
    // Responses API: input_image typed part.
    assert!(body_needs_vision(
        br#"{"model":"m","input":[{"role":"user","content":[{"type":"input_image","image_url":"..."}]}]}"#
    ));
    // Plain text stays on every node.
    assert!(!body_needs_vision(
        br#"{"model":"m","messages":[{"role":"user","content":"hello"}]}"#
    ));
    // A tool-result echo that merely mentions media keys is not media.
    assert!(!body_needs_vision(
        br#"{"model":"m","messages":[
            {"role":"user","content":"text"},
            {"role":"tool","content":[{"type":"text","text":"image_url data"}]}]}"#
    ));
    assert!(!body_needs_vision(br#"not json"#));
}

#[tokio::test]
async fn media_requests_land_only_on_vision_backends() {
    let balancer = balancer_from_test_json(
        r#"{"backends":[
            {"name":"vision","base_url":"http://v.test","default_slots":4,"vision":true},
            {"name":"textonly","base_url":"http://t.test","default_slots":4}
        ]}"#,
    );
    set(&balancer, "vision", 4, 0).await;
    set(&balancer, "textonly", 4, 0).await;

    let (name, guard) = balancer
        .try_reserve_for(None, 100, None, None, true)
        .await
        .unwrap();
    assert_eq!(name, "vision", "media goes to the vision-capable node");
    drop(guard);

    let (name, _g) = balancer
        .try_reserve_for(None, 100, None, None, false)
        .await
        .unwrap();
    // Text keeps flowing to whichever node is emptiest — the vision flag
    // never narrows plain requests.
    assert!(name == "vision" || name == "textonly");
    assert!(balancer.any_vision_backend().await);
}

#[tokio::test]
async fn a_busy_model_does_not_fall_through_to_a_free_other_model() {
    // A free slot on a backend that does not serve the requested model is
    // not a reason to route there: the request waits for its own model.
    let balancer = balancer_from_test_json(
        r#"{"queue_timeout_s":2.0,"poll_interval_s":0.05,"backends":[
            {"name":"a","base_url":"http://a.test","default_slots":1},
            {"name":"b","base_url":"http://b.test","default_slots":1}]}"#,
    );
    set(&balancer, "a", 1, 0).await;
    set(&balancer, "b", 1, 0).await;
    {
        let mut states = balancer.states.write().await;
        states.get_mut("a").unwrap().models = vec!["model-a".into()];
        states.get_mut("b").unwrap().models = vec!["model-b".into()];
    }

    let (name, guard) = balancer
        .try_reserve_for(None, 0, None, Some("model-a"), false)
        .await
        .unwrap();
    assert_eq!(name, "a");
    let waiting = {
        let balancer = Arc::clone(&balancer);
        tokio::spawn(async move {
            balancer
                .reserve_for(None, 0, None, Some("model-a"), false)
                .await
                .map(|(name, _guard)| name)
        })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !waiting.is_finished(),
        "a free slot for model-b must not satisfy model-a"
    );

    drop(guard);
    let picked = tokio::time::timeout(Duration::from_secs(1), waiting)
        .await
        .expect("queued request must wake on release")
        .unwrap();
    assert_eq!(picked, Some("a".into()));
}

#[tokio::test]
async fn a_small_window_backend_is_skipped_for_a_long_prompt() {
    // spark serves 131K while atlant serves 512K: a near-512K dialogue
    // must never land on spark (it would take the slot and answer 400).
    let balancer = test_balancer();
    set(&balancer, "atlant", 3, 0).await;
    set(&balancer, "zeus", 4, 0).await;
    {
        let mut states = balancer.states.write().await;
        states.get_mut("zeus").unwrap().max_context = 131_072;
        states.get_mut("atlant").unwrap().max_context = 524_288;
    }
    let est = 400_000;
    let mut held = Vec::new();
    for _ in 0..3 {
        let (name, guard) = balancer.try_reserve(None, est, None).await.unwrap();
        assert_eq!(name, "atlant");
        held.push(guard);
    }
    // atlant's three slots are taken and zeus cannot hold the prompt:
    // the gate refuses instead of over-admitting either engine.
    assert!(balancer.try_reserve(None, est, None).await.is_none());
    held.pop();
    // A short prompt may use zeus again.
    let (name, g) = balancer.try_reserve(None, 1_000, None).await.unwrap();
    assert_eq!(name, "zeus");
    drop(g);
}

#[tokio::test]
async fn a_vllm_backend_at_full_kv_is_treated_as_full() {
    // vLLM admits past --max-num-seqs only by preempting; at 95% KV the
    // request must wait in the proxy queue, not inside the engine.
    let balancer = balancer_from_test_json(
        r#"{"backends":[
            {"name":"atlant","base_url":"http://a.test","default_slots":1},
            {"name":"vllm","base_url":"http://v.test","default_slots":2,"kind":"vllm"}]}"#,
    );
    set(&balancer, "atlant", 1, 0).await;
    set(&balancer, "vllm", 2, 0).await;
    {
        let mut states = balancer.states.write().await;
        states.get_mut("vllm").unwrap().detail =
            Arc::new(json!({"vllm": {"kv_cache_usage": 0.95}}));
    }
    let (name, guard) = balancer.try_reserve(None, 1_000, None).await.unwrap();
    assert_eq!(name, "atlant");
    // atlant is held and vLLM's pool is full: nothing may be admitted.
    assert!(balancer.try_reserve(None, 1_000, None).await.is_none());
    // Once the pool drains the engine is selectable again.
    {
        let mut states = balancer.states.write().await;
        states.get_mut("vllm").unwrap().detail =
            Arc::new(json!({"vllm": {"kv_cache_usage": 0.40}}));
    }
    let (name, g) = balancer.try_reserve(None, 1_000, None).await.unwrap();
    assert_eq!(name, "vllm");
    drop(g);
    drop(guard);
}

#[tokio::test]
async fn a_prompt_that_fits_no_window_is_refused_at_once() {
    let balancer = test_balancer();
    set(&balancer, "atlant", 1, 0).await;
    set(&balancer, "zeus", 4, 0).await;
    {
        let mut states = balancer.states.write().await;
        states.get_mut("atlant").unwrap().max_context = 262_144;
        states.get_mut("zeus").unwrap().max_context = 262_144;
    }
    assert!(!balancer.no_backend_fits(100_000).await);
    assert!(balancer.no_backend_fits(300_000).await);
    // With every backend down this is a queueing problem, not a context
    // one: the caller must still get the "waiting cannot help" path.
    {
        let mut states = balancer.states.write().await;
        states.get_mut("atlant").unwrap().up = false;
        states.get_mut("zeus").unwrap().up = false;
    }
    assert!(!balancer.no_backend_fits(300_000).await);
}

#[tokio::test]
async fn a_drained_backend_is_not_selected() {
    let balancer = test_balancer();
    set(&balancer, "atlant", 3, 0).await;
    set(&balancer, "zeus", 4, 0).await;
    balancer
        .backend("atlant")
        .unwrap()
        .draining
        .store(true, Ordering::Relaxed);
    assert_eq!(pick(&balancer, None).await, Some("zeus".into()));
    balancer
        .backend("atlant")
        .unwrap()
        .draining
        .store(false, Ordering::Relaxed);
    set(&balancer, "zeus", 0, 0).await;
    assert_eq!(pick(&balancer, None).await, Some("atlant".into()));
}

#[tokio::test]
async fn higher_priority_is_chosen_first() {
    let balancer = balancer_from_test_json(
        r#"{"backends":[
            {"name":"low","base_url":"http://a.test","default_slots":4,"priority":0},
            {"name":"high","base_url":"http://b.test","default_slots":1,"priority":10}]}"#,
    );
    set(&balancer, "low", 4, 0).await;
    set(&balancer, "high", 1, 0).await;
    assert_eq!(pick(&balancer, None).await, Some("high".into()));
    let (name, guard) = balancer.try_reserve(None, 0, None).await.unwrap();
    assert_eq!(name, "high");
    assert_eq!(pick(&balancer, None).await, Some("low".into()));
    drop(guard);
}

#[tokio::test]
async fn only_the_backend_serving_the_model_is_chosen() {
    let balancer = test_balancer();
    set(&balancer, "atlant", 3, 0).await;
    set(&balancer, "zeus", 4, 0).await;
    {
        let mut states = balancer.states.write().await;
        states.get_mut("atlant").unwrap().models = vec!["qwen3.8-flash-next".into()];
        states.get_mut("zeus").unwrap().models = vec!["qwen3.8-27b".into()];
    }
    let (name, guard) = balancer
        .try_reserve_for(None, 1_000, None, Some("qwen3.8-27b"), false)
        .await
        .unwrap();
    assert_eq!(name, "zeus");
    drop(guard);
    let (name, guard) = balancer
        .try_reserve_for(None, 1_000, None, Some("qwen3.8-flash-next"), false)
        .await
        .unwrap();
    assert_eq!(name, "atlant");
    drop(guard);
    assert!(balancer
        .try_reserve_for(None, 1_000, None, Some("qwen3.8-2.4T"), false)
        .await
        .is_none());
    assert!(balancer.model_served("qwen3.8-27b").await);
    assert!(!balancer.model_served("qwen3.8-2.4T").await);
    assert!(balancer
        .served_models()
        .await
        .contains(&"qwen3.8-27b".to_string()));
}

#[tokio::test]
async fn an_unpolled_backend_does_not_404_its_model() {
    // Fresh process (or a poll that timed out on a busy engine): atlant
    // has answered with its list, spark has not. A request for spark's
    // model must still be let through instead of "no backend serves
    // model" — that 404 was cached by the router for 30-55 s and broke
    // every 27B role while the balancer churned.
    let balancer = test_balancer();
    set(&balancer, "atlant", 3, 0).await;
    set(&balancer, "zeus", 4, 0).await;
    {
        let mut states = balancer.states.write().await;
        states.get_mut("atlant").unwrap().models = vec!["qwen3.8-flash-next".into()];
        states.get_mut("zeus").unwrap().models.clear();
    }
    assert!(balancer.model_served("qwen3.8-27b").await);
    let (name, guard) = balancer
        .try_reserve_for(None, 1_000, None, Some("qwen3.8-27b"), false)
        .await
        .unwrap();
    assert_eq!(name, "zeus");
    drop(guard);
}

#[tokio::test]
async fn a_checked_empty_backend_does_not_advertise_every_model() {
    let balancer = test_balancer();
    set(&balancer, "atlant", 3, 0).await;
    set(&balancer, "zeus", 4, 0).await;
    {
        let mut states = balancer.states.write().await;
        states.get_mut("atlant").unwrap().models = vec!["qwen3.8-flash-next".into()];
        let zeus = states.get_mut("zeus").unwrap();
        zeus.models.clear();
        zeus.checked_at = Some(Instant::now());
    }
    assert!(!balancer.model_served("qwen3.8-27b").await);
    assert!(balancer.model_served("qwen3.8-flash-next").await);
}

#[tokio::test]
async fn a_display_label_is_not_a_model_alias() {
    let balancer = balancer_from_test_json(
        r#"{"backends":[
            {"name":"a","base_url":"http://a.test","default_slots":1,"label":"shared"},
            {"name":"b","base_url":"http://b.test","default_slots":1,"label":"other"}
        ]}"#,
    );
    set(&balancer, "a", 1, 0).await;
    set(&balancer, "b", 1, 0).await;
    {
        let mut states = balancer.states.write().await;
        states.get_mut("a").unwrap().models = vec!["real-a".into()];
        states.get_mut("b").unwrap().models = vec!["real-b".into()];
    }
    // The label only groups the dashboard; it must not make a backend
    // eligible for a model it does not advertise.
    assert!(balancer
        .try_reserve_for(None, 1_000, None, Some("shared"), false)
        .await
        .is_none());
    let (name, guard) = balancer
        .try_reserve_for(None, 1_000, None, Some("real-a"), false)
        .await
        .unwrap();
    assert_eq!(name, "a");
    drop(guard);
}

#[tokio::test]
async fn disabled_backends_are_not_discoverable() {
    let balancer = test_balancer();
    set(&balancer, "atlant", 3, 0).await;
    set(&balancer, "zeus", 4, 0).await;
    {
        let mut states = balancer.states.write().await;
        states.get_mut("atlant").unwrap().models = vec!["atlant-model".into()];
        states.get_mut("zeus").unwrap().models = vec!["zeus-model".into()];
        states.get_mut("atlant").unwrap().max_context = 1_000;
        states.get_mut("zeus").unwrap().max_context = 100_000;
    }
    balancer
        .backend("zeus")
        .unwrap()
        .enabled
        .store(false, Ordering::Relaxed);
    assert!(balancer.model_served("atlant-model").await);
    assert!(!balancer.model_served("zeus-model").await);
    let served = balancer.served_models().await;
    assert!(served.contains(&"atlant-model".to_string()));
    assert!(!served.contains(&"zeus-model".to_string()));
    assert!(balancer
        .try_reserve_for(None, 1_000, None, Some("zeus-model"), false)
        .await
        .is_none());
    // A disabled node neither keeps the fleet "usable" nor makes a prompt
    // that no active node can hold look serviceable.
    assert_eq!(balancer.usable_count().await, 1);
    assert!(balancer.no_backend_fits(5_000).await);
}

#[tokio::test]
async fn an_overflowing_backend_is_not_reselected() {
    // After the engine itself reported a context overflow the retry must
    // go elsewhere, even when that engine has a free slot.
    let balancer = test_balancer();
    set(&balancer, "atlant", 3, 0).await;
    set(&balancer, "zeus", 4, 0).await;
    let (name, g) = balancer
        .try_reserve(None, 1_000, Some("atlant"))
        .await
        .unwrap();
    assert_eq!(name, "zeus");
    drop(g);
}

#[tokio::test]
async fn reservations_gate_the_slot_count_exactly() {
    // atlant has 3 slots and zeus is full: exactly three concurrent
    // reservations succeed, the fourth one is refused while no guard
    // drops — no request can ever reach the engine over its slots.
    let balancer = test_balancer();
    set(&balancer, "atlant", 3, 0).await; // empty (3 slots)
    set(&balancer, "zeus", 0, 0).await; // full
    let mut held = Vec::new();
    for _ in 0..3 {
        let (name, guard) = balancer.try_reserve(None, 0, None).await.unwrap();
        assert_eq!(name, "atlant");
        held.push(guard);
    }
    assert!(balancer.try_reserve(None, 0, None).await.is_none());
    held.pop();
    let (name, g) = balancer.try_reserve(None, 0, None).await.unwrap();
    assert_eq!(name, "atlant");
    drop(g);
}

#[tokio::test]
async fn pinned_conversation_moves_when_its_backend_is_full() {
    // The 26.10 atlant incident as a regression: a conversation pinned to
    // a backend whose slots are all taken must not queue behind them —
    // it goes to the backend with a free slot (losing its checkpoint).
    let balancer = test_balancer();
    set(&balancer, "atlant", 1, 0).await; // 2/3: has room now
    set(&balancer, "zeus", 0, 0).await;
    let first = pick(&balancer, Some("k9")).await.unwrap();
    assert_eq!(first, "atlant"); // only atlant had room
                                 // atlant fills up completely; zeus gets a free slot.
    {
        let mut states = balancer.states.write().await;
        let a = states.get_mut("atlant").unwrap();
        a.serving = 3;
        a.free = 0;
        let z = states.get_mut("zeus").unwrap();
        z.serving = 3;
        z.free = 1;
    }
    assert_eq!(pick(&balancer, Some("k9")).await, Some("zeus".into()));
}

#[tokio::test]
async fn skips_a_down_backend() {
    let balancer = test_balancer();
    set(&balancer, "atlant", 3, 0).await;
    set(&balancer, "zeus", 4, 0).await;
    {
        let mut states = balancer.states.write().await;
        states.get_mut("zeus").unwrap().up = false;
    }
    assert_eq!(pick(&balancer, Some("k5")).await, Some("atlant".into()));
}

/// The health payload must not read `states` twice: tokio's RwLock is fair,
/// so a writer queued between a held read and a nested read deadlocks the
/// whole process. This reproduces the shape (readers + a queued writer in a
/// tight loop) and fails by timeout if the nesting comes back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn health_survives_readers_and_a_queued_writer() {
    let balancer = test_balancer();
    let mut tasks = Vec::new();
    // Readers of the health payload and writers of the poller's shape race
    // for the same fair lock, which is what deadlocked in production.
    for _ in 0..8 {
        let balancer = Arc::clone(&balancer);
        tasks.push(tokio::spawn(async move {
            for _ in 0..120 {
                let _ = balancer.health().await;
                tokio::task::yield_now().await;
            }
        }));
    }
    for _ in 0..4 {
        let balancer = Arc::clone(&balancer);
        tasks.push(tokio::spawn(async move {
            for _ in 0..600 {
                {
                    let mut states = balancer.states.write().await;
                    if let Some(state) = states.get_mut("atlant") {
                        state.busy_slots = 1;
                    }
                }
                tokio::task::yield_now().await;
            }
        }));
    }
    for task in tasks {
        tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .expect("health() deadlocked behind a queued writer")
            .unwrap();
    }
}

#[test]
fn outstanding_counts_inflight_and_queued() {
    let balancer = balancer_from_test_json(
        r#"{"backends":[
            {"name":"atlant","base_url":"http://a","default_slots":2},
            {"name":"spark","base_url":"http://s","default_slots":2}
        ]}"#,
    );
    assert_eq!(balancer.outstanding(), 0);
    balancer
        .inflight_counter("atlant")
        .expect("counter exists")
        .store(2, Ordering::Relaxed);
    balancer.queued_here.store(1, Ordering::Relaxed);
    // A restart must treat queued work as work too, or it cuts a request
    // that has not even reached an engine yet.
    assert_eq!(balancer.outstanding(), 3);
}
