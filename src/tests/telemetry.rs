//! Tests: Request telemetry and the engine/sidecar telemetry parsers.

use super::*;

#[tokio::test]
async fn model_groups_split_tps_by_model() {
    let balancer = balancer_from_test_json(
        r#"{"backends":[
            {"name":"a","base_url":"http://a.test","default_slots":1,"label":"flash"},
            {"name":"b","base_url":"http://b.test","default_slots":1,"label":"flash"},
            {"name":"c","base_url":"http://c.test","default_slots":8,"kind":"vllm","label":"small"},
            {"name":"d","base_url":"http://d.test","default_slots":4,"label":"flash","enabled":false}]}"#,
    );
    {
        let mut states = balancer.states.write().await;
        let a = states.get_mut("a").unwrap();
        a.up = true;
        a.busy_slots = 1;
        a.detail = Arc::new(json!({
            "live": {"tok_s": 100.0, "prefill_tok_s_mean": 1000.0},
            "requests": [{"hit_rate": 0.9}, {"hit_rate": 0.8}],
            "vllm": {"kv_cache_usage": 0.2},
            "totals": {"requests": 10.0, "output_tokens": 1000.0}
        }));
        let b = states.get_mut("b").unwrap();
        b.up = false;
        b.model = Some("flash".into());
        // A down engine keeps its last metrics: they must not count.
        b.detail = Arc::new(
            json!({"live": {"tok_s": 999.0}, "totals": {"requests": 5.0, "output_tokens": 50.0}}),
        );
        let c = states.get_mut("c").unwrap();
        c.up = true;
        c.busy_slots = 3;
        c.detail = Arc::new(json!({
            "live": {"tok_s": 50.0, "prefill_tok_s_mean": 500.0},
            "vllm": {"kv_cache_usage": 0.5, "prefix_cache_queries": 100.0, "prefix_cache_hits": 30.0},
            "totals": {"requests": 4.0, "output_tokens": 400.0}
        }));
        let d = states.get_mut("d").unwrap();
        d.up = true;
        d.busy_slots = 2;
        d.detail = Arc::new(json!({"totals": {"requests": 7.0, "output_tokens": 70.0}}));
    }
    let snaps: Vec<(String, BackendState)> = {
        let states = balancer.states.read().await;
        states.iter().map(|(n, s)| (n.clone(), s.clone())).collect()
    };
    let groups = balancer.model_groups(&snaps);
    let flash = groups.iter().find(|g| g["label"] == "flash").unwrap();
    assert_eq!(flash["up"], 1);
    assert_eq!(flash["total"], 2);
    assert_eq!(flash["tps"], 100.0);
    assert_eq!(flash["busy"], 1);
    assert_eq!(flash["capacity"], 2);
    // Cumulative counters from a down engine are kept, live TPS is not;
    // a disabled node adds history but neither slots nor load.
    assert_eq!(flash["served"], 22.0);
    assert_eq!(flash["total"], 2);
    assert_eq!(flash["hit"]["kind"], "expert");
    assert!((flash["hit"]["value"].as_f64().unwrap() - 0.85).abs() < 1e-9);
    let small = groups.iter().find(|g| g["label"] == "small").unwrap();
    assert_eq!(small["tps"], 50.0);
    assert_eq!(small["capacity"], 8);
    assert_eq!(small["hit"]["kind"], "prefix");
    assert!((small["kv"].as_f64().unwrap() - 0.5).abs() < 1e-9);
}

#[test]
fn prompt_estimate_never_undercounts_a_russian_dialogue() {
    // The engine measured ~4.6 chars per token on Russian text; the
    // estimate divides by 4 over the decoded characters, so it stays
    // above reality.
    let text = "Обработка сигналов включает фильтрацию и оконные функции. ".repeat(1000);
    let body = json!({"messages":[{"role":"user","content":text.clone()}]}).to_string();
    let est = est_prompt_tokens(body.as_bytes());
    let chars = text.chars().count() as u32;
    assert!(est >= chars / 5, "est {est} < measured {}", chars / 5);
    // serde_json escapes Cyrillic as \uXXXX: the estimate must follow the
    // decoded text, not the 6-bytes-per-letter wire form.
    assert!(est <= chars / 3 + 64, "est {est} inflated by escaping");
}

#[test]
fn prom_sum_aggregates_labeled_samples() {
    let text = "# HELP vllm:num_requests_running ...\n\
                # TYPE vllm:num_requests_running gauge\n\
                vllm:num_requests_running{engine=\"0\",model_name=\"m\"} 3.0\n\
                vllm:num_requests_running{engine=\"1\",model_name=\"m\"} 1.0\n\
                vllm:num_requests_waiting{engine=\"0\",model_name=\"m\"} 2.0\n\
                vllm:spec_decode_num_draft_tokens_total{engine=\"0\"} 100\n";
    assert_eq!(prom_sum(text, "vllm:num_requests_running"), Some(4.0));
    assert_eq!(prom_sum(text, "vllm:num_requests_waiting"), Some(2.0));
    assert_eq!(
        prom_sum(text, "vllm:spec_decode_num_draft_tokens_total"),
        Some(100.0)
    );
    assert_eq!(prom_sum(text, "vllm:not_a_metric"), None);
}

#[test]
fn prom_sum_skips_help_lines_and_matches_family_prefix() {
    // A metric that starts like another must not bleed into it:
    // querying `vllm:prompt_tokens_total` must not match
    // `vllm:prompt_tokens_by_source_total`.
    let text = "vllm:prompt_tokens_by_source_total{engine=\"0\",source=\"local\"} 9.0\n\
                vllm:prompt_tokens_total{engine=\"0\"} 5.0\n";
    assert_eq!(prom_sum(text, "vllm:prompt_tokens_total"), Some(5.0));
}

#[test]
fn prom_max_picks_the_largest_pool_ratio() {
    let text = "tensorfold:kv_cache_usage_ratio{pool=\"0\"} 0.375797\n\
                tensorfold:kv_cache_usage_ratio{pool=\"1\"} 0.913865\n\
                tensorfold:kv_cache_usage_ratio{pool=\"2\"} 0.159245\n";
    assert_eq!(
        prom_max(text, "tensorfold:kv_cache_usage_ratio"),
        Some(0.913865)
    );
    assert_eq!(prom_max(text, "tensorfold:not_a_metric"), None);
}

#[test]
fn prom_labeled_sum_selects_one_mode() {
    let text = "tensorfold:scheduler_tokens_total{mode=\"prefill_compute\"} 9651\n\
                tensorfold:scheduler_tokens_total{mode=\"prefill_cache\"} 0\n\
                tensorfold:scheduler_tokens_total{mode=\"decode\"} 766\n";
    assert_eq!(
        prom_labeled_sum(text, "tensorfold:scheduler_tokens_total", "mode=\"decode\""),
        Some(766.0)
    );
    assert_eq!(
        prom_labeled_sum(
            text,
            "tensorfold:scheduler_tokens_total",
            "mode=\"prefill\""
        ),
        None
    );
}

#[test]
fn proxy_telemetry_reads_sse_usage_and_finish() {
    let mut telemetry = RequestTelemetry::default();
    telemetry.observe(
        br#"data: {"choices":[{"delta":{"reasoning_content":"a"},"finish_reason":null}]}

"#,
    );
    telemetry.observe(
        br#"data: {"choices":[{"delta":{"content":"b"},"finish_reason":"stop"}],"usage":{"prompt_tokens":7,"completion_tokens":2}}

"#,
    );
    let summary = telemetry.summary(Instant::now(), Some(5));
    assert_eq!(summary["prompt_tokens"], 7);
    assert_eq!(summary["output_tokens"], 2);
    assert_eq!(summary["finish"], "stop");
    assert_eq!(summary["tokens_estimated"], false);
}

#[test]
fn proxy_telemetry_reads_nonstream_json() {
    let mut telemetry = RequestTelemetry::default();
    telemetry.observe(
        br#"{"choices":[{"message":{"content":"hello"},"finish_reason":"length"}],"usage":{"prompt_tokens":4,"completion_tokens":1}}"#,
    );
    let summary = telemetry.summary(Instant::now(), Some(9));
    assert_eq!(summary["prompt_tokens"], 4);
    assert_eq!(summary["output_tokens"], 1);
    assert_eq!(summary["finish"], "length");
    assert_eq!(summary["tokens_estimated"], false);
}

#[test]
fn proxy_telemetry_reads_anthropic_usage_and_text() {
    // Non-streaming /v1/messages: input/output token names and a content array.
    let mut telemetry = RequestTelemetry::default();
    telemetry.observe(
        br#"{"type":"message","content":[{"type":"text","text":"hi"}],"stop_reason":"end_turn","usage":{"input_tokens":15,"output_tokens":42}}"#,
    );
    let summary = telemetry.summary(Instant::now(), Some(9));
    assert_eq!(
        summary["prompt_tokens"], 15,
        "prompt must come from input_tokens"
    );
    assert_eq!(
        summary["output_tokens"], 42,
        "out must come from output_tokens"
    );
    assert_eq!(summary["finish"], "end_turn");
    assert_eq!(summary["tokens_estimated"], false);

    // Streaming: message_start carries input tokens, deltas carry text and
    // message_delta carries stop_reason + output tokens.
    let mut sse = RequestTelemetry::new("text/event-stream");
    sse.observe(
        b"data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":11}}}\n\n",
    );
    sse.observe(b"data: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"text_delta\",\"text\":\"ok\"}}\n\n");
    sse.observe(b"data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":7}}\n\n");
    let summary = sse.summary(Instant::now(), Some(40));
    assert_eq!(summary["prompt_tokens"], 11);
    assert_eq!(summary["output_tokens"], 7);
    assert_eq!(summary["finish"], "end_turn");
    assert_eq!(summary["tokens_estimated"], false);
}

#[test]
fn proxy_telemetry_marks_stream_delta_fallback_as_estimated() {
    let mut telemetry = RequestTelemetry::default();
    telemetry.observe(
        br#"data: {"choices":[{"delta":{"content":"a"},"finish_reason":null}]}

"#,
    );
    telemetry.observe(
        br#"data: {"choices":[{"delta":{"content":"b"},"finish_reason":"stop"}]}

"#,
    );
    let summary = telemetry.summary(Instant::now(), Some(3));
    assert_eq!(summary["output_tokens"], 2);
    assert_eq!(summary["tokens_estimated"], true);
    assert_eq!(summary["prompt_estimated"], true);
}

#[test]
fn prom_label_value_reads_server_info_version() {
    let text =
        "tensorfold:server_info{model=\"m\",backend=\"cuda\",version=\"1.2.2\",instance=\"x\"} 1\n";
    assert_eq!(
        prom_label_value(text, "tensorfold:server_info", "version"),
        Some("1.2.2".to_string())
    );
    assert_eq!(
        prom_label_value(text, "tensorfold:server_info", "model"),
        Some("m".to_string())
    );
    assert_eq!(
        prom_label_value(text, "tensorfold:server_info", "missing"),
        None
    );
}

#[test]
fn dynamic_capacity_parsers_read_engine_telemetry() {
    let metrics = "# HELP vllm:cache_config_info\nvllm:cache_config_info{kv_cache_max_concurrency=\"6.964\",engine=\"0\"} 1.0\n";
    assert_eq!(vllm_kv_capacity_from_metrics(metrics), Some(6));
    let two = "vllm:cache_config_info{kv_cache_max_concurrency=\"2.9\",engine=\"0\"} 1\nvllm:cache_config_info{kv_cache_max_concurrency=\"3.1\",engine=\"1\"} 1\n";
    assert_eq!(vllm_kv_capacity_from_metrics(two), Some(5));
    assert_eq!(vllm_kv_capacity_from_metrics(""), None);

    let health = json!({"scheduler": {"config": {"max_active_requests": 4}}});
    assert_eq!(engine_capacity_from_health(&health), Some(4));
    assert_eq!(engine_capacity_from_health(&json!({})), None);
    let strata = json!({"concurrency": {"requested": 3}});
    assert_eq!(engine_capacity_from_health(&strata), Some(3));

    let hw = json!({"engine_slots": 6, "gpu_util": 0.0});
    assert_eq!(engine_capacity_from_hardware(&hw), Some(6));
    assert_eq!(
        engine_capacity_from_hardware(&json!({"gpu_util": 1.0})),
        None
    );
}

#[test]
fn config_slot_pin_is_the_last_fallback_not_an_override() {
    // muse-inference: bare {"status":"ok"} /health, no /metrics — only the
    // operator's pin gives it a gate wider than one.
    assert_eq!(openai_slot_capacity(Some(3), None, None, ""), 3);
    assert_eq!(openai_slot_capacity(Some(1), None, None, ""), 1);
    assert_eq!(openai_slot_capacity(None, None, None, ""), 1);
    assert_eq!(openai_slot_capacity(Some(0), None, None, ""), 1);
    // Any live source wins over the pin: an engine that starts reporting its
    // real slots (a centralized guard) is trusted over the operator's guess.
    assert_eq!(openai_slot_capacity(Some(3), None, Some(4), ""), 4);
    let kv = "vllm:cache_config_info{kv_cache_max_concurrency=\"5.5\",engine=\"0\"} 1\n";
    assert_eq!(openai_slot_capacity(Some(3), None, None, kv), 5);
    assert_eq!(
        openai_slot_capacity(Some(3), Some(&json!({"engine_slots": 6})), Some(4), kv),
        6
    );
}

#[test]
fn sidecar_payload_accepts_an_array_and_an_object_with_totals() {
    let (records, totals) =
        parse_sidecar_payload(json!([{"prompt_tokens": 10}, {"prompt_tokens": 20}]));
    assert_eq!(records.map(|r| r.len()), Some(2));
    assert_eq!(totals, None);

    let (records, totals) = parse_sidecar_payload(json!({
        "requests": [{"prompt_tokens": 10}],
        "totals": {"requests": 1234.0, "output_tokens": 56789.0}
    }));
    assert_eq!(records.map(|r| r.len()), Some(1));
    assert_eq!(totals, Some((1234.0, 56789.0)));

    // The Mac MTPLX sidecar names the cumulative output total
    // `completion_tokens`; it must feed the same dashboard counter.
    let (_, totals) = parse_sidecar_payload(json!({
        "requests": [],
        "totals": {"requests": 7.0, "completion_tokens": 42.0}
    }));
    assert_eq!(totals, Some((7.0, 42.0)));

    // Unknown shapes must not panic and must not pretend to have data.
    let (records, totals) = parse_sidecar_payload(json!({"detail": "nope"}));
    assert_eq!(records, None);
    assert_eq!(totals, None);
}
