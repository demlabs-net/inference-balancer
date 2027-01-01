//! Polling of OpenAI-compatible engines (vLLM, LM Studio, MTPLX, cloud points).

use super::*;

impl Balancer {
    /// Poll an OpenAI-compatible backend (vLLM, LM Studio, MLX-VLM, HyperQwen,
    /// any OpenAI server): `/v1/models` for liveness and, when present, the
    /// Prometheus `/metrics` for load. The running/waiting gauges and token
    /// counters are mapped onto the Strata `live` shape so selection and the
    /// dashboard need no per-engine branches.
    pub(crate) async fn poll_openai(&self, backend: &Backend) -> anyhow::Result<Polled> {
        // A static catalog is always advertised; the provider's own list is
        // merged in when it has one.
        let mut ids: Vec<String> = backend.static_models.clone();
        let mut reported_context = 0u32;
        let mut models_ok = false;
        let mut models_error = String::from("/v1/models did not answer");
        if let Ok((code, _, body)) = self.fetch_bytes(backend, "/v1/models", 5.0).await {
            if (200..300).contains(&code) {
                if let Ok(models) = serde_json::from_slice::<Value>(&body) {
                    let entries = models
                        .get("data")
                        .and_then(Value::as_array)
                        .cloned()
                        .unwrap_or_default();
                    ids.extend(
                        entries
                            .iter()
                            .filter_map(|m| m.get("id").and_then(Value::as_str))
                            .map(str::to_string),
                    );
                    // vLLM reports its served window per model; the smallest
                    // one is the backend's real limit (all aliases of one
                    // model share it). Other servers omit it, so the admin's
                    // max_context override wins.
                    reported_context = entries
                        .iter()
                        .filter_map(|m| m.get("max_model_len").and_then(Value::as_u64))
                        .min()
                        .unwrap_or(0) as u32;
                    models_ok = true;
                }
            } else {
                models_error = format!("/v1/models HTTP {code}");
            }
        }
        if !models_ok {
            // Cloud providers often expose no /v1/models. With a static
            // catalog the node still counts as up while its host answers TCP;
            // without one there is nothing to route to.
            if ids.is_empty() {
                anyhow::bail!("{models_error}");
            }
            if !tcp_reachable(&backend.base_url).await {
                anyhow::bail!("{models_error}; host does not answer");
            }
        }
        ids.sort();
        ids.dedup();
        if ids.is_empty() {
            anyhow::bail!("model not loaded");
        }
        // Engines such as MTPLX expose their real concurrency in a JSON
        // /health (`scheduler.config.max_active_requests`). Plain vLLM's
        // /health is empty; its KV concurrency in /metrics is the fallback.
        let mut health_capacity = None;
        if backend.kind == "vllm" {
            if let Ok((code, _, body)) = self.fetch_bytes(backend, "/health", 2.0).await {
                if (200..300).contains(&code) {
                    if let Ok(value) = serde_json::from_slice::<Value>(&body) {
                        health_capacity = engine_capacity_from_health(&value);
                    }
                }
            }
        }
        // /metrics is optional: LM Studio, MLX-VLM and plain OpenAI servers
        // often have none, and the gate still works from proxy reservations.
        let mut text = String::new();
        let mut metrics_available = false;
        // MTPLX answers /metrics with a large JSON document (no Prometheus
        // series at all): pulling it at the poll rate is hundreds of kilobytes
        // a second for nothing. Remember such a backend and stop asking.
        let json_metrics = {
            let known = self.metrics_json.read().unwrap_or_else(|p| p.into_inner());
            known.contains(&backend.name)
        };
        if !json_metrics {
            if let Ok((code, _, body)) = self.fetch_bytes(backend, "/metrics", 5.0).await {
                if (200..300).contains(&code) {
                    if let Ok(s) = String::from_utf8(body.to_vec()) {
                        if s.contains("vllm:")
                            || s.contains("lmstudio:")
                            || s.contains("infernix_")
                            || s.contains("tensorfold:")
                        {
                            text = s;
                            metrics_available = true;
                        } else if s.trim_start().starts_with('{') {
                            let mut known =
                                self.metrics_json.write().unwrap_or_else(|p| p.into_inner());
                            if known.insert(backend.name.clone()) {
                                eprintln!(
                                    "[balancer] {}: /metrics is JSON, not Prometheus — engine \
                                     metrics off (kv unknown, rate from the proxy live rows)",
                                    backend.name
                                );
                            }
                        }
                    }
                }
            }
        }
        // vLLM exposes vllm:* counters; Infernix mirrors the same quantities
        // under infernix_* (running/waiting, token totals, KV pages);
        // TensorFold uses tensorfold:* (KV as a per-pool ratio, not a percent).
        let running = prom_sum(&text, "vllm:num_requests_running")
            .or_else(|| prom_sum(&text, "infernix_requests_running"))
            .or_else(|| prom_sum(&text, "tensorfold:requests_running"))
            .unwrap_or(0.0);
        let waiting = prom_sum(&text, "vllm:num_requests_waiting")
            .or_else(|| prom_sum(&text, "infernix_requests_waiting"))
            .or_else(|| prom_sum(&text, "tensorfold:requests_waiting"))
            .unwrap_or(0.0);
        let mut gen_now = prom_sum(&text, "vllm:generation_tokens_total")
            .or_else(|| prom_sum(&text, "infernix_generation_tokens_total"))
            .or_else(|| prom_sum(&text, "tensorfold:generation_tokens_total"))
            .unwrap_or(0.0);
        let prompt_now = prom_sum(&text, "vllm:prompt_tokens_total")
            .or_else(|| prom_sum(&text, "infernix_prefill_tokens_total"))
            .or_else(|| prom_sum(&text, "tensorfold:prompt_tokens_total"))
            .unwrap_or(0.0);
        let mut done = prom_sum(&text, "vllm:request_success_total")
            .or_else(|| prom_sum(&text, "infernix_requests_total"))
            .or_else(|| prom_sum(&text, "tensorfold:request_latency_seconds_count"))
            .unwrap_or(0.0);
        // Per-engine gauges: summing across data-parallel replicas turns two
        // half-full pools into a fake 0.9 and parks the gate early.
        let kv_usage = prom_max(&text, "vllm:kv_cache_usage_perc")
            .or_else(|| {
                let used = prom_sum(&text, "infernix_device_kv_used_pages")?;
                let capacity = prom_sum(&text, "infernix_device_kv_capacity_pages")?;
                // Keep the same 0..1 scale as vLLM/TensorFold. Multiplying by
                // 100 here made 0.96% look like 96% and tripped KV_FULL_USAGE.
                (capacity > 0.0).then(|| used / capacity)
            })
            .or_else(|| prom_max(&text, "tensorfold:kv_cache_usage_ratio"))
            .unwrap_or(0.0);
        let draft_tokens = prom_sum(&text, "vllm:spec_decode_num_draft_tokens_total")
            .or_else(|| prom_sum(&text, "infernix_spec_decode_draft_tokens_total"))
            .or_else(|| prom_sum(&text, "tensorfold:mtp_drafted_total"))
            .unwrap_or(0.0);
        let accepted = prom_sum(&text, "vllm:spec_decode_num_accepted_tokens_total")
            .or_else(|| prom_sum(&text, "infernix_spec_decode_accepted_tokens_total"))
            .or_else(|| prom_sum(&text, "tensorfold:mtp_accepted_total"))
            .unwrap_or(0.0);
        let pc_queries = prom_sum(&text, "vllm:prefix_cache_queries_total")
            .or_else(|| prom_sum(&text, "tensorfold:prefix_cache_queries_total"))
            .unwrap_or(0.0);
        let pc_hits = prom_sum(&text, "vllm:prefix_cache_hits_total")
            .or_else(|| prom_sum(&text, "tensorfold:prefix_cache_hits_total"))
            .unwrap_or(0.0);

        // Aggregate decode/prefill rates from the counter deltas over one poll
        // interval; the first sample after a restart has no predecessor and
        // shows 0 until the next tick. TensorFold's completion counters only
        // move at request end, so its live scheduler counter drives the
        // engine TPS. It counts speculative draft work as well, hence it is an
        // engine-throughput number; the request log uses usage/output timing
        // for the exact per-request decode rate.
        let is_tensorfold = metrics_available && text.contains("tensorfold:");
        let is_infernix = metrics_available && text.contains("infernix_");
        let mut engine_label = if is_tensorfold {
            prom_label_value(&text, "tensorfold:server_info", "version")
                .map(|v| format!("TensorFold {v}"))
                .unwrap_or_else(|| "tensorfold".to_string())
        } else if is_infernix {
            "Infernix".to_string()
        } else {
            backend.kind.clone()
        };
        let rate_gen_now = if is_tensorfold {
            prom_labeled_sum(
                &text,
                "tensorfold:scheduler_tokens_total",
                "mode=\"decode\"",
            )
            .unwrap_or(gen_now)
        } else {
            gen_now
        };
        let rate_prompt_now = if is_tensorfold {
            let mut total = 0.0;
            let mut found = false;
            for mode in ["mode=\"prefill_compute\"", "mode=\"prefill_cache\""] {
                if let Some(value) =
                    prom_labeled_sum(&text, "tensorfold:scheduler_tokens_total", mode)
                {
                    total += value;
                    found = true;
                }
            }
            if found {
                total
            } else {
                prompt_now
            }
        } else {
            prompt_now
        };
        let now = Instant::now();
        let (tok_s, prefill_tok_s) = {
            let mut rates = self.vllm_rate.write().await;
            let prev = rates.get(&backend.name).copied().unwrap_or_default();
            let raw = match prev.at {
                Some(at) => {
                    let dt = now.duration_since(at).as_secs_f64();
                    if dt >= 0.5 {
                        (
                            (rate_gen_now - prev.gen).max(0.0) / dt,
                            (rate_prompt_now - prev.prompt).max(0.0) / dt,
                        )
                    } else {
                        (0.0, 0.0)
                    }
                }
                None => (0.0, 0.0),
            };
            // Sparse engine counters can update every 2 s; a 1 s poll would
            // otherwise alternate between 0 and a doubled burst. A short EMA
            // keeps the displayed rate readable while still falling to zero
            // as soon as the engine goes idle.
            let smoothed = if running > 0.5 {
                (
                    0.5 * raw.0 + 0.5 * prev.tok_s,
                    0.5 * raw.1 + 0.5 * prev.prefill_tok_s,
                )
            } else {
                (0.0, 0.0)
            };
            rates.insert(
                backend.name.clone(),
                RateSample {
                    gen: rate_gen_now,
                    prompt: rate_prompt_now,
                    at: Some(now),
                    tok_s: smoothed.0,
                    prefill_tok_s: smoothed.1,
                },
            );
            smoothed
        };

        // Optional hardware telemetry (vllm engines expose none themselves).
        // Its sidecar can see the real process args and publish the exact
        // engine slot count (`engine_slots`, e.g. vLLM --max-num-seqs).
        let mut hardware = None;
        if let Some(url) = backend.hw_url.as_deref() {
            let mut request = self.client.get(url).timeout(Duration::from_millis(1500));
            if let Some(token) = backend.telemetry_token.as_deref() {
                request = request.bearer_auth(token);
            }
            if let Ok(resp) = request.send().await {
                hardware = resp.json::<Value>().await.ok();
            }
        }
        // Live capacity: exact sidecar value > engine /health > vLLM KV
        // concurrency > the config's `engine_slots` pin > conservative 1 for
        // telemetry-less/cloud endpoints (muse answers `/health` with bare
        // `{"status":"ok"}` and has no `/metrics`, so it needs the pin).
        let capacity = openai_slot_capacity(
            backend.engine_slots,
            hardware.as_ref(),
            health_capacity,
            &text,
        );
        let running_u = running.ceil().max(0.0) as u32;
        let busy_slots = running_u.min(capacity);
        // Without per-request telemetry, the slot state follows the aggregate
        // direction of the last interval: generating while tokens are being
        // produced, reading while only prompt tokens move. The old always-
        // "decoding" label showed idle-prefill engines as decoding 0 t/s.
        let slot_state = if tok_s > 0.5 {
            "decoding"
        } else if running_u > 0 {
            // A fresh request with no decode delta yet is prefill/reading, not
            // decoding at 0 tok/s; the previous fallback mislabelled it.
            "reading"
        } else {
            "idle"
        };
        let per_slot_tps = (busy_slots > 0 && tok_s > 0.0).then_some(tok_s / busy_slots as f64);
        let slot_objs: Vec<Value> = (0..busy_slots)
            .map(|i| {
                json!({
                    "slot": i,
                    "state": slot_state,
                    "tok_s": per_slot_tps,
                    "approximate": true,
                    "held_tokens": 0
                })
            })
            .collect();
        // The hardware sidecar also names the real engine (MTPLX on the Mac);
        // the OpenAI-compatible backend itself is just "vllm". Prefer the
        // specific name so the Models/Engines cards do not mislabel it.
        if engine_label == backend.kind {
            if let Some(name) = hardware
                .as_ref()
                .and_then(|hw| hw.get("engine"))
                .and_then(Value::as_str)
            {
                engine_label = name.to_string();
            }
        }
        // Optional sidecar with engine-log request records (cached tokens,
        // engine-side TTFT/decode/finish) for engines that expose none over
        // their OpenAI API. A bare array is the original shape; an object may
        // also carry cumulative counts for engines without a metrics
        // endpoint (oMLX), so the dashboard's "done" does not stay at zero.
        let mut engine_requests = None;
        let mut engine_totals: Option<(f64, f64)> = None;
        if let Some(url) = backend.requests_url.as_deref() {
            let mut request = self.client.get(url).timeout(Duration::from_millis(800));
            if let Some(token) = backend.telemetry_token.as_deref() {
                request = request.bearer_auth(token);
            }
            if let Ok(resp) = request.send().await {
                if let Ok(value) = resp.json::<Value>().await {
                    let (items, totals) = parse_sidecar_payload(value);
                    engine_requests = items;
                    engine_totals = totals;
                }
            }
        }
        if let Some((calls, out)) = engine_totals {
            // Only fill what the engine could not report itself.
            done = done.max(calls);
            gen_now = gen_now.max(out);
        }
        let live_requests = self.live_store.snapshot(&backend.name);
        // An engine without Prometheus (MTPLX) reports no throughput and no
        // running count: the proxy's own rows are then the only source.
        let live_rows = live_requests.len() as u32;
        let proxy_tok_s: f64 = live_requests
            .iter()
            .filter_map(|row| row.get("tok_s").and_then(Value::as_f64))
            .sum();
        let shown_tok_s = if tok_s > 0.0 { tok_s } else { proxy_tok_s };
        let shown_running = running_u.max(live_rows);
        let mut detail = json!({
            "live": {
                "state": if running_u > 0 { if slot_state == "reading" { "reading" } else { "generating" } } else { "idle" },
                "queued": 0,
                "running": shown_running,
                "waiting": waiting.ceil().max(0.0) as u32,
                "parallel": capacity,
                "outside_slots": shown_running.saturating_sub(capacity),
                "tok_s": shown_tok_s,
                "prefill_tok_s_mean": prefill_tok_s,
                "slots": slot_objs,
                "requests": live_requests
            },
            "totals": { "requests": done, "output_tokens": gen_now },
            "vllm_model_ids": ids.clone(),
            "vllm": {
                "metrics_available": metrics_available,
                "kv_cache_usage": if metrics_available { json!(kv_usage) } else { Value::Null },
                "spec_draft_tokens": draft_tokens,
                "spec_accepted_tokens": accepted,
                "prefix_cache_queries": pc_queries,
                "prefix_cache_hits": pc_hits
            }
        });
        if let Some(reqs) = engine_requests {
            if let Some(map) = detail.as_object_mut() {
                map.insert("requests".to_string(), Value::Array(reqs));
                map.insert("request_hit_kind".to_string(), json!("prefix"));
            }
        }
        if let Some(hw) = hardware {
            if let Some(map) = detail.as_object_mut() {
                map.insert("hardware".to_string(), hw);
            }
        }
        Ok(Polled {
            busy: running_u,
            // The engine-reported capacity; running above it is the real
            // over-admitted state the sticky rebalancer must detect.
            requested: capacity,
            queued: 0,
            waiting: waiting.ceil().max(0.0) as u32,
            outside: running_u.saturating_sub(capacity),
            busy_slots,
            model: Some(ids[0].clone()),
            engine: Some(engine_label),
            max_context: backend
                .max_context_override
                .filter(|v| *v > 0)
                .unwrap_or(reported_context),
            models: ids.clone(),
            detail: Some(detail),
        })
    }
}
