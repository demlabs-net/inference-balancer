//! Engine polling: capacity, load and model discovery.

use super::*;

impl Balancer {
    // ── load polling ─────────────────────────────────────────────────────
    /// One task per backend *name*: every tick it reads the current backend
    /// definition, so a store change (endpoint, slots, key, context) applies
    /// on the next poll without a restart. A name that disappears ends its
    /// task; `sync_pollers` starts tasks for names that appear.
    pub(crate) fn spawn_pollers(self: &Arc<Self>) {
        self.sync_pollers();
    }

    pub(crate) fn sync_pollers(self: &Arc<Self>) {
        let names: HashSet<String> = self.backends().iter().map(|b| b.name.clone()).collect();
        {
            let mut tasks = self.poller_tasks.lock().unwrap_or_else(|p| p.into_inner());
            tasks.retain(|name, handle| {
                if names.contains(name) {
                    true
                } else {
                    handle.abort();
                    false
                }
            });
        }
        for name in names {
            let already = self
                .poller_tasks
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .contains_key(&name);
            if already {
                continue;
            }
            let balancer = Arc::clone(self);
            let task_name = name.clone();
            let handle = tokio::spawn(async move {
                // The node may disappear from the config while we sleep; the
                // missing backend is the natural loop exit.
                while let Some(backend) = balancer.backend(&task_name) {
                    let interval = Duration::from_secs_f64(balancer.hot().poll_interval_s.max(0.2));
                    let result = match backend.protocol() {
                        Protocol::Strata => balancer.poll_once(&backend).await,
                        Protocol::OpenAi => balancer.poll_openai(&backend).await,
                    };
                    // Keep the write lock inside this block: holding it across
                    // the sleep below would stall every routing decision.
                    let mut capacity_changed = false;
                    {
                        let mut states = balancer.states.write().await;
                        let state = states.entry(task_name.clone()).or_default();
                        match result {
                            Ok(polled) => {
                                let metrics_ok = polled.detail.is_some();
                                let old_up = state.up;
                                let old_requested = state.requested;
                                state.up = true;
                                state.serving = polled.busy;
                                state.requested = polled.requested.max(1);
                                state.free = state.requested.saturating_sub(polled.busy);
                                capacity_changed = !old_up || state.requested != old_requested;
                                if metrics_ok {
                                    state.queued = polled.queued;
                                    state.waiting = polled.waiting;
                                    state.outside = polled.outside;
                                    state.busy_slots = polled.busy_slots;
                                }
                                state.model = polled.model;
                                state.engine = polled.engine;
                                state.max_context = polled.max_context;
                                if !polled.models.is_empty() {
                                    state.models = polled.models;
                                }
                                if let Some(detail) = polled.detail {
                                    state.detail = Arc::new(detail);
                                }
                                state.error = None;
                                state.checked_at = Some(Instant::now());
                                // Do NOT clear down_until here: a status probe
                                // that succeeds one second after a failed
                                // request would defeat the cooldown. `usable`
                                // lets the backend back in when it expires.
                            }
                            Err(err) => {
                                state.up = false;
                                state.error = Some(format!("{err:#}").chars().take(160).collect());
                                // Keep checked_at at the last SUCCESSFUL poll: the dashboard shows
                                // this as "stale Ns", and refreshing it on every failure would claim
                                // the stale metrics were just checked.
                            }
                        }
                    }
                    if capacity_changed {
                        // Capacity discovery changed the gate; wake queued
                        // requests instead of waiting out the poll timer.
                        balancer.slot_freed.notify_waiters();
                    }
                    tokio::time::sleep(interval).await;
                }
            });
            self.poller_tasks
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(name, handle);
        }
    }
}

impl Balancer {
    /// One GET over the backend's transport (TCP or Unix socket), with the
    /// backend's own API key. Used by the pollers and the admin probe; the
    /// streaming proxy path has its own copy in `forward_inner`.
    pub(crate) async fn fetch_bytes(
        &self,
        backend: &Backend,
        path: &str,
        timeout_s: f64,
    ) -> anyhow::Result<(u16, HeaderMap, Bytes)> {
        let dur = Duration::from_secs_f64(timeout_s);
        if let Some(sock) = backend.unix_path() {
            let client = self.unix_client_for(sock);
            let uri = UnixUri::new(sock, path);
            let mut builder = hyper::Request::builder()
                .method(hyper::Method::GET)
                .uri(uri);
            if let Some(key) = &backend.api_key {
                builder = builder.header(hyper::header::AUTHORIZATION, format!("Bearer {key}"));
            }
            let request = builder.body(Full::new(Bytes::new()))?;
            let response = timeout(dur, client.request(request)).await??;
            let status = response.status().as_u16();
            let headers = response.headers().clone();
            let body = timeout(dur, response.into_body().collect())
                .await??
                .to_bytes();
            return Ok((status, headers, body));
        }
        let mut request = self
            .client
            .get(format!("{}{}", backend.http_base(), path))
            .timeout(dur);
        if let Some(key) = &backend.api_key {
            request = request.bearer_auth(key);
        }
        let response = request.send().await?;
        let status = response.status().as_u16();
        let headers = response.headers().clone();
        let body = response.bytes().await?;
        Ok((status, headers, body))
    }

    async fn poll_once(&self, backend: &Backend) -> anyhow::Result<Polled> {
        // 5 s, not 2: a busy engine can be slow to answer while a huge prompt
        // is being read; a short timeout marks a healthy backend down.
        let (status_code, _, body) = self.fetch_bytes(backend, "/v1/status", 5.0).await?;
        if !(200..300).contains(&status_code) {
            anyhow::bail!("/v1/status HTTP {status_code}");
        }
        let status: Value = serde_json::from_slice(&body)?;
        let concurrency = status.get("concurrency").cloned().unwrap_or(Value::Null);
        if status.get("loaded").and_then(Value::as_bool) == Some(false) {
            // The serve process is up but the model is still loading (a
            // restart): route around it instead of collecting 503s.
            anyhow::bail!("model not loaded");
        }
        // What this backend serves: a cluster with two models must not send a
        // request for a model another backend holds.
        let mut models = Vec::new();
        if let Ok((code, _, body)) = self.fetch_bytes(backend, "/v1/models", 3.0).await {
            if (200..300).contains(&code) {
                if let Ok(value) = serde_json::from_slice::<Value>(&body) {
                    models = model_ids(&value);
                }
            }
        }
        // `concurrency.serving` is the number of CONFIGURED slots, not the
        // requests running in them: using it made every engine look full.
        // The live counters are `activity.in_flight` and `metrics.live.running`.
        let in_flight = status
            .get("activity")
            .and_then(|a| a.get("in_flight"))
            .and_then(Value::as_u64)
            .unwrap_or(0) as u32;
        let mut requested = concurrency
            .get("requested")
            .and_then(Value::as_u64)
            .or_else(|| concurrency.get("serving").and_then(Value::as_u64))
            .filter(|v| *v > 0)
            .unwrap_or(0) as u32;
        let mut running = 0u32;
        let mut queued = 0u32;
        let mut waiting = 0u32;
        let mut outside = 0u32;
        let mut busy_slots = 0u32;
        let mut detail = None;
        if let Ok((code, _, body)) = self.fetch_bytes(backend, "/metrics", 5.0).await {
            if (200..300).contains(&code) {
                if let Ok(metrics) = serde_json::from_slice::<Value>(&body) {
                    if let Some(live) = metrics.get("live") {
                        running = live.get("running").and_then(Value::as_u64).unwrap_or(0) as u32;
                        queued = live.get("queued").and_then(Value::as_u64).unwrap_or(0) as u32;
                        waiting = live.get("waiting").and_then(Value::as_u64).unwrap_or(0) as u32;
                        outside = live
                            .get("outside_slots")
                            .and_then(Value::as_u64)
                            .unwrap_or(0) as u32;
                        if let Some(slots) = live.get("slots").and_then(Value::as_array) {
                            busy_slots = slots
                                .iter()
                                .filter(|s| s.get("state").and_then(Value::as_str) != Some("idle"))
                                .count() as u32;
                        }
                        if requested == 0 {
                            requested =
                                live.get("parallel").and_then(Value::as_u64).unwrap_or(0) as u32;
                        }
                    }
                    detail = Some(metrics);
                }
            }
        }
        // Strata exposes vLLM-compatible Prometheus series when asked for
        // text/plain (or ?format=prometheus). The JSON /metrics has no KV
        // occupancy, but vllm:kv_cache_usage_perc is the running request's
        // share of context, so scrape it and store it on the same 0..1 scale
        // the dashboard uses for vLLM.
        if let Ok((code, _, body)) = self
            .fetch_bytes(backend, "/metrics?format=prometheus", 3.0)
            .await
        {
            if (200..300).contains(&code) {
                if let Ok(text) = String::from_utf8(body.to_vec()) {
                    if let (Some(kv), Some(detail)) =
                        (prom_sum(&text, "vllm:kv_cache_usage_perc"), detail.as_mut())
                    {
                        if let Some(map) = detail.as_object_mut() {
                            if !map.contains_key("vllm") {
                                map.insert("vllm".to_string(), json!({}));
                            }
                            if let Some(vllm) = map.get_mut("vllm").and_then(Value::as_object_mut) {
                                vllm.insert("kv_cache_usage".to_string(), json!(kv));
                                vllm.insert("metrics_available".to_string(), json!(true));
                            }
                        }
                    }
                }
            }
        }
        let active = in_flight.max(running);
        if let Some(detail) = detail.as_mut() {
            if let Some(url) = backend.hw_url.as_deref() {
                let mut request = self.client.get(url).timeout(Duration::from_millis(1500));
                if let Some(token) = backend.telemetry_token.as_deref() {
                    request = request.bearer_auth(token);
                }
                if let Ok(resp) = request.send().await {
                    if let Ok(hardware) = resp.json::<Value>().await {
                        if let Some(map) = detail.as_object_mut() {
                            if let Some(existing) =
                                map.get_mut("hardware").and_then(Value::as_object_mut)
                            {
                                if let Some(fresh) = hardware.as_object() {
                                    for (key, value) in fresh {
                                        existing.insert(key.clone(), value.clone());
                                    }
                                }
                            } else {
                                map.insert("hardware".to_string(), hardware);
                            }
                        }
                    }
                }
            }
        }
        // Our own in-flight rows carry the client identity; the engine's
        // /metrics does not. Replace the engine list with ours *always* — even
        // when we have none, so a peer's traffic never draws as an anonymous
        // lane here (it has its own lane on the balancer that proxied it).
        replace_engine_live(&mut detail, self.live_store.snapshot(&backend.name));
        let reported_context = status
            .get("context")
            .and_then(|c| c.get("max_positions"))
            .and_then(Value::as_u64)
            .unwrap_or(0) as u32;
        Ok(Polled {
            busy: active,
            requested: requested.max(1),
            queued,
            waiting,
            outside,
            busy_slots,
            model: status
                .get("model")
                .and_then(Value::as_str)
                .map(str::to_string),
            engine: status
                .get("engine")
                .and_then(Value::as_str)
                .map(str::to_string),
            max_context: backend
                .max_context_override
                .filter(|v| *v > 0)
                .unwrap_or(reported_context),
            models,
            detail,
        })
    }

    /// Poll an OpenAI-compatible backend (vLLM, LM Studio, MLX-VLM, HyperQwen,
    /// any OpenAI server): `/v1/models` for liveness and, when present, the
    /// Prometheus `/metrics` for load. The running/waiting gauges and token
    /// counters are mapped onto the Strata `live` shape so selection and the
    /// dashboard need no per-engine branches.
    async fn poll_openai(&self, backend: &Backend) -> anyhow::Result<Polled> {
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
        let kv_usage = prom_sum(&text, "vllm:kv_cache_usage_perc")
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
        // concurrency > conservative 1 for telemetry-less/cloud endpoints.
        let capacity = hardware
            .as_ref()
            .and_then(engine_capacity_from_hardware)
            .or(health_capacity)
            .or_else(|| vllm_kv_capacity_from_metrics(&text))
            .unwrap_or(1)
            .max(1);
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

    // ── selection ────────────────────────────────────────────────────────
    pub(crate) async fn mark_down(&self, name: &str) {
        let mut down = self.down_until.write().await;
        down.insert(
            name.to_string(),
            Instant::now() + Duration::from_secs_f64(self.hot().down_cooldown_s),
        );
    }

    pub(crate) async fn usable(&self, states: &HashMap<String, BackendState>, name: &str) -> bool {
        let down = self.down_until.read().await;
        let cooling = down.get(name).is_some_and(|until| *until > Instant::now());
        // Draining means "no new requests": /health's `usable` flag must say
        // the same as the routing decision that also skips it.
        states.get(name).map(|s| s.up).unwrap_or(false)
            && !cooling
            && self.enabled(name)
            && !self.draining(name)
    }

    /// Per-model aggregates for the dashboard. Backends sharing a label form
    /// one block; only live (up) engines contribute TPS, slots, queue and the
    /// cache metric, so a stale down engine cannot pollute the numbers.
    pub(crate) fn model_groups(&self, snapshots: &[(String, BackendState)]) -> Vec<Value> {
        #[derive(Default)]
        struct Acc {
            label: String,
            backends: Vec<String>,
            kinds: Vec<String>,
            engines: Vec<String>,
            up: u32,
            total: u32,
            tps: f64,
            prefill: f64,
            busy: u32,
            capacity: u32,
            waiting: u32,
            outside: u32,
            solo: u32,
            served: f64,
            output_tokens: f64,
            kv: Option<f64>,
            hit_sum: f64,
            hit_weight: f64,
            hit_kind: Option<String>,
            max_context: u32,
            models: Vec<String>,
        }
        fn backend_tps(s: &BackendState) -> f64 {
            let live = s.detail.get("live");
            let live_tps = live
                .and_then(|l| l.get("tok_s"))
                .and_then(Value::as_f64)
                .unwrap_or(0.0);
            if live_tps > 0.0 {
                return live_tps;
            }
            let slot_sum = live
                .and_then(|l| l.get("slots"))
                .and_then(Value::as_array)
                .map(|slots| {
                    slots
                        .iter()
                        .filter_map(|x| x.get("tok_s").and_then(Value::as_f64))
                        .sum()
                })
                .unwrap_or(0.0);
            if slot_sum > 0.0 {
                slot_sum
            } else {
                live_tps
            }
        }
        fn backend_hit(s: &BackendState) -> Option<(f64, f64, String)> {
            if let Some(rs) = s.detail.get("requests").and_then(Value::as_array) {
                let hs: Vec<f64> = rs
                    .iter()
                    .filter_map(|r| r.get("hit_rate").and_then(Value::as_f64))
                    .take(12)
                    .collect();
                if !hs.is_empty() {
                    let kind = s
                        .detail
                        .get("request_hit_kind")
                        .and_then(Value::as_str)
                        .unwrap_or("expert");
                    return Some((
                        hs.iter().sum::<f64>() / hs.len() as f64,
                        hs.len() as f64,
                        kind.to_string(),
                    ));
                }
            }
            if let Some(v) = s.detail.get("vllm") {
                let q = v
                    .get("prefix_cache_queries")
                    .and_then(Value::as_f64)
                    .unwrap_or(0.0);
                let h = v
                    .get("prefix_cache_hits")
                    .and_then(Value::as_f64)
                    .unwrap_or(0.0);
                if q > 0.0 {
                    return Some((h / q, 1.0, "prefix".to_string()));
                }
            }
            None
        }
        let mut accs: Vec<Acc> = Vec::new();
        for (name, state) in snapshots {
            let Some(cfg) = self.backend(name) else {
                continue;
            };
            // Disabled nodes are shown as cards but contribute neither slots
            // nor live load to a model group.
            if !self.enabled(name) {
                continue;
            }
            let label = cfg
                .label
                .clone()
                .or_else(|| state.model.clone())
                .unwrap_or_else(|| name.clone());
            let idx = match accs.iter().position(|a| a.label == label) {
                Some(idx) => idx,
                None => {
                    accs.push(Acc {
                        label: label.clone(),
                        ..Acc::default()
                    });
                    accs.len() - 1
                }
            };
            let acc = &mut accs[idx];
            acc.total += 1;
            if !acc.backends.contains(name) {
                acc.backends.push(name.clone());
            }
            if !acc.kinds.contains(&cfg.kind) {
                acc.kinds.push(cfg.kind.clone());
            }
            if let Some(engine) = state.engine.as_deref() {
                if !engine.is_empty() && !acc.engines.iter().any(|e| e == engine) {
                    acc.engines.push(engine.to_string());
                }
            }
            for model in &state.models {
                if !acc.models.contains(model) {
                    acc.models.push(model.clone());
                }
            }
            acc.max_context = acc.max_context.max(state.max_context);
            // Capacity is the live slot count reported by the engine; a down
            // engine's last known capacity still describes the model's fleet.
            acc.capacity += state.requested;
            // Cumulative counters survive a temporary outage: excluding them
            // would make the dashboard's "done" count go down.
            if let Some(totals) = state.detail.get("totals") {
                acc.served += totals
                    .get("requests")
                    .and_then(Value::as_f64)
                    .unwrap_or(0.0);
                acc.output_tokens += totals
                    .get("output_tokens")
                    .and_then(Value::as_f64)
                    .unwrap_or(0.0);
            }
            if !state.up {
                continue;
            }
            acc.up += 1;
            acc.tps += backend_tps(state);
            let live = state.detail.get("live");
            let active = live
                .and_then(|l| l.get("state"))
                .and_then(Value::as_str)
                .is_some_and(|s| s == "generating" || s == "reading")
                || state.busy_slots > 0
                || state.waiting > 0
                || state.outside > 0;
            if active {
                acc.prefill += live
                    .and_then(|l| l.get("prefill_tok_s_mean"))
                    .and_then(Value::as_f64)
                    .or_else(|| {
                        state
                            .detail
                            .get("hardware")
                            .and_then(|h| h.get("prefill_tok_s_mean"))
                            .and_then(Value::as_f64)
                    })
                    .unwrap_or(0.0);
            }
            acc.busy += state.busy_slots.max(self.inflight(name));
            let running = live
                .and_then(|l| l.get("running"))
                .and_then(Value::as_u64)
                .map(|v| v as u32)
                .unwrap_or(state.serving);
            let over = running.saturating_sub(state.requested);
            let solo = state
                .outside
                .saturating_sub(over)
                .saturating_sub(state.waiting);
            acc.waiting += state.waiting;
            acc.outside += over;
            acc.solo += solo;
            if let Some(kv) = state
                .detail
                .get("vllm")
                .and_then(|v| v.get("kv_cache_usage"))
                .and_then(Value::as_f64)
            {
                acc.kv = Some(acc.kv.map_or(kv, |cur| cur.max(kv)));
            }
            if let Some((value, weight, kind)) = backend_hit(state) {
                acc.hit_sum += value * weight;
                acc.hit_weight += weight;
                match acc.hit_kind.as_deref() {
                    None => acc.hit_kind = Some(kind.to_string()),
                    Some(existing) if existing == kind => {}
                    Some(_) => acc.hit_kind = Some("mixed".to_string()),
                }
            }
        }
        // A disabled node's slots are gone, but its completed requests are
        // history: fold them into the model group if an active node still
        // keeps that group on the dashboard, so the "done" counter never
        // jumps backwards when a node is switched off.
        for (name, state) in snapshots {
            if self.enabled(name) {
                continue;
            }
            let Some(cfg) = self.backend(name) else {
                continue;
            };
            let label = cfg
                .label
                .clone()
                .or_else(|| state.model.clone())
                .unwrap_or_else(|| name.clone());
            let Some(acc) = accs.iter_mut().find(|a| a.label == label) else {
                continue;
            };
            if let Some(totals) = state.detail.get("totals") {
                acc.served += totals
                    .get("requests")
                    .and_then(Value::as_f64)
                    .unwrap_or(0.0);
                acc.output_tokens += totals
                    .get("output_tokens")
                    .and_then(Value::as_f64)
                    .unwrap_or(0.0);
            }
        }
        // The gate's queue is per model too: a request waiting for a slot has
        // a model but no backend yet, so the backend scan above cannot count
        // it. Without this the Models "queue" column read 0 while the Queue
        // widget and the banner showed requests waiting for that model.
        if let Ok(pending) = self.pending.lock() {
            for request in pending.values() {
                let Some(model) = request.model.as_deref() else {
                    continue;
                };
                if model.is_empty() {
                    continue;
                }
                if let Some(acc) = accs
                    .iter_mut()
                    .find(|acc| acc.label == model || acc.models.iter().any(|known| known == model))
                {
                    acc.waiting += 1;
                }
            }
        }
        accs.into_iter()
            .map(|a| {
                json!({
                    "label": a.label,
                    "backends": a.backends,
                    "kind": if a.kinds.len() == 1 { a.kinds[0].clone() } else { "mixed".to_string() },
                    "kinds": a.kinds,
                    "engines": a.engines,
                    "up": a.up,
                    "total": a.total,
                    "tps": a.tps,
                    "prefill": a.prefill,
                    "busy": a.busy,
                    "capacity": a.capacity,
                    "waiting": a.waiting,
                    "outside": a.outside,
                    "solo": a.solo,
                    "served": a.served,
                    "output_tokens": a.output_tokens,
                    "kv": a.kv,
                    "hit": match a.hit_kind.as_deref() {
                        Some(kind) if a.hit_weight > 0.0 => json!({
                            "kind": kind,
                            "value": a.hit_sum / a.hit_weight,
                            "samples": a.hit_weight.round() as u64,
                        }),
                        _ => Value::Null,
                    },
                    "max_context": a.max_context,
                    "models": a.models,
                })
            })
            .collect()
    }
}
