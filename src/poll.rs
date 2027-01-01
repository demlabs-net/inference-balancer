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
        // Same last-resort pin as the OpenAI path: a Strata-family engine that
        // reports no concurrency anywhere still gets the operator's number.
        if requested == 0 {
            requested = backend.engine_slots.unwrap_or(0);
        }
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
}

impl Balancer {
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
}
