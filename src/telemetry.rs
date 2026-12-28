//! Per-request telemetry: SSE/JSON usage parsing and the request log.

use super::*;

/// What the proxy can learn from an OpenAI response without buffering it:
/// SSE deltas are counted as they pass through, `usage` and `finish_reason`
/// are read when the engine emits them. Per-request timing is measured at the
/// proxy, so it includes queue time but keeps the engine's true finish reason.
#[derive(Default)]
pub(crate) struct RequestTelemetry {
    first_token: Option<Instant>,
    last_token: Option<Instant>,
    chunks: u64,
    output_chars: usize,
    prompt_tokens: Option<u64>,
    output_tokens: Option<u64>,
    /// Prompt tokens served from the engine's prefix cache (vLLM/OpenAI
    /// `prompt_tokens_details.cached_tokens`, Anthropic
    /// `cache_read_input_tokens`). A subset of `prompt_tokens`, kept apart
    /// because cached tokens are billed differently.
    cached_tokens: Option<u64>,
    /// Output tokens the engine spent thinking (`completion_tokens_details.
    /// reasoning_tokens`); a subset of `output_tokens`.
    reasoning_tokens: Option<u64>,
    finish: Option<String>,
    sse: bool,
    sse_buf: String,
    json_buf: Vec<u8>,
    pub(crate) live: Option<Arc<LiveRequest>>,
}

impl RequestTelemetry {
    pub(crate) fn new(content_type: &str) -> Self {
        Self {
            sse: content_type.contains("text/event-stream"),
            ..Self::default()
        }
    }

    pub(crate) fn observe(&mut self, chunk: &[u8]) {
        if !self.sse
            && (chunk.starts_with(b"data:") || chunk.windows(6).any(|window| window == b"\ndata:"))
        {
            self.sse = true;
            self.json_buf.clear();
        }
        if self.sse {
            self.sse_buf.push_str(&String::from_utf8_lossy(chunk));
            self.process_sse_lines();
        } else if self.json_buf.len() < 8 * 1024 * 1024 {
            self.json_buf.extend_from_slice(chunk);
        }
    }

    fn process_sse_lines(&mut self) {
        while let Some(pos) = self.sse_buf.find('\n') {
            let line = self.sse_buf[..pos].trim_end_matches('\r').to_string();
            self.sse_buf.drain(..=pos);
            if let Some(data) = line.strip_prefix("data:") {
                self.observe_json(data.trim());
            }
        }
    }

    fn observe_json(&mut self, text: &str) {
        if text.is_empty() || text == "[DONE]" {
            return;
        }
        if let Ok(value) = serde_json::from_str::<Value>(text) {
            self.observe_value(&value);
        }
    }

    fn observe_value(&mut self, value: &Value) {
        // Anthropic puts the first usage block inside `message_start.message`.
        let usage_block = value
            .get("usage")
            .or_else(|| value.get("message").and_then(|m| m.get("usage")));
        if let Some(usage) = usage_block {
            // OpenAI says prompt/completion, Anthropic (/v1/messages) says
            // input/output. Without the second pair the whole Claude-style
            // path logged an estimate and no output at all.
            // A zero here means "not reported" (the Anthropic shim sends
            // input_tokens: 0), and taking it literally would replace the
            // prompt estimate with a fake 0.
            if let Some(n) = usage
                .get("prompt_tokens")
                .or_else(|| usage.get("input_tokens"))
                .and_then(Value::as_u64)
                .filter(|n| *n > 0)
            {
                self.prompt_tokens = Some(n);
            }
            if let Some(n) = usage
                .get("completion_tokens")
                .or_else(|| usage.get("output_tokens"))
                .and_then(Value::as_u64)
                .filter(|n| *n > 0)
            {
                self.output_tokens = Some(n);
                if let Some(live) = &self.live {
                    live.set_usage(n);
                }
            }
            // Details the price model cares about: cache hits inside the
            // prompt (vLLM/OpenAI `prompt_tokens_details.cached_tokens`,
            // Anthropic `cache_read_input_tokens`) and thinking tokens the
            // engine charged as output (`completion_tokens_details.
            // reasoning_tokens`). Zero is a real value here — an engine that
            // reports the field says "nothing was cached".
            if let Some(n) = usage
                .get("prompt_tokens_details")
                .and_then(|d| d.get("cached_tokens"))
                .or_else(|| usage.get("cache_read_input_tokens"))
                .and_then(Value::as_u64)
            {
                self.cached_tokens = Some(n);
            }
            if let Some(n) = usage
                .get("completion_tokens_details")
                .and_then(|d| d.get("reasoning_tokens"))
                .and_then(Value::as_u64)
            {
                self.reasoning_tokens = Some(n);
            }
        }
        // Anthropic finish: `stop_reason` at the top level or inside `delta`.
        if let Some(reason) = value
            .get("stop_reason")
            .or_else(|| value.get("delta").and_then(|d| d.get("stop_reason")))
            .and_then(Value::as_str)
        {
            if !reason.is_empty() {
                self.finish = Some(reason.to_string());
            }
        }
        // Anthropic text: content blocks (non-stream) or `delta.text` (stream).
        let mut anthropic_text = Vec::new();
        if let Some(blocks) = value.get("content").and_then(Value::as_array) {
            for block in blocks {
                if let Some(text) = block.get("text").and_then(Value::as_str) {
                    anthropic_text.push(text);
                }
            }
        }
        if let Some(text) = value
            .get("delta")
            .and_then(|d| d.get("text"))
            .and_then(Value::as_str)
        {
            anthropic_text.push(text);
        }
        if !anthropic_text.is_empty() {
            let mut chars = 0usize;
            for text in anthropic_text {
                chars += text.chars().count();
            }
            if chars > 0 {
                self.output_chars += chars;
                let now = Instant::now();
                self.first_token.get_or_insert(now);
                self.last_token = Some(now);
                self.chunks += 1;
                if let Some(live) = &self.live {
                    live.touch(chars);
                }
            }
        }
        let Some(choices) = value.get("choices").and_then(Value::as_array) else {
            return;
        };
        for choice in choices {
            if let Some(reason) = choice.get("finish_reason").and_then(Value::as_str) {
                if !reason.is_empty() {
                    self.finish = Some(reason.to_string());
                }
            }
            let Some(delta) = choice.get("delta").or_else(|| choice.get("message")) else {
                continue;
            };
            let mut emitted = false;
            let mut emitted_chars = 0usize;
            for key in ["content", "reasoning_content", "reasoning"] {
                if let Some(text) = delta.get(key).and_then(Value::as_str) {
                    let chars = text.chars().count();
                    self.output_chars += chars;
                    emitted_chars += chars;
                    emitted |= !text.is_empty();
                }
            }
            if emitted {
                let now = Instant::now();
                self.first_token.get_or_insert(now);
                self.last_token = Some(now);
                self.chunks += 1;
                if let Some(live) = &self.live {
                    live.touch(emitted_chars);
                }
            }
        }
    }

    pub(crate) fn summary(&mut self, started: Instant, prompt_est: Option<u32>) -> Value {
        if !self.sse && !self.json_buf.is_empty() {
            if let Ok(value) = serde_json::from_slice::<Value>(&self.json_buf) {
                self.observe_value(&value);
            }
        }
        if self.sse {
            self.process_sse_lines();
            let tail = self.sse_buf.trim().to_string();
            if let Some(data) = tail.strip_prefix("data:") {
                self.observe_json(data.trim());
            }
        }
        let estimated = self.output_tokens.is_none();
        let prompt_estimated = self.prompt_tokens.is_none() && prompt_est.is_some();
        // Streams without a usage chunk: one SSE event is often a whole
        // sentence (shims, MTPLX), so the chunk count alone undercounts hard.
        // Take the better of events and the chars/4 floor, like LiveRequest.
        let output_tokens = self
            .output_tokens
            .or_else(|| match (self.chunks, self.output_chars) {
                (0, 0) => None,
                (chunks, chars) => Some(chunks.max((chars / 4) as u64).max(1)),
            });
        let prompt_tokens = self.prompt_tokens.or(prompt_est.map(u64::from));
        let ttft_s = self
            .first_token
            .map(|at| at.saturating_duration_since(started).as_secs_f64());
        let decode_tok_s = match (output_tokens, self.first_token, self.last_token) {
            (Some(tokens), Some(first), Some(last)) if last > first && tokens > 1 => {
                let seconds = last.saturating_duration_since(first).as_secs_f64();
                (seconds > 0.0).then_some((tokens - 1) as f64 / seconds)
            }
            _ => None,
        };
        json!({
            "prompt_tokens": prompt_tokens,
            "output_tokens": output_tokens,
            "cached_tokens": self.cached_tokens,
            "reasoning_tokens": self.reasoning_tokens,
            "decode_tok_s": decode_tok_s,
            "ttft_s": ttft_s,
            "finish": self.finish,
            "tokens_estimated": estimated,
            "prompt_estimated": prompt_estimated,
        })
    }
}

/// One line per finished request (or client disconnect), with the real total
/// time: logging at header time made queued requests look fast.
pub(crate) struct LogGuard {
    pub(crate) name: String,
    pub(crate) path: String,
    pub(crate) status: u16,
    pub(crate) model: Option<String>,
    pub(crate) started: Instant,
    pub(crate) prompt_est: Option<u32>,
    pub(crate) telemetry: RequestTelemetry,
    pub(crate) identity: RequestIdentity,
    pub(crate) usage: Option<UsageSink>,
    pub(crate) _live: Option<LiveHandle>,
    pub(crate) recent: Arc<Mutex<VecDeque<Value>>>,
}

pub(crate) fn unix_now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

/// Newest-first, bounded in-memory log for the dashboard. Called from the response-body guard and
/// from the all-backends-failed path (where there is no response body to guard).
pub(crate) fn push_recent(
    recent: &Arc<Mutex<VecDeque<Value>>>,
    backend: &str,
    path: &str,
    status: u16,
    ms: u64,
    model: Option<&str>,
) {
    push_recent_with(recent, backend, path, status, ms, model, Value::Null);
}

pub(crate) fn push_recent_with(
    recent: &Arc<Mutex<VecDeque<Value>>>,
    backend: &str,
    path: &str,
    status: u16,
    ms: u64,
    model: Option<&str>,
    extra: Value,
) {
    // Health probes and discovery polls are not traffic worth a dashboard row;
    // they used to fill the balancer log with the same /metrics line every 2 s.
    let clean = path.split('?').next().unwrap_or(path);
    if matches!(
        clean,
        "/metrics"
            | "/v1/metrics"
            | "/v1/status"
            | "/v1/models"
            | "/health"
            | "/healthz"
            | "/api/dashboard"
            | "/dashboard"
            | "/favicon.ico"
    ) {
        return;
    }
    let Ok(mut queue) = recent.lock() else { return };
    let mut entry = json!({
        "at": unix_now(),
        "backend": backend,
        "path": path,
        "status": status,
        "ms": ms,
        "model": model,
    });
    if let (Some(target), Some(source)) = (entry.as_object_mut(), extra.as_object()) {
        for (key, value) in source {
            target.insert(key.clone(), value.clone());
        }
    }
    queue.push_front(entry);
    while queue.len() > 200 {
        queue.pop_back();
    }
}

impl Drop for LogGuard {
    fn drop(&mut self) {
        let ms = self.started.elapsed().as_millis() as u64;
        println!(
            "[balancer] {} {} HTTP {} total={}ms",
            self.name, self.path, self.status, ms
        );
        let mut telemetry = self.telemetry.summary(self.started, self.prompt_est);
        // Engines that stream without a final `usage` chunk leave the output
        // count at zero: fall back to what the proxy actually saw, otherwise
        // the request log shows nothing and the token quota undercounts.
        let missing_output = telemetry
            .get("output_tokens")
            .and_then(Value::as_u64)
            .unwrap_or(0)
            == 0;
        if missing_output {
            if let Some(handle) = self._live.as_ref() {
                let observed = handle
                    .request
                    .snapshot()
                    .get("generated")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                if observed > 0 {
                    if let Some(object) = telemetry.as_object_mut() {
                        object.insert("output_tokens".to_string(), json!(observed));
                        object.insert("tokens_approx".to_string(), json!(true));
                    }
                }
            }
        }
        if let Some(object) = telemetry.as_object_mut() {
            if let Some(identity) = self.identity.to_json().as_object() {
                for (key, value) in identity {
                    object.insert(key.clone(), value.clone());
                }
            }
        }
        if let Some(usage) = &self.usage {
            let prompt = telemetry
                .get("prompt_tokens")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let completion = telemetry
                .get("output_tokens")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let cached = telemetry
                .get("cached_tokens")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let reasoning = telemetry
                .get("reasoning_tokens")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            usage.record(prompt, completion, cached, reasoning, self.model.as_deref());
        }
        push_recent_with(
            &self.recent,
            &self.name,
            &self.path,
            self.status,
            ms,
            self.model.as_deref(),
            telemetry,
        );
    }
}

/// Replace the engine's own in-flight rows with the ones this balancer proxied
/// and return how many engine-native rows stayed unaccounted for.
///
/// An engine also sees requests the balancer never proxied — a peer balancer's
/// traffic, or a client calling the engine directly. The engine's rows carry no
/// client, so drawing them in Routing produced "anonymous" lanes; the count is
/// kept in `engine_only` so a genuine bypass is still visible as a number.
pub(crate) fn replace_engine_live(detail: &mut Option<Value>, live_rows: Vec<Value>) -> u64 {
    let Some(detail) = detail.as_mut() else {
        return 0;
    };
    let ours = live_rows.len() as u64;
    let Some(map) = detail.as_object_mut() else {
        return 0;
    };
    let engine_native = map
        .get("live")
        .and_then(|live| live.get("requests"))
        .and_then(Value::as_array)
        .map(|rows| rows.len() as u64)
        .unwrap_or(0);
    let unaccounted = engine_native.saturating_sub(ours);
    match map.get_mut("live").and_then(Value::as_object_mut) {
        Some(live) => {
            live.insert("requests".to_string(), Value::Array(live_rows));
            live.insert("engine_only".to_string(), json!(unaccounted));
        }
        None => {
            map.insert(
                "live".to_string(),
                json!({"requests": Value::Array(live_rows), "engine_only": 0}),
            );
        }
    }
    unaccounted
}
