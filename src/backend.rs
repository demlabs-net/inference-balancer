//! Engine definitions and the telemetry parsers that read what an engine reports.

use super::*;

#[derive(Debug, Clone, Default)]
pub(crate) struct BackendState {
    pub(crate) up: bool,
    pub(crate) free: u32,
    pub(crate) queued: u32,
    pub(crate) waiting: u32,
    pub(crate) outside: u32,
    pub(crate) busy_slots: u32,
    pub(crate) serving: u32,
    pub(crate) requested: u32,
    pub(crate) error: Option<String>,
    pub(crate) checked_at: Option<Instant>,
    pub(crate) last_used: Option<Instant>,
    pub(crate) model: Option<String>,
    pub(crate) engine: Option<String>,
    /// Model ids the backend advertises in `/v1/models`. Empty until the first
    /// successful poll; a request is restricted to backends whose list contains
    /// its `model` (an empty list means "unknown" and stays permissive).
    pub(crate) models: Vec<String>,
    /// Longest request this backend can serve, from its own telemetry
    /// (`context.max_positions` for strata, `max_model_len` for vLLM).
    /// 0 = unknown, treated as unlimited. The gate must never send a
    /// conversation that does not fit: vLLM rejects it with a plain 400
    /// after the slot was already taken.
    pub(crate) max_context: u32,
    /// Full `/metrics` payload, served to the dashboard.
    pub(crate) detail: Arc<Value>,
}

/// One poll result: occupied slots (not the configured slot count), capacity,
/// queue, and the raw engine metrics for the dashboard.
pub(crate) struct Polled {
    pub(crate) busy: u32,
    pub(crate) requested: u32,
    pub(crate) queued: u32,
    pub(crate) waiting: u32,
    pub(crate) outside: u32,
    pub(crate) busy_slots: u32,
    pub(crate) model: Option<String>,
    pub(crate) engine: Option<String>,
    pub(crate) models: Vec<String>,
    pub(crate) max_context: u32,
    /// None when `/v1/status` answered but `/metrics` did not: keep the previous detail instead of
    /// replacing a usable last snapshot with Null.
    pub(crate) detail: Option<Value>,
}

impl BackendState {
    pub(crate) fn new() -> Self {
        Self {
            up: true,
            ..Default::default()
        }
    }
}

/// Which wire protocol a backend speaks. `strata` covers both the Strata
/// engine and our own Inference Server (`/v1/status` + JSON `/metrics`);
/// everything else is OpenAI-compatible (`/v1/models` + Prometheus metrics
/// when the server has them).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Protocol {
    Strata,
    OpenAi,
}

#[derive(Clone)]
pub(crate) struct Backend {
    pub(crate) name: String,
    pub(crate) order: u32,
    pub(crate) base_url: String,
    pub(crate) kind: String,
    pub(crate) hw_url: Option<String>,
    pub(crate) requests_url: Option<String>,
    pub(crate) telemetry_token: Option<String>,
    pub(crate) label: Option<String>,
    pub(crate) api_key: Option<String>,
    pub(crate) max_context_override: Option<u32>,
    pub(crate) priority: u32,
    pub(crate) unified_memory: Option<bool>,
    /// Persisted admin switch: disabled nodes are skipped by the gate.
    pub(crate) enabled: Arc<AtomicBool>,
    /// Runtime admin switch: a drained backend keeps being polled (the
    /// dashboard stays live) but the gate never admits new work to it.
    pub(crate) draining: Arc<AtomicBool>,
    /// Vision capability from the config; media requests route only here.
    pub(crate) vision: bool,
    /// Context-class caps from the config; see `BackendCfg::context_slots`.
    pub(crate) context_rules: Vec<ContextSlotRule>,
    /// A cloud provider (display grouping, no local engine).
    pub(crate) cloud: bool,
    /// Static model catalog for providers that expose none (or name models
    /// differently); always advertised in addition to the polled list.
    pub(crate) static_models: Vec<String>,
    /// Client model → upstream model, applied when the request is forwarded.
    pub(crate) model_map: HashMap<String, String>,
    /// Compute-node grouping (see `BackendCfg::compute_node`); display only.
    pub(crate) compute_node: Option<String>,
    /// Pinned capacity for telemetry-less engines (`engine_slots`); the last
    /// fallback before the conservative 1 slot.
    pub(crate) engine_slots: Option<u32>,
}

pub(crate) fn backend_from_cfg(b: &BackendCfg) -> Backend {
    Backend {
        name: b.name.clone(),
        order: b.order.unwrap_or(0),
        base_url: if b.base_url.starts_with("unix:") || b.base_url.starts_with("ipc:") {
            b.base_url.trim().to_string()
        } else {
            b.base_url.trim_end_matches('/').to_string()
        },
        kind: b.kind.clone(),
        hw_url: b.hw_url.clone(),
        requests_url: b.requests_url.clone(),
        telemetry_token: b.telemetry_token.as_deref().map(expand_env),
        label: b.label.clone(),
        api_key: b.api_key.as_deref().map(expand_env),
        max_context_override: b.max_context,
        priority: b.priority,
        unified_memory: b.unified_memory,
        enabled: Arc::new(AtomicBool::new(b.enabled)),
        draining: Arc::new(AtomicBool::new(false)),
        vision: b.vision,
        context_rules: b.context_slots.clone(),
        cloud: b.cloud || b.kind == "cloud",
        static_models: b.models.clone(),
        model_map: b.model_map.clone().unwrap_or_default(),
        compute_node: b.compute_node.clone(),
        engine_slots: b.engine_slots.filter(|v| *v > 0),
    }
}

impl Backend {
    pub(crate) fn protocol(&self) -> Protocol {
        match self.kind.as_str() {
            "strata" | "inference" => Protocol::Strata,
            _ => Protocol::OpenAi,
        }
    }
    /// `base_url` may be `unix:/run/inference.sock` (or `ipc:/...`): HTTP over
    /// a local Unix domain socket.
    pub(crate) fn unix_path(&self) -> Option<&str> {
        self.base_url
            .strip_prefix("unix:")
            .or_else(|| self.base_url.strip_prefix("ipc:"))
    }
    pub(crate) fn http_base(&self) -> &str {
        &self.base_url
    }
}

/// True when a vLLM backend's KV pool is at or above the admission threshold.
pub(crate) fn kv_full(s: &BackendState) -> bool {
    s.detail
        .get("vllm")
        .and_then(|v| v.get("kv_cache_usage"))
        .and_then(Value::as_f64)
        .is_some_and(|usage| usage >= KV_FULL_USAGE)
}

/// A telemetry sidecar answers either with a bare array of request records
/// (Spark, Zeus) or with `{"requests": [...], "totals": {...}}` for engines
/// whose own metrics endpoint is missing (oMLX). Returns the newest records
/// capped to 100 and, when the sidecar reports them, cumulative
/// (requests, output tokens) counts.
pub(crate) fn parse_sidecar_payload(value: Value) -> (Option<Vec<Value>>, Option<(f64, f64)>) {
    let records = |items: Vec<Value>| Some(items.into_iter().take(100).collect::<Vec<_>>());
    match value {
        Value::Array(items) => (records(items), None),
        Value::Object(map) => {
            let items = match map.get("requests").and_then(Value::as_array) {
                Some(list) => records(list.clone()),
                None => None,
            };
            let totals = map.get("totals").map(|t| {
                (
                    t.get("requests").and_then(Value::as_f64).unwrap_or(0.0),
                    // Strata/Infernix count `output_tokens`, the Mac MTPLX
                    // sidecar counts `completion_tokens`; both are the
                    // cumulative output total the dashboard's "done" needs.
                    t.get("output_tokens")
                        .and_then(Value::as_f64)
                        .or_else(|| t.get("completion_tokens").and_then(Value::as_f64))
                        .unwrap_or(0.0),
                )
            });
            (items, totals)
        }
        _ => (None, None),
    }
}

/// Read one quoted label from a `{k="v",...}` label block.
fn prometheus_label(labels: &str, key: &str) -> Option<String> {
    let prefix = format!("{key}=\"");
    for part in labels.split(',') {
        let part = part.trim();
        if let Some(value) = part.strip_prefix(&prefix) {
            return value.strip_suffix('"').map(str::to_string);
        }
    }
    None
}

/// Read a quoted label from the first sample of a metric family, e.g.
/// `tensorfold:server_info{...,version="1.2.2",...} 1` -> "1.2.2".
pub(crate) fn prom_label_value(text: &str, name: &str, key: &str) -> Option<String> {
    for line in text.lines() {
        if line.starts_with('#') {
            continue;
        }
        let rest = match line.strip_prefix(name) {
            Some(rest) if rest.starts_with('{') => rest,
            _ => continue,
        };
        let close = rest.rfind('}')?;
        let labels = &rest[1..close];
        if let Some(value) = prometheus_label(labels, key) {
            return Some(value);
        }
    }
    None
}

/// Number of concurrent max-length requests the vLLM KV pool can hold, as
/// published in `vllm:cache_config_info{kv_cache_max_concurrency=...}`.
/// Floored per engine sample and summed over data-parallel engines; this is
/// the live engine capacity fallback when a sidecar does not give the exact
/// `max_num_seqs`.
pub(crate) fn vllm_kv_capacity_from_metrics(text: &str) -> Option<u32> {
    let mut total = 0u32;
    let mut found = false;
    for line in text.lines() {
        if line.starts_with('#') {
            continue;
        }
        let Some(rest) = line.strip_prefix("vllm:cache_config_info") else {
            continue;
        };
        if !rest.starts_with('{') {
            continue;
        }
        let Some(close) = rest.rfind('}') else {
            continue;
        };
        let Some(raw) = prometheus_label(&rest[1..close], "kv_cache_max_concurrency") else {
            continue;
        };
        if let Ok(value) = raw.parse::<f64>() {
            if value.is_finite() && value > 0.0 {
                total = total.saturating_add(value.floor().max(1.0) as u32);
                found = true;
            }
        }
    }
    found.then_some(total.max(1))
}

fn positive_u32(value: &Value) -> Option<u32> {
    value
        .as_u64()
        .and_then(|v| u32::try_from(v).ok())
        .filter(|v| *v > 0)
}

fn value_at<'a>(root: &'a Value, path: &[&str]) -> Option<&'a Value> {
    path.iter().try_fold(root, |cur, key| cur.get(*key))
}

/// Engine-reported concurrency from an OpenAI-compatible `/health` JSON.
/// MTPLX publishes `scheduler.config.max_active_requests`; other engines may
/// expose `max_num_seqs`/`concurrency.requested`. Plain text/empty `/health`
/// (vLLM) yields None and falls through to metrics.
pub(crate) fn engine_capacity_from_health(value: &Value) -> Option<u32> {
    for path in [
        &["scheduler", "config", "max_active_requests"][..],
        &["concurrency", "requested"][..],
        &["concurrency", "serving"][..],
        &["max_num_seqs"][..],
        &["max_active_requests"][..],
        &["engine_slots"][..],
        &["slots"][..],
    ] {
        if let Some(cap) = value_at(value, path).and_then(positive_u32) {
            return Some(cap);
        }
    }
    None
}

/// Exact engine slot count from a telemetry sidecar (`/hw`), when it can see
/// the real process arguments (e.g. vLLM `--max-num-seqs`).
pub(crate) fn engine_capacity_from_hardware(value: &Value) -> Option<u32> {
    for key in [
        "engine_slots",
        "max_num_seqs",
        "max_active_requests",
        "capacity",
    ] {
        if let Some(cap) = value.get(key).and_then(positive_u32) {
            return Some(cap);
        }
    }
    None
}

/// Slot count for an OpenAI-compatible backend: exact sidecar value > engine
/// `/health` > vLLM KV concurrency > the config's `engine_slots` pin >
/// conservative 1 (telemetry-less engines, cloud points). The pin sits below
/// the live sources on purpose: an engine that starts reporting its slots
/// later (a centralized guard, a newer build) is trusted over the operator's
/// guess — the pin only rescues engines that publish nothing at all.
pub(crate) fn openai_slot_capacity(
    pinned: Option<u32>,
    hardware: Option<&Value>,
    health: Option<u32>,
    metrics_text: &str,
) -> u32 {
    hardware
        .and_then(engine_capacity_from_hardware)
        .or(health)
        .or_else(|| vllm_kv_capacity_from_metrics(metrics_text))
        .or(pinned.filter(|v| *v > 0))
        .unwrap_or(1)
        .max(1)
}

/// Sum all samples of one Prometheus metric family from the `/metrics` text.
/// Gauges like `vllm:num_requests_running{engine="0",...}` appear once per
/// label-set; counters like `..._total` also appear once per label-set, and
/// the aggregate over labels is what the balancer needs.
pub(crate) fn prom_sum(text: &str, name: &str) -> Option<f64> {
    let mut found = false;
    let mut total = 0.0f64;
    for line in text.lines() {
        if line.starts_with('#') {
            continue;
        }
        // `name` may be followed by `{labels}` or whitespace + value.
        let rest = match line.strip_prefix(name) {
            Some(rest)
                if rest.starts_with('{') || rest.starts_with(' ') || rest.starts_with('\t') =>
            {
                rest
            }
            _ => continue,
        };
        // The value is the last whitespace-separated field; labels may
        // contain spaces inside quotes, so cut at the closing brace first.
        let after_labels = match rest.rfind('}') {
            Some(idx) => &rest[idx + 1..],
            None => rest,
        };
        if let Some(value) = after_labels
            .split_whitespace()
            .next()
            .and_then(|v| v.parse::<f64>().ok())
        {
            if value.is_finite() {
                total += value;
                found = true;
            }
        }
    }
    found.then_some(total)
}

/// Largest sample of one Prometheus metric family. Used for per-pool gauges
/// such as TensorFold's `kv_cache_usage_ratio`, where summing pools would
/// report more than 100% of a single stream's cache.
pub(crate) fn prom_max(text: &str, name: &str) -> Option<f64> {
    let mut found = false;
    let mut maximum = f64::NEG_INFINITY;
    for line in text.lines() {
        if line.starts_with('#') {
            continue;
        }
        let rest = match line.strip_prefix(name) {
            Some(rest)
                if rest.starts_with('{') || rest.starts_with(' ') || rest.starts_with('\t') =>
            {
                rest
            }
            _ => continue,
        };
        let after_labels = match rest.rfind('}') {
            Some(idx) => &rest[idx + 1..],
            None => rest,
        };
        if let Some(value) = after_labels
            .split_whitespace()
            .next()
            .and_then(|v| v.parse::<f64>().ok())
        {
            if value.is_finite() {
                maximum = maximum.max(value);
                found = true;
            }
        }
    }
    found.then_some(maximum)
}

/// Sum only samples carrying one exact label, e.g.
/// `tensorfold:scheduler_tokens_total{mode="decode"}`. TensorFold updates
/// these scheduler counters while a request is running, unlike its
/// generation_tokens_total, which is bumped only when a request finishes.
pub(crate) fn prom_labeled_sum(text: &str, name: &str, label: &str) -> Option<f64> {
    let mut found = false;
    let mut total = 0.0f64;
    for line in text.lines() {
        if line.starts_with('#') {
            continue;
        }
        let rest = match line.strip_prefix(name) {
            Some(rest) if rest.starts_with('{') => rest,
            _ => continue,
        };
        let Some(close) = rest.rfind('}') else {
            continue;
        };
        let labels = &rest[1..close];
        if !labels.split(',').any(|part| part.trim() == label) {
            continue;
        }
        if let Some(value) = rest[close + 1..]
            .split_whitespace()
            .next()
            .and_then(|v| v.parse::<f64>().ok())
        {
            if value.is_finite() {
                total += value;
                found = true;
            }
        }
    }
    found.then_some(total)
}

/// Upper-bound estimate of the prompt's token count from the request body.
/// Parses the JSON so `\uXXXX`-escaped answers are counted as the characters
/// they are (a Cyrillic letter costs 6 bytes escaped but is one character),
/// then divides by 4: this tokenizer spends ~4.6 chars per token on Russian
/// and ~4 on English, so the result over-estimates slightly. A backend with
/// a 131K window is thereby skipped before a 512K dialogue can occupy its
/// slot and be rejected with 400.
pub(crate) fn est_prompt_tokens(body: &[u8]) -> u32 {
    fn content_chars(value: &Value, out: &mut usize) {
        match value {
            Value::String(s) => *out += s.chars().count(),
            Value::Array(items) => {
                for item in items {
                    content_chars(item, out);
                }
            }
            Value::Object(map) => {
                for key in ["text", "content", "arguments", "reasoning_content"] {
                    if let Some(v) = map.get(key) {
                        content_chars(v, out);
                    }
                }
            }
            _ => {}
        }
    }
    let mut chars = 0usize;
    let mut framed = 0usize;
    if let Ok(v) = serde_json::from_slice::<Value>(body) {
        if let Some(messages) = v.get("messages").and_then(Value::as_array) {
            framed = messages.len();
            for message in messages {
                if let Some(content) = message.get("content") {
                    content_chars(content, &mut chars);
                }
                if let Some(tool_calls) = message.get("tool_calls") {
                    content_chars(tool_calls, &mut chars);
                }
            }
        }
        if let Some(prompt) = v.get("prompt") {
            content_chars(prompt, &mut chars);
        }
        if let Some(tools) = v.get("tools") {
            // Tool schemas are serialized verbatim into the prompt.
            if let Ok(text) = serde_json::to_string(tools) {
                chars += text.chars().count();
            }
        }
    } else {
        chars = body.iter().filter(|b| (**b & 0xC0) != 0x80).count();
    }
    let tokens = (chars / 4) as u64 + framed as u64 * 8 + 1;
    tokens.min(u32::MAX as u64) as u32
}

/// Model ids from an OpenAI `/v1/models` payload.
pub(crate) fn model_ids(value: &Value) -> Vec<String> {
    value
        .get("data")
        .and_then(Value::as_array)
        .map(|rows| {
            rows.iter()
                .filter_map(|m| m.get("id").and_then(Value::as_str))
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

/// The `model` field of an inference request, if present.
pub(crate) fn body_model(body: &[u8]) -> Option<String> {
    serde_json::from_slice::<Value>(body)
        .ok()?
        .get("model")
        .and_then(Value::as_str)
        .filter(|m| !m.is_empty())
        .map(str::to_string)
}

/// `host:port` of an HTTP(S) URL, for the reachability probe a cloud node
/// needs when it has no `/v1/models`.
pub(crate) fn url_host_port(base_url: &str) -> Option<(String, u16)> {
    let (scheme, rest) = base_url.split_once("://")?;
    let authority = rest.split('/').next()?;
    let default_port = if scheme.eq_ignore_ascii_case("https") {
        443
    } else {
        80
    };
    match authority.rsplit_once(':') {
        Some((host, port)) if port.chars().all(|c| c.is_ascii_digit()) => {
            Some((host.to_string(), port.parse().ok()?))
        }
        _ => Some((authority.to_string(), default_port)),
    }
}

/// TCP handshake only: enough to tell "the provider is reachable" from "the
/// path or DNS is broken", without spending TLS or an API call.
pub(crate) async fn tcp_reachable(base_url: &str) -> bool {
    let Some((host, port)) = url_host_port(base_url) else {
        return false;
    };
    matches!(
        timeout(
            Duration::from_secs(3),
            tokio::net::TcpStream::connect((host.as_str(), port))
        )
        .await,
        Ok(Ok(_))
    )
}

/// Rewrite `body.model` for a backend whose `model_map` renames models. Only
/// cloud nodes carry a map, so a local engine never pays the parse.
pub(crate) fn remap_model_body(body: &[u8], map: &HashMap<String, String>) -> Option<Vec<u8>> {
    if map.is_empty() {
        return None;
    }
    let mut value: Value = serde_json::from_slice(body).ok()?;
    let current = value.get("model").and_then(Value::as_str)?;
    let mapped = map.get(current)?;
    if mapped == current {
        return None;
    }
    *value.get_mut("model")? = Value::String(mapped.clone());
    serde_json::to_vec(&value).ok()
}

/// True when the request carries images or video. Walks the content blocks of
/// `messages` (OpenAI/Anthropic chat) and `input` (Responses) looking for
/// media-typed blocks: a `type` that names image/video, or an object holding
/// the media payload keys (`image_url`, `image`, `source`, `video_url`).
pub(crate) fn body_needs_vision(body: &[u8]) -> bool {
    fn block_has_media(value: &Value) -> bool {
        match value {
            Value::Object(map) => {
                if let Some(t) = map.get("type").and_then(Value::as_str) {
                    let t = t.to_ascii_lowercase();
                    if t.contains("image") || t.contains("video") {
                        return true;
                    }
                }
                for key in ["image_url", "image", "video_url", "video", "source"] {
                    if map.contains_key(key) {
                        return true;
                    }
                }
                map.values().any(block_has_media)
            }
            Value::Array(items) => items.iter().any(block_has_media),
            _ => false,
        }
    }
    let Ok(v) = serde_json::from_slice::<Value>(body) else {
        return false;
    };
    ["messages", "input"].iter().any(|field| {
        v.get(*field)
            .and_then(Value::as_array)
            .is_some_and(|items| items.iter().any(block_has_media))
    })
}

pub(crate) fn conversation_key(headers: &HeaderMap, body: &[u8]) -> Option<String> {
    for header in STICKY_HEADERS {
        if let Some(value) = headers.get(header).and_then(|v| v.to_str().ok()) {
            if !value.is_empty() {
                return Some(format!("h:{}", &value[..value.len().min(200)]));
            }
        }
    }
    if body.is_empty() {
        return None;
    }
    let Ok(data) = serde_json::from_slice::<Value>(body) else {
        let mut hasher = Sha256::new();
        hasher.update(&body[..body.len().min(4096)]);
        return Some(format!("b:{}", &hex(&hasher.finalize())[..16]));
    };
    let mut parts: Vec<String> = vec![data
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string()];
    let empty = Vec::new();
    for message in data
        .get("messages")
        .and_then(Value::as_array)
        .unwrap_or(&empty)
        .iter()
        .take(2)
    {
        match message.get("content") {
            Some(Value::String(text)) => parts.push(text.chars().take(8000).collect()),
            Some(Value::Array(blocks)) => {
                let text: String = blocks
                    .iter()
                    .filter_map(|b| b.get("text").and_then(Value::as_str))
                    .collect::<String>()
                    .chars()
                    .take(8000)
                    .collect();
                parts.push(text);
            }
            _ => {}
        }
    }
    if parts.len() == 1 {
        return None;
    }
    let mut hasher = Sha256::new();
    hasher.update(parts.join("\u{1f}").as_bytes());
    Some(hex(&hasher.finalize())[..16].to_string())
}
