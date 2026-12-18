//! Inference Balancer: least-loaded, model-aware proxy for LLM inference
//! backends (Strata, Inference Server, vLLM, LM Studio, MLX-VLM, HyperQwen and
//! any OpenAI-compatible server), reachable over HTTP(S) or a local Unix
//! socket.
//!
//! The balancer reads each backend's own telemetry (`/v1/status` and
//! `/metrics` for Strata-style engines, `/v1/models` and Prometheus `/metrics`
//! for OpenAI-compatible ones) and sends each request only to an engine with a
//! free slot: the hard gate never over-admits a backend, so the engine cannot
//! put surplus requests into its slow inside-the-batch queue. Conversations
//! stay on their engine while it has capacity (prefix/prompt cache), and a
//! request is routed only to backends whose context window can hold it and
//! whose advertised model matches the request.
//!
//! Run: `inference-balancer --config /opt/inference-balancer/config.json`

use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering},
        Arc, Mutex, RwLock as StdRwLock,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use axum::{
    body::Body,
    extract::{DefaultBodyLimit, Query, Request, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    response::{Html, IntoResponse, Redirect, Response},
    routing::{any, get, post, put},
    Router,
};
use bytes::Bytes;
use futures_util::{Stream, StreamExt, TryStreamExt};
use http_body_util::{BodyExt, Full};
use hyper_util::client::legacy::Client as HyperClient;
use hyperlocal::{UnixClientExt, UnixConnector, Uri as UnixUri};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::{
    net::TcpListener,
    sync::{Notify, RwLock},
    time::timeout,
};

mod store;

/// A peer's /health view is trusted for this long after it was fetched.
const PEER_FRESH_S: u64 = 30;

const MAX_STICKY: usize = 4096;
const MAX_BODY_BYTES: usize = 64 * 1024 * 1024;
/// A vLLM backend is treated as full for admission once its KV pool reaches
/// this share: the scheduler would otherwise preempt running requests.
const KV_FULL_USAGE: f64 = 0.90;
/// Prune idle model-lane counters once the map reaches this many keys (the
/// anonymous per-IP keys have no other bound).
const MODEL_LANE_KEYS_MAX: usize = 4096;
/// Admin login session lifetime.
const ADMIN_SESSION_TTL: Duration = Duration::from_secs(8 * 3600);
static SESSION_SEQ: AtomicU64 = AtomicU64::new(1);
// A per-run id must not key stickiness: it changes every turn and would send
// each turn to a different engine. Only conversation-scoped headers qualify.
const STICKY_HEADERS: [&str; 3] = ["x-conversation-id", "x-session-id", "x-thread-id"];

#[derive(Debug, Clone, Deserialize, serde::Serialize)]
struct BackendCfg {
    name: String,
    base_url: String,
    /// Display order in the dashboard and the admin node list. The store
    /// seeds it from the file order; edits keep it stable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    order: Option<u32>,
    /// `strata` (default) reads `/v1/status` + `/metrics` (JSON). `vllm` reads
    /// `/v1/models` + the Prometheus `/metrics`: running/waiting gauges are
    /// mapped onto the Strata `live` shape so selection and the dashboard work
    /// unchanged for an OpenAI-compatible engine.
    #[serde(default = "default_kind")]
    kind: String,
    /// Optional hardware telemetry endpoint for any backend. A small JSON
    /// server returning `cpu`, `ram_used`, `ram_total`, `gpu_util`,
    /// `gpu_temp`, `gpu_power`, `gpus` (Strata can expose its own snapshot;
    /// `hw_url` overrides it with fresher data). The built-in
    /// `/hw/local` route serves the balancer's own host.
    #[serde(default)]
    hw_url: Option<String>,
    /// Optional JSON array of completed requests from an engine log sidecar.
    /// Used for per-request values an OpenAI-compatible engine does not return
    /// (TensorFold cached tokens, engine-side TTFT and finish reason).
    #[serde(default)]
    requests_url: Option<String>,
    /// Optional bearer token for `hw_url` and `requests_url`, resolved from the
    /// balancer environment like api_key. Keeps the sidecar endpoints closed.
    #[serde(default)]
    telemetry_token: Option<String>,
    /// Dashboard model label. Backends with the same label form one per-model
    /// block (e.g. atlant and zeus both serve `qwen3.8-flash-next`). Defaults
    /// to the backend's advertised model id.
    #[serde(default)]
    label: Option<String>,
    /// Sent to this backend as `Authorization: Bearer <key>` on every poll and
    /// proxied request. Clients of the balancer keep their own credentials.
    #[serde(default)]
    api_key: Option<String>,
    /// Served context window when the engine does not report one (LM Studio,
    /// MLX-VLM, plain OpenAI servers). Absent = read the engine telemetry.
    #[serde(default)]
    max_context: Option<u32>,
    /// Higher priority wins for new conversations when several nodes have a
    /// free slot. Stickiness still keeps a conversation where it already is.
    #[serde(default)]
    priority: u32,
    /// The host shares one memory pool between CPU and GPU (NVIDIA GB10,
    /// Apple silicon/Metal, Strix Halo). Absent = auto-detect from telemetry;
    /// true/false force the dashboard's single MEM gauge or separate RAM+VRAM.
    #[serde(default)]
    unified_memory: Option<bool>,
    /// Disabled nodes are polled (the dashboard still shows them) but never
    /// receive work. Persisted; toggled from the admin without a restart.
    #[serde(default = "default_true")]
    enabled: bool,
    /// The node accepts requests that carry images or video. A media request
    /// is routed only to vision-capable backends; text keeps flowing to every
    /// node regardless.
    #[serde(default)]
    vision: bool,
    /// Context-class caps: a request whose estimated context reaches
    /// `min_tokens` competes for at most `slots` of this backend's gate slots
    /// (first matching rule wins); the remaining slots stay open for short
    /// work. Long prefills serialize a many-stream node (GB10), so capping
    /// them keeps short requests streaming while the long ones wait here.
    #[serde(default)]
    context_slots: Vec<ContextSlotRule>,
    /// This node is a cloud provider (an upstream API this fleet does not run)
    /// rather than a local engine. Display only; routing treats it normally.
    #[serde(default)]
    cloud: bool,
    /// Static model catalog. A cloud provider often exposes no `/v1/models`
    /// (or names models differently), so the admin lists them here; the names
    /// are advertised and routed exactly like engine-reported ones.
    #[serde(default)]
    models: Vec<String>,
    /// Client model name → upstream model name. Lets a token model
    /// (`qwen3.8-flash-next`) ride on a provider's own id
    /// (`qwen/qwen3.8-flash-next-2026-11-01`).
    #[serde(default)]
    model_map: Option<HashMap<String, String>>,
}

/// One `context_slots` entry of a backend config.
#[derive(Debug, Clone, Deserialize, serde::Serialize)]
struct ContextSlotRule {
    /// Estimated context (prompt + max_tokens) at or above which the rule applies.
    min_tokens: u32,
    /// How many of the backend's gate slots long requests may hold at once.
    slots: u32,
}

fn default_true() -> bool {
    true
}

fn default_kind() -> String {
    "strata".into()
}

#[derive(Debug, Clone, Deserialize, serde::Serialize)]
struct Config {
    #[serde(default = "default_listen")]
    listen: String,
    #[serde(default = "default_port")]
    port: u16,
    #[serde(default = "default_poll")]
    poll_interval_s: f64,
    /// Other balancers of the cluster. Their /health is polled so a node this
    /// balancer cannot reach (a degraded network path, not a dead node) is
    /// still reported with its real busy/serving state — dashboards stay
    /// consistent across the fleet. Display only: routing follows what this
    /// balancer can reach itself, because forwarding needs its own path.
    #[serde(default)]
    peers: Vec<String>,
    /// Trust `X-Forwarded-For` for the client address (bootstrap-only: a proxy
    /// in front of this balancer is a property of the host, not the fleet).
    #[serde(default)]
    trust_forwarded_for: bool,
    #[serde(default = "default_stick_ttl")]
    stick_ttl_s: f64,
    #[serde(default = "default_connect_timeout")]
    connect_timeout_s: f64,
    #[serde(default = "default_read_timeout")]
    read_timeout_s: f64,
    #[serde(default = "default_down_cooldown")]
    down_cooldown_s: f64,
    /// How long a request may wait for a free engine slot in the balancer's
    /// own queue before 503. The balancer never forwards more concurrent
    /// requests to a backend than its slot count: "over the slots" engine
    /// processing (outside_slots) slows every conversation 3-4x, so waiting
    /// here is strictly better than joining that queue there.
    #[serde(default = "default_queue_timeout")]
    queue_timeout_s: f64,
    /// How long a stop/restart may wait for in-flight generations to finish
    /// before cutting them off. A cut stream looks like a cancel to the engine
    /// and like "upstream connection lost" to the agent, so the drain follows
    /// the requests themselves instead of a fixed short window. Keep systemd's
    /// TimeoutStopSec above this value.
    #[serde(default = "default_shutdown_drain")]
    shutdown_drain_s: f64,
    /// Optional dashboard/API token. Empty or absent keeps the page open (the previous behaviour).
    #[serde(default)]
    dashboard_token: Option<String>,
    /// Password for the admin page (password-only login, no username). Empty
    /// or absent keeps the admin open, protected by dashboard_token only.
    #[serde(default)]
    admin_password: Option<String>,
    /// Shared configuration store (NATS JetStream KV). Absent = file mode,
    /// the previous behaviour: the admin writes this file and restarts.
    #[serde(default)]
    store: Option<store::StoreSection>,
    /// Per-host address overrides, bootstrap-only (never stored in the bucket):
    /// a node whose fleet address is unreachable from *this* host, e.g. a
    /// container that can only reach its host through `host.docker.internal`.
    /// Maps a backend name to the address this balancer should use; the host
    /// part of `hw_url`/`requests_url` follows the same rule.
    #[serde(default)]
    local_overrides: Option<HashMap<String, String>>,
    backends: Vec<BackendCfg>,
}

fn default_listen() -> String {
    "0.0.0.0".into()
}
fn default_port() -> u16 {
    20129
}
fn default_poll() -> f64 {
    1.0
}
fn default_stick_ttl() -> f64 {
    1800.0
}
fn default_connect_timeout() -> f64 {
    5.0
}
fn default_read_timeout() -> f64 {
    1800.0
}
fn default_down_cooldown() -> f64 {
    10.0
}
fn default_queue_timeout() -> f64 {
    1800.0
}
fn default_shutdown_drain() -> f64 {
    300.0
}

#[derive(Debug, Default, Deserialize)]
struct DashboardQuery {
    /// `?full=1` keeps the telemetry history and conversation-cache block; the live page does not use them.
    #[serde(default)]
    full: Option<u8>,
}

#[derive(Debug, Default, Deserialize)]
struct DashboardAuthQuery {
    /// One-time page login: a valid token sets an HttpOnly cookie and redirects to /dashboard.
    #[serde(default)]
    token: Option<String>,
}

#[derive(Debug, Clone, Default)]
struct BackendState {
    up: bool,
    free: u32,
    queued: u32,
    waiting: u32,
    outside: u32,
    busy_slots: u32,
    serving: u32,
    requested: u32,
    error: Option<String>,
    checked_at: Option<Instant>,
    last_used: Option<Instant>,
    model: Option<String>,
    engine: Option<String>,
    /// Model ids the backend advertises in `/v1/models`. Empty until the first
    /// successful poll; a request is restricted to backends whose list contains
    /// its `model` (an empty list means "unknown" and stays permissive).
    models: Vec<String>,
    /// Longest request this backend can serve, from its own telemetry
    /// (`context.max_positions` for strata, `max_model_len` for vLLM).
    /// 0 = unknown, treated as unlimited. The gate must never send a
    /// conversation that does not fit: vLLM rejects it with a plain 400
    /// after the slot was already taken.
    max_context: u32,
    /// Full `/metrics` payload, served to the dashboard.
    detail: Arc<Value>,
}

/// One poll result: occupied slots (not the configured slot count), capacity,
/// queue, and the raw engine metrics for the dashboard.
struct Polled {
    busy: u32,
    requested: u32,
    queued: u32,
    waiting: u32,
    outside: u32,
    busy_slots: u32,
    model: Option<String>,
    engine: Option<String>,
    models: Vec<String>,
    max_context: u32,
    /// None when `/v1/status` answered but `/metrics` did not: keep the previous detail instead of
    /// replacing a usable last snapshot with Null.
    detail: Option<Value>,
}

impl BackendState {
    fn new() -> Self {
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
enum Protocol {
    Strata,
    OpenAi,
}

#[derive(Clone)]
struct Backend {
    name: String,
    order: u32,
    base_url: String,
    kind: String,
    hw_url: Option<String>,
    requests_url: Option<String>,
    telemetry_token: Option<String>,
    label: Option<String>,
    api_key: Option<String>,
    max_context_override: Option<u32>,
    priority: u32,
    unified_memory: Option<bool>,
    /// Persisted admin switch: disabled nodes are skipped by the gate.
    enabled: Arc<AtomicBool>,
    /// Runtime admin switch: a drained backend keeps being polled (the
    /// dashboard stays live) but the gate never admits new work to it.
    draining: Arc<AtomicBool>,
    /// Vision capability from the config; media requests route only here.
    vision: bool,
    /// Context-class caps from the config; see `BackendCfg::context_slots`.
    context_rules: Vec<ContextSlotRule>,
    /// A cloud provider (display grouping, no local engine).
    cloud: bool,
    /// Static model catalog for providers that expose none (or name models
    /// differently); always advertised in addition to the polled list.
    static_models: Vec<String>,
    /// Client model → upstream model, applied when the request is forwarded.
    model_map: HashMap<String, String>,
}

fn backend_from_cfg(b: &BackendCfg) -> Backend {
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
    }
}

/// `${NAME}` in an `api_key` is replaced from the balancer's environment, so
/// the config file can be committed without the secret. A missing variable
/// leaves the placeholder literal, which fails authentication visibly instead
/// of silently sending an empty key.
fn expand_env(raw: &str) -> String {
    expand_env_with(raw, |name| std::env::var(name).ok())
}

/// `${NAME}` that no environment variable resolved — the placeholder survived
/// expansion, which means the deployment is missing a variable.
fn unresolved_placeholder(value: &str) -> bool {
    let trimmed = value.trim();
    trimmed.starts_with("${") && trimmed.ends_with('}')
}

fn expand_env_with<F: Fn(&str) -> Option<String>>(raw: &str, lookup: F) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut rest = raw;
    while let Some(pos) = rest.find("${") {
        out.push_str(&rest[..pos]);
        let after = &rest[pos + 2..];
        if let Some(end) = after.find('}') {
            let name = &after[..end];
            if let Some(value) = lookup(name) {
                out.push_str(&value);
            } else {
                out.push_str(&rest[pos..pos + 2 + end + 1]);
            }
            rest = &after[end + 1..];
        } else {
            out.push_str(&rest[pos..]);
            return out;
        }
    }
    out.push_str(rest);
    out
}

impl Backend {
    fn protocol(&self) -> Protocol {
        match self.kind.as_str() {
            "strata" | "inference" => Protocol::Strata,
            _ => Protocol::OpenAi,
        }
    }
    /// `base_url` may be `unix:/run/inference.sock` (or `ipc:/...`): HTTP over
    /// a local Unix domain socket.
    fn unix_path(&self) -> Option<&str> {
        self.base_url
            .strip_prefix("unix:")
            .or_else(|| self.base_url.strip_prefix("ipc:"))
    }
    fn http_base(&self) -> &str {
        &self.base_url
    }
}

type BoxError = Box<dyn std::error::Error + Send + Sync>;
type ByteStream = std::pin::Pin<Box<dyn Stream<Item = Result<Bytes, BoxError>> + Send>>;

/// HTTP/1.1 over a Unix domain socket; used for local IPC backends.
fn unix_client() -> HyperClient<UnixConnector, Full<Bytes>> {
    HyperClient::unix()
}

/// A backend response normalised across the two transports: TCP (reqwest) and
/// a Unix socket (hyper). The body stays streaming, so SSE reaches the client
/// chunk by chunk on both.
struct ProxyResponse {
    status: u16,
    headers: HeaderMap,
    stream: ByteStream,
}

/// One backend as a peer balancer last saw it. `serving`/`gate_slots`/
/// `max_context`/`models` are kept for the dashboard's via-peer line and
/// future routing merges, though only `up`/`busy` are read today.
#[derive(Debug, Clone)]
#[allow(dead_code)]
struct PeerBackend {
    up: bool,
    busy: u32,
    serving: u32,
    gate_slots: u32,
    max_context: u32,
    models: Vec<String>,
    at: Instant,
}

/// A peer balancer's view of the fleet: its /health backends by name.
type PeerView = HashMap<String, PeerBackend>;

/// Queue depth of one peer, tagged with the peer's own node name so the queue
/// widget can label rows with names instead of URLs.
#[derive(Debug, Clone)]
struct PeerQueue {
    node: String,
    queue: u32,
    at: Instant,
}

/// Parse a peer's /health payload into a view. Public function for tests.
fn parse_peer_health(health: &Value, at: Instant) -> PeerView {
    let mut view = PeerView::new();
    let Some(items) = health.get("backends").and_then(Value::as_array) else {
        return view;
    };
    for item in items {
        let Some(name) = item.get("name").and_then(Value::as_str) else {
            continue;
        };
        view.insert(
            name.to_string(),
            PeerBackend {
                up: item.get("up").and_then(Value::as_bool).unwrap_or(false),
                busy: item.get("busy").and_then(Value::as_u64).unwrap_or(0) as u32,
                serving: item.get("serving").and_then(Value::as_u64).unwrap_or(0) as u32,
                gate_slots: item.get("gate_slots").and_then(Value::as_u64).unwrap_or(0) as u32,
                max_context: item.get("max_context").and_then(Value::as_u64).unwrap_or(0) as u32,
                models: item
                    .get("models")
                    .and_then(Value::as_array)
                    .map(|a| {
                        a.iter()
                            .filter_map(Value::as_str)
                            .map(str::to_string)
                            .collect()
                    })
                    .unwrap_or_default(),
                at,
            },
        );
    }
    view
}

struct InflightGuard {
    counter: Arc<AtomicU32>,
    /// Set for requests that entered through a `context_slots` rule: the side
    /// pool's slot goes back with the general one.
    long_counter: Option<Arc<AtomicU32>>,
    completed: Arc<AtomicU64>,
    freed: Arc<Notify>,
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::AcqRel);
        if let Some(long) = self.long_counter.take() {
            long.fetch_sub(1, Ordering::AcqRel);
        }
        self.completed.fetch_add(1, Ordering::AcqRel);
        // Hand the freed slot to a waiter in the proxy queue (the waiter
        // re-checks capacity itself, so a spurious/absent wake-up only costs
        // one poll interval).
        self.freed.notify_one();
    }
}

struct GuardedStream {
    inner: ByteStream,
    _inflight: Option<InflightGuard>,
    _log: LogGuard,
}

impl Stream for GuardedStream {
    type Item = Result<Bytes, BoxError>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        let this = &mut *self;
        match this.inner.as_mut().poll_next(cx) {
            std::task::Poll::Ready(Some(Ok(chunk))) => {
                this._log.telemetry.observe(&chunk);
                std::task::Poll::Ready(Some(Ok(chunk)))
            }
            std::task::Poll::Ready(Some(Err(err))) => std::task::Poll::Ready(Some(Err(err))),
            std::task::Poll::Ready(None) => std::task::Poll::Ready(None),
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}

/// What the proxy can learn from an OpenAI response without buffering it:
/// SSE deltas are counted as they pass through, `usage` and `finish_reason`
/// are read when the engine emits them. Per-request timing is measured at the
/// proxy, so it includes queue time but keeps the engine's true finish reason.
#[derive(Default)]
struct RequestTelemetry {
    first_token: Option<Instant>,
    last_token: Option<Instant>,
    chunks: u64,
    output_chars: usize,
    prompt_tokens: Option<u64>,
    output_tokens: Option<u64>,
    finish: Option<String>,
    sse: bool,
    sse_buf: String,
    json_buf: Vec<u8>,
    live: Option<Arc<LiveRequest>>,
}

impl RequestTelemetry {
    fn new(content_type: &str) -> Self {
        Self {
            sse: content_type.contains("text/event-stream"),
            ..Self::default()
        }
    }

    fn observe(&mut self, chunk: &[u8]) {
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

    fn summary(&mut self, started: Instant, prompt_est: Option<u32>) -> Value {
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
        let output_tokens = self.output_tokens.or_else(|| {
            if self.chunks > 0 {
                Some(self.chunks)
            } else if self.output_chars > 0 {
                Some((self.output_chars / 4).max(1) as u64)
            } else {
                None
            }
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
struct LogGuard {
    name: String,
    path: String,
    status: u16,
    model: Option<String>,
    started: Instant,
    prompt_est: Option<u32>,
    telemetry: RequestTelemetry,
    identity: RequestIdentity,
    usage: Option<UsageSink>,
    _live: Option<LiveHandle>,
    recent: Arc<Mutex<VecDeque<Value>>>,
}

fn unix_now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

/// Newest-first, bounded in-memory log for the dashboard. Called from the response-body guard and
/// from the all-backends-failed path (where there is no response body to guard).
fn push_recent(
    recent: &Arc<Mutex<VecDeque<Value>>>,
    backend: &str,
    path: &str,
    status: u16,
    ms: u64,
    model: Option<&str>,
) {
    push_recent_with(recent, backend, path, status, ms, model, Value::Null);
}

fn push_recent_with(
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
            usage.record(prompt, completion);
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

#[derive(Clone, Copy, Default)]
struct RateSample {
    gen: f64,
    prompt: f64,
    at: Option<Instant>,
    tok_s: f64,
    prefill_tok_s: f64,
}

/// Proxy-side live record for an OpenAI-compatible backend. The engine only
/// reports aggregate counters; this tracks the request while its SSE chunks
/// pass through the balancer, so Live requests can show prompt/output/elapsed
/// and an observed decode rate before the engine writes its final log line.
struct LiveRequest {
    id: u64,
    model: Option<String>,
    prompt_tokens: Option<u32>,
    /// Who is asking: the routing widget draws client → engine lanes, and a
    /// lane without an identity is just a number.
    user: Option<String>,
    ip: Option<String>,
    started: Instant,
    first_token: Mutex<Option<Instant>>,
    chunks: AtomicU64,
    output_chars: AtomicU64,
    output_tokens: AtomicU64,
}

impl LiveRequest {
    fn touch(&self, chars: usize) {
        if chars == 0 {
            return;
        }
        let now = Instant::now();
        if let Ok(mut first) = self.first_token.lock() {
            first.get_or_insert(now);
        }
        self.chunks.fetch_add(1, Ordering::Relaxed);
        self.output_chars.fetch_add(chars as u64, Ordering::Relaxed);
    }

    fn set_usage(&self, tokens: u64) {
        self.output_tokens.fetch_max(tokens, Ordering::Relaxed);
    }

    fn snapshot(&self) -> Value {
        let first = self.first_token.lock().ok().and_then(|v| *v);
        let chunks = self.chunks.load(Ordering::Relaxed);
        let usage = self.output_tokens.load(Ordering::Relaxed);
        let chars = self.output_chars.load(Ordering::Relaxed);
        let generated = usage.max(chunks).max(chars / 4);
        let elapsed_s = self.started.elapsed().as_secs_f64();
        // Proxy-observed chunks arrive in bursts (and elapsed includes prefill),
        // so a first/last delta can show 400+ tok/s. Use the end-to-end proxy
        // rate for the live row; the exact decode rate is in the completed
        // request/sidecar record.
        let tok_s = (generated > 0 && elapsed_s > 0.0).then_some(generated as f64 / elapsed_s);
        json!({
            "request_id": format!("proxy-{}", self.id),
            "state": if first.is_some() { "decoding" } else { "reading" },
            "model": self.model,
            "user": self.user,
            "ip": self.ip,
            "prompt_tokens": self.prompt_tokens,
            "generated": generated,
            "tok_s": tok_s,
            "elapsed_s": elapsed_s,
            "approx": true,
        })
    }
}

#[derive(Default)]
struct LiveStore {
    seq: AtomicU64,
    by_backend: Mutex<HashMap<String, Vec<Arc<LiveRequest>>>>,
}

/// A request that has not been admitted to an engine yet. It has no backend,
/// so the queue view shows who is asking and how long they have been waiting —
/// the identity the routing board colours its lanes with.
struct PendingRequest {
    id: u64,
    model: Option<String>,
    user: Option<String>,
    ip: Option<String>,
    est_tokens: u32,
    started: Instant,
}

impl PendingRequest {
    fn snapshot(&self) -> Value {
        json!({
            "request_id": format!("queue-{}", self.id),
            "state": "queued",
            "model": self.model,
            "user": self.user,
            "ip": self.ip,
            "prompt_tokens": self.est_tokens,
            "generated": 0,
            "tok_s": Value::Null,
            "elapsed_s": self.started.elapsed().as_secs_f64(),
            "approx": true,
        })
    }
}

impl LiveStore {
    fn register(
        self: &Arc<Self>,
        backend: String,
        model: Option<String>,
        prompt_tokens: Option<u32>,
        user: Option<String>,
        ip: Option<String>,
        started: Instant,
    ) -> LiveHandle {
        let id = self.seq.fetch_add(1, Ordering::Relaxed) + 1;
        let request = Arc::new(LiveRequest {
            id,
            model,
            prompt_tokens,
            user,
            ip,
            started,
            first_token: Mutex::new(None),
            chunks: AtomicU64::new(0),
            output_chars: AtomicU64::new(0),
            output_tokens: AtomicU64::new(0),
        });
        if let Ok(mut map) = self.by_backend.lock() {
            map.entry(backend).or_default().push(Arc::clone(&request));
        }
        LiveHandle {
            store: Arc::clone(self),
            id,
            request,
        }
    }

    fn snapshot(&self, backend: &str) -> Vec<Value> {
        let Ok(map) = self.by_backend.lock() else {
            return Vec::new();
        };
        map.get(backend)
            .map(|rows| rows.iter().map(|row| row.snapshot()).collect())
            .unwrap_or_default()
    }
}

struct LiveHandle {
    store: Arc<LiveStore>,
    id: u64,
    request: Arc<LiveRequest>,
}

impl Drop for LiveHandle {
    fn drop(&mut self) {
        if let Ok(mut map) = self.store.by_backend.lock() {
            for rows in map.values_mut() {
                rows.retain(|row| row.id != self.id);
            }
            map.retain(|_, rows| !rows.is_empty());
        }
    }
}

/// Tunables the shared store may replace without a restart. Bootstrap-only
/// fields (listen, port, the store connection itself) are deliberately absent.
#[derive(Clone, Debug)]
struct Hot {
    poll_interval_s: f64,
    stick_ttl_s: f64,
    /// Bootstrap-only: the reqwest client (and its pool) is built once.
    #[allow(dead_code)]
    connect_timeout_s: f64,
    read_timeout_s: f64,
    down_cooldown_s: f64,
    queue_timeout_s: f64,
    shutdown_drain_s: f64,
    admin_password: Option<String>,
    dashboard_token: Option<String>,
    /// `open` (no client auth) or `token` (a client token is required).
    auth_mode: String,
    /// Trust `X-Forwarded-For` for the client address (a reverse proxy sits in
    /// front of the balancer).
    trust_forwarded_for: bool,
    /// Fleet-wide lane caps per model (`settings.model_lanes`): each user may
    /// hold at most this many concurrent requests to that model on one
    /// balancer. A user's own map overrides the value.
    model_lanes: BTreeMap<String, u32>,
    /// Lane cap for models without an entry in `model_lanes`
    /// (`settings.model_lanes_default`); `None` = unlimited.
    model_lanes_default: Option<u32>,
    /// Fleet-wide total lane cap per model (`settings.model_lanes_total`).
    model_lanes_total: BTreeMap<String, u32>,
    /// Total cap for models without an entry; `None` = unlimited.
    model_lanes_total_default: Option<u32>,
    /// `local` (fallback to per-node counters when the store is down) or
    /// `closed` (park the request until the store returns).
    lane_store_policy: String,
}

impl Hot {
    fn from_cfg(cfg: &Config) -> Self {
        Self {
            poll_interval_s: cfg.poll_interval_s,
            stick_ttl_s: cfg.stick_ttl_s,
            connect_timeout_s: cfg.connect_timeout_s,
            read_timeout_s: cfg.read_timeout_s,
            down_cooldown_s: cfg.down_cooldown_s,
            queue_timeout_s: cfg.queue_timeout_s,
            shutdown_drain_s: cfg.shutdown_drain_s,
            admin_password: cfg.admin_password.clone(),
            dashboard_token: cfg.dashboard_token.clone(),
            auth_mode: "open".to_string(),
            trust_forwarded_for: cfg.trust_forwarded_for,
            model_lanes: BTreeMap::new(),
            model_lanes_default: None,
            model_lanes_total: BTreeMap::new(),
            model_lanes_total_default: None,
            lane_store_policy: "local".to_string(),
        }
    }
}

struct Balancer {
    cfg: Config,
    /// Backends as the gate sees them. A store change replaces the whole list
    /// (`apply_snapshot`), so readers take a cheap clone instead of holding a
    /// lock across an await.
    backends: StdRwLock<Vec<Backend>>,
    /// Tunables a store change may replace without a restart.
    hot: StdRwLock<Hot>,
    states: RwLock<HashMap<String, BackendState>>,
    sticky: RwLock<HashMap<String, (String, Instant)>>,
    down_until: RwLock<HashMap<String, Instant>>,
    /// Requests dispatched through this proxy and not yet finished, per
    /// backend — this IS the slot reservation: `reserve` only hands out a
    /// backend while `inflight < slots`, so a strata/vllm engine never sees
    /// more concurrent requests than it has slots (no outside-slot wait).
    inflight: StdRwLock<HashMap<String, Arc<AtomicU32>>>,
    /// In-flight requests above a `context_slots` threshold, per backend: the
    /// second CAS of the gate, so long contexts share a capped side pool.
    long_inflight: StdRwLock<HashMap<String, Arc<AtomicU32>>>,
    /// Global count of requests that finished a response. Shutdown uses it to
    /// wait for the requests that existed at signal time without also waiting
    /// for every request that keeps arriving under continuous load.
    completed: Arc<AtomicU64>,
    /// Requests waiting in this proxy's own queue (no backend slot available).
    queued_here: AtomicU32,
    /// Those waiters with their identity, for the queue view (id → request).
    pending: Mutex<HashMap<u64, PendingRequest>>,
    pending_seq: AtomicU64,
    /// Engines whose `/metrics` answers JSON instead of Prometheus (MTPLX):
    /// fetching it every poll would pull hundreds of kilobytes per second.
    metrics_json: StdRwLock<HashSet<String>>,
    /// Wakes queued waiters when a guard releases a slot.
    slot_freed: Arc<Notify>,
    /// vLLM/OpenAI backends: last rate sample and a light EMA, so a counter
    /// that advances in bursts does not render as alternating 0/tok-s values.
    vllm_rate: RwLock<HashMap<String, RateSample>>,
    /// The proxy's own finished requests, newest first (dashboard log).
    recent: Arc<Mutex<VecDeque<Value>>>,
    /// Live requests currently being relayed, per backend.
    live_store: Arc<LiveStore>,
    client: reqwest::Client,
    started: Instant,
    /// Where the admin saves config changes (empty in unit tests).
    config_path: PathBuf,
    /// Global admin switch: every inference request is refused while paused.
    paused: AtomicBool,
    /// Set on SIGTERM: stop admitting new inference while existing streams drain.
    shutting_down: AtomicBool,
    /// One hyper client per Unix socket path (connection pooling per node).
    unix_clients: Mutex<HashMap<String, HyperClient<UnixConnector, Full<Bytes>>>>,
    /// Admin login sessions: cookie id -> creation time (in-memory, 8h TTL).
    admin_sessions: RwLock<HashMap<String, Instant>>,
    /// Peer balancer URLs from the config (replaceable by a store change).
    peers: StdRwLock<Vec<String>>,
    /// One poll task per backend name; reconciled by `sync_pollers`.
    poller_tasks: Mutex<HashMap<String, tokio::task::JoinHandle<()>>>,
    /// Client tokens by sha256(secret) hex (empty in token-less file mode).
    tokens: StdRwLock<HashMap<String, store::TokenCfg>>,
    /// Users by name, for display and the enabled switch behind a token.
    users: StdRwLock<HashMap<String, store::UserCfg>>,
    /// Per-token request starts in the last minute (rpm limit).
    token_rpm: StdRwLock<HashMap<String, VecDeque<Instant>>>,
    /// In-flight inference requests per lane subject and pool. The fleet uses
    /// the KV counters; this map is the local fallback (file mode and a store
    /// outage), so the caps still hold per balancer when NATS is away.
    model_lane_inflight: StdRwLock<HashMap<String, Arc<AtomicU32>>>,
    /// When the lane-counter store last failed (throttles the warning).
    lane_store_error_at: StdRwLock<Option<Instant>>,
    /// This node's token usage: key `<token>.<window>` with `day`/`month`
    /// windows, published to the store every few seconds.
    usage_local: Arc<StdRwLock<HashMap<String, store::Usage>>>,
    /// When this node last wrote a token's `last_used` (throttles the write).
    token_last_used: StdRwLock<HashMap<String, Instant>>,
    /// The freshest /health view of every peer, by peer URL.
    peer_views: std::sync::Mutex<HashMap<String, PeerView>>,
    /// Each peer's own proxy queue depth and when it was seen.
    peer_queue: StdRwLock<HashMap<String, PeerQueue>>,
    /// Recent administrative actions (newest first, bounded).
    admin_log: Mutex<VecDeque<Value>>,
    /// Shared store, when the fleet runs with one (file mode leaves it None).
    store: Option<Arc<store::Store>>,
}

/// Replace the engine's own in-flight rows with the ones this balancer proxied
/// and return how many engine-native rows stayed unaccounted for.
///
/// An engine also sees requests the balancer never proxied — a peer balancer's
/// traffic, or a client calling the engine directly. The engine's rows carry no
/// client, so drawing them in Routing produced "anonymous" lanes; the count is
/// kept in `engine_only` so a genuine bypass is still visible as a number.
fn replace_engine_live(detail: &mut Option<Value>, live_rows: Vec<Value>) -> u64 {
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

impl Balancer {
    #[cfg(test)]
    fn new(cfg: Config) -> anyhow::Result<Arc<Self>> {
        Self::new_at(cfg, PathBuf::new())
    }

    fn new_at(cfg: Config, config_path: PathBuf) -> anyhow::Result<Arc<Self>> {
        // Refuse to start with a config the admin would reject: a hand-edited
        // endpoint or kind must not silently turn into "route nowhere".
        let errors = validate_config(&cfg);
        if !errors.is_empty() {
            anyhow::bail!("invalid config:\n{}", errors.join("\n"));
        }
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs_f64(cfg.connect_timeout_s))
            .read_timeout(Duration::from_secs_f64(cfg.read_timeout_s))
            .build()?;
        let backends: Vec<Backend> = cfg.backends.iter().map(backend_from_cfg).collect();
        let states = backends
            .iter()
            .map(|b| (b.name.clone(), BackendState::new()))
            .collect();
        let inflight = backends
            .iter()
            .map(|b| (b.name.clone(), Arc::new(AtomicU32::new(0))))
            .collect();
        let long_inflight = backends
            .iter()
            .map(|b| (b.name.clone(), Arc::new(AtomicU32::new(0))))
            .collect();
        let peers = cfg.peers.clone();
        let hot = Hot::from_cfg(&cfg);
        let balancer = Arc::new(Self {
            cfg,
            backends: StdRwLock::new(backends),
            hot: StdRwLock::new(hot),
            states: RwLock::new(states),
            sticky: RwLock::new(HashMap::new()),
            down_until: RwLock::new(HashMap::new()),
            inflight: StdRwLock::new(inflight),
            long_inflight: StdRwLock::new(long_inflight),
            completed: Arc::new(AtomicU64::new(0)),
            queued_here: AtomicU32::new(0),
            pending: Mutex::new(HashMap::new()),
            pending_seq: AtomicU64::new(0),
            metrics_json: StdRwLock::new(HashSet::new()),
            slot_freed: Arc::new(Notify::new()),
            vllm_rate: RwLock::new(HashMap::new()),
            recent: Arc::new(Mutex::new(VecDeque::new())),
            live_store: Arc::new(LiveStore::default()),
            client,
            started: Instant::now(),
            config_path,
            paused: AtomicBool::new(false),
            shutting_down: AtomicBool::new(false),
            unix_clients: Mutex::new(HashMap::new()),
            admin_sessions: RwLock::new(HashMap::new()),
            peers: StdRwLock::new(peers),
            poller_tasks: Mutex::new(HashMap::new()),
            tokens: StdRwLock::new(HashMap::new()),
            users: StdRwLock::new(HashMap::new()),
            token_rpm: StdRwLock::new(HashMap::new()),
            model_lane_inflight: StdRwLock::new(HashMap::new()),
            lane_store_error_at: StdRwLock::new(None),
            usage_local: Arc::new(StdRwLock::new(HashMap::new())),
            token_last_used: StdRwLock::new(HashMap::new()),
            peer_views: std::sync::Mutex::new(HashMap::new()),
            peer_queue: StdRwLock::new(HashMap::new()),
            admin_log: Mutex::new(VecDeque::new()),
            store: None,
        });
        Ok(balancer)
    }

    fn attach_store(self: &mut Arc<Self>, store: Arc<store::Store>) {
        Arc::get_mut(self)
            .expect("fresh balancer has one owner")
            .store = Some(store);
    }

    /// Apply a store snapshot in-process: backends, tunables and peers.
    /// `enabled` is config-owned (it follows the snapshot), `draining` is
    /// runtime-only and survives an edit.
    async fn apply_snapshot(self: &Arc<Self>, snapshot: &store::Snapshot) {
        let mut hot = self.hot();
        let s = &snapshot.settings;
        if let Some(v) = s.poll_interval_s {
            hot.poll_interval_s = v;
        }
        if let Some(v) = s.stick_ttl_s {
            hot.stick_ttl_s = v;
        }
        if let Some(v) = s.connect_timeout_s {
            hot.connect_timeout_s = v;
        }
        if let Some(v) = s.read_timeout_s {
            hot.read_timeout_s = v;
        }
        if let Some(v) = s.down_cooldown_s {
            hot.down_cooldown_s = v;
        }
        if let Some(v) = s.queue_timeout_s {
            hot.queue_timeout_s = v;
        }
        if let Some(v) = s.shutdown_drain_s {
            hot.shutdown_drain_s = v;
        }
        if let Some(v) = &s.admin_password {
            hot.admin_password = Some(v.clone());
        }
        if let Some(v) = &s.dashboard_token {
            hot.dashboard_token = Some(v.clone());
        }
        if let Some(v) = &s.auth_mode {
            hot.auth_mode = v.clone();
        }
        if let Some(v) = s.trust_forwarded_for {
            hot.trust_forwarded_for = v;
        }
        hot.model_lanes = s.model_lanes.clone().unwrap_or_default();
        hot.model_lanes_default = s.model_lanes_default.filter(|limit| *limit > 0);
        hot.model_lanes_total = s.model_lanes_total.clone().unwrap_or_default();
        hot.model_lanes_total_default = s.model_lanes_total_default.filter(|limit| *limit > 0);
        hot.lane_store_policy = match s.lane_store_policy.as_deref() {
            Some("closed") => "closed".to_string(),
            _ => "local".to_string(),
        };
        *self.hot.write().unwrap() = hot;
        if let Some(peers) = &s.peers {
            *self.peers.write().unwrap() = peers.clone();
        }
        {
            let tokens: HashMap<String, store::TokenCfg> = snapshot
                .tokens
                .values()
                .filter(|token| !token.hash.is_empty())
                .map(|token| (token.hash.clone(), token.clone()))
                .collect();
            *self.tokens.write().unwrap() = tokens;
        }
        *self.users.write().unwrap() = snapshot
            .users
            .iter()
            .map(|(name, user)| (name.clone(), user.clone()))
            .collect();

        let previous: HashMap<String, Backend> = self
            .backends()
            .into_iter()
            .map(|b| (b.name.clone(), b))
            .collect();
        // The fleet list plus this host's address overrides (loopback paths a
        // container needs, for example) — rebuilt on every snapshot. An empty
        // snapshot keeps the bootstrap list: a store that has not been seeded
        // yet must not leave the balancer with no nodes.
        let mut effective = self.cfg.clone();
        if !snapshot.backends.is_empty() {
            effective.backends = snapshot.backends.values().cloned().collect();
        }
        apply_local_overrides(&mut effective);
        let mut list: Vec<Backend> = effective.backends.iter().map(backend_from_cfg).collect();
        list.sort_by(|a, b| a.order.cmp(&b.order).then_with(|| a.name.cmp(&b.name)));
        for backend in &mut list {
            if let Some(old) = previous.get(&backend.name) {
                backend.draining = Arc::clone(&old.draining);
            }
        }
        *self.backends.write().unwrap() = list.clone();

        {
            let mut states = self.states.write().await;
            let wanted: HashSet<&str> = list.iter().map(|b| b.name.as_str()).collect();
            states.retain(|name, _| wanted.contains(name.as_str()));
            for b in &list {
                states
                    .entry(b.name.clone())
                    .or_insert_with(BackendState::new);
            }
        }
        {
            let mut inflight = self.inflight.write().unwrap();
            let mut long = self.long_inflight.write().unwrap();
            for b in &list {
                inflight
                    .entry(b.name.clone())
                    .or_insert_with(|| Arc::new(AtomicU32::new(0)));
                long.entry(b.name.clone())
                    .or_insert_with(|| Arc::new(AtomicU32::new(0)));
            }
        }
        self.sync_pollers();
    }

    fn backend(&self, name: &str) -> Option<Backend> {
        self.backends
            .read()
            .unwrap()
            .iter()
            .find(|b| b.name == name)
            .cloned()
    }

    fn backends(&self) -> Vec<Backend> {
        self.backends.read().unwrap().clone()
    }

    /// The tunables as of this moment (a store change swaps them wholesale).
    fn hot(&self) -> Hot {
        self.hot.read().unwrap().clone()
    }

    fn inflight_counter(&self, name: &str) -> Option<Arc<AtomicU32>> {
        self.inflight.read().unwrap().get(name).cloned()
    }

    fn long_inflight_counter(&self, name: &str) -> Option<Arc<AtomicU32>> {
        self.long_inflight.read().unwrap().get(name).cloned()
    }

    fn inflight(&self, name: &str) -> u32 {
        self.inflight
            .read()
            .unwrap()
            .get(name)
            .map(|counter| counter.load(Ordering::Relaxed))
            .unwrap_or(0)
    }

    /// Requests still being served plus requests waiting in the local queue.
    /// Zero means a restart cuts nothing.
    fn outstanding(&self) -> u32 {
        self.queued_here.load(Ordering::Relaxed)
            + self
                .inflight
                .read()
                .unwrap()
                .values()
                .map(|counter| counter.load(Ordering::Relaxed))
                .sum::<u32>()
    }

    fn enabled(&self, name: &str) -> bool {
        self.backend(name)
            .map(|b| b.enabled.load(Ordering::Relaxed))
            .unwrap_or(false)
    }

    fn draining(&self, name: &str) -> bool {
        self.backend(name)
            .map(|b| b.draining.load(Ordering::Relaxed))
            .unwrap_or(false)
    }

    fn paused(&self) -> bool {
        self.paused.load(Ordering::Relaxed)
    }

    fn shutting_down(&self) -> bool {
        self.shutting_down.load(Ordering::Acquire)
    }

    fn audit(&self, action: &str, details: Value) {
        let Ok(mut log) = self.admin_log.lock() else {
            return;
        };
        log.push_front(json!({"at": unix_now(), "action": action, "details": details}));
        while log.len() > 200 {
            log.pop_back();
        }
    }

    /// Admin access = dashboard token/cookie, or a live password session.
    /// With no admin_password configured the admin stays open (as before).
    async fn admin_authorized(&self, headers: &HeaderMap) -> bool {
        // With a password configured the admin is password-only: a dashboard
        // token (or no token at all) must not bypass it.
        if self
            .cfg
            .admin_password
            .as_deref()
            .is_none_or(|password| password.is_empty())
        {
            return dashboard_allowed(self, headers);
        }
        let Some(sid) = cookie_value(headers, "inference_admin") else {
            return false;
        };
        let sessions = self.admin_sessions.read().await;
        sessions
            .get(&sid)
            .is_some_and(|at| at.elapsed() <= ADMIN_SESSION_TTL)
    }

    fn unix_client_for(&self, sock: &str) -> HyperClient<UnixConnector, Full<Bytes>> {
        let mut clients = self
            .unix_clients
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        clients
            .entry(sock.to_string())
            .or_insert_with(unix_client)
            .clone()
    }

    /// Hand out a backend with a genuinely free engine slot, CAS-reserving it,
    /// or wait in the proxy's own queue until one opens. Returns (name, guard).
    /// `None` on timeout / no usable backend.
    ///
    /// This is the hard gate: a backend is never given more concurrent
    /// requests than its slots, so the engine can never put the surplus
    /// "outside slots" (which slowed every conversation 3-4x on atlant,
    /// measured 26.10). Queuing happens here, where a waiting request costs
    /// nothing, instead of inside the batch where it slows everyone down.
    ///
    /// Restricted to backends that advertise `model`; `vision` restricts to
    /// vision-capable ones (a media request must never land on a text-only
    /// node that would answer 400).
    /// Queued reservation without a token allowlist (see `try_reserve_for`).
    #[allow(dead_code)]
    async fn reserve_for(
        &self,
        key: Option<&str>,
        est_tokens: u32,
        exclude: Option<&str>,
        model: Option<&str>,
        vision: bool,
    ) -> Option<(String, InflightGuard)> {
        self.reserve_for_with(key, est_tokens, exclude, model, vision, None)
            .await
    }

    /// Queued reservation with a token's backend allowlist.
    async fn reserve_for_with(
        &self,
        key: Option<&str>,
        est_tokens: u32,
        exclude: Option<&str>,
        model: Option<&str>,
        vision: bool,
        allow: Option<&HashSet<String>>,
    ) -> Option<(String, InflightGuard)> {
        let deadline =
            Instant::now() + Duration::from_secs_f64(self.hot().queue_timeout_s.max(0.0));
        let poll = Duration::from_secs_f64(self.hot().poll_interval_s.max(0.2));
        loop {
            if self.shutting_down() {
                return None;
            }
            if let Some(done) = self
                .try_reserve_for_with(key, est_tokens, exclude, model, vision, allow)
                .await
            {
                return Some(done);
            }
            if self.usable_count().await == 0 {
                return None; // whole fleet down: waiting cannot help
            }
            if Instant::now() >= deadline {
                return None;
            }
            // Sleep on the wake-up (a guard dropping here) but never longer
            // than the poll interval, so engine-side free slots discovered by
            // the next poll are picked up promptly even when the release
            // happened elsewhere.
            let _ = timeout(poll, self.slot_freed.notified()).await;
        }
    }

    async fn usable_count(&self) -> usize {
        let states = self.states.read().await;
        let down = self.down_until.read().await;
        states
            .iter()
            .filter(|(name, s)| {
                s.up && self.enabled(name)
                    && !self.draining(name)
                    && !down
                        .get(name.as_str())
                        .is_some_and(|until| *until > Instant::now())
            })
            .count()
    }

    /// True when some up backend advertises `model`. Until the first poll has
    /// read the model lists nothing is known, so the request is let through
    /// and the engine answers for itself.
    async fn model_served(&self, model: &str) -> bool {
        let states = self.states.read().await;
        let down = self.down_until.read().await;
        let mut known = false;
        let mut unpolled = false;
        for (name, s) in states.iter() {
            if !self.enabled(name) {
                continue;
            }
            if !s.up
                || down
                    .get(name.as_str())
                    .is_some_and(|until| *until > Instant::now())
            {
                continue;
            }
            if s.models.is_empty() {
                // Empty is only "unknown" before the first successful poll;
                // after a successful poll it means the engine advertises no
                // models. Do not turn a stale/empty list into a blanket
                // "any model is served" bypass.
                if s.checked_at.is_none() {
                    unpolled = true;
                }
                continue;
            }
            known = true;
            if s.models.iter().any(|m| m == model) {
                return true;
            }
        }
        !known || unpolled
    }

    /// Every model id any up backend serves, for the merged `/v1/models`.
    async fn served_models(&self) -> Vec<String> {
        let states = self.states.read().await;
        let down = self.down_until.read().await;
        let mut out: Vec<String> = Vec::new();
        for (name, s) in states.iter() {
            if !self.enabled(name) {
                continue;
            }
            if !s.up
                || down
                    .get(name.as_str())
                    .is_some_and(|until| *until > Instant::now())
            {
                continue;
            }
            for model in &s.models {
                if !out.contains(model) {
                    out.push(model.clone());
                }
            }
        }
        out
    }

    /// True when at least one enabled backend declares vision capability.
    /// A media request with no such backend fails fast instead of waiting in
    /// the queue for a slot that can never take it.
    async fn any_vision_backend(&self) -> bool {
        self.backends()
            .iter()
            .any(|b| b.vision && self.enabled(&b.name))
    }

    fn vision_capable(&self, name: &str) -> bool {
        self.backend(name).is_some_and(|b| b.vision)
    }

    /// True when this balancer cannot reach the node itself but a fresh peer
    /// view reports it up: a path problem here, not a dead node.
    ///
    /// `locally_up` comes from the caller's own snapshot. This deliberately
    /// takes no `states` lock: reading `states` twice from one task deadlocks
    /// tokio's fair RwLock as soon as a writer (the poller) queues between the
    /// two reads — that froze the whole balancer once (see `health`).
    fn up_via_peer(&self, locally_up: bool, name: &str) -> bool {
        if locally_up {
            return false;
        }
        self.peer_backend(name).is_some_and(|pb| pb.up)
    }

    /// The peer-reported busy count, when the local view is down and a peer
    /// still sees the node alive.
    fn via_peer_busy(&self, locally_up: bool, name: &str) -> Option<u32> {
        if !self.up_via_peer(locally_up, name) {
            return None;
        }
        self.peer_backend(name).map(|pb| pb.busy)
    }

    /// True when at least one backend is up but none can hold the prompt.
    /// Such a request can never be served by waiting: answer 413 at once
    /// instead of parking it in the queue until the timeout. (After the
    /// 512K→256K cut a 300K dialogue is exactly this case.)
    async fn no_backend_fits(&self, est_tokens: u32) -> bool {
        let states = self.states.read().await;
        let down = self.down_until.read().await;
        let mut any_up = false;
        for (name, s) in states.iter() {
            if !self.enabled(name) {
                continue;
            }
            if !s.up
                || down
                    .get(name.as_str())
                    .is_some_and(|until| *until > Instant::now())
            {
                continue;
            }
            any_up = true;
            let fits = match s.max_context {
                0 => true,
                cap => est_tokens.saturating_add(4096) <= cap,
            };
            if fits {
                return false;
            }
        }
        any_up
    }

    /// One reservation pass: prefer the pinned backend when it has a free
    /// slot (prefix cache), otherwise the emptiest backend with room. When
    /// every backend is full, release the pin and re-issue the conversation
    /// as a fresh one, so the queue heads to the backend that frees first.
    ///
    /// `est_tokens` is the request's prompt size estimate: a backend whose
    /// served window cannot hold it is skipped outright (a 64K node next to a
    /// 256K one would otherwise take the slot and reject the request with 400).
    /// `exclude` skips one backend for this
    /// attempt after the engine itself reported a context overflow.
    #[cfg(test)]
    async fn try_reserve(
        &self,
        key: Option<&str>,
        est_tokens: u32,
        exclude: Option<&str>,
    ) -> Option<(String, InflightGuard)> {
        self.try_reserve_for(key, est_tokens, exclude, None, false)
            .await
    }

    /// The gate without a token allowlist. Production paths call
    /// `try_reserve_for_with`; this form stays for the tests and for code that
    /// has no identity (unit tests, benchmarks).
    #[allow(dead_code)]
    async fn try_reserve_for(
        &self,
        key: Option<&str>,
        est_tokens: u32,
        exclude: Option<&str>,
        model: Option<&str>,
        vision: bool,
    ) -> Option<(String, InflightGuard)> {
        self.try_reserve_for_with(key, est_tokens, exclude, model, vision, None)
            .await
    }

    /// The gate with a token's backend allowlist: only names in `allow` (when
    /// set) may take the request.
    async fn try_reserve_for_with(
        &self,
        key: Option<&str>,
        est_tokens: u32,
        exclude: Option<&str>,
        model: Option<&str>,
        vision: bool,
        allow: Option<&HashSet<String>>,
    ) -> Option<(String, InflightGuard)> {
        // A global pause must also hold retries/failovers, not only new
        // requests entering through proxy_handler. A shutdown must not admit
        // new work either; existing streams drain separately.
        if self.paused() || self.shutting_down() {
            return None;
        }
        let mut states = self.states.write().await;
        let down = self.down_until.read().await;
        let fits = |states: &HashMap<String, BackendState>, name: &str| -> bool {
            match states.get(name).map(|s| s.max_context).unwrap_or(0) {
                0 => true, // unknown window: let the engine decide
                cap => est_tokens.saturating_add(4096) <= cap,
            }
        };
        // A backend that advertises its models only receives the ones it
        // serves; an empty list is "unknown yet" and stays permissive. The
        // display label is deliberately not an alias: only the engine's own
        // model list decides where a request may go.
        let serves = |states: &HashMap<String, BackendState>, name: &str| -> bool {
            let Some(model) = model else {
                return true;
            };
            match states.get(name) {
                Some(s) if !s.models.is_empty() => s.models.iter().any(|m| m == model),
                _ => true,
            }
        };
        // Media requests land only on nodes whose config declares vision;
        // the flag mirrors what the engine can actually do (a text-only
        // engine answers 400 "vision disabled" and burns a slot for nothing).
        let vision_ok = |name: &str| -> bool { !vision || self.vision_capable(name) };
        let usable: Vec<String> = states
            .iter()
            .filter(|(name, s)| {
                s.up && !down
                    .get(name.as_str())
                    .is_some_and(|until| *until > Instant::now())
                    && Some(name.as_str()) != exclude
                    && fits(&states, name)
                    && serves(&states, name)
                    && !self.draining(name)
                    && self.enabled(name)
                    && vision_ok(name)
                    && allow.is_none_or(|set| set.contains(name.as_str()))
            })
            .map(|(name, _)| name.clone())
            .collect();
        drop(down);
        if usable.is_empty() {
            return None;
        }

        // Capacity is the live slot count the engine itself reports in its
        // telemetry (Strata /v1/status concurrency, vLLM KV concurrency,
        // MTPLX /health max_active_requests); 0 means not known yet / paused.
        // Occupancy = engine serving and our reserved in-flight, whichever is
        // higher (poll lag covers the gap between reserve and engine seeing it).
        let capacity = |states: &HashMap<String, BackendState>, name: &str| -> u32 {
            states.get(name).map(|s| s.requested).unwrap_or(0)
        };
        let occupied = |states: &HashMap<String, BackendState>, name: &str| -> u32 {
            let s = states.get(name).cloned().unwrap_or_default();
            s.serving.max(self.inflight(name))
        };
        // vLLM caps concurrency by its KV pool, not by --max-num-seqs: at 95%
        // usage it admits the next request only after preempting another one.
        // Treat a nearly full pool as full here so the wait happens in the
        // proxy queue instead of inside the engine.
        let kv_full = |states: &HashMap<String, BackendState>, name: &str| -> bool {
            let is_vllm = self
                .backend(name)
                .map(|b| b.kind == "vllm")
                .unwrap_or(false);
            if !is_vllm {
                return false;
            }
            states
                .get(name)
                .and_then(|s| s.detail.get("vllm"))
                .and_then(|v| v.get("kv_cache_usage"))
                .and_then(Value::as_f64)
                .is_some_and(|usage| usage >= KV_FULL_USAGE)
        };
        // The first `context_slots` rule this request's estimate reaches, if
        // any: such requests share a capped side pool of the backend's slots.
        let ctx_rule = |name: &str| -> Option<ContextSlotRule> {
            self.backend(name).and_then(|b| {
                b.context_rules
                    .iter()
                    .find(|r| est_tokens >= r.min_tokens)
                    .cloned()
            })
        };
        let long_busy = |name: &str| -> u32 {
            self.long_inflight_counter(name)
                .map(|c| c.load(Ordering::Acquire))
                .unwrap_or(0)
        };
        let rule_limit = |states: &HashMap<String, BackendState>, name: &str, rule: &ContextSlotRule| -> u32 {
            let cap = capacity(states, name);
            if cap == 0 {
                0
            } else {
                rule.slots.min(cap).max(1)
            }
        };
        let has_room = |states: &HashMap<String, BackendState>, name: &str| -> bool {
            occupied(states, name) < capacity(states, name)
                && !kv_full(states, name)
                && ctx_rule(name)
                    .map(|rule| long_busy(name) < rule_limit(states, name, &rule))
                    .unwrap_or(true)
        };

        let mut candidate: Option<String> = None;
        if let Some(key) = key {
            let sticky = self.sticky.read().await;
            if let Some((name, at)) = sticky.get(key) {
                if at.elapsed() <= Duration::from_secs_f64(self.hot().stick_ttl_s)
                    && usable.iter().any(|n| n == name)
                    && has_room(&states, name)
                    && serves(&states, name)
                {
                    candidate = Some(name.clone());
                }
            }
            drop(sticky);
        }
        if candidate.is_none() {
            // Priority tiers first (higher wins), then least occupied relative
            // to its own capacity, queue count second.
            let priority = |name: &str| self.backend(name).map(|b| b.priority).unwrap_or(0);
            let top = usable
                .iter()
                .filter(|name| has_room(&states, name))
                .map(|name| priority(name))
                .max()
                .unwrap_or(0);
            candidate = usable
                .iter()
                .filter(|name| has_room(&states, name) && priority(name) == top)
                .min_by(|a, b| {
                    let sa = (
                        occupied(&states, a) as f64 / capacity(&states, a).max(1) as f64,
                        states.get(*a).map(|s| s.queued + s.waiting).unwrap_or(0),
                    );
                    let sb = (
                        occupied(&states, b) as f64 / capacity(&states, b).max(1) as f64,
                        states.get(*b).map(|s| s.queued + s.waiting).unwrap_or(0),
                    );
                    sa.partial_cmp(&sb).unwrap_or(std::cmp::Ordering::Equal)
                })
                .cloned();
        }
        let name = candidate?;

        // Reserve the slot atomically so two simultaneous requests cannot
        // take the same last free slot. CAS from the engine-visible count:
        // only accept if below capacity.
        let counter = self.inflight_counter(&name)?;
        loop {
            let cur = counter.load(Ordering::Acquire);
            // Engine-side occupancy may already exceed a local low count
            // (requests from other paths); trust the max of both signals.
            let engine = states.get(&name).map(|s| s.serving).unwrap_or(0);
            let base = cur.max(engine);
            if base >= capacity(&states, &name) {
                return None; // raced full; let the caller queue
            }
            if counter
                .compare_exchange(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                break;
            }
        }
        // Second CAS for a `context_slots` rule: long requests also take a
        // slot from the capped side pool. Losing that race returns the general
        // slot and the request waits in the queue like any other full gate.
        let mut long_counter = None;
        if let Some(rule) = ctx_rule(&name) {
            let long = self.long_inflight_counter(&name)?;
            let limit = rule_limit(&states, &name, &rule);
            let mut taken = false;
            loop {
                let cur = long.load(Ordering::Acquire);
                if cur >= limit {
                    break;
                }
                if long
                    .compare_exchange(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    taken = true;
                    break;
                }
            }
            if !taken {
                counter.fetch_sub(1, Ordering::AcqRel);
                return None;
            }
            long_counter = Some(long);
        }
        let guard = InflightGuard {
            counter,
            long_counter,
            completed: Arc::clone(&self.completed),
            freed: Arc::clone(&self.slot_freed),
        };
        if let Some(state) = states.get_mut(&name) {
            state.last_used = Some(Instant::now());
        }
        if let Some(key) = key {
            let mut sticky = self.sticky.write().await;
            sticky.insert(key.to_string(), (name.clone(), Instant::now()));
            while sticky.len() > MAX_STICKY {
                if let Some(oldest) = sticky
                    .iter()
                    .min_by_key(|(_, (_, at))| *at)
                    .map(|(k, _)| k.clone())
                {
                    sticky.remove(&oldest);
                } else {
                    break;
                }
            }
        }
        Some((name, guard))
    }

    // ── load polling ─────────────────────────────────────────────────────
    /// One task per backend *name*: every tick it reads the current backend
    /// definition, so a store change (endpoint, slots, key, context) applies
    /// on the next poll without a restart. A name that disappears ends its
    /// task; `sync_pollers` starts tasks for names that appear.
    fn spawn_pollers(self: &Arc<Self>) {
        self.sync_pollers();
    }

    fn sync_pollers(self: &Arc<Self>) {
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
                                capacity_changed =
                                    !old_up || state.requested != old_requested;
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

    /// Poll every configured peer balancer's /health so this fleet's
    /// dashboard stays truthful about nodes this balancer cannot reach
    /// itself (a degraded network path reads as "down" locally while the
    /// node is alive and busy). Freshness window: PEER_FRESH_S seconds.
    /// One task walks the current peer list every tick, so a store change to
    /// the peers applies without a restart.
    fn spawn_peer_pollers(self: &Arc<Self>) {
        let balancer = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                let peers = balancer
                    .peers
                    .read()
                    .unwrap_or_else(|p| p.into_inner())
                    .clone();
                for url in peers {
                    let request = balancer
                        .client
                        .get(format!("{url}/health"))
                        .timeout(Duration::from_secs(5));
                    let parsed = match request.send().await {
                        Ok(response) => match response.json::<Value>().await {
                            Ok(health) => {
                                let node = health
                                    .get("node")
                                    .and_then(Value::as_str)
                                    .unwrap_or("")
                                    .to_string();
                                // The peer roster is shared by the whole fleet,
                                // so each node meets itself in it. Skip that
                                // entry: polling yourself doubles the load and
                                // makes "via peer" report our own backends.
                                if !node.is_empty() && node == balancer.node_label() {
                                    balancer
                                        .peer_queue
                                        .write()
                                        .unwrap_or_else(|p| p.into_inner())
                                        .remove(&url);
                                    balancer
                                        .peer_views
                                        .lock()
                                        .unwrap_or_else(|p| p.into_inner())
                                        .remove(&url);
                                    continue;
                                }
                                let view = parse_peer_health(&health, Instant::now());
                                // The peer's own proxy queue, for the queue
                                // widget's "all balancers" mode.
                                let queue = health
                                    .get("queue_waiting")
                                    .and_then(Value::as_u64)
                                    .unwrap_or(0)
                                    as u32;
                                {
                                    let mut map = balancer
                                        .peer_queue
                                        .write()
                                        .unwrap_or_else(|p| p.into_inner());
                                    map.insert(
                                        url.clone(),
                                        PeerQueue {
                                            node: if node.is_empty() {
                                                url.clone()
                                            } else {
                                                node.clone()
                                            },
                                            queue,
                                            at: Instant::now(),
                                        },
                                    );
                                }
                                Some((url.clone(), view))
                            }
                            Err(_) => None,
                        },
                        Err(_) => None,
                    };
                    {
                        let mut views = balancer
                            .peer_views
                            .lock()
                            .unwrap_or_else(|p| p.into_inner());
                        if let Some((url, view)) = parsed {
                            views.insert(url, view);
                        }
                    }
                }
                let interval = Duration::from_secs_f64(balancer.hot().poll_interval_s.max(1.0));
                tokio::time::sleep(interval).await;
            }
        });
    }

    /// Queue depth of every peer, fresh only. The queue widget's "all
    /// balancers" mode uses it and highlights the local node.
    /// What this balancer is doing right now: the waiters (queue) and the
    /// requests being served (live). One shape for the queue widget and the
    /// routing board, which colours lanes by `request_id`.
    fn live_snapshot(&self) -> Value {
        let mut waiting: Vec<Value> = self
            .pending
            .lock()
            .map(|map| map.values().map(|p| p.snapshot()).collect())
            .unwrap_or_default();
        let waiting_total = waiting.len();
        waiting.sort_by(|a, b| {
            let left = a.get("elapsed_s").and_then(Value::as_f64).unwrap_or(0.0);
            let right = b.get("elapsed_s").and_then(Value::as_f64).unwrap_or(0.0);
            right.total_cmp(&left)
        });
        // A pathological backlog must not turn every 2 s poll into a megabyte:
        // the board shows the oldest 200 and the true count travels separately.
        waiting.truncate(200);
        let mut running = Vec::new();
        for backend in self.backends() {
            for row in self.live_store.snapshot(&backend.name) {
                let mut row = row;
                if let Some(obj) = row.as_object_mut() {
                    obj.insert("engine".to_string(), Value::from(backend.name.clone()));
                }
                running.push(row);
            }
        }
        json!({
            "node": self.node_label(),
            "waiting": waiting,
            "running": running,
            "counts": { "waiting": waiting_total, "running": running.len() },
        })
    }

    fn peer_queue_snapshot(&self) -> Vec<Value> {
        let views = self.peer_views.lock().unwrap_or_else(|p| p.into_inner());
        let queues = self.peer_queue.read().unwrap_or_else(|p| p.into_inner());
        let mut rows = Vec::new();
        for (url, entry) in queues.iter() {
            if entry.at.elapsed() > Duration::from_secs(PEER_FRESH_S) {
                continue;
            }
            let view = views.get(url);
            let busy: u32 = view
                .map(|v| v.values().filter(|b| b.up).map(|b| b.busy).sum())
                .unwrap_or(0);
            let slots: u32 = view
                .map(|v| v.values().filter(|b| b.up).map(|b| b.gate_slots).sum())
                .unwrap_or(0);
            rows.push(json!({
                "url": url,
                "node": entry.node,
                "queue_waiting": entry.queue,
                "busy": busy,
                "slots": slots,
                "seen_ago_s": entry.at.elapsed().as_secs_f64(),
                "up_backends": view.map(|v| v.values().filter(|b| b.up).count()).unwrap_or(0),
            }));
        }
        rows.sort_by(|a, b| a["node"].as_str().cmp(&b["node"].as_str()));
        rows
    }

    fn node_label(&self) -> String {
        let id = self.store_node_id();
        if !id.is_empty() {
            return id;
        }
        std::env::var("HOSTNAME").unwrap_or_else(|_| "local".to_string())
    }

    /// The freshest peer view of one backend, within the freshness window.
    fn peer_backend(&self, name: &str) -> Option<PeerBackend> {
        let views = self.peer_views.lock().unwrap_or_else(|p| p.into_inner());
        let mut best: Option<&PeerBackend> = None;
        for view in views.values() {
            if let Some(pb) = view.get(name) {
                if pb.at.elapsed() > Duration::from_secs(PEER_FRESH_S) {
                    continue;
                }
                if best.is_none_or(|b| pb.at > b.at) {
                    best = Some(pb);
                }
            }
        }
        best.cloned()
    }

    /// One GET over the backend's transport (TCP or Unix socket), with the
    /// backend's own API key. Used by the pollers and the admin probe; the
    /// streaming proxy path has its own copy in `forward_inner`.
    async fn fetch_bytes(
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
                            requested = live
                                .get("parallel")
                                .and_then(Value::as_u64)
                                .unwrap_or(0) as u32;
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
    async fn mark_down(&self, name: &str) {
        let mut down = self.down_until.write().await;
        down.insert(
            name.to_string(),
            Instant::now() + Duration::from_secs_f64(self.hot().down_cooldown_s),
        );
    }

    async fn usable(&self, states: &HashMap<String, BackendState>, name: &str) -> bool {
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
    fn model_groups(&self, snapshots: &[(String, BackendState)]) -> Vec<Value> {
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

    async fn health(&self) -> Value {
        // One states read for the whole payload. Never call an `async fn` here
        // that reads `states` again: a writer (the poller) queued between the
        // two reads deadlocks tokio's fair RwLock and freezes every endpoint,
        // including /v1 — which is exactly how this node once hung.
        let states = self.states.read().await;
        let sticky = self.sticky.read().await.len();
        let mut any_usable = false;
        let backend_list = self.backends();
        let mut backends = Vec::with_capacity(backend_list.len());
        for b in &backend_list {
            let s = states.get(&b.name).cloned().unwrap_or_default();
            let inflight = self.inflight(&b.name);
            // Occupancy has one definition: the larger of what the engine
            // reports running and what this proxy has reserved. Capacity is
            // the live slot count collected from the engine telemetry.
            let busy = s.busy_slots.max(inflight);
            let capacity = s.requested;
            let free = capacity.saturating_sub(busy.min(capacity));
            let is_usable = self.usable(&states, &b.name).await;
            let enabled = self.enabled(&b.name);
            any_usable |= is_usable;
            let routing_free = if enabled { free } else { 0 };
            backends.push(json!({
                "name": b.name,
                "kind": b.kind,
                "label": b.label,
                "up": s.up && enabled,
                "usable": is_usable,
                "enabled": enabled,
                "gate_slots": if enabled { capacity } else { 0 },
                "engine_slots": s.requested,
                "busy": busy,
                "free": routing_free,
                "queued": s.queued,
                "waiting": s.waiting,
                "outside_slots": s.outside,
                "busy_slots": s.busy_slots,
                "idle_slots": routing_free,
                "serving": s.serving,
                "inflight": inflight,
                "requested": s.requested,
                "model": s.model,
                "engine": s.engine,
                "models": s.models,
                "max_context": s.max_context,
                "kv_full": kv_full(&s),
                "draining": self.draining(&b.name),
                "error": s.error,
                "checked_ago_s": s.checked_at.map(|t| t.elapsed().as_secs_f64()),
                "vision": b.vision,
                "cloud": b.cloud,
                "up_via_peer": self.up_via_peer(s.up, &b.name),
                "via_peer_busy": self.via_peer_busy(s.up, &b.name),
                "context_slots": b
                    .context_rules
                    .iter()
                    .map(|r| json!({
                        "min_tokens": r.min_tokens,
                        "slots": if s.requested > 0 {
                            r.slots.min(s.requested).max(1)
                        } else {
                            r.slots
                        },
                        "busy": self
                            .long_inflight_counter(&b.name)
                            .map(|c| c.load(Ordering::Acquire))
                            .unwrap_or(0),
                    }))
                    .collect::<Vec<_>>(),
            }));
        }
        json!({
            "ok": any_usable,
            /* the fleet roster is shared, so a node has to recognise itself in
               it: peers whose node equals this one are dropped, not polled */
            "node": self.node_label(),
            "uptime_s": self.started.elapsed().as_secs(),
            "sticky_conversations": sticky,
            "queue_waiting": self.queued_here.load(Ordering::Relaxed),
            "backends": backends,
        })
    }
}

/// Compare through SHA-256 so the comparison does not leak the token length; the value itself is
/// configured as URL/Cookie-safe text.
fn token_matches(expected: &str, provided: &str) -> bool {
    Sha256::digest(expected.as_bytes()) == Sha256::digest(provided.as_bytes())
}

fn cookie_value(headers: &HeaderMap, wanted: &str) -> Option<String> {
    headers
        .get(header::COOKIE)
        .and_then(|value| value.to_str().ok())
        .and_then(|cookies| {
            cookies.split(';').find_map(|part| {
                let (name, value) = part.trim().split_once('=')?;
                (name == wanted).then(|| value.to_string())
            })
        })
}

fn cookie_token(headers: &HeaderMap) -> Option<String> {
    cookie_value(headers, "strata_dashboard")
}

// ── client identity, tokens and limits ───────────────────────────────────
/// A resolved client token: everything the proxy needs to admit the request
/// and to tag its log row.
#[derive(Clone, Debug)]
struct Identity {
    token: store::TokenCfg,
}

/// Who made the request, as it appears in the request log. Engine-side
/// telemetry rows have no identity; the dashboard renders them as "—".
#[derive(Clone, Default, Debug)]
struct RequestIdentity {
    client_ip: Option<String>,
    user: Option<String>,
    token_id: Option<String>,
    token_hint: Option<String>,
}

impl RequestIdentity {
    fn to_json(&self) -> Value {
        json!({
            "client_ip": self.client_ip,
            "user": self.user,
            "token_id": self.token_id,
            "token_hint": self.token_hint,
        })
    }
}

/// What the proxy carries into every forward/relay of one request: the log
/// identity and the quota sink (both absent for anonymous traffic).
#[derive(Clone, Default)]
struct RequestContext {
    identity: RequestIdentity,
    usage: Option<UsageSink>,
}

/// Records a finished request against its token for quota accounting. One
/// counter per window; the publisher ships the absolute totals to the store.
#[derive(Clone)]
struct UsageSink {
    map: Arc<StdRwLock<HashMap<String, store::Usage>>>,
    token: String,
    day: String,
    month: String,
}

impl UsageSink {
    fn record(&self, prompt: u64, completion: u64) {
        if prompt == 0 && completion == 0 {
            return;
        }
        let mut map = self.map.write().unwrap();
        for window in [&self.day, &self.month] {
            map.entry(format!("{}.{}", self.token, window))
                .or_default()
                .add(prompt, completion);
        }
    }
}

/// JSON error in the OpenAI shape so SDK clients surface the message.
fn api_error(status: StatusCode, code: &str, message: &str) -> Response {
    (
        status,
        axum::Json(json!({
            "error": { "code": code, "message": message, "type": "invalid_request_error" }
        })),
    )
        .into_response()
}

/// The client's token: `Authorization: Bearer …` (OpenAI style) or `x-api-key`.
fn client_token(headers: &HeaderMap) -> Option<String> {
    if let Some(value) = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
    {
        if let Some((scheme, token)) = value.split_once(' ') {
            if scheme.eq_ignore_ascii_case("Bearer") {
                let token = token.trim();
                if !token.is_empty() {
                    return Some(token.to_string());
                }
            }
        }
    }
    headers
        .get("x-api-key")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|token| !token.is_empty())
        .map(str::to_string)
}

/// The `ib_xxxxxx…yyyy` label the admin shows for a token. Safe for any input:
/// the secret here may come straight from a client (`identify` logs it for a
/// rejected key), and byte-slicing a short or non-ASCII string would panic.
fn token_hint(secret: &str) -> String {
    let chars: Vec<char> = secret.chars().collect();
    if chars.len() >= 13 {
        let head: String = chars[..9].iter().collect();
        let tail: String = chars[chars.len() - 4..].iter().collect();
        format!("{head}…{tail}")
    } else {
        format!("len={} chars", chars.len())
    }
}

fn hash_secret(secret: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(secret.as_bytes());
    hasher
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// `*` and `?` globs, enough for model allowlists (`qwen3.8-*`).
fn glob_match(pattern: &str, text: &str) -> bool {
    fn helper(pattern: &[u8], text: &[u8]) -> bool {
        match pattern.first() {
            None => text.is_empty(),
            Some(b'*') => {
                helper(&pattern[1..], text) || (!text.is_empty() && helper(pattern, &text[1..]))
            }
            Some(b'?') => !text.is_empty() && helper(&pattern[1..], &text[1..]),
            Some(byte) => !text.is_empty() && *byte == text[0] && helper(&pattern[1..], &text[1..]),
        }
    }
    helper(pattern.as_bytes(), text.as_bytes())
}

/// UTC day (`2026-11-18`) and month (`2026-11`) without a date dependency.
fn utc_day() -> String {
    let (year, month, day) = utc_ymd();
    format!("{year:04}-{month:02}-{day:02}")
}

fn utc_month() -> String {
    let (year, month, _) = utc_ymd();
    format!("{year:04}-{month:02}")
}

/// `HH:MM` UTC, for a human-friendly `last_used` stamp.
fn utc_clock() -> String {
    let seconds = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let day = seconds % 86_400;
    format!("{:02}:{:02}", day / 3_600, (day % 3_600) / 60)
}

fn utc_ymd() -> (i64, u32, u32) {
    let seconds = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    civil_from_days(seconds.div_euclid(86_400))
}

/// Howard Hinnant's days-from-civil inverse: days since 1970-01-01 to a date.
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if month <= 2 { year + 1 } else { year }, month, day)
}

/// The hop a request came from. `X-Forwarded-For` is only trusted when the
/// bootstrap config says so (a reverse proxy in front of the balancer).
fn client_ip(
    headers: &HeaderMap,
    peer: Option<std::net::SocketAddr>,
    trust_xff: bool,
) -> Option<String> {
    if trust_xff {
        if let Some(value) = headers
            .get("x-forwarded-for")
            .and_then(|value| value.to_str().ok())
        {
            if let Some(first) = value
                .split(',')
                .next()
                .map(str::trim)
                .filter(|part| !part.is_empty())
            {
                return Some(first.to_string());
            }
        }
    }
    peer.map(|addr| addr.ip().to_string())
}

impl Balancer {
    fn auth_mode(&self) -> String {
        self.hot().auth_mode
    }

    fn trust_forwarded_for(&self) -> bool {
        self.hot().trust_forwarded_for
    }

    /// Resolve the caller's token. A token that is presented but unknown is an
    /// error even in open mode: silently ignoring it would turn a typo into
    /// anonymous traffic. In `token` mode a missing token is an error too.
    // The error path is a ready-to-send 401/403: boxing it would only move the
    // allocation to every call site that returns it.
    #[allow(clippy::result_large_err)]
    fn identify(&self, headers: &HeaderMap) -> Result<Option<Identity>, Response> {
        let Some(secret) = client_token(headers) else {
            if self.auth_mode() == "token" {
                return Err(api_error(
                    StatusCode::UNAUTHORIZED,
                    "missing_api_key",
                    "an API token is required: Authorization: Bearer <token>",
                ));
            }
            return Ok(None);
        };
        let hash = hash_secret(&secret);
        let token = self.tokens.read().unwrap().get(&hash).cloned();
        let Some(token) = token else {
            // A client-reported "unknown API token" is invisible otherwise:
            // the request never reaches the access log. The hint is enough to
            // tell a stale key from a missing store entry.
            let hint = token_hint(&secret);
            self.audit(
                "token_rejected",
                json!({"reason": "unknown token", "hint": hint}),
            );
            eprintln!("[balancer] rejected an unknown API token ({hint})");
            return Err(api_error(
                StatusCode::UNAUTHORIZED,
                "invalid_api_key",
                "unknown API token",
            ));
        };
        if !token.enabled {
            return Err(api_error(
                StatusCode::FORBIDDEN,
                "token_disabled",
                "this API token is disabled",
            ));
        }
        if let Some(user) = token.user.as_deref() {
            let users = self.users.read().unwrap();
            match users.get(user) {
                None => {
                    return Err(api_error(
                        StatusCode::FORBIDDEN,
                        "user_unknown",
                        "the token's user is not defined",
                    ))
                }
                Some(row) if !row.enabled => {
                    return Err(api_error(
                        StatusCode::FORBIDDEN,
                        "user_disabled",
                        "the token's user is disabled",
                    ))
                }
                Some(_) => {}
            }
        }
        // Record the use at most once a minute per node: `last_used` is a UI
        // hint, not an audit log, and a write per request would put Raft on
        // the hot path.
        let due = {
            let mut last = self.token_last_used.write().unwrap();
            let entry = last
                .entry(token.id.clone())
                .or_insert_with(|| Instant::now() - Duration::from_secs(3600));
            let due = entry.elapsed() > Duration::from_secs(60);
            if due {
                *entry = Instant::now();
            }
            due
        };
        if due {
            if let Some(store) = self.store.clone() {
                let mut updated = token.clone();
                updated.last_used = Some(format!("{} {}", utc_day(), utc_clock()));
                tokio::spawn(async move {
                    let _ = store.put_token(&updated).await;
                });
            }
        }
        Ok(Some(Identity { token }))
    }

    /// Model allowlist, rpm and token quotas. Called once per inference
    /// request, before a slot is reserved. The concurrency slot and the model
    /// lanes need atomics and are taken right after this check.
    // Same as `identify`: the Err variant is the exact refusal response.
    #[allow(clippy::result_large_err)]
    fn admit(&self, identity: &Identity, model: Option<&str>) -> Result<(), Response> {
        let token = &identity.token;
        if !token.models.is_empty() {
            let allowed = model.is_some_and(|requested| {
                token
                    .models
                    .iter()
                    .any(|pattern| glob_match(pattern, requested))
            });
            if !allowed {
                return Err(api_error(
                    StatusCode::FORBIDDEN,
                    "model_not_allowed",
                    &format!("this token may only use {:?}", token.models),
                ));
            }
        }
        if let Some(limit) = token.rpm.filter(|limit| *limit > 0) {
            let mut windows = self.token_rpm.write().unwrap();
            let entry = windows.entry(token.id.clone()).or_default();
            let cutoff = Instant::now() - Duration::from_secs(60);
            while entry.front().is_some_and(|at| *at < cutoff) {
                entry.pop_front();
            }
            if entry.len() as u32 >= limit {
                return Err(api_error(
                    StatusCode::TOO_MANY_REQUESTS,
                    "rate_limited",
                    &format!("this token allows {limit} requests per minute"),
                ));
            }
            entry.push_back(Instant::now());
        }
        // The concurrency slot is a fleet CAS counter taken right after
        // `admit` (see `acquire_one_lane`): checking a local counter here and
        // incrementing it later let two parallel requests both pass the check.
        if let Some(limit) = token.daily_tokens.filter(|limit| *limit > 0) {
            if self.token_usage(&token.id, &utc_day()) >= limit {
                return Err(api_error(
                    StatusCode::TOO_MANY_REQUESTS,
                    "quota_exceeded",
                    "the token's daily token quota is exhausted",
                ));
            }
        }
        if let Some(limit) = token.monthly_tokens.filter(|limit| *limit > 0) {
            if self.token_usage(&token.id, &utc_month()) >= limit {
                return Err(api_error(
                    StatusCode::TOO_MANY_REQUESTS,
                    "quota_exceeded",
                    "the token's monthly token quota is exhausted",
                ));
            }
        }
        Ok(())
    }

    /// The engine-facing name of a model. A `model_map` value collapses
    /// display ids onto the engine's canonical name (`Qwen4-35B-A3B-NVFP4`
    /// → `auto-medium`), so one model shares one lane pool and one cap.
    fn canonical_model(&self, model: &str) -> String {
        for backend in self.backends() {
            if let Some(mapped) = backend.model_map.get(model) {
                return mapped.clone();
            }
        }
        model.to_string()
    }

    /// The lane pool and every name a cap may be keyed by for one request.
    ///
    /// Two requests share a pool when they target the same model group. The
    /// group is what the dashboard already draws as one model: the backend's
    /// `label` (or the first advertised model when a node has no label). An
    /// engine advertises several ids for one model — Strata answers to
    /// `auto-big`, `qwen3.8-flash-next` and the full quantized name — and a
    /// cap set on any of them must cover all of them, otherwise a client
    /// could bypass it by asking for another alias. `model_map` values are
    /// folded in as well (cloud providers rename a model onto their own id).
    /// A request without a model gets the `"<default>"` pool, so the fleet
    /// default still applies to it.
    async fn lane_pool(&self, model: Option<&str>) -> (String, Vec<String>) {
        let Some(model) = model.filter(|model| !model.is_empty()) else {
            return ("<default>".to_string(), Vec::new());
        };
        let canonical = self.canonical_model(model);
        let mut names = vec![model.to_string()];
        if canonical != model {
            names.push(canonical.clone());
        }
        let backends = self.backends();
        for backend in &backends {
            for (from, to) in &backend.model_map {
                if *to == canonical && !names.iter().any(|name| name == from) {
                    names.push(from.clone());
                }
            }
        }
        // The label of the first node that advertises this model names the
        // group; every node with the same label contributes its aliases.
        let states = self.states.read().await;
        let group_label = |backend: &Backend| {
            backend
                .label
                .clone()
                .or_else(|| states.get(&backend.name).and_then(|s| s.model.clone()))
                .unwrap_or_else(|| backend.name.clone())
        };
        let mut pool = canonical.clone();
        if let Some(owner) = backends.iter().find(|backend| {
            states
                .get(&backend.name)
                .is_some_and(|state| state.models.iter().any(|m| names.contains(m)))
        }) {
            pool = group_label(owner);
        }
        for backend in &backends {
            if group_label(backend) != pool {
                continue;
            }
            if !names.contains(&pool) {
                names.push(pool.clone());
            }
            if let Some(state) = states.get(&backend.name) {
                for advertised in &state.models {
                    if !names.iter().any(|name| name == advertised) {
                        names.push(advertised.clone());
                    }
                }
            }
        }
        (pool, names)
    }

    /// Effective lane caps for one request: the token's own cap (a role,
    /// tighter), then the user's override, then the fleet default for that
    /// model, then the fleet default for unlisted models. A `0` at a level
    /// means "unlimited" and stops the fallback there. Anonymous callers
    /// (open mode) get the fleet defaults, counted per client IP, so leaving
    /// the token at home does not double the allowance.
    ///
    /// The counter key follows the level that supplied the cap, so a
    /// user-level cap aggregates every token of that user, while a token-level
    /// cap counts only that role.
    async fn lane_caps(
        &self,
        identity: Option<&Identity>,
        client_ip: Option<&str>,
        model: Option<&str>,
    ) -> Vec<LaneCap> {
        let hot = self.hot();
        let token = identity.map(|identity| &identity.token);
        let user_map = token
            .and_then(|token| token.user.as_ref())
            .and_then(|name| self.users.read().unwrap().get(name).cloned())
            .and_then(|user| user.model_lanes);
        // Fast path: nothing is enforced anywhere, skip the backend scan.
        let any_configured = token
            .and_then(|token| token.model_lanes.as_ref())
            .is_some_and(|map| map.values().any(|cap| *cap > 0))
            || user_map
                .as_ref()
                .is_some_and(|map| map.values().any(|cap| *cap > 0))
            || hot.model_lanes.values().any(|cap| *cap > 0)
            || hot.model_lanes_default.is_some()
            || hot.model_lanes_total.values().any(|cap| *cap > 0)
            || hot.model_lanes_total_default.is_some();
        if !any_configured {
            return Vec::new();
        }
        let (pool, names) = self.lane_pool(model).await;
        let lookup =
            |map: &BTreeMap<String, u32>| names.iter().find_map(|name| map.get(name).copied());
        let mut caps = Vec::new();
        if let Some(token) = token {
            if let Some(cap) = token
                .model_lanes
                .as_ref()
                .and_then(lookup)
                .filter(|cap| *cap > 0)
            {
                caps.push(LaneCap {
                    subject: format!("t:{}", token.id),
                    pool: pool.clone(),
                    cap,
                    source: "token",
                });
            }
        }
        let chosen = match token {
            Some(_) => user_map
                .as_ref()
                .and_then(lookup)
                .or_else(|| lookup(&hot.model_lanes))
                .or(hot.model_lanes_default),
            None => lookup(&hot.model_lanes).or(hot.model_lanes_default),
        };
        // The fleet-wide ceiling for the model itself: all users together.
        // It is independent of the per-user maps above.
        let total = lookup(&hot.model_lanes_total).or(hot.model_lanes_total_default);
        if let Some(cap) = total.filter(|cap| *cap > 0) {
            caps.push(LaneCap {
                subject: "m".to_string(),
                pool: pool.clone(),
                cap,
                source: "fleet total",
            });
        }
        if let Some(cap) = chosen.filter(|cap| *cap > 0) {
            let (prefix, subject, source) = match token {
                Some(token) => (
                    "u",
                    token
                        .user
                        .clone()
                        .unwrap_or_else(|| format!("token:{}", token.id)),
                    "user",
                ),
                None => ("a", client_ip.unwrap_or("-").to_string(), "fleet"),
            };
            caps.push(LaneCap {
                subject: format!("{prefix}:{subject}"),
                pool,
                cap,
                source,
            });
        }
        caps
    }

    fn model_lane_counter(&self, key: &str) -> Arc<AtomicU32> {
        let mut map = self.model_lane_inflight.write().unwrap();
        // User/token keys are bounded by the store, anonymous per-IP keys are
        // not: once the map grows past the threshold, drop the idle counters.
        // Active ones stay; a racing acquisition of a just-pruned zero counter
        // can over-admit by one for a moment, which is harmless next to an
        // unbounded map under IP churn.
        if map.len() >= MODEL_LANE_KEYS_MAX {
            map.retain(|_, counter| counter.load(Ordering::Relaxed) > 0);
        }
        map.entry(key.to_string())
            .or_insert_with(|| Arc::new(AtomicU32::new(0)))
            .clone()
    }

    /// Local (single-node or store-outage) CAS admission: the lane is taken
    /// only while the counter is below the cap.
    fn acquire_local_lane(&self, subject: &str, pool: &str, cap: u32) -> Option<ModelLaneSlot> {
        let counter = self.model_lane_counter(&format!("{subject}|{pool}"));
        let mut current = counter.load(Ordering::Acquire);
        loop {
            if current >= cap {
                return None;
            }
            match counter.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Some(ModelLaneSlot {
                        kind: LaneSlotKind::Local(counter),
                        freed: Arc::clone(&self.slot_freed),
                    })
                }
                Err(seen) => current = seen,
            }
        }
    }

    /// One lane, fleet-wide when the store is up. The KV compare-and-swap is
    /// the single fleet counter: two balancers cannot both take the last lane.
    ///
    /// A store error is handled by `settings.lane_store_policy`: `local`
    /// (default) falls back to this node's counter so inference keeps working;
    /// `closed` returns "no lane now", which parks the request until the store
    /// returns — no request is admitted under an unenforceable fleet cap.
    async fn acquire_one_lane(&self, cap: &LaneCap) -> Option<ModelLaneSlot> {
        if let Some(store) = self.store.as_ref() {
            let outcome = tokio::time::timeout(
                Duration::from_millis(1500),
                store.acquire_lane(&cap.subject, &cap.pool, cap.cap),
            )
            .await;
            match outcome {
                Ok(Ok(true)) => {
                    self.note_lane_store_ok();
                    return Some(ModelLaneSlot {
                        kind: LaneSlotKind::Fleet {
                            store: Arc::clone(store),
                            subject: cap.subject.clone(),
                            pool: cap.pool.clone(),
                        },
                        freed: Arc::clone(&self.slot_freed),
                    });
                }
                Ok(Ok(false)) => {
                    self.note_lane_store_ok();
                    return None;
                }
                Ok(Err(err)) => {
                    self.note_lane_store_error(&err);
                    if self.hot().lane_store_policy == "closed" {
                        return None;
                    }
                }
                Err(_) => {
                    self.note_lane_store_error(&anyhow::anyhow!(
                        "the lane counter did not answer within 1.5 s"
                    ));
                    if self.hot().lane_store_policy == "closed" {
                        return None;
                    }
                }
            }
        }
        self.acquire_local_lane(&cap.subject, &cap.pool, cap.cap)
    }

    /// Log a degraded lane-counter state at most once a minute.
    fn note_lane_store_error(&self, err: &anyhow::Error) {
        let mut last = self.lane_store_error_at.write().unwrap();
        let due = last
            .map(|at| at.elapsed() > Duration::from_secs(60))
            .unwrap_or(true);
        if due {
            let policy = self.hot().lane_store_policy;
            let action = if policy == "closed" {
                "parking capped requests until it returns"
            } else {
                "enforcing the caps per balancer until it returns"
            };
            eprintln!(
                "[balancer] lane counters: store unavailable ({err:#}); \
                 policy {policy}: {action}"
            );
            *last = Some(Instant::now());
        }
    }

    fn note_lane_store_ok(&self) {
        *self.lane_store_error_at.write().unwrap() = None;
    }

    /// True when the last lane-counter failure was recent: the admin shows a
    /// degradation banner instead of pretending everything is fleet-wide.
    fn lane_store_degraded(&self) -> bool {
        self.lane_store_error_at
            .read()
            .unwrap()
            .map(|at| at.elapsed() < Duration::from_secs(60))
            .unwrap_or(false)
    }

    /// Every effective lane cap for this request, all-or-nothing. A busy cap
    /// reports what blocked and how much it allows; the caller parks the
    /// request in the proxy queue instead of dropping it.
    async fn try_acquire_model_lanes(
        &self,
        identity: Option<&Identity>,
        client_ip: Option<&str>,
        model: Option<&str>,
    ) -> Result<Vec<ModelLaneSlot>, LaneBlock> {
        let mut slots = Vec::new();
        let caps = self.lane_caps(identity, client_ip, model).await;
        for cap in caps {
            match self.acquire_one_lane(&cap).await {
                Some(slot) => slots.push(slot),
                None => {
                    // Release the caps already taken before blocking.
                    drop(slots);
                    return Err(LaneBlock {
                        cap: cap.cap,
                        source: cap.source,
                        target: model
                            .filter(|model| !model.is_empty())
                            .unwrap_or("the default model")
                            .to_string(),
                    });
                }
            }
        }
        Ok(slots)
    }

    /// Live lane counters grouped by subject (`u:<user>`, `t:<token>`,
    /// `a:<ip>`) and pool, for the admin's "lanes now" view.
    fn lane_usage(&self) -> BTreeMap<String, BTreeMap<String, u32>> {
        let mut usage: BTreeMap<String, BTreeMap<String, u32>> = BTreeMap::new();
        for (key, counter) in self.model_lane_inflight.read().unwrap().iter() {
            let lanes = counter.load(Ordering::Relaxed);
            if lanes == 0 {
                continue;
            }
            if let Some((subject, pool)) = key.split_once('|') {
                usage
                    .entry(subject.to_string())
                    .or_default()
                    .insert(pool.to_string(), lanes);
            }
        }
        usage
    }

    /// Fleet-wide usage of one token in a window: other nodes' published keys
    /// plus this node's live counter (which the publisher will ship as this
    /// node's absolute total).
    fn token_usage(&self, token: &str, window: &str) -> u64 {
        let published = match self.store.as_ref() {
            Some(store) => store
                .snapshot()
                .usage_total_excluding(&self.store_node_id(), token, window)
                .tokens(),
            None => 0,
        };
        let local = self
            .usage_local
            .read()
            .unwrap()
            .get(&format!("{token}.{window}"))
            .map(|usage| usage.tokens())
            .unwrap_or(0);
        published.saturating_add(local)
    }

    /// Boards used to be fleet-wide (`dashboard.<name>`). They are per node now
    /// (`board.<node>.<name>`), so the first start after the upgrade copies the
    /// legacy layouts into this node's own namespace — every balancer gets an
    /// editable copy instead of sharing one.
    async fn migrate_boards(self: &Arc<Self>, store: &Arc<store::Store>) {
        let node = self.node_label();
        if node.is_empty() {
            return;
        }
        let snapshot = store.snapshot();
        let prefix = format!("{node}.");
        for (name, layout) in &snapshot.dashboards {
            if !snapshot.boards.contains_key(&format!("{prefix}{name}")) {
                if let Err(err) = store.put_board(&node, name, layout).await {
                    eprintln!("[balancer] store: board migration {name} failed: {err:#}");
                }
            }
        }
        if !snapshot.board_defaults.contains_key(&node) {
            let fallback = snapshot
                .settings
                .dashboard_default
                .clone()
                .filter(|name| !name.is_empty())
                .unwrap_or_else(|| "main".to_string());
            let _ = store.put_board_default(&node, &fallback).await;
        }
    }

    /// Load this node's own published counters into memory at startup: the
    /// publisher sends absolute totals, so starting from zero after a restart
    /// would both lose today's spend and shrink the fleet total.
    fn seed_usage_from_snapshot(&self, snapshot: &store::Snapshot) {
        let node = self.store_node_id();
        if node.is_empty() {
            return;
        }
        let prefix = store::usage_prefix_for_node(&node);
        let mut local = self.usage_local.write().unwrap_or_else(|p| p.into_inner());
        for (key, usage) in &snapshot.usage {
            let Some(rest) = key.strip_prefix(&prefix) else {
                continue;
            };
            // rest is "<token>.<window>"; both halves are dotted exactly once.
            if !rest.contains('.') {
                continue;
            }
            let entry = local.entry(rest.to_string()).or_default();
            if usage.tokens() > entry.tokens() {
                *entry = *usage;
            }
        }
    }

    fn store_node_id(&self) -> String {
        self.store
            .as_ref()
            .map(|store| store.status().node_id)
            .filter(|id| !id.is_empty())
            // Before the store is attached (startup seeding) the config still
            // knows who this node is.
            .or_else(|| {
                self.cfg
                    .store
                    .as_ref()
                    .and_then(|section| section.node_id.clone())
            })
            .unwrap_or_default()
    }

    /// Ship this node's absolute usage to the store every few seconds.
    fn spawn_usage_publisher(self: &Arc<Self>) {
        let Some(store) = self.store.clone() else {
            return;
        };
        let balancer = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(5)).await;
                let node = store.status().node_id;
                let rows: Vec<(String, String, store::Usage)> = {
                    let map = balancer.usage_local.read().unwrap();
                    map.iter()
                        .map(|(key, usage)| {
                            let (token, window) = key.split_once('.').unwrap_or((key.as_str(), ""));
                            (token.to_string(), window.to_string(), *usage)
                        })
                        .filter(|(_, window, _)| !window.is_empty())
                        .collect()
                };
                for (token, window, usage) in rows {
                    if usage.requests == 0 {
                        continue;
                    }
                    if let Err(err) = store.put_usage(&node, &token, &window, &usage).await {
                        eprintln!("[balancer] store: usage publish failed: {err:#}");
                        break;
                    }
                }
            }
        });
    }
}

/// Unpredictable-enough session id without a new dependency: SHA-256 over the
/// clock, a process counter and the configured password.
fn new_session_id(password: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(password.as_bytes());
    hasher.update(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos().to_le_bytes())
            .unwrap_or([0u8; 16]),
    );
    hasher.update(SESSION_SEQ.fetch_add(1, Ordering::Relaxed).to_le_bytes());
    hex(&hasher.finalize())
}

/// The dashboard and its API are open unless `dashboard_token` is configured. A browser gets the
/// cookie from `/dashboard?token=...`; scripts may use `Authorization: Bearer` or X-Dashboard-Token.
fn dashboard_allowed(balancer: &Balancer, headers: &HeaderMap) -> bool {
    let hot = balancer.hot();
    let Some(expected) = hot
        .dashboard_token
        .as_deref()
        .filter(|token| !token.is_empty())
    else {
        return true;
    };
    if let Some(token) = cookie_token(headers) {
        if token_matches(expected, &token) {
            return true;
        }
    }
    if let Some(value) = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
    {
        if let Some((scheme, token)) = value.split_once(' ') {
            if scheme.eq_ignore_ascii_case("Bearer") && token_matches(expected, token.trim()) {
                return true;
            }
        }
    }
    if let Some(token) = headers
        .get("x-dashboard-token")
        .and_then(|value| value.to_str().ok())
    {
        if token_matches(expected, token) {
            return true;
        }
    }
    false
}

/// Open a node's own UI/API through the balancer (admin session required).
/// Works for network nodes and for local Unix-socket nodes, whose socket is
/// not otherwise reachable from a browser.
async fn node_proxy(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::extract::Path(params): axum::extract::Path<HashMap<String, String>>,
    req: Request,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let Some(name) = params.get("name").cloned() else {
        return (StatusCode::BAD_REQUEST, "missing node name").into_response();
    };
    // A trailing slash arrives as "/" (or empty); collapsing it keeps the
    // upstream path at "/" instead of "//".
    let tail = params
        .get("path")
        .map(|p| p.trim_start_matches('/'))
        .unwrap_or("");
    let path = if tail.is_empty() {
        "/".to_string()
    } else {
        format!("/{tail}")
    };
    let (parts, body) = req.into_parts();
    let body = match axum::body::to_bytes(body, MAX_BODY_BYTES).await {
        Ok(bytes) => bytes,
        Err(err) => return (StatusCode::PAYLOAD_TOO_LARGE, format!("body: {err}")).into_response(),
    };
    match forward_inner(&balancer, &name, &parts, &body, &path).await {
        Ok(response) => relay(
            response,
            &name,
            &path,
            Instant::now(),
            None,
            Arc::clone(&balancer.recent),
            None,
            None,
            None,
            &RequestContext::default(),
        ),
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            axum::Json(json!({"error": {"message": format!("node {name}: {err}")}})),
        )
            .into_response(),
    }
}

/// The balancer's own Prometheus metrics. `/metrics` stays a passthrough to the
/// backends (existing scrapers depend on it), so this lives on its own path.
async fn prometheus_metrics(State(balancer): State<Arc<Balancer>>) -> Response {
    let health = balancer.health().await;
    let snapshots: Vec<(String, BackendState)> = {
        let states = balancer.states.read().await;
        balancer
            .backends()
            .iter()
            .filter_map(|b| states.get(&b.name).map(|s| (b.name.clone(), s.clone())))
            .collect()
    };
    let groups = balancer.model_groups(&snapshots);
    let mut out = String::with_capacity(4096);
    out.push_str("# HELP inference_balancer_up Backend reachable (1) or not (0).\n");
    out.push_str("# TYPE inference_balancer_up gauge\n");
    for (metric, key) in [
        ("inference_balancer_busy_slots", "busy"),
        ("inference_balancer_capacity_slots", "gate_slots"),
        ("inference_balancer_inflight", "inflight"),
        ("inference_balancer_draining", "draining"),
    ] {
        out.push_str(&format!(
            "# HELP {metric} Inference balancer {key} per node.\n# TYPE {metric} gauge\n"
        ));
    }
    for b in health
        .get("backends")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let name = b.get("name").and_then(Value::as_str).unwrap_or("?");
        out.push_str(&format!(
            "inference_balancer_up{{node=\"{name}\",kind=\"{}\"}} {}\n",
            b.get("kind").and_then(Value::as_str).unwrap_or(""),
            if b.get("up").and_then(Value::as_bool).unwrap_or(false) {
                1
            } else {
                0
            }
        ));
        for (metric, key) in [
            ("inference_balancer_busy_slots", "busy"),
            ("inference_balancer_capacity_slots", "gate_slots"),
            ("inference_balancer_inflight", "inflight"),
            ("inference_balancer_draining", "draining"),
        ] {
            let value = if key == "draining" {
                if balancer.draining(name) {
                    1.0
                } else {
                    0.0
                }
            } else {
                b.get(key).and_then(Value::as_f64).unwrap_or(0.0)
            };
            out.push_str(&format!("{metric}{{node=\"{name}\"}} {value}\n"));
        }
    }
    out.push_str("# HELP inference_balancer_queue_waiting Requests parked in the proxy queue.\n# TYPE inference_balancer_queue_waiting gauge\n");
    out.push_str(&format!(
        "inference_balancer_queue_waiting {}\n",
        balancer.queued_here.load(Ordering::Relaxed)
    ));
    out.push_str("# HELP inference_balancer_paused Global admissions pause (1 = paused).\n# TYPE inference_balancer_paused gauge\n");
    out.push_str(&format!(
        "inference_balancer_paused {}\n",
        if balancer.paused() { 1 } else { 0 }
    ));
    out.push_str("# HELP inference_balancer_sticky_conversations Pinned conversations.\n# TYPE inference_balancer_sticky_conversations gauge\n");
    out.push_str(&format!(
        "inference_balancer_sticky_conversations {}\n",
        balancer.sticky.read().await.len()
    ));
    out.push_str("# HELP inference_balancer_model_tps Decode tokens/s per model (2 s window).\n# TYPE inference_balancer_model_tps gauge\n");
    out.push_str("# HELP inference_balancer_model_busy_slots Busy slots per model.\n# TYPE inference_balancer_model_busy_slots gauge\n");
    out.push_str("# HELP inference_balancer_model_capacity_slots Capacity per model.\n# TYPE inference_balancer_model_capacity_slots gauge\n");
    for g in &groups {
        let label = g.get("label").and_then(Value::as_str).unwrap_or("?");
        let label = label.replace('\\', "\\\\").replace('"', "\\\"");
        out.push_str(&format!(
            "inference_balancer_model_tps{{model=\"{label}\"}} {:.1}\n",
            g.get("tps").and_then(Value::as_f64).unwrap_or(0.0)
        ));
        out.push_str(&format!(
            "inference_balancer_model_busy_slots{{model=\"{label}\"}} {}\n",
            g.get("busy").and_then(Value::as_u64).unwrap_or(0)
        ));
        out.push_str(&format!(
            "inference_balancer_model_capacity_slots{{model=\"{label}\"}} {}\n",
            g.get("capacity").and_then(Value::as_u64).unwrap_or(0)
        ));
    }
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        out,
    )
        .into_response()
}

async fn dashboard_page(
    State(balancer): State<Arc<Balancer>>,
    Query(auth): Query<DashboardAuthQuery>,
    headers: HeaderMap,
) -> Response {
    if let Some(expected) = balancer
        .cfg
        .dashboard_token
        .as_deref()
        .filter(|token| !token.is_empty())
    {
        if let Some(token) = auth.token.as_deref() {
            if token_matches(expected, token) {
                let cookie = format!(
                    "strata_dashboard={token}; Path=/; HttpOnly; SameSite=Strict; Max-Age=86400"
                );
                return Response::builder()
                    .status(StatusCode::SEE_OTHER)
                    .header(header::LOCATION, "/dashboard")
                    .header(header::SET_COOKIE, cookie)
                    .header(header::CACHE_CONTROL, "no-store")
                    .body(Body::empty())
                    .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
            }
        }
        if !dashboard_allowed(&balancer, &headers) {
            return (
                StatusCode::UNAUTHORIZED,
                "dashboard: add ?token=<dashboard_token> to the URL\n",
            )
                .into_response();
        }
    }
    (
        [(header::CACHE_CONTROL, "no-store")],
        Html(include_str!("dashboard.html")),
    )
        .into_response()
}

async fn dashboard_api(
    State(balancer): State<Arc<Balancer>>,
    Query(query): Query<DashboardQuery>,
    headers: HeaderMap,
) -> Response {
    if !dashboard_allowed(&balancer, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            axum::Json(json!({ "error": { "message": "unauthorized" } })),
        )
            .into_response();
    }
    let health = balancer.health().await;
    // Snapshot the cheap handles under the read lock, then build the (large) JSON after releasing
    // it: a 1 s dashboard poll must not hold up a poller that wants to write fresh metrics.
    // Config order, not HashMap order: model blocks and cards must not jump
    // around between two one-second polls.
    let snapshots: Vec<(String, BackendState)> = {
        let states = balancer.states.read().await;
        balancer
            .backends()
            .iter()
            .filter_map(|b| states.get(&b.name).map(|s| (b.name.clone(), s.clone())))
            .collect()
    };
    let models = balancer.model_groups(&snapshots);
    let mut engines = serde_json::Map::with_capacity(snapshots.len());
    for (name, state) in snapshots {
        let backend = balancer.backend(&name);
        let kind = backend.as_ref().map(|b| b.kind.clone()).unwrap_or_default();
        let label = backend
            .as_ref()
            .and_then(|b| b.label.clone())
            .or_else(|| state.model.clone());
        let enabled = balancer.enabled(&name);
        let gate_slots = if enabled { state.requested } else { 0 };
        let inflight = balancer.inflight(&name);
        let busy = state.busy_slots.max(inflight);
        let free = gate_slots.saturating_sub(busy.min(gate_slots));
        let mut metrics = state.detail.as_ref().clone();
        // The poller copies the proxy's live rows into the engine detail once
        // per poll interval; a request admitted a moment ago would be missing
        // for up to a second (its card showed "busy" with no stage). Read the
        // live store fresh: it is the same source the poller copied from.
        if let Some(live) = metrics.get_mut("live").and_then(Value::as_object_mut) {
            live.insert(
                "requests".to_string(),
                Value::Array(balancer.live_store.snapshot(&name)),
            );
        }
        if query.full.unwrap_or(0) == 0 {
            if let Some(object) = metrics.as_object_mut() {
                // The page does not use the telemetry history or the conversation-cache block; the
                // full payload stays available at /api/dashboard?full=1.
                object.remove("history");
                object.remove("conversation_cache");
            }
        }
        let draining = balancer.draining(&name);
        let unified_memory = backend.as_ref().and_then(|b| b.unified_memory);
        let up = state.up && enabled;
        engines.insert(
            name,
            json!({
                "kind": kind,
                "label": label,
                "up": up,
                "gate_slots": gate_slots,
                "engine_slots": state.requested,
                "engine_busy_slots": state.busy_slots,
                "free": free,
                "queued": state.queued,
                "waiting": state.waiting,
                "outside_slots": state.outside,
                "busy_slots": state.busy_slots,
                "busy": busy,
                "idle_slots": free,
                "serving": state.serving,
                "inflight": inflight,
                "requested": state.requested,
                "model": state.model,
                "models": state.models,
                "max_context": state.max_context,
                "kv_full": kv_full(&state),
                "engine": state.engine,
                "enabled": enabled,
                "draining": draining,
                "unified_memory": unified_memory,
                "error": state.error,
                "metrics": metrics,
            }),
        );
    }
    let recent: Vec<Value> = balancer
        .recent
        .lock()
        .map(|queue| queue.iter().cloned().collect())
        .unwrap_or_default();
    (
        [(header::CACHE_CONTROL, "no-store")],
        axum::Json(json!({
            "health": health,
            "engines": engines,
            "models": models,
            "recent": recent,
            "now": unix_now(),
        })),
    )
        .into_response()
}

// ── dashboard assets and saved layouts ─────────────────────────────────
const GRIDSTACK_JS: &str = include_str!("static/gridstack-all.js");
const GRIDSTACK_CSS: &str = include_str!("static/gridstack.min.css");
const DASHBOARD_JS: &str = include_str!("static/dashboard.js");

/// Vendored frontend assets. Embedded in the binary, so a deploy carries the
/// exact gridstack version and no CDN is ever contacted at runtime.
///
/// Assets are served `no-cache` with an `ETag` of their content: a browser keeps
/// a copy but revalidates it, so an upgrade shows the new dashboard immediately
/// instead of an hour-old script (the previous `max-age=3600` did exactly that).
async fn static_asset(
    axum::extract::Path(name): axum::extract::Path<String>,
    headers: HeaderMap,
) -> Response {
    let (content_type, body): (&'static str, &'static str) = match name.as_str() {
        "gridstack.js" => ("text/javascript; charset=utf-8", GRIDSTACK_JS),
        "gridstack.css" => ("text/css; charset=utf-8", GRIDSTACK_CSS),
        "dashboard.js" => ("text/javascript; charset=utf-8", DASHBOARD_JS),
        _ => return (StatusCode::NOT_FOUND, "unknown asset\n").into_response(),
    };
    let etag = asset_etag(body);
    let fresh = headers
        .get(header::IF_NONE_MATCH)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        == Some(etag.as_str());
    let mut response = if fresh {
        StatusCode::NOT_MODIFIED.into_response()
    } else {
        body.into_response()
    };
    let out = response.headers_mut();
    out.insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    out.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    if let Ok(value) = HeaderValue::from_str(&etag) {
        out.insert(header::ETAG, value);
    }
    response
}

fn asset_etag(body: &str) -> String {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    body.hash(&mut hasher);
    format!("\"{:016x}\"", hasher.finish())
}

/// Dashboard layouts are shared: they live in the store and any balancer's UI
/// sees the same set.
async fn dashboards_list(State(balancer): State<Arc<Balancer>>, headers: HeaderMap) -> Response {
    if !dashboard_allowed(&balancer, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            axum::Json(json!({"ok": false, "error": "unauthorized"})),
        )
            .into_response();
    }
    let Some(store) = balancer.store.as_ref() else {
        return axum::Json(json!({
            "ok": true, "store": false, "names": [], "default": "main",
            "message": "no shared store: layouts cannot be saved"
        }))
        .into_response();
    };
    let snapshot = store.snapshot();
    let node = balancer.node_label();
    let prefix = format!("{node}.");
    let mut names: Vec<String> = snapshot
        .boards
        .keys()
        .filter_map(|key| key.strip_prefix(&prefix).map(str::to_string))
        .collect();
    names.sort();
    let default = snapshot
        .board_defaults
        .get(&node)
        .cloned()
        .filter(|name| !name.is_empty())
        .or_else(|| names.first().cloned())
        .unwrap_or_else(|| "main".to_string());
    axum::Json(json!({
        "ok": true,
        "store": true,
        "node": node,
        "names": names,
        "default": default,
    }))
    .into_response()
}

async fn dashboard_get(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::extract::Path(name): axum::extract::Path<String>,
) -> Response {
    if !dashboard_allowed(&balancer, &headers) {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let node = balancer.node_label();
    let layout = balancer.store.as_ref().and_then(|store| {
        store
            .snapshot()
            .boards
            .get(&format!("{node}.{name}"))
            .cloned()
    });
    axum::Json(json!({"ok": true, "name": name, "layout": layout})).into_response()
}

async fn dashboard_put(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::extract::Path(name): axum::extract::Path<String>,
    axum::Json(mut layout): axum::Json<Value>,
) -> Response {
    if !dashboard_allowed(&balancer, &headers) {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let Some(store) = balancer.store.as_ref() else {
        return (
            StatusCode::CONFLICT,
            axum::Json(json!({"ok": false, "error": "no shared store: layouts cannot be saved"})),
        )
            .into_response();
    };
    if !layout.is_object() {
        return (
            StatusCode::BAD_REQUEST,
            axum::Json(json!({"ok": false, "error": "layout must be a JSON object"})),
        )
            .into_response();
    }
    if let Some(object) = layout.as_object_mut() {
        object.insert("name".to_string(), Value::String(name.clone()));
        object.insert(
            "updated_by".to_string(),
            Value::String(balancer.node_label()),
        );
        object.insert("updated_at".to_string(), json!(unix_now()));
    }
    let node = balancer.node_label();
    match store.put_board(&node, &name, &layout).await {
        Ok(_) => axum::Json(json!({"ok": true, "name": name})).into_response(),
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(json!({"ok": false, "error": format!("store: {err:#}")})),
        )
            .into_response(),
    }
}

async fn dashboard_delete(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::extract::Path(name): axum::extract::Path<String>,
) -> Response {
    if !dashboard_allowed(&balancer, &headers) {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let Some(store) = balancer.store.as_ref() else {
        return (
            StatusCode::CONFLICT,
            axum::Json(json!({"ok": false, "error": "no shared store"})),
        )
            .into_response();
    };
    let node = balancer.node_label();
    match store.delete_board(&node, &name).await {
        Ok(()) => axum::Json(json!({"ok": true})).into_response(),
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(json!({"ok": false, "error": format!("store: {err:#}")})),
        )
            .into_response(),
    }
}

#[derive(Deserialize)]
struct DefaultDashboardBody {
    name: String,
}

/// Which dashboard opens first on THIS balancer (boards are per node).
async fn dashboard_set_default(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::Json(body): axum::Json<DefaultDashboardBody>,
) -> Response {
    if !dashboard_allowed(&balancer, &headers) {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let Some(store) = balancer.store.as_ref() else {
        return (
            StatusCode::CONFLICT,
            axum::Json(json!({"ok": false, "error": "no shared store"})),
        )
            .into_response();
    };
    let node = balancer.node_label();
    match store.put_board_default(&node, &body.name).await {
        Ok(_) => axum::Json(json!({"ok": true, "default": body.name})).into_response(),
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(json!({"ok": false, "error": format!("store: {err:#}")})),
        )
            .into_response(),
    }
}

/// One compact row per backend: exactly the numbers the dashboard draws, so the
/// fleet view does not ship whole telemetry documents between nodes.
async fn engine_rows(balancer: &Arc<Balancer>) -> Vec<Value> {
    let states = balancer.states.read().await;
    let mut out = Vec::new();
    for backend in balancer.backends() {
        let state = states.get(&backend.name).cloned().unwrap_or_default();
        let detail = state.detail.as_ref();
        let part = |key: &str| detail.get(key).cloned().unwrap_or(Value::Null);
        let live = part("live");
        let hw = part("hardware");
        let vllm = part("vllm");
        let gpus = hw
            .get("gpus")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let gpu0 = gpus.first().cloned().unwrap_or(Value::Null);
        // Linux sidecars report cpu in percent, the Mac reports a 0..1 load.
        let cpu = hw.get("cpu").and_then(Value::as_f64).or_else(|| {
            hw.get("load")
                .and_then(|load| load.get("load1_norm"))
                .and_then(Value::as_f64)
                .map(|norm| norm * 100.0)
        });
        // The Mac sidecar reports GiB under memory/swap, Linux ones report bytes.
        const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
        let gib_to_bytes = |value: Option<&Value>| -> Option<u64> {
            value
                .and_then(Value::as_f64)
                .filter(|gib| *gib > 0.0)
                .map(|gib| (gib * GIB) as u64)
        };
        let memory = hw.get("memory");
        let swap = hw.get("swap");
        let ram_used = hw
            .get("ram_used")
            .and_then(Value::as_u64)
            .or_else(|| gib_to_bytes(memory.and_then(|m| m.get("used_gib"))));
        let ram_total = hw
            .get("ram_total")
            .and_then(Value::as_u64)
            .or_else(|| gib_to_bytes(memory.and_then(|m| m.get("total_gib"))));
        let swap_used = hw
            .get("swap_used")
            .and_then(Value::as_u64)
            .or_else(|| gib_to_bytes(swap.and_then(|m| m.get("used_gib"))));
        let swap_total = hw
            .get("swap_total")
            .and_then(Value::as_u64)
            .or_else(|| gib_to_bytes(swap.and_then(|m| m.get("total_gib"))));
        let gpu_util = hw
            .get("gpu_util")
            .and_then(Value::as_f64)
            .or_else(|| gpu0.get("util").and_then(Value::as_f64));
        let gpu_temp = hw
            .get("gpu_temp")
            .and_then(Value::as_f64)
            .or_else(|| gpu0.get("temp").and_then(Value::as_f64));
        let gpu_power = hw
            .get("gpu_power")
            .and_then(Value::as_f64)
            .or_else(|| gpu0.get("power").and_then(Value::as_f64));
        let gpu_mem_used = hw
            .get("gpu_mem_used")
            .and_then(Value::as_u64)
            .or_else(|| gpu0.get("mem_used").and_then(Value::as_u64));
        let gpu_mem_total = hw
            .get("gpu_mem_total")
            .and_then(Value::as_u64)
            .or_else(|| gpu0.get("mem_total").and_then(Value::as_u64));
        // Fresh proxy rows, not the poll-old copy in the detail: the fleet card
        // derives its stage from these when the engine reports none (MTPLX).
        let live_rows = balancer.live_store.snapshot(&backend.name);
        let requests: Vec<Value> = live_rows
            .iter()
            .map(|r| {
                json!({
                    // The id keeps a request's colour stable across the
                    // queue, the live list and the routing lanes.
                    "request_id": r.get("request_id"),
                    "user": r.get("user"),
                    "ip": r.get("ip"),
                    "state": r.get("state"),
                    "tok_s": r.get("tok_s"),
                    "prompt_tokens": r.get("prompt_tokens"),
                    "generated": r.get("generated"),
                    "elapsed_s": r.get("elapsed_s"),
                    "model": r.get("model"),
                })
            })
            .collect();
        let cache_queries = vllm
            .get("prefix_cache_queries")
            .and_then(Value::as_f64)
            .unwrap_or(0.0);
        let cache_hits = vllm
            .get("prefix_cache_hits")
            .and_then(Value::as_f64)
            .unwrap_or(0.0);
        let cache_share = (cache_queries > 0.0).then(|| cache_hits / cache_queries);
        // Strata 0.1.70 reports a null aggregate while a prefill resets its
        // window, but the decoding slots still publish their rates. The local
        // dashboard already falls back to the slot sum; the fleet row must give
        // the same number, or the same engine reads 60 tok/s locally and a
        // loader in the fleet view.
        let tok_s = live
            .get("tok_s")
            .and_then(Value::as_f64)
            .filter(|value| *value > 0.0)
            .or_else(|| {
                live.get("slots")
                    .and_then(Value::as_array)
                    .map(|slots| {
                        slots
                            .iter()
                            .filter_map(|slot| slot.get("tok_s").and_then(Value::as_f64))
                            .sum::<f64>()
                    })
                    .filter(|value| *value > 0.0)
            });
        let enabled = balancer.enabled(&backend.name);
        let inflight = balancer.inflight(&backend.name);
        let busy = state.busy_slots.max(inflight);
        out.push(json!({
            "node": balancer.node_label(),
            "name": backend.name,
            "kind": backend.kind,
            "label": backend.label,
            "model": state.model,
            "up": state.up && enabled,
            "enabled": enabled,
            "draining": balancer.draining(&backend.name),
            "busy": busy,
            "gate_slots": if enabled { state.requested } else { 0 },
            "queued": state.queued,
            "waiting": state.waiting,
            "tok_s": tok_s,
            "stage": live.get("state"),
            "kv": vllm.get("kv_cache_usage"),
            "cache": cache_share,
            "cpu": cpu,
            "ram_used": ram_used,
            "ram_total": ram_total,
            "swap_used": swap_used,
            "swap_total": swap_total,
            "gpu_util": gpu_util,
            "gpu_temp": gpu_temp,
            "gpu_power": gpu_power,
            "gpu_mem_used": gpu_mem_used,
            "gpu_mem_total": gpu_mem_total,
            "load1": hw.get("load").and_then(|l| l.get("load1")),
            "live": requests,
            // In-flight rows the engine reported but this balancer never
            // proxied (a peer balancer's traffic, or a direct call).
            "engine_only": live.get("engine_only"),
            "error": state.error,
        }));
    }
    out
}

/// LM Studio's model catalog, so LM-Studio-native clients work against the
/// balancer. Their health check asks for models whose `state` is `loaded`.
async fn lmstudio_models(State(balancer): State<Arc<Balancer>>) -> Response {
    let models = balancer.served_models().await;
    let data: Vec<Value> = models
        .into_iter()
        .map(|id| {
            json!({
                "id": id,
                "object": "model",
                "type": "llm",
                "publisher": "inference-balancer",
                "arch": "unknown",
                "compatibility_type": "gguf",
                "quantization": "unknown",
                "state": "loaded",
            })
        })
        .collect();
    axum::Json(json!({"object": "list", "data": data})).into_response()
}

#[derive(Deserialize)]
struct FleetEnginesQuery {
    /// `?local=1` returns this node only. The fan-out uses it so a peer that
    /// happens to be ourselves in the shared roster cannot recurse.
    #[serde(default)]
    local: Option<u8>,
}

/// The fleet's engines: this node plus every peer that answers in time. Used by
/// the dashboard's fleet-wide engine and routing widgets.
async fn fleet_engines(
    State(balancer): State<Arc<Balancer>>,
    Query(query): Query<FleetEnginesQuery>,
    headers: HeaderMap,
) -> Response {
    if !dashboard_allowed(&balancer, &headers) {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let local = engine_rows(&balancer).await;
    if query.local.unwrap_or(0) == 1 {
        return axum::Json(json!({"ok": true, "node": balancer.node_label(), "engines": local}))
            .into_response();
    }
    let peers = balancer
        .peers
        .read()
        .unwrap_or_else(|p| p.into_inner())
        .clone();
    let auth = headers.get(header::AUTHORIZATION).cloned();
    // The browser authenticates with the dashboard cookie, not a bearer token:
    // a peer that requires `dashboard_token` would answer 401 without it.
    let cookie = headers.get(header::COOKIE).cloned();
    let fetches = peers.into_iter().map(|url| {
        let client = balancer.client.clone();
        let auth = auth.clone();
        let cookie = cookie.clone();
        async move {
            let mut request = client
                .get(format!("{url}/api/fleet/engines?local=1"))
                .timeout(Duration::from_millis(1500));
            if let Some(value) = auth {
                request = request.header(header::AUTHORIZATION, value);
            }
            if let Some(value) = cookie {
                request = request.header(header::COOKIE, value);
            }
            match request.send().await {
                Ok(response) => match response.json::<Value>().await {
                    Ok(payload) => payload,
                    Err(err) => {
                        json!({"node": url, "url": url, "ok": false, "error": err.to_string()})
                    }
                },
                Err(err) => json!({"node": url, "url": url, "ok": false, "error": err.to_string()}),
            }
        }
    });
    let me = balancer.node_label();
    let remote: Vec<Value> = futures_util::future::join_all(fetches)
        .await
        .into_iter()
        .filter(|row| row.get("node").and_then(Value::as_str) != Some(me.as_str()))
        .collect();
    axum::Json(json!({
        "ok": true,
        "node": me,
        "engines": local,
        "peers": remote,
    }))
    .into_response()
}

/// Per-balancer queue depth: the local node plus every peer whose /health is
/// fresh. The queue widget's "all" mode highlights the local row.
async fn fleet_queue(State(balancer): State<Arc<Balancer>>, headers: HeaderMap) -> Response {
    if !dashboard_allowed(&balancer, &headers) {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let health = balancer.health().await;
    // The queue view lists requests, not just their count: ask every peer for
    // its own waiting/running rows with a short budget (the widget polls fast).
    let peers_urls = balancer
        .peers
        .read()
        .unwrap_or_else(|p| p.into_inner())
        .clone();
    let auth = headers.get(header::AUTHORIZATION).cloned();
    let cookie = headers.get(header::COOKIE).cloned();
    let me = balancer.node_label();
    let fetches = peers_urls.into_iter().map(|url| {
        let client = balancer.client.clone();
        let auth = auth.clone();
        let cookie = cookie.clone();
        let me = me.clone();
        async move {
            let mut request = client
                .get(format!("{url}/api/live"))
                .timeout(Duration::from_millis(1500));
            if let Some(value) = auth {
                request = request.header(header::AUTHORIZATION, value);
            }
            if let Some(value) = cookie {
                request = request.header(header::COOKIE, value);
            }
            let live = match request.send().await {
                Ok(response) => response.json::<Value>().await.ok(),
                Err(_) => None,
            };
            // A peer answering with our own node name is this balancer itself.
            match live {
                Some(payload) => {
                    let node = payload.get("node").and_then(Value::as_str).unwrap_or("");
                    if node.is_empty() || node == me {
                        None
                    } else {
                        Some(payload)
                    }
                }
                None => None,
            }
        }
    });
    let peer_live: Vec<Value> = futures_util::future::join_all(fetches)
        .await
        .into_iter()
        .flatten()
        .collect();
    let mut peers = balancer.peer_queue_snapshot();
    for peer in peers.iter_mut() {
        let node = peer.get("node").and_then(Value::as_str).unwrap_or("");
        if let Some(live) = peer_live
            .iter()
            .find(|l| l.get("node").and_then(Value::as_str) == Some(node))
        {
            if let Some(obj) = peer.as_object_mut() {
                obj.insert("live".to_string(), live.clone());
            }
        }
    }
    axum::Json(json!({
        "ok": true,
        "self": {
            "node": balancer.node_label(),
            "queue_waiting": health.get("queue_waiting").cloned().unwrap_or(Value::from(0)),
            "backends": health.get("backends").cloned().unwrap_or(Value::Null),
            "live": balancer.live_snapshot(),
        },
        "peers": peers,
    }))
    .into_response()
}

/// This balancer's current requests: the queue (who waits, how long) and the
/// live ones (who is served, on which engine). The queue widget lists them and
/// the routing board colours lanes by the same `request_id`.
async fn live_requests_api(State(balancer): State<Arc<Balancer>>, headers: HeaderMap) -> Response {
    if !dashboard_allowed(&balancer, &headers) {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let mut body = balancer.live_snapshot();
    if let Some(obj) = body.as_object_mut() {
        obj.insert("ok".to_string(), Value::Bool(true));
    }
    axum::Json(body).into_response()
}

#[derive(Deserialize)]
struct RecentQuery {
    #[serde(default)]
    limit: Option<usize>,
}

/// The local request log (already carries identity and proxy telemetry).
async fn recent_list(
    State(balancer): State<Arc<Balancer>>,
    Query(query): Query<RecentQuery>,
    headers: HeaderMap,
) -> Response {
    // The request log carries client IPs, user names and token hints: the same
    // gate as /api/dashboard and /api/live, not an open door.
    if !dashboard_allowed(&balancer, &headers) {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let limit = query.limit.unwrap_or(50).clamp(1, 200);
    let entries: Vec<Value> = balancer
        .recent
        .lock()
        .map(|queue| queue.iter().take(limit).cloned().collect())
        .unwrap_or_default();
    axum::Json(json!({"ok": true, "node": balancer.node_label(), "recent": entries}))
        .into_response()
}

/// Sum the fleet's `usage.<node>.<token>.<window>` keys per token. Pure so the
/// aggregation can be tested without a NATS client or an HTTP request.
#[allow(dead_code)]
fn usage_by_token(
    snapshot: &store::Snapshot,
    window_key: &str,
) -> std::collections::BTreeMap<String, store::Usage> {
    let mut per_token: std::collections::BTreeMap<String, store::Usage> = Default::default();
    for (key, usage) in &snapshot.usage {
        // usage.<node>.<token>.<window>; the token id never contains a dot.
        let mut parts = key.rsplitn(3, '.');
        let Some(key_window) = parts.next() else {
            continue;
        };
        let Some(token) = parts.next() else { continue };
        if key_window != window_key {
            continue;
        }
        let entry = per_token.entry(token.to_string()).or_default();
        entry.prompt = entry.prompt.saturating_add(usage.prompt);
        entry.completion = entry.completion.saturating_add(usage.completion);
        entry.requests = entry.requests.saturating_add(usage.requests);
    }
    per_token
}

/// The same map without one node's own published keys. Callers that hold that
/// node's live counters (the dashboard's usage API) add them themselves; taking
/// `max(sum, local)` double-skips the last publish interval and lags the
/// widget by up to the publisher period.
fn usage_by_token_excluding(
    snapshot: &store::Snapshot,
    window_key: &str,
    node: &str,
) -> std::collections::BTreeMap<String, store::Usage> {
    let mut tokens: std::collections::BTreeSet<String> = Default::default();
    for key in snapshot.usage.keys() {
        let mut parts = key.rsplitn(3, '.');
        let (Some(key_window), Some(token)) = (parts.next(), parts.next()) else {
            continue;
        };
        if key_window == window_key {
            tokens.insert(token.to_string());
        }
    }
    tokens
        .into_iter()
        .map(|token| {
            let usage = snapshot.usage_total_excluding(node, &token, window_key);
            (token, usage)
        })
        .collect()
}

#[derive(Deserialize)]
struct UsageQuery {
    /// `today` (default) or `month`; both windows come from the store keys.
    #[serde(default)]
    window: Option<String>,
}

/// Token usage of the whole fleet for one window: what each user's key spent,
/// with prompts and completions apart. The store already holds one absolute
/// counter per node and token, so this is a sum, not a scan of the log.
async fn token_usage_api(
    State(balancer): State<Arc<Balancer>>,
    Query(query): Query<UsageQuery>,
    headers: HeaderMap,
) -> Response {
    if !dashboard_allowed(&balancer, &headers) {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let Some(store) = balancer.store.as_ref() else {
        return axum::Json(json!({
            "ok": true, "store": false, "window": "today", "rows": [], "total": Value::Null,
            "message": "no shared store: per-token usage needs the fleet bucket"
        }))
        .into_response();
    };
    let window_key = match query.window.as_deref() {
        Some("month") => utc_month(),
        _ => utc_day(),
    };
    let snapshot = store.snapshot();
    let node = balancer.store_node_id();
    // Token id -> usage of every OTHER node for this window. This node's own
    // published key is excluded and replaced by its live counter below: taking
    // `max(sum, local)` instead made the widget lag one publish interval and
    // silently dropped other nodes' share whenever the local counter was bigger.
    let mut per_token = usage_by_token_excluding(&snapshot, &window_key, &node);
    {
        let local = balancer
            .usage_local
            .read()
            .unwrap_or_else(|p| p.into_inner());
        for (key, usage) in local.iter() {
            let (token, window) = key.split_once('.').unwrap_or((key.as_str(), ""));
            if window != window_key {
                continue;
            }
            let entry = per_token.entry(token.to_string()).or_default();
            entry.prompt = entry.prompt.saturating_add(usage.prompt);
            entry.completion = entry.completion.saturating_add(usage.completion);
            entry.requests = entry.requests.saturating_add(usage.requests);
        }
    }
    let mut rows: Vec<Value> = per_token
        .into_iter()
        .map(|(id, usage)| {
            let token = snapshot.tokens.get(&id);
            json!({
                "token_id": id,
                "hint": token.map(|t| t.hint.clone()).unwrap_or_default(),
                "user": token.and_then(|t| t.user.clone()),
                "note": token.and_then(|t| t.note.clone()),
                "requests": usage.requests,
                "prompt": usage.prompt,
                "completion": usage.completion,
                "tokens": usage.tokens(),
            })
        })
        .collect();
    rows.sort_by(|a, b| b["tokens"].as_u64().cmp(&a["tokens"].as_u64()));
    let prompt: u64 = rows.iter().filter_map(|r| r["prompt"].as_u64()).sum();
    let completion: u64 = rows.iter().filter_map(|r| r["completion"].as_u64()).sum();
    let requests: u64 = rows.iter().filter_map(|r| r["requests"].as_u64()).sum();
    axum::Json(json!({
        "ok": true,
        "store": true,
        "window": if window_key == utc_month() { "month" } else { "today" },
        "window_key": window_key,
        "rows": rows,
        "total": {
            "requests": requests,
            "prompt": prompt,
            "completion": completion,
            "tokens": prompt.saturating_add(completion),
            "tokens_today": prompt.saturating_add(completion),
        },
        "now": unix_now(),
    }))
    .into_response()
}

/// Request history from every balancer that answers `/api/recent` in time.
/// The widget's "all" mode merges these and marks the local rows.
async fn fleet_requests(State(balancer): State<Arc<Balancer>>, headers: HeaderMap) -> Response {
    if !dashboard_allowed(&balancer, &headers) {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let local: Vec<Value> = balancer
        .recent
        .lock()
        .map(|queue| queue.iter().take(50).cloned().collect())
        .unwrap_or_default();
    let peers = balancer
        .peers
        .read()
        .unwrap_or_else(|p| p.into_inner())
        .clone();
    let auth = headers.get(header::AUTHORIZATION).cloned();
    let cookie = headers.get(header::COOKIE).cloned();
    let fetches = peers.into_iter().map(|url| {
        let client = balancer.client.clone();
        let auth = auth.clone();
        let cookie = cookie.clone();
        async move {
            let mut request = client
                .get(format!("{url}/api/recent?limit=50"))
                .timeout(Duration::from_millis(1500));
            if let Some(value) = auth {
                request = request.header(header::AUTHORIZATION, value);
            }
            if let Some(value) = cookie {
                request = request.header(header::COOKIE, value);
            }
            match request.send().await {
                Ok(response) => match response.json::<Value>().await {
                    Ok(payload) => payload,
                    Err(err) => json!({"ok": false, "url": url, "error": err.to_string()}),
                },
                Err(err) => json!({"ok": false, "url": url, "error": err.to_string()}),
            }
        }
    });
    let peer_rows: Vec<Value> = futures_util::future::join_all(fetches).await;
    // The roster is shared, so our own address is in it: a peer answering with
    // our node name is this very balancer, not a remote one.
    let me = balancer.node_label();
    let peers: Vec<Value> = peer_rows
        .into_iter()
        .filter(|row| {
            let node = row.get("node").and_then(Value::as_str).unwrap_or("");
            node.is_empty() || node != me
        })
        .collect();
    axum::Json(json!({
        "ok": true,
        "self": {"node": me, "recent": local},
        "peers": peers,
        "now": unix_now(),
    }))
    .into_response()
}

// ── admin: configuration, nodes, runtime controls ───────────────────────

/// Same rules the admin UI shows inline. Kept in one place so a hand-written
/// JSON config cannot bypass them.
fn validate_config(cfg: &Config) -> Vec<String> {
    let mut errors = Vec::new();
    if cfg.backends.is_empty() {
        errors.push("at least one node is required".to_string());
    }
    if cfg.port == 0 {
        errors.push("port must be between 1 and 65535".to_string());
    }
    if let Some(token) = cfg.dashboard_token.as_deref() {
        if !token.is_empty()
            && !token
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || "-._~".contains(c))
        {
            errors.push(
                "dashboard_token may contain only letters, digits, '-', '.', '_' or '~'"
                    .to_string(),
            );
        }
    }
    if let Some(password) = cfg.admin_password.as_deref() {
        if !password.is_empty() && !(4..=200).contains(&password.chars().count()) {
            errors.push("admin_password must be empty (off) or 4..200 characters".to_string());
        }
    }
    for (label, value) in [
        ("poll_interval_s", cfg.poll_interval_s),
        ("stick_ttl_s", cfg.stick_ttl_s),
        ("connect_timeout_s", cfg.connect_timeout_s),
        ("read_timeout_s", cfg.read_timeout_s),
        ("down_cooldown_s", cfg.down_cooldown_s),
        ("queue_timeout_s", cfg.queue_timeout_s),
    ] {
        if !value.is_finite() || value < 0.0 {
            errors.push(format!("{label} must be a non-negative number"));
        }
    }
    let mut seen = HashSet::new();
    for b in &cfg.backends {
        let name = b.name.trim();
        if name.is_empty() {
            errors.push("node name must not be empty".to_string());
            continue;
        }
        if !name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "-_. ".contains(c))
        {
            errors.push(format!(
                "node '{name}': name may contain only letters, digits, '-', '_', '.' and ' '"
            ));
        }
        if !seen.insert(name.to_string()) {
            errors.push(format!("duplicate node name '{name}'"));
        }
        for (i, rule) in b.context_slots.iter().enumerate() {
            if rule.min_tokens == 0 {
                errors.push(format!(
                    "node '{name}': context_slots[{i}].min_tokens must be at least 1"
                ));
            }
            if rule.slots == 0 {
                errors.push(format!(
                    "node '{name}': context_slots[{i}].slots must be at least 1"
                ));
            }
        }
        let base = b.base_url.trim();
        if let Some(sock) = base
            .strip_prefix("unix:")
            .or_else(|| base.strip_prefix("ipc:"))
        {
            if !sock.starts_with('/') {
                errors.push(format!(
                    "node '{name}': a Unix socket path must be absolute, e.g. unix:/run/inference.sock"
                ));
            }
        } else if !(base.starts_with("http://") || base.starts_with("https://")) {
            errors.push(format!(
                "node '{name}': endpoint must be http://…, https://…, unix:/abs/path or ipc:/abs/path"
            ));
        }
        if let Some(url) = b.requests_url.as_deref() {
            if !(url.starts_with("http://") || url.starts_with("https://")) {
                errors.push(format!(
                    "node '{name}': requests_url must be http://… or https://…"
                ));
            }
        }
        match b.kind.as_str() {
            "strata" | "inference" | "vllm" | "lmstudio" | "mlx-vlm" | "hyperqwen"
            | "openai" | "cloud" => {}
            other => errors.push(format!(
                "node '{name}': unknown kind '{other}' (strata, inference, vllm, lmstudio, mlx-vlm, hyperqwen, openai, cloud)"
            )),
        }
        if b.cloud && b.kind != "cloud" && b.kind != "openai" {
            errors.push(format!(
                "node '{name}': cloud works only with kind cloud or openai"
            ));
        }
        if b.model_map.as_ref().is_some_and(|map| {
            map.iter()
                .any(|(from, to)| from.trim().is_empty() || to.trim().is_empty())
        }) {
            errors.push(format!(
                "node '{name}': model_map needs non-empty \"from: to\" pairs"
            ));
        }
        if let Some(ctx) = b.max_context {
            if ctx != 0 && ctx < 1024 {
                errors.push(format!(
                    "node '{name}': max context override must be 0 (auto) or at least 1024"
                ));
            }
        }
        if b.priority > 1000 {
            errors.push(format!(
                "node '{name}': priority must be between 0 and 1000"
            ));
        }
    }
    errors
}

/// Node types offered by the admin UI, with their wire protocol and a short
/// explanation. The UI renders these as choices instead of asking for raw
/// `kind` strings.
fn node_types() -> Value {
    json!([
        {"id":"strata","title":"Strata engine","protocol":"strata",
         "description":"Native Strata: /v1/status and JSON /metrics give live slots, expert-cache hit and queue depth."},
        {"id":"inference","title":"Inference Server","protocol":"strata",
         "description":"Our own Strata-style server: /v1/status, /metrics, OpenAI /v1/chat/completions."},
        {"id":"vllm","title":"vLLM","protocol":"openai",
         "description":"OpenAI API plus Prometheus /metrics (running/waiting, KV cache, MTP acceptance)."},
        {"id":"lmstudio","title":"LM Studio","protocol":"openai",
         "description":"OpenAI API only: no metrics, set the context window manually."},
        {"id":"mlx-vlm","title":"MLX-VLM","protocol":"openai","unified":true,
         "description":"Apple-silicon OpenAI server: no metrics, set the context window manually. Unified memory: one MEM gauge, no separate VRAM."},
        {"id":"hyperqwen","title":"HyperQwen","protocol":"openai",
         "description":"OpenAI-compatible HyperQwen server."},
        {"id":"openai","title":"OpenAI-compatible","protocol":"openai",
         "description":"Any server exposing /v1/models and /v1/chat/completions."},
        {"id":"cloud","title":"Cloud provider","protocol":"openai","cloud":true,
         "description":"An upstream API this fleet does not run (9router, OpenAI, a vendor). List its models when it has no /v1/models; model_map renames a client model onto the provider's id."}
    ])
}

fn read_config_checked(path: &Path) -> (Value, Option<String>) {
    match std::fs::read_to_string(path) {
        Ok(text) => match serde_json::from_str::<Value>(&text) {
            Ok(mut value) => {
                // `default_slots` is legacy config: capacity now comes live
                // from engine telemetry, so the admin never sees or saves it.
                if let Some(backends) = value.get_mut("backends").and_then(Value::as_array_mut) {
                    for backend in backends {
                        if let Some(map) = backend.as_object_mut() {
                            map.remove("default_slots");
                        }
                    }
                }
                (value, None)
            }
            Err(err) => (
                json!({}),
                Some(format!("config file does not parse: {err}")),
            ),
        },
        Err(err) => (json!({}), Some(format!("cannot read config file: {err}"))),
    }
}

/// The admin state must not hand secrets back to the browser: masks are shown
/// as `***` and restored server-side when the config is saved unchanged.
fn redact_config(value: &mut Value) {
    let Some(object) = value.as_object_mut() else {
        return;
    };
    for key in ["dashboard_token", "admin_password"] {
        if object
            .get(key)
            .and_then(Value::as_str)
            .is_some_and(|secret| !secret.is_empty())
        {
            object.insert(key.to_string(), json!("***"));
        }
    }
    if let Some(backends) = object.get_mut("backends").and_then(Value::as_array_mut) {
        for backend in backends {
            if let Some(map) = backend.as_object_mut() {
                if map
                    .get("api_key")
                    .and_then(Value::as_str)
                    .is_some_and(|key| !key.is_empty() && !key.contains("${"))
                {
                    map.insert("api_key".to_string(), json!("***"));
                }
                if map
                    .get("telemetry_token")
                    .and_then(Value::as_str)
                    .is_some_and(|token| !token.is_empty() && !token.contains("${"))
                {
                    map.insert("telemetry_token".to_string(), json!("***"));
                }
            }
        }
    }
}

/// Put the real secrets back when the editor sends the masked value. An empty
/// string still means "remove this key"; only `***` means "keep it".
fn restore_secrets(incoming: &mut Value, current: &Value) {
    let (Some(inc), Some(cur)) = (incoming.as_object_mut(), current.as_object()) else {
        return;
    };
    for key in ["dashboard_token", "admin_password"] {
        let current = cur
            .get(key)
            .and_then(Value::as_str)
            .filter(|secret| !secret.is_empty());
        match inc.get(key).and_then(Value::as_str) {
            Some("***") => match current {
                Some(secret) => {
                    inc.insert(key.to_string(), json!(secret));
                }
                None => {
                    inc.remove(key);
                }
            },
            Some("") => {
                inc.remove(key);
            }
            _ => {}
        }
    }
    let current_keys: HashMap<String, String> = cur
        .get("backends")
        .and_then(Value::as_array)
        .map(|rows| {
            rows.iter()
                .filter_map(|b| {
                    Some((
                        b.get("name")?.as_str()?.to_string(),
                        b.get("api_key")?.as_str()?.to_string(),
                    ))
                })
                .collect()
        })
        .unwrap_or_default();
    let current_telemetry: HashMap<String, String> = cur
        .get("backends")
        .and_then(Value::as_array)
        .map(|rows| {
            rows.iter()
                .filter_map(|b| {
                    Some((
                        b.get("name")?.as_str()?.to_string(),
                        b.get("telemetry_token")?.as_str()?.to_string(),
                    ))
                })
                .collect()
        })
        .unwrap_or_default();
    if let Some(backends) = inc.get_mut("backends").and_then(Value::as_array_mut) {
        for backend in backends {
            let Some(map) = backend.as_object_mut() else {
                continue;
            };
            let name = map
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            match map.get("api_key").and_then(Value::as_str) {
                Some("***") => match current_keys.get(&name) {
                    Some(key) => {
                        map.insert("api_key".to_string(), json!(key));
                    }
                    None => {
                        map.remove("api_key");
                    }
                },
                Some("") => {
                    map.remove("api_key");
                }
                _ => {}
            }
            match map.get("telemetry_token").and_then(Value::as_str) {
                Some("***") => match current_telemetry.get(&name) {
                    Some(token) => {
                        map.insert("telemetry_token".to_string(), json!(token));
                    }
                    None => {
                        map.remove("telemetry_token");
                    }
                },
                Some("") => {
                    map.remove("telemetry_token");
                }
                _ => {}
            }
        }
    }
}

fn list_backups(path: &Path) -> Vec<Value> {
    let Some(dir) = path.parent() else {
        return Vec::new();
    };
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut items: Vec<(String, u64, u64)> = entries
        .filter_map(|e| e.ok())
        .filter_map(|e| {
            let name = e.file_name().to_string_lossy().to_string();
            if !name.starts_with("config.json.bak-") {
                return None;
            }
            let meta = e.metadata().ok()?;
            let at = meta
                .modified()
                .ok()
                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                .map(|d| d.as_secs())
                .unwrap_or(0);
            Some((name, meta.len(), at))
        })
        .collect();
    items.sort_by(|a, b| b.0.cmp(&a.0));
    items
        .into_iter()
        .map(|(name, size, at)| json!({"file": name, "bytes": size, "at": at}))
        .collect()
}

/// Copy the current config aside before an overwrite; keep the last ten.
fn backup_config(path: &Path) -> anyhow::Result<Option<String>> {
    if !path.exists() {
        return Ok(None);
    }
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    let name = format!("config.json.bak-{stamp}");
    let target = path.with_file_name(&name);
    std::fs::copy(path, &target)?;
    let backups = list_backups(path);
    for old in backups.iter().skip(10) {
        if let Some(file) = old.get("file").and_then(Value::as_str) {
            let _ = std::fs::remove_file(path.with_file_name(file));
        }
    }
    Ok(Some(name))
}

fn atomic_write(path: &Path, text: &str) -> anyhow::Result<()> {
    let file_name = path
        .file_name()
        .map(|n| n.to_string_lossy().to_string())
        .unwrap_or_else(|| "config.json".to_string());
    let tmp = path.with_file_name(format!("{file_name}.tmp"));
    std::fs::write(&tmp, text)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600));
    }
    std::fs::rename(&tmp, path)?;
    Ok(())
}

/// Let the HTTP response flush, then exit: the unit runs with Restart=always,
/// so systemd comes back with the new config in a few seconds.
fn schedule_restart() {
    tokio::spawn(async {
        tokio::time::sleep(Duration::from_millis(700)).await;
        std::process::exit(0);
    });
}

async fn admin_page(
    State(balancer): State<Arc<Balancer>>,
    Query(auth): Query<DashboardAuthQuery>,
    headers: HeaderMap,
) -> Response {
    // Same token/cookie flow as the dashboard.
    if let Some(expected) = balancer
        .cfg
        .dashboard_token
        .as_deref()
        .filter(|token| !token.is_empty())
    {
        if let Some(token) = auth.token.as_deref() {
            if token_matches(expected, token) {
                let cookie = format!(
                    "strata_dashboard={token}; Path=/; HttpOnly; SameSite=Strict; Max-Age=86400"
                );
                return Response::builder()
                    .status(StatusCode::SEE_OTHER)
                    .header(header::LOCATION, "/admin")
                    .header(header::SET_COOKIE, cookie)
                    .header(header::CACHE_CONTROL, "no-store")
                    .body(Body::empty())
                    .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
            }
        }
    }
    if !balancer.admin_authorized(&headers).await {
        return (
            [(header::CACHE_CONTROL, "no-store")],
            Html(include_str!("login.html")),
        )
            .into_response();
    }
    (
        [(header::CACHE_CONTROL, "no-store")],
        Html(include_str!("admin.html")),
    )
        .into_response()
}

#[derive(Deserialize)]
struct LoginBody {
    password: String,
}

/// Password-only admin login: no username, a strict HttpOnly session cookie.
async fn admin_login(
    State(balancer): State<Arc<Balancer>>,
    axum::Json(body): axum::Json<LoginBody>,
) -> Response {
    let Some(expected) = balancer
        .cfg
        .admin_password
        .as_deref()
        .filter(|password| !password.is_empty())
    else {
        return axum::Json(json!({"ok": true, "message": "no admin password configured"}))
            .into_response();
    };
    if !token_matches(expected, &body.password) {
        balancer.audit("login_failed", json!({"reason": "wrong password"}));
        // Blunt brute-force brake; the endpoint is not rate-limited otherwise.
        tokio::time::sleep(Duration::from_millis(700)).await;
        return (
            StatusCode::UNAUTHORIZED,
            axum::Json(json!({"ok": false, "error": "wrong password"})),
        )
            .into_response();
    }
    let sid = new_session_id(expected);
    {
        let mut sessions = balancer.admin_sessions.write().await;
        let now = Instant::now();
        sessions.retain(|_, at| now.duration_since(*at) <= ADMIN_SESSION_TTL);
        sessions.insert(sid.clone(), now);
    }
    balancer.audit("login", json!({"ok": true}));
    Response::builder()
        .status(StatusCode::OK)
        .header(
            header::SET_COOKIE,
            format!("inference_admin={sid}; Path=/; HttpOnly; SameSite=Strict; Max-Age=28800"),
        )
        .header(header::CACHE_CONTROL, "no-store")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(r#"{"ok":true}"#))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

async fn admin_logout(State(balancer): State<Arc<Balancer>>, headers: HeaderMap) -> Response {
    if let Some(sid) = cookie_value(&headers, "inference_admin") {
        balancer.admin_sessions.write().await.remove(&sid);
    }
    balancer.audit("logout", json!({}));
    Response::builder()
        .status(StatusCode::OK)
        .header(
            header::SET_COOKIE,
            "inference_admin=; Path=/; HttpOnly; SameSite=Strict; Max-Age=0",
        )
        .header(header::CACHE_CONTROL, "no-store")
        .body(Body::empty())
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

async fn admin_state(State(balancer): State<Arc<Balancer>>, headers: HeaderMap) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let states = balancer.states.read().await;
    let mut backends = Vec::new();
    let backend_list = balancer.backends();
    for b in &backend_list {
        let s = states.get(&b.name).cloned().unwrap_or_default();
        let down_for = {
            let down = balancer.down_until.read().await;
            down.get(&b.name)
                .and_then(|until| until.checked_duration_since(Instant::now()))
                .map(|d| d.as_secs_f64())
        };
        backends.push(json!({
            "name": b.name,
            "kind": b.kind,
            "protocol": match b.protocol() { Protocol::Strata => "strata", Protocol::OpenAi => "openai" },
            "endpoint": b.base_url,
            "transport": if b.unix_path().is_some() { "unix" } else { "http" },
            "slots": s.requested,
            "label": b.label,
            "api_key_set": b.api_key.is_some(),
            "telemetry_token_set": b.telemetry_token.is_some(),
            "max_context_override": b.max_context_override,
            "hw_url": b.hw_url,
            "requests_url": b.requests_url,
            "up": s.up,
            "enabled": balancer.enabled(&b.name),
            "draining": balancer.draining(&b.name),
            "vision": b.vision,
            "cloud": b.cloud,
            "static_models": b.static_models,
            "model_map": b.model_map,
            "unified_memory": b.unified_memory,
            "models": s.models,
            "model": s.model,
            "engine": s.engine,
            "max_context": s.max_context,
            "inflight": balancer.inflight(&b.name),
            "checked_ago_s": s.checked_at.map(|t| t.elapsed().as_secs_f64()),
            "down_for_s": down_for,
            "error": s.error,
        }));
    }
    let token_required = balancer
        .cfg
        .dashboard_token
        .as_deref()
        .is_some_and(|t| !t.is_empty());
    // In store mode the bucket, not the file, is the truth: showing the file
    // would present stale tunables/peers and let an admin save them back over
    // a newer fleet-wide change.
    let (mut config, config_error) = match balancer.store.as_ref() {
        Some(store) => {
            let mut live = balancer.cfg.clone();
            apply_snapshot_to_cfg(&mut live, &store.snapshot());
            (serde_json::to_value(&live).unwrap_or(Value::Null), None)
        }
        None => read_config_checked(&balancer.config_path),
    };
    redact_config(&mut config);
    (
        [(header::CACHE_CONTROL, "no-store")],
        axum::Json(json!({
            "version": env!("CARGO_PKG_VERSION"),
            "config_path": balancer.config_path.display().to_string(),
            "config": config,
            "config_error": config_error,
            "backends": backends,
            "paused": balancer.paused(),
            "queue_waiting": balancer.queued_here.load(Ordering::Relaxed),
            "uptime_s": balancer.started.elapsed().as_secs(),
            "admin_password_set": balancer
                .hot()
                .admin_password
                .as_deref()
                .is_some_and(|password| !password.is_empty()),
            "admin_log": balancer.admin_log.lock().map(|q| q.iter().cloned().collect::<Vec<_>>()).unwrap_or_default(),
            "store": balancer
                .store
                .as_ref()
                .map(|store| serde_json::to_value(store.status()).unwrap_or(Value::Null))
                .unwrap_or(Value::Null),
            "auth": {
                "token_required": token_required,
                "warning": if token_required
                    || balancer
                        .hot()
                        .admin_password
                        .as_deref()
                        .is_some_and(|p| !p.is_empty())
                {
                    Value::Null
                } else {
                    json!("no dashboard_token or admin_password configured: dashboard and admin are open to anyone who can reach this port")
                },
            },
            "backups": list_backups(&balancer.config_path),
            "node_types": node_types(),
        })),
    )
        .into_response()
}

async fn admin_validate(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::Json(body): axum::Json<Value>,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let cfg: Config = match serde_json::from_value(body) {
        Ok(cfg) => cfg,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                axum::Json(
                    json!({"ok": false, "errors": [format!("config does not parse: {err}")]}),
                ),
            )
                .into_response()
        }
    };
    let errors = validate_config(&cfg);
    let warnings = if cfg.dashboard_token.as_deref().is_none_or(|t| t.is_empty()) {
        vec!["no dashboard_token: the dashboard and admin API are open to the network".to_string()]
    } else {
        Vec::new()
    };
    axum::Json(json!({"ok": errors.is_empty(), "errors": errors, "warnings": warnings}))
        .into_response()
}

#[derive(Deserialize)]
struct TestBody {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    node: Option<BackendCfg>,
}

async fn admin_test(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::Json(body): axum::Json<TestBody>,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let backend = if let Some(name) = body.name {
        match balancer.backend(&name) {
            Some(b) => b.clone(),
            None => {
                return (
                    StatusCode::NOT_FOUND,
                    axum::Json(json!({"ok": false, "error": format!("unknown node '{name}'")})),
                )
                    .into_response()
            }
        }
    } else if let Some(mut node) = body.node {
        // A draft that keeps the masked key tests with the node's real key.
        if node.api_key.as_deref() == Some("***") {
            node.api_key = balancer.backend(&node.name).and_then(|b| b.api_key.clone());
        }
        backend_from_cfg(&node)
    } else {
        return (
            StatusCode::BAD_REQUEST,
            axum::Json(json!({"ok": false, "error": "pass node or name"})),
        )
            .into_response();
    };
    let started = Instant::now();
    let mut out = json!({
        "ok": false,
        "node": backend.name,
        "protocol": match backend.protocol() { Protocol::Strata => "strata", Protocol::OpenAi => "openai" },
        "transport": if backend.unix_path().is_some() { "unix" } else { "http" },
    });
    let mut models_max_context = 0u32;
    match balancer.fetch_bytes(&backend, "/v1/models", 5.0).await {
        Ok((code, _, body)) => {
            out["http_status"] = json!(code);
            if (200..300).contains(&code) {
                if let Ok(value) = serde_json::from_slice::<Value>(&body) {
                    let ids = model_ids(&value);
                    out["models"] = json!(ids);
                    out["ok"] = json!(!ids.is_empty());
                    models_max_context = value
                        .get("data")
                        .and_then(Value::as_array)
                        .map(|rows| {
                            rows.iter()
                                .filter_map(|m| m.get("max_model_len").and_then(Value::as_u64))
                                .min()
                                .unwrap_or(0) as u32
                        })
                        .unwrap_or(0);
                }
            } else {
                out["error"] = json!(format!("/v1/models HTTP {code}"));
            }
        }
        Err(err) => out["error"] = json!(format!("{err:#}")),
    }
    if backend.protocol() == Protocol::Strata {
        match balancer.fetch_bytes(&backend, "/v1/status", 5.0).await {
            Ok((code, _, body)) => {
                if (200..300).contains(&code) {
                    if let Ok(value) = serde_json::from_slice::<Value>(&body) {
                        out["engine"] = value.get("engine").cloned().unwrap_or(Value::Null);
                        out["model"] = value.get("model").cloned().unwrap_or(Value::Null);
                        out["max_context"] = value
                            .get("context")
                            .and_then(|c| c.get("max_positions"))
                            .cloned()
                            .unwrap_or(Value::Null);
                        out["loaded"] = value.get("loaded").cloned().unwrap_or(Value::Null);
                    }
                }
            }
            Err(err) => out["status_error"] = json!(format!("{err:#}")),
        }
    } else {
        out["max_context"] = backend
            .max_context_override
            .filter(|v| *v > 0)
            .or(if models_max_context > 0 {
                Some(models_max_context)
            } else {
                None
            })
            .map_or(Value::Null, |v| json!(v));
        if let Ok((code, _, body)) = balancer.fetch_bytes(&backend, "/metrics", 5.0).await {
            if (200..300).contains(&code) {
                let text = String::from_utf8_lossy(&body);
                out["metrics"] = json!(text.contains("vllm:") || text.contains("lmstudio:"));
            }
        }
    }
    out["latency_ms"] = json!(started.elapsed().as_millis() as u64);
    axum::Json(out).into_response()
}

#[derive(Deserialize)]
struct PutConfigBody {
    config: Value,
    #[serde(default)]
    apply: bool,
}

async fn admin_put_config(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::Json(body): axum::Json<PutConfigBody>,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    // The browser only ever sees masked secrets; put the real values back
    // when the editor did not change them. With a shared store the live
    // snapshot is the truth, not the file.
    let mut incoming = body.config;
    let current: Value = if let Some(store) = balancer.store.as_ref() {
        let mut live = balancer.cfg.clone();
        apply_snapshot_to_cfg(&mut live, &store.snapshot());
        serde_json::to_value(&live).unwrap_or(Value::Null)
    } else {
        read_config_checked(&balancer.config_path).0
    };
    restore_secrets(&mut incoming, &current);
    let cfg: Config = match serde_json::from_value(incoming.clone()) {
        Ok(cfg) => cfg,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                axum::Json(
                    json!({"ok": false, "errors": [format!("config does not parse: {err}")]}),
                ),
            )
                .into_response()
        }
    };
    let errors = validate_config(&cfg);
    if !errors.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            axum::Json(json!({"ok": false, "errors": errors})),
        )
            .into_response();
    }
    // Store mode: the bucket is the fleet's source of truth. Write only what
    // changed; every balancer (this one included) applies it through the
    // watch, so no restart is needed for anything but the listen address.
    if let Some(store) = balancer.store.as_ref() {
        let writes = match store.sync_config(&cfg).await {
            Ok(writes) => writes,
            Err(err) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    axum::Json(
                        json!({"ok": false, "error": format!("store write failed: {err:#}")}),
                    ),
                )
                    .into_response()
            }
        };
        let bootstrap_restart = cfg.listen != balancer.cfg.listen || cfg.port != balancer.cfg.port;
        if !balancer.config_path.as_os_str().is_empty() {
            if let Ok(text) = serde_json::to_string_pretty(&incoming) {
                let _ = backup_config(&balancer.config_path);
                let _ = atomic_write(&balancer.config_path, &text);
            }
        }
        balancer.audit(
            "config_saved",
            json!({"store": true, "writes": writes, "apply": body.apply}),
        );
        if bootstrap_restart && body.apply {
            schedule_restart();
        }
        return axum::Json(json!({
            "ok": true,
            "saved": true,
            "store": true,
            "writes": writes,
            "restarting": bootstrap_restart && body.apply,
            "message": if bootstrap_restart {
                "saved; the listen address needs a restart"
            } else if writes == 0 {
                "no changes"
            } else {
                "saved to the shared store; every balancer applies it within a second"
            },
        }))
        .into_response();
    }
    if balancer.config_path.as_os_str().is_empty() {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(json!({"ok": false, "error": "no config path (started without --config)"})),
        )
            .into_response();
    }
    let backup = match backup_config(&balancer.config_path) {
        Ok(b) => b,
        Err(err) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                axum::Json(json!({"ok": false, "error": format!("backup failed: {err}")})),
            )
                .into_response()
        }
    };
    let text = match serde_json::to_string_pretty(&incoming) {
        Ok(text) => text,
        Err(err) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                axum::Json(json!({"ok": false, "error": format!("serialize failed: {err}")})),
            )
                .into_response()
        }
    };
    if let Err(err) = atomic_write(&balancer.config_path, &text) {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(json!({"ok": false, "error": format!("write failed: {err}")})),
        )
            .into_response();
    }
    balancer.audit(
        "config_saved",
        json!({"apply": body.apply, "backup": backup}),
    );
    if body.apply {
        schedule_restart();
    }
    axum::Json(json!({
        "ok": true,
        "saved": true,
        "restarting": body.apply,
        "backup": backup,
        "message": if body.apply {
            "config saved; restarting the balancer"
        } else {
            "config saved; restart the balancer to apply it"
        }
    }))
    .into_response()
}

/// OS randomness without a new dependency (tokens and ids only).
fn random_hex(bytes: usize) -> String {
    use std::io::Read;
    let mut buffer = vec![0u8; bytes];
    if let Ok(mut file) = std::fs::File::open("/dev/urandom") {
        let _ = file.read_exact(&mut buffer);
    }
    buffer.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Distinguishes an absent field from an explicit `null` in a
/// create-or-update body: absent (`None`) keeps the stored value,
/// `null`/`{}` (`Some(None)`/`Some(Some(empty))`) clears it.
fn present_or_null<'de, D, T>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer).map(Some)
}

#[derive(Deserialize)]
struct UserBody {
    name: String,
    #[serde(default)]
    display: Option<String>,
    #[serde(default)]
    note: Option<String>,
    #[serde(default = "default_enabled")]
    enabled: bool,
    /// Per-model lane caps. Absent = keep the stored map (so toggling a user
    /// does not wipe its caps); an empty object or null clears it.
    #[serde(default, deserialize_with = "present_or_null")]
    model_lanes: Option<Option<BTreeMap<String, u32>>>,
}

fn default_enabled() -> bool {
    true
}

#[derive(Deserialize)]
struct TokenCreate {
    #[serde(default)]
    user: Option<String>,
    #[serde(default)]
    note: Option<String>,
    #[serde(default)]
    models: Vec<String>,
    #[serde(default)]
    backends: Vec<String>,
    #[serde(default)]
    rpm: Option<u32>,
    #[serde(default)]
    concurrency: Option<u32>,
    #[serde(default)]
    model_lanes: Option<BTreeMap<String, u32>>,
    #[serde(default)]
    daily_tokens: Option<u64>,
    #[serde(default)]
    monthly_tokens: Option<u64>,
    #[serde(default)]
    admin: bool,
}

#[derive(Deserialize, Default)]
struct TokenPatch {
    #[serde(default)]
    enabled: Option<bool>,
    #[serde(default)]
    note: Option<String>,
    #[serde(default)]
    user: Option<String>,
    #[serde(default)]
    models: Option<Vec<String>>,
    #[serde(default)]
    backends: Option<Vec<String>>,
    /// 0 clears a limit.
    #[serde(default)]
    rpm: Option<u32>,
    #[serde(default)]
    concurrency: Option<u32>,
    /// Per-model lane caps; an empty object clears every token-level cap.
    #[serde(default)]
    model_lanes: Option<BTreeMap<String, u32>>,
    #[serde(default)]
    daily_tokens: Option<u64>,
    #[serde(default)]
    monthly_tokens: Option<u64>,
    #[serde(default)]
    admin: Option<bool>,
}

fn no_store() -> Response {
    (
        StatusCode::CONFLICT,
        axum::Json(json!({"ok": false, "error": "this balancer runs without a shared store: users and tokens need one"})),
    )
        .into_response()
}

/// Users and tokens as the fleet sees them (hashes never leave the store).
async fn admin_users(State(balancer): State<Arc<Balancer>>, headers: HeaderMap) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let Some(store) = balancer.store.as_ref() else {
        return no_store();
    };
    let snapshot = store.snapshot();
    let day = utc_day();
    let month = utc_month();
    // Live lane counters for the whole fleet (KV), keyed by subject (`u:user`,
    // `t:token`, `a:ip`) — the "lanes now" columns and the anonymous hint. A
    // store error falls back to this balancer's local counters.
    let lanes_now = match store.lane_usage().await {
        Ok(usage) => usage,
        Err(_) => balancer.lane_usage(),
    };
    // A token's live view: its per-model lanes plus its fleet-wide
    // concurrency slot (subject `c:<id>`).
    let token_lanes_now = |id: &str| -> BTreeMap<String, u32> {
        let mut merged: BTreeMap<String, u32> = lanes_now
            .get(&format!("t:{id}"))
            .cloned()
            .unwrap_or_default();
        if let Some(concurrency) = lanes_now.get(&format!("c:{id}")) {
            let total: u32 = concurrency.values().copied().sum();
            if total > 0 {
                merged.insert("concurrency".to_string(), total);
            }
        }
        merged
    };
    let users: Vec<Value> = snapshot
        .users
        .values()
        .map(|user| {
            let tokens: Vec<Value> = snapshot
                .tokens
                .values()
                .filter(|token| token.user.as_deref() == Some(user.name.as_str()))
                .map(|token| {
                    json!({
                        "id": token.id,
                        "hint": token.hint,
                        "enabled": token.enabled,
                        "note": token.note,
                        "last_used": token.last_used,
                        "models": token.models,
                        "backends": token.backends,
                        "rpm": token.rpm,
                        "concurrency": token.concurrency,
                        "model_lanes": token.model_lanes,
                        "lanes_now": token_lanes_now(&token.id),
                        "daily_tokens": token.daily_tokens,
                        "monthly_tokens": token.monthly_tokens,
                        "admin": token.admin,
                        "day": { "tokens": snapshot.usage_total(&token.id, &day).tokens(), "requests": snapshot.usage_total(&token.id, &day).requests },
                        "month": { "tokens": snapshot.usage_total(&token.id, &month).tokens(), "requests": snapshot.usage_total(&token.id, &month).requests },
                    })
                })
                .collect();
            json!({
                "name": user.name,
                "display": user.display,
                "note": user.note,
                "enabled": user.enabled,
                "model_lanes": user.model_lanes,
                "lanes_now": lanes_now.get(&format!("u:{}", user.name)),
                "tokens": tokens,
            })
        })
        .collect();
    let orphan_tokens: Vec<Value> = snapshot
        .tokens
        .values()
        .filter(|token| {
            token.user.is_none()
                || !snapshot
                    .users
                    .contains_key(token.user.as_deref().unwrap_or(""))
        })
        .map(|token| {
            json!({
                "id": token.id,
                "hint": token.hint,
                "user": token.user,
                "enabled": token.enabled,
                "note": token.note,
                "last_used": token.last_used,
                "models": token.models,
                "backends": token.backends,
                "rpm": token.rpm,
                "concurrency": token.concurrency,
                "model_lanes": token.model_lanes,
                "lanes_now": token_lanes_now(&token.id),
                "daily_tokens": token.daily_tokens,
                "monthly_tokens": token.monthly_tokens,
                "admin": token.admin,
                "day": { "tokens": snapshot.usage_total(&token.id, &day).tokens(), "requests": snapshot.usage_total(&token.id, &day).requests },
                "month": { "tokens": snapshot.usage_total(&token.id, &month).tokens(), "requests": snapshot.usage_total(&token.id, &month).requests },
            })
        })
        .collect();
    let anonymous_lanes: Vec<Value> = lanes_now
        .iter()
        .filter_map(|(subject, pools)| {
            let ip = subject.strip_prefix("a:")?;
            Some((ip.to_string(), pools))
        })
        .flat_map(|(ip, pools)| {
            pools
                .iter()
                .map(move |(pool, lanes)| json!({"ip": ip.clone(), "model": pool, "lanes": lanes}))
        })
        .collect();
    axum::Json(json!({
        "ok": true,
        "auth_mode": snapshot.settings.auth_mode.clone().unwrap_or_else(|| "open".into()),
        "model_lanes": snapshot.settings.model_lanes,
        "model_lanes_default": snapshot.settings.model_lanes_default,
        "model_lanes_total": snapshot.settings.model_lanes_total,
        "model_lanes_total_default": snapshot.settings.model_lanes_total_default,
        "model_lanes_total_now": lanes_now.get("m"),
        "lane_store_policy": snapshot
            .settings
            .lane_store_policy
            .clone()
            .unwrap_or_else(|| "local".into()),
        "lane_store_degraded": balancer.lane_store_degraded(),
        "anonymous_lanes": anonymous_lanes,
        "users": users,
        "unassigned": orphan_tokens,
        "day": day,
        "month": month,
    }))
    .into_response()
}

async fn admin_user_save(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::Json(body): axum::Json<UserBody>,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let Some(store) = balancer.store.as_ref() else {
        return no_store();
    };
    let name = body.name.trim().to_string();
    if name.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            axum::Json(json!({"ok": false, "error": "a user needs a name"})),
        )
            .into_response();
    }
    // Editing an existing user keeps its creation date. The lane map is only
    // touched when the request carries it: an absent field keeps the stored
    // map (a plain enable/disable must not wipe the caps), while `null` or an
    // empty object clears it.
    let previous = store.snapshot().users.get(&name).cloned();
    let model_lanes = match body.model_lanes {
        None => previous.as_ref().and_then(|user| user.model_lanes.clone()),
        Some(Some(lanes)) if !lanes.is_empty() => Some(lanes),
        Some(_) => None,
    };
    let user = store::UserCfg {
        name: name.clone(),
        display: body.display,
        note: body.note,
        enabled: body.enabled,
        model_lanes,
        created_at: previous
            .as_ref()
            .and_then(|user| user.created_at.clone())
            .or_else(|| Some(utc_day())),
    };
    match store.put_user(&user).await {
        Ok(_) => {
            balancer.audit("user_saved", json!({"name": name}));
            axum::Json(json!({"ok": true, "name": user.name})).into_response()
        }
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(json!({"ok": false, "error": format!("store: {err:#}")})),
        )
            .into_response(),
    }
}

async fn admin_user_delete(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::extract::Path(name): axum::extract::Path<String>,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let Some(store) = balancer.store.as_ref() else {
        return no_store();
    };
    match store.delete_user(&name).await {
        Ok(()) => {
            balancer.audit("user_deleted", json!({"name": name}));
            axum::Json(json!({"ok": true})).into_response()
        }
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(json!({"ok": false, "error": format!("store: {err:#}")})),
        )
            .into_response(),
    }
}

/// Create a token: the secret is generated here, stored as sha256 and shown
/// exactly once in the response.
async fn admin_token_create(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::Json(body): axum::Json<TokenCreate>,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let Some(store) = balancer.store.as_ref() else {
        return no_store();
    };
    let secret = format!("ib_{}", random_hex(32));
    let hint = token_hint(&secret);
    let token = store::TokenCfg {
        id: random_hex(8),
        user: body.user,
        note: body.note,
        enabled: true,
        hash: hash_secret(&secret),
        hint: hint.clone(),
        models: body.models,
        backends: body.backends,
        model_lanes: body.model_lanes.filter(|lanes| !lanes.is_empty()),
        rpm: body.rpm.filter(|value| *value > 0),
        concurrency: body.concurrency.filter(|value| *value > 0),
        daily_tokens: body.daily_tokens.filter(|value| *value > 0),
        monthly_tokens: body.monthly_tokens.filter(|value| *value > 0),
        admin: body.admin,
        created_at: Some(utc_day()),
        last_used: None,
    };
    match store.put_token(&token).await {
        Ok(_) => {
            balancer.audit("token_created", json!({"id": token.id, "user": token.user}));
            axum::Json(json!({
                "ok": true,
                "id": token.id,
                "hint": hint,
                "token": secret,
                "message": "store this token now: it is not shown again",
            }))
            .into_response()
        }
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(json!({"ok": false, "error": format!("store: {err:#}")})),
        )
            .into_response(),
    }
}

async fn admin_token_patch(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::extract::Path(id): axum::extract::Path<String>,
    axum::Json(body): axum::Json<TokenPatch>,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let Some(store) = balancer.store.as_ref() else {
        return no_store();
    };
    let Some(mut token) = store.snapshot().tokens.get(&id).cloned() else {
        return (
            StatusCode::NOT_FOUND,
            axum::Json(json!({"ok": false, "error": "unknown token"})),
        )
            .into_response();
    };
    if let Some(enabled) = body.enabled {
        token.enabled = enabled;
    }
    if let Some(note) = body.note {
        token.note = Some(note);
    }
    if let Some(user) = body.user {
        token.user = (!user.is_empty()).then_some(user);
    }
    if let Some(models) = body.models {
        token.models = models;
    }
    if let Some(backends) = body.backends {
        token.backends = backends;
    }
    if let Some(value) = body.rpm {
        token.rpm = (value > 0).then_some(value);
    }
    if let Some(value) = body.concurrency {
        token.concurrency = (value > 0).then_some(value);
    }
    if let Some(lanes) = body.model_lanes {
        token.model_lanes = (!lanes.is_empty()).then_some(lanes);
    }
    if let Some(value) = body.daily_tokens {
        token.daily_tokens = (value > 0).then_some(value);
    }
    if let Some(value) = body.monthly_tokens {
        token.monthly_tokens = (value > 0).then_some(value);
    }
    if let Some(admin) = body.admin {
        token.admin = admin;
    }
    match store.put_token(&token).await {
        Ok(_) => {
            balancer.audit("token_updated", json!({"id": token.id}));
            axum::Json(json!({"ok": true})).into_response()
        }
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(json!({"ok": false, "error": format!("store: {err:#}")})),
        )
            .into_response(),
    }
}

/// Replace a token's secret, keeping its id, limits and history.
async fn admin_token_rotate(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::extract::Path(id): axum::extract::Path<String>,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let Some(store) = balancer.store.as_ref() else {
        return no_store();
    };
    let Some(mut token) = store.snapshot().tokens.get(&id).cloned() else {
        return (
            StatusCode::NOT_FOUND,
            axum::Json(json!({"ok": false, "error": "unknown token"})),
        )
            .into_response();
    };
    let secret = format!("ib_{}", random_hex(32));
    let hint = token_hint(&secret);
    token.hash = hash_secret(&secret);
    token.hint = hint.clone();
    match store.put_token(&token).await {
        Ok(_) => {
            balancer.audit("token_rotated", json!({"id": token.id}));
            axum::Json(json!({
                "ok": true,
                "id": token.id,
                "hint": hint,
                "token": secret,
                "message": "the previous secret stops working now",
            }))
            .into_response()
        }
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(json!({"ok": false, "error": format!("store: {err:#}")})),
        )
            .into_response(),
    }
}

async fn admin_token_delete(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::extract::Path(id): axum::extract::Path<String>,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let Some(store) = balancer.store.as_ref() else {
        return no_store();
    };
    match store.delete_token(&id).await {
        Ok(()) => {
            balancer.audit("token_deleted", json!({"id": id}));
            axum::Json(json!({"ok": true})).into_response()
        }
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(json!({"ok": false, "error": format!("store: {err:#}")})),
        )
            .into_response(),
    }
}

#[derive(Deserialize)]
struct AuthModeBody {
    mode: String,
}

/// Switch client authentication between open and token-required, fleet-wide.
async fn admin_auth_mode(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::Json(body): axum::Json<AuthModeBody>,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let mode = body.mode.trim().to_ascii_lowercase();
    if mode != "open" && mode != "token" {
        return (
            StatusCode::BAD_REQUEST,
            axum::Json(json!({"ok": false, "error": "mode must be open or token"})),
        )
            .into_response();
    }
    let Some(store) = balancer.store.as_ref() else {
        return no_store();
    };
    let mut settings = store.snapshot().settings;
    settings.auth_mode = Some(mode.clone());
    match store.put_settings(&settings).await {
        Ok(_) => {
            balancer.audit("auth_mode", json!({"mode": mode}));
            axum::Json(json!({"ok": true, "auth_mode": mode})).into_response()
        }
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(json!({"ok": false, "error": format!("store: {err:#}")})),
        )
            .into_response(),
    }
}

#[derive(Deserialize)]
struct ModelLanesBody {
    /// Cap for models without a per-model entry; 0 = unlimited.
    #[serde(default, rename = "default")]
    default_lanes: Option<u32>,
    /// `model -> max concurrent lanes per user`.
    #[serde(default)]
    models: BTreeMap<String, u32>,
    /// `model -> max concurrent lanes for the whole fleet` (all users).
    #[serde(default)]
    totals: BTreeMap<String, u32>,
    /// Total cap for models without a `totals` entry; 0 = unlimited.
    #[serde(default)]
    total_default: Option<u32>,
    /// What to do when the counter store is unreachable: `local` | `closed`.
    #[serde(default)]
    policy: Option<String>,
}

/// Fleet-wide lane caps: the fleet ceiling per model (`totals`) and the default
/// per user per model (`models`). A user's own map and a token's map override
/// the per-user values; the change applies to every balancer at once.
async fn admin_model_lanes(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::Json(body): axum::Json<ModelLanesBody>,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let Some(store) = balancer.store.as_ref() else {
        return no_store();
    };
    let mut settings = store.snapshot().settings;
    settings.model_lanes = (!body.models.is_empty()).then_some(body.models);
    settings.model_lanes_default = body.default_lanes.filter(|limit| *limit > 0);
    settings.model_lanes_total = (!body.totals.is_empty()).then_some(body.totals);
    settings.model_lanes_total_default = body.total_default.filter(|limit| *limit > 0);
    if let Some(policy) = body.policy.as_deref() {
        let policy = policy.trim().to_ascii_lowercase();
        if policy != "local" && policy != "closed" {
            return (
                StatusCode::BAD_REQUEST,
                axum::Json(json!({"ok": false, "error": "policy must be local or closed"})),
            )
                .into_response();
        }
        settings.lane_store_policy = Some(policy);
    }
    match store.put_settings(&settings).await {
        Ok(_) => {
            balancer.audit(
                "model_lanes",
                json!({
                    "models": settings.model_lanes,
                    "default": settings.model_lanes_default,
                    "totals": settings.model_lanes_total,
                    "total_default": settings.model_lanes_total_default,
                    "policy": settings.lane_store_policy,
                }),
            );
            axum::Json(json!({
                "ok": true,
                "model_lanes": settings.model_lanes,
                "model_lanes_default": settings.model_lanes_default,
                "model_lanes_total": settings.model_lanes_total,
                "model_lanes_total_default": settings.model_lanes_total_default,
                "lane_store_policy": settings.lane_store_policy,
            }))
            .into_response()
        }
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(json!({"ok": false, "error": format!("store: {err:#}")})),
        )
            .into_response(),
    }
}

/// The shared store as this balancer sees it: connection state plus the live
/// snapshot (backend names and settings) so the admin can show what the fleet
/// agrees on right now.
async fn admin_store(State(balancer): State<Arc<Balancer>>, headers: HeaderMap) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let Some(store) = balancer.store.as_ref() else {
        return axum::Json(json!({"ok": true, "enabled": false})).into_response();
    };
    let snapshot = store.snapshot();
    axum::Json(json!({
        "ok": true,
        "enabled": true,
        "status": store.status(),
        "backends": snapshot.backend_order(),
        "settings": snapshot.settings,
    }))
    .into_response()
}

async fn admin_restart(State(balancer): State<Arc<Balancer>>, headers: HeaderMap) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    balancer.audit("restart", json!({}));
    schedule_restart();
    axum::Json(json!({"ok": true, "restarting": true})).into_response()
}

#[derive(Deserialize)]
struct DrainBody {
    name: String,
    #[serde(default)]
    drain: bool,
}

async fn admin_drain(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::Json(body): axum::Json<DrainBody>,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let Some(backend) = balancer.backend(&body.name) else {
        return (
            StatusCode::NOT_FOUND,
            axum::Json(json!({"ok": false, "error": "unknown node"})),
        )
            .into_response();
    };
    backend.draining.store(body.drain, Ordering::Relaxed);
    balancer.audit("drain", json!({"name": body.name, "drain": body.drain}));
    axum::Json(json!({"ok": true, "name": body.name, "draining": body.drain})).into_response()
}

#[derive(Deserialize)]
struct EnableBody {
    name: String,
    enabled: bool,
}

/// Persistent enable/disable. The running gate changes immediately and the
/// config file is rewritten, so the state survives a restart; no restart is
/// needed for this field.
async fn admin_enable(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::Json(body): axum::Json<EnableBody>,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let Some(backend) = balancer.backend(&body.name) else {
        return (
            StatusCode::NOT_FOUND,
            axum::Json(json!({"ok": false, "error": "unknown node"})),
        )
            .into_response();
    };
    backend.enabled.store(body.enabled, Ordering::Relaxed);
    let mut persisted = false;
    if let Some(store) = balancer.store.as_ref() {
        if let Some(mut row) = store.snapshot().backends.get(&body.name).cloned() {
            row.enabled = body.enabled;
            persisted = store.put_backend(&row).await.is_ok();
        }
    } else if !balancer.config_path.as_os_str().is_empty() {
        let (mut current, _) = read_config_checked(&balancer.config_path);
        if let Some(rows) = current.get_mut("backends").and_then(Value::as_array_mut) {
            for row in rows {
                if row.get("name").and_then(Value::as_str) == Some(body.name.as_str()) {
                    if let Some(map) = row.as_object_mut() {
                        map.insert("enabled".to_string(), json!(body.enabled));
                    }
                }
            }
        }
        if let Ok(text) = serde_json::to_string_pretty(&current) {
            let _ = backup_config(&balancer.config_path);
            persisted = atomic_write(&balancer.config_path, &text).is_ok();
        }
    }
    balancer.audit(
        "node_enabled",
        json!({"name": body.name, "enabled": body.enabled, "persisted": persisted}),
    );
    axum::Json(json!({
        "ok": true,
        "name": body.name,
        "enabled": body.enabled,
        "persisted": persisted,
    }))
    .into_response()
}

#[derive(Deserialize)]
struct PauseBody {
    #[serde(default)]
    paused: bool,
}

async fn admin_pause(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::Json(body): axum::Json<PauseBody>,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    balancer.paused.store(body.paused, Ordering::Relaxed);
    balancer.audit("pause", json!({"paused": body.paused}));
    axum::Json(json!({"ok": true, "paused": body.paused})).into_response()
}

async fn admin_clear_sticky(State(balancer): State<Arc<Balancer>>, headers: HeaderMap) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    balancer.sticky.write().await.clear();
    balancer.audit("sticky_clear", json!({}));
    axum::Json(json!({"ok": true, "message": "sticky conversations cleared"})).into_response()
}

async fn admin_backups(State(balancer): State<Arc<Balancer>>, headers: HeaderMap) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    axum::Json(json!({"ok": true, "backups": list_backups(&balancer.config_path)})).into_response()
}

#[derive(Deserialize)]
struct RollbackBody {
    file: String,
}

async fn admin_rollback(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::Json(body): axum::Json<RollbackBody>,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let name = std::path::Path::new(&body.file)
        .file_name()
        .map(|n| n.to_string_lossy().to_string())
        .unwrap_or_default();
    if !name.starts_with("config.json.bak-") {
        return (
            StatusCode::BAD_REQUEST,
            axum::Json(json!({"ok": false, "error": "not a config backup"})),
        )
            .into_response();
    }
    let path = balancer.config_path.with_file_name(&name);
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(err) => {
            return (
                StatusCode::NOT_FOUND,
                axum::Json(json!({"ok": false, "error": format!("read failed: {err}")})),
            )
                .into_response()
        }
    };
    let cfg: Config = match serde_json::from_str(&text) {
        Ok(cfg) => cfg,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                axum::Json(json!({"ok": false, "error": format!("backup does not parse: {err}")})),
            )
                .into_response()
        }
    };
    let errors = validate_config(&cfg);
    if !errors.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            axum::Json(json!({"ok": false, "errors": errors})),
        )
            .into_response();
    }
    let _ = backup_config(&balancer.config_path);
    if let Err(err) = atomic_write(&balancer.config_path, &text) {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(json!({"ok": false, "error": format!("write failed: {err}")})),
        )
            .into_response();
    }
    balancer.audit("rollback", json!({"file": name}));
    schedule_restart();
    axum::Json(json!({"ok": true, "restarting": true, "restored": name})).into_response()
}

async fn admin_diagnostics(State(balancer): State<Arc<Balancer>>, headers: HeaderMap) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let states = balancer.states.read().await;
    let mut backends = Vec::new();
    let backend_list = balancer.backends();
    for b in &backend_list {
        let s = states.get(&b.name).cloned().unwrap_or_default();
        backends.push(json!({
            "name": b.name,
            "up": s.up,
            "enabled": balancer.enabled(&b.name),
            "draining": balancer.draining(&b.name),
            "inflight": balancer.inflight(&b.name),
            "serving": s.serving,
            "models": s.models,
            "max_context": s.max_context,
            "checked_ago_s": s.checked_at.map(|t| t.elapsed().as_secs_f64()),
            "error": s.error,
        }));
    }
    axum::Json(json!({
        "ok": true,
        "version": env!("CARGO_PKG_VERSION"),
        "uptime_s": balancer.started.elapsed().as_secs(),
        "queue_waiting": balancer.queued_here.load(Ordering::Relaxed),
        "sticky_conversations": balancer.sticky.read().await.len(),
        "paused": balancer.paused(),
        "config_path": balancer.config_path.display().to_string(),
        "config_exists": balancer.config_path.exists(),
        "backups": list_backups(&balancer.config_path).len(),
        "admin_password_set": balancer
            .cfg
            .admin_password
            .as_deref()
            .is_some_and(|password| !password.is_empty()),
        "admin_log": balancer.admin_log.lock().map(|q| q.iter().cloned().collect::<Vec<_>>()).unwrap_or_default(),
        "backends": backends,
    }))
    .into_response()
}

/// `hw_url` local provider: CPU/RAM from /proc and GPUs from nvidia-smi.
/// The previous sample is kept so CPU% is a delta, not a lifetime average.
static HW_CPU: Mutex<Option<(Instant, u64, u64)>> = Mutex::new(None);

fn read_cpu_percent() -> f64 {
    let Ok(text) = std::fs::read_to_string("/proc/stat") else {
        return 0.0;
    };
    let Some(line) = text.lines().next() else {
        return 0.0;
    };
    let values: Vec<u64> = line
        .split_whitespace()
        .skip(1)
        .filter_map(|v| v.parse().ok())
        .collect();
    if values.len() < 4 {
        return 0.0;
    }
    let idle = values[3] + values.get(4).copied().unwrap_or(0);
    let total: u64 = values.iter().sum();
    let now = Instant::now();
    let Ok(mut prev) = HW_CPU.lock() else {
        return 0.0;
    };
    let pct = match *prev {
        Some((at, old_total, old_idle)) if total > old_total && now > at => {
            let dt = (total - old_total) as f64;
            let di = idle.saturating_sub(old_idle) as f64;
            ((dt - di).max(0.0) / dt * 100.0).clamp(0.0, 100.0)
        }
        _ => 0.0,
    };
    *prev = Some((now, total, idle));
    pct
}

fn read_memory() -> (u64, u64) {
    let Ok(text) = std::fs::read_to_string("/proc/meminfo") else {
        return (0, 0);
    };
    let mut total = 0u64;
    let mut available = 0u64;
    for line in text.lines() {
        let Some((key, value)) = line.split_once(':') else {
            continue;
        };
        let kb = value
            .split_whitespace()
            .next()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0);
        match key {
            "MemTotal" => total = kb,
            "MemAvailable" => available = kb,
            _ => {}
        }
    }
    (total.saturating_sub(available) * 1024, total * 1024)
}

fn read_gpus() -> Vec<Value> {
    let output = std::process::Command::new("nvidia-smi")
        .args([
            "--query-gpu=index,name,utilization.gpu,memory.used,memory.total,temperature.gpu,power.draw",
            "--format=csv,noheader,nounits",
        ])
        .output();
    let Ok(output) = output else {
        return Vec::new();
    };
    if !output.status.success() {
        return Vec::new();
    }
    let mut gpus = Vec::new();
    for line in String::from_utf8_lossy(&output.stdout).lines() {
        let fields: Vec<&str> = line.split(',').map(str::trim).collect();
        if fields.len() < 7 {
            continue;
        }
        let number = |s: &str| s.parse::<f64>().ok();
        gpus.push(json!({
            "index": fields[0].parse::<u64>().unwrap_or(0),
            "name": fields[1],
            "util": number(fields[2]),
            "mem_used": number(fields[3]).map(|v| (v * 1_048_576.0) as u64),
            "mem_total": number(fields[4]).map(|v| (v * 1_048_576.0) as u64),
            "temp": number(fields[5]),
            "power": number(fields[6]),
        }));
    }
    gpus
}

fn read_local_hw() -> Value {
    let (ram_used, ram_total) = read_memory();
    let cpu = read_cpu_percent();
    let gpus = read_gpus();
    let util: Vec<f64> = gpus
        .iter()
        .filter_map(|g| g.get("util").and_then(Value::as_f64))
        .collect();
    let temps: Vec<f64> = gpus
        .iter()
        .filter_map(|g| g.get("temp").and_then(Value::as_f64))
        .collect();
    let powers: Vec<f64> = gpus
        .iter()
        .filter_map(|g| g.get("power").and_then(Value::as_f64))
        .collect();
    let mem_used: u64 = gpus
        .iter()
        .filter_map(|g| g.get("mem_used").and_then(Value::as_u64))
        .sum();
    let mem_total: u64 = gpus
        .iter()
        .filter_map(|g| g.get("mem_total").and_then(Value::as_u64))
        .sum();
    json!({
        "cpu": cpu,
        "ram_used": ram_used,
        "ram_total": ram_total,
        "gpu_util": if util.is_empty() { 0.0 } else { util.iter().sum::<f64>() / util.len() as f64 },
        "gpu_temp": temps.iter().copied().fold(0.0f64, f64::max),
        "gpu_power": powers.iter().sum::<f64>(),
        "gpu_mem_used": mem_used,
        "gpu_mem_total": mem_total,
        "gpus": gpus,
        "skin_temp": Value::Null,
    })
}

async fn local_hw_handler() -> axum::Json<Value> {
    let value = tokio::task::spawn_blocking(read_local_hw)
        .await
        .unwrap_or_else(|_| json!({}));
    axum::Json(value)
}

/// True when a vLLM backend's KV pool is at or above the admission threshold.
fn kv_full(s: &BackendState) -> bool {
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
fn parse_sidecar_payload(value: Value) -> (Option<Vec<Value>>, Option<(f64, f64)>) {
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
fn prom_label_value(text: &str, name: &str, key: &str) -> Option<String> {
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
fn vllm_kv_capacity_from_metrics(text: &str) -> Option<u32> {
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
fn engine_capacity_from_health(value: &Value) -> Option<u32> {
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
fn engine_capacity_from_hardware(value: &Value) -> Option<u32> {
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

/// Sum all samples of one Prometheus metric family from the `/metrics` text.
/// Gauges like `vllm:num_requests_running{engine="0",...}` appear once per
/// label-set; counters like `..._total` also appear once per label-set, and
/// the aggregate over labels is what the balancer needs.
fn prom_sum(text: &str, name: &str) -> Option<f64> {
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
fn prom_max(text: &str, name: &str) -> Option<f64> {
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
fn prom_labeled_sum(text: &str, name: &str, label: &str) -> Option<f64> {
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
fn est_prompt_tokens(body: &[u8]) -> u32 {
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
fn model_ids(value: &Value) -> Vec<String> {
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
fn body_model(body: &[u8]) -> Option<String> {
    serde_json::from_slice::<Value>(body)
        .ok()?
        .get("model")
        .and_then(Value::as_str)
        .filter(|m| !m.is_empty())
        .map(str::to_string)
}

/// `host:port` of an HTTP(S) URL, for the reachability probe a cloud node
/// needs when it has no `/v1/models`.
fn url_host_port(base_url: &str) -> Option<(String, u16)> {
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
async fn tcp_reachable(base_url: &str) -> bool {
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
fn remap_model_body(body: &[u8], map: &HashMap<String, String>) -> Option<Vec<u8>> {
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
fn body_needs_vision(body: &[u8]) -> bool {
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

fn conversation_key(headers: &HeaderMap, body: &[u8]) -> Option<String> {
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

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

// ── HTTP ────────────────────────────────────────────────────────────────
async fn health_handler(State(balancer): State<Arc<Balancer>>) -> Response {
    let health = balancer.health().await;
    let code = if health.get("ok").and_then(Value::as_bool).unwrap_or(false) {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (code, axum::Json(health)).into_response()
}

async fn proxy_handler(
    State(balancer): State<Arc<Balancer>>,
    axum::extract::ConnectInfo(peer): axum::extract::ConnectInfo<std::net::SocketAddr>,
    req: Request,
) -> Response {
    let started = Instant::now();
    let (parts, body) = req.into_parts();
    let body = match axum::body::to_bytes(body, MAX_BODY_BYTES).await {
        Ok(bytes) => bytes,
        Err(err) => return (StatusCode::PAYLOAD_TOO_LARGE, format!("body: {err}")).into_response(),
    };
    let key = conversation_key(&parts.headers, &body);
    let req_model = body_model(&body);
    let path = parts
        .uri
        .path_and_query()
        .map(|p| p.as_str().to_string())
        .unwrap_or_else(|| parts.uri.path().to_string());
    let infer = parts.uri.path().starts_with("/v1/") && !parts.uri.path().starts_with("/v1/models");
    // Identity is resolved for every path: a token that does not match is an
    // error even on discovery, and the log row carries it either way.
    let identity = match balancer.identify(&parts.headers) {
        Ok(identity) => identity,
        Err(response) => return response,
    };
    let ctx = RequestContext {
        identity: RequestIdentity {
            client_ip: client_ip(&parts.headers, Some(peer), balancer.trust_forwarded_for()),
            user: identity.as_ref().and_then(|i| i.token.user.clone()),
            token_id: identity.as_ref().map(|i| i.token.id.clone()),
            token_hint: identity.as_ref().map(|i| i.token.hint.clone()),
        },
        usage: identity.as_ref().map(|identity| UsageSink {
            map: Arc::clone(&balancer.usage_local),
            token: identity.token.id.clone(),
            day: utc_day(),
            month: utc_month(),
        }),
    };
    // Anonymous lane caps key on the TCP peer only: X-Forwarded-For is
    // client-controlled (a prepended value would hand out a fresh lane pool
    // per request). Behind a local reverse proxy all anonymous callers then
    // share one pool per model, which is the safe direction.
    let lane_ip = Some(peer.ip().to_string());
    if !infer {
        // A cluster with more than one model answers discovery itself: the
        // client must see every model the fleet serves, not just the first
        // backend's list.
        if parts.uri.path() == "/v1/models" && parts.method == axum::http::Method::GET {
            let ids = balancer.served_models().await;
            if !ids.is_empty() {
                let data: Vec<Value> = ids
                    .iter()
                    .map(|id| json!({ "id": id, "object": "model", "created": 0, "owned_by": "inference-balancer" }))
                    .collect();
                return axum::Json(json!({ "object": "list", "data": data })).into_response();
            }
        }
        // Discovery (/v1/models) and unknown paths are not load: walk the
        // backends in config order without reserving a slot, so they keep
        // answering while the fleet is fully busy.
        let mut last_error = String::from("no backend");
        let backend_list = balancer.backends();
        for backend in backend_list.iter().filter(|b| balancer.enabled(&b.name)) {
            match forward(
                &balancer,
                &backend.name,
                &parts,
                &body,
                &path,
                started,
                &ctx,
            )
            .await
            {
                // relay()'s LogGuard logs the request once the body finishes;
                // no duplicate entry here.
                Ok((response, _status)) => return response,
                Err(err) => last_error = format!("{}: {err}", backend.name),
            }
        }
        return (
            StatusCode::BAD_GATEWAY,
            axum::Json(
                json!({ "error": { "message": format!("all backends failed ({last_error})") } }),
            ),
        )
            .into_response();
    }

    // Inference request: the hard gate. Wait for a backend with a free slot;
    // the engine never sees more concurrent requests than it has slots.
    // Token limits are checked before any slot is reserved, so a throttled
    // client costs the fleet nothing.
    if let Some(identity) = identity.as_ref() {
        if let Err(response) = balancer.admit(identity, req_model.as_deref()) {
            return response;
        }
    }
    let allowed: Option<HashSet<String>> = identity.as_ref().and_then(|identity| {
        (!identity.token.backends.is_empty())
            .then(|| identity.token.backends.iter().cloned().collect())
    });
    // The per-token concurrency slot is a fleet-wide CAS counter too (subject
    // `c:<token>`, pool `all`), so two parallel requests on two different
    // balancers cannot both pass a limit of one, and the slot follows the
    // response body: a stream keeps it until its last byte.
    let token_slot = match identity.as_ref() {
        Some(identity) => match identity.token.concurrency.filter(|limit| *limit > 0) {
            Some(limit) => {
                let cap = LaneCap {
                    subject: format!("c:{}", identity.token.id),
                    pool: "all".to_string(),
                    cap: limit,
                    source: "concurrency",
                };
                match balancer.acquire_one_lane(&cap).await {
                    Some(slot) => Some(slot),
                    None => {
                        return api_error(
                            StatusCode::TOO_MANY_REQUESTS,
                            "concurrency_limited",
                            &format!("this token allows {limit} concurrent requests"),
                        );
                    }
                }
            }
            None => None,
        },
        None => None,
    };
    if let Some(model) = req_model.as_deref() {
        if !balancer.model_served(model).await {
            push_recent(
                &balancer.recent,
                "model",
                &path,
                StatusCode::NOT_FOUND.as_u16(),
                started.elapsed().as_millis() as u64,
                req_model.as_deref(),
            );
            let available = balancer.served_models().await;
            return (
                StatusCode::NOT_FOUND,
                axum::Json(json!({
                    "error": {
                        "type": "model_not_found",
                        "message": format!("no backend serves model {model}"),
                        "available": available
                    }
                })),
            )
                .into_response();
        }
    }
    if balancer.paused() {
        push_recent(
            &balancer.recent,
            "admin",
            &path,
            StatusCode::SERVICE_UNAVAILABLE.as_u16(),
            started.elapsed().as_millis() as u64,
            None,
        );
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            [(header::RETRY_AFTER, "5")],
            axum::Json(json!({
                "error": {
                    "type": "balancer_paused",
                    "message": "the balancer is paused by an administrator"
                }
            })),
        )
            .into_response();
    }
    if balancer.shutting_down() {
        push_recent(
            &balancer.recent,
            "shutdown",
            &path,
            StatusCode::SERVICE_UNAVAILABLE.as_u16(),
            started.elapsed().as_millis() as u64,
            None,
        );
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            [(header::RETRY_AFTER, "5")],
            axum::Json(json!({
                "error": {
                    "type": "balancer_draining",
                    "message": "the balancer is shutting down; retry the request"
                }
            })),
        )
            .into_response();
    }
    let est_tokens = est_prompt_tokens(&body);
    // Media requests route only to vision-capable backends; fail fast when
    // the whole fleet is text-only (a queue wait could never end well).
    let need_vision = body_needs_vision(&body);
    if need_vision && !balancer.any_vision_backend().await {
        push_recent(
            &balancer.recent,
            "vision",
            &path,
            StatusCode::BAD_REQUEST.as_u16(),
            started.elapsed().as_millis() as u64,
            req_model.as_deref(),
        );
        return (
            StatusCode::BAD_REQUEST,
            axum::Json(json!({
                "error": {
                    "type": "no_vision_backend",
                    "message": "the request carries images/video but no enabled backend accepts media"
                }
            })),
        )
            .into_response();
    }
    if balancer.no_backend_fits(est_tokens).await {
        push_recent(
            &balancer.recent,
            "context",
            &path,
            StatusCode::PAYLOAD_TOO_LARGE.as_u16(),
            started.elapsed().as_millis() as u64,
            None,
        );
        return (
            StatusCode::PAYLOAD_TOO_LARGE,
            axum::Json(json!({
                "error": {
                    "type": "context_too_long",
                    "message": format!(
                        "the prompt (~{est_tokens} tokens) does not fit any backend's context window"
                    )
                }
            })),
        )
            .into_response();
    }
    // Model lanes (fleet defaults, per-user and per-token caps; anonymous
    // callers are counted per client IP) and a backend slot are waited for in
    // one queue: a request over its lane cap is parked, not refused, and the
    // lane guards travel with the response body so a stream keeps its lane
    // until the last byte. A request without a model still hits the fleet
    // default, so omitting `model` cannot lift the cap.
    let admission = match admit_with_lanes(
        &balancer,
        identity.as_ref(),
        lane_ip.as_deref(),
        req_model.as_deref(),
        key.as_deref(),
        est_tokens,
        need_vision,
        allowed.as_ref(),
        Some(&ctx),
    )
    .await
    {
        Ok(done) => done,
        Err(reason) => {
            let (tag, message) = match &reason {
                WaitReason::Lanes(block) => (
                    "lanes",
                    format!(
                        "no lane to {} became free within the queue timeout ({} cap {})",
                        block.target, block.source, block.cap
                    ),
                ),
                WaitReason::Queue => (
                    "queue",
                    "no engine slot became free within the queue timeout".to_string(),
                ),
            };
            push_recent_with(
                &balancer.recent,
                tag,
                &path,
                StatusCode::GATEWAY_TIMEOUT.as_u16(),
                started.elapsed().as_millis() as u64,
                req_model.as_deref(),
                ctx.identity.to_json(),
            );
            return (
                StatusCode::GATEWAY_TIMEOUT,
                [(header::RETRY_AFTER, "5")],
                axum::Json(json!({
                    "error": {
                        "type": "queue_timeout",
                        "message": message
                    }
                })),
            )
                .into_response();
        }
    };
    let mut name = admission.backend;
    let mut guard = admission.guard;
    let lane_slots = admission.lanes;

    for attempt in 0..2 {
        let send = forward_reserved(
            &balancer,
            &name,
            &parts,
            &body,
            &path,
            guard,
            started,
            req_model.as_deref(),
            &ctx,
        )
        .await;
        match send {
            ForwardResult::Sent {
                response,
                status: _status,
            } => {
                // The guard/log bookkeeping lives in relay's LogGuard; the
                // model lanes and the token slot follow the body so a stream
                // keeps its lane until the last byte.
                return hold_request_slots(response, lane_slots, token_slot);
            }
            ForwardResult::ServerError { status, guard: g } => {
                // The engine answered with 5xx: it is up, but the request
                // failed there. First attempt: cool it down briefly and move
                // to another backend; second: surface the error.
                guard = g;
                drop(guard); // release the slot of the failing engine
                if attempt == 0 {
                    balancer.mark_down(&name).await;
                    match reserve_with_queue_with(
                        &balancer,
                        key.as_deref(),
                        est_tokens,
                        None,
                        req_model.as_deref(),
                        need_vision,
                        allowed.as_ref(),
                        Some(&ctx),
                    )
                    .await
                    {
                        Some((next, g)) => {
                            name = next;
                            guard = g;
                            continue;
                        }
                        None => {
                            return (
                                StatusCode::BAD_GATEWAY,
                                axum::Json(json!({ "error": { "message": format!("backend {name} failed with HTTP {status}, no queue slot available") } })),
                            )
                                .into_response();
                        }
                    }
                }
                return (
                    StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY),
                    axum::Json(json!({ "error": { "message": format!("backend {name} returned HTTP {status}") } })),
                )
                    .into_response();
            }
            ForwardResult::ContextOverflow {
                status,
                body: err_body,
                guard: g,
            } => {
                guard = g;
                drop(guard); // the rejecting engine must not keep the slot
                if attempt == 0 {
                    let excluded = name.clone();
                    if let Some((next, g2)) = reserve_with_queue_with(
                        &balancer,
                        key.as_deref(),
                        est_tokens,
                        Some(excluded.as_str()),
                        req_model.as_deref(),
                        need_vision,
                        allowed.as_ref(),
                        Some(&ctx),
                    )
                    .await
                    {
                        name = next;
                        guard = g2;
                        continue;
                    }
                }
                // No larger-window backend became free: surface the engine's
                // own explanation (the client can trim the history and retry).
                return Response::builder()
                    .status(StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_REQUEST))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(err_body))
                    .unwrap_or_else(|_| {
                        (StatusCode::BAD_REQUEST, "response build failed").into_response()
                    });
            }
            ForwardResult::ConnectError { err, guard: g } => {
                guard = g;
                drop(guard);
                balancer.mark_down(&name).await;
                // Retry through the gate: another backend may have a free
                // slot now; never forward unreserved inference traffic.
                if attempt == 0 {
                    let wait = Duration::from_secs_f64(balancer.hot().queue_timeout_s.max(0.0));
                    match tokio::time::timeout(
                        wait.min(Duration::from_secs(60)),
                        reserve_with_queue_with(
                            &balancer,
                            key.as_deref(),
                            est_tokens,
                            None,
                            req_model.as_deref(),
                            need_vision,
                            allowed.as_ref(),
                            Some(&ctx),
                        ),
                    )
                    .await
                    {
                        Ok(Some((next, g2))) => {
                            name = next;
                            guard = g2;
                            continue;
                        }
                        Ok(None) => {
                            return (
                                StatusCode::BAD_GATEWAY,
                                axum::Json(json!({ "error": { "message": err } })),
                            )
                                .into_response()
                        }
                        Err(_) => {
                            return (
                                StatusCode::GATEWAY_TIMEOUT,
                                axum::Json(
                                    json!({ "error": { "message": "no backend reachable" } }),
                                ),
                            )
                                .into_response()
                        }
                    }
                }
                return (
                    StatusCode::BAD_GATEWAY,
                    axum::Json(json!({ "error": { "message": err } })),
                )
                    .into_response();
            }
        }
    }
    unreachable!("retry loop returns")
}

/// Where one held lane lives: the fleet counter in the store, or the local
/// counter when there is no store (file mode, NATS outage).
enum LaneSlotKind {
    Local(Arc<AtomicU32>),
    Fleet {
        store: Arc<store::Store>,
        subject: String,
        pool: String,
    },
}

/// One held model lane. Unlike `TokenSlot` it is moved into the response body,
/// so a streaming answer keeps its lane until the last byte (or the client
/// disconnects) — otherwise every stream would free its lane at header time
/// and the cap would not hold.
struct ModelLaneSlot {
    kind: LaneSlotKind,
    /// The queue's wake-up channel: a lane waiter must learn that a lane
    /// freed, exactly like a waiter for a backend slot.
    freed: Arc<Notify>,
}
impl Drop for ModelLaneSlot {
    fn drop(&mut self) {
        match &self.kind {
            LaneSlotKind::Local(counter) => {
                counter.fetch_sub(1, Ordering::AcqRel);
            }
            LaneSlotKind::Fleet {
                store,
                subject,
                pool,
            } => {
                // A Drop cannot await; the store's release worker drains the
                // queue and retries until NATS accepts the decrement.
                store.queue_lane_release(subject, pool);
            }
        }
        self.freed.notify_one();
    }
}

/// One cap to enforce: who is capped, on which pool, how much, and which level
/// supplied it (for the message and the admin).
struct LaneCap {
    /// `u:<user>`, `t:<token>` or `a:<peer ip>`.
    subject: String,
    pool: String,
    cap: u32,
    source: &'static str,
}

/// Why a lane request could not be admitted right now.
#[derive(Debug)]
struct LaneBlock {
    cap: u32,
    source: &'static str,
    target: String,
}

/// The response body with its lane/token slots attached; the counters go back
/// when the body is fully sent or dropped.
struct LaneBody {
    inner: axum::body::BodyDataStream,
    _lanes: Vec<ModelLaneSlot>,
    _token: Option<ModelLaneSlot>,
}

impl Stream for LaneBody {
    type Item = Result<Bytes, axum::Error>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        std::pin::Pin::new(&mut self.inner).poll_next(cx)
    }
}

/// Keep the request's slots until the response body finishes. Responses with
/// no slots are returned untouched, so the normal path pays nothing.
fn hold_request_slots(
    response: Response,
    lanes: Vec<ModelLaneSlot>,
    token: Option<ModelLaneSlot>,
) -> Response {
    if lanes.is_empty() && token.is_none() {
        return response;
    }
    let (parts, body) = response.into_parts();
    let body = Body::from_stream(LaneBody {
        inner: body.into_data_stream(),
        _lanes: lanes,
        _token: token,
    });
    Response::from_parts(parts, body)
}

/// Counts requests parked in the proxy queue (waiting for a slot).
struct QueueGuard {
    balancer: Arc<Balancer>,
    /// Row in `pending`, so the dashboard can name the waiter (not just count it).
    pending_id: Option<u64>,
}
impl QueueGuard {
    /// Count the waiter and remember who it is: what the queue view lists.
    fn enter_pending(
        balancer: Arc<Balancer>,
        model: Option<&str>,
        user: Option<&str>,
        ip: Option<&str>,
        est_tokens: u32,
    ) -> Self {
        let id = balancer.pending_seq.fetch_add(1, Ordering::Relaxed) + 1;
        if let Ok(mut map) = balancer.pending.lock() {
            map.insert(
                id,
                PendingRequest {
                    id,
                    model: model.map(str::to_string),
                    user: user.map(str::to_string),
                    ip: ip.map(str::to_string),
                    est_tokens,
                    started: Instant::now(),
                },
            );
        }
        balancer.queued_here.fetch_add(1, Ordering::AcqRel);
        Self {
            balancer,
            pending_id: Some(id),
        }
    }
}
impl Drop for QueueGuard {
    fn drop(&mut self) {
        if let Some(id) = self.pending_id {
            if let Ok(mut map) = self.balancer.pending.lock() {
                map.remove(&id);
            }
        }
        self.balancer.queued_here.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Reserve immediately, or count the request as queued only once the first
/// attempt actually found no slot. Counting before the attempt made the
/// dashboard's queue gauge blink for requests that were admitted at once.
/// The queued admission path without a token allowlist (tests, benchmarks).
#[allow(dead_code)]
async fn reserve_with_queue(
    balancer: &Arc<Balancer>,
    key: Option<&str>,
    est_tokens: u32,
    exclude: Option<&str>,
    model: Option<&str>,
    vision: bool,
) -> Option<(String, InflightGuard)> {
    reserve_with_queue_with(
        balancer, key, est_tokens, exclude, model, vision, None, None,
    )
    .await
}

/// The queued admission path with a token's backend allowlist.
#[allow(clippy::too_many_arguments)]
async fn reserve_with_queue_with(
    balancer: &Arc<Balancer>,
    key: Option<&str>,
    est_tokens: u32,
    exclude: Option<&str>,
    model: Option<&str>,
    vision: bool,
    allow: Option<&HashSet<String>>,
    ctx: Option<&RequestContext>,
) -> Option<(String, InflightGuard)> {
    if let Some(done) = balancer
        .try_reserve_for_with(key, est_tokens, exclude, model, vision, allow)
        .await
    {
        return Some(done);
    }
    // Only now is the request really waiting: remember who waits and since when.
    let (user, ip) = match ctx {
        Some(ctx) => (
            ctx.identity.user.as_deref(),
            ctx.identity.client_ip.as_deref(),
        ),
        None => (None, None),
    };
    let _queued = QueueGuard::enter_pending(Arc::clone(balancer), model, user, ip, est_tokens);
    balancer
        .reserve_for_with(key, est_tokens, exclude, model, vision, allow)
        .await
}

/// A request that finally owns both its model lane and a backend slot.
struct Admission {
    backend: String,
    guard: InflightGuard,
    lanes: Vec<ModelLaneSlot>,
}

/// Why a parked request gave up.
#[derive(Debug)]
enum WaitReason {
    Lanes(LaneBlock),
    Queue,
}

/// The full admission path: wait for a model lane and for a backend slot in
/// one queue. A lane cap is backpressure, not a rejection: a request over the
/// cap parks here until a lane frees (or the queue timeout expires), exactly
/// like a request waiting for an engine slot. The two waits share one
/// deadline; the request is visible in the dashboard's queue either way.
#[allow(clippy::too_many_arguments)]
async fn admit_with_lanes(
    balancer: &Arc<Balancer>,
    identity: Option<&Identity>,
    client_ip: Option<&str>,
    model: Option<&str>,
    key: Option<&str>,
    est_tokens: u32,
    vision: bool,
    allow: Option<&HashSet<String>>,
    ctx: Option<&RequestContext>,
) -> Result<Admission, WaitReason> {
    let deadline =
        Instant::now() + Duration::from_secs_f64(balancer.hot().queue_timeout_s.max(0.0));
    let poll = Duration::from_secs_f64(balancer.hot().poll_interval_s.max(0.2));
    let mut held: Option<Vec<ModelLaneSlot>> = None;
    let mut queued: Option<QueueGuard> = None;
    let mut last_block: Option<LaneBlock> = None;
    loop {
        if balancer.paused() || balancer.shutting_down() {
            return Err(match last_block {
                Some(block) if held.is_none() => WaitReason::Lanes(block),
                _ => WaitReason::Queue,
            });
        }
        if held.is_none() {
            match balancer
                .try_acquire_model_lanes(identity, client_ip, model)
                .await
            {
                Ok(lanes) => {
                    held = Some(lanes);
                    last_block = None;
                }
                Err(block) => last_block = Some(block),
            }
        }
        if let Some(lanes) = held.take() {
            if let Some((backend, guard)) = balancer
                .try_reserve_for_with(key, est_tokens, None, model, vision, allow)
                .await
            {
                return Ok(Admission {
                    backend,
                    guard,
                    lanes,
                });
            }
            // No engine slot yet: keep the lane (the request is already part
            // of this client's allowance) and wait for one to free.
            held = Some(lanes);
        }
        if balancer.usable_count().await == 0 {
            return Err(WaitReason::Queue);
        }
        if Instant::now() >= deadline {
            return Err(match last_block {
                Some(block) if held.is_none() => WaitReason::Lanes(block),
                _ => WaitReason::Queue,
            });
        }
        if queued.is_none() {
            let (user, ip) = match ctx {
                Some(ctx) => (
                    ctx.identity.user.as_deref(),
                    ctx.identity.client_ip.as_deref(),
                ),
                None => (None, None),
            };
            queued = Some(QueueGuard::enter_pending(
                Arc::clone(balancer),
                model,
                user,
                ip,
                est_tokens,
            ));
        }
        let _ = timeout(poll, balancer.slot_freed.notified()).await;
    }
}

enum ForwardResult {
    Sent {
        response: Response,
        status: u16,
    },
    ServerError {
        status: u16,
        guard: InflightGuard,
    },
    /// The engine rejected the prompt as longer than its served window (vLLM
    /// answers 400 "maximum context length is N"). The slot is released and
    /// the request is re-issued on a backend with a larger window; the
    /// buffered error is the fallback if no such backend is free.
    ContextOverflow {
        status: u16,
        body: Vec<u8>,
        guard: InflightGuard,
    },
    ConnectError {
        err: String,
        guard: InflightGuard,
    },
}

#[allow(clippy::too_many_arguments)]
/// Send a reserved request; the guard returns back to the caller on retry
/// paths so it can be dropped (releasing the slot) before moving on.
async fn forward_reserved(
    balancer: &Arc<Balancer>,
    name: &str,
    parts: &axum::http::request::Parts,
    body: &[u8],
    path: &str,
    guard: InflightGuard,
    started: Instant,
    model: Option<&str>,
    ctx: &RequestContext,
) -> ForwardResult {
    match forward_inner(balancer, name, parts, body, path).await {
        Ok(response) => {
            let status = response.status;
            if status >= 500 {
                return ForwardResult::ServerError { status, guard };
            }
            // A JSON 400/413 is small and worth reading: vLLM reports a
            // context overflow this way, and routing it to another engine
            // beats surfacing it to the client while a 512K backend exists.
            let is_json_error = matches!(status, 400 | 413)
                && response
                    .headers
                    .get(header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok())
                    .is_some_and(|ct| ct.contains("json"));
            if is_json_error {
                // Drain the (bounded) error body so it can be inspected and,
                // if needed, re-sent to another backend.
                let bytes = match response
                    .stream
                    .try_fold(Vec::new(), |mut acc, chunk| async move {
                        acc.extend_from_slice(&chunk);
                        Ok::<_, BoxError>(acc)
                    })
                    .await
                {
                    Ok(bytes) => Bytes::from(bytes),
                    Err(err) => {
                        return ForwardResult::Sent {
                            response: (StatusCode::BAD_GATEWAY, format!("backend {name}: {err}"))
                                .into_response(),
                            status: 502,
                        };
                    }
                };
                let text = String::from_utf8_lossy(&bytes).to_ascii_lowercase();
                let overflow = ["context length", "context_length", "too long", "exceeds"]
                    .iter()
                    .any(|needle| text.contains(needle));
                if overflow {
                    return ForwardResult::ContextOverflow {
                        status,
                        body: bytes.to_vec(),
                        guard,
                    };
                }
                let rebuilt = Response::builder()
                    .status(StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_REQUEST))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(bytes))
                    .unwrap_or_else(|_| {
                        (StatusCode::BAD_REQUEST, "response build failed").into_response()
                    });
                return ForwardResult::Sent {
                    response: rebuilt,
                    status,
                };
            }
            let relayed = relay(
                response,
                name,
                path,
                started,
                Some(guard),
                Arc::clone(&balancer.recent),
                Some(Arc::clone(&balancer.live_store)),
                model,
                Some(est_prompt_tokens(body)),
                ctx,
            );
            ForwardResult::Sent {
                response: relayed,
                status,
            }
        }
        Err(err) => ForwardResult::ConnectError {
            err: err.to_string(),
            guard,
        },
    }
}

/// Send without reservation (discovery/other paths).
async fn forward(
    balancer: &Arc<Balancer>,
    name: &str,
    parts: &axum::http::request::Parts,
    body: &[u8],
    path: &str,
    started: Instant,
    ctx: &RequestContext,
) -> anyhow::Result<(Response, u16)> {
    let response = forward_inner(balancer, name, parts, body, path).await?;
    let status = response.status;
    let relayed = relay(
        response,
        name,
        path,
        started,
        None,
        Arc::clone(&balancer.recent),
        None,
        None,
        None,
        ctx,
    );
    Ok((relayed, status))
}

/// Client headers worth forwarding; hop-by-hop headers and the body length are
/// recomputed by the outbound client.
fn forwarded_headers(parts: &axum::http::request::Parts) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for (header_name, header_value) in parts.headers.iter() {
        let lower = header_name.as_str().to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "host"
                | "connection"
                | "content-length"
                | "accept-encoding"
                | "transfer-encoding"
                | "expect"
                | "authorization"
        ) {
            continue;
        }
        headers.insert(header_name.clone(), header_value.clone());
    }
    headers
}

async fn forward_inner(
    balancer: &Arc<Balancer>,
    name: &str,
    parts: &axum::http::request::Parts,
    body: &[u8],
    path: &str,
) -> anyhow::Result<ProxyResponse> {
    let Some(backend) = balancer.backend(name) else {
        anyhow::bail!("unknown backend {name}");
    };
    // A cloud node may map a client model name onto the provider's own id.
    let remapped = remap_model_body(body, &backend.model_map);
    let body: &[u8] = remapped.as_deref().unwrap_or(body);
    if let Some(sock) = backend.unix_path() {
        // Local IPC: HTTP/1.1 over a Unix domain socket. The URI's authority
        // is a placeholder; hyperlocal's connector owns the socket.
        let client = balancer.unix_client_for(sock);
        let uri = UnixUri::new(sock, path);
        let mut request = hyper::Request::builder()
            .method(parts.method.clone())
            .uri(uri)
            .body(Full::new(Bytes::copy_from_slice(body)))?;
        *request.headers_mut() = forwarded_headers(parts);
        if let Some(key) = &backend.api_key {
            request.headers_mut().insert(
                header::AUTHORIZATION,
                hyper::header::HeaderValue::from_str(&format!("Bearer {key}"))?,
            );
        }
        let response = timeout(
            Duration::from_secs_f64(balancer.hot().read_timeout_s.max(1.0)),
            client.request(request),
        )
        .await??;
        let status = response.status().as_u16();
        let headers = response.headers().clone();
        let stream = response
            .into_body()
            .into_data_stream()
            .map(|chunk| chunk.map_err(|e| Box::new(e) as BoxError))
            .boxed();
        return Ok(ProxyResponse {
            status,
            headers,
            stream,
        });
    }
    let url = format!("{}{}", backend.http_base(), path);
    let mut request = balancer
        .client
        .request(parts.method.clone(), &url)
        .body(body.to_vec());
    for (header_name, header_value) in forwarded_headers(parts).iter() {
        request = request.header(header_name, header_value);
    }
    if let Some(key) = &backend.api_key {
        request = request.bearer_auth(key);
    }
    let response = request.send().await?;
    let status = response.status().as_u16();
    let headers = response.headers().clone();
    let stream = response
        .bytes_stream()
        .map(|chunk| chunk.map_err(|e| Box::new(e) as BoxError))
        .boxed();
    Ok(ProxyResponse {
        status,
        headers,
        stream,
    })
}

#[allow(clippy::too_many_arguments)]
fn relay(
    response: ProxyResponse,
    name: &str,
    path: &str,
    started: Instant,
    guard: Option<InflightGuard>,
    recent: Arc<Mutex<VecDeque<Value>>>,
    live_store: Option<Arc<LiveStore>>,
    model: Option<&str>,
    prompt_est: Option<u32>,
    ctx: &RequestContext,
) -> Response {
    let status = response.status;
    let content_type = response
        .headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/json")
        .to_string();
    let cache_control = response
        .headers
        .get(header::CACHE_CONTROL)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let request_id = response
        .headers
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);

    let live = live_store.map(|store| {
        store.register(
            name.to_string(),
            model.map(str::to_string),
            prompt_est,
            ctx.identity.user.clone(),
            ctx.identity.client_ip.clone(),
            started,
        )
    });
    let live_request = live.as_ref().map(|handle| Arc::clone(&handle.request));
    let mut telemetry = RequestTelemetry::new(&content_type);
    telemetry.live = live_request;

    let body = Body::from_stream(GuardedStream {
        inner: response.stream,
        _inflight: guard,
        _log: LogGuard {
            name: name.to_string(),
            path: path.to_string(),
            status,
            model: model.map(str::to_string),
            started,
            prompt_est,
            telemetry,
            identity: ctx.identity.clone(),
            usage: ctx.usage.clone(),
            _live: live,
            recent,
        },
    });
    let mut builder = Response::builder()
        .status(StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY))
        .header(header::CONTENT_TYPE, content_type.clone());
    if let Some(value) = cache_control {
        builder = builder.header(header::CACHE_CONTROL, value);
    }
    if let Some(value) = request_id {
        builder = builder.header("x-request-id", value);
    }
    builder.body(body).unwrap_or_else(|_| {
        (StatusCode::INTERNAL_SERVER_ERROR, "response build failed").into_response()
    })
}

/// Overlay a store snapshot onto the bootstrap config: the fleet decides the
/// backend list and the tunables, the file keeps only bootstrap fields
/// (listen, port, the store connection itself).
fn apply_snapshot_to_cfg(cfg: &mut Config, snapshot: &store::Snapshot) {
    if !snapshot.backends.is_empty() {
        cfg.backends = snapshot.backends.values().cloned().collect();
        cfg.backends.sort_by(|a, b| {
            a.order
                .unwrap_or(0)
                .cmp(&b.order.unwrap_or(0))
                .then_with(|| a.name.cmp(&b.name))
        });
    }
    let s = &snapshot.settings;
    macro_rules! overlay {
        ($($field:ident),* $(,)?) => {$(
            if let Some(value) = s.$field {
                cfg.$field = value;
            }
        )*};
    }
    overlay!(
        poll_interval_s,
        stick_ttl_s,
        connect_timeout_s,
        read_timeout_s,
        down_cooldown_s,
        queue_timeout_s,
        shutdown_drain_s
    );
    if let Some(value) = &s.admin_password {
        cfg.admin_password = Some(value.clone());
    }
    if let Some(value) = &s.dashboard_token {
        cfg.dashboard_token = Some(value.clone());
    }
    if let Some(value) = &s.peers {
        cfg.peers = value.clone();
    }
    apply_local_overrides(cfg);
}

/// Rewrite the fleet addresses this host cannot reach (see
/// `Config::local_overrides`). Applied after every snapshot overlay, so a
/// store update never silently reverts a host's own path.
/// `scheme://host` of a URL (port excluded). A host override swaps exactly
/// this part: the ports of `base_url`, `hw_url` and `requests_url` differ, so
/// matching the origin including the port would leave the telemetry URLs on
/// the unreachable address.
fn url_host(url: &str) -> &str {
    let Some(scheme_end) = url.find("://") else {
        return url;
    };
    let rest = &url[scheme_end + 3..];
    let authority_end = rest.find('/').unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    let host_len = authority.find(':').unwrap_or(authority.len());
    &url[..scheme_end + 3 + host_len]
}

fn apply_local_overrides(cfg: &mut Config) {
    let Some(overrides) = cfg.local_overrides.clone() else {
        return;
    };
    for backend in &mut cfg.backends {
        let Some(url) = overrides.get(&backend.name) else {
            continue;
        };
        let old_host = url_host(&backend.base_url).to_string();
        let new_host = url_host(url).to_string();
        if let Some(rest) = backend.base_url.strip_prefix(old_host.as_str()) {
            backend.base_url = format!("{new_host}{rest}");
        }
        for field in [&mut backend.hw_url, &mut backend.requests_url] {
            if let Some(value) = field.as_deref() {
                if let Some(rest) = value.strip_prefix(old_host.as_str()) {
                    *field = Some(format!("{new_host}{rest}"));
                }
            }
        }
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let config_path = args
        .iter()
        .position(|a| a == "--config")
        .and_then(|i| args.get(i + 1))
        .cloned()
        .unwrap_or_else(|| "/opt/inference-balancer/config.json".into());
    let mut cfg: Config = serde_json::from_str(&std::fs::read_to_string(&config_path)?)?;
    if let Some(section) = cfg.store.as_mut() {
        if let Some(password) = section.password.as_deref() {
            section.password = Some(expand_env(password));
        }
    }
    // The committed config carries placeholders, not secrets: `${ADMIN_PASSWORD}`
    // and `${DASHBOARD_TOKEN}` come from the environment (compose/systemd).
    // An unset variable is a deployment mistake, so say it out loud instead of
    // letting a literal `${…}` reach the password check or the config validator.
    if let Some(password) = cfg.admin_password.take() {
        let expanded = expand_env(&password);
        if unresolved_placeholder(&expanded) {
            // Fail closed: nobody can log in until the variable is provided.
            eprintln!(
                "[balancer] WARNING: admin_password is {expanded} but that environment variable is not set; \
                 /admin cannot be entered"
            );
        }
        cfg.admin_password = Some(expanded);
    }
    if let Some(token) = cfg.dashboard_token.take() {
        let expanded = expand_env(&token);
        cfg.dashboard_token = if unresolved_placeholder(&expanded) {
            // A token has no safe literal: an unresolved one would fail the
            // config validation and take the node down.
            eprintln!(
                "[balancer] WARNING: dashboard_token is {expanded} but that environment variable is not set; \
                 the dashboard runs without a token"
            );
            None
        } else {
            Some(expanded)
        };
    }
    if cfg.admin_password.as_deref().unwrap_or("").is_empty() {
        eprintln!(
            "[balancer] WARNING: /admin has no password (admin API is open on {})",
            cfg.listen
        );
    }
    let listen = cfg.listen.clone();
    let port = cfg.port;
    // Shared store: when configured it is the fleet's source of truth, so the
    // startup configuration comes from it, not from the file copy.
    let mut store_handle: Option<Arc<store::Store>> = None;
    if let Some(section) = cfg.store.clone() {
        match store::Store::connect(section, &cfg).await {
            Ok(store) => {
                apply_snapshot_to_cfg(&mut cfg, &store.snapshot());
                eprintln!(
                    "[balancer] store: connected to {} as node {}",
                    store.status().bucket,
                    store.status().node_id
                );
                store_handle = Some(store);
            }
            Err(err) => eprintln!(
                "[balancer] store: {err:#}; starting from {config_path} (changes will be local)"
            ),
        }
    }
    let mut balancer = Balancer::new_at(cfg, PathBuf::from(&config_path))?;
    if let Some(store) = store_handle {
        balancer.attach_store(Arc::clone(&store));
        // A lane released anywhere in the fleet wakes this node's parked
        // requests immediately instead of waiting for the poll interval.
        store.register_lane_wake(Arc::clone(&balancer.slot_freed));
        // Apply the snapshot once at startup: a balancer that boots after a
        // token was created must know that token before the first request,
        // not only after the next store event.
        balancer.apply_snapshot(&store.snapshot()).await;
        balancer.seed_usage_from_snapshot(&store.snapshot());
        balancer.migrate_boards(&store).await;
        let mut updates = store.subscribe();
        let target = Arc::clone(&balancer);
        tokio::spawn(async move {
            loop {
                if updates.changed().await.is_err() {
                    break;
                }
                let snapshot = updates.borrow().clone();
                target.apply_snapshot(&snapshot).await;
            }
        });
    }
    let startup_backends = balancer.backends();
    for backend in &startup_backends {
        if backend
            .api_key
            .as_deref()
            .is_some_and(|key| key.contains("${"))
        {
            eprintln!(
                "[balancer] WARNING: api_key for {} still has an unresolved env placeholder",
                backend.name
            );
        }
        if backend
            .telemetry_token
            .as_deref()
            .is_some_and(|token| token.contains("${"))
        {
            eprintln!(
                "[balancer] WARNING: telemetry_token for {} still has an unresolved env placeholder",
                backend.name
            );
        }
    }
    balancer.spawn_pollers();
    balancer.spawn_peer_pollers();
    balancer.spawn_usage_publisher();

    let app = Router::new()
        .route("/healthz", get(health_handler))
        .route("/health", get(health_handler))
        .route("/favicon.ico", get(|| async { StatusCode::NO_CONTENT }))
        // Without this the catch-all proxy owns "/" and a browser that opens
        // the balancer's root gets an engine's own chat page instead of the
        // dashboard (a GET "/" reserves a slot and forwards to a backend).
        .route("/", get(|| async { Redirect::to("/dashboard") }))
        .route("/index.html", get(|| async { Redirect::to("/dashboard") }))
        .route("/dashboard", get(dashboard_page))
        .route("/api/dashboard", get(dashboard_api))
        .route("/static/:name", get(static_asset))
        .route("/api/dashboards", get(dashboards_list))
        .route("/api/dashboards/default", post(dashboard_set_default))
        .route(
            "/api/dashboards/:name",
            get(dashboard_get)
                .put(dashboard_put)
                .delete(dashboard_delete),
        )
        .route("/api/fleet/queue", get(fleet_queue))
        .route("/api/live", get(live_requests_api))
        .route("/api/fleet/engines", get(fleet_engines))
        // LM Studio compatibility: its SDK health check lists /api/v0/models.
        .route("/api/v0/models", get(lmstudio_models))
        .route("/api/token-usage", get(token_usage_api))
        .route("/api/fleet/requests", get(fleet_requests))
        .route("/api/recent", get(recent_list))
        .route("/balancer/metrics", get(prometheus_metrics))
        .route("/hw/local", get(local_hw_handler))
        .route("/admin", get(admin_page))
        .route("/admin/login", post(admin_login))
        .route("/admin/logout", post(admin_logout))
        .route("/api/admin/state", get(admin_state))
        .route("/api/admin/store", get(admin_store))
        .route("/api/admin/users", get(admin_users).post(admin_user_save))
        .route(
            "/api/admin/users/:name",
            axum::routing::delete(admin_user_delete),
        )
        .route("/api/admin/tokens", post(admin_token_create))
        .route(
            "/api/admin/tokens/:id",
            axum::routing::patch(admin_token_patch).delete(admin_token_delete),
        )
        .route("/api/admin/tokens/:id/rotate", post(admin_token_rotate))
        .route("/api/admin/auth", post(admin_auth_mode))
        .route("/api/admin/model_lanes", post(admin_model_lanes))
        .route("/api/admin/validate", post(admin_validate))
        .route("/api/admin/test", post(admin_test))
        .route("/api/admin/config", put(admin_put_config))
        .route("/api/admin/restart", post(admin_restart))
        .route("/api/admin/drain", post(admin_drain))
        .route("/api/admin/enable", post(admin_enable))
        .route("/node/:name", any(node_proxy))
        .route("/node/:name/", any(node_proxy))
        .route("/node/:name/*path", any(node_proxy))
        .route("/api/admin/pause", post(admin_pause))
        .route("/api/admin/sticky/clear", post(admin_clear_sticky))
        .route("/api/admin/backups", get(admin_backups))
        .route("/api/admin/rollback", post(admin_rollback))
        .route("/api/admin/diagnostics", get(admin_diagnostics))
        .route("/*path", any(proxy_handler))
        .fallback(any(proxy_handler))
        .layer(DefaultBodyLimit::disable())
        .with_state(Arc::clone(&balancer));

    let listener = TcpListener::bind((listen.as_str(), port)).await?;
    println!(
        "[balancer] listening on {listen}:{port} -> {}",
        balancer
            .backends()
            .iter()
            .map(|b| format!("{}={}", b.name, b.base_url))
            .collect::<Vec<_>>()
            .join(", ")
    );
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown_signal(Arc::clone(&balancer)))
    .await?;
    Ok(())
}

/// Drain in-flight requests on SIGTERM (systemctl stop/restart) instead of
/// cutting them off: each cut looks like a cancel to the engine and like
/// "upstream connection lost" to the agent, which then retries the whole turn.
async fn shutdown_signal(balancer: Arc<Balancer>) {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        use tokio::signal::unix::{signal, SignalKind};
        match signal(SignalKind::terminate()) {
            Ok(mut stream) => {
                stream.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
    println!("[balancer] shutdown signal: draining in-flight requests");
    // Stop admitting new work immediately. Existing streams finish; queued
    // requests stop waiting and return instead of occupying the drain window.
    balancer.shutting_down.store(true, Ordering::Release);
    // Wait for the requests that are already in flight. New requests receive
    // 503 balancer_draining while this future remains unresolved. At the cap
    // we resolve and let axum's graceful shutdown take over; systemd's
    // TimeoutStopSec is the final backstop — do not hard-exit here, because
    // that cuts live streams while the operator asked for a drain.
    let cap = Duration::from_secs_f64(balancer.hot().shutdown_drain_s.max(0.0));
    let started = Instant::now();
    loop {
        let left = balancer.outstanding();
        if left == 0 {
            println!(
                "[balancer] drain complete ({} finished): exiting",
                balancer.completed.load(Ordering::Acquire)
            );
            break;
        }
        if started.elapsed() >= cap {
            println!(
                "[balancer] drain window elapsed ({left} request(s) still in flight): handing off to systemd"
            );
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Build a test balancer and seed each backend's dynamic live capacity
    /// from a legacy fixture `default_slots` field (default 1), so routing
    /// tests do not need a mock poller.
    fn balancer_from_test_json(json: &str) -> Arc<Balancer> {
        let value: Value = serde_json::from_str(json).unwrap();
        let caps: Vec<(String, u32)> = value
            .get("backends")
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(|b| {
                        let name = b.get("name")?.as_str()?.to_string();
                        let slots = b
                            .get("default_slots")
                            .and_then(Value::as_u64)
                            .unwrap_or(1) as u32;
                        Some((name, slots))
                    })
                    .collect()
            })
            .unwrap_or_default();
        let cfg: Config = serde_json::from_value(value).unwrap();
        let balancer = Balancer::new(cfg).unwrap();
        {
            let mut states = balancer.states.try_write().unwrap();
            for (name, slots) in caps {
                if let Some(state) = states.get_mut(&name) {
                    state.requested = slots;
                    state.free = slots;
                }
            }
        }
        balancer
    }

    fn test_balancer() -> Arc<Balancer> {
        balancer_from_test_json(
            r#"{"backends":[
                {"name":"atlant","base_url":"http://atlant.test","default_slots":3},
                {"name":"zeus","base_url":"http://zeus.test","default_slots":4}
            ]}"#,
        )
    }

    fn test_balancer_with_token(token: &str) -> Arc<Balancer> {
        balancer_from_test_json(&format!(
            r#"{{"dashboard_token":"{token}","backends":[
                {{"name":"atlant","base_url":"http://atlant.test","default_slots":3}},
                {{"name":"zeus","base_url":"http://zeus.test","default_slots":4}}
            ]}}"#
        ))
    }

    async fn set(balancer: &Balancer, name: &str, free: u32, queued: u32) {
        let mut states = balancer.states.write().await;
        let state = states.get_mut(name).unwrap();
        state.up = true;
        state.free = free;
        state.queued = queued;
        state.serving = state.requested.saturating_sub(free);
    }

    /// Pick through the hard gate and release the guard again, for tests
    /// that only assert the backend choice.
    async fn pick(balancer: &Arc<Balancer>, key: Option<&str>) -> Option<String> {
        let (name, guard) = balancer.try_reserve(key, 0, None).await?;
        drop(guard);
        Some(name)
    }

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
    fn peer_health_is_parsed_into_a_fresh_view() {
        let health: Value = serde_json::from_str(
            r#"{"backends":[
                {"name":"atlant","up":true,"busy":2,"serving":2,"gate_slots":2,"max_context":262144,
                 "models":["qwen3.8-flash-next"]},
                {"name":"spark","up":false,"busy":0,"serving":0,"gate_slots":8,"max_context":196608,
                 "models":["qwen3.8-27b"]}
            ]}"#,
        )
        .unwrap();
        let view = parse_peer_health(&health, Instant::now());
        assert_eq!(view.len(), 2);
        let atlant = view.get("atlant").unwrap();
        assert!(atlant.up);
        assert_eq!(atlant.busy, 2);
        assert_eq!(atlant.gate_slots, 2);
        assert_eq!(atlant.models, vec!["qwen3.8-flash-next".to_string()]);
        assert!(!view.get("spark").unwrap().up);
        // An empty/garbage payload yields an empty view, not an error.
        assert!(parse_peer_health(&json!({}), Instant::now()).is_empty());
        assert!(parse_peer_health(&json!(null), Instant::now()).is_empty());
    }

    #[tokio::test]
    async fn a_locally_down_node_with_a_fresh_peer_view_reports_via_peer() {
        let balancer = balancer_from_test_json(
            r#"{"poll_interval_s":0.05,"peers":["http://peer.test"],
                "backends":[{"name":"n","base_url":"http://n.test","default_slots":2,"vision":true}]}"#,
        );
        // Nodes start `up` before their first poll; the peer path only
        // matters when our own view is down.
        {
            let mut states = balancer.states.write().await;
            states.get_mut("n").unwrap().up = false;
        }
        let local_up = balancer
            .states
            .read()
            .await
            .get("n")
            .map(|s| s.up)
            .unwrap_or(false);
        assert!(!balancer.up_via_peer(local_up, "n"), "no peer view yet");
        // Inject a fresh peer view.
        let view = parse_peer_health(
            &serde_json::json!({"backends":[{"name":"n","up":true,"busy":2,"serving":2,
                                             "gate_slots":2,"max_context":262144,"models":[]}]}),
            Instant::now(),
        );
        balancer
            .peer_views
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert("http://peer.test".to_string(), view);
        assert!(balancer.up_via_peer(false, "n"));
        assert_eq!(balancer.via_peer_busy(false, "n"), Some(2));
        // Once the node answers locally again, the peer view is irrelevant.
        {
            let mut states = balancer.states.write().await;
            states.get_mut("n").unwrap().up = true;
        }
        assert!(
            !balancer.up_via_peer(true, "n"),
            "a locally healthy node never reports via a peer"
        );
    }

    #[test]
    fn peer_queue_rows_are_labelled_by_node_and_skipped_when_stale() {
        let balancer = test_balancer();
        {
            let mut map = balancer
                .peer_queue
                .write()
                .unwrap_or_else(|p| p.into_inner());
            map.insert(
                "http://peer-a.test:20129".to_string(),
                PeerQueue {
                    node: "atlant".to_string(),
                    queue: 3,
                    at: Instant::now(),
                },
            );
            map.insert(
                "http://peer-b.test:20129".to_string(),
                PeerQueue {
                    node: "mira".to_string(),
                    queue: 7,
                    at: Instant::now() - Duration::from_secs(PEER_FRESH_S + 10),
                },
            );
        }
        let rows = balancer.peer_queue_snapshot();
        assert_eq!(rows.len(), 1, "a stale peer must not be listed");
        assert_eq!(rows[0]["node"], "atlant");
        assert_eq!(rows[0]["queue_waiting"], 3);
        assert_eq!(rows[0]["url"], "http://peer-a.test:20129");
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

    #[test]
    fn vision_flag_round_trips_through_the_config() {
        let cfg: Config = serde_json::from_str(
            r#"{"backends":[
                {"name":"a","base_url":"http://a.test","default_slots":2,"vision":true},
                {"name":"b","base_url":"http://b.test","default_slots":2}
            ]}"#,
        )
        .unwrap();
        assert!(cfg.backends[0].vision);
        assert!(!cfg.backends[1].vision, "default is text-only");
    }

    #[test]
    fn context_slot_rules_are_validated() {
        let cfg: Config = serde_json::from_str(
            r#"{"backends":[{"name":"x","base_url":"http://x.test","default_slots":4,
                "context_slots":[{"min_tokens":0,"slots":2},{"min_tokens":100,"slots":9}]}]}"#,
        )
        .unwrap();
        let errors = validate_config(&cfg);
        assert!(
            errors
                .iter()
                .any(|e| e.contains("min_tokens must be at least 1")),
            "errors: {errors:?}"
        );
        assert!(
            !errors.iter().any(|e| e.contains("must not exceed")),
            "rule slots are capped at runtime against live capacity: {errors:?}"
        );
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

    #[test]
    fn config_validation_rejects_unknown_kinds_and_bad_endpoints() {
        let cfg: Config = serde_json::from_str(
            r#"{"backends":[
                {"name":"a","base_url":"http://x.test","default_slots":1,"kind":"strata"},
                {"name":"a","base_url":"ftp://x","default_slots":99,"kind":"nope"},
                {"name":"u","base_url":"unix:run/x.sock","default_slots":1,"kind":"vllm"}
            ]}"#,
        )
        .unwrap();
        let joined = validate_config(&cfg).join("\n");
        assert!(joined.contains("duplicate"), "{joined}");
        assert!(joined.contains("unknown kind"), "{joined}");
        assert!(joined.contains("endpoint must be"), "{joined}");
        assert!(joined.contains("absolute"), "{joined}");
    }

    #[test]
    fn unix_endpoints_are_ipc_and_map_to_the_right_protocol() {
        let cfg: BackendCfg = serde_json::from_str(
            r#"{"name":"lm","base_url":"unix:/run/lmstudio.sock","default_slots":2,"kind":"lmstudio"}"#,
        )
        .unwrap();
        let backend = backend_from_cfg(&cfg);
        assert_eq!(backend.unix_path(), Some("/run/lmstudio.sock"));
        assert_eq!(backend.protocol(), Protocol::OpenAi);
        let cfg: BackendCfg = serde_json::from_str(
            r#"{"name":"inf","base_url":"http://127.0.0.1:8000","default_slots":1,"kind":"inference"}"#,
        )
        .unwrap();
        let backend = backend_from_cfg(&cfg);
        assert_eq!(backend.protocol(), Protocol::Strata);
        assert_eq!(backend.max_context_override, None);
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

    #[test]
    fn admin_state_masks_and_restores_secrets() {
        let original = json!({
            "dashboard_token": "tok",
            "backends": [{"name": "a", "api_key": "k1"}, {"name": "b"}]
        });
        let mut shown = original.clone();
        redact_config(&mut shown);
        assert_eq!(shown["dashboard_token"], "***");
        assert_eq!(shown["backends"][0]["api_key"], "***");
        assert!(shown["backends"][1].get("api_key").is_none());
        // An env placeholder is not a secret: keep it visible so the editor
        // round-trips it instead of writing the expanded key back to disk.
        let mut templated = json!({"backends": [{"name": "p", "api_key": "${INFERNIX_API_KEY}"}]});
        redact_config(&mut templated);
        assert_eq!(templated["backends"][0]["api_key"], "${INFERNIX_API_KEY}");
        let current = templated.clone();
        restore_secrets(&mut templated, &current);
        assert_eq!(templated["backends"][0]["api_key"], "${INFERNIX_API_KEY}");
        restore_secrets(&mut shown, &original);
        assert_eq!(shown["dashboard_token"], "tok");
        assert_eq!(shown["backends"][0]["api_key"], "k1");
        // An explicit empty value removes the secret instead of restoring it.
        let mut cleared = json!({
            "dashboard_token": "",
            "backends": [{"name": "a", "api_key": ""}]
        });
        restore_secrets(&mut cleared, &original);
        assert!(cleared.get("dashboard_token").is_none());
        assert!(cleared["backends"][0].get("api_key").is_none());
        // A new node never inherits another node's key.
        let mut fresh = json!({"backends": [{"name": "c", "api_key": "***"}]});
        restore_secrets(&mut fresh, &original);
        assert!(fresh["backends"][0].get("api_key").is_none());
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
    async fn admin_password_session_authorizes() {
        use axum::http::HeaderValue;
        let balancer = balancer_from_test_json(
            r#"{"admin_password":"secret","backends":[
                {"name":"a","base_url":"http://a.test","default_slots":1}]}"#,
        );
        let mut headers = HeaderMap::new();
        assert!(!balancer.admin_authorized(&headers).await);
        balancer
            .admin_sessions
            .write()
            .await
            .insert("sid".into(), Instant::now());
        headers.insert(
            header::COOKIE,
            HeaderValue::from_static("inference_admin=sid"),
        );
        assert!(balancer.admin_authorized(&headers).await);
    }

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

    #[test]
    fn env_placeholders_expand_only_when_defined() {
        fn lookup(name: &str) -> Option<String> {
            (name == "KEY").then(|| "secret".to_string())
        }
        assert_eq!(expand_env_with("Bearer ${KEY}", lookup), "Bearer secret");
        assert_eq!(expand_env_with("${KEY}-${KEY}", lookup), "secret-secret");
        assert_eq!(expand_env_with("${MISSING}", lookup), "${MISSING}");
        assert_eq!(expand_env_with("plain", lookup), "plain");
    }

    #[test]
    fn local_overrides_rewrite_the_fleet_address_for_one_host() {
        let mut cfg: Config = serde_json::from_str(
            r#"{
            "backends": [{"name":"mira","base_url":"http://10.0.44.4:8010",
                          "hw_url":"http://10.0.44.4:8099/hw",
                          "requests_url":"http://10.0.44.4:8099/requests"}],
            "local_overrides": {"mira": "http://host.docker.internal:8010"}
        }"#,
        )
        .unwrap();
        apply_local_overrides(&mut cfg);
        assert_eq!(cfg.backends[0].base_url, "http://host.docker.internal:8010");
        assert_eq!(
            cfg.backends[0].hw_url.as_deref(),
            Some("http://host.docker.internal:8099/hw")
        );
        assert_eq!(
            cfg.backends[0].requests_url.as_deref(),
            Some("http://host.docker.internal:8099/requests")
        );
        // A second pass is idempotent: the base already is the override.
        apply_local_overrides(&mut cfg);
        assert_eq!(cfg.backends[0].base_url, "http://host.docker.internal:8010");
    }

    fn seed_token(balancer: &Arc<Balancer>, token: store::TokenCfg) {
        balancer
            .tokens
            .write()
            .unwrap()
            .insert(token.hash.clone(), token);
    }

    fn bearer(value: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::AUTHORIZATION,
            format!("Bearer {value}").parse().unwrap(),
        );
        headers
    }

    fn plain_token(id: &str, secret: &str) -> store::TokenCfg {
        store::TokenCfg {
            id: id.to_string(),
            hash: hash_secret(secret),
            hint: format!("ib_…{id}"),
            enabled: true,
            ..Default::default()
        }
    }

    #[test]
    fn glob_allowlists_match_model_families() {
        assert!(glob_match("qwen3.8-*", "qwen3.8-27b"));
        assert!(glob_match("*", "anything"));
        assert!(glob_match("qwen?.8-27b", "qwen3.8-27b"));
        assert!(!glob_match("qwen3.8-27b", "qwen3.8-27b-lr"));
        assert!(!glob_match("glm-*", "qwen3.8-27b"));
    }

    #[test]
    fn utc_calendar_matches_known_dates() {
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(20_000), (2024, 10, 4));
    }

    #[tokio::test]
    async fn an_unknown_token_is_rejected_even_in_open_mode() {
        let balancer = test_balancer();
        let error = balancer.identify(&bearer("nope")).unwrap_err();
        assert_eq!(error.status(), StatusCode::UNAUTHORIZED);
        // No token at all is fine while auth is open.
        assert!(balancer.identify(&HeaderMap::new()).unwrap().is_none());
    }

    #[tokio::test]
    async fn token_mode_requires_a_token() {
        let balancer = test_balancer();
        balancer.hot.write().unwrap().auth_mode = "token".to_string();
        let error = balancer.identify(&HeaderMap::new()).unwrap_err();
        assert_eq!(error.status(), StatusCode::UNAUTHORIZED);
        seed_token(&balancer, plain_token("t1", "secret-1"));
        let identity = balancer.identify(&bearer("secret-1")).unwrap().unwrap();
        assert_eq!(identity.token.id, "t1");
    }

    #[tokio::test]
    async fn a_disabled_token_or_user_is_forbidden() {
        let balancer = test_balancer();
        let mut token = plain_token("t1", "secret-1");
        token.enabled = false;
        seed_token(&balancer, token);
        assert_eq!(
            balancer.identify(&bearer("secret-1")).unwrap_err().status(),
            StatusCode::FORBIDDEN
        );

        let mut token = plain_token("t2", "secret-2");
        token.user = Some("alice".to_string());
        seed_token(&balancer, token);
        balancer.users.write().unwrap().insert(
            "alice".to_string(),
            store::UserCfg {
                name: "alice".to_string(),
                enabled: false,
                ..Default::default()
            },
        );
        assert_eq!(
            balancer.identify(&bearer("secret-2")).unwrap_err().status(),
            StatusCode::FORBIDDEN
        );
    }

    #[tokio::test]
    async fn model_allowlist_limits_a_token() {
        let balancer = test_balancer();
        let mut token = plain_token("t1", "secret-1");
        token.models = vec!["qwen3.8-27b".to_string()];
        seed_token(&balancer, token);
        let identity = balancer.identify(&bearer("secret-1")).unwrap().unwrap();
        assert!(balancer.admit(&identity, Some("qwen3.8-27b")).is_ok());
        let error = balancer
            .admit(&identity, Some("qwen3.8-flash-next"))
            .unwrap_err();
        assert_eq!(error.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn rpm_limit_counts_requests_in_the_window() {
        let balancer = test_balancer();
        let mut token = plain_token("t1", "secret-1");
        token.rpm = Some(2);
        seed_token(&balancer, token);
        let identity = balancer.identify(&bearer("secret-1")).unwrap().unwrap();
        assert!(balancer.admit(&identity, None).is_ok());
        assert!(balancer.admit(&identity, None).is_ok());
        assert_eq!(
            balancer.admit(&identity, None).unwrap_err().status(),
            StatusCode::TOO_MANY_REQUESTS
        );
    }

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

    async fn acquire(
        balancer: &Balancer,
        identity: Option<&Identity>,
        ip: Option<&str>,
        model: Option<&str>,
    ) -> Result<Vec<ModelLaneSlot>, LaneBlock> {
        balancer.try_acquire_model_lanes(identity, ip, model).await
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
            (matches!(result, Ok(_)), started.elapsed())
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

    #[test]
    fn lane_store_policy_is_a_validated_setting() {
        let body: ModelLanesBody = serde_json::from_str(
            r#"{"models":{},"totals":{},"policy":"closed","default":0,"total_default":0}"#,
        )
        .unwrap();
        assert_eq!(body.policy.as_deref(), Some("closed"));
        let body: ModelLanesBody =
            serde_json::from_str(r#"{"models":{},"totals":{},"policy":"local"}"#).unwrap();
        assert_eq!(body.policy.as_deref(), Some("local"));
    }

    #[test]
    fn user_body_keeps_lanes_absent_and_clears_on_null() {
        let body: UserBody = serde_json::from_str(r#"{"name":"alice"}"#).unwrap();
        assert!(body.model_lanes.is_none());
        let body: UserBody =
            serde_json::from_str(r#"{"name":"alice","model_lanes":null}"#).unwrap();
        assert!(matches!(body.model_lanes, Some(None)));
        let body: UserBody = serde_json::from_str(r#"{"name":"alice","model_lanes":{}}"#).unwrap();
        assert!(matches!(body.model_lanes, Some(Some(map)) if map.is_empty()));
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

    #[test]
    fn client_ip_prefers_forwarded_for_only_when_trusted() {
        let mut headers = HeaderMap::new();
        headers.insert("x-forwarded-for", "1.2.3.4, 5.6.7.8".parse().unwrap());
        let peer: std::net::SocketAddr = "127.0.0.1:5555".parse().unwrap();
        assert_eq!(
            client_ip(&headers, Some(peer), false).as_deref(),
            Some("127.0.0.1")
        );
        assert_eq!(
            client_ip(&headers, Some(peer), true).as_deref(),
            Some("1.2.3.4")
        );
        assert!(client_ip(&HeaderMap::new(), None, true).is_none());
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

    #[test]
    fn a_cloud_node_carries_a_static_catalog_and_a_model_map() {
        let cfg: Config = serde_json::from_str(
            r#"{"backends":[{"name":"cloud","kind":"cloud","base_url":"https://api.example.com",
                             "cloud":true,"models":["qwen3.8-flash-next"],
                             "model_map":{"qwen3.8-flash-next":"vendor/model-v1"}}]}"#,
        )
        .unwrap();
        assert!(
            validate_config(&cfg).is_empty(),
            "{:?}",
            validate_config(&cfg)
        );
        let backend = backend_from_cfg(&cfg.backends[0]);
        assert!(backend.cloud);
        assert_eq!(backend.static_models, vec!["qwen3.8-flash-next"]);
        assert_eq!(
            backend
                .model_map
                .get("qwen3.8-flash-next")
                .map(String::as_str),
            Some("vendor/model-v1")
        );
        // Unknown kinds are still rejected; cloud is not a licence for typos.
        let bad: Config = serde_json::from_str(
            r#"{"backends":[{"name":"x","kind":"clod","base_url":"http://h:1"}]}"#,
        )
        .unwrap();
        assert!(!validate_config(&bad).is_empty());
    }

    #[test]
    fn model_map_rewrites_only_mapped_models() {
        let map: HashMap<String, String> = [(
            "qwen3.8-flash-next".to_string(),
            "vendor/model-v1".to_string(),
        )]
        .into_iter()
        .collect();
        let body = br#"{"model":"qwen3.8-flash-next","messages":[]}"#;
        let rewritten = remap_model_body(body, &map).expect("mapped");
        let value: Value = serde_json::from_slice(&rewritten).unwrap();
        assert_eq!(value["model"], "vendor/model-v1");
        // Unmapped model and a non-JSON body are passed through untouched.
        assert!(remap_model_body(br#"{"model":"other"}"#, &map).is_none());
        assert!(remap_model_body(b"not json", &map).is_none());
        assert!(remap_model_body(body, &HashMap::new()).is_none());
    }

    #[test]
    fn url_host_port_defaults_by_scheme() {
        assert_eq!(
            url_host_port("https://api.example.com/v1"),
            Some(("api.example.com".to_string(), 443))
        );
        assert_eq!(
            url_host_port("http://10.0.44.10:8095"),
            Some(("10.0.44.10".to_string(), 8095))
        );
        assert_eq!(url_host_port("unix:/run/x.sock"), None);
    }

    #[test]
    fn telemetry_token_is_redacted_and_restored() {
        let mut current = json!({
            "backends": [{"name": "spark", "telemetry_token": "s3cret"}]
        });
        let mut redacted = current.clone();
        redact_config(&mut redacted);
        assert_eq!(redacted["backends"][0]["telemetry_token"], "***");

        let mut incoming = json!({
            "backends": [{"name": "spark", "telemetry_token": "***"}]
        });
        restore_secrets(&mut incoming, &current);
        assert_eq!(incoming["backends"][0]["telemetry_token"], "s3cret");

        current["backends"][0]["telemetry_token"] = json!("${SPARK_TELEMETRY_TOKEN}");
        let mut placeholder = current.clone();
        redact_config(&mut placeholder);
        assert_eq!(
            placeholder["backends"][0]["telemetry_token"],
            "${SPARK_TELEMETRY_TOKEN}"
        );
    }

    #[test]
    fn unified_memory_is_tri_state() {
        let balancer = balancer_from_test_json(
            r#"{"backends":[
                {"name":"auto","base_url":"http://a.test"},
                {"name":"on","base_url":"http://b.test","unified_memory":true},
                {"name":"off","base_url":"http://c.test","unified_memory":false}
            ]}"#,
        );
        assert_eq!(balancer.backend("auto").unwrap().unified_memory, None);
        assert_eq!(balancer.backend("on").unwrap().unified_memory, Some(true));
        assert_eq!(balancer.backend("off").unwrap().unified_memory, Some(false));
    }

    #[test]
    fn incoming_authorization_is_not_forwarded() {
        let request = axum::http::Request::builder()
            .header(header::AUTHORIZATION, "Bearer client-key")
            .header("x-conversation-id", "c1")
            .body(())
            .unwrap();
        let (parts, _) = request.into_parts();
        let headers = forwarded_headers(&parts);
        assert!(!headers.contains_key(header::AUTHORIZATION));
        assert_eq!(headers.get("x-conversation-id").unwrap(), "c1");
    }

    #[test]
    fn request_model_is_read_from_the_body() {
        assert_eq!(
            body_model(br#"{"model":"qwen3.8-27b","messages":[]}"#).as_deref(),
            Some("qwen3.8-27b")
        );
        assert_eq!(body_model(br#"{"messages":[]}"#), None);
        assert_eq!(body_model(br#"not json"#), None);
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

    #[test]
    fn conversation_key_is_stable_across_turns() {
        let first = br#"{"model":"m","messages":[{"role":"system","content":"sys"},{"role":"user","content":"hello"}]}"#;
        let later = br#"{"model":"m","messages":[{"role":"system","content":"sys"},{"role":"user","content":"hello"},{"role":"assistant","content":"hi"},{"role":"user","content":"next"}]}"#;
        assert_eq!(
            conversation_key(&HeaderMap::new(), first),
            conversation_key(&HeaderMap::new(), later)
        );
    }

    #[test]
    fn conversation_key_separates_conversations() {
        let a = br#"{"model":"m","messages":[{"role":"user","content":"one"}]}"#;
        let b = br#"{"model":"m","messages":[{"role":"user","content":"two"}]}"#;
        assert_ne!(
            conversation_key(&HeaderMap::new(), a),
            conversation_key(&HeaderMap::new(), b)
        );
    }

    #[test]
    fn explicit_session_header_wins() {
        let mut headers = HeaderMap::new();
        headers.insert("x-session-id", "s1".parse().unwrap());
        assert_eq!(conversation_key(&headers, b"{}"), Some("h:s1".to_string()));
    }

    #[test]
    fn dashboard_token_is_compared_safely() {
        assert!(token_matches("s3cret", "s3cret"));
        assert!(!token_matches("s3cret", "s3cres"));
    }

    #[test]
    fn dashboard_auth_accepts_bearer_cookie_and_header() {
        let balancer = test_balancer_with_token("s3cret");
        let mut headers = HeaderMap::new();
        assert!(!dashboard_allowed(&balancer, &headers));
        headers.insert(header::AUTHORIZATION, "Bearer s3cret".parse().unwrap());
        assert!(dashboard_allowed(&balancer, &headers));
        let mut cookie = HeaderMap::new();
        cookie.insert(
            header::COOKIE,
            "a=1; strata_dashboard=s3cret; b=2".parse().unwrap(),
        );
        assert!(dashboard_allowed(&balancer, &cookie));
        let mut direct = HeaderMap::new();
        direct.insert("x-dashboard-token", "s3cret".parse().unwrap());
        assert!(dashboard_allowed(&balancer, &direct));
        let mut wrong = HeaderMap::new();
        wrong.insert("x-dashboard-token", "nope".parse().unwrap());
        assert!(!dashboard_allowed(&balancer, &wrong));
    }

    #[test]
    fn open_dashboard_needs_no_token() {
        let balancer = test_balancer();
        assert!(dashboard_allowed(&balancer, &HeaderMap::new()));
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

    #[test]
    fn token_hint_is_safe_for_arbitrary_client_input() {
        let hint = token_hint("ib_d9a52e11aa22bb33cc44dd55ee66ff7707ad");
        assert_eq!(hint, "ib_d9a52e…07ad");
        // A client can send anything; none of it may panic.
        assert_eq!(token_hint("short"), "len=5 chars");
        assert_eq!(token_hint(""), "len=0 chars");
        assert_eq!(token_hint("токен-на-кириллице-длинный"), "токен-на-…нный");
    }

    #[test]
    fn unresolved_placeholders_are_recognised() {
        assert!(unresolved_placeholder("${ADMIN_PASSWORD}"));
        assert!(unresolved_placeholder(" ${DASHBOARD_TOKEN} "));
        assert!(!unresolved_placeholder("secret-value"));
        assert!(!unresolved_placeholder(""));
        assert!(!unresolved_placeholder("${not-closed"));
        // A resolved value that merely starts with a dollar is fine.
        assert!(!unresolved_placeholder("$ecret"));
    }

    #[test]
    fn assets_revalidate_by_etag_instead_of_a_long_max_age() {
        // The ETag has to be stable for one body and distinct between assets;
        // a deploy changes the body, so the browser sees a new validator.
        assert_eq!(asset_etag(DASHBOARD_JS), asset_etag(DASHBOARD_JS));
        assert_ne!(asset_etag(DASHBOARD_JS), asset_etag(GRIDSTACK_JS));
        assert_ne!(asset_etag(GRIDSTACK_JS), asset_etag(GRIDSTACK_CSS));
        assert!(asset_etag(DASHBOARD_JS).starts_with('"'));
        assert!(asset_etag(DASHBOARD_JS).ends_with('"'));
    }

    #[test]
    fn live_request_tracks_proxy_output_and_removes_itself() {
        let store = Arc::new(LiveStore::default());
        let handle = store.register(
            "mera".to_string(),
            Some("m".to_string()),
            Some(42),
            Some("alice".to_string()),
            Some("10.0.0.7".to_string()),
            Instant::now(),
        );
        handle.request.touch(8);
        let rows = store.snapshot("mera");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["user"], "alice");
        assert_eq!(rows[0]["ip"], "10.0.0.7");
        assert_eq!(rows[0]["prompt_tokens"], 42);
        assert_eq!(rows[0]["generated"], 2);
        assert_eq!(rows[0]["model"], "m");
        drop(handle);
        assert!(store.snapshot("mera").is_empty());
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
        let text = "tensorfold:server_info{model=\"m\",backend=\"cuda\",version=\"1.2.2\",instance=\"x\"} 1\n";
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
        assert_eq!(engine_capacity_from_hardware(&json!({"gpu_util": 1.0})), None);
    }

    #[test]
    fn slot_capacity_is_not_part_of_serialized_backend_config() {
        let cfg: BackendCfg = serde_json::from_str(
            r#"{"name":"legacy","base_url":"http://a.test","default_slots":6}"#,
        )
        .unwrap();
        let encoded = serde_json::to_value(&cfg).unwrap();
        assert!(encoded.get("default_slots").is_none());
        assert_eq!(cfg.name, "legacy");
    }

    #[test]
    fn backend_kind_defaults_to_strata() {
        let balancer = balancer_from_test_json(
            r#"{"backends":[{"name":"a","base_url":"http://a","default_slots":3}]}"#,
        );
        assert_eq!(balancer.backend("a").unwrap().kind, "strata");
    }

    #[test]
    fn config_accepts_vllm_kind() {
        let balancer = balancer_from_test_json(
            r#"{"backends":[
                {"name":"atlant","base_url":"http://a","default_slots":3},
                {"name":"spark","base_url":"http://s","default_slots":4,"kind":"vllm"}
            ]}"#,
        );
        assert_eq!(balancer.backend("spark").unwrap().kind, "vllm");
        assert_eq!(balancer.backends().len(), 2);
    }

    #[test]
    fn shutdown_drain_defaults_and_overrides() {
        let cfg: Config = serde_json::from_str(
            r#"{"backends":[{"name":"a","base_url":"http://a","default_slots":1}]}"#,
        )
        .unwrap();
        assert_eq!(cfg.shutdown_drain_s, 300.0);

        let cfg: Config = serde_json::from_str(
            r#"{"shutdown_drain_s":120,"backends":[{"name":"a","base_url":"http://a","default_slots":1}]}"#,
        )
        .unwrap();
        assert_eq!(cfg.shutdown_drain_s, 120.0);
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
}
