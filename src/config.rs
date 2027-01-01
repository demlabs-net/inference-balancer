//! Configuration file: schema, env placeholders, validation, secrets, backups.

use super::*;

#[derive(Debug, Clone, Deserialize, serde::Serialize)]
pub(crate) struct BackendCfg {
    pub(crate) name: String,
    pub(crate) base_url: String,
    /// Display order in the dashboard and the admin node list. The store
    /// seeds it from the file order; edits keep it stable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) order: Option<u32>,
    /// `strata` (default) reads `/v1/status` + `/metrics` (JSON). `vllm` reads
    /// `/v1/models` + the Prometheus `/metrics`: running/waiting gauges are
    /// mapped onto the Strata `live` shape so selection and the dashboard work
    /// unchanged for an OpenAI-compatible engine.
    #[serde(default = "default_kind")]
    pub(crate) kind: String,
    /// Optional hardware telemetry endpoint for any backend. A small JSON
    /// server returning `cpu`, `ram_used`, `ram_total`, `gpu_util`,
    /// `gpu_temp`, `gpu_power`, `gpus` (Strata can expose its own snapshot;
    /// `hw_url` overrides it with fresher data). The built-in
    /// `/hw/local` route serves the balancer's own host.
    #[serde(default)]
    pub(crate) hw_url: Option<String>,
    /// Optional JSON array of completed requests from an engine log sidecar.
    /// Used for per-request values an OpenAI-compatible engine does not return
    /// (TensorFold cached tokens, engine-side TTFT and finish reason).
    #[serde(default)]
    pub(crate) requests_url: Option<String>,
    /// Optional bearer token for `hw_url` and `requests_url`, resolved from the
    /// balancer environment like api_key. Keeps the sidecar endpoints closed.
    #[serde(default)]
    pub(crate) telemetry_token: Option<String>,
    /// Dashboard model label. Backends with the same label form one per-model
    /// block (e.g. atlant and zeus both serve `qwen3.8-flash-next`). Defaults
    /// to the backend's advertised model id.
    #[serde(default)]
    pub(crate) label: Option<String>,
    /// Sent to this backend as `Authorization: Bearer <key>` on every poll and
    /// proxied request. Clients of the balancer keep their own credentials.
    #[serde(default)]
    pub(crate) api_key: Option<String>,
    /// Served context window when the engine does not report one (LM Studio,
    /// MLX-VLM, plain OpenAI servers). Absent = read the engine telemetry.
    #[serde(default)]
    pub(crate) max_context: Option<u32>,
    /// Higher priority wins for new conversations when several nodes have a
    /// free slot. Stickiness still keeps a conversation where it already is.
    #[serde(default)]
    pub(crate) priority: u32,
    /// The host shares one memory pool between CPU and GPU (NVIDIA GB10,
    /// Apple silicon/Metal, Strix Halo). Absent = auto-detect from telemetry;
    /// true/false force the dashboard's single MEM gauge or separate RAM+VRAM.
    #[serde(default)]
    pub(crate) unified_memory: Option<bool>,
    /// Disabled nodes are polled (the dashboard still shows them) but never
    /// receive work. Persisted; toggled from the admin without a restart.
    #[serde(default = "default_true")]
    pub(crate) enabled: bool,
    /// The node accepts requests that carry images or video. A media request
    /// is routed only to vision-capable backends; text keeps flowing to every
    /// node regardless.
    #[serde(default)]
    pub(crate) vision: bool,
    /// Context-class caps: a request whose estimated context reaches
    /// `min_tokens` competes for at most `slots` of this backend's gate slots
    /// (first matching rule wins); the remaining slots stay open for short
    /// work. Long prefills serialize a many-stream node (GB10), so capping
    /// them keeps short requests streaming while the long ones wait here.
    #[serde(default)]
    pub(crate) context_slots: Vec<ContextSlotRule>,
    /// This node is a cloud provider (an upstream API this fleet does not run)
    /// rather than a local engine. Display only; routing treats it normally.
    #[serde(default)]
    pub(crate) cloud: bool,
    /// Static model catalog. A cloud provider often exposes no `/v1/models`
    /// (or names models differently), so the admin lists them here; the names
    /// are advertised and routed exactly like engine-reported ones.
    #[serde(default)]
    pub(crate) models: Vec<String>,
    /// Client model name → upstream model name. Lets a token model
    /// (`qwen3.8-flash-next`) ride on a provider's own id
    /// (`qwen/qwen3.8-flash-next-2026-11-01`).
    #[serde(default)]
    pub(crate) model_map: Option<HashMap<String, String>>,
    /// The physical machine this engine runs on. Several backends sharing one
    /// id are ONE compute node: the dashboard groups their cards under it and
    /// shows the machine's hardware once. Absent = the engine is its own node.
    #[serde(default)]
    pub(crate) compute_node: Option<String>,
    /// Pinned slot count for an engine that reports no capacity anywhere
    /// (no hw sidecar, no slot count in `/health`, no KV concurrency metric
    /// — e.g. muse-inference's bare `{"status":"ok"}`). Only a fallback: any
    /// live telemetry source still wins. Absent = telemetry only.
    #[serde(default)]
    pub(crate) engine_slots: Option<u32>,
}

/// One `context_slots` entry of a backend config.
#[derive(Debug, Clone, Deserialize, serde::Serialize)]
pub(crate) struct ContextSlotRule {
    /// Estimated context (prompt + max_tokens) at or above which the rule applies.
    pub(crate) min_tokens: u32,
    /// How many of the backend's gate slots long requests may hold at once.
    pub(crate) slots: u32,
}

fn default_true() -> bool {
    true
}

fn default_kind() -> String {
    "strata".into()
}

#[derive(Debug, Clone, Deserialize, serde::Serialize)]
pub(crate) struct Config {
    #[serde(default = "default_listen")]
    pub(crate) listen: String,
    #[serde(default = "default_port")]
    pub(crate) port: u16,
    #[serde(default = "default_poll")]
    pub(crate) poll_interval_s: f64,
    /// Other balancers of the cluster. Their /health is polled so a node this
    /// balancer cannot reach (a degraded network path, not a dead node) is
    /// still reported with its real busy/serving state — dashboards stay
    /// consistent across the fleet. Display only: routing follows what this
    /// balancer can reach itself, because forwarding needs its own path.
    #[serde(default)]
    pub(crate) peers: Vec<String>,
    /// Trust `X-Forwarded-For` for the client address (bootstrap-only: a proxy
    /// in front of this balancer is a property of the host, not the fleet).
    #[serde(default)]
    pub(crate) trust_forwarded_for: bool,
    #[serde(default = "default_stick_ttl")]
    pub(crate) stick_ttl_s: f64,
    #[serde(default = "default_connect_timeout")]
    pub(crate) connect_timeout_s: f64,
    #[serde(default = "default_read_timeout")]
    pub(crate) read_timeout_s: f64,
    #[serde(default = "default_down_cooldown")]
    pub(crate) down_cooldown_s: f64,
    /// How long a request may wait for a free engine slot in the balancer's
    /// own queue before 503. The balancer never forwards more concurrent
    /// requests to a backend than its slot count: "over the slots" engine
    /// processing (outside_slots) slows every conversation 3-4x, so waiting
    /// here is strictly better than joining that queue there.
    #[serde(default = "default_queue_timeout")]
    pub(crate) queue_timeout_s: f64,
    /// How long a stop/restart may wait for in-flight generations to finish
    /// before cutting them off. A cut stream looks like a cancel to the engine
    /// and like "upstream connection lost" to the agent, so the drain follows
    /// the requests themselves instead of a fixed short window. Keep systemd's
    /// TimeoutStopSec above this value.
    #[serde(default = "default_shutdown_drain")]
    pub(crate) shutdown_drain_s: f64,
    /// Optional dashboard/API token. Empty or absent keeps the page open (the previous behaviour).
    #[serde(default)]
    pub(crate) dashboard_token: Option<String>,
    /// Password for the admin page (password-only login, no username). Empty
    /// or absent keeps the admin open, protected by dashboard_token only.
    #[serde(default)]
    pub(crate) admin_password: Option<String>,
    /// Shared configuration store (NATS JetStream KV). Absent = file mode,
    /// the previous behaviour: the admin writes this file and restarts.
    #[serde(default)]
    pub(crate) store: Option<store::StoreSection>,
    /// Per-host address overrides, bootstrap-only (never stored in the bucket):
    /// a node whose fleet address is unreachable from *this* host, e.g. a
    /// container that can only reach its host through `host.docker.internal`.
    /// Maps a backend name to the address this balancer should use; the host
    /// part of `hw_url`/`requests_url` follows the same rule.
    #[serde(default)]
    local_overrides: Option<HashMap<String, String>>,
    pub(crate) backends: Vec<BackendCfg>,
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

/// `${NAME}` in an `api_key` is replaced from the balancer's environment, so
/// the config file can be committed without the secret. A missing variable
/// leaves the placeholder literal, which fails authentication visibly instead
/// of silently sending an empty key.
pub(crate) fn expand_env(raw: &str) -> String {
    expand_env_with(raw, |name| std::env::var(name).ok())
}

/// `${NAME}` that no environment variable resolved — the placeholder survived
/// expansion, which means the deployment is missing a variable.
pub(crate) fn unresolved_placeholder(value: &str) -> bool {
    let trimmed = value.trim();
    trimmed.starts_with("${") && trimmed.ends_with('}')
}

pub(crate) fn expand_env_with<F: Fn(&str) -> Option<String>>(raw: &str, lookup: F) -> String {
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

// ── admin: configuration, nodes, runtime controls ───────────────────────

/// Same rules the admin UI shows inline. Kept in one place so a hand-written
/// JSON config cannot bypass them.
pub(crate) fn validate_config(cfg: &Config) -> Vec<String> {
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
    for (label, value, max) in [
        ("poll_interval_s", cfg.poll_interval_s, 300.0),
        ("stick_ttl_s", cfg.stick_ttl_s, 30.0 * 86_400.0),
        ("connect_timeout_s", cfg.connect_timeout_s, 300.0),
        ("read_timeout_s", cfg.read_timeout_s, 86_400.0),
        ("down_cooldown_s", cfg.down_cooldown_s, 86_400.0),
        ("queue_timeout_s", cfg.queue_timeout_s, 86_400.0),
        ("shutdown_drain_s", cfg.shutdown_drain_s, 86_400.0),
    ] {
        if !value.is_finite() || value < 0.0 {
            errors.push(format!("{label} must be a non-negative number"));
        } else if value > max {
            // Duration::from_secs_f64 panics on overflow; reject absurd values
            // and keep every timeout representable.
            errors.push(format!("{label} must be at most {max} seconds"));
        }
    }
    // The raw JSON editor bypasses the form's min/max, and a 0.01 s health
    // poll turns every node into a hammer. 0.05 s is the fastest anything
    // here (including the test harnesses) ever asks for; 300 s the slowest
    // useful.
    if !(0.05..=300.0).contains(&cfg.poll_interval_s) && cfg.poll_interval_s >= 0.0 {
        errors.push("poll_interval_s must be within 0.05..300 seconds".to_string());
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
pub(crate) fn node_types() -> Value {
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

pub(crate) fn read_config_checked(path: &Path) -> (Value, Option<String>) {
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
pub(crate) fn redact_config(value: &mut Value) {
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
    if let Some(store) = object.get_mut("store").and_then(Value::as_object_mut) {
        if store
            .get("password")
            .and_then(Value::as_str)
            .is_some_and(|secret| !secret.is_empty() && !secret.contains("${"))
        {
            store.insert("password".to_string(), json!("***"));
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
pub(crate) fn restore_secrets(incoming: &mut Value, current: &Value) {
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
    let current_store_password = cur
        .get("store")
        .and_then(|store| store.get("password"))
        .and_then(Value::as_str)
        .filter(|secret| !secret.is_empty())
        .map(str::to_string);
    if let Some(store) = inc.get_mut("store").and_then(Value::as_object_mut) {
        match store.get("password").and_then(Value::as_str) {
            Some("***") => match current_store_password {
                Some(secret) => {
                    store.insert("password".to_string(), json!(secret));
                }
                None => {
                    store.remove("password");
                }
            },
            Some("") => {
                store.remove("password");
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

pub(crate) fn list_backups(path: &Path) -> Vec<Value> {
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
pub(crate) fn backup_config(path: &Path) -> anyhow::Result<Option<String>> {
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

pub(crate) fn atomic_write(path: &Path, text: &str) -> anyhow::Result<()> {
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

/// Overlay a store snapshot onto the bootstrap config: the fleet decides the
/// backend list and the tunables, the file keeps only bootstrap fields
/// (listen, port, the store connection itself).
pub(crate) fn apply_snapshot_to_cfg(cfg: &mut Config, snapshot: &store::Snapshot) {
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
    // Store settings are authoritative: an absent secret means it was removed,
    // not that the bootstrap file's value should resurrect it.
    cfg.admin_password = s.admin_password.clone();
    cfg.dashboard_token = s.dashboard_token.clone();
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

pub(crate) fn apply_local_overrides(cfg: &mut Config) {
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
