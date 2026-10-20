//! Least-loaded OpenAI-compatible balancer in front of two Strata engines.
//!
//! 9router picks a provider connection by static priority and knows nothing
//! about the engines' slots/queues, so while one engine is saturated it keeps
//! sending requests there. This service reads `/v1/status`
//! (`concurrency.serving` / `requested`) and `/metrics` (`live.queued`) from
//! every backend and sends each request to an engine with a free slot, or to
//! the shortest queue when both are busy.
//!
//! Conversations stay on their engine while it has capacity: Strata keeps
//! prompt checkpoints, and moving a conversation loses that prefix cache. When
//! the pinned engine fills up and the other has a free slot, the conversation
//! moves.
//!
//! Run: `strata-balancer --config /opt/strata-balancer/config.json`

use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{
        atomic::{AtomicU32, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use axum::{
    body::Body,
    extract::{DefaultBodyLimit, Query, Request, State},
    http::{header, HeaderMap, StatusCode},
    response::{Html, IntoResponse, Response},
    routing::{any, get},
    Router,
};
use futures_util::Stream;
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::{net::TcpListener, sync::RwLock};

const MAX_STICKY: usize = 512;
const MAX_BODY_BYTES: usize = 64 * 1024 * 1024;
// A per-run id must not key stickiness: it changes every turn and would send
// each turn to a different engine. Only conversation-scoped headers qualify.
const STICKY_HEADERS: [&str; 3] = ["x-conversation-id", "x-session-id", "x-thread-id"];

#[derive(Debug, Clone, Deserialize)]
struct BackendCfg {
    name: String,
    base_url: String,
    #[serde(default = "one")]
    default_slots: u32,
}

fn one() -> u32 {
    1
}

#[derive(Debug, Clone, Deserialize)]
struct Config {
    #[serde(default = "default_listen")]
    listen: String,
    #[serde(default = "default_port")]
    port: u16,
    #[serde(default = "default_poll")]
    poll_interval_s: f64,
    #[serde(default = "default_stick_ttl")]
    stick_ttl_s: f64,
    #[serde(default = "default_connect_timeout")]
    connect_timeout_s: f64,
    #[serde(default = "default_read_timeout")]
    read_timeout_s: f64,
    #[serde(default = "default_down_cooldown")]
    down_cooldown_s: f64,
    /// Optional dashboard/API token. Empty or absent keeps the page open (the previous behaviour).
    #[serde(default)]
    dashboard_token: Option<String>,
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
    /// None when `/v1/status` answered but `/metrics` did not: keep the previous detail instead of
    /// replacing a usable last snapshot with Null.
    detail: Option<Value>,
}

impl BackendState {
    fn new(slots: u32) -> Self {
        Self {
            up: true,
            free: slots,
            requested: slots,
            ..Default::default()
        }
    }
}

struct Backend {
    name: String,
    base_url: String,
    default_slots: u32,
}

struct InflightGuard {
    counter: Arc<AtomicU32>,
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::Relaxed);
    }
}

struct GuardedStream<S> {
    inner: S,
    _inflight: Option<InflightGuard>,
    _log: LogGuard,
}

impl<S: Stream + Unpin> Stream for GuardedStream<S> {
    type Item = S::Item;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        std::pin::Pin::new(&mut self.inner).poll_next(cx)
    }
}

/// One line per finished request (or client disconnect), with the real total
/// time: logging at header time made queued requests look fast.
struct LogGuard {
    name: String,
    path: String,
    status: u16,
    started: Instant,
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
) {
    let Ok(mut queue) = recent.lock() else { return };
    queue.push_front(json!({
        "at": unix_now(),
        "backend": backend,
        "path": path,
        "status": status,
        "ms": ms,
    }));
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
        push_recent(&self.recent, &self.name, &self.path, self.status, ms);
    }
}

struct Balancer {
    cfg: Config,
    backends: Vec<Backend>,
    states: RwLock<HashMap<String, BackendState>>,
    sticky: RwLock<HashMap<String, (String, Instant)>>,
    down_until: RwLock<HashMap<String, Instant>>,
    /// Requests dispatched through this proxy and not yet finished, per
    /// backend. `serving` stops at the slot count, so once an engine is full
    /// this is the only signal of how deep its queue is.
    inflight: HashMap<String, Arc<AtomicU32>>,
    /// The proxy's own finished requests, newest first (dashboard log).
    recent: Arc<Mutex<VecDeque<Value>>>,
    client: reqwest::Client,
    started: Instant,
}

impl Balancer {
    fn new(cfg: Config) -> anyhow::Result<Arc<Self>> {
        if cfg.backends.is_empty() {
            anyhow::bail!("config has no backends");
        }
        let mut seen = HashSet::new();
        for backend in &cfg.backends {
            if !seen.insert(backend.name.clone()) {
                anyhow::bail!("duplicate backend name: {}", backend.name);
            }
        }
        if let Some(token) = cfg.dashboard_token.as_deref() {
            if !token.is_empty()
                && !token
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || "-._~".contains(c))
            {
                anyhow::bail!(
                    "dashboard_token must contain only letters, digits, '-', '.', '_' or '~'"
                );
            }
        }
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs_f64(cfg.connect_timeout_s))
            .read_timeout(Duration::from_secs_f64(cfg.read_timeout_s))
            .build()?;
        let backends: Vec<Backend> = cfg
            .backends
            .iter()
            .map(|b| Backend {
                name: b.name.clone(),
                base_url: b.base_url.trim_end_matches('/').to_string(),
                default_slots: b.default_slots.max(1),
            })
            .collect();
        let states = backends
            .iter()
            .map(|b| (b.name.clone(), BackendState::new(b.default_slots)))
            .collect();
        let inflight = backends
            .iter()
            .map(|b| (b.name.clone(), Arc::new(AtomicU32::new(0))))
            .collect();
        Ok(Arc::new(Self {
            cfg,
            backends,
            states: RwLock::new(states),
            sticky: RwLock::new(HashMap::new()),
            down_until: RwLock::new(HashMap::new()),
            inflight,
            recent: Arc::new(Mutex::new(VecDeque::new())),
            client,
            started: Instant::now(),
        }))
    }

    fn backend(&self, name: &str) -> Option<&Backend> {
        self.backends.iter().find(|b| b.name == name)
    }

    fn inflight(&self, name: &str) -> u32 {
        self.inflight
            .get(name)
            .map(|counter| counter.load(Ordering::Relaxed))
            .unwrap_or(0)
    }

    fn begin_inflight(&self, name: &str) -> Option<InflightGuard> {
        let counter = self.inflight.get(name)?.clone();
        counter.fetch_add(1, Ordering::Relaxed);
        Some(InflightGuard { counter })
    }

    async fn note_sticky(&self, key: Option<&str>, name: &str) {
        let Some(key) = key else { return };
        let mut sticky = self.sticky.write().await;
        sticky.insert(key.to_string(), (name.to_string(), Instant::now()));
        if sticky.len() > MAX_STICKY {
            if let Some(oldest) = sticky
                .iter()
                .min_by_key(|(_, (_, at))| *at)
                .map(|(k, _)| k.clone())
            {
                sticky.remove(&oldest);
            }
        }
    }

    // ── load polling ─────────────────────────────────────────────────────
    fn spawn_pollers(self: &Arc<Self>) {
        for backend in &self.backends {
            let balancer = Arc::clone(self);
            let name = backend.name.clone();
            let base = backend.base_url.clone();
            let slots = backend.default_slots;
            let interval = Duration::from_secs_f64(self.cfg.poll_interval_s.max(0.2));
            tokio::spawn(async move {
                loop {
                    let result = balancer.poll_once(&base, slots).await;
                    // Keep the write lock inside this block: holding it across
                    // the sleep below would stall every routing decision.
                    {
                        let mut states = balancer.states.write().await;
                        let state = states.entry(name.clone()).or_default();
                        match result {
                            Ok(polled) => {
                                let metrics_ok = polled.detail.is_some();
                                state.up = true;
                                state.serving = polled.busy;
                                state.requested = polled.requested.max(1);
                                state.free = state.requested.saturating_sub(polled.busy);
                                if metrics_ok {
                                    state.queued = polled.queued;
                                    state.waiting = polled.waiting;
                                    state.outside = polled.outside;
                                    state.busy_slots = polled.busy_slots;
                                }
                                state.model = polled.model;
                                state.engine = polled.engine;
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
                    tokio::time::sleep(interval).await;
                }
            });
        }
    }

    async fn poll_once(&self, base: &str, slots: u32) -> anyhow::Result<Polled> {
        // 5 s, not 2: a busy engine can be slow to answer while a huge prompt
        // is being read; a short timeout marks a healthy backend down.
        let status: Value = self
            .client
            .get(format!("{base}/v1/status"))
            .timeout(Duration::from_secs(5))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let concurrency = status.get("concurrency").cloned().unwrap_or(Value::Null);
        if status.get("loaded").and_then(Value::as_bool) == Some(false) {
            // The serve process is up but the model is still loading (a
            // restart): route around it instead of collecting 503s.
            anyhow::bail!("model not loaded");
        }
        // `concurrency.serving` is the number of CONFIGURED slots, not the
        // requests running in them: using it made every engine look full.
        // The live counters are `activity.in_flight` and `metrics.live.running`.
        let in_flight = status
            .get("activity")
            .and_then(|a| a.get("in_flight"))
            .and_then(Value::as_u64)
            .unwrap_or(0) as u32;
        let requested = concurrency
            .get("requested")
            .and_then(Value::as_u64)
            .unwrap_or(slots as u64) as u32;
        let mut running = 0u32;
        let mut queued = 0u32;
        let mut waiting = 0u32;
        let mut outside = 0u32;
        let mut busy_slots = 0u32;
        let mut detail = None;
        if let Ok(resp) = self
            .client
            .get(format!("{base}/metrics"))
            .timeout(Duration::from_secs(5))
            .send()
            .await
        {
            if let Ok(metrics) = resp.json::<Value>().await {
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
                            .filter(|s| {
                                s.get("state").and_then(Value::as_str) != Some("idle")
                            })
                            .count() as u32;
                    }
                }
                detail = Some(metrics);
            }
        }
        let active = in_flight.max(running);
        Ok(Polled {
            busy: active,
            requested,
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
            detail,
        })
    }

    // ── selection ────────────────────────────────────────────────────────
    async fn mark_down(&self, name: &str) {
        let mut down = self.down_until.write().await;
        down.insert(
            name.to_string(),
            Instant::now() + Duration::from_secs_f64(self.cfg.down_cooldown_s),
        );
    }

    async fn usable(&self, states: &HashMap<String, BackendState>, name: &str) -> bool {
        let down = self.down_until.read().await;
        let cooling = down.get(name).is_some_and(|until| *until > Instant::now());
        states.get(name).map(|s| s.up).unwrap_or(false) && !cooling
    }

    async fn choose(&self, key: Option<&str>) -> String {
        let mut states = self.states.write().await;
        let names: Vec<String> = states.keys().cloned().collect();
        let mut usable = Vec::new();
        for name in names {
            if self.usable(&states, &name).await {
                usable.push(name);
            }
        }
        if usable.is_empty() {
            return self.backends[0].name.clone();
        }

        // load = the engine's own serving count, or our in-flight count when
        // the engine is full (serving stops at the slot count, in-flight keeps
        // growing while requests wait in the engine's queue).
        let snapshot = |states: &HashMap<String, BackendState>, name: &str| {
            let state = states.get(name).cloned().unwrap_or_default();
            let load = state.serving.max(self.inflight(name));
            let requested = state.requested.max(1);
            (
                requested.saturating_sub(load),         // free slots (estimate)
                load as f64 / requested as f64,         // queue depth per slot
                state.queued.saturating_add(state.waiting), // engine queue + admission lane
            )
        };

        if let Some(key) = key {
            let sticky = self.sticky.read().await;
            if let Some((name, at)) = sticky.get(key) {
                if at.elapsed() <= Duration::from_secs_f64(self.cfg.stick_ttl_s)
                    && usable.iter().any(|n| n == name)
                {
                    let pinned = snapshot(&states, name);
                    let best_free = usable
                        .iter()
                        .map(|n| snapshot(&states, n).0)
                        .max()
                        .unwrap_or(0);
                    let best_ratio = usable
                        .iter()
                        .map(|n| snapshot(&states, n).1)
                        .fold(f64::INFINITY, f64::min);
                    // Keep the conversation while its engine has a free slot, or
                    // while it is not meaningfully deeper queued than the best
                    // one (moving costs the prefix cache).
                    let keep = pinned.0 > 0
                        || (best_free == 0 && pinned.1 <= best_ratio * 1.3 + 0.05);
                    if keep {
                        if let Some(state) = states.get_mut(name) {
                            state.last_used = Some(Instant::now());
                        }
                        return name.clone();
                    }
                }
            }
        }

        let pick = usable
            .iter()
            .min_by(|a, b| {
                let sa = snapshot(&states, a);
                let sb = snapshot(&states, b);
                (sa.0 == 0, sa.1, sa.2)
                    .partial_cmp(&(sb.0 == 0, sb.1, sb.2))
                    .unwrap_or(std::cmp::Ordering::Equal)
            })
            .cloned()
            .unwrap_or_else(|| self.backends[0].name.clone());

        if let Some(state) = states.get_mut(&pick) {
            state.last_used = Some(Instant::now());
        }
        if let Some(key) = key {
            let mut sticky = self.sticky.write().await;
            sticky.insert(key.to_string(), (pick.clone(), Instant::now()));
            if sticky.len() > MAX_STICKY {
                if let Some(oldest) = sticky
                    .iter()
                    .min_by_key(|(_, (_, at))| *at)
                    .map(|(k, _)| k.clone())
                {
                    sticky.remove(&oldest);
                }
            }
        }
        pick
    }

    async fn candidates(&self, key: Option<&str>) -> Vec<String> {
        let first = self.choose(key).await;
        let states = self.states.read().await;
        let mut rest: Vec<(f64, u32, String)> = states
            .iter()
            .filter(|(name, _)| **name != first)
            .map(|(name, state)| {
                let load = state.serving.max(self.inflight(name));
                (
                    load as f64 / state.requested.max(1) as f64,
                    state.queued.saturating_add(state.waiting),
                    name.clone(),
                )
            })
            .collect();
        rest.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal));
        let mut order = vec![first];
        order.extend(rest.into_iter().map(|(_, _, name)| name));
        order
    }

    async fn health(&self) -> Value {
        let states = self.states.read().await;
        let sticky = self.sticky.read().await.len();
        let mut any_usable = false;
        let mut backends = Vec::with_capacity(self.backends.len());
        for b in &self.backends {
            let s = states.get(&b.name).cloned().unwrap_or_default();
            let inflight = self.inflight(&b.name);
            let load = s.serving.max(inflight);
            let is_usable = self.usable(&states, &b.name).await;
            any_usable |= is_usable;
            backends.push(json!({
                "name": b.name,
                "up": s.up,
                "usable": is_usable,
                "free": s.requested.saturating_sub(load),
                "queued": s.queued,
                "waiting": s.waiting,
                "outside_slots": s.outside,
                "busy_slots": s.busy_slots,
                "idle_slots": s.requested.saturating_sub(s.busy_slots),
                "serving": s.serving,
                "inflight": inflight,
                "requested": s.requested,
                "model": s.model,
                "engine": s.engine,
                "error": s.error,
                "checked_ago_s": s.checked_at.map(|t| t.elapsed().as_secs_f64()),
            }));
        }
        json!({
            "ok": any_usable,
            "uptime_s": self.started.elapsed().as_secs(),
            "sticky_conversations": sticky,
            "backends": backends,
        })
    }
}

/// Compare through SHA-256 so the comparison does not leak the token length; the value itself is
/// configured as URL/Cookie-safe text.
fn token_matches(expected: &str, provided: &str) -> bool {
    Sha256::digest(expected.as_bytes()) == Sha256::digest(provided.as_bytes())
}

fn cookie_token(headers: &HeaderMap) -> Option<String> {
    headers
        .get(header::COOKIE)
        .and_then(|value| value.to_str().ok())
        .and_then(|cookies| {
            cookies.split(';').find_map(|part| {
                let (name, value) = part.trim().split_once('=')?;
                (name == "strata_dashboard").then(|| value.to_string())
            })
        })
}

/// The dashboard and its API are open unless `dashboard_token` is configured. A browser gets the
/// cookie from `/dashboard?token=...`; scripts may use `Authorization: Bearer` or X-Dashboard-Token.
fn dashboard_allowed(balancer: &Balancer, headers: &HeaderMap) -> bool {
    let Some(expected) = balancer
        .cfg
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
    let snapshots: Vec<(String, BackendState)> = {
        let states = balancer.states.read().await;
        states
            .iter()
            .map(|(name, state)| (name.clone(), state.clone()))
            .collect()
    };
    let mut engines = serde_json::Map::with_capacity(snapshots.len());
    for (name, state) in snapshots {
        let mut metrics = state.detail.as_ref().clone();
        if query.full.unwrap_or(0) == 0 {
            if let Some(object) = metrics.as_object_mut() {
                // The page does not use the telemetry history or the conversation-cache block; the
                // full payload stays available at /api/dashboard?full=1.
                object.remove("history");
                object.remove("conversation_cache");
            }
        }
        engines.insert(
            name,
            json!({
                "up": state.up,
                "free": state.free,
                "queued": state.queued,
                "waiting": state.waiting,
                "outside_slots": state.outside,
                "busy_slots": state.busy_slots,
                "idle_slots": state.requested.saturating_sub(state.busy_slots),
                "serving": state.serving,
                "requested": state.requested,
                "model": state.model,
                "engine": state.engine,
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
            "recent": recent,
            "now": unix_now(),
        })),
    )
        .into_response()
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

async fn proxy_handler(State(balancer): State<Arc<Balancer>>, req: Request) -> Response {
    let started = Instant::now();
    let (parts, body) = req.into_parts();
    let body = match axum::body::to_bytes(body, MAX_BODY_BYTES).await {
        Ok(bytes) => bytes,
        Err(err) => {
            return (StatusCode::PAYLOAD_TOO_LARGE, format!("body: {err}")).into_response()
        }
    };
    let key = conversation_key(&parts.headers, &body);
    let path = parts
        .uri
        .path_and_query()
        .map(|p| p.as_str().to_string())
        .unwrap_or_else(|| parts.uri.path().to_string());
    // /v1/models is discovery, not load: keep it on the first backend so the
    // model list (atlant exposes the canonical id and the alias) is stable.
    let order = if parts.uri.path().starts_with("/v1/models") {
        vec![balancer.backends[0].name.clone()]
    } else if parts.uri.path().starts_with("/v1/") {
        balancer.candidates(key.as_deref()).await
    } else {
        let mut rest: Vec<String> = balancer
            .backends
            .iter()
            .skip(1)
            .map(|b| b.name.clone())
            .collect();
        rest.insert(0, balancer.backends[0].name.clone());
        rest
    };

    let mut last_error = String::from("no backend");
    for (index, name) in order.iter().enumerate() {
        let Some(backend) = balancer.backend(name) else {
            continue;
        };
        let url = format!("{}{}", backend.base_url, path);
        let mut request = balancer
            .client
            .request(parts.method.clone(), &url)
            .body(body.clone());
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
            ) {
                continue;
            }
            request = request.header(header_name, header_value);
        }
        let guard = balancer.begin_inflight(name);
        match request.send().await {
            Ok(response) => {
                let status = response.status();
                if status.is_server_error() && index + 1 < order.len() {
                    // The engine answered, so it is up: one bad request must
                    // not divert the whole fleet. Retry without marking down.
                    last_error = format!("{name}: HTTP {status}");
                    continue;
                }
                if index > 0 {
                    // A successful retry is this conversation's new home.
                    balancer.note_sticky(key.as_deref(), name).await;
                }
                return relay(
                    response,
                    name,
                    &path,
                    started,
                    guard,
                    Arc::clone(&balancer.recent),
                );
            }
            Err(err) => {
                last_error = format!("{name}: {err}");
                balancer.mark_down(name).await;
            }
        }
    }
    push_recent(
        &balancer.recent,
        "none",
        &path,
        StatusCode::BAD_GATEWAY.as_u16(),
        started.elapsed().as_millis() as u64,
    );
    (
        StatusCode::BAD_GATEWAY,
        axum::Json(json!({ "error": { "message": format!("all backends failed ({last_error})") } })),
    )
        .into_response()
}

fn relay(
    response: reqwest::Response,
    name: &str,
    path: &str,
    started: Instant,
    guard: Option<InflightGuard>,
    recent: Arc<Mutex<VecDeque<Value>>>,
) -> Response {
    let status = response.status();
    let content_type = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/json")
        .to_string();
    let cache_control = response
        .headers()
        .get(header::CACHE_CONTROL)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let request_id = response
        .headers()
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);

    let stream = response.bytes_stream();
    let body = Body::from_stream(GuardedStream {
        inner: stream,
        _inflight: guard,
        _log: LogGuard {
            name: name.to_string(),
            path: path.to_string(),
            status: status.as_u16(),
            started,
            recent,
        },
    });
    let mut builder = Response::builder()
        .status(StatusCode::from_u16(status.as_u16()).unwrap_or(StatusCode::BAD_GATEWAY))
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

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let config_path = args
        .iter()
        .position(|a| a == "--config")
        .and_then(|i| args.get(i + 1))
        .cloned()
        .unwrap_or_else(|| "/opt/strata-balancer/config.json".into());
    let cfg: Config = serde_json::from_str(&std::fs::read_to_string(&config_path)?)?;
    let listen = cfg.listen.clone();
    let port = cfg.port;
    let balancer = Balancer::new(cfg)?;
    balancer.spawn_pollers();

    let app = Router::new()
        .route("/healthz", get(health_handler))
        .route("/health", get(health_handler))
        .route("/favicon.ico", get(|| async { StatusCode::NO_CONTENT }))
        .route("/dashboard", get(dashboard_page))
        .route("/api/dashboard", get(dashboard_api))
        .route("/*path", any(proxy_handler))
        .fallback(any(proxy_handler))
        .layer(DefaultBodyLimit::disable())
        .with_state(Arc::clone(&balancer));

    let listener = TcpListener::bind((listen.as_str(), port)).await?;
    println!(
        "[balancer] listening on {listen}:{port} -> {}",
        balancer
            .backends
            .iter()
            .map(|b| format!("{}={}", b.name, b.base_url))
            .collect::<Vec<_>>()
            .join(", ")
    );
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    Ok(())
}

/// Drain in-flight requests on SIGTERM (systemctl stop/restart) instead of
/// cutting them off: each cut looks like a cancel to the engine.
async fn shutdown_signal() {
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
    // Leave systemd's TimeoutStopSec (30 s) some headroom: exit 0 ourselves so
    // a stop is clean even when a long generation is still in flight.
    tokio::spawn(async {
        tokio::time::sleep(Duration::from_secs(25)).await;
        println!("[balancer] drain window elapsed: exiting");
        std::process::exit(0);
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_balancer() -> Arc<Balancer> {
        let cfg: Config = serde_json::from_str(
            r#"{"backends":[
                {"name":"atlant","base_url":"http://atlant.test","default_slots":3},
                {"name":"zeus","base_url":"http://zeus.test","default_slots":4}
            ]}"#,
        )
        .unwrap();
        Balancer::new(cfg).unwrap()
    }

    fn test_balancer_with_token(token: &str) -> Arc<Balancer> {
        let cfg: Config = serde_json::from_str(&format!(
            r#"{{"dashboard_token":"{token}","backends":[
                {{"name":"atlant","base_url":"http://atlant.test","default_slots":3}},
                {{"name":"zeus","base_url":"http://zeus.test","default_slots":4}}
            ]}}"#
        ))
        .unwrap();
        Balancer::new(cfg).unwrap()
    }

    async fn set(balancer: &Balancer, name: &str, free: u32, queued: u32) {
        let mut states = balancer.states.write().await;
        let state = states.get_mut(name).unwrap();
        state.up = true;
        state.free = free;
        state.queued = queued;
        state.serving = state.requested.saturating_sub(free);
    }

    #[tokio::test]
    async fn routes_to_the_backend_with_a_free_slot() {
        let balancer = test_balancer();
        set(&balancer, "atlant", 0, 0).await;
        set(&balancer, "zeus", 4, 0).await;
        assert_eq!(balancer.choose(Some("k1")).await, "zeus");
    }

    #[tokio::test]
    async fn keeps_the_conversation_while_it_has_room() {
        let balancer = test_balancer();
        set(&balancer, "atlant", 1, 0).await;
        set(&balancer, "zeus", 2, 0).await;
        let first = balancer.choose(Some("k2")).await;
        let second = balancer.choose(Some("k2")).await;
        assert_eq!(first, second);
    }

    #[tokio::test]
    async fn moves_the_conversation_when_all_slots_are_busy() {
        let balancer = test_balancer();
        set(&balancer, "atlant", 2, 0).await;
        set(&balancer, "zeus", 2, 0).await;
        let first = balancer.choose(Some("k3")).await;
        set(&balancer, &first, 0, 0).await;
        let other = if first == "atlant" { "zeus" } else { "atlant" };
        set(&balancer, other, 2, 0).await;
        assert_eq!(balancer.choose(Some("k3")).await, other);
    }

    #[tokio::test]
    async fn picks_the_shorter_queue_when_both_are_full() {
        let balancer = test_balancer();
        set(&balancer, "atlant", 0, 5).await;
        set(&balancer, "zeus", 0, 1).await;
        assert_eq!(balancer.choose(Some("k4")).await, "zeus");
    }

    #[tokio::test]
    async fn prefers_the_less_congested_admission_lane() {
        let balancer = test_balancer();
        set(&balancer, "atlant", 0, 0).await;
        set(&balancer, "zeus", 0, 0).await;
        {
            let mut states = balancer.states.write().await;
            states.get_mut("atlant").unwrap().waiting = 5;
            states.get_mut("zeus").unwrap().waiting = 1;
        }
        assert_eq!(balancer.choose(Some("k7")).await, "zeus");
    }

    #[tokio::test]
    async fn uses_own_inflight_when_both_are_full() {
        let balancer = test_balancer();
        set(&balancer, "atlant", 0, 0).await;
        set(&balancer, "zeus", 0, 0).await;
        balancer
            .inflight
            .get("atlant")
            .unwrap()
            .store(10, Ordering::Relaxed);
        balancer
            .inflight
            .get("zeus")
            .unwrap()
            .store(1, Ordering::Relaxed);
        assert_eq!(balancer.choose(Some("k6")).await, "zeus");
    }

    #[tokio::test]
    async fn skips_a_down_backend() {
        let balancer = test_balancer();
        set(&balancer, "atlant", 0, 0).await;
        set(&balancer, "zeus", 3, 0).await;
        {
            let mut states = balancer.states.write().await;
            states.get_mut("zeus").unwrap().up = false;
        }
        assert_eq!(balancer.choose(Some("k5")).await, "atlant");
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
        assert_eq!(
            conversation_key(&headers, b"{}"),
            Some("h:s1".to_string())
        );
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
}
