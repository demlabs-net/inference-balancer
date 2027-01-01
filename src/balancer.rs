//! Balancer state: tunables, backends, runtime switches, audit.

use super::*;

/// Tunables the shared store may replace without a restart. Bootstrap-only
/// fields (listen, port, the store connection itself) are deliberately absent.
#[derive(Clone, Debug)]
pub(crate) struct Hot {
    pub(crate) poll_interval_s: f64,
    pub(crate) stick_ttl_s: f64,
    /// Bootstrap-only: the reqwest client (and its pool) is built once.
    #[allow(dead_code)]
    connect_timeout_s: f64,
    pub(crate) read_timeout_s: f64,
    pub(crate) down_cooldown_s: f64,
    pub(crate) queue_timeout_s: f64,
    pub(crate) shutdown_drain_s: f64,
    pub(crate) admin_password: Option<String>,
    pub(crate) dashboard_token: Option<String>,
    /// `open` (no client auth) or `token` (a client token is required).
    pub(crate) auth_mode: String,
    /// Trust `X-Forwarded-For` for the client address (a reverse proxy sits in
    /// front of the balancer).
    pub(crate) trust_forwarded_for: bool,
    /// Fleet-wide lane caps per model (`settings.model_lanes`): each user may
    /// hold at most this many concurrent requests to that model on one
    /// balancer. A user's own map overrides the value.
    pub(crate) model_lanes: BTreeMap<String, u32>,
    /// Lane cap for models without an entry in `model_lanes`
    /// (`settings.model_lanes_default`); `None` = unlimited.
    pub(crate) model_lanes_default: Option<u32>,
    /// Fleet-wide total lane cap per model (`settings.model_lanes_total`).
    pub(crate) model_lanes_total: BTreeMap<String, u32>,
    /// Total cap for models without an entry; `None` = unlimited.
    pub(crate) model_lanes_total_default: Option<u32>,
    /// `local` (fallback to per-node counters when the store is down) or
    /// `closed` (park the request until the store returns).
    pub(crate) lane_store_policy: String,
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

pub(crate) struct Balancer {
    pub(crate) cfg: Config,
    /// Backends as the gate sees them. A store change replaces the whole list
    /// (`apply_snapshot`), so readers take a cheap clone instead of holding a
    /// lock across an await.
    backends: StdRwLock<Vec<Backend>>,
    /// Tunables a store change may replace without a restart.
    pub(crate) hot: StdRwLock<Hot>,
    pub(crate) states: RwLock<HashMap<String, BackendState>>,
    pub(crate) sticky: RwLock<HashMap<String, (String, Instant)>>,
    pub(crate) down_until: RwLock<HashMap<String, Instant>>,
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
    pub(crate) completed: Arc<AtomicU64>,
    /// Requests waiting in this proxy's own queue (no backend slot available).
    pub(crate) queued_here: AtomicU32,
    /// Those waiters with their identity, for the queue view (id → request).
    pub(crate) pending: Mutex<HashMap<u64, PendingRequest>>,
    pub(crate) pending_seq: AtomicU64,
    /// Engines whose `/metrics` answers JSON instead of Prometheus (MTPLX):
    /// fetching it every poll would pull hundreds of kilobytes per second.
    pub(crate) metrics_json: StdRwLock<HashSet<String>>,
    /// Wakes queued waiters when a guard releases a slot.
    pub(crate) slot_freed: Arc<Notify>,
    /// vLLM/OpenAI backends: last rate sample and a light EMA, so a counter
    /// that advances in bursts does not render as alternating 0/tok-s values.
    pub(crate) vllm_rate: RwLock<HashMap<String, RateSample>>,
    /// The proxy's own finished requests, newest first (dashboard log).
    pub(crate) recent: Arc<Mutex<VecDeque<Value>>>,
    /// Live requests currently being relayed, per backend.
    pub(crate) live_store: Arc<LiveStore>,
    pub(crate) client: reqwest::Client,
    pub(crate) started: Instant,
    /// Where the admin saves config changes (empty in unit tests).
    pub(crate) config_path: PathBuf,
    /// Global admin switch: every inference request is refused while paused.
    pub(crate) paused: AtomicBool,
    /// Set on SIGTERM: stop admitting new inference while existing streams drain.
    pub(crate) shutting_down: AtomicBool,
    /// One hyper client per Unix socket path (connection pooling per node).
    pub(crate) unix_clients: Mutex<HashMap<String, HyperClient<UnixConnector, Full<Bytes>>>>,
    /// Admin login sessions: cookie id -> (creation time, password fingerprint);
    /// in-memory, 8h TTL, invalidated when the admin password changes.
    pub(crate) admin_sessions: RwLock<HashMap<String, (Instant, String)>>,
    /// Peer balancer URLs from the config (replaceable by a store change).
    pub(crate) peers: StdRwLock<Vec<String>>,
    /// One poll task per backend name; reconciled by `sync_pollers`.
    pub(crate) poller_tasks: Mutex<HashMap<String, tokio::task::JoinHandle<()>>>,
    /// Client tokens by sha256(secret) hex (empty in token-less file mode).
    pub(crate) tokens: StdRwLock<HashMap<String, store::TokenCfg>>,
    /// Users by name, for display and the enabled switch behind a token.
    pub(crate) users: StdRwLock<HashMap<String, store::UserCfg>>,
    /// Per-token request starts in the last minute (rpm limit).
    pub(crate) token_rpm: StdRwLock<HashMap<String, VecDeque<Instant>>>,
    /// In-flight inference requests per lane subject and pool. The fleet uses
    /// the KV counters; this map is the local fallback (file mode and a store
    /// outage), so the caps still hold per balancer when NATS is away.
    pub(crate) model_lane_inflight: StdRwLock<HashMap<String, Arc<AtomicU32>>>,
    /// When the lane-counter store last failed (throttles the warning).
    pub(crate) lane_store_error_at: StdRwLock<Option<Instant>>,
    /// This node's token usage: key `<token>.<window>` with `day`/`month`
    /// windows, published to the store every few seconds.
    pub(crate) usage_local: Arc<StdRwLock<HashMap<String, store::Usage>>>,
    /// This node's time-bucket rollups (ledger v2): key
    /// `<token>\u{1f}<bucket>\u{1f}<model>`; the separator never occurs in a
    /// token id or a bucket, so the model name can be kept raw. Only entries
    /// flagged dirty are published, and the retention sweep deletes old ones.
    pub(crate) rollup_local: Arc<StdRwLock<HashMap<String, store::Rollup>>>,
    pub(crate) rollup_dirty: Arc<StdRwLock<HashSet<String>>>,
    /// When this node last wrote a token's `last_used` (throttles the write).
    pub(crate) token_last_used: StdRwLock<HashMap<String, Instant>>,
    /// The freshest /health view of every peer, by peer URL.
    pub(crate) peer_views: std::sync::Mutex<HashMap<String, PeerView>>,
    /// Each peer's own proxy queue depth and when it was seen.
    pub(crate) peer_queue: StdRwLock<HashMap<String, PeerQueue>>,
    /// Recent administrative actions (newest first, bounded).
    pub(crate) admin_log: Mutex<VecDeque<Value>>,
    /// Shared store, when the fleet runs with one (file mode leaves it None).
    pub(crate) store: Option<Arc<store::Store>>,
}

impl Balancer {
    #[cfg(test)]
    pub(crate) fn new(cfg: Config) -> anyhow::Result<Arc<Self>> {
        Self::new_at(cfg, PathBuf::new())
    }

    pub(crate) fn new_at(cfg: Config, config_path: PathBuf) -> anyhow::Result<Arc<Self>> {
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
            rollup_local: Arc::new(StdRwLock::new(HashMap::new())),
            rollup_dirty: Arc::new(StdRwLock::new(HashSet::new())),
            token_last_used: StdRwLock::new(HashMap::new()),
            peer_views: std::sync::Mutex::new(HashMap::new()),
            peer_queue: StdRwLock::new(HashMap::new()),
            admin_log: Mutex::new(VecDeque::new()),
            store: None,
        });
        Ok(balancer)
    }

    pub(crate) fn attach_store(self: &mut Arc<Self>, store: Arc<store::Store>) {
        Arc::get_mut(self)
            .expect("fresh balancer has one owner")
            .store = Some(store);
    }

    /// Apply a store snapshot in-process: backends, tunables and peers.
    /// `enabled` is config-owned (it follows the snapshot), `draining` is
    /// runtime-only and survives an edit.
    pub(crate) async fn apply_snapshot(self: &Arc<Self>, snapshot: &store::Snapshot) {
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
        // Absent in the stored settings means the admin removed the secret:
        // the store is authoritative, so clear it instead of keeping the old
        // value until the next restart.
        hot.admin_password = s.admin_password.clone();
        hot.dashboard_token = s.dashboard_token.clone();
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

    pub(crate) fn backend(&self, name: &str) -> Option<Backend> {
        self.backends
            .read()
            .unwrap()
            .iter()
            .find(|b| b.name == name)
            .cloned()
    }

    pub(crate) fn backends(&self) -> Vec<Backend> {
        self.backends.read().unwrap().clone()
    }

    /// The tunables as of this moment (a store change swaps them wholesale).
    pub(crate) fn hot(&self) -> Hot {
        self.hot.read().unwrap().clone()
    }

    pub(crate) fn inflight_counter(&self, name: &str) -> Option<Arc<AtomicU32>> {
        self.inflight.read().unwrap().get(name).cloned()
    }

    pub(crate) fn long_inflight_counter(&self, name: &str) -> Option<Arc<AtomicU32>> {
        self.long_inflight.read().unwrap().get(name).cloned()
    }

    pub(crate) fn inflight(&self, name: &str) -> u32 {
        self.inflight
            .read()
            .unwrap()
            .get(name)
            .map(|counter| counter.load(Ordering::Relaxed))
            .unwrap_or(0)
    }

    /// Requests still being served plus requests waiting in the local queue.
    /// Zero means a restart cuts nothing.
    pub(crate) fn outstanding(&self) -> u32 {
        self.queued_here.load(Ordering::Relaxed)
            + self
                .inflight
                .read()
                .unwrap()
                .values()
                .map(|counter| counter.load(Ordering::Relaxed))
                .sum::<u32>()
    }

    pub(crate) fn enabled(&self, name: &str) -> bool {
        self.backend(name)
            .map(|b| b.enabled.load(Ordering::Relaxed))
            .unwrap_or(false)
    }

    pub(crate) fn draining(&self, name: &str) -> bool {
        self.backend(name)
            .map(|b| b.draining.load(Ordering::Relaxed))
            .unwrap_or(false)
    }

    pub(crate) fn paused(&self) -> bool {
        self.paused.load(Ordering::Relaxed)
    }

    pub(crate) fn shutting_down(&self) -> bool {
        self.shutting_down.load(Ordering::Acquire)
    }

    pub(crate) fn audit(&self, action: &str, details: Value) {
        let Ok(mut log) = self.admin_log.lock() else {
            return;
        };
        log.push_front(json!({"at": unix_now(), "action": action, "details": details}));
        while log.len() > 200 {
            log.pop_back();
        }
    }
}

impl Balancer {
    pub(crate) async fn health(&self) -> Value {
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
                "compute_node": b.compute_node,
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
