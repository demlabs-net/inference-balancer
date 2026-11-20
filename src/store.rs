//! Shared configuration store on a NATS JetStream KV bucket.
//!
//! The bucket is the source of truth for the backend list and its tunables
//! (later: users, tokens, dashboards). Every balancer watches the bucket and
//! applies changes in-process, so an edit made through any node's admin page
//! reaches the whole fleet without a restart.
//!
//! Keys:
//!   `settings`        — [`Settings`] JSON (tunables, peers, auth mode)
//!   `backend.<name>`  — one [`BackendCfg`] JSON per node
//!
//! When NATS is unreachable the balancer keeps serving with the last known
//! snapshot from the local cache file and reports the degraded state through
//! [`Store::status`] (the admin shows a banner).

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{Arc, RwLock},
    time::Duration,
};

use anyhow::{anyhow, Context};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};

use crate::{BackendCfg, Config};

pub(crate) const DEFAULT_BUCKET: &str = "ib-config";
const KEY_SETTINGS: &str = "settings";
const KEY_BACKEND_PREFIX: &str = "backend.";
const KEY_USER_PREFIX: &str = "user.";
const KEY_TOKEN_PREFIX: &str = "token.";
const KEY_USAGE_PREFIX: &str = "usage.";
/// Legacy fleet-wide boards (`dashboard.<name>`). Read once at startup and
/// copied into each node's own namespace.
const KEY_DASHBOARD_PREFIX: &str = "dashboard.";
/// Per-node boards (`board.<node>.<name>`): every balancer keeps its own set.
const KEY_BOARD_PREFIX: &str = "board.";
/// Per-node default board (`board_default.<node>`).
const KEY_BOARD_DEFAULT_PREFIX: &str = "board_default.";
const CACHE_SAVE_EVERY: Duration = Duration::from_secs(2);

/// Bootstrap section of `config.json`: how to reach the shared store. Absent
/// means the balancer runs in file mode exactly as before.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub(crate) struct StoreSection {
    /// `nats://host:4222` entries, local first.
    pub servers: Vec<String>,
    #[serde(default)]
    pub user: Option<String>,
    #[serde(default)]
    pub password: Option<String>,
    #[serde(default = "default_bucket")]
    pub bucket: String,
    /// Stable name of this balancer (`atlant`, `zeus`, `mira`); defaults to
    /// the host name.
    #[serde(default)]
    pub node_id: Option<String>,
    /// First start against an empty bucket: write the file config into it.
    #[serde(default = "default_true")]
    pub seed_from_config: bool,
    /// Where the last known snapshot is kept for the NATS-outage case.
    #[serde(default)]
    pub cache_path: Option<PathBuf>,
    /// JetStream replicas for a bucket this node has to create. Three for a
    /// fleet (quorum 2/3); one for a single-node install, where NATS rejects a
    /// higher count.
    #[serde(default)]
    pub replicas: Option<usize>,
}

fn default_bucket() -> String {
    DEFAULT_BUCKET.to_string()
}

fn default_true() -> bool {
    true
}

/// A person (or team) the fleet recognises. Tokens belong to a user; a token
/// without one is still valid and shows as "anonymous".
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
pub(crate) struct UserCfg {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
}

/// A client credential. Only `sha256(secret)` is stored here; the secret is
/// shown once when the admin creates the token.
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
pub(crate) struct TokenCfg {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub hash: String,
    /// `ib_1a2b…9f` — safe to show in lists and request rows.
    #[serde(default)]
    pub hint: String,
    /// Model globs (`qwen3.8-*`); empty = every model the fleet serves.
    #[serde(default)]
    pub models: Vec<String>,
    /// Backend names this token may use; empty = every node.
    #[serde(default)]
    pub backends: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rpm: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrency: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daily_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub monthly_tokens: Option<u64>,
    /// May authenticate the admin UI/API when `admin.allow_token_auth` is on.
    #[serde(default)]
    pub admin: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_used: Option<String>,
}

/// Token usage counters. Each node publishes its own absolute totals for a
/// window; the fleet total is the sum of the per-node keys.
#[derive(Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq)]
pub(crate) struct Usage {
    #[serde(default)]
    pub prompt: u64,
    #[serde(default)]
    pub completion: u64,
    #[serde(default)]
    pub requests: u64,
}

impl Usage {
    pub fn tokens(&self) -> u64 {
        self.prompt.saturating_add(self.completion)
    }

    pub fn add(&mut self, prompt: u64, completion: u64) {
        self.prompt = self.prompt.saturating_add(prompt);
        self.completion = self.completion.saturating_add(completion);
        self.requests = self.requests.saturating_add(1);
    }
}

/// Tunables that live in the bucket. Absent fields keep the bootstrap value.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub(crate) struct Settings {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub poll_interval_s: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stick_ttl_s: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connect_timeout_s: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_timeout_s: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub down_cooldown_s: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_timeout_s: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shutdown_drain_s: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admin_password: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dashboard_token: Option<String>,
    /// Other balancers of the fleet (display-only peer views).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peers: Option<Vec<String>>,
    /// `open` (default) or `token` — the stage-2 client auth mode.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_mode: Option<String>,
    /// Trust `X-Forwarded-For` for the client address.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trust_forwarded_for: Option<bool>,
    /// Dashboard opened by default in the UI.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dashboard_default: Option<String>,
}

/// What the fleet agrees on right now.
#[derive(Debug, Clone, Default)]
pub(crate) struct Snapshot {
    pub settings: Settings,
    pub backends: BTreeMap<String, BackendCfg>,
    pub users: BTreeMap<String, UserCfg>,
    pub tokens: BTreeMap<String, TokenCfg>,
    /// Per-node token usage, keyed by the full KV key
    /// `usage.<node>.<token>.<window>`; the fleet total is the sum.
    pub usage: BTreeMap<String, Usage>,
    /// Legacy fleet-wide layouts (`dashboard.<name>`), kept for migration.
    pub dashboards: BTreeMap<String, serde_json::Value>,
    /// Per-node layouts, keyed `<node>.<name>` (`board.<node>.<name>`).
    pub boards: BTreeMap<String, serde_json::Value>,
    /// Per-node default board name (`board_default.<node>`).
    pub board_defaults: BTreeMap<String, String>,
}

impl Snapshot {
    pub fn backend_order(&self) -> Vec<String> {
        self.backends.keys().cloned().collect()
    }

    /// Usage for one token and window summed over every node.
    pub fn usage_total(&self, token: &str, window: &str) -> Usage {
        self.usage_total_inner(None, token, window)
    }

    /// The same sum without one node's own published key: the caller holds
    /// that node's live counter and must not count it twice.
    pub fn usage_total_excluding(&self, node: &str, token: &str, window: &str) -> Usage {
        self.usage_total_inner(Some(node), token, window)
    }

    fn usage_total_inner(&self, exclude_node: Option<&str>, token: &str, window: &str) -> Usage {
        let suffix = format!(".{token}.{window}");
        let own_prefix =
            exclude_node.map(|node| format!("{KEY_USAGE_PREFIX}{}.", entity_key("", node)));
        let mut total = Usage::default();
        for (key, usage) in &self.usage {
            if !key.starts_with(KEY_USAGE_PREFIX) || !key.ends_with(&suffix) {
                continue;
            }
            if let Some(prefix) = own_prefix.as_deref() {
                if key.starts_with(prefix) {
                    continue;
                }
            }
            total.prompt = total.prompt.saturating_add(usage.prompt);
            total.completion = total.completion.saturating_add(usage.completion);
            total.requests = total.requests.saturating_add(usage.requests);
        }
        total
    }
}

#[derive(Debug, Clone, Default, Serialize)]
pub(crate) struct Status {
    pub bucket: String,
    pub node_id: String,
    pub servers: Vec<String>,
    pub connected: bool,
    pub error: Option<String>,
    pub revision: u64,
    pub backends: usize,
    pub users: usize,
    pub tokens: usize,
    pub settings_present: bool,
    pub cache_path: Option<String>,
}

struct Inner {
    snapshot: RwLock<Snapshot>,
    status: RwLock<Status>,
    last_save: RwLock<std::time::Instant>,
}

pub(crate) struct Store {
    section: StoreSection,
    kv: async_nats::jetstream::kv::Store,
    inner: Arc<Inner>,
    tx: tokio::sync::watch::Sender<Snapshot>,
}

impl Store {
    /// Connect, create the bucket if missing, load the snapshot and start the
    /// watcher. `cfg` is used to seed an empty bucket on first start.
    pub async fn connect(section: StoreSection, cfg: &Config) -> anyhow::Result<Arc<Self>> {
        if section.servers.is_empty() {
            return Err(anyhow!("store.servers is empty"));
        }
        let mut options = async_nats::ConnectOptions::new()
            .name(format!("ib-balancer-{}", node_id(&section)))
            .connection_timeout(Duration::from_secs(5))
            // The default is measured in minutes; the admin must see a dead
            // store long before that.
            .ping_interval(Duration::from_secs(5));
        if let Some(user) = section.user.as_deref().filter(|s| !s.is_empty()) {
            options = options.user_and_password(
                user.to_string(),
                section.password.clone().unwrap_or_default(),
            );
        }
        let client = options
            .connect(section.servers.clone())
            .await
            .with_context(|| format!("connect to NATS at {:?}", section.servers))?;
        let jetstream = async_nats::jetstream::new(client);
        let bucket = section.bucket.clone();
        let replicas = section.replicas.unwrap_or(3).max(1);
        let create = |replicas: usize| {
            let jetstream = jetstream.clone();
            let bucket = bucket.clone();
            async move {
                jetstream
                    .create_key_value(async_nats::jetstream::kv::Config {
                        bucket,
                        description: "inference balancer shared configuration".to_string(),
                        history: 10,
                        num_replicas: replicas,
                        ..Default::default()
                    })
                    .await
            }
        };
        let kv = match jetstream.get_key_value(bucket.clone()).await {
            Ok(kv) => kv,
            // A single-node NATS (the compose default) rejects a replica count
            // above one. Carry on with a single replica instead of refusing to
            // start: the bucket is then as durable as the one node serving it.
            Err(_) => match create(replicas).await {
                Ok(kv) => kv,
                Err(err) if replicas > 1 => {
                    eprintln!(
                        "[balancer] store: {replicas} replicas are not available ({err}); \
                         creating the bucket with one replica — a single-node store cannot survive \
                         losing that node"
                    );
                    create(1)
                        .await
                        .with_context(|| format!("create KV bucket {bucket}"))?
                }
                Err(err) => return Err(err).with_context(|| format!("create KV bucket {bucket}")),
            },
        };

        let mut snapshot = Snapshot::default();
        // A previous snapshot first: if every server is unreachable right now
        // the balancer still starts with the last configuration it saw.
        if let Some(cache) = section.cache_path.as_deref() {
            if let Some(cached) = load_cache(cache) {
                snapshot = cached;
            }
        }
        let empty = match snapshot_from_kv(&kv).await {
            Ok(loaded) => {
                let empty = loaded.backends.is_empty() && loaded.settings.auth_mode.is_none();
                if !empty {
                    snapshot = loaded;
                }
                empty
            }
            Err(err) => {
                eprintln!(
                    "[balancer] store: could not read the bucket yet ({err:#}); using the cache"
                );
                false
            }
        };
        if empty && section.seed_from_config {
            seed_bucket(&kv, cfg).await?;
            snapshot = snapshot_from_kv(&kv).await?;
        }

        let status = Status {
            bucket: bucket.clone(),
            node_id: node_id(&section),
            servers: section.servers.clone(),
            connected: true,
            error: None,
            revision: 0,
            backends: snapshot.backends.len(),
            users: snapshot.users.len(),
            tokens: snapshot.tokens.len(),
            settings_present: snapshot.settings.auth_mode.is_some()
                || snapshot.settings.poll_interval_s.is_some()
                || snapshot.settings.peers.is_some(),
            cache_path: section.cache_path.as_ref().map(|p| p.display().to_string()),
        };
        let inner = Arc::new(Inner {
            snapshot: RwLock::new(snapshot.clone()),
            status: RwLock::new(status),
            last_save: RwLock::new(std::time::Instant::now()),
        });
        let (tx, _rx) = tokio::sync::watch::channel(snapshot);

        let store = Arc::new(Self {
            section,
            kv,
            inner,
            tx,
        });
        let watcher = Arc::clone(&store);
        tokio::spawn(async move { watcher.watch_loop().await });
        let probes = Arc::clone(&store);
        tokio::spawn(async move { probes.health_loop().await });
        Ok(store)
    }

    /// The watch stream alone can stay silent for a while when every server
    /// disappears, so ask the bucket directly every 10 s: the admin's
    /// "store: connected" badge must reflect reality, and a recovered cluster
    /// must clear the error without a restart.
    async fn health_loop(self: Arc<Self>) {
        loop {
            tokio::time::sleep(Duration::from_secs(10)).await;
            match self.kv.get(KEY_SETTINGS).await {
                Ok(_) => {
                    let mut status = self.inner.status.write().unwrap();
                    status.connected = true;
                    status.error = None;
                }
                Err(err) => {
                    self.set_error(format!("probe: {err}"));
                }
            }
        }
    }

    fn cache_path(&self) -> Option<&Path> {
        self.section.cache_path.as_deref()
    }

    pub fn snapshot(&self) -> Snapshot {
        self.inner.snapshot.read().unwrap().clone()
    }

    pub fn status(&self) -> Status {
        self.inner.status.read().unwrap().clone()
    }

    pub fn subscribe(&self) -> tokio::sync::watch::Receiver<Snapshot> {
        self.tx.subscribe()
    }

    /// Write (or replace) one backend and let the watch loop broadcast it.
    pub async fn put_backend(&self, backend: &BackendCfg) -> anyhow::Result<u64> {
        let key = backend_key(&backend.name);
        let value = serde_json::to_vec(backend)?;
        let rev = self
            .kv
            .put(key, bytes::Bytes::from(value))
            .await
            .context("store: put backend")?;
        Ok(rev)
    }

    pub async fn delete_backend(&self, name: &str) -> anyhow::Result<()> {
        let key = backend_key(name);
        match self.kv.delete(key).await {
            Ok(()) => Ok(()),
            Err(err) => {
                // Deleting a key that never existed is not an error for us;
                // async-nats surfaces it as a plain update error.
                let text = err.to_string();
                if text.to_ascii_lowercase().contains("not found")
                    || text.to_ascii_lowercase().contains("no keys")
                {
                    Ok(())
                } else {
                    Err(anyhow!("store: delete backend {name}: {err}"))
                }
            }
        }
    }

    pub async fn put_settings(&self, settings: &Settings) -> anyhow::Result<u64> {
        let value = serde_json::to_vec(settings)?;
        let rev = self
            .kv
            .put(KEY_SETTINGS, bytes::Bytes::from(value))
            .await
            .context("store: put settings")?;
        Ok(rev)
    }

    /// Create or replace a user.
    pub async fn put_user(&self, user: &UserCfg) -> anyhow::Result<u64> {
        let value = serde_json::to_vec(user)?;
        self.kv
            .put(user_key(&user.name), bytes::Bytes::from(value))
            .await
            .context("store: put user")
    }

    pub async fn delete_user(&self, name: &str) -> anyhow::Result<()> {
        self.delete_key(&user_key(name), "user").await
    }

    /// Create or replace a token. `hash` is sha256(secret) hex — the caller
    /// generates the secret and shows it once.
    pub async fn put_token(&self, token: &TokenCfg) -> anyhow::Result<u64> {
        let value = serde_json::to_vec(token)?;
        self.kv
            .put(token_key(&token.id), bytes::Bytes::from(value))
            .await
            .context("store: put token")
    }

    pub async fn delete_token(&self, id: &str) -> anyhow::Result<()> {
        self.delete_key(&token_key(id), "token").await
    }

    /// Publish this node's absolute usage for a token and window. Each node
    /// owns its own key, so there is no read-modify-write race between them.
    pub async fn put_usage(
        &self,
        node: &str,
        token: &str,
        window: &str,
        usage: &Usage,
    ) -> anyhow::Result<u64> {
        let value = serde_json::to_vec(usage)?;
        self.kv
            .put(usage_key(node, token, window), bytes::Bytes::from(value))
            .await
            .context("store: put usage")
    }

    /// Per-node board: `board.<node>.<name>`. The node id is slugged, the board
    /// name is kept verbatim after the dot.
    pub async fn put_board(
        &self,
        node: &str,
        name: &str,
        layout: &serde_json::Value,
    ) -> anyhow::Result<u64> {
        let key = format!("{KEY_BOARD_PREFIX}{}.{name}", entity_key("", node));
        let value = serde_json::to_vec(layout)?;
        let revision = self
            .kv
            .put(key.clone(), bytes::Bytes::from(value.clone()))
            .await
            .context("store: put board")?;
        // Write-through: the dashboard saves a layout and re-reads the list
        // immediately, so waiting for the watch's echo raced the UI (a board
        // created with `+` was missing from the list for a moment). The echo
        // is value-compared in `apply_entry`, so it does not publish twice.
        self.apply_local(&key, &value);
        Ok(revision)
    }

    pub async fn delete_board(&self, node: &str, name: &str) -> anyhow::Result<()> {
        let key = format!("{KEY_BOARD_PREFIX}{}.{name}", entity_key("", node));
        self.delete_key(&key, "board").await?;
        self.apply_local_delete(&key);
        Ok(())
    }

    pub async fn put_board_default(&self, node: &str, name: &str) -> anyhow::Result<u64> {
        let key = format!("{KEY_BOARD_DEFAULT_PREFIX}{}", entity_key("", node));
        let value = serde_json::to_vec(&name)?;
        let revision = self
            .kv
            .put(key.clone(), bytes::Bytes::from(value.clone()))
            .await
            .context("store: put board default")?;
        self.apply_local(&key, &value);
        Ok(revision)
    }

    /// Put a key the caller has just written into the in-memory snapshot, so a
    /// save is visible to this node's own next request instead of one watch
    /// round trip later.
    fn apply_local(&self, key: &str, value: &[u8]) {
        let changed = {
            let mut snapshot = self.inner.snapshot.write().unwrap();
            apply_entry(&mut snapshot, key, value)
        };
        if changed {
            self.publish();
        }
    }

    fn apply_local_delete(&self, key: &str) {
        let changed = {
            let mut snapshot = self.inner.snapshot.write().unwrap();
            remove_entry(&mut snapshot, key)
        };
        if changed {
            self.publish();
        }
    }

    async fn delete_key(&self, key: &str, what: &str) -> anyhow::Result<()> {
        match self.kv.delete(key.to_string()).await {
            Ok(()) => Ok(()),
            Err(err) => {
                let text = err.to_string().to_ascii_lowercase();
                if text.contains("not found") || text.contains("no keys") {
                    Ok(())
                } else {
                    Err(anyhow!("store: delete {what}: {err}"))
                }
            }
        }
    }

    /// Diff a full config against the bucket and write only what changed.
    /// Returns the number of writes.
    pub async fn sync_config(&self, cfg: &Config) -> anyhow::Result<usize> {
        let current = self.snapshot();
        let mut writes = 0;
        let wanted: BTreeMap<String, BackendCfg> = cfg
            .backends
            .iter()
            .cloned()
            .map(|b| (b.name.clone(), b))
            .collect();
        for (name, backend) in &wanted {
            let changed = match current.backends.get(name) {
                Some(old) => !backend_equivalent(old, backend),
                None => true,
            };
            if changed {
                self.put_backend(backend).await?;
                writes += 1;
            }
        }
        for name in current.backends.keys() {
            if !wanted.contains_key(name) {
                self.delete_backend(name).await?;
                writes += 1;
            }
        }
        let mut settings = settings_from_config(cfg);
        // Host/fleet-only settings the admin config editor does not carry:
        // keep whatever the bucket already says instead of wiping it.
        settings.auth_mode = current.settings.auth_mode.clone();
        settings.trust_forwarded_for = current.settings.trust_forwarded_for;
        settings.dashboard_default = current.settings.dashboard_default.clone();
        let changed = serde_json::to_value(&settings)? != serde_json::to_value(&current.settings)?;
        if changed {
            self.put_settings(&settings).await?;
            writes += 1;
        }
        Ok(writes)
    }

    /// The watcher: replay the latest key state, then follow live updates.
    /// Reconnects with a backoff; the snapshot keeps the last known state.
    async fn watch_loop(self: Arc<Self>) {
        let mut backoff = Duration::from_millis(500);
        loop {
            // `watch_all()` subscribes with DeliverPolicy::New — it replays
            // nothing. Every write that lands between the startup read
            // (`snapshot_from_kv`) and the consumer being created is then
            // silently lost until that key changes again; that is exactly how
            // `board.zeus.main` vanished on zeus while `board.zeus.ops`,
            // written a second later, survived. LastPerSubject replays the
            // latest value of every key first and follows live changes after,
            // so there is no gap, and it also heals a snapshot cached during
            // an outage. Replayed entries are value-compared in
            // `apply_entry`, so repeats are free.
            match self.kv.watch_many_with_history([">"]).await {
                Ok(mut watch) => {
                    backoff = Duration::from_millis(500);
                    {
                        let mut status = self.inner.status.write().unwrap();
                        status.connected = true;
                        status.error = None;
                    }
                    while let Some(entry) = watch.next().await {
                        match entry {
                            Ok(entry) => {
                                let changed = {
                                    let mut snapshot = self.inner.snapshot.write().unwrap();
                                    let changed = match entry.operation {
                                        async_nats::jetstream::kv::Operation::Put => {
                                            apply_entry(&mut snapshot, &entry.key, &entry.value)
                                        }
                                        async_nats::jetstream::kv::Operation::Delete
                                        | async_nats::jetstream::kv::Operation::Purge => {
                                            remove_entry(&mut snapshot, &entry.key)
                                        }
                                    };
                                    if changed {
                                        let mut status = self.inner.status.write().unwrap();
                                        status.revision = entry.revision;
                                        status.backends = snapshot.backends.len();
                                        status.users = snapshot.users.len();
                                        status.tokens = snapshot.tokens.len();
                                    }
                                    changed
                                };
                                if changed {
                                    self.publish();
                                }
                            }
                            Err(err) => {
                                self.set_error(format!("watch: {err}"));
                                break;
                            }
                        }
                    }
                }
                Err(err) => {
                    self.set_error(format!("watch_all: {err}"));
                }
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_secs(10));
        }
    }

    fn set_error(&self, error: String) {
        let mut status = self.inner.status.write().unwrap();
        status.connected = false;
        status.error = Some(error.chars().take(200).collect());
    }

    /// Broadcast the snapshot to the balancer and refresh the cache file.
    fn publish(&self) {
        let snapshot = self.snapshot();
        let _ = self.tx.send(snapshot.clone());
        if let Some(path) = self.cache_path() {
            let due = {
                let last = self.inner.last_save.read().unwrap();
                last.elapsed() >= CACHE_SAVE_EVERY
            };
            if due {
                if let Err(err) = save_cache(path, &snapshot) {
                    eprintln!("[balancer] store: cache write failed: {err:#}");
                }
                *self.inner.last_save.write().unwrap() = std::time::Instant::now();
            }
        }
    }
}

fn node_id(section: &StoreSection) -> String {
    section
        .node_id
        .clone()
        .or_else(|| std::env::var("HOSTNAME").ok())
        .unwrap_or_else(|| "balancer".to_string())
}

/// A NATS KV key may only contain letters, digits, `-` and `_` in each dotted
/// token, so a display name like "Mira Mac Studio" is slugged and tagged with a
/// short hash (uniqueness) instead of being used verbatim. The real name lives
/// inside the value, so lookups never depend on the key text.
fn entity_key(prefix: &str, name: &str) -> String {
    let safe = !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
    if safe {
        return format!("{prefix}{name}");
    }
    let slug: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect();
    let slug: String = slug.trim_matches('_').chars().take(32).collect();
    let digest = {
        use sha2::{Digest, Sha256};
        let mut hasher = Sha256::new();
        hasher.update(name.as_bytes());
        let bytes = hasher.finalize();
        bytes[..4]
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
    };
    format!("{prefix}{slug}-{digest}")
}

fn backend_key(name: &str) -> String {
    entity_key(KEY_BACKEND_PREFIX, name)
}

fn user_key(name: &str) -> String {
    entity_key(KEY_USER_PREFIX, name)
}

fn token_key(id: &str) -> String {
    entity_key(KEY_TOKEN_PREFIX, id)
}

/// Prefix of one node's own usage keys (`usage.<node>.`). The balancer seeds
/// its in-memory counters from it at startup, so a restart neither resets the
/// daily quota nor overwrites the fleet's totals with zeros.
pub(crate) fn usage_prefix_for_node(node: &str) -> String {
    format!("{KEY_USAGE_PREFIX}{}.", entity_key("", node))
}

fn usage_key(node: &str, token: &str, window: &str) -> String {
    let node = entity_key("", node);
    format!("{KEY_USAGE_PREFIX}{node}.{token}.{window}")
}

fn apply_entry(snapshot: &mut Snapshot, key: &str, value: &[u8]) -> bool {
    if key == KEY_SETTINGS {
        match serde_json::from_slice::<Settings>(value) {
            Ok(settings) => {
                let same = serde_json::to_value(&settings).ok()
                    == serde_json::to_value(&snapshot.settings).ok();
                snapshot.settings = settings;
                return !same;
            }
            Err(err) => {
                eprintln!("[balancer] store: settings is not valid JSON: {err}");
                return false;
            }
        }
    }
    if key.starts_with(KEY_BACKEND_PREFIX)
        || key.starts_with(KEY_USER_PREFIX)
        || key.starts_with(KEY_TOKEN_PREFIX)
        || key.starts_with(KEY_USAGE_PREFIX)
        || key.starts_with(KEY_DASHBOARD_PREFIX)
        || key.starts_with(KEY_BOARD_PREFIX)
        || key.starts_with(KEY_BOARD_DEFAULT_PREFIX)
    {
        return key_backend(snapshot, key, value);
    }
    false
}

fn key_backend(snapshot: &mut Snapshot, key: &str, value: &[u8]) -> bool {
    if let Some(key_name) = key.strip_prefix(KEY_BACKEND_PREFIX) {
        match serde_json::from_slice::<BackendCfg>(value) {
            Ok(mut backend) => {
                if backend.name.is_empty() {
                    backend.name = key_name.to_string();
                }
                let name = backend.name.clone();
                let same = snapshot
                    .backends
                    .get(&name)
                    .is_some_and(|old| backend_equivalent(old, &backend));
                snapshot.backends.insert(name, backend);
                return !same;
            }
            Err(err) => {
                eprintln!("[balancer] store: backend {key_name} is not valid JSON: {err}");
                return false;
            }
        }
    }
    if let Some(key_name) = key.strip_prefix(KEY_USER_PREFIX) {
        match serde_json::from_slice::<UserCfg>(value) {
            Ok(mut user) => {
                if user.name.is_empty() {
                    user.name = key_name.to_string();
                }
                let name = user.name.clone();
                let same = snapshot.users.get(&name).is_some_and(|old| old == &user);
                snapshot.users.insert(name, user);
                return !same;
            }
            Err(err) => {
                eprintln!("[balancer] store: user {key_name} is not valid JSON: {err}");
                return false;
            }
        }
    }
    if let Some(key_name) = key.strip_prefix(KEY_TOKEN_PREFIX) {
        match serde_json::from_slice::<TokenCfg>(value) {
            Ok(mut token) => {
                if token.id.is_empty() {
                    token.id = key_name.to_string();
                }
                let id = token.id.clone();
                let same = snapshot.tokens.get(&id).is_some_and(|old| old == &token);
                snapshot.tokens.insert(id, token);
                return !same;
            }
            Err(err) => {
                eprintln!("[balancer] store: token {key_name} is not valid JSON: {err}");
                return false;
            }
        }
    }
    if key.starts_with(KEY_USAGE_PREFIX) {
        match serde_json::from_slice::<Usage>(value) {
            Ok(usage) => {
                let same = snapshot.usage.get(key).is_some_and(|old| old == &usage);
                snapshot.usage.insert(key.to_string(), usage);
                return !same;
            }
            Err(err) => {
                eprintln!("[balancer] store: usage {key} is not valid JSON: {err}");
                return false;
            }
        }
    }
    if let Some(rest) = key.strip_prefix(KEY_BOARD_DEFAULT_PREFIX) {
        return match serde_json::from_slice::<String>(value) {
            Ok(name) => {
                let same = snapshot
                    .board_defaults
                    .get(rest)
                    .is_some_and(|old| *old == name);
                snapshot.board_defaults.insert(rest.to_string(), name);
                !same
            }
            Err(err) => {
                eprintln!("[balancer] store: board_default {rest} is not valid JSON: {err}");
                false
            }
        };
    }
    if let Some(rest) = key.strip_prefix(KEY_BOARD_PREFIX) {
        // `board.<node>.<name>`; neither a node id nor a slugged name has dots.
        let Some((node, name)) = rest.split_once('.') else {
            eprintln!("[balancer] store: board key {key} has no board name");
            return false;
        };
        let id = format!("{node}.{name}");
        return match serde_json::from_slice::<serde_json::Value>(value) {
            Ok(layout) => {
                let same = snapshot.boards.get(&id).is_some_and(|old| old == &layout);
                snapshot.boards.insert(id, layout);
                !same
            }
            Err(err) => {
                eprintln!("[balancer] store: board {key} is not valid JSON: {err}");
                false
            }
        };
    }
    if let Some(key_name) = key.strip_prefix(KEY_DASHBOARD_PREFIX) {
        match serde_json::from_slice::<serde_json::Value>(value) {
            Ok(layout) => {
                let same = snapshot
                    .dashboards
                    .get(key_name)
                    .is_some_and(|old| old == &layout);
                snapshot.dashboards.insert(key_name.to_string(), layout);
                return !same;
            }
            Err(err) => {
                eprintln!("[balancer] store: dashboard {key_name} is not valid JSON: {err}");
                return false;
            }
        }
    }
    false
}

fn remove_entry(snapshot: &mut Snapshot, key: &str) -> bool {
    if key == KEY_SETTINGS {
        snapshot.settings = Settings::default();
        return true;
    }
    if key.starts_with(KEY_USAGE_PREFIX) {
        return snapshot.usage.remove(key).is_some();
    }
    if let Some(name) = key.strip_prefix(KEY_DASHBOARD_PREFIX) {
        return snapshot.dashboards.remove(name).is_some();
    }
    if let Some(node) = key.strip_prefix(KEY_BOARD_DEFAULT_PREFIX) {
        return snapshot.board_defaults.remove(node).is_some();
    }
    if let Some(rest) = key.strip_prefix(KEY_BOARD_PREFIX) {
        return snapshot.boards.remove(rest).is_some();
    }
    // The key is derived from the name (slugged when needed), so match the
    // stored entries by their own key rather than parsing the suffix.
    if key.starts_with(KEY_BACKEND_PREFIX) {
        let victim = snapshot
            .backends
            .keys()
            .find(|name| backend_key(name) == key)
            .cloned();
        return victim
            .and_then(|name| snapshot.backends.remove(&name))
            .is_some();
    }
    if key.starts_with(KEY_USER_PREFIX) {
        let victim = snapshot
            .users
            .keys()
            .find(|name| user_key(name) == key)
            .cloned();
        return victim
            .and_then(|name| snapshot.users.remove(&name))
            .is_some();
    }
    if key.starts_with(KEY_TOKEN_PREFIX) {
        let victim = snapshot
            .tokens
            .keys()
            .find(|id| token_key(id) == key)
            .cloned();
        return victim.and_then(|id| snapshot.tokens.remove(&id)).is_some();
    }
    false
}

/// Two backend configs are the same when their JSON is the same; a change in
/// any field (endpoint, slots, key, context rules) is a real change.
fn backend_equivalent(a: &BackendCfg, b: &BackendCfg) -> bool {
    serde_json::to_value(a).ok() == serde_json::to_value(b).ok()
}

pub(crate) fn settings_from_config(cfg: &Config) -> Settings {
    Settings {
        poll_interval_s: Some(cfg.poll_interval_s),
        stick_ttl_s: Some(cfg.stick_ttl_s),
        connect_timeout_s: Some(cfg.connect_timeout_s),
        read_timeout_s: Some(cfg.read_timeout_s),
        down_cooldown_s: Some(cfg.down_cooldown_s),
        queue_timeout_s: Some(cfg.queue_timeout_s),
        shutdown_drain_s: Some(cfg.shutdown_drain_s),
        admin_password: cfg.admin_password.clone(),
        dashboard_token: cfg.dashboard_token.clone(),
        peers: Some(cfg.peers.clone()),
        auth_mode: None,
        trust_forwarded_for: Some(cfg.trust_forwarded_for),
        dashboard_default: None,
    }
}

async fn snapshot_from_kv(kv: &async_nats::jetstream::kv::Store) -> anyhow::Result<Snapshot> {
    let mut snapshot = Snapshot::default();
    let mut keys = kv.keys().await.context("store: list keys")?;
    while let Some(key) = keys.next().await {
        let key = key.context("store: key stream")?;
        if let Some(value) = kv.get(&key).await.context("store: get key")? {
            apply_entry(&mut snapshot, &key, &value);
        }
    }
    Ok(snapshot)
}

async fn seed_bucket(kv: &async_nats::jetstream::kv::Store, cfg: &Config) -> anyhow::Result<()> {
    eprintln!("[balancer] store: the bucket is empty, seeding it from config.json");
    for backend in &cfg.backends {
        let key = backend_key(&backend.name);
        kv.put(key, bytes::Bytes::from(serde_json::to_vec(backend)?))
            .await
            .context("store: seed backend")?;
    }
    kv.put(
        KEY_SETTINGS,
        bytes::Bytes::from(serde_json::to_vec(&settings_from_config(cfg))?),
    )
    .await
    .context("store: seed settings")?;
    Ok(())
}

fn load_cache(path: &Path) -> Option<Snapshot> {
    #[derive(Deserialize)]
    struct Cached {
        settings: Settings,
        #[serde(default)]
        backends: BTreeMap<String, BackendCfg>,
        #[serde(default)]
        users: BTreeMap<String, UserCfg>,
        #[serde(default)]
        tokens: BTreeMap<String, TokenCfg>,
        #[serde(default)]
        usage: BTreeMap<String, Usage>,
        #[serde(default)]
        dashboards: BTreeMap<String, serde_json::Value>,
        #[serde(default)]
        boards: BTreeMap<String, serde_json::Value>,
        #[serde(default)]
        board_defaults: BTreeMap<String, String>,
    }
    let raw = std::fs::read(path).ok()?;
    let cached: Cached = serde_json::from_slice(&raw).ok()?;
    Some(Snapshot {
        settings: cached.settings,
        backends: cached.backends,
        users: cached.users,
        tokens: cached.tokens,
        usage: cached.usage,
        dashboards: cached.dashboards,
        boards: cached.boards,
        board_defaults: cached.board_defaults,
    })
}

fn save_cache(path: &Path, snapshot: &Snapshot) -> anyhow::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).ok();
    }
    #[derive(Serialize)]
    struct Cached<'a> {
        settings: &'a Settings,
        backends: &'a BTreeMap<String, BackendCfg>,
        users: &'a BTreeMap<String, UserCfg>,
        tokens: &'a BTreeMap<String, TokenCfg>,
        usage: &'a BTreeMap<String, Usage>,
        dashboards: &'a BTreeMap<String, serde_json::Value>,
        boards: &'a BTreeMap<String, serde_json::Value>,
        board_defaults: &'a BTreeMap<String, String>,
    }
    let body = serde_json::to_vec_pretty(&Cached {
        settings: &snapshot.settings,
        backends: &snapshot.backends,
        users: &snapshot.users,
        tokens: &snapshot.tokens,
        usage: &snapshot.usage,
        dashboards: &snapshot.dashboards,
        boards: &snapshot.boards,
        board_defaults: &snapshot.board_defaults,
    })?;
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, body)?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn backend(name: &str, url: &str) -> BackendCfg {
        serde_json::from_value(serde_json::json!({
            "name": name,
            "base_url": url,
        }))
        .unwrap()
    }

    #[test]
    fn settings_round_trip_keeps_absent_fields_absent() {
        let settings: Settings = serde_json::from_str(r#"{"poll_interval_s": 2.5}"#).unwrap();
        assert_eq!(settings.poll_interval_s, Some(2.5));
        assert!(settings.queue_timeout_s.is_none());
        let json = serde_json::to_string(&settings).unwrap();
        assert!(!json.contains("queue_timeout_s"));
    }

    #[test]
    fn a_backend_entry_round_trips_through_a_kv_value() {
        let mut snapshot = Snapshot::default();
        let value = serde_json::to_vec(&backend("atlant", "http://10.0.44.6:48081")).unwrap();
        assert!(apply_entry(&mut snapshot, "backend.atlant", &value));
        assert_eq!(snapshot.backends.len(), 1);
        assert_eq!(
            snapshot.backends["atlant"].base_url,
            "http://10.0.44.6:48081"
        );
        // The same value twice is not a change.
        assert!(!apply_entry(&mut snapshot, "backend.atlant", &value));
        // A delete removes it; a second delete is a no-op.
        assert!(remove_entry(&mut snapshot, "backend.atlant"));
        assert!(!remove_entry(&mut snapshot, "backend.atlant"));
    }

    #[test]
    fn an_invalid_backend_value_is_ignored() {
        let mut snapshot = Snapshot::default();
        assert!(!apply_entry(&mut snapshot, "backend.x", b"{not json"));
        assert!(snapshot.backends.is_empty());
    }

    #[test]
    fn a_display_name_with_spaces_still_gets_a_valid_key() {
        let key = backend_key("Mira Mac Studio");
        assert!(key.starts_with("backend."));
        assert!(
            key.chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.'),
            "invalid KV key: {key}"
        );
        assert_ne!(
            backend_key("Mira Mac Studio"),
            backend_key("Mira-Mac-Studio")
        );
        // Same name, same key: the mapping is deterministic.
        assert_eq!(backend_key("Mira Mac Studio"), key);
    }

    #[test]
    fn a_slugged_entry_is_removed_by_its_key() {
        let mut snapshot = Snapshot::default();
        let mut row = backend("Mira Mac Studio", "http://10.0.44.4:8010");
        row.name = "Mira Mac Studio".to_string();
        let key = backend_key(&row.name);
        assert!(apply_entry(
            &mut snapshot,
            &key,
            &serde_json::to_vec(&row).unwrap()
        ));
        assert!(snapshot.backends.contains_key("Mira Mac Studio"));
        assert!(remove_entry(&mut snapshot, &key));
        assert!(!snapshot.backends.contains_key("Mira Mac Studio"));
    }

    #[test]
    fn users_and_tokens_round_trip_and_delete() {
        let mut snapshot = Snapshot::default();
        let user: UserCfg =
            serde_json::from_str(r#"{"name":"Alice Smith","enabled":true}"#).unwrap();
        let key = user_key("Alice Smith");
        assert!(key
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.'));
        assert!(apply_entry(
            &mut snapshot,
            &key,
            &serde_json::to_vec(&user).unwrap()
        ));
        assert_eq!(snapshot.users.len(), 1);

        let token: TokenCfg = serde_json::from_str(
            r#"{"id":"abc123","user":"Alice Smith","hash":"ff","hint":"ib_1a2b…9f"}"#,
        )
        .unwrap();
        assert!(apply_entry(
            &mut snapshot,
            &token_key("abc123"),
            &serde_json::to_vec(&token).unwrap()
        ));
        assert_eq!(snapshot.tokens.len(), 1);

        assert!(remove_entry(&mut snapshot, &token_key("abc123")));
        assert!(remove_entry(&mut snapshot, &key));
        assert!(snapshot.tokens.is_empty() && snapshot.users.is_empty());
    }

    #[test]
    fn usage_totals_sum_across_nodes_and_windows() {
        let mut snapshot = Snapshot::default();
        let a = Usage {
            prompt: 10,
            completion: 5,
            requests: 1,
        };
        let b = Usage {
            prompt: 20,
            completion: 7,
            requests: 2,
        };
        for (node, token, window, usage) in [
            ("atlant", "tok1", "2026-11-18", &a),
            ("zeus", "tok1", "2026-11-18", &b),
            ("zeus", "tok2", "2026-11-18", &b),
            ("zeus", "tok1", "2026-11", &b),
        ] {
            let key = usage_key(node, token, window);
            assert!(key
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.'));
            assert!(apply_entry(
                &mut snapshot,
                &key,
                &serde_json::to_vec(usage).unwrap()
            ));
        }
        let total = snapshot.usage_total("tok1", "2026-11-18");
        assert_eq!(
            total,
            Usage {
                prompt: 30,
                completion: 12,
                requests: 3
            }
        );
        assert_eq!(total.tokens(), 42);
        // A different token or window is not mixed in.
        assert_eq!(snapshot.usage_total("tok2", "2026-11-18").requests, 2);
        assert_eq!(snapshot.usage_total("tok1", "2026-11").requests, 2);
        assert_eq!(snapshot.usage_total("tok1", "2026-12").requests, 0);
    }

    #[test]
    fn boards_are_per_node_and_defaults_are_per_node_too() {
        let mut snapshot = Snapshot::default();
        let layout = serde_json::json!({"version": 1, "widgets": []});
        let encoded = serde_json::to_vec(&layout).unwrap();
        assert!(apply_entry(&mut snapshot, "board.atlant.main", &encoded));
        assert!(apply_entry(&mut snapshot, "board.zeus.main", &encoded));
        // The same name on two nodes is two independent boards.
        assert!(snapshot.boards.contains_key("atlant.main"));
        assert!(snapshot.boards.contains_key("zeus.main"));
        // Keeping the same value reports "no change".
        assert!(!apply_entry(&mut snapshot, "board.atlant.main", &encoded));
        let default = serde_json::to_vec("ops").unwrap();
        assert!(apply_entry(&mut snapshot, "board_default.atlant", &default));
        assert_eq!(
            snapshot.board_defaults.get("atlant"),
            Some(&"ops".to_string())
        );
        assert!(!snapshot.board_defaults.contains_key("zeus"));
        assert!(remove_entry(&mut snapshot, "board.zeus.main"));
        assert!(!snapshot.boards.contains_key("zeus.main"));
        assert!(
            snapshot.boards.contains_key("atlant.main"),
            "other nodes are untouched"
        );
    }

    #[test]
    fn a_dashboard_layout_round_trips() {
        let mut snapshot = Snapshot::default();
        let layout = serde_json::json!({
            "version": 1,
            "widgets": [{"id": "models", "type": "models", "x": 0, "y": 0, "w": 12, "h": 3}]
        });
        let encoded = serde_json::to_vec(&layout).unwrap();
        assert!(apply_entry(&mut snapshot, "dashboard.main", &encoded));
        assert!(snapshot.dashboards.contains_key("main"));
        // The same layout twice is not a change.
        assert!(!apply_entry(&mut snapshot, "dashboard.main", &encoded));
        assert!(remove_entry(&mut snapshot, "dashboard.main"));
        assert!(snapshot.dashboards.is_empty());
    }

    #[test]
    fn cache_round_trips_the_snapshot() {
        let dir = std::env::temp_dir().join(format!("ib-cache-{}", std::process::id()));
        let path = dir.join("store-cache.json");
        let mut snapshot = Snapshot::default();
        snapshot
            .backends
            .insert("zeus".into(), backend("zeus", "http://127.0.0.1:8095"));
        snapshot.settings.poll_interval_s = Some(1.5);
        save_cache(&path, &snapshot).unwrap();
        let loaded = load_cache(&path).unwrap();
        assert_eq!(loaded.backends.len(), 1);
        assert_eq!(loaded.settings.poll_interval_s, Some(1.5));
        std::fs::remove_dir_all(&dir).ok();
    }
}
