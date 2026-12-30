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
    collections::{BTreeMap, HashMap},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, RwLock},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::{anyhow, Context};

use futures_util::StreamExt;

use serde::{Deserialize, Serialize};

use sha2::{Digest, Sha256};

use crate::{BackendCfg, Config};

mod keys;
mod lanes;

// Keys and value types are this module's vocabulary for the whole crate
// (`store::TokenCfg`, …); the lane counters are an internal half.
pub(crate) use keys::*;
use lanes::*;

pub(crate) const DEFAULT_BUCKET: &str = "ib-config";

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
    nats: async_nats::Client,
    /// Bucket handles. When JetStream is alive but has no quorum (two of the
    /// three JetStream servers down), neither `get` nor `create` succeeds —
    /// the store then runs DETACHED: the fields are `None`, the last cached
    /// snapshot keeps serving tokens/users/limits, and the watch loop
    /// re-acquires the handles and replays the bucket once JetStream returns.
    /// Quorum may delay writes and freshness; it must never decide what a
    /// node is able to serve.
    kv: RwLock<Option<async_nats::jetstream::kv::Store>>,
    /// Fleet-wide lane counters and instance heartbeats (own bucket).
    lanes: RwLock<Option<async_nats::jetstream::kv::Store>>,
    /// The balancer's queue wake-up, called when any node releases a lane.
    lane_wake: Mutex<Option<Arc<tokio::sync::Notify>>>,
    /// This process's unique id inside lane counter values (`<node>-<random>`),
    /// so a crashed process's lanes can be told apart from its restarted self.
    instance: String,
    /// Release requests from dropped lane guards, drained by a worker (a Drop
    /// cannot await); retried until the store takes them.
    lane_releases: Mutex<Vec<(String, String, String)>>,
    lane_release_notify: Arc<tokio::sync::Notify>,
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
        let nats = client.clone();
        let bucket = section.bucket.clone();
        let lanes_bucket = format!("{bucket}-lanes");
        let replicas = section.replicas.unwrap_or(3).max(1);
        let node = node_id(&section);
        let instance = format!("{}-{}", node, random_suffix());

        let mut snapshot = Snapshot::default();
        // A previous snapshot first: if every server is unreachable right now
        // the balancer still starts with the last configuration it saw.
        if let Some(cache) = section.cache_path.as_deref() {
            if let Some(cached) = load_cache(cache) {
                snapshot = cached;
            }
        }

        // Open the buckets. JetStream can be up yet unable to hand them out:
        // with no quorum (two of three JetStream servers down) both `get` and
        // `create` fail. That must not demote the node to an empty file mode
        // (no tokens, no limits) — it starts DETACHED on the cache: the last
        // known fleet state keeps serving, writes fail loudly until the store
        // returns, and the watch loop re-acquires the handles and replays the
        // bucket (`watch_many_with_history` is a full LastPerSubject replay)
        // once JetStream recovers. Quorum decides freshness and writability,
        // never what a node can serve.
        let (kv_handle, lanes_handle) =
            match open_buckets(&nats, &bucket, &lanes_bucket, replicas).await {
                Ok((kv, lanes)) => (Some(kv), Some(lanes)),
                Err(err) => {
                    eprintln!(
                        "[balancer] store: {err:#}; starting detached \
                     (serving the cached fleet state until JetStream recovers)"
                    );
                    (None, None)
                }
            };
        if let Some(kv) = kv_handle.as_ref() {
            let empty = match snapshot_from_kv(kv).await {
                Ok(mut loaded) => {
                    let empty = loaded.backends.is_empty() && loaded.settings.auth_mode.is_none();
                    if !empty {
                        // Carry forward accounting cached while detached: KV
                        // holds the last published totals, the cache holds the
                        // increments accumulated during the outage. Keep the
                        // richer own-node row so a restart after recovery does
                        // not shrink quotas/statistics/billing.
                        merge_cached_accounting(&mut loaded, &snapshot, &node);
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
                seed_bucket(kv, cfg).await?;
                snapshot = snapshot_from_kv(kv).await?;
            }
        }

        let status = Status {
            bucket: bucket.clone(),
            node_id: node_id(&section),
            servers: section.servers.clone(),
            connected: kv_handle.is_some(),
            error: kv_handle
                .is_none()
                .then(|| "detached: JetStream gives no buckets".to_string()),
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
            nats,
            kv: RwLock::new(kv_handle),
            lanes: RwLock::new(lanes_handle),
            lane_wake: Mutex::new(None),
            instance,
            lane_releases: Mutex::new(Vec::new()),
            lane_release_notify: Arc::new(tokio::sync::Notify::new()),
            inner,
            tx,
        });
        // Announce this process before any sweep runs: a restart must not be
        // mistaken for a dead instance.
        if let Err(err) = store.heartbeat_lane_instance().await {
            eprintln!("[balancer] store: initial lane heartbeat failed: {err:#}");
        }
        let watcher = Arc::clone(&store);
        tokio::spawn(async move { watcher.watch_loop().await });
        let probes = Arc::clone(&store);
        tokio::spawn(async move { probes.health_loop().await });
        let heartbeat = Arc::clone(&store);
        tokio::spawn(async move { heartbeat.lane_heartbeat_loop().await });
        let sweeper = Arc::clone(&store);
        tokio::spawn(async move { sweeper.lane_sweep_loop().await });
        let releaser = Arc::clone(&store);
        tokio::spawn(async move { releaser.lane_release_loop().await });
        // Wake parked lane waiters as soon as any balancer frees a lane; the
        // poll interval stays as a fallback, not as the normal latency.
        match store.nats.subscribe(LANE_RELEASED_SUBJECT).await {
            Ok(mut subscription) => {
                let wake = Arc::clone(&store);
                tokio::spawn(async move {
                    while subscription.next().await.is_some() {
                        wake.notify_lane_wake();
                    }
                });
            }
            Err(err) => eprintln!(
                "[balancer] store: cannot subscribe to {LANE_RELEASED_SUBJECT} ({err}); \
                 lane waiters fall back to polling"
            ),
        }
        Ok(store)
    }
}

impl Store {
    /// (Re)open both bucket handles against the live JetStream and mark the
    /// store connected. Called lazily from `bucket()`/`lanes_bucket()` while
    /// the store runs detached after a quorum loss.
    async fn acquire(&self) -> anyhow::Result<()> {
        let lanes_bucket = format!("{}-lanes", self.section.bucket);
        let (kv, lanes) = open_buckets(
            &self.nats,
            &self.section.bucket,
            &lanes_bucket,
            self.section.replicas.unwrap_or(3).max(1),
        )
        .await?;
        *self.kv.write().unwrap() = Some(kv);
        *self.lanes.write().unwrap() = Some(lanes);
        let mut status = self.inner.status.write().unwrap();
        status.connected = true;
        status.error = None;
        Ok(())
    }

    /// Handle of the config bucket, re-acquiring it when the store booted or
    /// dropped into detached mode. Errors loudly while JetStream is still out.
    async fn bucket(&self) -> anyhow::Result<async_nats::jetstream::kv::Store> {
        if let Some(kv) = self.kv.read().unwrap().clone() {
            return Ok(kv);
        }
        self.acquire().await?;
        self.kv
            .read()
            .unwrap()
            .clone()
            .context("store: config bucket still unavailable")
    }

    async fn lanes_bucket(&self) -> anyhow::Result<async_nats::jetstream::kv::Store> {
        if let Some(kv) = self.lanes.read().unwrap().clone() {
            return Ok(kv);
        }
        self.acquire().await?;
        self.lanes
            .read()
            .unwrap()
            .clone()
            .context("store: lane bucket still unavailable")
    }
}

/// Open (creating when genuinely missing) both KV buckets.
async fn open_buckets(
    nats: &async_nats::Client,
    bucket: &str,
    lanes_bucket: &str,
    replicas: usize,
) -> anyhow::Result<(
    async_nats::jetstream::kv::Store,
    async_nats::jetstream::kv::Store,
)> {
    let jetstream = async_nats::jetstream::new(nats.clone());
    let kv = open_bucket(
        &jetstream,
        bucket,
        "inference balancer shared configuration",
        10,
        replicas,
    )
    .await?;
    // The lane counters are a bucket of their own: their very high write
    // rate must not churn the config watcher, and CAS updates need only
    // the latest revision (history 1).
    let lanes = open_bucket(
        &jetstream,
        lanes_bucket,
        "inference balancer fleet lane counters",
        1,
        replicas,
    )
    .await?;
    Ok((kv, lanes))
}

/// `get` first: the bucket usually exists. `create` covers the first start and
/// the case where the cluster rejects the requested replica count (a
/// single-node NATS — the compose default — refuses more than one): fall back
/// to one replica instead of refusing to start. Two nodes booting together
/// both see "no bucket" and both try to create it; the loser joins the
/// winner's bucket rather than starting in file mode (no tokens!).
async fn open_bucket(
    jetstream: &async_nats::jetstream::Context,
    bucket: &str,
    description: &str,
    history: usize,
    replicas: usize,
) -> anyhow::Result<async_nats::jetstream::kv::Store> {
    if let Ok(kv) = jetstream.get_key_value(bucket.to_string()).await {
        return Ok(kv);
    }
    let create = |replicas: usize| {
        let jetstream = jetstream.clone();
        let bucket = bucket.to_string();
        let description = description.to_string();
        async move {
            jetstream
                .create_key_value(async_nats::jetstream::kv::Config {
                    bucket,
                    description,
                    history: history as i64,
                    num_replicas: replicas,
                    ..Default::default()
                })
                .await
        }
    };
    match create(replicas).await {
        Ok(kv) => Ok(kv),
        Err(create_err) => {
            if let Ok(kv) = jetstream.get_key_value(bucket.to_string()).await {
                return Ok(kv);
            }
            if replicas > 1 {
                eprintln!(
                    "[balancer] store: {replicas} replicas are not available ({create_err}); \
                     trying the bucket with one replica — a single-node store cannot survive \
                     losing that node"
                );
                if let Ok(kv) = create(1).await {
                    return Ok(kv);
                }
                if let Ok(kv) = jetstream.get_key_value(bucket.to_string()).await {
                    return Ok(kv);
                }
            }
            Err(create_err).with_context(|| format!("open KV bucket {bucket}"))
        }
    }
}

impl Store {
    /// The watch stream alone can stay silent for a while when every server
    /// disappears, so ask the bucket directly every 10 s: the admin's
    /// "store: connected" badge must reflect reality, and a recovered cluster
    /// must clear the error without a restart.
    async fn health_loop(self: Arc<Self>) {
        loop {
            tokio::time::sleep(Duration::from_secs(10)).await;
            let probe = match self.bucket().await {
                // A detached store re-enters here every 10 s: `bucket()`
                // retries the acquisition, so a recovered JetStream is picked
                // up by this probe alone (the watch loop runs in parallel).
                Ok(kv) => kv
                    .get(KEY_SETTINGS)
                    .await
                    .map(|_| ())
                    .map_err(|err| format!("{err}")),
                Err(err) => Err(format!("{err:#}")),
            };
            match probe {
                Ok(()) => {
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
}

impl Store {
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
            .bucket()
            .await?
            .put(key, bytes::Bytes::from(value))
            .await
            .context("store: put backend")?;
        Ok(rev)
    }

    /// CAS mutation of one backend (e.g. the enable switch) so a concurrent
    /// config save cannot lose the change and vice versa.
    pub async fn update_backend<F>(&self, name: &str, mutate: F) -> anyhow::Result<Option<u64>>
    where
        F: FnMut(&mut BackendCfg),
    {
        self.cas_update::<BackendCfg, F>(&backend_key(name), None, mutate)
            .await
    }

    pub async fn delete_backend(&self, name: &str) -> anyhow::Result<()> {
        let key = backend_key(name);
        match self.bucket().await?.delete(key).await {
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

    /// Compare-and-swap read-modify-write on one KV JSON object. Two admins
    /// (or two nodes) changing different fields of the same document can no
    /// longer lose each other's update: the loser re-reads and re-applies its
    /// mutation on the fresh revision. Returns `None` when `create` is false
    /// and the key does not exist.
    async fn cas_update<T, F>(
        &self,
        key: &str,
        initial: Option<T>,
        mut mutate: F,
    ) -> anyhow::Result<Option<u64>>
    where
        T: Clone + serde::de::DeserializeOwned + Serialize,
        F: FnMut(&mut T),
    {
        for _ in 0..LANE_CAS_ATTEMPTS {
            let kv = self.bucket().await?;
            let entry = kv.entry(key).await.context("store: read for update")?;
            let (mut value, revision) = match entry.filter(|entry| {
                matches!(entry.operation, async_nats::jetstream::kv::Operation::Put)
            }) {
                Some(entry) => (
                    serde_json::from_slice::<T>(&entry.value)
                        .with_context(|| format!("store: parse {key}"))?,
                    Some(entry.revision),
                ),
                None => match initial.as_ref() {
                    Some(value) => (value.clone(), None),
                    None => return Ok(None),
                },
            };
            mutate(&mut value);
            let payload = bytes::Bytes::from(serde_json::to_vec(&value)?);
            let result: Result<u64, String> = match revision {
                Some(revision) => kv
                    .update(key, payload, revision)
                    .await
                    .map_err(|err| format!("{err:#}")),
                None => kv
                    .create(key, payload)
                    .await
                    .map_err(|err| format!("{err:#}")),
            };
            match result {
                Ok(revision) => return Ok(Some(revision)),
                Err(text) if cas_conflict(&text) => {
                    tokio::task::yield_now().await;
                    continue;
                }
                Err(text) => return Err(anyhow!("{text}")).context("store: cas update"),
            }
        }
        Err(anyhow!("store: {key} stays contended"))
    }

    /// CAS mutation of the shared settings document (create when missing).
    pub async fn update_settings<F>(&self, mutate: F) -> anyhow::Result<u64>
    where
        F: FnMut(&mut Settings),
    {
        self.cas_update::<Settings, F>(KEY_SETTINGS, Some(Settings::default()), mutate)
            .await?
            .ok_or_else(|| anyhow!("settings disappeared"))
    }

    /// CAS mutation of one user; `None` means the user does not exist.
    pub async fn update_user<F>(&self, name: &str, mutate: F) -> anyhow::Result<Option<u64>>
    where
        F: FnMut(&mut UserCfg),
    {
        self.cas_update::<UserCfg, F>(&user_key(name), None, mutate)
            .await
    }

    /// CAS mutation of one token; `None` means the token does not exist.
    pub async fn update_token<F>(&self, id: &str, mutate: F) -> anyhow::Result<Option<u64>>
    where
        F: FnMut(&mut TokenCfg),
    {
        self.cas_update::<TokenCfg, F>(&token_key(id), None, mutate)
            .await
    }

    /// Create or replace a user.
    pub async fn put_user(&self, user: &UserCfg) -> anyhow::Result<u64> {
        let value = serde_json::to_vec(user)?;
        self.bucket()
            .await?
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
        self.bucket()
            .await?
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
        self.bucket()
            .await?
            .put(usage_key(node, token, window), bytes::Bytes::from(value))
            .await
            .context("store: put usage")
    }

    /// Publish one of this node's rollup buckets (see `rollup_key`). Only
    /// buckets that actually changed are written; old ones are deleted by the
    /// retention sweep.
    pub async fn put_rollup(
        &self,
        node: &str,
        token: &str,
        bucket: &str,
        model: &str,
        rollup: &Rollup,
    ) -> anyhow::Result<u64> {
        let value = serde_json::to_vec(rollup)?;
        self.bucket()
            .await?
            .put(
                rollup_key(node, token, bucket, model, rollup.user.as_deref()),
                bytes::Bytes::from(value),
            )
            .await
            .context("store: put rollup")
    }

    pub async fn delete_rollup(&self, key: &str) -> anyhow::Result<()> {
        self.delete_key(key, "rollup").await
    }

    pub async fn delete_usage(&self, key: &str) -> anyhow::Result<()> {
        self.delete_key(key, "usage").await
    }

    /// The fleet price list under the single `pricing` key.
    pub async fn put_pricing(&self, list: &PriceList) -> anyhow::Result<u64> {
        let value = serde_json::to_vec(list)?;
        self.bucket()
            .await?
            .put(KEY_PRICING, bytes::Bytes::from(value))
            .await
            .context("store: put pricing")
    }

    /// Freeze the billing terms of one closed month (`billing.<YYYY-MM>`).
    /// First writer wins in practice: both balancers compute the same terms at
    /// the month boundary; a second put is identical and apply_entry no-ops.
    pub async fn put_billing_month(
        &self,
        month: &str,
        frozen: &BillingMonth,
    ) -> anyhow::Result<u64> {
        let value = serde_json::to_vec(frozen)?;
        self.bucket()
            .await?
            .put(
                format!("{KEY_BILLING_PREFIX}{month}"),
                bytes::Bytes::from(value),
            )
            .await
            .context("store: put billing month")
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
            .bucket()
            .await?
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
            .bucket()
            .await?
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
        match self.bucket().await?.delete(key.to_string()).await {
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
        // Admin saves also finish the dynamic-slots migration: capacity used
        // to live in config/KV as `default_slots`, and the stale field must
        // not stay in the bucket. Done only on an explicit save (not on
        // connect), so a rolling binary upgrade cannot make an old peer
        // re-read missing fields as its 1-slot default mid-deploy.
        let mut writes = match strip_legacy_slot_field(&self.bucket().await?).await {
            Ok(n) => {
                if n > 0 {
                    eprintln!(
                        "[balancer] store: removed stale default_slots from {n} backend entr{}",
                        if n == 1 { "y" } else { "ies" }
                    );
                }
                n
            }
            Err(err) => {
                eprintln!("[balancer] store: legacy slot cleanup failed: {err:#}");
                0
            }
        };
        let current = self.snapshot();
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
        let base = settings_from_config(cfg);
        // Host/fleet-only settings the admin config editor does not carry:
        // keep whatever the bucket already says instead of wiping it.
        let build = |cur: &Settings| -> Settings {
            let mut settings = base.clone();
            settings.auth_mode = cur.auth_mode.clone();
            settings.trust_forwarded_for = cur.trust_forwarded_for;
            settings.dashboard_default = cur.dashboard_default.clone();
            settings.model_lanes = cur.model_lanes.clone();
            settings.model_lanes_default = cur.model_lanes_default;
            settings.model_lanes_total = cur.model_lanes_total.clone();
            settings.model_lanes_total_default = cur.model_lanes_total_default;
            settings.lane_store_policy = cur.lane_store_policy.clone();
            settings
        };
        let desired = build(&current.settings);
        let changed = serde_json::to_value(&desired)? != serde_json::to_value(&current.settings)?;
        if changed {
            // CAS: preserve fields another admin changed concurrently instead
            // of writing a stale settings document over them.
            self.update_settings(|cur| *cur = build(cur)).await?;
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
            let kv = match self.bucket().await {
                Ok(kv) => kv,
                Err(err) => {
                    // Detached (JetStream without quorum or simply down): the
                    // cached snapshot keeps serving; try again with backoff.
                    self.set_error(format!("acquire: {err}"));
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(10));
                    continue;
                }
            };
            // Reconcile from the bucket before following it: LastPerSubject
            // only replays keys that currently exist, so a token/user/backend
            // deleted (or the bucket recreated) while this node was detached
            // would otherwise linger in the cached snapshot forever. Replace
            // the snapshot wholesale when the bucket has state; an empty bucket
            // keeps the cached fleet state.
            match snapshot_from_kv(&kv).await {
                Ok(fresh) => {
                    let non_empty = !fresh.backends.is_empty()
                        || !fresh.tokens.is_empty()
                        || !fresh.users.is_empty()
                        || fresh.settings.auth_mode.is_some()
                        || fresh.settings.poll_interval_s.is_some();
                    if non_empty {
                        {
                            let mut snapshot = self.inner.snapshot.write().unwrap();
                            *snapshot = fresh;
                            let mut status = self.inner.status.write().unwrap();
                            status.backends = snapshot.backends.len();
                            status.users = snapshot.users.len();
                            status.tokens = snapshot.tokens.len();
                        }
                        self.publish();
                    }
                }
                Err(err) => {
                    self.set_error(format!("reconcile: {err}"));
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(10));
                    continue;
                }
            }
            match kv.watch_many_with_history([">"]).await {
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
        drop(status);
        // Force the next operation to re-acquire the handles: the streams may
        // have been lost, recreated or moved while our handles were held.
        *self.kv.write().unwrap() = None;
        *self.lanes.write().unwrap() = None;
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

    /// While the store refuses writes (no JetStream quorum), fold this node's
    /// live usage/rollup counters into the on-disk snapshot cache. Without
    /// this the cache freezes at the moment of the outage, and a restart
    /// mid-outage seeds from it and loses every token counted since — quotas
    /// and billing both. The in-memory snapshot (which drives `apply_snapshot`
    /// and the watch subscribers) is deliberately left untouched.
    pub fn cache_local_accounting(
        &self,
        node: &str,
        usage: &HashMap<String, Usage>,
        rollups: &HashMap<String, Rollup>,
    ) {
        let Some(path) = self.cache_path() else {
            return;
        };
        let mut snapshot = self.snapshot();
        for (key, value) in usage {
            snapshot
                .usage
                .insert(format!("{}{key}", usage_prefix_for_node(node)), *value);
        }
        for (key, row) in rollups {
            // Local keys are `token SEP bucket SEP model USR user`; the cached
            // snapshot must carry the dotted KV key format, otherwise the
            // startup seed (parse_rollup_key) drops every outage rollup.
            let Some((token, bucket, model, _)) = crate::usage::split_rollup_key_full(key) else {
                continue;
            };
            snapshot.rollup.insert(
                rollup_key(node, token, bucket, model, row.user.as_deref()),
                row.clone(),
            );
        }
        if let Err(err) = save_cache(path, &snapshot) {
            eprintln!("[balancer] store: accounting cache write failed: {err:#}");
        }
    }
}

/// Merge this node's cached usage/rollup rows into a freshly loaded KV snapshot
/// (max per key, same rule as `seed_usage_from_snapshot`). Only own-node keys
/// are taken from the cache: other nodes' rows in the cache can be stale and KV
/// is authoritative for them.
fn merge_cached_accounting(fresh: &mut Snapshot, cached: &Snapshot, node: &str) {
    let usage_prefix = usage_prefix_for_node(node);
    for (key, value) in &cached.usage {
        if !key.starts_with(&usage_prefix) {
            continue;
        }
        let entry = fresh.usage.entry(key.clone()).or_default();
        if (value.tokens(), value.requests) > (entry.tokens(), entry.requests) {
            *entry = *value;
        }
    }
    let rollup_prefix = rollup_prefix_for_node(node);
    for (key, row) in &cached.rollup {
        if !key.starts_with(&rollup_prefix) || parse_rollup_key(key).is_none() {
            continue;
        }
        let entry = fresh.rollup.entry(key.clone()).or_default();
        if (row.usage.tokens(), row.usage.requests)
            > (entry.usage.tokens(), entry.usage.requests)
        {
            *entry = row.clone();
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

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn random_suffix() -> String {
    use std::io::Read;
    let mut bytes = [0u8; 4];
    if let Ok(mut file) = std::fs::File::open("/dev/urandom") {
        let _ = file.read_exact(&mut bytes);
    }
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn unix_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs())
        .unwrap_or(0)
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
            ..Default::default()
        };
        let b = Usage {
            prompt: 20,
            completion: 7,
            requests: 2,
            ..Default::default()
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
                requests: 3,
                ..Default::default()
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

    #[test]
    fn billing_snapshot_keys_apply_and_remove() {
        let mut snapshot = Snapshot::default();
        let frozen = BillingMonth {
            pricing: None,
            users: BTreeMap::from([(
                "alice".to_string(),
                BillingUser {
                    display: Some("Alice".to_string()),
                    commercial: Some(true),
                    plan: Some("start".to_string()),
                },
            )]),
        };
        let encoded = serde_json::to_vec(&frozen).unwrap();
        assert!(apply_entry(&mut snapshot, "billing.2026-11", &encoded));
        assert_eq!(snapshot.billing["2026-11"], frozen);
        assert!(!apply_entry(&mut snapshot, "billing.2026-11", &encoded));
        assert!(remove_entry(&mut snapshot, "billing.2026-11"));
        assert!(!snapshot.billing.contains_key("2026-11"));
    }

    #[test]
    fn cached_outage_accounting_wins_over_older_kv_rows() {
        let usage = |requests, prompt| Usage {
            prompt,
            completion: 0,
            requests,
            cached: 0,
            reasoning: 0,
        };
        let rollup = |requests, prompt| Rollup {
            model: "m1".to_string(),
            user: None,
            usage: usage(requests, prompt),
        };
        let mut fresh = Snapshot::default();
        fresh
            .usage
            .insert("usage.zeus.tok.2026-12-30".into(), usage(1, 10));
        fresh.rollup.insert(
            "rollup.zeus.tok.2026-12-30.m1".into(),
            rollup(1, 10),
        );
        fresh
            .usage
            .insert("usage.atlant.other.2026-12-30".into(), usage(9, 90));
        let mut cached = Snapshot::default();
        cached
            .usage
            .insert("usage.zeus.tok.2026-12-30".into(), usage(3, 30));
        cached.rollup.insert(
            "rollup.zeus.tok.2026-12-30.m1".into(),
            rollup(4, 40),
        );
        // A legacy malformed key produced by the old cache writer must not
        // poison the snapshot.
        cached.rollup.insert(
            "rollup.zeus.tok\u{1f}2026-12-30\u{1f}m1".into(),
            rollup(99, 990),
        );
        // Other nodes' cached rows are stale by definition: KV wins.
        cached
            .usage
            .insert("usage.atlant.other.2026-12-30".into(), usage(99, 990));
        merge_cached_accounting(&mut fresh, &cached, "zeus");
        assert_eq!(fresh.usage["usage.zeus.tok.2026-12-30"].requests, 3);
        assert_eq!(fresh.rollup["rollup.zeus.tok.2026-12-30.m1"].usage.requests, 4);
        assert_eq!(fresh.usage["usage.atlant.other.2026-12-30"].requests, 9);
        assert!(!fresh.rollup.contains_key("rollup.zeus.tok\u{1f}2026-12-30\u{1f}m1"));
    }
}
