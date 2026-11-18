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
}

fn default_bucket() -> String {
    DEFAULT_BUCKET.to_string()
}

fn default_true() -> bool {
    true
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
}

/// What the fleet agrees on right now.
#[derive(Debug, Clone, Default)]
pub(crate) struct Snapshot {
    pub settings: Settings,
    pub backends: BTreeMap<String, BackendCfg>,
}

impl Snapshot {
    pub fn backend_order(&self) -> Vec<String> {
        self.backends.keys().cloned().collect()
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
        let kv = match jetstream.get_key_value(bucket.clone()).await {
            Ok(kv) => kv,
            Err(_) => jetstream
                .create_key_value(async_nats::jetstream::kv::Config {
                    bucket: bucket.clone(),
                    description: "inference balancer shared configuration".to_string(),
                    history: 10,
                    num_replicas: 3,
                    ..Default::default()
                })
                .await
                .with_context(|| format!("create KV bucket {bucket}"))?,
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
                eprintln!("[balancer] store: could not read the bucket yet ({err:#}); using the cache");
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
            settings_present: snapshot.settings.auth_mode.is_some()
                || snapshot.settings.poll_interval_s.is_some()
                || snapshot.settings.peers.is_some(),
            cache_path: section
                .cache_path
                .as_ref()
                .map(|p| p.display().to_string()),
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
        let settings = settings_from_config(cfg);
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
            match self.kv.watch_all().await {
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
fn backend_key(name: &str) -> String {
    let safe = !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
    if safe {
        return format!("{KEY_BACKEND_PREFIX}{name}");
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
        bytes[..4].iter().map(|b| format!("{b:02x}")).collect::<String>()
    };
    format!("{KEY_BACKEND_PREFIX}{slug}-{digest}")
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
    let Some(key_name) = key.strip_prefix(KEY_BACKEND_PREFIX) else {
        return false;
    };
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
            !same
        }
        Err(err) => {
            eprintln!("[balancer] store: backend {key_name} is not valid JSON: {err}");
            false
        }
    }
}

fn remove_entry(snapshot: &mut Snapshot, key: &str) -> bool {
    if key == KEY_SETTINGS {
        snapshot.settings = Settings::default();
        return true;
    }
    if !key.starts_with(KEY_BACKEND_PREFIX) {
        return false;
    }
    // The key is derived from the name (slugged when needed), so match the
    // stored entries by their own key rather than parsing the suffix.
    let victim = snapshot
        .backends
        .keys()
        .find(|name| backend_key(name) == key)
        .cloned();
    match victim {
        Some(name) => snapshot.backends.remove(&name).is_some(),
        None => false,
    }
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
    }
}

async fn snapshot_from_kv(
    kv: &async_nats::jetstream::kv::Store,
) -> anyhow::Result<Snapshot> {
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

async fn seed_bucket(
    kv: &async_nats::jetstream::kv::Store,
    cfg: &Config,
) -> anyhow::Result<()> {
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
        backends: BTreeMap<String, BackendCfg>,
    }
    let raw = std::fs::read(path).ok()?;
    let cached: Cached = serde_json::from_slice(&raw).ok()?;
    Some(Snapshot {
        settings: cached.settings,
        backends: cached.backends,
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
    }
    let body = serde_json::to_vec_pretty(&Cached {
        settings: &snapshot.settings,
        backends: &snapshot.backends,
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
            key.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.'),
            "invalid KV key: {key}"
        );
        assert_ne!(backend_key("Mira Mac Studio"), backend_key("Mira-Mac-Studio"));
        // Same name, same key: the mapping is deterministic.
        assert_eq!(backend_key("Mira Mac Studio"), key);
    }

    #[test]
    fn a_slugged_entry_is_removed_by_its_key() {
        let mut snapshot = Snapshot::default();
        let mut row = backend("Mira Mac Studio", "http://10.0.44.4:8010");
        row.name = "Mira Mac Studio".to_string();
        let key = backend_key(&row.name);
        assert!(apply_entry(&mut snapshot, &key, &serde_json::to_vec(&row).unwrap()));
        assert!(snapshot.backends.contains_key("Mira Mac Studio"));
        assert!(remove_entry(&mut snapshot, &key));
        assert!(!snapshot.backends.contains_key("Mira Mac Studio"));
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
