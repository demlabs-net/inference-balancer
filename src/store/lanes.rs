//! Fleet-wide lane counters in their own bucket: CAS take/release, instance heartbeats and the dead-instance sweeper.

use super::*;

use std::sync::atomic::{AtomicU64, Ordering};

/// Fleet-wide lane counters live in their own bucket (`<bucket>-lanes`):
/// every acquire/release is a CAS update there, so the cap is one counter for
/// the whole fleet, not one per balancer.
const LANE_KEY_PREFIX: &str = "lane.";

const LANE_HB_PREFIX: &str = "hb.";

/// A process that has not refreshed its heartbeat for this long is dead: the
/// sweeper subtracts its lanes from every counter.
const LANE_DEAD_INSTANCE_S: u64 = 60;

const LANE_HEARTBEAT_EVERY: Duration = Duration::from_secs(3);

const LANE_SWEEP_EVERY: Duration = Duration::from_secs(15);

/// CAS retries for one counter update: contention is short-lived, so a few
/// rounds are enough; giving up parks the request instead of over-admitting.
pub(super) const LANE_CAS_ATTEMPTS: usize = 64;

/// Plain NATS subject: a lane was released anywhere in the fleet. Every node
/// wakes its parked lane waiters immediately instead of waiting out the poll.
pub(super) const LANE_RELEASED_SUBJECT: &str = "ib.lanes.released";

/// One fleet-wide lane counter: `subject`/`pool` for the admin view, and the
/// per-instance share so a dead process can be subtracted precisely.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct LaneCounter {
    #[serde(default)]
    subject: String,
    #[serde(default)]
    pool: String,
    #[serde(default)]
    counts: BTreeMap<String, u32>,
    #[serde(default)]
    updated: u64,
}

impl LaneCounter {
    fn new(subject: &str, pool: &str) -> Self {
        Self {
            subject: subject.to_string(),
            pool: pool.to_string(),
            counts: BTreeMap::new(),
            updated: unix_seconds(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
struct LaneHeartbeat {
    #[serde(default)]
    instance: String,
    #[serde(default)]
    ts: u64,
}

impl Store {
    /// The balancer's queue wake-up: called for a lane release anywhere in the
    /// fleet. `notify_waiters` wakes every parked request; each re-checks the
    /// counter and only one takes the freed lane.
    pub fn register_lane_wake(&self, wake: Arc<tokio::sync::Notify>) {
        *self.lane_wake.lock().unwrap() = Some(wake);
    }

    pub(super) fn notify_lane_wake(&self) {
        if let Some(wake) = self.lane_wake.lock().unwrap().as_ref() {
            wake.notify_waiters();
        }
    }

    async fn publish_lane_released(&self) {
        let _ = self
            .nats
            .publish(LANE_RELEASED_SUBJECT, bytes::Bytes::new())
            .await;
    }
}

impl Store {
    // ── fleet-wide lane counters ─────────────────────────────────────────
    /// A fresh unique holder id for one lane acquisition. Counter values keep
    /// one entry per holder instead of one per process: a release (including a
    /// compensating release after an ambiguous timeout) can then remove exactly
    /// the lane it took and never another live request's lane of the same
    /// instance.
    pub(crate) fn new_lane_holder(&self) -> String {
        static LANE_HOLDER_SEQ: AtomicU64 = AtomicU64::new(1);
        format!(
            "{}|{}",
            self.instance,
            LANE_HOLDER_SEQ.fetch_add(1, Ordering::Relaxed)
        )
    }

    /// Take one lane of a fleet-wide counter under the unique `holder` id;
    /// `false` means the cap is full. The update is a KV compare-and-swap, so
    /// two balancers cannot both slip a lane in over the cap. A crashed
    /// balancer's holders are released by the sweeper via the instance prefix.
    pub async fn acquire_lane(
        &self,
        subject: &str,
        pool: &str,
        cap: u32,
        holder: &str,
    ) -> anyhow::Result<bool> {
        let key = lane_counter_key(subject, pool);
        for _ in 0..LANE_CAS_ATTEMPTS {
            let entry = self
                .lanes_bucket()
                .await?
                .entry(&key)
                .await
                .context("lane: read counter")?;
            let (mut counter, revision) = match entry.filter(|entry| {
                matches!(entry.operation, async_nats::jetstream::kv::Operation::Put)
            }) {
                Some(entry) => (
                    serde_json::from_slice::<LaneCounter>(&entry.value)
                        .context("lane: parse counter")?,
                    Some(entry.revision),
                ),
                None => (LaneCounter::new(subject, pool), None),
            };
            let total: u32 = counter.counts.values().copied().sum();
            if total >= cap {
                return Ok(false);
            }
            counter.subject = subject.to_string();
            counter.pool = pool.to_string();
            counter.updated = unix_seconds();
            counter.counts.insert(holder.to_string(), 1);
            let value = bytes::Bytes::from(serde_json::to_vec(&counter)?);
            let result: anyhow::Result<()> = match revision {
                Some(revision) => self
                    .lanes_bucket()
                    .await?
                    .update(&key, value, revision)
                    .await
                    .map(|_| ())
                    .map_err(|err| anyhow!("{err}")),
                None => self
                    .lanes_bucket()
                    .await?
                    .create(&key, value)
                    .await
                    .map(|_| ())
                    .map_err(|err| anyhow!("{err}")),
            };
            match result {
                Ok(()) => return Ok(true),
                Err(err) => {
                    if cas_conflict(&format!("{err:#}")) {
                        tokio::task::yield_now().await;
                        continue;
                    }
                    return Err(err).context("lane: update counter");
                }
            }
        }
        Err(anyhow!("lane counter {key} stays contended"))
    }

    /// Give one lane back (CAS removal of the exact `holder` entry). Releasing
    /// an unknown holder — e.g. compensation for an acquire that never
    /// committed — is a no-op.
    pub async fn release_lane(
        &self,
        subject: &str,
        pool: &str,
        holder: &str,
    ) -> anyhow::Result<()> {
        let key = lane_counter_key(subject, pool);
        for _ in 0..LANE_CAS_ATTEMPTS {
            let Some(entry) = self
                .lanes_bucket()
                .await?
                .entry(&key)
                .await
                .context("lane release: read")?
            else {
                return Ok(());
            };
            if !matches!(entry.operation, async_nats::jetstream::kv::Operation::Put) {
                return Ok(());
            }
            let mut counter: LaneCounter =
                serde_json::from_slice(&entry.value).context("lane release: parse")?;
            if counter.counts.remove(holder).is_none() {
                return Ok(());
            }
            counter.updated = unix_seconds();
            let value = bytes::Bytes::from(serde_json::to_vec(&counter)?);
            match self
                .lanes_bucket()
                .await?
                .update(&key, value, entry.revision)
                .await
            {
                Ok(_) => {
                    self.publish_lane_released().await;
                    return Ok(());
                }
                Err(err) if cas_conflict(&format!("{err:#}")) => {
                    tokio::task::yield_now().await;
                    continue;
                }
                Err(err) => return Err(anyhow!("{err}")).context("lane release: update"),
            }
        }
        Err(anyhow!("lane counter {key} stays contended on release"))
    }

    /// Enqueue a release from `ModelLaneSlot::drop`, which cannot await.
    pub fn queue_lane_release(&self, subject: &str, pool: &str, holder: &str) {
        if let Ok(mut queue) = self.lane_releases.lock() {
            queue.push((subject.to_string(), pool.to_string(), holder.to_string()));
        }
        self.lane_release_notify.notify_one();
    }

    /// The release worker: drains the queue, retrying failed writes, so a lane
    /// is given back as soon as the store accepts it.
    pub(super) async fn lane_release_loop(self: Arc<Self>) {
        loop {
            let batch = self
                .lane_releases
                .lock()
                .map(|mut queue| std::mem::take(&mut *queue))
                .unwrap_or_default();
            if !batch.is_empty() {
                let mut failed = Vec::new();
                for (subject, pool, holder) in batch {
                    if let Err(err) = self.release_lane(&subject, &pool, &holder).await {
                        eprintln!(
                            "[balancer] store: lane release {subject}/{pool} failed: {err:#}"
                        );
                        failed.push((subject, pool, holder));
                    }
                }
                if !failed.is_empty() {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    if let Ok(mut queue) = self.lane_releases.lock() {
                        queue.extend(failed);
                    }
                    continue;
                }
            }
            self.lane_release_notify.notified().await;
        }
    }

    pub(super) async fn heartbeat_lane_instance(&self) -> anyhow::Result<()> {
        let key = lane_heartbeat_key(&self.instance);
        let value = serde_json::to_vec(&serde_json::json!({
            "instance": self.instance,
            "node": node_id(&self.section),
            "ts": unix_seconds(),
        }))?;
        self.lanes_bucket()
            .await?
            .put(key, bytes::Bytes::from(value))
            .await
            .context("lane heartbeat")?;
        Ok(())
    }

    pub(super) async fn lane_heartbeat_loop(self: Arc<Self>) {
        let mut last_error: Option<std::time::Instant> = None;
        loop {
            // Heartbeat before the first sleep: an instance that takes lanes
            // immediately after boot must already have an hb key, else a crash
            // before the first tick leaves unowned counters no sweeper claims.
            match self.heartbeat_lane_instance().await {
                Ok(()) => last_error = None,
                Err(err) => {
                    let due = last_error
                        .map(|at| at.elapsed() > Duration::from_secs(60))
                        .unwrap_or(true);
                    if due {
                        eprintln!("[balancer] store: lane heartbeat failed: {err:#}");
                        last_error = Some(std::time::Instant::now());
                    }
                }
            }
            tokio::time::sleep(LANE_HEARTBEAT_EVERY).await;
        }
    }

    pub(super) async fn lane_sweep_loop(self: Arc<Self>) {
        let mut last_prune = std::time::Instant::now();
        loop {
            tokio::time::sleep(LANE_SWEEP_EVERY).await;
            if let Err(err) = self.sweep_dead_instances().await {
                eprintln!("[balancer] store: lane sweep failed: {err:#}");
            }
            // Idle counters (an anonymous IP that stopped asking) would
            // otherwise sit in the bucket forever. The CAS delete is safe: an
            // acquire that read the old revision fails and recreates the key.
            if last_prune.elapsed() > Duration::from_secs(600) {
                if let Err(err) = self.prune_empty_lanes().await {
                    eprintln!("[balancer] store: lane prune failed: {err:#}");
                }
                last_prune = std::time::Instant::now();
            }
        }
    }

    async fn prune_empty_lanes(&self) -> anyhow::Result<()> {
        let now = unix_seconds();
        let mut keys = self
            .lanes_bucket()
            .await?
            .keys()
            .await
            .context("lane prune: list")?;
        while let Some(key) = keys.next().await {
            let key = key.context("lane prune: key")?;
            if !key.starts_with(LANE_KEY_PREFIX) {
                continue;
            }
            let Some(entry) = self.lanes_bucket().await?.entry(&key).await? else {
                continue;
            };
            if !matches!(entry.operation, async_nats::jetstream::kv::Operation::Put) {
                continue;
            }
            let Ok(counter) = serde_json::from_slice::<LaneCounter>(&entry.value) else {
                continue;
            };
            if !counter.counts.is_empty() || now.saturating_sub(counter.updated) < 3600 {
                continue;
            }
            let _ = self
                .lanes_bucket()
                .await?
                .delete_expect_revision(&key, Some(entry.revision))
                .await;
        }
        Ok(())
    }

    /// Subtract the lanes of every process whose heartbeat is stale. Instance
    /// ids are per process, so a restarted balancer is a new instance and its
    /// previous life is cleaned exactly once.
    async fn sweep_dead_instances(&self) -> anyhow::Result<()> {
        let now = unix_seconds();
        let mut stale: Vec<(String, String)> = Vec::new();
        let mut keys = self
            .lanes_bucket()
            .await?
            .keys()
            .await
            .context("lane sweep: list")?;
        while let Some(key) = keys.next().await {
            let key = key.context("lane sweep: key")?;
            if !key.starts_with(LANE_HB_PREFIX) {
                continue;
            }
            let Some(entry) = self.lanes_bucket().await?.entry(&key).await? else {
                continue;
            };
            if !matches!(entry.operation, async_nats::jetstream::kv::Operation::Put) {
                continue;
            }
            let Ok(heartbeat) = serde_json::from_slice::<LaneHeartbeat>(&entry.value) else {
                continue;
            };
            if now.saturating_sub(heartbeat.ts) > LANE_DEAD_INSTANCE_S {
                stale.push((key, heartbeat.instance));
            }
        }
        if stale.is_empty() {
            return Ok(());
        }
        for (heartbeat_key, instance) in stale {
            // Re-read right before removing: a partitioned node whose
            // heartbeat resumed while we scanned must not lose its live lanes.
            let still_stale = {
                let timestamp = unix_seconds();
                match self.lanes_bucket().await?.entry(&heartbeat_key).await? {
                    Some(entry)
                        if matches!(
                            entry.operation,
                            async_nats::jetstream::kv::Operation::Put
                        ) =>
                    {
                        serde_json::from_slice::<LaneHeartbeat>(&entry.value)
                            .map(|heartbeat| {
                                heartbeat.instance == instance
                                    && timestamp.saturating_sub(heartbeat.ts)
                                        > LANE_DEAD_INSTANCE_S
                            })
                            .unwrap_or(false)
                    }
                    _ => false,
                }
            };
            if !still_stale {
                continue;
            }
            self.remove_instance_lanes(&instance).await?;
            let _ = self.lanes_bucket().await?.delete(&heartbeat_key).await;
            eprintln!("[balancer] store: released the lanes of dead instance {instance}");
        }
        // Lanes just became available: wake parked requests on every node.
        self.publish_lane_released().await;
        Ok(())
    }

    async fn remove_instance_lanes(&self, instance: &str) -> anyhow::Result<()> {
        let mut keys = self
            .lanes_bucket()
            .await?
            .keys()
            .await
            .context("lane sweep: list counters")?;
        while let Some(key) = keys.next().await {
            let key = key.context("lane sweep: counter key")?;
            if !key.starts_with(LANE_KEY_PREFIX) {
                continue;
            }
            for _ in 0..LANE_CAS_ATTEMPTS {
                let Some(entry) = self.lanes_bucket().await?.entry(&key).await? else {
                    break;
                };
                if !matches!(entry.operation, async_nats::jetstream::kv::Operation::Put) {
                    break;
                }
                let Ok(mut counter) = serde_json::from_slice::<LaneCounter>(&entry.value) else {
                    break;
                };
                // New counters key each lane by `<instance>|<seq>`; legacy
                // entries (from an older binary) are keyed by the instance id.
                let prefix = format!("{instance}|");
                let before = counter.counts.len();
                counter
                    .counts
                    .retain(|holder, _| holder != instance && !holder.starts_with(&prefix));
                if counter.counts.len() == before {
                    break;
                }
                counter.updated = unix_seconds();
                let value = bytes::Bytes::from(serde_json::to_vec(&counter)?);
                match self
                    .lanes_bucket()
                    .await?
                    .update(&key, value, entry.revision)
                    .await
                {
                    Ok(revision) => {
                        if counter.counts.is_empty() {
                            let _ = self
                                .lanes_bucket()
                                .await?
                                .delete_expect_revision(&key, Some(revision))
                                .await;
                        }
                        break;
                    }
                    Err(err) if cas_conflict(&format!("{err:#}")) => {
                        tokio::task::yield_now().await;
                        continue;
                    }
                    Err(err) => return Err(anyhow!("{err}")).context("lane sweep: update"),
                }
            }
        }
        Ok(())
    }

    /// Fleet-wide live lanes: subject (`u:user`, `t:token`, `a:ip`) → pool →
    /// the sum over every instance.
    pub async fn lane_usage(&self) -> anyhow::Result<BTreeMap<String, BTreeMap<String, u32>>> {
        let mut usage: BTreeMap<String, BTreeMap<String, u32>> = BTreeMap::new();
        let mut keys = self
            .lanes_bucket()
            .await?
            .keys()
            .await
            .context("lane usage: list")?;
        while let Some(key) = keys.next().await {
            let key = key.context("lane usage: key")?;
            if !key.starts_with(LANE_KEY_PREFIX) {
                continue;
            }
            let Some(entry) = self.lanes_bucket().await?.entry(&key).await? else {
                continue;
            };
            if !matches!(entry.operation, async_nats::jetstream::kv::Operation::Put) {
                continue;
            }
            let Ok(counter) = serde_json::from_slice::<LaneCounter>(&entry.value) else {
                continue;
            };
            let total: u32 = counter.counts.values().copied().sum();
            if total == 0 {
                continue;
            }
            usage
                .entry(counter.subject)
                .or_default()
                .insert(counter.pool, total);
        }
        Ok(usage)
    }
}

fn lane_counter_key(subject: &str, pool: &str) -> String {
    format!(
        "{LANE_KEY_PREFIX}{}",
        sha256_hex(format!("{subject}|{pool}").as_bytes())
    )
}

fn lane_heartbeat_key(instance: &str) -> String {
    format!("{LANE_HB_PREFIX}{}", sha256_hex(instance.as_bytes()))
}

/// JetStream reports a lost CAS race as "wrong last sequence" (code 10071) or
/// "key already exists" for a concurrent create.
pub(super) fn cas_conflict(text: &str) -> bool {
    let text = text.to_ascii_lowercase();
    text.contains("wrong last sequence")
        || text.contains("wronglastsequence")
        || text.contains("10071")
        || text.contains("already exists")
        || text.contains("key exists")
        || text.contains("conflict")
        // Covers the wording variants across nats-server versions — but only
        // the full phrases: bare "sequence"/"revision" appear in unrelated
        // JetStream errors and turned every such error into 64 retry rounds.
        || text.contains("wrong last sequence")
        || text.contains("wrong last revision")
}
