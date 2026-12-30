//! Fleet-wide model lanes: per-user/token caps and the CAS counters that enforce them.

use super::*;

/// Prune idle model-lane counters once the map reaches this many keys (the
/// anonymous per-IP keys have no other bound).
const MODEL_LANE_KEYS_MAX: usize = 4096;

impl Balancer {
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
        let token_cap = token.and_then(|t| t.model_lanes.as_ref()).and_then(lookup);
        if let Some(token) = token {
            if let Some(cap) = token_cap.filter(|cap| *cap > 0) {
                caps.push(LaneCap {
                    subject: format!("t:{}", token.id),
                    pool: pool.clone(),
                    cap,
                    source: "token",
                });
            }
        }
        // A `0` at the token level means unlimited and stops the fallback —
        // no user or fleet per-user cap applies to this token then (the
        // fleet total ceiling below stays independent, as documented).
        let chosen = if token_cap == Some(0) {
            None
        } else {
            match token {
                Some(_) => user_map
                    .as_ref()
                    .and_then(lookup)
                    .or_else(|| lookup(&hot.model_lanes))
                    .or(hot.model_lanes_default),
                None => lookup(&hot.model_lanes).or(hot.model_lanes_default),
            }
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
    pub(crate) async fn acquire_one_lane(&self, cap: &LaneCap) -> Option<ModelLaneSlot> {
        if let Some(store) = self.store.as_ref() {
            let holder = store.new_lane_holder();
            let outcome = tokio::time::timeout(
                Duration::from_millis(1500),
                store.acquire_lane(&cap.subject, &cap.pool, cap.cap, &holder),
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
                            holder,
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
                    self.compensate_lane(store, cap, &holder);
                    if self.hot().lane_store_policy == "closed" {
                        return None;
                    }
                }
                Err(_) => {
                    self.note_lane_store_error(&anyhow::anyhow!(
                        "the lane counter did not answer within 1.5 s"
                    ));
                    self.compensate_lane(store, cap, &holder);
                    if self.hot().lane_store_policy == "closed" {
                        return None;
                    }
                }
            }
        }
        self.acquire_local_lane(&cap.subject, &cap.pool, cap.cap)
    }

    /// A KV increment behind a failed acquire may still have committed (the
    /// answer was lost, not the write). Send a compensating release for this
    /// request's holder id: it is a no-op when nothing was committed and
    /// removes exactly this lane when it was, never another live request's.
    fn compensate_lane(&self, store: &Arc<store::Store>, cap: &LaneCap, holder: &str) {
        let store = Arc::clone(store);
        let subject = cap.subject.clone();
        let pool = cap.pool.clone();
        let holder = holder.to_string();
        tokio::spawn(async move {
            if let Err(err) = store.release_lane(&subject, &pool, &holder).await {
                eprintln!("[balancer] lane: compensating release failed: {err:#}");
            }
        });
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
    pub(crate) fn lane_store_degraded(&self) -> bool {
        self.lane_store_error_at
            .read()
            .unwrap()
            .map(|at| at.elapsed() < Duration::from_secs(60))
            .unwrap_or(false)
    }

    /// Every effective lane cap for this request, all-or-nothing. A busy cap
    /// reports what blocked and how much it allows; the caller parks the
    /// request in the proxy queue instead of dropping it.
    pub(crate) async fn try_acquire_model_lanes(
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
    pub(crate) fn lane_usage(&self) -> BTreeMap<String, BTreeMap<String, u32>> {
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
}

/// Where one held lane lives: the fleet counter in the store, or the local
/// counter when there is no store (file mode, NATS outage).
enum LaneSlotKind {
    Local(Arc<AtomicU32>),
    Fleet {
        store: Arc<store::Store>,
        subject: String,
        pool: String,
        holder: String,
    },
}

/// One held model lane. Unlike `TokenSlot` it is moved into the response body,
/// so a streaming answer keeps its lane until the last byte (or the client
/// disconnects) — otherwise every stream would free its lane at header time
/// and the cap would not hold.
pub(crate) struct ModelLaneSlot {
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
                holder,
            } => {
                // A Drop cannot await; the store's release worker drains the
                // queue and retries until NATS accepts the decrement.
                store.queue_lane_release(subject, pool, holder);
            }
        }
        self.freed.notify_one();
    }
}

/// One cap to enforce: who is capped, on which pool, how much, and which level
/// supplied it (for the message and the admin).
pub(crate) struct LaneCap {
    /// `u:<user>`, `t:<token>` or `a:<peer ip>`.
    pub(crate) subject: String,
    pub(crate) pool: String,
    pub(crate) cap: u32,
    pub(crate) source: &'static str,
}

/// Why a lane request could not be admitted right now.
#[derive(Debug)]
pub(crate) struct LaneBlock {
    pub(crate) cap: u32,
    pub(crate) source: &'static str,
    pub(crate) target: String,
}

/// The response body with its lane/token slots attached; the counters go back
/// when the body is fully sent or dropped.
pub(crate) struct LaneBody {
    pub(crate) inner: axum::body::BodyDataStream,
    pub(crate) _lanes: Vec<ModelLaneSlot>,
    pub(crate) _token: Option<ModelLaneSlot>,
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
