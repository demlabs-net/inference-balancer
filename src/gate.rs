//! The slot gate, the wait queue and the fleet-wide model lanes.

use super::*;

const MAX_STICKY: usize = 4096;

// A per-run id must not key stickiness: it changes every turn and would send
// each turn to a different engine. Only conversation-scoped headers qualify.
pub(crate) const STICKY_HEADERS: [&str; 3] = ["x-conversation-id", "x-session-id", "x-thread-id"];

pub(crate) struct InflightGuard {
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

pub(crate) struct GuardedStream {
    pub(crate) inner: ByteStream,
    pub(crate) _inflight: Option<InflightGuard>,
    pub(crate) _log: LogGuard,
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

impl Balancer {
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
    pub(crate) async fn reserve_for(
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
                // A fleet where every live node is in retry cooldown is not
                // a dead fleet: waiting until the cooldown lifts does help.
                // Only bail out when nothing could become usable.
                let Some(until) = self.cooldown_release().await else {
                    return None; // whole fleet down: waiting cannot help
                };
                if Instant::now() >= deadline {
                    return None;
                }
                let nap = until
                    .saturating_duration_since(Instant::now())
                    .min(poll.saturating_mul(8));
                let _ = timeout(nap, self.slot_freed.notified()).await;
                continue;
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

    /// When the earliest retry cooldown (`down_until` set after a transient
    /// failure, the node itself still `up`) expires, if any usable node is
    /// only waiting out that penalty. The queue loops use this to sleep
    /// instead of giving up on a fleet that is alive but punished.
    pub(crate) async fn cooldown_release(&self) -> Option<Instant> {
        let states = self.states.read().await;
        let down = self.down_until.read().await;
        let now = Instant::now();
        let mut soonest: Option<Instant> = None;
        for (name, s) in states.iter() {
            if !s.up || !self.enabled(name) || self.draining(name) {
                continue;
            }
            if let Some(until) = down.get(name.as_str()).filter(|until| **until > now) {
                soonest = Some(soonest.map_or(*until, |best| best.min(*until)));
            }
        }
        soonest
    }

    pub(crate) async fn usable_count(&self) -> usize {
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
    pub(crate) async fn model_served(&self, model: &str) -> bool {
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
    pub(crate) async fn served_models(&self) -> Vec<String> {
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
    pub(crate) async fn any_vision_backend(&self) -> bool {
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
    pub(crate) fn up_via_peer(&self, locally_up: bool, name: &str) -> bool {
        if locally_up {
            return false;
        }
        self.peer_backend(name).is_some_and(|pb| pb.up)
    }

    /// The peer-reported busy count, when the local view is down and a peer
    /// still sees the node alive.
    pub(crate) fn via_peer_busy(&self, locally_up: bool, name: &str) -> Option<u32> {
        if !self.up_via_peer(locally_up, name) {
            return None;
        }
        self.peer_backend(name).map(|pb| pb.busy)
    }

    /// True when at least one backend is up but none can hold the prompt.
    /// Such a request can never be served by waiting: answer 413 at once
    /// instead of parking it in the queue until the timeout. (After the
    /// 512K→256K cut a 300K dialogue is exactly this case.)
    pub(crate) async fn no_backend_fits(&self, est_tokens: u32) -> bool {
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
    pub(crate) async fn try_reserve(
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
    pub(crate) async fn try_reserve_for(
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
    pub(crate) async fn try_reserve_for_with(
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
        let rule_limit =
            |states: &HashMap<String, BackendState>, name: &str, rule: &ContextSlotRule| -> u32 {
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
            let long = match self.long_inflight_counter(&name) {
                Some(long) => long,
                None => {
                    // The general slot is already ours; a missing long
                    // counter must not leak it for the process lifetime.
                    counter.fetch_sub(1, Ordering::SeqCst);
                    return None;
                }
            };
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
}

/// Keep the request's slots until the response body finishes. Responses with
/// no slots are returned untouched, so the normal path pays nothing.
pub(crate) fn hold_request_slots(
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
pub(crate) async fn reserve_with_queue_with(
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
pub(crate) struct Admission {
    pub(crate) backend: String,
    pub(crate) guard: InflightGuard,
    pub(crate) lanes: Vec<ModelLaneSlot>,
}

/// Why a parked request gave up.
#[derive(Debug)]
pub(crate) enum WaitReason {
    Lanes(LaneBlock),
    Queue,
}

/// The full admission path: wait for a model lane and for a backend slot in
/// one queue. A lane cap is backpressure, not a rejection: a request over the
/// cap parks here until a lane frees (or the queue timeout expires), exactly
/// like a request waiting for an engine slot. The two waits share one
/// deadline; the request is visible in the dashboard's queue either way.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn admit_with_lanes(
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
            // Cooldown is not an outage: park until the earliest penalty
            // expires instead of failing the request (the single-node case
            // after one 5xx storm used to 502 instantly).
            match balancer.cooldown_release().await {
                Some(until) if Instant::now() < deadline => {
                    let nap = until
                        .saturating_duration_since(Instant::now())
                        .min(poll.saturating_mul(8));
                    let _ = timeout(nap, balancer.slot_freed.notified()).await;
                    continue;
                }
                _ => return Err(WaitReason::Queue),
            }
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
