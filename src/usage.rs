//! Token usage counters, their publication to the store and the usage API.

use super::*;

/// Records a finished request against its token for quota accounting. One
/// counter per window; the publisher ships the absolute totals to the store.
/// The optional `rollup` writes the same request into the statistics ledger
/// (hour and day buckets per model) — see [`RollupSink`].
#[derive(Clone)]
pub(crate) struct UsageSink {
    pub(crate) map: Arc<StdRwLock<HashMap<String, store::Usage>>>,
    pub(crate) token: String,
    pub(crate) day: String,
    pub(crate) month: String,
    pub(crate) rollup: Option<RollupSink>,
}

/// Local key separator for rollup rows: token, bucket and model name joined by
/// a character no id or model name ever contains.
pub(crate) const ROLLUP_SEP: char = '\u{1f}';

/// Second local separator: the booked user appended to the row key, so a token
/// reassigned mid-day/hour books new requests to a separate row instead of
/// merging into the first owner's row. An absent user is an empty suffix.
pub(crate) const ROLLUP_USER_SEP: char = '\u{1e}';

/// The local row key (`token SEP bucket SEP model USR user`). Built here (and
/// parsed back by `split_rollup_key_full`) so every producer agrees.
pub(crate) fn rollup_local_key(
    token: &str,
    bucket: &str,
    model: &str,
    user: Option<&str>,
) -> String {
    format!(
        "{token}{ROLLUP_SEP}{bucket}{ROLLUP_SEP}{model}{ROLLUP_USER_SEP}{}",
        user.unwrap_or("")
    )
}

/// One node's in-memory copy of its time-bucket rollups. `map` holds
/// `token SEP bucket SEP model -> Rollup`; `dirty` names the rows touched
/// since the last publish so the publisher ships only changes, not the whole
/// ledger, every tick. The store key is derived on publish
/// (`rollup.<node>.<token>.<bucket>.<model-slug>`).
#[derive(Clone)]
pub(crate) struct RollupSink {
    pub(crate) map: Arc<StdRwLock<HashMap<String, store::Rollup>>>,
    pub(crate) dirty: Arc<StdRwLock<HashSet<String>>>,
    pub(crate) token: String,
    /// The bucket this request falls into and the user its token had, both
    /// taken when the request started. A stream that crosses midnight is then
    /// billed like it was counted: the quota windows in [`UsageSink`] are
    /// fixed the same way, so statistics and quotas cannot disagree.
    pub(crate) hour: String,
    pub(crate) day: String,
    pub(crate) user: Option<String>,
}

impl UsageSink {
    pub(crate) fn record(
        &self,
        prompt: u64,
        completion: u64,
        cached: u64,
        reasoning: u64,
        model: Option<&str>,
    ) {
        if prompt == 0 && completion == 0 {
            return;
        }
        {
            let mut map = self.map.write().unwrap();
            for window in [&self.day, &self.month] {
                map.entry(format!("{}.{}", self.token, window))
                    .or_default()
                    .add(prompt, completion, cached, reasoning);
            }
        }
        if let Some(rollup) = &self.rollup {
            let model = model.unwrap_or("").to_string();
            let mut map = rollup.map.write().unwrap();
            let mut dirty = rollup.dirty.write().unwrap();
            for bucket in [rollup.hour.as_str(), rollup.day.as_str()] {
                let key = rollup_local_key(&rollup.token, bucket, &model, rollup.user.as_deref());
                let entry = map.entry(key.clone()).or_default();
                entry.usage.add(prompt, completion, cached, reasoning);
                if entry.model.is_empty() {
                    entry.model = model.clone();
                }
                entry.user = rollup.user.clone();
                dirty.insert(key);
            }
        }
    }
}

/// UTC day (`2026-11-18`) and month (`2026-11`) without a date dependency.
pub(crate) fn utc_day() -> String {
    let (year, month, day) = utc_ymd();
    format!("{year:04}-{month:02}-{day:02}")
}

pub(crate) fn utc_month() -> String {
    let (year, month, _) = utc_ymd();
    format!("{year:04}-{month:02}")
}

/// UTC hour bucket (`2026-12-28T03`) — the fine grain of the statistics ledger.
pub(crate) fn utc_hour() -> String {
    let seconds = epoch_seconds();
    let (year, month, day) = civil_from_days(seconds.div_euclid(86_400));
    format!("{year:04}-{month:02}-{day:02}T{:02}", seconds / 3_600 % 24)
}

/// Hour bucket `hours` before now — lexicographically comparable to `utc_hour`.
pub(crate) fn utc_hour_at(hours_ago: u64) -> String {
    let seconds = epoch_seconds() - (hours_ago as i64) * 3_600;
    let (year, month, day) = civil_from_days(seconds.div_euclid(86_400));
    format!("{year:04}-{month:02}-{day:02}T{:02}", seconds / 3_600 % 24)
}

/// Day bucket `days` before now — lexicographically comparable to `utc_day`.
pub(crate) fn utc_day_at(days_ago: u64) -> String {
    let seconds = epoch_seconds() - (days_ago as i64) * 86_400;
    let (year, month, day) = civil_from_days(seconds.div_euclid(86_400));
    format!("{year:04}-{month:02}-{day:02}")
}

fn epoch_seconds() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// `HH:MM` UTC, for a human-friendly `last_used` stamp.
pub(crate) fn utc_clock() -> String {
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
pub(crate) fn civil_from_days(days: i64) -> (i64, u32, u32) {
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

impl Balancer {
    /// Fleet-wide usage of one token in a window: other nodes' published keys
    /// plus this node's live counter (which the publisher will ship as this
    /// node's absolute total).
    pub(crate) fn token_usage(&self, token: &str, window: &str) -> u64 {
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
}

impl Balancer {
    /// Load this node's own published counters into memory at startup: the
    /// publisher sends absolute totals, so starting from zero after a restart
    /// would both lose today's spend and shrink the fleet total.
    pub(crate) fn seed_usage_from_snapshot(&self, snapshot: &store::Snapshot) {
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
            // Tie-break on requests: equal token totals with a different
            // parts/requests split must not keep the (usually thinner) local
            // row and then shrink the store on the next absolute publish.
            if (usage.tokens(), usage.requests) > (entry.tokens(), entry.requests) {
                *entry = *usage;
            }
        }
    }

    /// The same seeding for the statistics ledger: the publisher ships rollup
    /// rows as absolute per-node totals, so a restart must not let a
    /// from-zero in-memory ledger overwrite the store's bigger day/hour row.
    /// Local keys rebuild the model from the row's display name; publishing
    /// re-slugs it to the very key it was read from.
    pub(crate) fn seed_rollups_from_snapshot(&self, snapshot: &store::Snapshot) {
        let node = self.store_node_id();
        if node.is_empty() {
            return;
        }
        let prefix = store::rollup_prefix_for_node(&node);
        let mut local = self.rollup_local.write().unwrap_or_else(|p| p.into_inner());
        let mut dirty = self.rollup_dirty.write().unwrap_or_else(|p| p.into_inner());
        for (key, row) in &snapshot.rollup {
            if !key.starts_with(&prefix) {
                continue;
            }
            let Some((_, token, bucket, _)) = store::parse_rollup_key(key) else {
                continue;
            };
            let local_key = rollup_local_key(token, bucket, &row.model, row.user.as_deref());
            let entry = local.entry(local_key.clone()).or_default();
            if (row.usage.tokens(), row.usage.requests)
                > (entry.usage.tokens(), entry.usage.requests)
            {
                *entry = row.clone();
            }
            // Rows restored from the cache (or from an older store snapshot)
            // must be shipped back once the store returns; without this a
            // detached restart keeps them in memory but never publishes them
            // unless new traffic happens to touch the same bucket.
            dirty.insert(local_key);
        }
    }

    pub(crate) fn store_node_id(&self) -> String {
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
    pub(crate) fn spawn_usage_publisher(self: &Arc<Self>) {
        let Some(store) = self.store.clone() else {
            return;
        };
        let balancer = Arc::clone(self);
        tokio::spawn(async move {
            let mut tick = 0u64;
            // The last values that reached the store, so a tick with no new
            // traffic performs no KV writes.
            let mut shipped: HashMap<String, store::Usage> = HashMap::new();
            let mut last_freeze_error: Option<std::time::Instant> = None;
            loop {
                tokio::time::sleep(Duration::from_secs(5)).await;
                tick += 1;
                let node = store.status().node_id;
                let mut degraded = false;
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
                    if shipped.get(&format!("{token}.{window}")) == Some(&usage) {
                        continue;
                    }
                    if let Err(err) = store.put_usage(&node, &token, &window, &usage).await {
                        eprintln!("[balancer] store: usage publish failed: {err:#}");
                        degraded = true;
                        break;
                    }
                    shipped.insert(format!("{token}.{window}"), usage);
                }
                // Rollups (statistics ledger): publish only the rows touched
                // since the last tick. On failure the key — and everything the
                // loop never reached — goes back to `dirty`; the next tick
                // retries with absolute totals, so a store outage costs
                // freshness, never counted usage (the in-memory ledger keeps
                // accumulating).
                let dirty: HashSet<String> = {
                    let mut set = balancer.rollup_dirty.write().unwrap();
                    std::mem::take(&mut *set)
                };
                let mut pending = dirty.into_iter();
                while let Some(key) = pending.next() {
                    let Some((token, bucket, model, _)) = split_rollup_key_full(&key) else {
                        continue;
                    };
                    let rollup = match balancer.rollup_local.read().unwrap().get(&key) {
                        Some(rollup) => rollup.clone(),
                        None => continue,
                    };
                    if let Err(err) = store.put_rollup(&node, token, bucket, model, &rollup).await {
                        eprintln!("[balancer] store: rollup publish failed: {err:#}");
                        let mut set = balancer.rollup_dirty.write().unwrap();
                        set.insert(key);
                        set.extend(pending);
                        degraded = true;
                        break;
                    }
                    // Migrate pre-attribution rows: the current key carries the
                    // booked user; the old four-segment key is removed once the
                    // totals are safely under the new key.
                    let legacy = store::legacy_rollup_key(&node, token, bucket, model);
                    let current = store::rollup_key(
                        &node,
                        token,
                        bucket,
                        model,
                        rollup.user.as_deref(),
                    );
                    if legacy != current && store.snapshot().rollup.contains_key(&legacy) {
                        let _ = store.delete_rollup(&legacy).await;
                    }
                }
                // While the store cannot take writes, keep the on-disk cache
                // fresh with the live counters: a restart mid-outage must not
                // lose the consumption it accumulated.
                if degraded {
                    let usage = balancer.usage_local.read().unwrap().clone();
                    let rollups = balancer.rollup_local.read().unwrap().clone();
                    store.cache_local_accounting(&node, &usage, &rollups);
                } else {
                    // Freeze the previous month's billing terms right after the
                    // UTC boundary (and on the first tick after an upgrade), so
                    // later price/plan edits cannot rewrite a closed month.
                    if let Err(err) = crate::billing::freeze_closed_month(&store).await {
                        let due = last_freeze_error
                            .map(|at: std::time::Instant| at.elapsed() > Duration::from_secs(60))
                            .unwrap_or(true);
                        if due {
                            eprintln!("[balancer] store: billing freeze failed: {err:#}");
                            last_freeze_error = Some(std::time::Instant::now());
                        }
                    } else {
                        last_freeze_error = None;
                    }
                }
                // Retention sweep: half-hourly, so ledger size is bounded even
                // though the publish path only ever touches live buckets.
                // Skipped while the store rejects writes — every delete would
                // fail and one log line per stale key is pure noise; retention
                // is not urgent during an outage.
                if tick % 360 == 1 && !degraded {
                    prune_rollups(&balancer, &store, &node).await;
                    prune_usage_windows(&balancer, &store, &mut shipped).await;
                }
            }
        });
    }
}

/// Whether a legacy `usage.<node>.<token>.<window>` key is for a past window
/// (neither the current UTC day nor the current month). Only the live windows
/// feed quotas and the usage widget; history lives in the statistics ledger.
pub(crate) fn stale_usage_window(key: &str, day: &str, month: &str) -> bool {
    let Some(rest) = key.strip_prefix("usage.") else {
        return false;
    };
    let mut parts = rest.split('.');
    let (Some(_node), Some(_token), Some(window)) = (parts.next(), parts.next(), parts.next())
    else {
        return false;
    };
    if parts.next().is_some() {
        return false;
    }
    window != day && window != month
}

/// Drop legacy `usage.<node>.<token>.<window>` rows for windows past — for
/// EVERY node, so a decommissioned node's keys (mira, …) cannot sit in the
/// bucket forever. Only the current day/month windows feed quotas and the
/// usage widget, and the statistics ledger carries the history.
async fn prune_usage_windows(
    balancer: &Balancer,
    store: &store::Store,
    shipped: &mut HashMap<String, store::Usage>,
) {
    let (day, month) = (utc_day(), utc_month());
    let stale: Vec<String> = store
        .snapshot()
        .usage
        .keys()
        .filter(|key| stale_usage_window(key, &day, &month))
        .cloned()
        .collect();
    for key in stale {
        if let Err(err) = store.delete_usage(&key).await {
            eprintln!("[balancer] store: usage prune failed for {key}: {err:#}");
        }
    }
    let mut local = balancer.usage_local.write().unwrap();
    local.retain(|key, _| match key.split_once('.') {
        Some((_, window)) => window == day || window == month,
        None => true,
    });
    shipped.retain(|key, _| local.contains_key(key));
}

/// How long ledger rows live: hour buckets for two days, day buckets for
/// thirteen months. Hour detail answers "what is happening now"; long-range
/// statistics and billing read the day buckets.
pub(crate) const ROLLUP_RETAIN_HOURS: u64 = 48;
pub(crate) const ROLLUP_RETAIN_DAYS: u64 = 400;

/// Split a local rollup key (`token SEP bucket SEP model USR user`). Keys from
/// an older process without the user suffix remain valid (`user = None`);
/// `splitn(3)` on the first separator keeps a model containing the separator
/// intact, and `rsplit_once` takes the user suffix appended after the model.
pub(crate) fn split_rollup_key_full(
    key: &str,
) -> Option<(&str, &str, &str, Option<&str>)> {
    let (main, user) = match key.rsplit_once(ROLLUP_USER_SEP) {
        Some((main, user)) => (main, (!user.is_empty()).then_some(user)),
        None => (key, None),
    };
    let mut parts = main.splitn(3, ROLLUP_SEP);
    let (Some(token), Some(bucket), Some(model)) = (parts.next(), parts.next(), parts.next())
    else {
        return None;
    };
    Some((token, bucket, model, user))
}

/// Compatibility wrapper for callers that only need the identity triple.
pub(crate) fn split_rollup_key(key: &str) -> Option<(&str, &str, &str)> {
    split_rollup_key_full(key).map(|(token, bucket, model, _)| (token, bucket, model))
}

pub(crate) fn rollup_expired(bucket: &str, hour_cutoff: &str, day_cutoff: &str) -> bool {
    // ISO-8601 buckets compare lexicographically.
    if bucket.contains('T') {
        bucket < hour_cutoff
    } else {
        bucket < day_cutoff
    }
}

/// Drop this node's rollups past their retention from the store and from the
/// local ledger, so the ledger is bounded whether or not the store is up.
async fn prune_rollups(balancer: &Balancer, store: &store::Store, node: &str) {
    let hour_cutoff = utc_hour_at(ROLLUP_RETAIN_HOURS);
    let day_cutoff = utc_day_at(ROLLUP_RETAIN_DAYS);
    // Expired buckets are deleted for every node: a decommissioned node never
    // runs its own sweep, and a row whose bucket is past retention is dead
    // regardless of which node wrote it. (The local ledger below is only ours.)
    let _ = node;
    let stale: Vec<String> = store
        .snapshot()
        .rollup
        .keys()
        .filter_map(|key| {
            let (_, _, bucket, _) = store::parse_rollup_key(key)?;
            rollup_expired(bucket, &hour_cutoff, &day_cutoff).then(|| key.clone())
        })
        .collect();
    for key in stale {
        if let Err(err) = store.delete_rollup(&key).await {
            eprintln!("[balancer] store: rollup prune failed for {key}: {err:#}");
        }
    }
    let mut local = balancer.rollup_local.write().unwrap();
    local.retain(|key, _| match split_rollup_key_full(key) {
        Some((_, bucket, _, _)) => !rollup_expired(bucket, &hour_cutoff, &day_cutoff),
        None => false,
    });
}

/// Sum the fleet's `usage.<node>.<token>.<window>` keys per token. Pure so the
/// aggregation can be tested without a NATS client or an HTTP request.
#[allow(dead_code)]
pub(crate) fn usage_by_token(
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
pub(crate) fn usage_by_token_excluding(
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
pub(crate) struct UsageQuery {
    /// `today` (default) or `month`; both windows come from the store keys.
    #[serde(default)]
    window: Option<String>,
}

/// Token usage of the whole fleet for one window: what each user's key spent,
/// with prompts and completions apart. The store already holds one absolute
/// counter per node and token, so this is a sum, not a scan of the log.
pub(crate) async fn token_usage_api(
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
    let prompt = rows
        .iter()
        .filter_map(|r| r["prompt"].as_u64())
        .fold(0u64, u64::saturating_add);
    let completion = rows
        .iter()
        .filter_map(|r| r["completion"].as_u64())
        .fold(0u64, u64::saturating_add);
    let requests = rows
        .iter()
        .filter_map(|r| r["requests"].as_u64())
        .fold(0u64, u64::saturating_add);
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
