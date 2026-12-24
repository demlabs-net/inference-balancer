//! Token usage counters, their publication to the store and the usage API.

use super::*;

/// Records a finished request against its token for quota accounting. One
/// counter per window; the publisher ships the absolute totals to the store.
#[derive(Clone)]
pub(crate) struct UsageSink {
    pub(crate) map: Arc<StdRwLock<HashMap<String, store::Usage>>>,
    pub(crate) token: String,
    pub(crate) day: String,
    pub(crate) month: String,
}

impl UsageSink {
    pub(crate) fn record(&self, prompt: u64, completion: u64) {
        if prompt == 0 && completion == 0 {
            return;
        }
        let mut map = self.map.write().unwrap();
        for window in [&self.day, &self.month] {
            map.entry(format!("{}.{}", self.token, window))
                .or_default()
                .add(prompt, completion);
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
            if usage.tokens() > entry.tokens() {
                *entry = *usage;
            }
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
            loop {
                tokio::time::sleep(Duration::from_secs(5)).await;
                let node = store.status().node_id;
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
                    if let Err(err) = store.put_usage(&node, &token, &window, &usage).await {
                        eprintln!("[balancer] store: usage publish failed: {err:#}");
                        break;
                    }
                }
            }
        });
    }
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
    let prompt: u64 = rows.iter().filter_map(|r| r["prompt"].as_u64()).sum();
    let completion: u64 = rows.iter().filter_map(|r| r["completion"].as_u64()).sum();
    let requests: u64 = rows.iter().filter_map(|r| r["requests"].as_u64()).sum();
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
