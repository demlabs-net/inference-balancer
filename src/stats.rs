//! Fleet usage statistics built on the ledger v2 rollups: the same numbers the
//! quota counters track, but split per model and time bucket and with the
//! cached/reasoning parts of a request visible — the base for the statistics
//! tab and for billing.

use super::*;
use serde::Serialize;

/// One aggregated statistics row. Dimensions dropped by `group_by` come back
/// empty, so the frontend can group by whatever it was asked for.
#[derive(Debug, Default, Clone, Serialize, PartialEq, Eq)]
pub(crate) struct StatRow {
    pub bucket: String,
    pub user: String,
    pub token: String,
    pub hint: String,
    pub model: String,
    pub node: String,
    pub requests: u64,
    pub prompt: u64,
    pub completion: u64,
    pub cached: u64,
    pub reasoning: u64,
}

impl StatRow {
    fn add(&mut self, usage: &store::Usage) {
        self.requests = self.requests.saturating_add(usage.requests);
        self.prompt = self.prompt.saturating_add(usage.prompt);
        self.completion = self.completion.saturating_add(usage.completion);
        self.cached = self.cached.saturating_add(usage.cached);
        self.reasoning = self.reasoning.saturating_add(usage.reasoning);
    }

    fn tokens(&self) -> u64 {
        self.prompt.saturating_add(self.completion)
    }
}

#[derive(Deserialize)]
pub(crate) struct StatsQuery {
    /// How far back to look: `24h`, `3d`, `7d` (default), `31d`, `365d`.
    #[serde(default)]
    window: Option<String>,
    /// `hour` (last two days only) or `day` (default).
    #[serde(default)]
    granularity: Option<String>,
    /// Comma-separated dimensions: any of `bucket,user,token,model,node`.
    /// Everything not listed is aggregated away. Default: `bucket,token`.
    #[serde(default)]
    group_by: Option<String>,
    /// Exact-match filters.
    #[serde(default)]
    user: Option<String>,
    #[serde(default)]
    token: Option<String>,
    #[serde(default)]
    model: Option<String>,
    /// `csv` serves plain rows for spreadsheets instead of JSON.
    #[serde(default)]
    format: Option<String>,
}

/// The dimensions a query groups by, normalized.
pub(crate) fn wanted_dimensions(group_by: Option<&str>) -> HashSet<String> {
    const ALLOWED: [&str; 5] = ["bucket", "user", "token", "model", "node"];
    let requested: Vec<String> = match group_by {
        None => vec!["bucket".to_string(), "token".to_string()],
        Some(list) => list
            .split(',')
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty())
            .collect(),
    };
    requested
        .into_iter()
        .filter(|d| ALLOWED.contains(&d.as_str()))
        .collect()
}

/// Parse a window like `7d`/`24h` into (hours_back, days_back). Anything
/// unparsable falls back to 7 days.
pub(crate) fn window_bounds(window: Option<&str>) -> (u64, u64) {
    let raw = window.unwrap_or("7d").trim().to_ascii_lowercase();
    let (number, unit) = raw.split_at(raw.find(|c: char| !c.is_ascii_digit()).unwrap_or(raw.len()));
    let unit = unit.trim();
    let Ok(n) = number.parse::<u64>() else {
        return (0, 7);
    };
    match unit {
        // Ten years of buckets is far past any retention; clamping here keeps
        // a hand-typed `window=9999999999999d` from overflowing the UTC math.
        "h" | "hour" | "hours" => (n.min(24 * 3650), 0),
        "d" | "day" | "days" => (0, n.min(3650)),
        _ => (0, 7),
    }
}

/// Collect and aggregate the fleet's rollup rows. Pure so the aggregation can
/// be tested without NATS: `published` is the store snapshot's ledger (rows of
/// every node) and `own` this node's live un-published rows; `own_node` marks
/// which published rows `own` already replaces (absolute totals, same rule as
/// the quota counters). Exactly one granularity is summed — mixing hour and
/// day rows would count every request twice.
pub(crate) struct LedgerFilter {
    /// `true` = hour buckets, `false` = day buckets (one granularity only).
    pub(crate) hourly: bool,
    /// Window `[from, to)`; empty `to` means open-ended.
    pub(crate) from: String,
    pub(crate) to: String,
    /// Dimensions to keep; others are aggregated away.
    pub(crate) dims: HashSet<String>,
    /// Exact-match filters (`model` matches by substring).
    pub(crate) user: Option<String>,
    pub(crate) token: Option<String>,
    pub(crate) model: Option<String>,
}

pub(crate) fn collect_stat_rows(
    snapshot: &store::Snapshot,
    own: &HashMap<String, store::Rollup>,
    own_node: &str,
    filter: &LedgerFilter,
) -> Vec<StatRow> {
    let LedgerFilter {
        hourly,
        from,
        to,
        dims,
        user,
        token,
        model,
    } = filter;
    let (by_user, by_token, by_model) = (user, token, model);
    let mut rows: HashMap<(String, String, String, String, String), StatRow> = HashMap::new();

    let mut consider = |bucket: String,
                        token: String,
                        model: String,
                        node: String,
                        row_user: Option<String>,
                        usage: &store::Usage| {
        let info = snapshot.tokens.get(&token);
        // The user recorded on the row at accounting time wins: a token
        // deleted or moved to another user must not rewrite closed periods.
        // Rows written before the field existed fall back to the snapshot.
        let user = row_user
            .or_else(|| info.and_then(|t| t.user.clone()))
            .unwrap_or_default();
        let hint = info.map(|t| t.hint.clone()).unwrap_or_default();
        if by_user.as_deref().is_some_and(|want| want != user)
            || by_token.as_deref().is_some_and(|want| want != token)
            || by_model
                .as_deref()
                .is_some_and(|want| !model.contains(want))
        {
            return;
        }
        let key = (
            if dims.contains("bucket") {
                bucket.clone()
            } else {
                String::new()
            },
            if dims.contains("user") {
                user
            } else {
                String::new()
            },
            if dims.contains("token") {
                token
            } else {
                String::new()
            },
            if dims.contains("model") {
                model
            } else {
                String::new()
            },
            if dims.contains("node") {
                node
            } else {
                String::new()
            },
        );
        let (b, u, t, m, n) = key.clone();
        let row = rows.entry(key).or_insert_with(|| StatRow {
            bucket: b,
            user: u,
            token: t,
            hint: if dims.contains("token") {
                hint
            } else {
                String::new()
            },
            model: m,
            node: n,
            ..Default::default()
        });
        row.add(usage);
    };

    // Other nodes: their published rows. This node's published rows are stale
    // by the publish interval, and `own` below carries the live truth.
    // parse_rollup_key returns the node's key slug, so compare slugs.
    let own_node_key = store::entity_key("", own_node);
    for (key, row) in &snapshot.rollup {
        let Some((node, token, bucket, _)) = store::parse_rollup_key(key) else {
            continue;
        };
        if node == own_node_key || bucket.contains('T') != *hourly || !in_window(bucket, from, to) {
            continue;
        }
        consider(
            bucket.to_string(),
            token.to_string(),
            row.model.clone(),
            node.to_string(),
            row.user.clone(),
            &row.usage,
        );
    }
    // This node: the live local ledger, keyed `token SEP bucket SEP model`.
    for (key, row) in own {
        let Some((token, bucket, model)) = split_rollup_key(key) else {
            continue;
        };
        if bucket.contains('T') != *hourly || !in_window(bucket, from, to) {
            continue;
        }
        consider(
            bucket.to_string(),
            token.to_string(),
            model.to_string(),
            own_node.to_string(),
            row.user.clone(),
            &row.usage,
        );
    }

    let mut rows: Vec<StatRow> = rows.into_values().filter(|r| r.requests > 0).collect();
    rows.sort_by(|a, b| {
        b.bucket
            .cmp(&a.bucket)
            .then(b.tokens().cmp(&a.tokens()))
            .then_with(|| a.token.cmp(&b.token))
    });
    rows
}

/// `[from_bucket, to_bucket)`; an empty `to_bucket` means "no upper bound".
fn in_window(bucket: &str, from_bucket: &str, to_bucket: &str) -> bool {
    bucket >= from_bucket && (to_bucket.is_empty() || bucket < to_bucket)
}

pub(crate) async fn stats_api(
    State(balancer): State<Arc<Balancer>>,
    Query(query): Query<StatsQuery>,
    headers: HeaderMap,
) -> Response {
    // The admin Statistics tab calls this with the admin session cookie, and
    // the dashboard with its configured token — either principal is fine.
    if !balancer.admin_or_dashboard_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let Some(store) = balancer.store.as_ref() else {
        return axum::Json(json!({
            "ok": true, "store": false, "rows": [],
            "message": "no shared store: statistics need the fleet bucket"
        }))
        .into_response();
    };
    let (hours, days) = window_bounds(query.window.as_deref());
    // Hour buckets only live 48 h, so a `24h` window reads hour rows and a
    // `7d` window day rows; an explicit `granularity` wins over the window.
    let hourly = match query.granularity.as_deref() {
        Some("hour") => true,
        Some("day") => false,
        _ => hours > 0 && days == 0,
    };
    // An explicit `hour` with a multi-day window still cannot reach past the
    // hour-bucket retention — clamp instead of silently serving 24 h.
    // Windows are relative to now, so a 24h window covers the current hour
    // plus the previous 23 (not the boundary hour from yesterday), and a 7d
    // window covers today plus the previous 6 days.
    let (from, to) = if hourly {
        let span = if hours > 0 {
            hours
        } else {
            days.max(1).saturating_mul(24)
        };
        (
            utc_hour_at(span.clamp(1, ROLLUP_RETAIN_HOURS).saturating_sub(1)),
            String::new(),
        )
    } else {
        let day_span = if days > 0 {
            days
        } else if hours > 0 {
            hours.div_ceil(24).max(1)
        } else {
            7
        };
        (utc_day_at(day_span.saturating_sub(1)), String::new())
    };
    let dims = wanted_dimensions(query.group_by.as_deref());
    let own = balancer
        .rollup_local
        .read()
        .unwrap_or_else(|p| p.into_inner())
        .clone();
    let snapshot = store.snapshot();
    let node = balancer.store_node_id();
    let filter = LedgerFilter {
        hourly,
        from,
        to,
        dims,
        user: query.user,
        token: query.token,
        model: query.model,
    };
    let rows = collect_stat_rows(&snapshot, &own, &node, &filter);

    let total: StatRow = rows.iter().fold(StatRow::default(), |mut acc, r| {
        acc.add(&store::Usage {
            prompt: r.prompt,
            completion: r.completion,
            requests: r.requests,
            cached: r.cached,
            reasoning: r.reasoning,
        });
        acc
    });

    if query.format.as_deref() == Some("csv") {
        let mut out = String::from(
            "bucket,user,token,hint,model,node,requests,prompt,completion,cached,reasoning\n",
        );
        for r in &rows {
            out.push_str(&format!(
                "{},{},{},{},{},{},{},{},{},{},{}\n",
                csv_cell(&r.bucket),
                csv_cell(&r.user),
                csv_cell(&r.token),
                csv_cell(&r.hint),
                csv_cell(&r.model),
                csv_cell(&r.node),
                r.requests,
                r.prompt,
                r.completion,
                r.cached,
                r.reasoning
            ));
        }
        return (
            [(axum::http::header::CONTENT_TYPE, "text/csv; charset=utf-8")],
            out,
        )
            .into_response();
    }

    let rows: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "bucket": r.bucket, "user": r.user, "token": r.token, "hint": r.hint,
                "model": r.model, "node": r.node,
                "requests": r.requests, "prompt": r.prompt, "completion": r.completion,
                "cached": r.cached, "reasoning": r.reasoning, "tokens": r.tokens(),
            })
        })
        .collect();
    axum::Json(json!({
        "ok": true,
        "store": true,
        "granularity": if hourly { "hour" } else { "day" },
        "window": query.window.unwrap_or_else(|| "7d".to_string()),
        "rows": rows,
        "total": {
            "requests": total.requests, "prompt": total.prompt,
            "completion": total.completion, "cached": total.cached,
            "reasoning": total.reasoning, "tokens": total.tokens(),
        },
        "now": unix_now(),
    }))
    .into_response()
}

/// Quote a CSV cell when it contains separators and neutralize spreadsheet
/// formula prefixes (`=`, `+`, `-`, `@`) on text fields.
pub(crate) fn csv_cell(value: &str) -> String {
    let guarded = if matches!(value.chars().next(), Some('=' | '+' | '-' | '@')) {
        format!("'{value}")
    } else {
        value.to_string()
    };
    if guarded.contains(',')
        || guarded.contains('"')
        || guarded.contains('\n')
        || guarded.contains('\r')
        || guarded.contains('\t')
    {
        format!("\"{}\"", guarded.replace('"', "\"\""))
    } else {
        guarded
    }
}
