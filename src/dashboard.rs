//! Dashboard page, its API, static assets and the fleet-wide views.

use super::*;

#[derive(Debug, Default, Deserialize)]
pub(crate) struct DashboardQuery {
    /// `?full=1` keeps the telemetry history and conversation-cache block; the live page does not use them.
    #[serde(default)]
    full: Option<u8>,
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct DashboardAuthQuery {
    /// One-time page login: a valid token sets an HttpOnly cookie and redirects to /dashboard.
    #[serde(default)]
    pub(crate) token: Option<String>,
}

impl Balancer {
    /// Boards used to be fleet-wide (`dashboard.<name>`). They are per node now
    /// (`board.<node>.<name>`), so the first start after the upgrade copies the
    /// legacy layouts into this node's own namespace — every balancer gets an
    /// editable copy instead of sharing one.
    pub(crate) async fn migrate_boards(self: &Arc<Self>, store: &Arc<store::Store>) {
        let node = self.node_label();
        if node.is_empty() {
            return;
        }
        let snapshot = store.snapshot();
        let prefix = format!("{node}.");
        for (name, layout) in &snapshot.dashboards {
            if !snapshot.boards.contains_key(&format!("{prefix}{name}")) {
                if let Err(err) = store.put_board(&node, name, layout).await {
                    eprintln!("[balancer] store: board migration {name} failed: {err:#}");
                }
            }
        }
        if !snapshot.board_defaults.contains_key(&node) {
            let fallback = snapshot
                .settings
                .dashboard_default
                .clone()
                .filter(|name| !name.is_empty())
                .unwrap_or_else(|| "main".to_string());
            let _ = store.put_board_default(&node, &fallback).await;
        }
    }
}

/// The balancer's own Prometheus metrics. `/metrics` stays a passthrough to the
/// backends (existing scrapers depend on it), so this lives on its own path.
pub(crate) async fn prometheus_metrics(State(balancer): State<Arc<Balancer>>) -> Response {
    let health = balancer.health().await;
    let snapshots: Vec<(String, BackendState)> = {
        let states = balancer.states.read().await;
        balancer
            .backends()
            .iter()
            .filter_map(|b| states.get(&b.name).map(|s| (b.name.clone(), s.clone())))
            .collect()
    };
    let groups = balancer.model_groups(&snapshots);
    let mut out = String::with_capacity(4096);
    out.push_str("# HELP inference_balancer_up Backend reachable (1) or not (0).\n");
    out.push_str("# TYPE inference_balancer_up gauge\n");
    for (metric, key) in [
        ("inference_balancer_busy_slots", "busy"),
        ("inference_balancer_capacity_slots", "gate_slots"),
        ("inference_balancer_inflight", "inflight"),
        ("inference_balancer_draining", "draining"),
    ] {
        out.push_str(&format!(
            "# HELP {metric} Inference balancer {key} per node.\n# TYPE {metric} gauge\n"
        ));
    }
    for b in health
        .get("backends")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let name = b.get("name").and_then(Value::as_str).unwrap_or("?");
        out.push_str(&format!(
            "inference_balancer_up{{node=\"{name}\",kind=\"{}\"}} {}\n",
            b.get("kind").and_then(Value::as_str).unwrap_or(""),
            if b.get("up").and_then(Value::as_bool).unwrap_or(false) {
                1
            } else {
                0
            }
        ));
        for (metric, key) in [
            ("inference_balancer_busy_slots", "busy"),
            ("inference_balancer_capacity_slots", "gate_slots"),
            ("inference_balancer_inflight", "inflight"),
            ("inference_balancer_draining", "draining"),
        ] {
            let value = if key == "draining" {
                if balancer.draining(name) {
                    1.0
                } else {
                    0.0
                }
            } else {
                b.get(key).and_then(Value::as_f64).unwrap_or(0.0)
            };
            out.push_str(&format!("{metric}{{node=\"{name}\"}} {value}\n"));
        }
    }
    out.push_str("# HELP inference_balancer_queue_waiting Requests parked in the proxy queue.\n# TYPE inference_balancer_queue_waiting gauge\n");
    out.push_str(&format!(
        "inference_balancer_queue_waiting {}\n",
        balancer.queued_here.load(Ordering::Relaxed)
    ));
    out.push_str("# HELP inference_balancer_paused Global admissions pause (1 = paused).\n# TYPE inference_balancer_paused gauge\n");
    out.push_str(&format!(
        "inference_balancer_paused {}\n",
        if balancer.paused() { 1 } else { 0 }
    ));
    out.push_str("# HELP inference_balancer_sticky_conversations Pinned conversations.\n# TYPE inference_balancer_sticky_conversations gauge\n");
    out.push_str(&format!(
        "inference_balancer_sticky_conversations {}\n",
        balancer.sticky.read().await.len()
    ));
    out.push_str("# HELP inference_balancer_model_tps Decode tokens/s per model (2 s window).\n# TYPE inference_balancer_model_tps gauge\n");
    out.push_str("# HELP inference_balancer_model_busy_slots Busy slots per model.\n# TYPE inference_balancer_model_busy_slots gauge\n");
    out.push_str("# HELP inference_balancer_model_capacity_slots Capacity per model.\n# TYPE inference_balancer_model_capacity_slots gauge\n");
    for g in &groups {
        let label = g.get("label").and_then(Value::as_str).unwrap_or("?");
        let label = label.replace('\\', "\\\\").replace('"', "\\\"");
        out.push_str(&format!(
            "inference_balancer_model_tps{{model=\"{label}\"}} {:.1}\n",
            g.get("tps").and_then(Value::as_f64).unwrap_or(0.0)
        ));
        out.push_str(&format!(
            "inference_balancer_model_busy_slots{{model=\"{label}\"}} {}\n",
            g.get("busy").and_then(Value::as_u64).unwrap_or(0)
        ));
        out.push_str(&format!(
            "inference_balancer_model_capacity_slots{{model=\"{label}\"}} {}\n",
            g.get("capacity").and_then(Value::as_u64).unwrap_or(0)
        ));
    }
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        out,
    )
        .into_response()
}

pub(crate) async fn dashboard_page(
    State(balancer): State<Arc<Balancer>>,
    Query(auth): Query<DashboardAuthQuery>,
    headers: HeaderMap,
) -> Response {
    if let Some(expected) = balancer
        .cfg
        .dashboard_token
        .as_deref()
        .filter(|token| !token.is_empty())
    {
        if let Some(token) = auth.token.as_deref() {
            if token_matches(expected, token) {
                let cookie = format!(
                    "strata_dashboard={token}; Path=/; HttpOnly; SameSite=Strict; Max-Age=86400"
                );
                return Response::builder()
                    .status(StatusCode::SEE_OTHER)
                    .header(header::LOCATION, "/dashboard")
                    .header(header::SET_COOKIE, cookie)
                    .header(header::CACHE_CONTROL, "no-store")
                    .body(Body::empty())
                    .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
            }
        }
        if !dashboard_allowed(&balancer, &headers) {
            return (
                StatusCode::UNAUTHORIZED,
                "dashboard: add ?token=<dashboard_token> to the URL\n",
            )
                .into_response();
        }
    }
    (
        [(header::CACHE_CONTROL, "no-store")],
        Html(include_str!("dashboard.html")),
    )
        .into_response()
}

pub(crate) async fn dashboard_api(
    State(balancer): State<Arc<Balancer>>,
    Query(query): Query<DashboardQuery>,
    headers: HeaderMap,
) -> Response {
    if !dashboard_allowed(&balancer, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            axum::Json(json!({ "error": { "message": "unauthorized" } })),
        )
            .into_response();
    }
    let health = balancer.health().await;
    // Snapshot the cheap handles under the read lock, then build the (large) JSON after releasing
    // it: a 1 s dashboard poll must not hold up a poller that wants to write fresh metrics.
    // Config order, not HashMap order: model blocks and cards must not jump
    // around between two one-second polls.
    let snapshots: Vec<(String, BackendState)> = {
        let states = balancer.states.read().await;
        balancer
            .backends()
            .iter()
            .filter_map(|b| states.get(&b.name).map(|s| (b.name.clone(), s.clone())))
            .collect()
    };
    let models = balancer.model_groups(&snapshots);
    let mut engines = serde_json::Map::with_capacity(snapshots.len());
    for (name, state) in snapshots {
        let backend = balancer.backend(&name);
        let kind = backend.as_ref().map(|b| b.kind.clone()).unwrap_or_default();
        let label = backend
            .as_ref()
            .and_then(|b| b.label.clone())
            .or_else(|| state.model.clone());
        let enabled = balancer.enabled(&name);
        let gate_slots = if enabled { state.requested } else { 0 };
        let inflight = balancer.inflight(&name);
        let busy = state.busy_slots.max(inflight);
        let free = gate_slots.saturating_sub(busy.min(gate_slots));
        let mut metrics = state.detail.as_ref().clone();
        // The poller copies the proxy's live rows into the engine detail once
        // per poll interval; a request admitted a moment ago would be missing
        // for up to a second (its card showed "busy" with no stage). Read the
        // live store fresh: it is the same source the poller copied from.
        if let Some(live) = metrics.get_mut("live").and_then(Value::as_object_mut) {
            live.insert(
                "requests".to_string(),
                Value::Array(balancer.live_store.snapshot(&name)),
            );
        }
        if query.full.unwrap_or(0) == 0 {
            if let Some(object) = metrics.as_object_mut() {
                // The page does not use the telemetry history or the conversation-cache block; the
                // full payload stays available at /api/dashboard?full=1.
                object.remove("history");
                object.remove("conversation_cache");
            }
        }
        let draining = balancer.draining(&name);
        let unified_memory = backend.as_ref().and_then(|b| b.unified_memory);
        let up = state.up && enabled;
        engines.insert(
            name,
            json!({
                "kind": kind,
                "label": label,
                "up": up,
                "gate_slots": gate_slots,
                "engine_slots": state.requested,
                "engine_busy_slots": state.busy_slots,
                "free": free,
                "queued": state.queued,
                "waiting": state.waiting,
                "outside_slots": state.outside,
                "busy_slots": state.busy_slots,
                "busy": busy,
                "idle_slots": free,
                "serving": state.serving,
                "inflight": inflight,
                "requested": state.requested,
                "model": state.model,
                "models": state.models,
                "max_context": state.max_context,
                "kv_full": kv_full(&state),
                "engine": state.engine,
                "enabled": enabled,
                "draining": draining,
                "unified_memory": unified_memory,
                "error": state.error,
                "metrics": metrics,
            }),
        );
    }
    let recent: Vec<Value> = balancer
        .recent
        .lock()
        .map(|queue| queue.iter().cloned().collect())
        .unwrap_or_default();
    (
        [(header::CACHE_CONTROL, "no-store")],
        axum::Json(json!({
            "health": health,
            "engines": engines,
            "models": models,
            "recent": recent,
            "now": unix_now(),
        })),
    )
        .into_response()
}

// ── dashboard assets and saved layouts ─────────────────────────────────

/// Frontend assets embedded in the binary: `(URL name, file under src/)`.
/// A deploy carries the exact files it was built from and no CDN is contacted
/// at runtime. A new script or stylesheet is added here and nowhere else.
macro_rules! embedded_assets {
    ($(($name:literal, $file:literal)),* $(,)?) => {
        /// `(URL name, body)` of every embedded asset.
        const ASSETS: &[(&str, &str)] = &[
            $(($name, include_str!($file))),*
        ];

        /// The embedded asset served at `/static/<name>`, with its content type.
        pub(crate) fn asset(name: &str) -> Option<(&'static str, &'static str)> {
            ASSETS
                .iter()
                .find(|entry| entry.0 == name)
                .map(|(_, body)| (asset_content_type(name), *body))
        }

        /// Every asset name, for tests that must walk the whole set.
        #[cfg(test)]
        pub(crate) fn asset_names() -> Vec<&'static str> {
            ASSETS.iter().map(|entry| entry.0).collect()
        }

        /// The source path of every embedded asset, for the completeness test.
        #[cfg(test)]
        pub(crate) fn asset_files() -> Vec<&'static str> {
            vec![$($file),*]
        }
    };
}

embedded_assets! {
    ("gridstack.js", "static/gridstack-all.js"),
    ("gridstack.css", "static/gridstack.min.css"),
    // Shared frontend libraries (window.IBUI / window.IBCharts + ES exports).
    ("ui.js", "static/ui.js"),
    ("charts.js", "static/charts.js"),
    // Dashboard: the entry module is served as /static/dashboard.js (kept name,
    // the page loads it with type="module"); /static/:name is single-segment,
    // so every nested module file gets a flat URL name.
    ("dashboard.js", "static/dashboard/main.js"),
    ("dash-core.js", "static/dashboard/core.js"),
    ("dash-registry.js", "static/dashboard/registry.js"),
    ("dash-fleet.js", "static/dashboard/fleet.js"),
    ("dash-boards.js", "static/dashboard/boards.js"),
    ("dash-w-models.js", "static/dashboard/widgets/models.js"),
    ("dash-w-engines.js", "static/dashboard/widgets/engines.js"),
    ("dash-w-chart.js", "static/dashboard/widgets/chart.js"),
    ("dash-w-queue.js", "static/dashboard/widgets/queue.js"),
    ("dash-w-live.js", "static/dashboard/widgets/live.js"),
    ("dash-w-requests.js", "static/dashboard/widgets/requests.js"),
    ("dash-w-log.js", "static/dashboard/widgets/log.js"),
    ("dash-w-cloud.js", "static/dashboard/widgets/cloud.js"),
    ("dash-w-routing.js", "static/dashboard/widgets/routing.js"),
    ("dash-w-usage.js", "static/dashboard/widgets/usage.js"),
    // Admin: shell page + stylesheet + entry module + one module per tab.
    ("admin.css", "static/admin.css"),
    ("admin.js", "static/admin/main.js"),
    ("admin-core.js", "static/admin/core.js"),
    ("admin-tabs.js", "static/admin/tabs.js"),
    ("admin-nodes.js", "static/admin/nodes.js"),
    ("admin-settings.js", "static/admin/settings.js"),
    ("admin-users.js", "static/admin/users.js"),
    ("admin-stats.js", "static/admin/stats.js"),
    ("admin-pricing.js", "static/admin/pricing.js"),
    ("admin-diagnostics.js", "static/admin/diagnostics.js"),
    ("admin-help.js", "static/admin/help.js"),
}

/// By file extension; scripts are the default, so a name without one still
/// loads as JavaScript instead of being downloaded by the browser.
fn asset_content_type(name: &str) -> &'static str {
    match name.rsplit('.').next().unwrap_or("") {
        "css" => "text/css; charset=utf-8",
        "json" => "application/json; charset=utf-8",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "html" => "text/html; charset=utf-8",
        _ => "text/javascript; charset=utf-8",
    }
}

/// Assets are served `no-cache` with an `ETag` of their content: a browser keeps
/// a copy but revalidates it, so an upgrade shows the new dashboard immediately
/// instead of an hour-old script (the previous `max-age=3600` did exactly that).
pub(crate) async fn static_asset(
    axum::extract::Path(name): axum::extract::Path<String>,
    headers: HeaderMap,
) -> Response {
    let Some((content_type, body)) = asset(&name) else {
        return (StatusCode::NOT_FOUND, "unknown asset\n").into_response();
    };
    let etag = asset_etag(body);
    let fresh = headers
        .get(header::IF_NONE_MATCH)
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        == Some(etag.as_str());
    let mut response = if fresh {
        StatusCode::NOT_MODIFIED.into_response()
    } else {
        body.into_response()
    };
    let out = response.headers_mut();
    out.insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    out.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    if let Ok(value) = HeaderValue::from_str(&etag) {
        out.insert(header::ETAG, value);
    }
    response
}

pub(crate) fn asset_etag(body: &str) -> String {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    body.hash(&mut hasher);
    format!("\"{:016x}\"", hasher.finish())
}

/// Dashboard layouts are shared: they live in the store and any balancer's UI
/// sees the same set.
pub(crate) async fn dashboards_list(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
) -> Response {
    if !dashboard_allowed(&balancer, &headers) {
        return (
            StatusCode::UNAUTHORIZED,
            axum::Json(json!({"ok": false, "error": "unauthorized"})),
        )
            .into_response();
    }
    let Some(store) = balancer.store.as_ref() else {
        return axum::Json(json!({
            "ok": true, "store": false, "names": [], "default": "main",
            "message": "no shared store: layouts cannot be saved"
        }))
        .into_response();
    };
    let snapshot = store.snapshot();
    let node = balancer.node_label();
    let prefix = format!("{node}.");
    let mut names: Vec<String> = snapshot
        .boards
        .keys()
        .filter_map(|key| key.strip_prefix(&prefix).map(str::to_string))
        .collect();
    names.sort();
    let default = snapshot
        .board_defaults
        .get(&node)
        .cloned()
        .filter(|name| !name.is_empty())
        .or_else(|| names.first().cloned())
        .unwrap_or_else(|| "main".to_string());
    axum::Json(json!({
        "ok": true,
        "store": true,
        "node": node,
        "names": names,
        "default": default,
    }))
    .into_response()
}

pub(crate) async fn dashboard_get(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::extract::Path(name): axum::extract::Path<String>,
) -> Response {
    if !dashboard_allowed(&balancer, &headers) {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let node = balancer.node_label();
    let layout = balancer.store.as_ref().and_then(|store| {
        store
            .snapshot()
            .boards
            .get(&format!("{node}.{name}"))
            .cloned()
    });
    axum::Json(json!({"ok": true, "name": name, "layout": layout})).into_response()
}

pub(crate) async fn dashboard_put(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::extract::Path(name): axum::extract::Path<String>,
    axum::Json(mut layout): axum::Json<Value>,
) -> Response {
    if !dashboard_allowed(&balancer, &headers) {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let Some(store) = balancer.store.as_ref() else {
        return (
            StatusCode::CONFLICT,
            axum::Json(json!({"ok": false, "error": "no shared store: layouts cannot be saved"})),
        )
            .into_response();
    };
    if !layout.is_object() {
        return (
            StatusCode::BAD_REQUEST,
            axum::Json(json!({"ok": false, "error": "layout must be a JSON object"})),
        )
            .into_response();
    }
    if let Some(object) = layout.as_object_mut() {
        object.insert("name".to_string(), Value::String(name.clone()));
        object.insert(
            "updated_by".to_string(),
            Value::String(balancer.node_label()),
        );
        object.insert("updated_at".to_string(), json!(unix_now()));
    }
    let node = balancer.node_label();
    match store.put_board(&node, &name, &layout).await {
        Ok(_) => axum::Json(json!({"ok": true, "name": name})).into_response(),
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(json!({"ok": false, "error": format!("store: {err:#}")})),
        )
            .into_response(),
    }
}

pub(crate) async fn dashboard_delete(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::extract::Path(name): axum::extract::Path<String>,
) -> Response {
    if !dashboard_allowed(&balancer, &headers) {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let Some(store) = balancer.store.as_ref() else {
        return (
            StatusCode::CONFLICT,
            axum::Json(json!({"ok": false, "error": "no shared store"})),
        )
            .into_response();
    };
    let node = balancer.node_label();
    match store.delete_board(&node, &name).await {
        Ok(()) => axum::Json(json!({"ok": true})).into_response(),
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(json!({"ok": false, "error": format!("store: {err:#}")})),
        )
            .into_response(),
    }
}

#[derive(Deserialize)]
pub(crate) struct DefaultDashboardBody {
    name: String,
}

/// Which dashboard opens first on THIS balancer (boards are per node).
pub(crate) async fn dashboard_set_default(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::Json(body): axum::Json<DefaultDashboardBody>,
) -> Response {
    if !dashboard_allowed(&balancer, &headers) {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let Some(store) = balancer.store.as_ref() else {
        return (
            StatusCode::CONFLICT,
            axum::Json(json!({"ok": false, "error": "no shared store"})),
        )
            .into_response();
    };
    let node = balancer.node_label();
    match store.put_board_default(&node, &body.name).await {
        Ok(_) => axum::Json(json!({"ok": true, "default": body.name})).into_response(),
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(json!({"ok": false, "error": format!("store: {err:#}")})),
        )
            .into_response(),
    }
}

/// One compact row per backend: exactly the numbers the dashboard draws, so the
/// fleet view does not ship whole telemetry documents between nodes.
async fn engine_rows(balancer: &Arc<Balancer>) -> Vec<Value> {
    let states = balancer.states.read().await;
    let mut out = Vec::new();
    for backend in balancer.backends() {
        let state = states.get(&backend.name).cloned().unwrap_or_default();
        let detail = state.detail.as_ref();
        let part = |key: &str| detail.get(key).cloned().unwrap_or(Value::Null);
        let live = part("live");
        let hw = part("hardware");
        let vllm = part("vllm");
        let gpus = hw
            .get("gpus")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        let gpu0 = gpus.first().cloned().unwrap_or(Value::Null);
        // Linux sidecars report cpu in percent, the Mac reports a 0..1 load.
        let cpu = hw.get("cpu").and_then(Value::as_f64).or_else(|| {
            hw.get("load")
                .and_then(|load| load.get("load1_norm"))
                .and_then(Value::as_f64)
                .map(|norm| norm * 100.0)
        });
        // The Mac sidecar reports GiB under memory/swap, Linux ones report bytes.
        const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
        let gib_to_bytes = |value: Option<&Value>| -> Option<u64> {
            value
                .and_then(Value::as_f64)
                .filter(|gib| *gib > 0.0)
                .map(|gib| (gib * GIB) as u64)
        };
        let memory = hw.get("memory");
        let swap = hw.get("swap");
        let ram_used = hw
            .get("ram_used")
            .and_then(Value::as_u64)
            .or_else(|| gib_to_bytes(memory.and_then(|m| m.get("used_gib"))));
        let ram_total = hw
            .get("ram_total")
            .and_then(Value::as_u64)
            .or_else(|| gib_to_bytes(memory.and_then(|m| m.get("total_gib"))));
        let swap_used = hw
            .get("swap_used")
            .and_then(Value::as_u64)
            .or_else(|| gib_to_bytes(swap.and_then(|m| m.get("used_gib"))));
        let swap_total = hw
            .get("swap_total")
            .and_then(Value::as_u64)
            .or_else(|| gib_to_bytes(swap.and_then(|m| m.get("total_gib"))));
        let gpu_util = hw
            .get("gpu_util")
            .and_then(Value::as_f64)
            .or_else(|| gpu0.get("util").and_then(Value::as_f64));
        let gpu_temp = hw
            .get("gpu_temp")
            .and_then(Value::as_f64)
            .or_else(|| gpu0.get("temp").and_then(Value::as_f64));
        let gpu_power = hw
            .get("gpu_power")
            .and_then(Value::as_f64)
            .or_else(|| gpu0.get("power").and_then(Value::as_f64));
        let gpu_mem_used = hw
            .get("gpu_mem_used")
            .and_then(Value::as_u64)
            .or_else(|| gpu0.get("mem_used").and_then(Value::as_u64));
        let gpu_mem_total = hw
            .get("gpu_mem_total")
            .and_then(Value::as_u64)
            .or_else(|| gpu0.get("mem_total").and_then(Value::as_u64));
        // Fresh proxy rows, not the poll-old copy in the detail: the fleet card
        // derives its stage from these when the engine reports none (MTPLX).
        let live_rows = balancer.live_store.snapshot(&backend.name);
        let requests: Vec<Value> = live_rows
            .iter()
            .map(|r| {
                json!({
                    // The id keeps a request's colour stable across the
                    // queue, the live list and the routing lanes.
                    "request_id": r.get("request_id"),
                    "user": r.get("user"),
                    "ip": r.get("ip"),
                    "state": r.get("state"),
                    "tok_s": r.get("tok_s"),
                    "prompt_tokens": r.get("prompt_tokens"),
                    "generated": r.get("generated"),
                    "elapsed_s": r.get("elapsed_s"),
                    "model": r.get("model"),
                })
            })
            .collect();
        let cache_queries = vllm
            .get("prefix_cache_queries")
            .and_then(Value::as_f64)
            .unwrap_or(0.0);
        let cache_hits = vllm
            .get("prefix_cache_hits")
            .and_then(Value::as_f64)
            .unwrap_or(0.0);
        let cache_share = (cache_queries > 0.0).then(|| cache_hits / cache_queries);
        // Strata 0.1.70 reports a null aggregate while a prefill resets its
        // window, but the decoding slots still publish their rates. The local
        // dashboard already falls back to the slot sum; the fleet row must give
        // the same number, or the same engine reads 60 tok/s locally and a
        // loader in the fleet view.
        let tok_s = live
            .get("tok_s")
            .and_then(Value::as_f64)
            .filter(|value| *value > 0.0)
            .or_else(|| {
                live.get("slots")
                    .and_then(Value::as_array)
                    .map(|slots| {
                        slots
                            .iter()
                            .filter_map(|slot| slot.get("tok_s").and_then(Value::as_f64))
                            .sum::<f64>()
                    })
                    .filter(|value| *value > 0.0)
            });
        let enabled = balancer.enabled(&backend.name);
        let inflight = balancer.inflight(&backend.name);
        let busy = state.busy_slots.max(inflight);
        out.push(json!({
            "node": balancer.node_label(),
            "name": backend.name,
            "kind": backend.kind,
            "label": backend.label,
            "model": state.model,
            "up": state.up && enabled,
            "enabled": enabled,
            "draining": balancer.draining(&backend.name),
            "busy": busy,
            "gate_slots": if enabled { state.requested } else { 0 },
            "queued": state.queued,
            "waiting": state.waiting,
            "tok_s": tok_s,
            "stage": live.get("state"),
            "kv": vllm.get("kv_cache_usage"),
            "cache": cache_share,
            "cpu": cpu,
            "ram_used": ram_used,
            "ram_total": ram_total,
            "swap_used": swap_used,
            "swap_total": swap_total,
            "gpu_util": gpu_util,
            "gpu_temp": gpu_temp,
            "gpu_power": gpu_power,
            "gpu_mem_used": gpu_mem_used,
            "gpu_mem_total": gpu_mem_total,
            "load1": hw.get("load").and_then(|l| l.get("load1")),
            "live": requests,
            // In-flight rows the engine reported but this balancer never
            // proxied (a peer balancer's traffic, or a direct call).
            "engine_only": live.get("engine_only"),
            "error": state.error,
        }));
    }
    out
}

/// LM Studio's model catalog, so LM-Studio-native clients work against the
/// balancer. Their health check asks for models whose `state` is `loaded`.
pub(crate) async fn lmstudio_models(State(balancer): State<Arc<Balancer>>) -> Response {
    let models = balancer.served_models().await;
    let data: Vec<Value> = models
        .into_iter()
        .map(|id| {
            json!({
                "id": id,
                "object": "model",
                "type": "llm",
                "publisher": "inference-balancer",
                "arch": "unknown",
                "compatibility_type": "gguf",
                "quantization": "unknown",
                "state": "loaded",
            })
        })
        .collect();
    axum::Json(json!({"object": "list", "data": data})).into_response()
}

#[derive(Deserialize)]
pub(crate) struct FleetEnginesQuery {
    /// `?local=1` returns this node only. The fan-out uses it so a peer that
    /// happens to be ourselves in the shared roster cannot recurse.
    #[serde(default)]
    local: Option<u8>,
}

/// The fleet's engines: this node plus every peer that answers in time. Used by
/// the dashboard's fleet-wide engine and routing widgets.
pub(crate) async fn fleet_engines(
    State(balancer): State<Arc<Balancer>>,
    Query(query): Query<FleetEnginesQuery>,
    headers: HeaderMap,
) -> Response {
    if !dashboard_allowed(&balancer, &headers) {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let local = engine_rows(&balancer).await;
    if query.local.unwrap_or(0) == 1 {
        return axum::Json(json!({"ok": true, "node": balancer.node_label(), "engines": local}))
            .into_response();
    }
    let peers = balancer
        .peers
        .read()
        .unwrap_or_else(|p| p.into_inner())
        .clone();
    let auth = headers.get(header::AUTHORIZATION).cloned();
    // The browser authenticates with the dashboard cookie, not a bearer token:
    // a peer that requires `dashboard_token` would answer 401 without it.
    let cookie = headers.get(header::COOKIE).cloned();
    let fetches = peers.into_iter().map(|url| {
        let client = balancer.client.clone();
        let auth = auth.clone();
        let cookie = cookie.clone();
        async move {
            let mut request = client
                .get(format!("{url}/api/fleet/engines?local=1"))
                .timeout(Duration::from_millis(1500));
            if let Some(value) = auth {
                request = request.header(header::AUTHORIZATION, value);
            }
            if let Some(value) = cookie {
                request = request.header(header::COOKIE, value);
            }
            match request.send().await {
                Ok(response) => match response.json::<Value>().await {
                    Ok(payload) => payload,
                    Err(err) => {
                        json!({"node": url, "url": url, "ok": false, "error": err.to_string()})
                    }
                },
                Err(err) => json!({"node": url, "url": url, "ok": false, "error": err.to_string()}),
            }
        }
    });
    let me = balancer.node_label();
    let remote: Vec<Value> = futures_util::future::join_all(fetches)
        .await
        .into_iter()
        .filter(|row| row.get("node").and_then(Value::as_str) != Some(me.as_str()))
        .collect();
    axum::Json(json!({
        "ok": true,
        "node": me,
        "engines": local,
        "peers": remote,
    }))
    .into_response()
}

/// Per-balancer queue depth: the local node plus every peer whose /health is
/// fresh. The queue widget's "all" mode highlights the local row.
pub(crate) async fn fleet_queue(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
) -> Response {
    if !dashboard_allowed(&balancer, &headers) {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let health = balancer.health().await;
    // The queue view lists requests, not just their count: ask every peer for
    // its own waiting/running rows with a short budget (the widget polls fast).
    let peers_urls = balancer
        .peers
        .read()
        .unwrap_or_else(|p| p.into_inner())
        .clone();
    let auth = headers.get(header::AUTHORIZATION).cloned();
    let cookie = headers.get(header::COOKIE).cloned();
    let me = balancer.node_label();
    let fetches = peers_urls.into_iter().map(|url| {
        let client = balancer.client.clone();
        let auth = auth.clone();
        let cookie = cookie.clone();
        let me = me.clone();
        async move {
            let mut request = client
                .get(format!("{url}/api/live"))
                .timeout(Duration::from_millis(1500));
            if let Some(value) = auth {
                request = request.header(header::AUTHORIZATION, value);
            }
            if let Some(value) = cookie {
                request = request.header(header::COOKIE, value);
            }
            let live = match request.send().await {
                Ok(response) => response.json::<Value>().await.ok(),
                Err(_) => None,
            };
            // A peer answering with our own node name is this balancer itself.
            match live {
                Some(payload) => {
                    let node = payload.get("node").and_then(Value::as_str).unwrap_or("");
                    if node.is_empty() || node == me {
                        None
                    } else {
                        Some(payload)
                    }
                }
                None => None,
            }
        }
    });
    let peer_live: Vec<Value> = futures_util::future::join_all(fetches)
        .await
        .into_iter()
        .flatten()
        .collect();
    let mut peers = balancer.peer_queue_snapshot();
    for peer in peers.iter_mut() {
        let node = peer.get("node").and_then(Value::as_str).unwrap_or("");
        if let Some(live) = peer_live
            .iter()
            .find(|l| l.get("node").and_then(Value::as_str) == Some(node))
        {
            if let Some(obj) = peer.as_object_mut() {
                obj.insert("live".to_string(), live.clone());
            }
        }
    }
    axum::Json(json!({
        "ok": true,
        "self": {
            "node": balancer.node_label(),
            "queue_waiting": health.get("queue_waiting").cloned().unwrap_or(Value::from(0)),
            "backends": health.get("backends").cloned().unwrap_or(Value::Null),
            "live": balancer.live_snapshot(),
        },
        "peers": peers,
    }))
    .into_response()
}

/// This balancer's current requests: the queue (who waits, how long) and the
/// live ones (who is served, on which engine). The queue widget lists them and
/// the routing board colours lanes by the same `request_id`.
pub(crate) async fn live_requests_api(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
) -> Response {
    if !dashboard_allowed(&balancer, &headers) {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let mut body = balancer.live_snapshot();
    if let Some(obj) = body.as_object_mut() {
        obj.insert("ok".to_string(), Value::Bool(true));
    }
    axum::Json(body).into_response()
}

#[derive(Deserialize)]
pub(crate) struct RecentQuery {
    #[serde(default)]
    limit: Option<usize>,
}

/// The local request log (already carries identity and proxy telemetry).
pub(crate) async fn recent_list(
    State(balancer): State<Arc<Balancer>>,
    Query(query): Query<RecentQuery>,
    headers: HeaderMap,
) -> Response {
    // The request log carries client IPs, user names and token hints: the same
    // gate as /api/dashboard and /api/live, not an open door.
    if !dashboard_allowed(&balancer, &headers) {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let limit = query.limit.unwrap_or(50).clamp(1, 200);
    let entries: Vec<Value> = balancer
        .recent
        .lock()
        .map(|queue| queue.iter().take(limit).cloned().collect())
        .unwrap_or_default();
    axum::Json(json!({"ok": true, "node": balancer.node_label(), "recent": entries}))
        .into_response()
}

/// Request history from every balancer that answers `/api/recent` in time.
/// The widget's "all" mode merges these and marks the local rows.
pub(crate) async fn fleet_requests(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
) -> Response {
    if !dashboard_allowed(&balancer, &headers) {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let local: Vec<Value> = balancer
        .recent
        .lock()
        .map(|queue| queue.iter().take(50).cloned().collect())
        .unwrap_or_default();
    let peers = balancer
        .peers
        .read()
        .unwrap_or_else(|p| p.into_inner())
        .clone();
    let auth = headers.get(header::AUTHORIZATION).cloned();
    let cookie = headers.get(header::COOKIE).cloned();
    let fetches = peers.into_iter().map(|url| {
        let client = balancer.client.clone();
        let auth = auth.clone();
        let cookie = cookie.clone();
        async move {
            let mut request = client
                .get(format!("{url}/api/recent?limit=50"))
                .timeout(Duration::from_millis(1500));
            if let Some(value) = auth {
                request = request.header(header::AUTHORIZATION, value);
            }
            if let Some(value) = cookie {
                request = request.header(header::COOKIE, value);
            }
            match request.send().await {
                Ok(response) => match response.json::<Value>().await {
                    Ok(payload) => payload,
                    Err(err) => json!({"ok": false, "url": url, "error": err.to_string()}),
                },
                Err(err) => json!({"ok": false, "url": url, "error": err.to_string()}),
            }
        }
    });
    let peer_rows: Vec<Value> = futures_util::future::join_all(fetches).await;
    // The roster is shared, so our own address is in it: a peer answering with
    // our node name is this very balancer, not a remote one.
    let me = balancer.node_label();
    let peers: Vec<Value> = peer_rows
        .into_iter()
        .filter(|row| {
            let node = row.get("node").and_then(Value::as_str).unwrap_or("");
            node.is_empty() || node != me
        })
        .collect();
    axum::Json(json!({
        "ok": true,
        "self": {"node": me, "recent": local},
        "peers": peers,
        "now": unix_now(),
    }))
    .into_response()
}

// ── HTTP ────────────────────────────────────────────────────────────────
pub(crate) async fn health_handler(State(balancer): State<Arc<Balancer>>) -> Response {
    let health = balancer.health().await;
    let code = if health.get("ok").and_then(Value::as_bool).unwrap_or(false) {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (code, axum::Json(health)).into_response()
}
