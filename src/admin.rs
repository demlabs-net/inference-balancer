//! Admin page and API: nodes, settings, users, tokens, runtime controls.

use super::*;

/// Open a node's own UI/API through the balancer (admin session required).
/// Works for network nodes and for local Unix-socket nodes, whose socket is
/// not otherwise reachable from a browser.
pub(crate) async fn node_proxy(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::extract::Path(params): axum::extract::Path<HashMap<String, String>>,
    req: Request,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let Some(name) = params.get("name").cloned() else {
        return (StatusCode::BAD_REQUEST, "missing node name").into_response();
    };
    // A trailing slash arrives as "/" (or empty); collapsing it keeps the
    // upstream path at "/" instead of "//".
    let tail = params
        .get("path")
        .map(|p| p.trim_start_matches('/'))
        .unwrap_or("");
    let path = if tail.is_empty() {
        "/".to_string()
    } else {
        format!("/{tail}")
    };
    let (parts, body) = req.into_parts();
    let body = match axum::body::to_bytes(body, MAX_BODY_BYTES).await {
        Ok(bytes) => bytes,
        Err(err) => return (StatusCode::PAYLOAD_TOO_LARGE, format!("body: {err}")).into_response(),
    };
    match forward_inner(&balancer, &name, &parts, &body, &path).await {
        Ok(response) => relay(
            response,
            &name,
            &path,
            Instant::now(),
            None,
            Arc::clone(&balancer.recent),
            None,
            None,
            None,
            &RequestContext::default(),
        ),
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            axum::Json(json!({"error": {"message": format!("node {name}: {err}")}})),
        )
            .into_response(),
    }
}

/// Let the HTTP response flush, then exit: the unit runs with Restart=always,
/// so systemd comes back with the new config in a few seconds.
fn schedule_restart() {
    tokio::spawn(async {
        tokio::time::sleep(Duration::from_millis(700)).await;
        std::process::exit(0);
    });
}

pub(crate) async fn admin_page(
    State(balancer): State<Arc<Balancer>>,
    Query(auth): Query<DashboardAuthQuery>,
    headers: HeaderMap,
) -> Response {
    // Same token/cookie flow as the dashboard.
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
                    .header(header::LOCATION, "/admin")
                    .header(header::SET_COOKIE, cookie)
                    .header(header::CACHE_CONTROL, "no-store")
                    .body(Body::empty())
                    .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
            }
        }
    }
    if !balancer.admin_authorized(&headers).await {
        return (
            [(header::CACHE_CONTROL, "no-store")],
            Html(include_str!("login.html")),
        )
            .into_response();
    }
    (
        [(header::CACHE_CONTROL, "no-store")],
        Html(include_str!("admin.html")),
    )
        .into_response()
}

#[derive(Deserialize)]
pub(crate) struct LoginBody {
    password: String,
}

/// Password-only admin login: no username, a strict HttpOnly session cookie.
pub(crate) async fn admin_login(
    State(balancer): State<Arc<Balancer>>,
    axum::Json(body): axum::Json<LoginBody>,
) -> Response {
    let Some(expected) = balancer
        .cfg
        .admin_password
        .as_deref()
        .filter(|password| !password.is_empty())
    else {
        return axum::Json(json!({"ok": true, "message": "no admin password configured"}))
            .into_response();
    };
    if !token_matches(expected, &body.password) {
        balancer.audit("login_failed", json!({"reason": "wrong password"}));
        // Blunt brute-force brake; the endpoint is not rate-limited otherwise.
        tokio::time::sleep(Duration::from_millis(700)).await;
        return (
            StatusCode::UNAUTHORIZED,
            axum::Json(json!({"ok": false, "error": "wrong password"})),
        )
            .into_response();
    }
    let sid = new_session_id(expected);
    {
        let mut sessions = balancer.admin_sessions.write().await;
        let now = Instant::now();
        sessions.retain(|_, at| now.duration_since(*at) <= ADMIN_SESSION_TTL);
        sessions.insert(sid.clone(), now);
    }
    balancer.audit("login", json!({"ok": true}));
    Response::builder()
        .status(StatusCode::OK)
        .header(
            header::SET_COOKIE,
            format!("inference_admin={sid}; Path=/; HttpOnly; SameSite=Strict; Max-Age=28800"),
        )
        .header(header::CACHE_CONTROL, "no-store")
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(r#"{"ok":true}"#))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

pub(crate) async fn admin_logout(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
) -> Response {
    if let Some(sid) = cookie_value(&headers, "inference_admin") {
        balancer.admin_sessions.write().await.remove(&sid);
    }
    balancer.audit("logout", json!({}));
    Response::builder()
        .status(StatusCode::OK)
        .header(
            header::SET_COOKIE,
            "inference_admin=; Path=/; HttpOnly; SameSite=Strict; Max-Age=0",
        )
        .header(header::CACHE_CONTROL, "no-store")
        .body(Body::empty())
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

pub(crate) async fn admin_state(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let states = balancer.states.read().await;
    let mut backends = Vec::new();
    let backend_list = balancer.backends();
    for b in &backend_list {
        let s = states.get(&b.name).cloned().unwrap_or_default();
        let down_for = {
            let down = balancer.down_until.read().await;
            down.get(&b.name)
                .and_then(|until| until.checked_duration_since(Instant::now()))
                .map(|d| d.as_secs_f64())
        };
        backends.push(json!({
            "name": b.name,
            "kind": b.kind,
            "protocol": match b.protocol() { Protocol::Strata => "strata", Protocol::OpenAi => "openai" },
            "endpoint": b.base_url,
            "transport": if b.unix_path().is_some() { "unix" } else { "http" },
            "slots": s.requested,
            "label": b.label,
            "api_key_set": b.api_key.is_some(),
            "telemetry_token_set": b.telemetry_token.is_some(),
            "max_context_override": b.max_context_override,
            "hw_url": b.hw_url,
            "requests_url": b.requests_url,
            "up": s.up,
            "enabled": balancer.enabled(&b.name),
            "draining": balancer.draining(&b.name),
            "vision": b.vision,
            "cloud": b.cloud,
            "static_models": b.static_models,
            "model_map": b.model_map,
            "unified_memory": b.unified_memory,
            "models": s.models,
            "model": s.model,
            "engine": s.engine,
            "max_context": s.max_context,
            "inflight": balancer.inflight(&b.name),
            "checked_ago_s": s.checked_at.map(|t| t.elapsed().as_secs_f64()),
            "down_for_s": down_for,
            "error": s.error,
        }));
    }
    let token_required = balancer
        .cfg
        .dashboard_token
        .as_deref()
        .is_some_and(|t| !t.is_empty());
    // In store mode the bucket, not the file, is the truth: showing the file
    // would present stale tunables/peers and let an admin save them back over
    // a newer fleet-wide change.
    let (mut config, config_error) = match balancer.store.as_ref() {
        Some(store) => {
            let mut live = balancer.cfg.clone();
            apply_snapshot_to_cfg(&mut live, &store.snapshot());
            (serde_json::to_value(&live).unwrap_or(Value::Null), None)
        }
        None => read_config_checked(&balancer.config_path),
    };
    redact_config(&mut config);
    (
        [(header::CACHE_CONTROL, "no-store")],
        axum::Json(json!({
            "version": env!("CARGO_PKG_VERSION"),
            "config_path": balancer.config_path.display().to_string(),
            "config": config,
            "config_error": config_error,
            "backends": backends,
            "paused": balancer.paused(),
            "queue_waiting": balancer.queued_here.load(Ordering::Relaxed),
            "uptime_s": balancer.started.elapsed().as_secs(),
            "admin_password_set": balancer
                .hot()
                .admin_password
                .as_deref()
                .is_some_and(|password| !password.is_empty()),
            "admin_log": balancer.admin_log.lock().map(|q| q.iter().cloned().collect::<Vec<_>>()).unwrap_or_default(),
            "store": balancer
                .store
                .as_ref()
                .map(|store| serde_json::to_value(store.status()).unwrap_or(Value::Null))
                .unwrap_or(Value::Null),
            "auth": {
                "token_required": token_required,
                "warning": if token_required
                    || balancer
                        .hot()
                        .admin_password
                        .as_deref()
                        .is_some_and(|p| !p.is_empty())
                {
                    Value::Null
                } else {
                    json!("no dashboard_token or admin_password configured: dashboard and admin are open to anyone who can reach this port")
                },
            },
            "backups": list_backups(&balancer.config_path),
            "node_types": node_types(),
        })),
    )
        .into_response()
}

pub(crate) async fn admin_validate(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::Json(body): axum::Json<Value>,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let cfg: Config = match serde_json::from_value(body) {
        Ok(cfg) => cfg,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                axum::Json(
                    json!({"ok": false, "errors": [format!("config does not parse: {err}")]}),
                ),
            )
                .into_response()
        }
    };
    let errors = validate_config(&cfg);
    let warnings = if cfg.dashboard_token.as_deref().is_none_or(|t| t.is_empty()) {
        vec!["no dashboard_token: the dashboard and admin API are open to the network".to_string()]
    } else {
        Vec::new()
    };
    axum::Json(json!({"ok": errors.is_empty(), "errors": errors, "warnings": warnings}))
        .into_response()
}

#[derive(Deserialize)]
pub(crate) struct TestBody {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    node: Option<BackendCfg>,
}

pub(crate) async fn admin_test(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::Json(body): axum::Json<TestBody>,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let backend = if let Some(name) = body.name {
        match balancer.backend(&name) {
            Some(b) => b.clone(),
            None => {
                return (
                    StatusCode::NOT_FOUND,
                    axum::Json(json!({"ok": false, "error": format!("unknown node '{name}'")})),
                )
                    .into_response()
            }
        }
    } else if let Some(mut node) = body.node {
        // A draft that keeps the masked key tests with the node's real key.
        if node.api_key.as_deref() == Some("***") {
            node.api_key = balancer.backend(&node.name).and_then(|b| b.api_key.clone());
        }
        backend_from_cfg(&node)
    } else {
        return (
            StatusCode::BAD_REQUEST,
            axum::Json(json!({"ok": false, "error": "pass node or name"})),
        )
            .into_response();
    };
    let started = Instant::now();
    let mut out = json!({
        "ok": false,
        "node": backend.name,
        "protocol": match backend.protocol() { Protocol::Strata => "strata", Protocol::OpenAi => "openai" },
        "transport": if backend.unix_path().is_some() { "unix" } else { "http" },
    });
    let mut models_max_context = 0u32;
    match balancer.fetch_bytes(&backend, "/v1/models", 5.0).await {
        Ok((code, _, body)) => {
            out["http_status"] = json!(code);
            if (200..300).contains(&code) {
                if let Ok(value) = serde_json::from_slice::<Value>(&body) {
                    let ids = model_ids(&value);
                    out["models"] = json!(ids);
                    out["ok"] = json!(!ids.is_empty());
                    models_max_context = value
                        .get("data")
                        .and_then(Value::as_array)
                        .map(|rows| {
                            rows.iter()
                                .filter_map(|m| m.get("max_model_len").and_then(Value::as_u64))
                                .min()
                                .unwrap_or(0) as u32
                        })
                        .unwrap_or(0);
                }
            } else {
                out["error"] = json!(format!("/v1/models HTTP {code}"));
            }
        }
        Err(err) => out["error"] = json!(format!("{err:#}")),
    }
    if backend.protocol() == Protocol::Strata {
        match balancer.fetch_bytes(&backend, "/v1/status", 5.0).await {
            Ok((code, _, body)) => {
                if (200..300).contains(&code) {
                    if let Ok(value) = serde_json::from_slice::<Value>(&body) {
                        out["engine"] = value.get("engine").cloned().unwrap_or(Value::Null);
                        out["model"] = value.get("model").cloned().unwrap_or(Value::Null);
                        out["max_context"] = value
                            .get("context")
                            .and_then(|c| c.get("max_positions"))
                            .cloned()
                            .unwrap_or(Value::Null);
                        out["loaded"] = value.get("loaded").cloned().unwrap_or(Value::Null);
                    }
                }
            }
            Err(err) => out["status_error"] = json!(format!("{err:#}")),
        }
    } else {
        out["max_context"] = backend
            .max_context_override
            .filter(|v| *v > 0)
            .or(if models_max_context > 0 {
                Some(models_max_context)
            } else {
                None
            })
            .map_or(Value::Null, |v| json!(v));
        if let Ok((code, _, body)) = balancer.fetch_bytes(&backend, "/metrics", 5.0).await {
            if (200..300).contains(&code) {
                let text = String::from_utf8_lossy(&body);
                out["metrics"] = json!(text.contains("vllm:") || text.contains("lmstudio:"));
            }
        }
    }
    out["latency_ms"] = json!(started.elapsed().as_millis() as u64);
    axum::Json(out).into_response()
}

#[derive(Deserialize)]
pub(crate) struct PutConfigBody {
    config: Value,
    #[serde(default)]
    apply: bool,
}

pub(crate) async fn admin_put_config(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::Json(body): axum::Json<PutConfigBody>,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    // The browser only ever sees masked secrets; put the real values back
    // when the editor did not change them. With a shared store the live
    // snapshot is the truth, not the file.
    let mut incoming = body.config;
    let current: Value = if let Some(store) = balancer.store.as_ref() {
        let mut live = balancer.cfg.clone();
        apply_snapshot_to_cfg(&mut live, &store.snapshot());
        serde_json::to_value(&live).unwrap_or(Value::Null)
    } else {
        read_config_checked(&balancer.config_path).0
    };
    restore_secrets(&mut incoming, &current);
    let cfg: Config = match serde_json::from_value(incoming.clone()) {
        Ok(cfg) => cfg,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                axum::Json(
                    json!({"ok": false, "errors": [format!("config does not parse: {err}")]}),
                ),
            )
                .into_response()
        }
    };
    let errors = validate_config(&cfg);
    if !errors.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            axum::Json(json!({"ok": false, "errors": errors})),
        )
            .into_response();
    }
    // Store mode: the bucket is the fleet's source of truth. Write only what
    // changed; every balancer (this one included) applies it through the
    // watch, so no restart is needed for anything but the listen address.
    if let Some(store) = balancer.store.as_ref() {
        let writes = match store.sync_config(&cfg).await {
            Ok(writes) => writes,
            Err(err) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    axum::Json(
                        json!({"ok": false, "error": format!("store write failed: {err:#}")}),
                    ),
                )
                    .into_response()
            }
        };
        let bootstrap_restart = cfg.listen != balancer.cfg.listen || cfg.port != balancer.cfg.port;
        if !balancer.config_path.as_os_str().is_empty() {
            if let Ok(text) = serde_json::to_string_pretty(&incoming) {
                let _ = backup_config(&balancer.config_path);
                let _ = atomic_write(&balancer.config_path, &text);
            }
        }
        balancer.audit(
            "config_saved",
            json!({"store": true, "writes": writes, "apply": body.apply}),
        );
        if bootstrap_restart && body.apply {
            schedule_restart();
        }
        return axum::Json(json!({
            "ok": true,
            "saved": true,
            "store": true,
            "writes": writes,
            "restarting": bootstrap_restart && body.apply,
            "message": if bootstrap_restart {
                "saved; the listen address needs a restart"
            } else if writes == 0 {
                "no changes"
            } else {
                "saved to the shared store; every balancer applies it within a second"
            },
        }))
        .into_response();
    }
    if balancer.config_path.as_os_str().is_empty() {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(json!({"ok": false, "error": "no config path (started without --config)"})),
        )
            .into_response();
    }
    let backup = match backup_config(&balancer.config_path) {
        Ok(b) => b,
        Err(err) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                axum::Json(json!({"ok": false, "error": format!("backup failed: {err}")})),
            )
                .into_response()
        }
    };
    let text = match serde_json::to_string_pretty(&incoming) {
        Ok(text) => text,
        Err(err) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                axum::Json(json!({"ok": false, "error": format!("serialize failed: {err}")})),
            )
                .into_response()
        }
    };
    if let Err(err) = atomic_write(&balancer.config_path, &text) {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(json!({"ok": false, "error": format!("write failed: {err}")})),
        )
            .into_response();
    }
    balancer.audit(
        "config_saved",
        json!({"apply": body.apply, "backup": backup}),
    );
    if body.apply {
        schedule_restart();
    }
    axum::Json(json!({
        "ok": true,
        "saved": true,
        "restarting": body.apply,
        "backup": backup,
        "message": if body.apply {
            "config saved; restarting the balancer"
        } else {
            "config saved; restart the balancer to apply it"
        }
    }))
    .into_response()
}

/// OS randomness without a new dependency (tokens and ids only).
fn random_hex(bytes: usize) -> String {
    use std::io::Read;
    let mut buffer = vec![0u8; bytes];
    if let Ok(mut file) = std::fs::File::open("/dev/urandom") {
        let _ = file.read_exact(&mut buffer);
    }
    buffer.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Distinguishes an absent field from an explicit `null` in a
/// create-or-update body: absent (`None`) keeps the stored value,
/// `null`/`{}` (`Some(None)`/`Some(Some(empty))`) clears it.
fn present_or_null<'de, D, T>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer).map(Some)
}

#[derive(Deserialize)]
pub(crate) struct UserBody {
    name: String,
    #[serde(default)]
    display: Option<String>,
    #[serde(default)]
    note: Option<String>,
    #[serde(default = "default_enabled")]
    enabled: bool,
    /// Per-model lane caps. Absent = keep the stored map (so toggling a user
    /// does not wipe its caps); an empty object or null clears it.
    #[serde(default, deserialize_with = "present_or_null")]
    pub(crate) model_lanes: Option<Option<BTreeMap<String, u32>>>,
}

fn default_enabled() -> bool {
    true
}

#[derive(Deserialize)]
pub(crate) struct TokenCreate {
    #[serde(default)]
    user: Option<String>,
    #[serde(default)]
    note: Option<String>,
    #[serde(default)]
    models: Vec<String>,
    #[serde(default)]
    backends: Vec<String>,
    #[serde(default)]
    rpm: Option<u32>,
    #[serde(default)]
    concurrency: Option<u32>,
    #[serde(default)]
    model_lanes: Option<BTreeMap<String, u32>>,
    #[serde(default)]
    daily_tokens: Option<u64>,
    #[serde(default)]
    monthly_tokens: Option<u64>,
    #[serde(default)]
    admin: bool,
}

#[derive(Deserialize, Default)]
pub(crate) struct TokenPatch {
    #[serde(default)]
    enabled: Option<bool>,
    #[serde(default)]
    note: Option<String>,
    #[serde(default)]
    user: Option<String>,
    #[serde(default)]
    models: Option<Vec<String>>,
    #[serde(default)]
    backends: Option<Vec<String>>,
    /// 0 clears a limit.
    #[serde(default)]
    rpm: Option<u32>,
    #[serde(default)]
    concurrency: Option<u32>,
    /// Per-model lane caps; an empty object clears every token-level cap.
    #[serde(default)]
    model_lanes: Option<BTreeMap<String, u32>>,
    #[serde(default)]
    daily_tokens: Option<u64>,
    #[serde(default)]
    monthly_tokens: Option<u64>,
    #[serde(default)]
    admin: Option<bool>,
}

fn no_store() -> Response {
    (
        StatusCode::CONFLICT,
        axum::Json(json!({"ok": false, "error": "this balancer runs without a shared store: users and tokens need one"})),
    )
        .into_response()
}

/// Users and tokens as the fleet sees them (hashes never leave the store).
pub(crate) async fn admin_users(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let Some(store) = balancer.store.as_ref() else {
        return no_store();
    };
    let snapshot = store.snapshot();
    let day = utc_day();
    let month = utc_month();
    // Live lane counters for the whole fleet (KV), keyed by subject (`u:user`,
    // `t:token`, `a:ip`) — the "lanes now" columns and the anonymous hint. A
    // store error falls back to this balancer's local counters.
    let lanes_now = match store.lane_usage().await {
        Ok(usage) => usage,
        Err(_) => balancer.lane_usage(),
    };
    // A token's live view: its per-model lanes plus its fleet-wide
    // concurrency slot (subject `c:<id>`).
    let token_lanes_now = |id: &str| -> BTreeMap<String, u32> {
        let mut merged: BTreeMap<String, u32> = lanes_now
            .get(&format!("t:{id}"))
            .cloned()
            .unwrap_or_default();
        if let Some(concurrency) = lanes_now.get(&format!("c:{id}")) {
            let total: u32 = concurrency.values().copied().sum();
            if total > 0 {
                merged.insert("concurrency".to_string(), total);
            }
        }
        merged
    };
    let users: Vec<Value> = snapshot
        .users
        .values()
        .map(|user| {
            let tokens: Vec<Value> = snapshot
                .tokens
                .values()
                .filter(|token| token.user.as_deref() == Some(user.name.as_str()))
                .map(|token| {
                    json!({
                        "id": token.id,
                        "hint": token.hint,
                        "enabled": token.enabled,
                        "note": token.note,
                        "last_used": token.last_used,
                        "models": token.models,
                        "backends": token.backends,
                        "rpm": token.rpm,
                        "concurrency": token.concurrency,
                        "model_lanes": token.model_lanes,
                        "lanes_now": token_lanes_now(&token.id),
                        "daily_tokens": token.daily_tokens,
                        "monthly_tokens": token.monthly_tokens,
                        "admin": token.admin,
                        "day": { "tokens": snapshot.usage_total(&token.id, &day).tokens(), "requests": snapshot.usage_total(&token.id, &day).requests },
                        "month": { "tokens": snapshot.usage_total(&token.id, &month).tokens(), "requests": snapshot.usage_total(&token.id, &month).requests },
                    })
                })
                .collect();
            json!({
                "name": user.name,
                "display": user.display,
                "note": user.note,
                "enabled": user.enabled,
                "model_lanes": user.model_lanes,
                "lanes_now": lanes_now.get(&format!("u:{}", user.name)),
                "tokens": tokens,
            })
        })
        .collect();
    let orphan_tokens: Vec<Value> = snapshot
        .tokens
        .values()
        .filter(|token| {
            token.user.is_none()
                || !snapshot
                    .users
                    .contains_key(token.user.as_deref().unwrap_or(""))
        })
        .map(|token| {
            json!({
                "id": token.id,
                "hint": token.hint,
                "user": token.user,
                "enabled": token.enabled,
                "note": token.note,
                "last_used": token.last_used,
                "models": token.models,
                "backends": token.backends,
                "rpm": token.rpm,
                "concurrency": token.concurrency,
                "model_lanes": token.model_lanes,
                "lanes_now": token_lanes_now(&token.id),
                "daily_tokens": token.daily_tokens,
                "monthly_tokens": token.monthly_tokens,
                "admin": token.admin,
                "day": { "tokens": snapshot.usage_total(&token.id, &day).tokens(), "requests": snapshot.usage_total(&token.id, &day).requests },
                "month": { "tokens": snapshot.usage_total(&token.id, &month).tokens(), "requests": snapshot.usage_total(&token.id, &month).requests },
            })
        })
        .collect();
    let anonymous_lanes: Vec<Value> = lanes_now
        .iter()
        .filter_map(|(subject, pools)| {
            let ip = subject.strip_prefix("a:")?;
            Some((ip.to_string(), pools))
        })
        .flat_map(|(ip, pools)| {
            pools
                .iter()
                .map(move |(pool, lanes)| json!({"ip": ip.clone(), "model": pool, "lanes": lanes}))
        })
        .collect();
    axum::Json(json!({
        "ok": true,
        "auth_mode": snapshot.settings.auth_mode.clone().unwrap_or_else(|| "open".into()),
        "model_lanes": snapshot.settings.model_lanes,
        "model_lanes_default": snapshot.settings.model_lanes_default,
        "model_lanes_total": snapshot.settings.model_lanes_total,
        "model_lanes_total_default": snapshot.settings.model_lanes_total_default,
        "model_lanes_total_now": lanes_now.get("m"),
        "lane_store_policy": snapshot
            .settings
            .lane_store_policy
            .clone()
            .unwrap_or_else(|| "local".into()),
        "lane_store_degraded": balancer.lane_store_degraded(),
        "anonymous_lanes": anonymous_lanes,
        "users": users,
        "unassigned": orphan_tokens,
        "day": day,
        "month": month,
    }))
    .into_response()
}

pub(crate) async fn admin_user_save(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::Json(body): axum::Json<UserBody>,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let Some(store) = balancer.store.as_ref() else {
        return no_store();
    };
    let name = body.name.trim().to_string();
    if name.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            axum::Json(json!({"ok": false, "error": "a user needs a name"})),
        )
            .into_response();
    }
    // Editing an existing user keeps its creation date. The lane map is only
    // touched when the request carries it: an absent field keeps the stored
    // map (a plain enable/disable must not wipe the caps), while `null` or an
    // empty object clears it.
    let previous = store.snapshot().users.get(&name).cloned();
    let model_lanes = match body.model_lanes {
        None => previous.as_ref().and_then(|user| user.model_lanes.clone()),
        Some(Some(lanes)) if !lanes.is_empty() => Some(lanes),
        Some(_) => None,
    };
    let user = store::UserCfg {
        name: name.clone(),
        display: body.display,
        note: body.note,
        enabled: body.enabled,
        model_lanes,
        created_at: previous
            .as_ref()
            .and_then(|user| user.created_at.clone())
            .or_else(|| Some(utc_day())),
    };
    match store.put_user(&user).await {
        Ok(_) => {
            balancer.audit("user_saved", json!({"name": name}));
            axum::Json(json!({"ok": true, "name": user.name})).into_response()
        }
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(json!({"ok": false, "error": format!("store: {err:#}")})),
        )
            .into_response(),
    }
}

pub(crate) async fn admin_user_delete(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::extract::Path(name): axum::extract::Path<String>,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let Some(store) = balancer.store.as_ref() else {
        return no_store();
    };
    match store.delete_user(&name).await {
        Ok(()) => {
            balancer.audit("user_deleted", json!({"name": name}));
            axum::Json(json!({"ok": true})).into_response()
        }
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(json!({"ok": false, "error": format!("store: {err:#}")})),
        )
            .into_response(),
    }
}

/// Create a token: the secret is generated here, stored as sha256 and shown
/// exactly once in the response.
pub(crate) async fn admin_token_create(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::Json(body): axum::Json<TokenCreate>,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let Some(store) = balancer.store.as_ref() else {
        return no_store();
    };
    let secret = format!("ib_{}", random_hex(32));
    let hint = token_hint(&secret);
    let token = store::TokenCfg {
        id: random_hex(8),
        user: body.user,
        note: body.note,
        enabled: true,
        hash: hash_secret(&secret),
        hint: hint.clone(),
        models: body.models,
        backends: body.backends,
        model_lanes: body.model_lanes.filter(|lanes| !lanes.is_empty()),
        rpm: body.rpm.filter(|value| *value > 0),
        concurrency: body.concurrency.filter(|value| *value > 0),
        daily_tokens: body.daily_tokens.filter(|value| *value > 0),
        monthly_tokens: body.monthly_tokens.filter(|value| *value > 0),
        admin: body.admin,
        created_at: Some(utc_day()),
        last_used: None,
    };
    match store.put_token(&token).await {
        Ok(_) => {
            balancer.audit("token_created", json!({"id": token.id, "user": token.user}));
            axum::Json(json!({
                "ok": true,
                "id": token.id,
                "hint": hint,
                "token": secret,
                "message": "store this token now: it is not shown again",
            }))
            .into_response()
        }
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(json!({"ok": false, "error": format!("store: {err:#}")})),
        )
            .into_response(),
    }
}

pub(crate) async fn admin_token_patch(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::extract::Path(id): axum::extract::Path<String>,
    axum::Json(body): axum::Json<TokenPatch>,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let Some(store) = balancer.store.as_ref() else {
        return no_store();
    };
    let Some(mut token) = store.snapshot().tokens.get(&id).cloned() else {
        return (
            StatusCode::NOT_FOUND,
            axum::Json(json!({"ok": false, "error": "unknown token"})),
        )
            .into_response();
    };
    if let Some(enabled) = body.enabled {
        token.enabled = enabled;
    }
    if let Some(note) = body.note {
        token.note = Some(note);
    }
    if let Some(user) = body.user {
        token.user = (!user.is_empty()).then_some(user);
    }
    if let Some(models) = body.models {
        token.models = models;
    }
    if let Some(backends) = body.backends {
        token.backends = backends;
    }
    if let Some(value) = body.rpm {
        token.rpm = (value > 0).then_some(value);
    }
    if let Some(value) = body.concurrency {
        token.concurrency = (value > 0).then_some(value);
    }
    if let Some(lanes) = body.model_lanes {
        token.model_lanes = (!lanes.is_empty()).then_some(lanes);
    }
    if let Some(value) = body.daily_tokens {
        token.daily_tokens = (value > 0).then_some(value);
    }
    if let Some(value) = body.monthly_tokens {
        token.monthly_tokens = (value > 0).then_some(value);
    }
    if let Some(admin) = body.admin {
        token.admin = admin;
    }
    match store.put_token(&token).await {
        Ok(_) => {
            balancer.audit("token_updated", json!({"id": token.id}));
            axum::Json(json!({"ok": true})).into_response()
        }
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(json!({"ok": false, "error": format!("store: {err:#}")})),
        )
            .into_response(),
    }
}

/// Replace a token's secret, keeping its id, limits and history.
pub(crate) async fn admin_token_rotate(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::extract::Path(id): axum::extract::Path<String>,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let Some(store) = balancer.store.as_ref() else {
        return no_store();
    };
    let Some(mut token) = store.snapshot().tokens.get(&id).cloned() else {
        return (
            StatusCode::NOT_FOUND,
            axum::Json(json!({"ok": false, "error": "unknown token"})),
        )
            .into_response();
    };
    let secret = format!("ib_{}", random_hex(32));
    let hint = token_hint(&secret);
    token.hash = hash_secret(&secret);
    token.hint = hint.clone();
    match store.put_token(&token).await {
        Ok(_) => {
            balancer.audit("token_rotated", json!({"id": token.id}));
            axum::Json(json!({
                "ok": true,
                "id": token.id,
                "hint": hint,
                "token": secret,
                "message": "the previous secret stops working now",
            }))
            .into_response()
        }
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(json!({"ok": false, "error": format!("store: {err:#}")})),
        )
            .into_response(),
    }
}

pub(crate) async fn admin_token_delete(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::extract::Path(id): axum::extract::Path<String>,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let Some(store) = balancer.store.as_ref() else {
        return no_store();
    };
    match store.delete_token(&id).await {
        Ok(()) => {
            balancer.audit("token_deleted", json!({"id": id}));
            axum::Json(json!({"ok": true})).into_response()
        }
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(json!({"ok": false, "error": format!("store: {err:#}")})),
        )
            .into_response(),
    }
}

#[derive(Deserialize)]
pub(crate) struct AuthModeBody {
    mode: String,
}

/// Switch client authentication between open and token-required, fleet-wide.
pub(crate) async fn admin_auth_mode(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::Json(body): axum::Json<AuthModeBody>,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let mode = body.mode.trim().to_ascii_lowercase();
    if mode != "open" && mode != "token" {
        return (
            StatusCode::BAD_REQUEST,
            axum::Json(json!({"ok": false, "error": "mode must be open or token"})),
        )
            .into_response();
    }
    let Some(store) = balancer.store.as_ref() else {
        return no_store();
    };
    let mut settings = store.snapshot().settings;
    settings.auth_mode = Some(mode.clone());
    match store.put_settings(&settings).await {
        Ok(_) => {
            balancer.audit("auth_mode", json!({"mode": mode}));
            axum::Json(json!({"ok": true, "auth_mode": mode})).into_response()
        }
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(json!({"ok": false, "error": format!("store: {err:#}")})),
        )
            .into_response(),
    }
}

#[derive(Deserialize)]
pub(crate) struct ModelLanesBody {
    /// Cap for models without a per-model entry; 0 = unlimited.
    #[serde(default, rename = "default")]
    default_lanes: Option<u32>,
    /// `model -> max concurrent lanes per user`.
    #[serde(default)]
    models: BTreeMap<String, u32>,
    /// `model -> max concurrent lanes for the whole fleet` (all users).
    #[serde(default)]
    totals: BTreeMap<String, u32>,
    /// Total cap for models without a `totals` entry; 0 = unlimited.
    #[serde(default)]
    total_default: Option<u32>,
    /// What to do when the counter store is unreachable: `local` | `closed`.
    #[serde(default)]
    pub(crate) policy: Option<String>,
}

/// Fleet-wide lane caps: the fleet ceiling per model (`totals`) and the default
/// per user per model (`models`). A user's own map and a token's map override
/// the per-user values; the change applies to every balancer at once.
pub(crate) async fn admin_model_lanes(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::Json(body): axum::Json<ModelLanesBody>,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let Some(store) = balancer.store.as_ref() else {
        return no_store();
    };
    let mut settings = store.snapshot().settings;
    settings.model_lanes = (!body.models.is_empty()).then_some(body.models);
    settings.model_lanes_default = body.default_lanes.filter(|limit| *limit > 0);
    settings.model_lanes_total = (!body.totals.is_empty()).then_some(body.totals);
    settings.model_lanes_total_default = body.total_default.filter(|limit| *limit > 0);
    if let Some(policy) = body.policy.as_deref() {
        let policy = policy.trim().to_ascii_lowercase();
        if policy != "local" && policy != "closed" {
            return (
                StatusCode::BAD_REQUEST,
                axum::Json(json!({"ok": false, "error": "policy must be local or closed"})),
            )
                .into_response();
        }
        settings.lane_store_policy = Some(policy);
    }
    match store.put_settings(&settings).await {
        Ok(_) => {
            balancer.audit(
                "model_lanes",
                json!({
                    "models": settings.model_lanes,
                    "default": settings.model_lanes_default,
                    "totals": settings.model_lanes_total,
                    "total_default": settings.model_lanes_total_default,
                    "policy": settings.lane_store_policy,
                }),
            );
            axum::Json(json!({
                "ok": true,
                "model_lanes": settings.model_lanes,
                "model_lanes_default": settings.model_lanes_default,
                "model_lanes_total": settings.model_lanes_total,
                "model_lanes_total_default": settings.model_lanes_total_default,
                "lane_store_policy": settings.lane_store_policy,
            }))
            .into_response()
        }
        Err(err) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(json!({"ok": false, "error": format!("store: {err:#}")})),
        )
            .into_response(),
    }
}

/// The shared store as this balancer sees it: connection state plus the live
/// snapshot (backend names and settings) so the admin can show what the fleet
/// agrees on right now.
pub(crate) async fn admin_store(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let Some(store) = balancer.store.as_ref() else {
        return axum::Json(json!({"ok": true, "enabled": false})).into_response();
    };
    let snapshot = store.snapshot();
    axum::Json(json!({
        "ok": true,
        "enabled": true,
        "status": store.status(),
        "backends": snapshot.backend_order(),
        "settings": snapshot.settings,
    }))
    .into_response()
}

pub(crate) async fn admin_restart(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    balancer.audit("restart", json!({}));
    schedule_restart();
    axum::Json(json!({"ok": true, "restarting": true})).into_response()
}

#[derive(Deserialize)]
pub(crate) struct DrainBody {
    name: String,
    #[serde(default)]
    drain: bool,
}

pub(crate) async fn admin_drain(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::Json(body): axum::Json<DrainBody>,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let Some(backend) = balancer.backend(&body.name) else {
        return (
            StatusCode::NOT_FOUND,
            axum::Json(json!({"ok": false, "error": "unknown node"})),
        )
            .into_response();
    };
    backend.draining.store(body.drain, Ordering::Relaxed);
    balancer.audit("drain", json!({"name": body.name, "drain": body.drain}));
    axum::Json(json!({"ok": true, "name": body.name, "draining": body.drain})).into_response()
}

#[derive(Deserialize)]
pub(crate) struct EnableBody {
    name: String,
    enabled: bool,
}

/// Persistent enable/disable. The running gate changes immediately and the
/// config file is rewritten, so the state survives a restart; no restart is
/// needed for this field.
pub(crate) async fn admin_enable(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::Json(body): axum::Json<EnableBody>,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let Some(backend) = balancer.backend(&body.name) else {
        return (
            StatusCode::NOT_FOUND,
            axum::Json(json!({"ok": false, "error": "unknown node"})),
        )
            .into_response();
    };
    backend.enabled.store(body.enabled, Ordering::Relaxed);
    let mut persisted = false;
    if let Some(store) = balancer.store.as_ref() {
        if let Some(mut row) = store.snapshot().backends.get(&body.name).cloned() {
            row.enabled = body.enabled;
            persisted = store.put_backend(&row).await.is_ok();
        }
    } else if !balancer.config_path.as_os_str().is_empty() {
        let (mut current, _) = read_config_checked(&balancer.config_path);
        if let Some(rows) = current.get_mut("backends").and_then(Value::as_array_mut) {
            for row in rows {
                if row.get("name").and_then(Value::as_str) == Some(body.name.as_str()) {
                    if let Some(map) = row.as_object_mut() {
                        map.insert("enabled".to_string(), json!(body.enabled));
                    }
                }
            }
        }
        if let Ok(text) = serde_json::to_string_pretty(&current) {
            let _ = backup_config(&balancer.config_path);
            persisted = atomic_write(&balancer.config_path, &text).is_ok();
        }
    }
    balancer.audit(
        "node_enabled",
        json!({"name": body.name, "enabled": body.enabled, "persisted": persisted}),
    );
    axum::Json(json!({
        "ok": true,
        "name": body.name,
        "enabled": body.enabled,
        "persisted": persisted,
    }))
    .into_response()
}

#[derive(Deserialize)]
pub(crate) struct PauseBody {
    #[serde(default)]
    paused: bool,
}

pub(crate) async fn admin_pause(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::Json(body): axum::Json<PauseBody>,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    balancer.paused.store(body.paused, Ordering::Relaxed);
    balancer.audit("pause", json!({"paused": body.paused}));
    axum::Json(json!({"ok": true, "paused": body.paused})).into_response()
}

pub(crate) async fn admin_clear_sticky(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    balancer.sticky.write().await.clear();
    balancer.audit("sticky_clear", json!({}));
    axum::Json(json!({"ok": true, "message": "sticky conversations cleared"})).into_response()
}

pub(crate) async fn admin_backups(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    axum::Json(json!({"ok": true, "backups": list_backups(&balancer.config_path)})).into_response()
}

#[derive(Deserialize)]
pub(crate) struct RollbackBody {
    file: String,
}

pub(crate) async fn admin_rollback(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
    axum::Json(body): axum::Json<RollbackBody>,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let name = std::path::Path::new(&body.file)
        .file_name()
        .map(|n| n.to_string_lossy().to_string())
        .unwrap_or_default();
    if !name.starts_with("config.json.bak-") {
        return (
            StatusCode::BAD_REQUEST,
            axum::Json(json!({"ok": false, "error": "not a config backup"})),
        )
            .into_response();
    }
    let path = balancer.config_path.with_file_name(&name);
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(err) => {
            return (
                StatusCode::NOT_FOUND,
                axum::Json(json!({"ok": false, "error": format!("read failed: {err}")})),
            )
                .into_response()
        }
    };
    let cfg: Config = match serde_json::from_str(&text) {
        Ok(cfg) => cfg,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                axum::Json(json!({"ok": false, "error": format!("backup does not parse: {err}")})),
            )
                .into_response()
        }
    };
    let errors = validate_config(&cfg);
    if !errors.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            axum::Json(json!({"ok": false, "errors": errors})),
        )
            .into_response();
    }
    let _ = backup_config(&balancer.config_path);
    if let Err(err) = atomic_write(&balancer.config_path, &text) {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            axum::Json(json!({"ok": false, "error": format!("write failed: {err}")})),
        )
            .into_response();
    }
    balancer.audit("rollback", json!({"file": name}));
    schedule_restart();
    axum::Json(json!({"ok": true, "restarting": true, "restored": name})).into_response()
}

pub(crate) async fn admin_diagnostics(
    State(balancer): State<Arc<Balancer>>,
    headers: HeaderMap,
) -> Response {
    if !balancer.admin_authorized(&headers).await {
        return (StatusCode::UNAUTHORIZED, "unauthorized\n").into_response();
    }
    let states = balancer.states.read().await;
    let mut backends = Vec::new();
    let backend_list = balancer.backends();
    for b in &backend_list {
        let s = states.get(&b.name).cloned().unwrap_or_default();
        backends.push(json!({
            "name": b.name,
            "up": s.up,
            "enabled": balancer.enabled(&b.name),
            "draining": balancer.draining(&b.name),
            "inflight": balancer.inflight(&b.name),
            "serving": s.serving,
            "models": s.models,
            "max_context": s.max_context,
            "checked_ago_s": s.checked_at.map(|t| t.elapsed().as_secs_f64()),
            "error": s.error,
        }));
    }
    axum::Json(json!({
        "ok": true,
        "version": env!("CARGO_PKG_VERSION"),
        "uptime_s": balancer.started.elapsed().as_secs(),
        "queue_waiting": balancer.queued_here.load(Ordering::Relaxed),
        "sticky_conversations": balancer.sticky.read().await.len(),
        "paused": balancer.paused(),
        "config_path": balancer.config_path.display().to_string(),
        "config_exists": balancer.config_path.exists(),
        "backups": list_backups(&balancer.config_path).len(),
        "admin_password_set": balancer
            .cfg
            .admin_password
            .as_deref()
            .is_some_and(|password| !password.is_empty()),
        "admin_log": balancer.admin_log.lock().map(|q| q.iter().cloned().collect::<Vec<_>>()).unwrap_or_default(),
        "backends": backends,
    }))
    .into_response()
}
