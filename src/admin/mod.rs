//! Admin page and API: nodes, settings, users, tokens, runtime controls.

pub(super) use super::*;

use axum::extract::FromRequestParts;
use axum::http::request::Parts;

mod nodes;
mod users;

pub(super) use nodes::*;
pub(super) use users::*;

/// A store write failed — the same 500 body everywhere, error chain included.
pub(crate) fn store_err(err: &anyhow::Error) -> Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        axum::Json(json!({"ok": false, "error": format!("store: {err:#}")})),
    )
        .into_response()
}

/// This node runs without the fleet bucket and the feature needs it (409).
pub(crate) fn no_store(needs: &str) -> Response {
    (
        StatusCode::CONFLICT,
        axum::Json(json!({
            "ok": false,
            "error": format!("this balancer runs without a shared store: {needs}")
        })),
    )
        .into_response()
}

/// Router-level admin check: guarded handlers take it in place of `HeaderMap`
/// and never see the headers themselves. Login/logout and the page itself
/// authenticate by hand.
pub(crate) struct AdminGate;

#[axum::async_trait]
impl FromRequestParts<Arc<Balancer>> for AdminGate {
    type Rejection = Response;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &Arc<Balancer>,
    ) -> Result<Self, Self::Rejection> {
        if state.admin_authorized(&parts.headers).await {
            Ok(AdminGate)
        } else {
            Err((StatusCode::UNAUTHORIZED, "unauthorized\n").into_response())
        }
    }
}

pub(crate) async fn admin_page(
    State(balancer): State<Arc<Balancer>>,
    Query(auth): Query<DashboardAuthQuery>,
    headers: HeaderMap,
) -> Response {
    // Same token/cookie flow as the dashboard.
    if let Some(expected) = balancer
        .hot()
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
    let hot = balancer.hot();
    let Some(expected) = hot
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
        sessions.retain(|_, (at, _)| now.duration_since(*at) <= ADMIN_SESSION_TTL);
        sessions.insert(sid.clone(), (now, password_fingerprint(expected)));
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
    _gate: AdminGate,
) -> Response {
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
        .hot()
        .dashboard_token
        .as_deref()
        .is_some_and(|t| !t.is_empty());
    // In store mode the bucket, not the file, is the truth: showing the file
    // would present stale tunables/peers and let an admin save them back over
    // a newer fleet-wide change.
    let (mut config, config_error) = live_config(&balancer);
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

/// The config exactly as it stands: in store mode the fleet bucket is the
/// truth (merged over this node's file so secrets and local overrides survive);
/// in file mode the file on disk, with any parse error reported, not swallowed.
pub(super) fn live_config(balancer: &Balancer) -> (Value, Option<String>) {
    match balancer.store.as_ref() {
        Some(store) => {
            let mut live = balancer.cfg.clone();
            apply_snapshot_to_cfg(&mut live, &store.snapshot());
            (serde_json::to_value(&live).unwrap_or(Value::Null), None)
        }
        None => read_config_checked(&balancer.config_path),
    }
}

pub(crate) async fn admin_validate(
    State(balancer): State<Arc<Balancer>>,
    _gate: AdminGate,
    axum::Json(body): axum::Json<Value>,
) -> Response {
    // The editor shows masked secrets; validating them literally would report
    // false failures for a config that would save fine. Same rule as the save.
    let mut body = body;
    restore_secrets(&mut body, &live_config(&balancer).0);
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

/// The shared store as this balancer sees it: connection state plus the live
/// snapshot (backend names and settings) so the admin can show what the fleet
/// agrees on right now.
pub(crate) async fn admin_store(
    State(balancer): State<Arc<Balancer>>,
    _gate: AdminGate,
) -> Response {
    let Some(store) = balancer.store.as_ref() else {
        return axum::Json(json!({"ok": true, "enabled": false})).into_response();
    };
    let snapshot = store.snapshot();
    let mut settings = serde_json::to_value(&snapshot.settings).unwrap_or(Value::Null);
    if let Some(map) = settings.as_object_mut() {
        for key in ["admin_password", "dashboard_token"] {
            if map
                .get(key)
                .and_then(Value::as_str)
                .is_some_and(|secret| !secret.is_empty())
            {
                map.insert(key.to_string(), json!("***"));
            }
        }
    }
    axum::Json(json!({
        "ok": true,
        "enabled": true,
        "status": store.status(),
        "backends": snapshot.backend_order(),
        "settings": settings,
    }))
    .into_response()
}

pub(crate) async fn admin_diagnostics(
    State(balancer): State<Arc<Balancer>>,
    _gate: AdminGate,
) -> Response {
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
            .hot()
            .admin_password
            .as_deref()
            .is_some_and(|password| !password.is_empty()),
        "admin_log": balancer.admin_log.lock().map(|q| q.iter().cloned().collect::<Vec<_>>()).unwrap_or_default(),
        "backends": backends,
    }))
    .into_response()
}
