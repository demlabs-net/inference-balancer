//! Node editor, config apply/rollback and the runtime controls (restart, drain, enable, pause).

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
