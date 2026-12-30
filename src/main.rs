//! Inference Balancer: least-loaded, model-aware proxy for LLM inference
//! backends (Strata, Inference Server, vLLM, LM Studio, MLX-VLM, HyperQwen and
//! any OpenAI-compatible server), reachable over HTTP(S) or a local Unix
//! socket.
//!
//! The balancer reads each backend's own telemetry (`/v1/status` and
//! `/metrics` for Strata-style engines, `/v1/models` and Prometheus `/metrics`
//! for OpenAI-compatible ones) and sends each request only to an engine with a
//! free slot: the hard gate never over-admits a backend, so the engine cannot
//! put surplus requests into its slow inside-the-batch queue. Conversations
//! stay on their engine while it has capacity (prefix/prompt cache), and a
//! request is routed only to backends whose context window can hold it and
//! whose advertised model matches the request.
//!
//! Run: `inference-balancer --config /opt/inference-balancer/config.json`

use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering},
        Arc, Mutex, RwLock as StdRwLock,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use axum::{
    body::Body,
    extract::{DefaultBodyLimit, Query, Request, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    response::{Html, IntoResponse, Redirect, Response},
    routing::{any, get, post, put},
    Router,
};
use bytes::Bytes;

use futures_util::{Stream, StreamExt, TryStreamExt};

use http_body_util::{BodyExt, Full};

use hyper_util::client::legacy::Client as HyperClient;

use hyperlocal::{UnixClientExt, UnixConnector, Uri as UnixUri};

use serde::Deserialize;

use serde_json::{json, Value};

use sha2::{Digest, Sha256};

use tokio::{
    net::TcpListener,
    sync::{Notify, RwLock},
    time::timeout,
};

mod admin;
mod backend;
mod balancer;
mod billing;
mod config;
mod dashboard;
mod fleet;
mod gate;
mod groups;
mod hw;
mod identity;
mod lanes;
mod live;
mod openai;
mod poll;
mod proxy;
mod stats;
mod store;
mod telemetry;
mod usage;
use admin::*;
use backend::*;
use balancer::*;
pub(crate) use billing::*;
use config::*;
use dashboard::*;
use fleet::*;
use gate::*;
use hw::*;
use identity::*;
use lanes::*;
use live::*;
use proxy::*;
pub(crate) use stats::*;
use telemetry::*;
use usage::*;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let config_path = args
        .iter()
        .position(|a| a == "--config")
        .and_then(|i| args.get(i + 1))
        .cloned()
        .unwrap_or_else(|| "/opt/inference-balancer/config.json".into());
    let mut cfg: Config = serde_json::from_str(&std::fs::read_to_string(&config_path)?)?;
    if let Some(section) = cfg.store.as_mut() {
        if let Some(password) = section.password.as_deref() {
            section.password = Some(expand_env(password));
        }
    }
    // The committed config carries placeholders, not secrets: `${ADMIN_PASSWORD}`
    // and `${DASHBOARD_TOKEN}` come from the environment (compose/systemd).
    // An unset variable is a deployment mistake, so say it out loud instead of
    // letting a literal `${…}` reach the password check or the config validator.
    if let Some(password) = cfg.admin_password.take() {
        let expanded = expand_env(&password);
        if unresolved_placeholder(&expanded) {
            // Fail closed: nobody can log in until the variable is provided.
            eprintln!(
                "[balancer] WARNING: admin_password is {expanded} but that environment variable is not set; \
                 /admin cannot be entered"
            );
        }
        cfg.admin_password = Some(expanded);
    }
    if let Some(token) = cfg.dashboard_token.take() {
        let expanded = expand_env(&token);
        cfg.dashboard_token = if unresolved_placeholder(&expanded) {
            // A token has no safe literal: an unresolved one would fail the
            // config validation and take the node down.
            eprintln!(
                "[balancer] WARNING: dashboard_token is {expanded} but that environment variable is not set; \
                 the dashboard runs without a token"
            );
            None
        } else {
            Some(expanded)
        };
    }
    if cfg.admin_password.as_deref().unwrap_or("").is_empty() {
        eprintln!(
            "[balancer] WARNING: /admin has no password (admin API is open on {})",
            cfg.listen
        );
    }
    let listen = cfg.listen.clone();
    let port = cfg.port;
    // Shared store: when configured it is the fleet's source of truth, so the
    // startup configuration comes from it, not from the file copy. After a
    // host reboot the balancer often beats its own nats-server (or the peer
    // half of the cluster) to the party, so retry for a bounded window before
    // falling back to file mode; past that, serving alone beats waiting.
    let mut store_handle: Option<Arc<store::Store>> = None;
    if let Some(section) = cfg.store.clone() {
        let mut attempt = 0u32;
        loop {
            attempt += 1;
            match store::Store::connect(section.clone(), &cfg).await {
                Ok(store) => {
                    apply_snapshot_to_cfg(&mut cfg, &store.snapshot());
                    eprintln!(
                        "[balancer] store: connected to {} as node {}",
                        store.status().bucket,
                        store.status().node_id
                    );
                    store_handle = Some(store);
                    break;
                }
                Err(err) if attempt < 10 => {
                    eprintln!(
                        "[balancer] store: attempt {attempt}/10 failed: {err:#}; retrying in 3 s"
                    );
                    tokio::time::sleep(Duration::from_secs(3)).await;
                }
                Err(err) => {
                    eprintln!(
                        "[balancer] store: {err:#}; starting from {config_path} (changes will be local)"
                    );
                    break;
                }
            }
        }
    }
    let mut balancer = Balancer::new_at(cfg, PathBuf::from(&config_path))?;
    if let Some(store) = store_handle {
        balancer.attach_store(Arc::clone(&store));
        // A lane released anywhere in the fleet wakes this node's parked
        // requests immediately instead of waiting for the poll interval.
        store.register_lane_wake(Arc::clone(&balancer.slot_freed));
        // Apply the snapshot once at startup: a balancer that boots after a
        // token was created must know that token before the first request,
        // not only after the next store event.
        balancer.apply_snapshot(&store.snapshot()).await;
        balancer.seed_usage_from_snapshot(&store.snapshot());
        balancer.seed_rollups_from_snapshot(&store.snapshot());
        balancer.migrate_boards(&store).await;
        let mut updates = store.subscribe();
        let target = Arc::clone(&balancer);
        tokio::spawn(async move {
            loop {
                if updates.changed().await.is_err() {
                    break;
                }
                let snapshot = updates.borrow().clone();
                target.apply_snapshot(&snapshot).await;
            }
        });
    }
    let startup_backends = balancer.backends();
    for backend in &startup_backends {
        if backend
            .api_key
            .as_deref()
            .is_some_and(|key| key.contains("${"))
        {
            eprintln!(
                "[balancer] WARNING: api_key for {} still has an unresolved env placeholder",
                backend.name
            );
        }
        if backend
            .telemetry_token
            .as_deref()
            .is_some_and(|token| token.contains("${"))
        {
            eprintln!(
                "[balancer] WARNING: telemetry_token for {} still has an unresolved env placeholder",
                backend.name
            );
        }
    }
    balancer.spawn_pollers();
    balancer.spawn_peer_pollers();
    balancer.spawn_usage_publisher();

    let app = Router::new()
        .route("/healthz", get(health_handler))
        .route("/health", get(health_handler))
        .route("/favicon.ico", get(|| async { StatusCode::NO_CONTENT }))
        // Without this the catch-all proxy owns "/" and a browser that opens
        // the balancer's root gets an engine's own chat page instead of the
        // dashboard (a GET "/" reserves a slot and forwards to a backend).
        .route("/", get(|| async { Redirect::to("/dashboard") }))
        .route("/index.html", get(|| async { Redirect::to("/dashboard") }))
        .route("/dashboard", get(dashboard_page))
        .route("/api/dashboard", get(dashboard_api))
        .route("/static/:name", get(static_asset))
        .route("/api/dashboards", get(dashboards_list))
        .route("/api/dashboards/default", post(dashboard_set_default))
        .route(
            "/api/dashboards/:name",
            get(dashboard_get)
                .put(dashboard_put)
                .delete(dashboard_delete),
        )
        .route("/api/fleet/queue", get(fleet_queue))
        .route("/api/live", get(live_requests_api))
        .route("/api/fleet/engines", get(fleet_engines))
        // LM Studio compatibility: its SDK health check lists /api/v0/models.
        .route("/api/v0/models", get(lmstudio_models))
        .route("/api/token-usage", get(token_usage_api))
        .route("/api/stats", get(stats_api))
        .route("/api/billing", get(billing_api))
        .route("/api/fleet/requests", get(fleet_requests))
        .route("/api/recent", get(recent_list))
        .route("/balancer/metrics", get(prometheus_metrics))
        .route("/hw/local", get(local_hw_handler))
        .route("/admin", get(admin_page))
        .route("/admin/login", post(admin_login))
        .route("/admin/logout", post(admin_logout))
        .route("/api/admin/state", get(admin_state))
        .route("/api/admin/store", get(admin_store))
        .route("/api/admin/users", get(admin_users).post(admin_user_save))
        .route(
            "/api/admin/users/:name",
            axum::routing::delete(admin_user_delete),
        )
        .route("/api/admin/tokens", post(admin_token_create))
        .route(
            "/api/admin/tokens/:id",
            axum::routing::patch(admin_token_patch).delete(admin_token_delete),
        )
        .route("/api/admin/tokens/:id/rotate", post(admin_token_rotate))
        .route("/api/admin/auth", post(admin_auth_mode))
        .route("/api/admin/model_lanes", post(admin_model_lanes))
        .route(
            "/api/admin/pricing",
            get(admin_pricing_get).post(admin_pricing_save),
        )
        .route("/api/admin/validate", post(admin_validate))
        .route("/api/admin/test", post(admin_test))
        .route("/api/admin/config", put(admin_put_config))
        .route("/api/admin/restart", post(admin_restart))
        .route("/api/admin/drain", post(admin_drain))
        .route("/api/admin/enable", post(admin_enable))
        .route("/node/:name", any(node_proxy))
        .route("/node/:name/", any(node_proxy))
        .route("/node/:name/*path", any(node_proxy))
        .route("/api/admin/pause", post(admin_pause))
        .route("/api/admin/sticky/clear", post(admin_clear_sticky))
        .route("/api/admin/backups", get(admin_backups))
        .route("/api/admin/rollback", post(admin_rollback))
        .route("/api/admin/diagnostics", get(admin_diagnostics))
        .route("/*path", any(proxy_handler))
        .fallback(any(proxy_handler))
        .layer(DefaultBodyLimit::disable())
        .with_state(Arc::clone(&balancer));

    let listener = TcpListener::bind((listen.as_str(), port)).await?;
    println!(
        "[balancer] listening on {listen}:{port} -> {}",
        balancer
            .backends()
            .iter()
            .map(|b| format!("{}={}", b.name, b.base_url))
            .collect::<Vec<_>>()
            .join(", ")
    );
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown_signal(Arc::clone(&balancer)))
    .await?;
    Ok(())
}

/// Drain in-flight requests on SIGTERM (systemctl stop/restart) instead of
/// cutting them off: each cut looks like a cancel to the engine and like
/// "upstream connection lost" to the agent, which then retries the whole turn.
async fn shutdown_signal(balancer: Arc<Balancer>) {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        use tokio::signal::unix::{signal, SignalKind};
        match signal(SignalKind::terminate()) {
            Ok(mut stream) => {
                stream.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
    println!("[balancer] shutdown signal: draining in-flight requests");
    // Stop admitting new work immediately. Existing streams finish; queued
    // requests stop waiting and return instead of occupying the drain window.
    balancer.shutting_down.store(true, Ordering::Release);
    // Wait for the requests that are already in flight. New requests receive
    // 503 balancer_draining while this future remains unresolved. At the cap
    // we resolve and let axum's graceful shutdown take over; systemd's
    // TimeoutStopSec is the final backstop — do not hard-exit here, because
    // that cuts live streams while the operator asked for a drain.
    let cap = Duration::from_secs_f64(balancer.hot().shutdown_drain_s.max(0.0));
    let started = Instant::now();
    loop {
        let left = balancer.outstanding();
        if left == 0 {
            println!(
                "[balancer] drain complete ({} finished): exiting",
                balancer.completed.load(Ordering::Acquire)
            );
            break;
        }
        if started.elapsed() >= cap {
            println!(
                "[balancer] drain window elapsed ({left} request(s) still in flight): handing off to systemd"
            );
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

#[cfg(test)]
mod tests;
