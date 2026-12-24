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
mod config;
mod dashboard;
mod fleet;
mod gate;
mod hw;
mod identity;
mod live;
mod poll;
mod proxy;
mod store;
mod telemetry;
mod usage;
use admin::*;
use backend::*;
use balancer::*;
use config::*;
use dashboard::*;
use fleet::*;
use gate::*;
use hw::*;
use identity::*;
use live::*;
use proxy::*;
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
    // startup configuration comes from it, not from the file copy.
    let mut store_handle: Option<Arc<store::Store>> = None;
    if let Some(section) = cfg.store.clone() {
        match store::Store::connect(section, &cfg).await {
            Ok(store) => {
                apply_snapshot_to_cfg(&mut cfg, &store.snapshot());
                eprintln!(
                    "[balancer] store: connected to {} as node {}",
                    store.status().bucket,
                    store.status().node_id
                );
                store_handle = Some(store);
            }
            Err(err) => eprintln!(
                "[balancer] store: {err:#}; starting from {config_path} (changes will be local)"
            ),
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
mod tests {
    use super::*;

    /// Build a test balancer and seed each backend's dynamic live capacity
    /// from a legacy fixture `default_slots` field (default 1), so routing
    /// tests do not need a mock poller.
    fn balancer_from_test_json(json: &str) -> Arc<Balancer> {
        let value: Value = serde_json::from_str(json).unwrap();
        let caps: Vec<(String, u32)> = value
            .get("backends")
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(|b| {
                        let name = b.get("name")?.as_str()?.to_string();
                        let slots =
                            b.get("default_slots").and_then(Value::as_u64).unwrap_or(1) as u32;
                        Some((name, slots))
                    })
                    .collect()
            })
            .unwrap_or_default();
        let cfg: Config = serde_json::from_value(value).unwrap();
        let balancer = Balancer::new(cfg).unwrap();
        {
            let mut states = balancer.states.try_write().unwrap();
            for (name, slots) in caps {
                if let Some(state) = states.get_mut(&name) {
                    state.requested = slots;
                    state.free = slots;
                }
            }
        }
        balancer
    }

    fn test_balancer() -> Arc<Balancer> {
        balancer_from_test_json(
            r#"{"backends":[
                {"name":"atlant","base_url":"http://atlant.test","default_slots":3},
                {"name":"zeus","base_url":"http://zeus.test","default_slots":4}
            ]}"#,
        )
    }

    fn test_balancer_with_token(token: &str) -> Arc<Balancer> {
        balancer_from_test_json(&format!(
            r#"{{"dashboard_token":"{token}","backends":[
                {{"name":"atlant","base_url":"http://atlant.test","default_slots":3}},
                {{"name":"zeus","base_url":"http://zeus.test","default_slots":4}}
            ]}}"#
        ))
    }

    async fn set(balancer: &Balancer, name: &str, free: u32, queued: u32) {
        let mut states = balancer.states.write().await;
        let state = states.get_mut(name).unwrap();
        state.up = true;
        state.free = free;
        state.queued = queued;
        state.serving = state.requested.saturating_sub(free);
    }

    /// Pick through the hard gate and release the guard again, for tests
    /// that only assert the backend choice.
    async fn pick(balancer: &Arc<Balancer>, key: Option<&str>) -> Option<String> {
        let (name, guard) = balancer.try_reserve(key, 0, None).await?;
        drop(guard);
        Some(name)
    }

    /// A peer balancer's in-flight request is visible in the engine's own
    /// /metrics, but this balancer never proxied it. It must not surface here
    /// as a live row — Routing drew those as "anonymous" lanes — only as a
    /// count (`engine_only`), and the engine's other live fields must survive.
    #[test]
    fn engine_native_rows_never_become_anonymous_live_rows() {
        let mut detail = Some(json!({
            "live": {
                "running": 2,
                "requests": [
                    {"request_id": "61fe9d34a85e", "prompt_tokens": 81606},
                    {"request_id": "0f915a73fc8c", "prompt_tokens": 40436}
                ]
            }
        }));
        let ours = vec![json!({
            "request_id": "proxy-1", "user": "sales-0", "ip": "192.168.122.248"
        })];
        let unaccounted = replace_engine_live(&mut detail, ours);
        assert_eq!(unaccounted, 1, "one engine row had no proxy row behind it");
        let live = detail.as_ref().unwrap().get("live").unwrap();
        assert_eq!(live.get("engine_only").and_then(Value::as_u64), Some(1));
        assert_eq!(live.get("running").and_then(Value::as_u64), Some(2));
        let rows = live
            .get("requests")
            .and_then(Value::as_array)
            .cloned()
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get("user").and_then(Value::as_str), Some("sales-0"));
        assert!(rows
            .iter()
            .all(|r| r.get("user").is_some() || r.get("ip").is_some()));
    }

    /// With no proxied rows at all (every request came through a peer), the
    /// engine's rows are dropped and only counted.
    #[test]
    fn engine_native_rows_are_dropped_when_nothing_was_proxied_here() {
        let mut detail = Some(json!({"live": {"requests": [{"request_id": "native-1"}]}}));
        let unaccounted = replace_engine_live(&mut detail, Vec::new());
        assert_eq!(unaccounted, 1);
        let live = detail.as_ref().unwrap().get("live").unwrap();
        assert_eq!(
            live.get("requests").and_then(Value::as_array).map(Vec::len),
            Some(0)
        );
        assert_eq!(live.get("engine_only").and_then(Value::as_u64), Some(1));
    }

    /// An engine that reported no live block gains ours instead of panicking,
    /// and its other sections are left alone.
    #[test]
    fn missing_live_block_gains_our_rows() {
        let mut detail = Some(json!({"hardware": {"cpu": 3}}));
        replace_engine_live(
            &mut detail,
            vec![json!({"request_id": "proxy-2", "user": "mgmt"})],
        );
        let live = detail.as_ref().unwrap().get("live").unwrap();
        assert_eq!(
            live.get("requests").and_then(Value::as_array).map(Vec::len),
            Some(1)
        );
        assert_eq!(live.get("engine_only").and_then(Value::as_u64), Some(0));
        assert!(detail.as_ref().unwrap().get("hardware").is_some());
    }

    #[tokio::test]
    async fn routes_to_the_backend_with_a_free_slot() {
        let balancer = test_balancer();
        set(&balancer, "atlant", 0, 0).await;
        set(&balancer, "zeus", 4, 0).await;
        assert_eq!(pick(&balancer, Some("k1")).await, Some("zeus".into()));
    }

    #[tokio::test]
    async fn keeps_the_conversation_while_it_has_room() {
        let balancer = test_balancer();
        set(&balancer, "atlant", 1, 0).await;
        set(&balancer, "zeus", 2, 0).await;
        let first = pick(&balancer, Some("k2")).await.unwrap();
        let second = pick(&balancer, Some("k2")).await.unwrap();
        assert_eq!(first, second);
    }

    #[tokio::test]
    async fn refuses_to_over_admit_a_full_backend() {
        // The core of the hard gate: every slot busy in the engine AND every
        // guard in hand -> try_reserve yields nothing; the request waits in
        // the proxy queue instead of joining an engine-side outside queue.
        let balancer = test_balancer();
        set(&balancer, "atlant", 0, 0).await; // 3/3 serving
        set(&balancer, "zeus", 0, 0).await; // 4/4 serving
        assert_eq!(pick(&balancer, None).await, None);
    }

    #[tokio::test]
    async fn a_full_backend_queues_the_request_until_a_slot_is_released() {
        let balancer = balancer_from_test_json(
            r#"{"queue_timeout_s":2.0,"poll_interval_s":0.05,
                "backends":[{"name":"only","base_url":"http://only.test","default_slots":1}]}"#,
        );
        set(&balancer, "only", 1, 0).await;

        let (name, guard) = balancer.try_reserve(None, 0, None).await.unwrap();
        assert_eq!(name, "only");
        let waiting = {
            let balancer = Arc::clone(&balancer);
            tokio::spawn(async move {
                balancer
                    .reserve_for(None, 0, None, None, false)
                    .await
                    .map(|(name, _guard)| name)
            })
        };
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            !waiting.is_finished(),
            "request must wait in the proxy queue"
        );

        drop(guard);
        let picked = tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .expect("queued request must wake on release")
            .unwrap();
        assert_eq!(picked, Some("only".into()));
    }

    #[tokio::test]
    async fn shutdown_stops_new_admissions() {
        let balancer = test_balancer();
        set(&balancer, "atlant", 3, 0).await;
        set(&balancer, "zeus", 4, 0).await;
        balancer.shutting_down.store(true, Ordering::Release);
        assert!(balancer.try_reserve(None, 0, None).await.is_none());
        balancer.shutting_down.store(false, Ordering::Release);
        assert!(balancer.try_reserve(None, 0, None).await.is_some());
    }

    #[tokio::test]
    async fn long_requests_share_a_capped_side_pool() {
        // A context_slots rule gives long contexts only part of the node:
        // the third long request waits although general slots remain, while
        // short work keeps streaming through the rest of the gate.
        let balancer = balancer_from_test_json(
            r#"{"backends":[{"name":"only","base_url":"http://only.test","default_slots":4,
                "context_slots":[{"min_tokens":20000,"slots":2}]}]}"#,
        );
        set(&balancer, "only", 4, 0).await;

        let first = balancer.try_reserve(None, 30000, None).await.unwrap();
        let second = balancer.try_reserve(None, 30000, None).await.unwrap();
        assert!(
            balancer.try_reserve(None, 30000, None).await.is_none(),
            "the side pool is full; the third long request must wait"
        );
        let short = balancer.try_reserve(None, 5000, None).await;
        assert!(short.is_some(), "short work still passes the gate");

        drop(second);
        assert!(
            balancer.try_reserve(None, 30000, None).await.is_some(),
            "releasing a long slot reopens the side pool"
        );
        drop(first);
        drop(short);
    }

    #[tokio::test]
    async fn a_long_request_falls_through_to_an_open_node() {
        // The rule shapes one node, not the fleet: with the gated node's side
        // pool full, a long request lands on the open node of the same model.
        let balancer = balancer_from_test_json(
            r#"{"backends":[
                {"name":"gated","base_url":"http://gated.test","default_slots":4,
                 "context_slots":[{"min_tokens":20000,"slots":1}]},
                {"name":"open","base_url":"http://open.test","default_slots":4}
            ]}"#,
        );
        // Nodes start `up` before their first poll; park the open node so the
        // first long request lands on the gated one deterministically.
        {
            let mut states = balancer.states.write().await;
            states.get_mut("open").unwrap().up = false;
        }
        set(&balancer, "gated", 4, 0).await;

        let (name, guard) = balancer.try_reserve(None, 30000, None).await.unwrap();
        assert_eq!(name, "gated");
        // A second node appears; the gated node still has general slots, but
        // its side pool is full, so long work must spill to the open node.
        set(&balancer, "open", 4, 0).await;
        let (name, _spill) = balancer.try_reserve(None, 30000, None).await.unwrap();
        assert_eq!(name, "open", "long work spills to the open node");
        drop(guard);
    }

    #[test]
    fn peer_health_is_parsed_into_a_fresh_view() {
        let health: Value = serde_json::from_str(
            r#"{"backends":[
                {"name":"atlant","up":true,"busy":2,"serving":2,"gate_slots":2,"max_context":262144,
                 "models":["qwen3.8-flash-next"]},
                {"name":"spark","up":false,"busy":0,"serving":0,"gate_slots":8,"max_context":196608,
                 "models":["qwen3.8-27b"]}
            ]}"#,
        )
        .unwrap();
        let view = parse_peer_health(&health, Instant::now());
        assert_eq!(view.len(), 2);
        let atlant = view.get("atlant").unwrap();
        assert!(atlant.up);
        assert_eq!(atlant.busy, 2);
        assert_eq!(atlant.gate_slots, 2);
        assert_eq!(atlant.models, vec!["qwen3.8-flash-next".to_string()]);
        assert!(!view.get("spark").unwrap().up);
        // An empty/garbage payload yields an empty view, not an error.
        assert!(parse_peer_health(&json!({}), Instant::now()).is_empty());
        assert!(parse_peer_health(&json!(null), Instant::now()).is_empty());
    }

    #[tokio::test]
    async fn a_locally_down_node_with_a_fresh_peer_view_reports_via_peer() {
        let balancer = balancer_from_test_json(
            r#"{"poll_interval_s":0.05,"peers":["http://peer.test"],
                "backends":[{"name":"n","base_url":"http://n.test","default_slots":2,"vision":true}]}"#,
        );
        // Nodes start `up` before their first poll; the peer path only
        // matters when our own view is down.
        {
            let mut states = balancer.states.write().await;
            states.get_mut("n").unwrap().up = false;
        }
        let local_up = balancer
            .states
            .read()
            .await
            .get("n")
            .map(|s| s.up)
            .unwrap_or(false);
        assert!(!balancer.up_via_peer(local_up, "n"), "no peer view yet");
        // Inject a fresh peer view.
        let view = parse_peer_health(
            &serde_json::json!({"backends":[{"name":"n","up":true,"busy":2,"serving":2,
                                             "gate_slots":2,"max_context":262144,"models":[]}]}),
            Instant::now(),
        );
        balancer
            .peer_views
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert("http://peer.test".to_string(), view);
        assert!(balancer.up_via_peer(false, "n"));
        assert_eq!(balancer.via_peer_busy(false, "n"), Some(2));
        // Once the node answers locally again, the peer view is irrelevant.
        {
            let mut states = balancer.states.write().await;
            states.get_mut("n").unwrap().up = true;
        }
        assert!(
            !balancer.up_via_peer(true, "n"),
            "a locally healthy node never reports via a peer"
        );
    }

    #[test]
    fn peer_queue_rows_are_labelled_by_node_and_skipped_when_stale() {
        let balancer = test_balancer();
        {
            let mut map = balancer
                .peer_queue
                .write()
                .unwrap_or_else(|p| p.into_inner());
            map.insert(
                "http://peer-a.test:20129".to_string(),
                PeerQueue {
                    node: "atlant".to_string(),
                    queue: 3,
                    at: Instant::now(),
                },
            );
            map.insert(
                "http://peer-b.test:20129".to_string(),
                PeerQueue {
                    node: "mira".to_string(),
                    queue: 7,
                    at: Instant::now() - Duration::from_secs(PEER_FRESH_S + 10),
                },
            );
        }
        let rows = balancer.peer_queue_snapshot();
        assert_eq!(rows.len(), 1, "a stale peer must not be listed");
        assert_eq!(rows[0]["node"], "atlant");
        assert_eq!(rows[0]["queue_waiting"], 3);
        assert_eq!(rows[0]["url"], "http://peer-a.test:20129");
    }

    #[test]
    fn media_requests_are_detected_across_api_shapes() {
        // OpenAI chat: image_url part.
        assert!(body_needs_vision(
            br#"{"model":"m","messages":[{"role":"user","content":[
                {"type":"text","text":"look"},
                {"type":"image_url","image_url":{"url":"data:image/png;base64,..."}}]}]}"#
        ));
        // Anthropic: source block inside an image part.
        assert!(body_needs_vision(
            br#"{"model":"m","messages":[{"role":"user","content":[
                {"type":"image","source":{"type":"base64","media_type":"image/png","data":"..."}}]}]}"#
        ));
        // Responses API: input_image typed part.
        assert!(body_needs_vision(
            br#"{"model":"m","input":[{"role":"user","content":[{"type":"input_image","image_url":"..."}]}]}"#
        ));
        // Plain text stays on every node.
        assert!(!body_needs_vision(
            br#"{"model":"m","messages":[{"role":"user","content":"hello"}]}"#
        ));
        // A tool-result echo that merely mentions media keys is not media.
        assert!(!body_needs_vision(
            br#"{"model":"m","messages":[
                {"role":"user","content":"text"},
                {"role":"tool","content":[{"type":"text","text":"image_url data"}]}]}"#
        ));
        assert!(!body_needs_vision(br#"not json"#));
    }

    #[tokio::test]
    async fn media_requests_land_only_on_vision_backends() {
        let balancer = balancer_from_test_json(
            r#"{"backends":[
                {"name":"vision","base_url":"http://v.test","default_slots":4,"vision":true},
                {"name":"textonly","base_url":"http://t.test","default_slots":4}
            ]}"#,
        );
        set(&balancer, "vision", 4, 0).await;
        set(&balancer, "textonly", 4, 0).await;

        let (name, guard) = balancer
            .try_reserve_for(None, 100, None, None, true)
            .await
            .unwrap();
        assert_eq!(name, "vision", "media goes to the vision-capable node");
        drop(guard);

        let (name, _g) = balancer
            .try_reserve_for(None, 100, None, None, false)
            .await
            .unwrap();
        // Text keeps flowing to whichever node is emptiest — the vision flag
        // never narrows plain requests.
        assert!(name == "vision" || name == "textonly");
        assert!(balancer.any_vision_backend().await);
    }

    #[test]
    fn vision_flag_round_trips_through_the_config() {
        let cfg: Config = serde_json::from_str(
            r#"{"backends":[
                {"name":"a","base_url":"http://a.test","default_slots":2,"vision":true},
                {"name":"b","base_url":"http://b.test","default_slots":2}
            ]}"#,
        )
        .unwrap();
        assert!(cfg.backends[0].vision);
        assert!(!cfg.backends[1].vision, "default is text-only");
    }

    #[test]
    fn context_slot_rules_are_validated() {
        let cfg: Config = serde_json::from_str(
            r#"{"backends":[{"name":"x","base_url":"http://x.test","default_slots":4,
                "context_slots":[{"min_tokens":0,"slots":2},{"min_tokens":100,"slots":9}]}]}"#,
        )
        .unwrap();
        let errors = validate_config(&cfg);
        assert!(
            errors
                .iter()
                .any(|e| e.contains("min_tokens must be at least 1")),
            "errors: {errors:?}"
        );
        assert!(
            !errors.iter().any(|e| e.contains("must not exceed")),
            "rule slots are capped at runtime against live capacity: {errors:?}"
        );
    }

    #[tokio::test]
    async fn a_busy_model_does_not_fall_through_to_a_free_other_model() {
        // A free slot on a backend that does not serve the requested model is
        // not a reason to route there: the request waits for its own model.
        let balancer = balancer_from_test_json(
            r#"{"queue_timeout_s":2.0,"poll_interval_s":0.05,"backends":[
                {"name":"a","base_url":"http://a.test","default_slots":1},
                {"name":"b","base_url":"http://b.test","default_slots":1}]}"#,
        );
        set(&balancer, "a", 1, 0).await;
        set(&balancer, "b", 1, 0).await;
        {
            let mut states = balancer.states.write().await;
            states.get_mut("a").unwrap().models = vec!["model-a".into()];
            states.get_mut("b").unwrap().models = vec!["model-b".into()];
        }

        let (name, guard) = balancer
            .try_reserve_for(None, 0, None, Some("model-a"), false)
            .await
            .unwrap();
        assert_eq!(name, "a");
        let waiting = {
            let balancer = Arc::clone(&balancer);
            tokio::spawn(async move {
                balancer
                    .reserve_for(None, 0, None, Some("model-a"), false)
                    .await
                    .map(|(name, _guard)| name)
            })
        };
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            !waiting.is_finished(),
            "a free slot for model-b must not satisfy model-a"
        );

        drop(guard);
        let picked = tokio::time::timeout(Duration::from_secs(1), waiting)
            .await
            .expect("queued request must wake on release")
            .unwrap();
        assert_eq!(picked, Some("a".into()));
    }

    #[tokio::test]
    async fn a_small_window_backend_is_skipped_for_a_long_prompt() {
        // spark serves 131K while atlant serves 512K: a near-512K dialogue
        // must never land on spark (it would take the slot and answer 400).
        let balancer = test_balancer();
        set(&balancer, "atlant", 3, 0).await;
        set(&balancer, "zeus", 4, 0).await;
        {
            let mut states = balancer.states.write().await;
            states.get_mut("zeus").unwrap().max_context = 131_072;
            states.get_mut("atlant").unwrap().max_context = 524_288;
        }
        let est = 400_000;
        let mut held = Vec::new();
        for _ in 0..3 {
            let (name, guard) = balancer.try_reserve(None, est, None).await.unwrap();
            assert_eq!(name, "atlant");
            held.push(guard);
        }
        // atlant's three slots are taken and zeus cannot hold the prompt:
        // the gate refuses instead of over-admitting either engine.
        assert!(balancer.try_reserve(None, est, None).await.is_none());
        held.pop();
        // A short prompt may use zeus again.
        let (name, g) = balancer.try_reserve(None, 1_000, None).await.unwrap();
        assert_eq!(name, "zeus");
        drop(g);
    }

    #[tokio::test]
    async fn a_vllm_backend_at_full_kv_is_treated_as_full() {
        // vLLM admits past --max-num-seqs only by preempting; at 95% KV the
        // request must wait in the proxy queue, not inside the engine.
        let balancer = balancer_from_test_json(
            r#"{"backends":[
                {"name":"atlant","base_url":"http://a.test","default_slots":1},
                {"name":"vllm","base_url":"http://v.test","default_slots":2,"kind":"vllm"}]}"#,
        );
        set(&balancer, "atlant", 1, 0).await;
        set(&balancer, "vllm", 2, 0).await;
        {
            let mut states = balancer.states.write().await;
            states.get_mut("vllm").unwrap().detail =
                Arc::new(json!({"vllm": {"kv_cache_usage": 0.95}}));
        }
        let (name, guard) = balancer.try_reserve(None, 1_000, None).await.unwrap();
        assert_eq!(name, "atlant");
        // atlant is held and vLLM's pool is full: nothing may be admitted.
        assert!(balancer.try_reserve(None, 1_000, None).await.is_none());
        // Once the pool drains the engine is selectable again.
        {
            let mut states = balancer.states.write().await;
            states.get_mut("vllm").unwrap().detail =
                Arc::new(json!({"vllm": {"kv_cache_usage": 0.40}}));
        }
        let (name, g) = balancer.try_reserve(None, 1_000, None).await.unwrap();
        assert_eq!(name, "vllm");
        drop(g);
        drop(guard);
    }

    #[tokio::test]
    async fn a_prompt_that_fits_no_window_is_refused_at_once() {
        let balancer = test_balancer();
        set(&balancer, "atlant", 1, 0).await;
        set(&balancer, "zeus", 4, 0).await;
        {
            let mut states = balancer.states.write().await;
            states.get_mut("atlant").unwrap().max_context = 262_144;
            states.get_mut("zeus").unwrap().max_context = 262_144;
        }
        assert!(!balancer.no_backend_fits(100_000).await);
        assert!(balancer.no_backend_fits(300_000).await);
        // With every backend down this is a queueing problem, not a context
        // one: the caller must still get the "waiting cannot help" path.
        {
            let mut states = balancer.states.write().await;
            states.get_mut("atlant").unwrap().up = false;
            states.get_mut("zeus").unwrap().up = false;
        }
        assert!(!balancer.no_backend_fits(300_000).await);
    }

    #[test]
    fn config_validation_rejects_unknown_kinds_and_bad_endpoints() {
        let cfg: Config = serde_json::from_str(
            r#"{"backends":[
                {"name":"a","base_url":"http://x.test","default_slots":1,"kind":"strata"},
                {"name":"a","base_url":"ftp://x","default_slots":99,"kind":"nope"},
                {"name":"u","base_url":"unix:run/x.sock","default_slots":1,"kind":"vllm"}
            ]}"#,
        )
        .unwrap();
        let joined = validate_config(&cfg).join("\n");
        assert!(joined.contains("duplicate"), "{joined}");
        assert!(joined.contains("unknown kind"), "{joined}");
        assert!(joined.contains("endpoint must be"), "{joined}");
        assert!(joined.contains("absolute"), "{joined}");
    }

    #[test]
    fn unix_endpoints_are_ipc_and_map_to_the_right_protocol() {
        let cfg: BackendCfg = serde_json::from_str(
            r#"{"name":"lm","base_url":"unix:/run/lmstudio.sock","default_slots":2,"kind":"lmstudio"}"#,
        )
        .unwrap();
        let backend = backend_from_cfg(&cfg);
        assert_eq!(backend.unix_path(), Some("/run/lmstudio.sock"));
        assert_eq!(backend.protocol(), Protocol::OpenAi);
        let cfg: BackendCfg = serde_json::from_str(
            r#"{"name":"inf","base_url":"http://127.0.0.1:8000","default_slots":1,"kind":"inference"}"#,
        )
        .unwrap();
        let backend = backend_from_cfg(&cfg);
        assert_eq!(backend.protocol(), Protocol::Strata);
        assert_eq!(backend.max_context_override, None);
    }

    #[tokio::test]
    async fn a_drained_backend_is_not_selected() {
        let balancer = test_balancer();
        set(&balancer, "atlant", 3, 0).await;
        set(&balancer, "zeus", 4, 0).await;
        balancer
            .backend("atlant")
            .unwrap()
            .draining
            .store(true, Ordering::Relaxed);
        assert_eq!(pick(&balancer, None).await, Some("zeus".into()));
        balancer
            .backend("atlant")
            .unwrap()
            .draining
            .store(false, Ordering::Relaxed);
        set(&balancer, "zeus", 0, 0).await;
        assert_eq!(pick(&balancer, None).await, Some("atlant".into()));
    }

    #[test]
    fn admin_state_masks_and_restores_secrets() {
        let original = json!({
            "dashboard_token": "tok",
            "backends": [{"name": "a", "api_key": "k1"}, {"name": "b"}]
        });
        let mut shown = original.clone();
        redact_config(&mut shown);
        assert_eq!(shown["dashboard_token"], "***");
        assert_eq!(shown["backends"][0]["api_key"], "***");
        assert!(shown["backends"][1].get("api_key").is_none());
        // An env placeholder is not a secret: keep it visible so the editor
        // round-trips it instead of writing the expanded key back to disk.
        let mut templated = json!({"backends": [{"name": "p", "api_key": "${INFERNIX_API_KEY}"}]});
        redact_config(&mut templated);
        assert_eq!(templated["backends"][0]["api_key"], "${INFERNIX_API_KEY}");
        let current = templated.clone();
        restore_secrets(&mut templated, &current);
        assert_eq!(templated["backends"][0]["api_key"], "${INFERNIX_API_KEY}");
        restore_secrets(&mut shown, &original);
        assert_eq!(shown["dashboard_token"], "tok");
        assert_eq!(shown["backends"][0]["api_key"], "k1");
        // An explicit empty value removes the secret instead of restoring it.
        let mut cleared = json!({
            "dashboard_token": "",
            "backends": [{"name": "a", "api_key": ""}]
        });
        restore_secrets(&mut cleared, &original);
        assert!(cleared.get("dashboard_token").is_none());
        assert!(cleared["backends"][0].get("api_key").is_none());
        // A new node never inherits another node's key.
        let mut fresh = json!({"backends": [{"name": "c", "api_key": "***"}]});
        restore_secrets(&mut fresh, &original);
        assert!(fresh["backends"][0].get("api_key").is_none());
    }

    #[tokio::test]
    async fn higher_priority_is_chosen_first() {
        let balancer = balancer_from_test_json(
            r#"{"backends":[
                {"name":"low","base_url":"http://a.test","default_slots":4,"priority":0},
                {"name":"high","base_url":"http://b.test","default_slots":1,"priority":10}]}"#,
        );
        set(&balancer, "low", 4, 0).await;
        set(&balancer, "high", 1, 0).await;
        assert_eq!(pick(&balancer, None).await, Some("high".into()));
        let (name, guard) = balancer.try_reserve(None, 0, None).await.unwrap();
        assert_eq!(name, "high");
        assert_eq!(pick(&balancer, None).await, Some("low".into()));
        drop(guard);
    }

    #[tokio::test]
    async fn admin_password_session_authorizes() {
        use axum::http::HeaderValue;
        let balancer = balancer_from_test_json(
            r#"{"admin_password":"secret","backends":[
                {"name":"a","base_url":"http://a.test","default_slots":1}]}"#,
        );
        let mut headers = HeaderMap::new();
        assert!(!balancer.admin_authorized(&headers).await);
        balancer
            .admin_sessions
            .write()
            .await
            .insert("sid".into(), Instant::now());
        headers.insert(
            header::COOKIE,
            HeaderValue::from_static("inference_admin=sid"),
        );
        assert!(balancer.admin_authorized(&headers).await);
    }

    #[tokio::test]
    async fn model_groups_split_tps_by_model() {
        let balancer = balancer_from_test_json(
            r#"{"backends":[
                {"name":"a","base_url":"http://a.test","default_slots":1,"label":"flash"},
                {"name":"b","base_url":"http://b.test","default_slots":1,"label":"flash"},
                {"name":"c","base_url":"http://c.test","default_slots":8,"kind":"vllm","label":"small"},
                {"name":"d","base_url":"http://d.test","default_slots":4,"label":"flash","enabled":false}]}"#,
        );
        {
            let mut states = balancer.states.write().await;
            let a = states.get_mut("a").unwrap();
            a.up = true;
            a.busy_slots = 1;
            a.detail = Arc::new(json!({
                "live": {"tok_s": 100.0, "prefill_tok_s_mean": 1000.0},
                "requests": [{"hit_rate": 0.9}, {"hit_rate": 0.8}],
                "vllm": {"kv_cache_usage": 0.2},
                "totals": {"requests": 10.0, "output_tokens": 1000.0}
            }));
            let b = states.get_mut("b").unwrap();
            b.up = false;
            b.model = Some("flash".into());
            // A down engine keeps its last metrics: they must not count.
            b.detail = Arc::new(
                json!({"live": {"tok_s": 999.0}, "totals": {"requests": 5.0, "output_tokens": 50.0}}),
            );
            let c = states.get_mut("c").unwrap();
            c.up = true;
            c.busy_slots = 3;
            c.detail = Arc::new(json!({
                "live": {"tok_s": 50.0, "prefill_tok_s_mean": 500.0},
                "vllm": {"kv_cache_usage": 0.5, "prefix_cache_queries": 100.0, "prefix_cache_hits": 30.0},
                "totals": {"requests": 4.0, "output_tokens": 400.0}
            }));
            let d = states.get_mut("d").unwrap();
            d.up = true;
            d.busy_slots = 2;
            d.detail = Arc::new(json!({"totals": {"requests": 7.0, "output_tokens": 70.0}}));
        }
        let snaps: Vec<(String, BackendState)> = {
            let states = balancer.states.read().await;
            states.iter().map(|(n, s)| (n.clone(), s.clone())).collect()
        };
        let groups = balancer.model_groups(&snaps);
        let flash = groups.iter().find(|g| g["label"] == "flash").unwrap();
        assert_eq!(flash["up"], 1);
        assert_eq!(flash["total"], 2);
        assert_eq!(flash["tps"], 100.0);
        assert_eq!(flash["busy"], 1);
        assert_eq!(flash["capacity"], 2);
        // Cumulative counters from a down engine are kept, live TPS is not;
        // a disabled node adds history but neither slots nor load.
        assert_eq!(flash["served"], 22.0);
        assert_eq!(flash["total"], 2);
        assert_eq!(flash["hit"]["kind"], "expert");
        assert!((flash["hit"]["value"].as_f64().unwrap() - 0.85).abs() < 1e-9);
        let small = groups.iter().find(|g| g["label"] == "small").unwrap();
        assert_eq!(small["tps"], 50.0);
        assert_eq!(small["capacity"], 8);
        assert_eq!(small["hit"]["kind"], "prefix");
        assert!((small["kv"].as_f64().unwrap() - 0.5).abs() < 1e-9);
    }

    #[tokio::test]
    async fn only_the_backend_serving_the_model_is_chosen() {
        let balancer = test_balancer();
        set(&balancer, "atlant", 3, 0).await;
        set(&balancer, "zeus", 4, 0).await;
        {
            let mut states = balancer.states.write().await;
            states.get_mut("atlant").unwrap().models = vec!["qwen3.8-flash-next".into()];
            states.get_mut("zeus").unwrap().models = vec!["qwen3.8-27b".into()];
        }
        let (name, guard) = balancer
            .try_reserve_for(None, 1_000, None, Some("qwen3.8-27b"), false)
            .await
            .unwrap();
        assert_eq!(name, "zeus");
        drop(guard);
        let (name, guard) = balancer
            .try_reserve_for(None, 1_000, None, Some("qwen3.8-flash-next"), false)
            .await
            .unwrap();
        assert_eq!(name, "atlant");
        drop(guard);
        assert!(balancer
            .try_reserve_for(None, 1_000, None, Some("qwen3.8-2.4T"), false)
            .await
            .is_none());
        assert!(balancer.model_served("qwen3.8-27b").await);
        assert!(!balancer.model_served("qwen3.8-2.4T").await);
        assert!(balancer
            .served_models()
            .await
            .contains(&"qwen3.8-27b".to_string()));
    }

    #[tokio::test]
    async fn an_unpolled_backend_does_not_404_its_model() {
        // Fresh process (or a poll that timed out on a busy engine): atlant
        // has answered with its list, spark has not. A request for spark's
        // model must still be let through instead of "no backend serves
        // model" — that 404 was cached by the router for 30-55 s and broke
        // every 27B role while the balancer churned.
        let balancer = test_balancer();
        set(&balancer, "atlant", 3, 0).await;
        set(&balancer, "zeus", 4, 0).await;
        {
            let mut states = balancer.states.write().await;
            states.get_mut("atlant").unwrap().models = vec!["qwen3.8-flash-next".into()];
            states.get_mut("zeus").unwrap().models.clear();
        }
        assert!(balancer.model_served("qwen3.8-27b").await);
        let (name, guard) = balancer
            .try_reserve_for(None, 1_000, None, Some("qwen3.8-27b"), false)
            .await
            .unwrap();
        assert_eq!(name, "zeus");
        drop(guard);
    }

    #[tokio::test]
    async fn a_checked_empty_backend_does_not_advertise_every_model() {
        let balancer = test_balancer();
        set(&balancer, "atlant", 3, 0).await;
        set(&balancer, "zeus", 4, 0).await;
        {
            let mut states = balancer.states.write().await;
            states.get_mut("atlant").unwrap().models = vec!["qwen3.8-flash-next".into()];
            let zeus = states.get_mut("zeus").unwrap();
            zeus.models.clear();
            zeus.checked_at = Some(Instant::now());
        }
        assert!(!balancer.model_served("qwen3.8-27b").await);
        assert!(balancer.model_served("qwen3.8-flash-next").await);
    }

    #[tokio::test]
    async fn a_display_label_is_not_a_model_alias() {
        let balancer = balancer_from_test_json(
            r#"{"backends":[
                {"name":"a","base_url":"http://a.test","default_slots":1,"label":"shared"},
                {"name":"b","base_url":"http://b.test","default_slots":1,"label":"other"}
            ]}"#,
        );
        set(&balancer, "a", 1, 0).await;
        set(&balancer, "b", 1, 0).await;
        {
            let mut states = balancer.states.write().await;
            states.get_mut("a").unwrap().models = vec!["real-a".into()];
            states.get_mut("b").unwrap().models = vec!["real-b".into()];
        }
        // The label only groups the dashboard; it must not make a backend
        // eligible for a model it does not advertise.
        assert!(balancer
            .try_reserve_for(None, 1_000, None, Some("shared"), false)
            .await
            .is_none());
        let (name, guard) = balancer
            .try_reserve_for(None, 1_000, None, Some("real-a"), false)
            .await
            .unwrap();
        assert_eq!(name, "a");
        drop(guard);
    }

    #[tokio::test]
    async fn disabled_backends_are_not_discoverable() {
        let balancer = test_balancer();
        set(&balancer, "atlant", 3, 0).await;
        set(&balancer, "zeus", 4, 0).await;
        {
            let mut states = balancer.states.write().await;
            states.get_mut("atlant").unwrap().models = vec!["atlant-model".into()];
            states.get_mut("zeus").unwrap().models = vec!["zeus-model".into()];
            states.get_mut("atlant").unwrap().max_context = 1_000;
            states.get_mut("zeus").unwrap().max_context = 100_000;
        }
        balancer
            .backend("zeus")
            .unwrap()
            .enabled
            .store(false, Ordering::Relaxed);
        assert!(balancer.model_served("atlant-model").await);
        assert!(!balancer.model_served("zeus-model").await);
        let served = balancer.served_models().await;
        assert!(served.contains(&"atlant-model".to_string()));
        assert!(!served.contains(&"zeus-model".to_string()));
        assert!(balancer
            .try_reserve_for(None, 1_000, None, Some("zeus-model"), false)
            .await
            .is_none());
        // A disabled node neither keeps the fleet "usable" nor makes a prompt
        // that no active node can hold look serviceable.
        assert_eq!(balancer.usable_count().await, 1);
        assert!(balancer.no_backend_fits(5_000).await);
    }

    #[test]
    fn env_placeholders_expand_only_when_defined() {
        fn lookup(name: &str) -> Option<String> {
            (name == "KEY").then(|| "secret".to_string())
        }
        assert_eq!(expand_env_with("Bearer ${KEY}", lookup), "Bearer secret");
        assert_eq!(expand_env_with("${KEY}-${KEY}", lookup), "secret-secret");
        assert_eq!(expand_env_with("${MISSING}", lookup), "${MISSING}");
        assert_eq!(expand_env_with("plain", lookup), "plain");
    }

    #[test]
    fn local_overrides_rewrite_the_fleet_address_for_one_host() {
        let mut cfg: Config = serde_json::from_str(
            r#"{
            "backends": [{"name":"mira","base_url":"http://10.0.44.4:8010",
                          "hw_url":"http://10.0.44.4:8099/hw",
                          "requests_url":"http://10.0.44.4:8099/requests"}],
            "local_overrides": {"mira": "http://host.docker.internal:8010"}
        }"#,
        )
        .unwrap();
        apply_local_overrides(&mut cfg);
        assert_eq!(cfg.backends[0].base_url, "http://host.docker.internal:8010");
        assert_eq!(
            cfg.backends[0].hw_url.as_deref(),
            Some("http://host.docker.internal:8099/hw")
        );
        assert_eq!(
            cfg.backends[0].requests_url.as_deref(),
            Some("http://host.docker.internal:8099/requests")
        );
        // A second pass is idempotent: the base already is the override.
        apply_local_overrides(&mut cfg);
        assert_eq!(cfg.backends[0].base_url, "http://host.docker.internal:8010");
    }

    fn seed_token(balancer: &Arc<Balancer>, token: store::TokenCfg) {
        balancer
            .tokens
            .write()
            .unwrap()
            .insert(token.hash.clone(), token);
    }

    fn bearer(value: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::AUTHORIZATION,
            format!("Bearer {value}").parse().unwrap(),
        );
        headers
    }

    fn plain_token(id: &str, secret: &str) -> store::TokenCfg {
        store::TokenCfg {
            id: id.to_string(),
            hash: hash_secret(secret),
            hint: format!("ib_…{id}"),
            enabled: true,
            ..Default::default()
        }
    }

    #[test]
    fn glob_allowlists_match_model_families() {
        assert!(glob_match("qwen3.8-*", "qwen3.8-27b"));
        assert!(glob_match("*", "anything"));
        assert!(glob_match("qwen?.8-27b", "qwen3.8-27b"));
        assert!(!glob_match("qwen3.8-27b", "qwen3.8-27b-lr"));
        assert!(!glob_match("glm-*", "qwen3.8-27b"));
    }

    #[test]
    fn utc_calendar_matches_known_dates() {
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(20_000), (2024, 10, 4));
    }

    #[tokio::test]
    async fn an_unknown_token_is_rejected_even_in_open_mode() {
        let balancer = test_balancer();
        let error = balancer.identify(&bearer("nope")).unwrap_err();
        assert_eq!(error.status(), StatusCode::UNAUTHORIZED);
        // No token at all is fine while auth is open.
        assert!(balancer.identify(&HeaderMap::new()).unwrap().is_none());
    }

    #[tokio::test]
    async fn token_mode_requires_a_token() {
        let balancer = test_balancer();
        balancer.hot.write().unwrap().auth_mode = "token".to_string();
        let error = balancer.identify(&HeaderMap::new()).unwrap_err();
        assert_eq!(error.status(), StatusCode::UNAUTHORIZED);
        seed_token(&balancer, plain_token("t1", "secret-1"));
        let identity = balancer.identify(&bearer("secret-1")).unwrap().unwrap();
        assert_eq!(identity.token.id, "t1");
    }

    #[tokio::test]
    async fn a_disabled_token_or_user_is_forbidden() {
        let balancer = test_balancer();
        let mut token = plain_token("t1", "secret-1");
        token.enabled = false;
        seed_token(&balancer, token);
        assert_eq!(
            balancer.identify(&bearer("secret-1")).unwrap_err().status(),
            StatusCode::FORBIDDEN
        );

        let mut token = plain_token("t2", "secret-2");
        token.user = Some("alice".to_string());
        seed_token(&balancer, token);
        balancer.users.write().unwrap().insert(
            "alice".to_string(),
            store::UserCfg {
                name: "alice".to_string(),
                enabled: false,
                ..Default::default()
            },
        );
        assert_eq!(
            balancer.identify(&bearer("secret-2")).unwrap_err().status(),
            StatusCode::FORBIDDEN
        );
    }

    #[tokio::test]
    async fn model_allowlist_limits_a_token() {
        let balancer = test_balancer();
        let mut token = plain_token("t1", "secret-1");
        token.models = vec!["qwen3.8-27b".to_string()];
        seed_token(&balancer, token);
        let identity = balancer.identify(&bearer("secret-1")).unwrap().unwrap();
        assert!(balancer.admit(&identity, Some("qwen3.8-27b")).is_ok());
        let error = balancer
            .admit(&identity, Some("qwen3.8-flash-next"))
            .unwrap_err();
        assert_eq!(error.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn rpm_limit_counts_requests_in_the_window() {
        let balancer = test_balancer();
        let mut token = plain_token("t1", "secret-1");
        token.rpm = Some(2);
        seed_token(&balancer, token);
        let identity = balancer.identify(&bearer("secret-1")).unwrap().unwrap();
        assert!(balancer.admit(&identity, None).is_ok());
        assert!(balancer.admit(&identity, None).is_ok());
        assert_eq!(
            balancer.admit(&identity, None).unwrap_err().status(),
            StatusCode::TOO_MANY_REQUESTS
        );
    }

    #[tokio::test]
    async fn concurrency_limit_uses_a_cas_slot() {
        let balancer = test_balancer();
        let mut token = plain_token("t1", "secret-1");
        token.concurrency = Some(1);
        seed_token(&balancer, token);
        let identity = balancer.identify(&bearer("secret-1")).unwrap().unwrap();
        assert!(balancer.admit(&identity, None).is_ok());
        let cap = LaneCap {
            subject: "c:t1".to_string(),
            pool: "all".to_string(),
            cap: 1,
            source: "concurrency",
        };
        let first = balancer.acquire_one_lane(&cap).await.unwrap();
        // The second parallel request cannot pass the same limit of one.
        assert!(balancer.acquire_one_lane(&cap).await.is_none());
        drop(first);
        assert!(balancer.acquire_one_lane(&cap).await.is_some());
    }

    async fn acquire(
        balancer: &Balancer,
        identity: Option<&Identity>,
        ip: Option<&str>,
        model: Option<&str>,
    ) -> Result<Vec<ModelLaneSlot>, LaneBlock> {
        balancer.try_acquire_model_lanes(identity, ip, model).await
    }

    #[tokio::test]
    async fn model_lane_defaults_are_per_user_and_model() {
        let balancer = test_balancer();
        {
            let mut hot = balancer.hot.write().unwrap();
            hot.model_lanes.insert("auto-medium".to_string(), 1);
            hot.model_lanes_default = Some(2);
        }
        let mut token = plain_token("t1", "secret-1");
        token.user = Some("alice".to_string());
        seed_token(&balancer, token);
        balancer.users.write().unwrap().insert(
            "alice".to_string(),
            store::UserCfg {
                name: "alice".to_string(),
                enabled: true,
                ..Default::default()
            },
        );
        let identity = balancer.identify(&bearer("secret-1")).unwrap().unwrap();

        // auto-medium allows one lane, a second request is blocked.
        let first = acquire(&balancer, Some(&identity), None, Some("auto-medium"))
            .await
            .unwrap();
        assert_eq!(first.len(), 1);
        assert!(matches!(
            acquire(&balancer, Some(&identity), None, Some("auto-medium")).await,
            Err(LaneBlock { cap: 1, .. })
        ));
        // The default for unlisted models is two lanes.
        let a = acquire(&balancer, Some(&identity), None, Some("auto-big"))
            .await
            .unwrap();
        let b = acquire(&balancer, Some(&identity), None, Some("auto-big"))
            .await
            .unwrap();
        assert_eq!(a.len() + b.len(), 2);
        assert!(acquire(&balancer, Some(&identity), None, Some("auto-big"))
            .await
            .is_err());
        // Releasing a lane lets the next request in.
        drop(first);
        assert!(
            acquire(&balancer, Some(&identity), None, Some("auto-medium"))
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn user_lane_map_overrides_the_fleet_default() {
        let balancer = test_balancer();
        balancer
            .hot
            .write()
            .unwrap()
            .model_lanes
            .insert("auto-medium".to_string(), 2);
        let mut token = plain_token("t1", "secret-1");
        token.user = Some("alice".to_string());
        seed_token(&balancer, token);
        let mut lanes = BTreeMap::new();
        lanes.insert("auto-medium".to_string(), 1);
        balancer.users.write().unwrap().insert(
            "alice".to_string(),
            store::UserCfg {
                name: "alice".to_string(),
                enabled: true,
                model_lanes: Some(lanes),
                ..Default::default()
            },
        );
        let identity = balancer.identify(&bearer("secret-1")).unwrap().unwrap();
        let held = acquire(&balancer, Some(&identity), None, Some("auto-medium"))
            .await
            .unwrap();
        assert_eq!(held.len(), 1);
        // The user's 1 replaces the fleet's 2.
        assert!(
            acquire(&balancer, Some(&identity), None, Some("auto-medium"))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn zero_in_the_user_map_removes_the_fleet_cap() {
        let balancer = test_balancer();
        balancer
            .hot
            .write()
            .unwrap()
            .model_lanes
            .insert("auto-medium".to_string(), 2);
        let mut token = plain_token("t1", "secret-1");
        token.user = Some("alice".to_string());
        seed_token(&balancer, token);
        let mut lanes = BTreeMap::new();
        lanes.insert("auto-medium".to_string(), 0);
        balancer.users.write().unwrap().insert(
            "alice".to_string(),
            store::UserCfg {
                name: "alice".to_string(),
                enabled: true,
                model_lanes: Some(lanes),
                ..Default::default()
            },
        );
        let identity = balancer.identify(&bearer("secret-1")).unwrap().unwrap();
        // An explicit 0 stops the fallback: no guard at all for this user.
        assert!(
            acquire(&balancer, Some(&identity), None, Some("auto-medium"))
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn a_fleet_total_cap_is_shared_by_all_users() {
        let balancer = test_balancer();
        balancer
            .hot
            .write()
            .unwrap()
            .model_lanes_total
            .insert("auto-medium".to_string(), 1);
        for (user, secret) in [("alice", "secret-a"), ("bob", "secret-b")] {
            let mut token = plain_token(&format!("t-{user}"), secret);
            token.user = Some(user.to_string());
            seed_token(&balancer, token);
            balancer.users.write().unwrap().insert(
                user.to_string(),
                store::UserCfg {
                    name: user.to_string(),
                    enabled: true,
                    ..Default::default()
                },
            );
        }
        let alice = balancer.identify(&bearer("secret-a")).unwrap().unwrap();
        let bob = balancer.identify(&bearer("secret-b")).unwrap().unwrap();
        // The fleet total is one counter for the model: alice's lane blocks
        // bob even though neither has a personal cap.
        let held = acquire(&balancer, Some(&alice), None, Some("auto-medium"))
            .await
            .unwrap();
        assert_eq!(held.len(), 1);
        assert!(acquire(&balancer, Some(&bob), None, Some("auto-medium"))
            .await
            .is_err());
        drop(held);
        assert!(acquire(&balancer, Some(&bob), None, Some("auto-medium"))
            .await
            .is_ok());
    }

    #[tokio::test]
    async fn anonymous_callers_get_the_fleet_default_per_ip() {
        let balancer = test_balancer();
        {
            let mut hot = balancer.hot.write().unwrap();
            hot.model_lanes.insert("auto-medium".to_string(), 1);
        }
        let first = acquire(&balancer, None, Some("10.0.0.5"), Some("auto-medium"))
            .await
            .unwrap();
        assert_eq!(first.len(), 1);
        assert!(matches!(
            acquire(&balancer, None, Some("10.0.0.5"), Some("auto-medium")).await,
            Err(LaneBlock { cap: 1, .. })
        ));
        // Another address has its own pool.
        assert!(
            acquire(&balancer, None, Some("10.0.0.6"), Some("auto-medium"))
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn a_request_without_a_model_hits_the_fleet_default() {
        let balancer = test_balancer();
        balancer.hot.write().unwrap().model_lanes_default = Some(1);
        let mut token = plain_token("t1", "secret-1");
        token.user = Some("alice".to_string());
        seed_token(&balancer, token);
        balancer.users.write().unwrap().insert(
            "alice".to_string(),
            store::UserCfg {
                name: "alice".to_string(),
                enabled: true,
                ..Default::default()
            },
        );
        let identity = balancer.identify(&bearer("secret-1")).unwrap().unwrap();
        let first = acquire(&balancer, Some(&identity), None, None)
            .await
            .unwrap();
        assert_eq!(first.len(), 1);
        assert!(acquire(&balancer, Some(&identity), None, None)
            .await
            .is_err());
    }

    #[tokio::test]
    async fn token_lane_cap_is_tighter_and_aliases_share_the_pool() {
        let balancer = balancer_from_test_json(
            r#"{"backends":[{"name":"spark","base_url":"http://spark.test","default_slots":4,
                "models":["Qwen4-35B-A3B-NVFP4"],
                "model_map":{"Qwen4-35B-A3B-NVFP4":"auto-medium"}}]}"#,
        );
        balancer
            .hot
            .write()
            .unwrap()
            .model_lanes
            .insert("auto-medium".to_string(), 3);
        let mut token = plain_token("t1", "secret-1");
        token.user = Some("alice".to_string());
        let mut lanes = BTreeMap::new();
        lanes.insert("auto-medium".to_string(), 1);
        token.model_lanes = Some(lanes);
        seed_token(&balancer, token);
        balancer.users.write().unwrap().insert(
            "alice".to_string(),
            store::UserCfg {
                name: "alice".to_string(),
                enabled: true,
                ..Default::default()
            },
        );
        let identity = balancer.identify(&bearer("secret-1")).unwrap().unwrap();
        // The token's own cap (1) is tighter than the fleet's 3: the guards
        // are the token lane plus the user lane, and both are held.
        let held = acquire(&balancer, Some(&identity), None, Some("auto-medium"))
            .await
            .unwrap();
        assert!(!held.is_empty());
        assert!(
            acquire(&balancer, Some(&identity), None, Some("auto-medium"))
                .await
                .is_err()
        );
        // The display id maps to the same canonical model, so it hits the
        // same lane pool instead of bypassing the cap.
        assert!(acquire(
            &balancer,
            Some(&identity),
            None,
            Some("Qwen4-35B-A3B-NVFP4")
        )
        .await
        .is_err());
    }

    #[tokio::test]
    async fn strates_aliases_share_a_pool_through_the_backend_label() {
        let balancer = balancer_from_test_json(
            r#"{"backends":[{"name":"zeus","base_url":"http://zeus.test","default_slots":4,
                "label":"Flash-Next"}]}"#,
        );
        {
            let mut states = balancer.states.write().await;
            states.get_mut("zeus").unwrap().models = vec![
                "auto-big".to_string(),
                "qwen3.8-flash-next".to_string(),
                "Qwen3.8-Flash-Next-Abliterated-IQ3_S".to_string(),
            ];
        }
        balancer
            .hot
            .write()
            .unwrap()
            .model_lanes
            .insert("auto-big".to_string(), 1);
        let mut token = plain_token("t1", "secret-1");
        token.user = Some("alice".to_string());
        seed_token(&balancer, token);
        balancer.users.write().unwrap().insert(
            "alice".to_string(),
            store::UserCfg {
                name: "alice".to_string(),
                enabled: true,
                ..Default::default()
            },
        );
        let identity = balancer.identify(&bearer("secret-1")).unwrap().unwrap();
        let held = acquire(&balancer, Some(&identity), None, Some("auto-big"))
            .await
            .unwrap();
        assert_eq!(held.len(), 1);
        // An engine alias must not become a second lane pool.
        assert!(
            acquire(&balancer, Some(&identity), None, Some("qwen3.8-flash-next"))
                .await
                .is_err()
        );
        assert!(acquire(
            &balancer,
            Some(&identity),
            None,
            Some("Qwen3.8-Flash-Next-Abliterated-IQ3_S")
        )
        .await
        .is_err());
    }

    #[tokio::test]
    async fn a_lane_waiter_is_woken_when_the_lane_frees() {
        let balancer = test_balancer();
        for backend in ["atlant", "zeus"] {
            set(&balancer, backend, 1, 0).await;
        }
        {
            let mut hot = balancer.hot.write().unwrap();
            hot.model_lanes.insert("auto-medium".to_string(), 1);
            hot.queue_timeout_s = 2.0;
        }
        let mut token = plain_token("t1", "secret-1");
        token.user = Some("alice".to_string());
        seed_token(&balancer, token);
        balancer.users.write().unwrap().insert(
            "alice".to_string(),
            store::UserCfg {
                name: "alice".to_string(),
                enabled: true,
                ..Default::default()
            },
        );
        let identity = balancer.identify(&bearer("secret-1")).unwrap().unwrap();
        let first = admit_with_lanes(
            &balancer,
            Some(&identity),
            None,
            Some("auto-medium"),
            None,
            10,
            false,
            None,
            None,
        )
        .await;
        let first = match first {
            Ok(done) => done,
            Err(reason) => panic!("the first request was not admitted: {reason:?}"),
        };
        let waiting = Arc::clone(&balancer);
        let task = tokio::spawn(async move {
            let identity = waiting.identify(&bearer("secret-1")).unwrap().unwrap();
            let started = Instant::now();
            let result = admit_with_lanes(
                &waiting,
                Some(&identity),
                None,
                Some("auto-medium"),
                None,
                10,
                false,
                None,
                None,
            )
            .await;
            (result.is_ok(), started.elapsed())
        });
        // Let the second request reach the lane wait, then free the lane.
        tokio::time::sleep(Duration::from_millis(150)).await;
        drop(first);
        let (admitted, elapsed) = task.await.unwrap();
        assert!(
            admitted,
            "the parked request was not admitted after a lane freed"
        );
        assert!(elapsed < Duration::from_secs(2));
    }

    #[tokio::test]
    async fn a_parked_request_times_out_with_a_lane_reason() {
        let balancer = test_balancer();
        for backend in ["atlant", "zeus"] {
            set(&balancer, backend, 1, 0).await;
        }
        {
            let mut hot = balancer.hot.write().unwrap();
            hot.model_lanes.insert("auto-medium".to_string(), 1);
            hot.queue_timeout_s = 0.2;
        }
        let mut token = plain_token("t1", "secret-1");
        token.user = Some("alice".to_string());
        seed_token(&balancer, token);
        balancer.users.write().unwrap().insert(
            "alice".to_string(),
            store::UserCfg {
                name: "alice".to_string(),
                enabled: true,
                ..Default::default()
            },
        );
        let identity = balancer.identify(&bearer("secret-1")).unwrap().unwrap();
        let _first = admit_with_lanes(
            &balancer,
            Some(&identity),
            None,
            Some("auto-medium"),
            None,
            10,
            false,
            None,
            None,
        )
        .await
        .unwrap();
        let second = admit_with_lanes(
            &balancer,
            Some(&identity),
            None,
            Some("auto-medium"),
            None,
            10,
            false,
            None,
            None,
        )
        .await;
        assert!(matches!(
            second,
            Err(WaitReason::Lanes(LaneBlock { cap: 1, .. }))
        ));
    }

    #[test]
    fn lane_store_policy_is_a_validated_setting() {
        let body: ModelLanesBody = serde_json::from_str(
            r#"{"models":{},"totals":{},"policy":"closed","default":0,"total_default":0}"#,
        )
        .unwrap();
        assert_eq!(body.policy.as_deref(), Some("closed"));
        let body: ModelLanesBody =
            serde_json::from_str(r#"{"models":{},"totals":{},"policy":"local"}"#).unwrap();
        assert_eq!(body.policy.as_deref(), Some("local"));
    }

    #[test]
    fn user_body_keeps_lanes_absent_and_clears_on_null() {
        let body: UserBody = serde_json::from_str(r#"{"name":"alice"}"#).unwrap();
        assert!(body.model_lanes.is_none());
        let body: UserBody =
            serde_json::from_str(r#"{"name":"alice","model_lanes":null}"#).unwrap();
        assert!(matches!(body.model_lanes, Some(None)));
        let body: UserBody = serde_json::from_str(r#"{"name":"alice","model_lanes":{}}"#).unwrap();
        assert!(matches!(body.model_lanes, Some(Some(map)) if map.is_empty()));
    }

    #[tokio::test]
    async fn daily_quota_sums_this_nodes_usage() {
        let balancer = test_balancer();
        let mut token = plain_token("t1", "secret-1");
        token.daily_tokens = Some(100);
        seed_token(&balancer, token);
        let identity = balancer.identify(&bearer("secret-1")).unwrap().unwrap();
        assert!(balancer.admit(&identity, None).is_ok());
        balancer.usage_local.write().unwrap().insert(
            format!("t1.{}", utc_day()),
            store::Usage {
                prompt: 60,
                completion: 50,
                requests: 1,
            },
        );
        assert_eq!(
            balancer.admit(&identity, None).unwrap_err().status(),
            StatusCode::TOO_MANY_REQUESTS
        );
    }

    #[test]
    fn client_ip_prefers_forwarded_for_only_when_trusted() {
        let mut headers = HeaderMap::new();
        headers.insert("x-forwarded-for", "1.2.3.4, 5.6.7.8".parse().unwrap());
        let peer: std::net::SocketAddr = "127.0.0.1:5555".parse().unwrap();
        assert_eq!(
            client_ip(&headers, Some(peer), false).as_deref(),
            Some("127.0.0.1")
        );
        assert_eq!(
            client_ip(&headers, Some(peer), true).as_deref(),
            Some("1.2.3.4")
        );
        assert!(client_ip(&HeaderMap::new(), None, true).is_none());
    }

    #[tokio::test]
    async fn a_token_backend_allowlist_filters_the_gate() {
        let balancer = balancer_from_test_json(
            r#"{"backends":[{"name":"a","base_url":"http://127.0.0.1:1"},
                             {"name":"b","base_url":"http://127.0.0.1:2"}]}"#,
        );
        let allow: HashSet<String> = ["b".to_string()].into_iter().collect();
        let (name, _guard) = balancer
            .try_reserve_for_with(None, 0, None, None, false, Some(&allow))
            .await
            .expect("b has a free slot");
        assert_eq!(name, "b");
        let empty: HashSet<String> = HashSet::new();
        assert!(balancer
            .try_reserve_for_with(None, 0, None, None, false, Some(&empty))
            .await
            .is_none());
    }

    #[test]
    fn a_cloud_node_carries_a_static_catalog_and_a_model_map() {
        let cfg: Config = serde_json::from_str(
            r#"{"backends":[{"name":"cloud","kind":"cloud","base_url":"https://api.example.com",
                             "cloud":true,"models":["qwen3.8-flash-next"],
                             "model_map":{"qwen3.8-flash-next":"vendor/model-v1"}}]}"#,
        )
        .unwrap();
        assert!(
            validate_config(&cfg).is_empty(),
            "{:?}",
            validate_config(&cfg)
        );
        let backend = backend_from_cfg(&cfg.backends[0]);
        assert!(backend.cloud);
        assert_eq!(backend.static_models, vec!["qwen3.8-flash-next"]);
        assert_eq!(
            backend
                .model_map
                .get("qwen3.8-flash-next")
                .map(String::as_str),
            Some("vendor/model-v1")
        );
        // Unknown kinds are still rejected; cloud is not a licence for typos.
        let bad: Config = serde_json::from_str(
            r#"{"backends":[{"name":"x","kind":"clod","base_url":"http://h:1"}]}"#,
        )
        .unwrap();
        assert!(!validate_config(&bad).is_empty());
    }

    #[test]
    fn model_map_rewrites_only_mapped_models() {
        let map: HashMap<String, String> = [(
            "qwen3.8-flash-next".to_string(),
            "vendor/model-v1".to_string(),
        )]
        .into_iter()
        .collect();
        let body = br#"{"model":"qwen3.8-flash-next","messages":[]}"#;
        let rewritten = remap_model_body(body, &map).expect("mapped");
        let value: Value = serde_json::from_slice(&rewritten).unwrap();
        assert_eq!(value["model"], "vendor/model-v1");
        // Unmapped model and a non-JSON body are passed through untouched.
        assert!(remap_model_body(br#"{"model":"other"}"#, &map).is_none());
        assert!(remap_model_body(b"not json", &map).is_none());
        assert!(remap_model_body(body, &HashMap::new()).is_none());
    }

    #[test]
    fn url_host_port_defaults_by_scheme() {
        assert_eq!(
            url_host_port("https://api.example.com/v1"),
            Some(("api.example.com".to_string(), 443))
        );
        assert_eq!(
            url_host_port("http://10.0.44.10:8095"),
            Some(("10.0.44.10".to_string(), 8095))
        );
        assert_eq!(url_host_port("unix:/run/x.sock"), None);
    }

    #[test]
    fn telemetry_token_is_redacted_and_restored() {
        let mut current = json!({
            "backends": [{"name": "spark", "telemetry_token": "s3cret"}]
        });
        let mut redacted = current.clone();
        redact_config(&mut redacted);
        assert_eq!(redacted["backends"][0]["telemetry_token"], "***");

        let mut incoming = json!({
            "backends": [{"name": "spark", "telemetry_token": "***"}]
        });
        restore_secrets(&mut incoming, &current);
        assert_eq!(incoming["backends"][0]["telemetry_token"], "s3cret");

        current["backends"][0]["telemetry_token"] = json!("${SPARK_TELEMETRY_TOKEN}");
        let mut placeholder = current.clone();
        redact_config(&mut placeholder);
        assert_eq!(
            placeholder["backends"][0]["telemetry_token"],
            "${SPARK_TELEMETRY_TOKEN}"
        );
    }

    #[test]
    fn unified_memory_is_tri_state() {
        let balancer = balancer_from_test_json(
            r#"{"backends":[
                {"name":"auto","base_url":"http://a.test"},
                {"name":"on","base_url":"http://b.test","unified_memory":true},
                {"name":"off","base_url":"http://c.test","unified_memory":false}
            ]}"#,
        );
        assert_eq!(balancer.backend("auto").unwrap().unified_memory, None);
        assert_eq!(balancer.backend("on").unwrap().unified_memory, Some(true));
        assert_eq!(balancer.backend("off").unwrap().unified_memory, Some(false));
    }

    #[test]
    fn incoming_authorization_is_not_forwarded() {
        let request = axum::http::Request::builder()
            .header(header::AUTHORIZATION, "Bearer client-key")
            .header("x-conversation-id", "c1")
            .body(())
            .unwrap();
        let (parts, _) = request.into_parts();
        let headers = forwarded_headers(&parts);
        assert!(!headers.contains_key(header::AUTHORIZATION));
        assert_eq!(headers.get("x-conversation-id").unwrap(), "c1");
    }

    #[test]
    fn request_model_is_read_from_the_body() {
        assert_eq!(
            body_model(br#"{"model":"qwen3.8-27b","messages":[]}"#).as_deref(),
            Some("qwen3.8-27b")
        );
        assert_eq!(body_model(br#"{"messages":[]}"#), None);
        assert_eq!(body_model(br#"not json"#), None);
    }

    #[tokio::test]
    async fn an_overflowing_backend_is_not_reselected() {
        // After the engine itself reported a context overflow the retry must
        // go elsewhere, even when that engine has a free slot.
        let balancer = test_balancer();
        set(&balancer, "atlant", 3, 0).await;
        set(&balancer, "zeus", 4, 0).await;
        let (name, g) = balancer
            .try_reserve(None, 1_000, Some("atlant"))
            .await
            .unwrap();
        assert_eq!(name, "zeus");
        drop(g);
    }

    #[tokio::test]
    async fn reservations_gate_the_slot_count_exactly() {
        // atlant has 3 slots and zeus is full: exactly three concurrent
        // reservations succeed, the fourth one is refused while no guard
        // drops — no request can ever reach the engine over its slots.
        let balancer = test_balancer();
        set(&balancer, "atlant", 3, 0).await; // empty (3 slots)
        set(&balancer, "zeus", 0, 0).await; // full
        let mut held = Vec::new();
        for _ in 0..3 {
            let (name, guard) = balancer.try_reserve(None, 0, None).await.unwrap();
            assert_eq!(name, "atlant");
            held.push(guard);
        }
        assert!(balancer.try_reserve(None, 0, None).await.is_none());
        held.pop();
        let (name, g) = balancer.try_reserve(None, 0, None).await.unwrap();
        assert_eq!(name, "atlant");
        drop(g);
    }

    #[tokio::test]
    async fn pinned_conversation_moves_when_its_backend_is_full() {
        // The 26.10 atlant incident as a regression: a conversation pinned to
        // a backend whose slots are all taken must not queue behind them —
        // it goes to the backend with a free slot (losing its checkpoint).
        let balancer = test_balancer();
        set(&balancer, "atlant", 1, 0).await; // 2/3: has room now
        set(&balancer, "zeus", 0, 0).await;
        let first = pick(&balancer, Some("k9")).await.unwrap();
        assert_eq!(first, "atlant"); // only atlant had room
                                     // atlant fills up completely; zeus gets a free slot.
        {
            let mut states = balancer.states.write().await;
            let a = states.get_mut("atlant").unwrap();
            a.serving = 3;
            a.free = 0;
            let z = states.get_mut("zeus").unwrap();
            z.serving = 3;
            z.free = 1;
        }
        assert_eq!(pick(&balancer, Some("k9")).await, Some("zeus".into()));
    }

    #[tokio::test]
    async fn skips_a_down_backend() {
        let balancer = test_balancer();
        set(&balancer, "atlant", 3, 0).await;
        set(&balancer, "zeus", 4, 0).await;
        {
            let mut states = balancer.states.write().await;
            states.get_mut("zeus").unwrap().up = false;
        }
        assert_eq!(pick(&balancer, Some("k5")).await, Some("atlant".into()));
    }

    #[test]
    fn conversation_key_is_stable_across_turns() {
        let first = br#"{"model":"m","messages":[{"role":"system","content":"sys"},{"role":"user","content":"hello"}]}"#;
        let later = br#"{"model":"m","messages":[{"role":"system","content":"sys"},{"role":"user","content":"hello"},{"role":"assistant","content":"hi"},{"role":"user","content":"next"}]}"#;
        assert_eq!(
            conversation_key(&HeaderMap::new(), first),
            conversation_key(&HeaderMap::new(), later)
        );
    }

    #[test]
    fn conversation_key_separates_conversations() {
        let a = br#"{"model":"m","messages":[{"role":"user","content":"one"}]}"#;
        let b = br#"{"model":"m","messages":[{"role":"user","content":"two"}]}"#;
        assert_ne!(
            conversation_key(&HeaderMap::new(), a),
            conversation_key(&HeaderMap::new(), b)
        );
    }

    #[test]
    fn explicit_session_header_wins() {
        let mut headers = HeaderMap::new();
        headers.insert("x-session-id", "s1".parse().unwrap());
        assert_eq!(conversation_key(&headers, b"{}"), Some("h:s1".to_string()));
    }

    #[test]
    fn dashboard_token_is_compared_safely() {
        assert!(token_matches("s3cret", "s3cret"));
        assert!(!token_matches("s3cret", "s3cres"));
    }

    #[test]
    fn dashboard_auth_accepts_bearer_cookie_and_header() {
        let balancer = test_balancer_with_token("s3cret");
        let mut headers = HeaderMap::new();
        assert!(!dashboard_allowed(&balancer, &headers));
        headers.insert(header::AUTHORIZATION, "Bearer s3cret".parse().unwrap());
        assert!(dashboard_allowed(&balancer, &headers));
        let mut cookie = HeaderMap::new();
        cookie.insert(
            header::COOKIE,
            "a=1; strata_dashboard=s3cret; b=2".parse().unwrap(),
        );
        assert!(dashboard_allowed(&balancer, &cookie));
        let mut direct = HeaderMap::new();
        direct.insert("x-dashboard-token", "s3cret".parse().unwrap());
        assert!(dashboard_allowed(&balancer, &direct));
        let mut wrong = HeaderMap::new();
        wrong.insert("x-dashboard-token", "nope".parse().unwrap());
        assert!(!dashboard_allowed(&balancer, &wrong));
    }

    #[test]
    fn open_dashboard_needs_no_token() {
        let balancer = test_balancer();
        assert!(dashboard_allowed(&balancer, &HeaderMap::new()));
    }

    /// The health payload must not read `states` twice: tokio's RwLock is fair,
    /// so a writer queued between a held read and a nested read deadlocks the
    /// whole process. This reproduces the shape (readers + a queued writer in a
    /// tight loop) and fails by timeout if the nesting comes back.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn health_survives_readers_and_a_queued_writer() {
        let balancer = test_balancer();
        let mut tasks = Vec::new();
        // Readers of the health payload and writers of the poller's shape race
        // for the same fair lock, which is what deadlocked in production.
        for _ in 0..8 {
            let balancer = Arc::clone(&balancer);
            tasks.push(tokio::spawn(async move {
                for _ in 0..120 {
                    let _ = balancer.health().await;
                    tokio::task::yield_now().await;
                }
            }));
        }
        for _ in 0..4 {
            let balancer = Arc::clone(&balancer);
            tasks.push(tokio::spawn(async move {
                for _ in 0..600 {
                    {
                        let mut states = balancer.states.write().await;
                        if let Some(state) = states.get_mut("atlant") {
                            state.busy_slots = 1;
                        }
                    }
                    tokio::task::yield_now().await;
                }
            }));
        }
        for task in tasks {
            tokio::time::timeout(Duration::from_secs(10), task)
                .await
                .expect("health() deadlocked behind a queued writer")
                .unwrap();
        }
    }

    #[tokio::test]
    async fn a_restart_continues_the_usage_counters_from_the_store() {
        let balancer = test_balancer(); // no store: store_node_id() is empty
        let mut snapshot = store::Snapshot::default();
        snapshot.usage.insert(
            "usage.self.aaa.2026-11-19".to_string(),
            store::Usage {
                prompt: 500,
                completion: 50,
                requests: 5,
            },
        );
        balancer.seed_usage_from_snapshot(&snapshot);
        assert!(
            balancer.usage_local.read().unwrap().is_empty(),
            "without a node id nothing is seeded"
        );

        // With a node id the own counters are restored and keep counting up.
        let mut cfg: Config = serde_json::from_str(
            r#"{"backends":[{"name":"n","base_url":"http://n.test","default_slots":1}]}"#,
        )
        .unwrap();
        cfg.store = Some(store::StoreSection {
            servers: vec!["nats://127.0.0.1:4222".to_string()],
            user: None,
            password: None,
            bucket: "ib-config".to_string(),
            node_id: Some("atlant".to_string()),
            seed_from_config: false,
            cache_path: None,
            replicas: None,
        });
        let balancer = Balancer::new(cfg).unwrap();
        let mut snapshot = store::Snapshot::default();
        snapshot.usage.insert(
            "usage.atlant.aaa.2026-11-19".to_string(),
            store::Usage {
                prompt: 500,
                completion: 50,
                requests: 5,
            },
        );
        snapshot.usage.insert(
            "usage.zeus.aaa.2026-11-19".to_string(),
            store::Usage {
                prompt: 999,
                completion: 1,
                requests: 1,
            },
        );
        balancer.seed_usage_from_snapshot(&snapshot);
        {
            let local = balancer.usage_local.read().unwrap();
            let own = local.get("aaa.2026-11-19").expect("own counter seeded");
            assert_eq!(own.prompt, 500, "only this node's keys are seeded");
            assert_eq!(own.requests, 5);
        }
        balancer
            .usage_local
            .write()
            .unwrap()
            .entry("aaa.2026-11-19".to_string())
            .or_default()
            .add(100, 10);
        let local = balancer.usage_local.read().unwrap();
        assert_eq!(local.get("aaa.2026-11-19").unwrap().prompt, 600);
    }

    #[test]
    fn token_usage_sums_the_fleet_and_ignores_other_windows() {
        let mut snapshot = store::Snapshot::default();
        let day = "2026-11-19";
        let month = "2026-11";
        for (node, token, window, prompt, completion, requests) in [
            ("atlant", "aaa", day, 100u64, 10u64, 2u64),
            ("zeus", "aaa", day, 50, 5, 1),
            ("atlant", "bbb", day, 7, 0, 1),
            // a different window must not leak into "today"
            ("atlant", "aaa", month, 1000, 100, 9),
            // a node name with a slug hash must still resolve to the token
            ("mira_mac_studio-d1c49fd4", "aaa", day, 3, 1, 1),
        ] {
            snapshot.usage.insert(
                format!("usage.{node}.{token}.{window}"),
                store::Usage {
                    prompt,
                    completion,
                    requests,
                },
            );
        }
        let per_token = usage_by_token(&snapshot, day);
        assert_eq!(per_token.len(), 2, "one entry per token in this window");
        let aaa = per_token.get("aaa").expect("token aaa");
        assert_eq!(aaa.prompt, 153);
        assert_eq!(aaa.completion, 16);
        assert_eq!(aaa.requests, 4);
        assert_eq!(aaa.tokens(), 169);
        assert_eq!(per_token.get("bbb").map(|u| u.tokens()), Some(7));
        // the month window keeps its own totals
        let monthly = usage_by_token(&snapshot, month);
        assert_eq!(monthly.get("aaa").map(|u| u.prompt), Some(1000));
        assert!(usage_by_token(&snapshot, "2026-12").is_empty());
        // The dashboard replaces the caller's own published key with its live
        // counter: excluding one node must drop exactly that node's share.
        let without_atlant = usage_by_token_excluding(&snapshot, day, "atlant");
        assert_eq!(without_atlant.get("aaa").map(|u| u.prompt), Some(53));
        assert_eq!(without_atlant.get("bbb").map(|u| u.tokens()), Some(0));
    }

    #[test]
    fn token_hint_is_safe_for_arbitrary_client_input() {
        let hint = token_hint("ib_d9a52e11aa22bb33cc44dd55ee66ff7707ad");
        assert_eq!(hint, "ib_d9a52e…07ad");
        // A client can send anything; none of it may panic.
        assert_eq!(token_hint("short"), "len=5 chars");
        assert_eq!(token_hint(""), "len=0 chars");
        assert_eq!(token_hint("токен-на-кириллице-длинный"), "токен-на-…нный");
    }

    #[test]
    fn unresolved_placeholders_are_recognised() {
        assert!(unresolved_placeholder("${ADMIN_PASSWORD}"));
        assert!(unresolved_placeholder(" ${DASHBOARD_TOKEN} "));
        assert!(!unresolved_placeholder("secret-value"));
        assert!(!unresolved_placeholder(""));
        assert!(!unresolved_placeholder("${not-closed"));
        // A resolved value that merely starts with a dollar is fine.
        assert!(!unresolved_placeholder("$ecret"));
    }

    #[test]
    fn assets_revalidate_by_etag_instead_of_a_long_max_age() {
        // The ETag has to be stable for one body and distinct between assets;
        // a deploy changes the body, so the browser sees a new validator.
        assert_eq!(asset_etag(DASHBOARD_JS), asset_etag(DASHBOARD_JS));
        assert_ne!(asset_etag(DASHBOARD_JS), asset_etag(GRIDSTACK_JS));
        assert_ne!(asset_etag(GRIDSTACK_JS), asset_etag(GRIDSTACK_CSS));
        assert!(asset_etag(DASHBOARD_JS).starts_with('"'));
        assert!(asset_etag(DASHBOARD_JS).ends_with('"'));
    }

    #[test]
    fn live_request_tracks_proxy_output_and_removes_itself() {
        let store = Arc::new(LiveStore::default());
        let handle = store.register(
            "mera".to_string(),
            Some("m".to_string()),
            Some(42),
            Some("alice".to_string()),
            Some("10.0.0.7".to_string()),
            Instant::now(),
        );
        handle.request.touch(8);
        let rows = store.snapshot("mera");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["user"], "alice");
        assert_eq!(rows[0]["ip"], "10.0.0.7");
        assert_eq!(rows[0]["prompt_tokens"], 42);
        assert_eq!(rows[0]["generated"], 2);
        assert_eq!(rows[0]["model"], "m");
        drop(handle);
        assert!(store.snapshot("mera").is_empty());
    }

    #[test]
    fn prompt_estimate_never_undercounts_a_russian_dialogue() {
        // The engine measured ~4.6 chars per token on Russian text; the
        // estimate divides by 4 over the decoded characters, so it stays
        // above reality.
        let text = "Обработка сигналов включает фильтрацию и оконные функции. ".repeat(1000);
        let body = json!({"messages":[{"role":"user","content":text.clone()}]}).to_string();
        let est = est_prompt_tokens(body.as_bytes());
        let chars = text.chars().count() as u32;
        assert!(est >= chars / 5, "est {est} < measured {}", chars / 5);
        // serde_json escapes Cyrillic as \uXXXX: the estimate must follow the
        // decoded text, not the 6-bytes-per-letter wire form.
        assert!(est <= chars / 3 + 64, "est {est} inflated by escaping");
    }

    #[test]
    fn prom_sum_aggregates_labeled_samples() {
        let text = "# HELP vllm:num_requests_running ...\n\
                    # TYPE vllm:num_requests_running gauge\n\
                    vllm:num_requests_running{engine=\"0\",model_name=\"m\"} 3.0\n\
                    vllm:num_requests_running{engine=\"1\",model_name=\"m\"} 1.0\n\
                    vllm:num_requests_waiting{engine=\"0\",model_name=\"m\"} 2.0\n\
                    vllm:spec_decode_num_draft_tokens_total{engine=\"0\"} 100\n";
        assert_eq!(prom_sum(text, "vllm:num_requests_running"), Some(4.0));
        assert_eq!(prom_sum(text, "vllm:num_requests_waiting"), Some(2.0));
        assert_eq!(
            prom_sum(text, "vllm:spec_decode_num_draft_tokens_total"),
            Some(100.0)
        );
        assert_eq!(prom_sum(text, "vllm:not_a_metric"), None);
    }

    #[test]
    fn prom_sum_skips_help_lines_and_matches_family_prefix() {
        // A metric that starts like another must not bleed into it:
        // querying `vllm:prompt_tokens_total` must not match
        // `vllm:prompt_tokens_by_source_total`.
        let text = "vllm:prompt_tokens_by_source_total{engine=\"0\",source=\"local\"} 9.0\n\
                    vllm:prompt_tokens_total{engine=\"0\"} 5.0\n";
        assert_eq!(prom_sum(text, "vllm:prompt_tokens_total"), Some(5.0));
    }

    #[test]
    fn prom_max_picks_the_largest_pool_ratio() {
        let text = "tensorfold:kv_cache_usage_ratio{pool=\"0\"} 0.375797\n\
                    tensorfold:kv_cache_usage_ratio{pool=\"1\"} 0.913865\n\
                    tensorfold:kv_cache_usage_ratio{pool=\"2\"} 0.159245\n";
        assert_eq!(
            prom_max(text, "tensorfold:kv_cache_usage_ratio"),
            Some(0.913865)
        );
        assert_eq!(prom_max(text, "tensorfold:not_a_metric"), None);
    }

    #[test]
    fn prom_labeled_sum_selects_one_mode() {
        let text = "tensorfold:scheduler_tokens_total{mode=\"prefill_compute\"} 9651\n\
                    tensorfold:scheduler_tokens_total{mode=\"prefill_cache\"} 0\n\
                    tensorfold:scheduler_tokens_total{mode=\"decode\"} 766\n";
        assert_eq!(
            prom_labeled_sum(text, "tensorfold:scheduler_tokens_total", "mode=\"decode\""),
            Some(766.0)
        );
        assert_eq!(
            prom_labeled_sum(
                text,
                "tensorfold:scheduler_tokens_total",
                "mode=\"prefill\""
            ),
            None
        );
    }

    #[test]
    fn proxy_telemetry_reads_sse_usage_and_finish() {
        let mut telemetry = RequestTelemetry::default();
        telemetry.observe(
            br#"data: {"choices":[{"delta":{"reasoning_content":"a"},"finish_reason":null}]}

"#,
        );
        telemetry.observe(
            br#"data: {"choices":[{"delta":{"content":"b"},"finish_reason":"stop"}],"usage":{"prompt_tokens":7,"completion_tokens":2}}

"#,
        );
        let summary = telemetry.summary(Instant::now(), Some(5));
        assert_eq!(summary["prompt_tokens"], 7);
        assert_eq!(summary["output_tokens"], 2);
        assert_eq!(summary["finish"], "stop");
        assert_eq!(summary["tokens_estimated"], false);
    }

    #[test]
    fn proxy_telemetry_reads_nonstream_json() {
        let mut telemetry = RequestTelemetry::default();
        telemetry.observe(
            br#"{"choices":[{"message":{"content":"hello"},"finish_reason":"length"}],"usage":{"prompt_tokens":4,"completion_tokens":1}}"#,
        );
        let summary = telemetry.summary(Instant::now(), Some(9));
        assert_eq!(summary["prompt_tokens"], 4);
        assert_eq!(summary["output_tokens"], 1);
        assert_eq!(summary["finish"], "length");
        assert_eq!(summary["tokens_estimated"], false);
    }

    #[test]
    fn proxy_telemetry_reads_anthropic_usage_and_text() {
        // Non-streaming /v1/messages: input/output token names and a content array.
        let mut telemetry = RequestTelemetry::default();
        telemetry.observe(
            br#"{"type":"message","content":[{"type":"text","text":"hi"}],"stop_reason":"end_turn","usage":{"input_tokens":15,"output_tokens":42}}"#,
        );
        let summary = telemetry.summary(Instant::now(), Some(9));
        assert_eq!(
            summary["prompt_tokens"], 15,
            "prompt must come from input_tokens"
        );
        assert_eq!(
            summary["output_tokens"], 42,
            "out must come from output_tokens"
        );
        assert_eq!(summary["finish"], "end_turn");
        assert_eq!(summary["tokens_estimated"], false);

        // Streaming: message_start carries input tokens, deltas carry text and
        // message_delta carries stop_reason + output tokens.
        let mut sse = RequestTelemetry::new("text/event-stream");
        sse.observe(
            b"data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":11}}}\n\n",
        );
        sse.observe(b"data: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"text_delta\",\"text\":\"ok\"}}\n\n");
        sse.observe(b"data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":7}}\n\n");
        let summary = sse.summary(Instant::now(), Some(40));
        assert_eq!(summary["prompt_tokens"], 11);
        assert_eq!(summary["output_tokens"], 7);
        assert_eq!(summary["finish"], "end_turn");
        assert_eq!(summary["tokens_estimated"], false);
    }

    #[test]
    fn proxy_telemetry_marks_stream_delta_fallback_as_estimated() {
        let mut telemetry = RequestTelemetry::default();
        telemetry.observe(
            br#"data: {"choices":[{"delta":{"content":"a"},"finish_reason":null}]}

"#,
        );
        telemetry.observe(
            br#"data: {"choices":[{"delta":{"content":"b"},"finish_reason":"stop"}]}

"#,
        );
        let summary = telemetry.summary(Instant::now(), Some(3));
        assert_eq!(summary["output_tokens"], 2);
        assert_eq!(summary["tokens_estimated"], true);
        assert_eq!(summary["prompt_estimated"], true);
    }

    #[test]
    fn prom_label_value_reads_server_info_version() {
        let text = "tensorfold:server_info{model=\"m\",backend=\"cuda\",version=\"1.2.2\",instance=\"x\"} 1\n";
        assert_eq!(
            prom_label_value(text, "tensorfold:server_info", "version"),
            Some("1.2.2".to_string())
        );
        assert_eq!(
            prom_label_value(text, "tensorfold:server_info", "model"),
            Some("m".to_string())
        );
        assert_eq!(
            prom_label_value(text, "tensorfold:server_info", "missing"),
            None
        );
    }

    #[test]
    fn dynamic_capacity_parsers_read_engine_telemetry() {
        let metrics = "# HELP vllm:cache_config_info\nvllm:cache_config_info{kv_cache_max_concurrency=\"6.964\",engine=\"0\"} 1.0\n";
        assert_eq!(vllm_kv_capacity_from_metrics(metrics), Some(6));
        let two = "vllm:cache_config_info{kv_cache_max_concurrency=\"2.9\",engine=\"0\"} 1\nvllm:cache_config_info{kv_cache_max_concurrency=\"3.1\",engine=\"1\"} 1\n";
        assert_eq!(vllm_kv_capacity_from_metrics(two), Some(5));
        assert_eq!(vllm_kv_capacity_from_metrics(""), None);

        let health = json!({"scheduler": {"config": {"max_active_requests": 4}}});
        assert_eq!(engine_capacity_from_health(&health), Some(4));
        assert_eq!(engine_capacity_from_health(&json!({})), None);
        let strata = json!({"concurrency": {"requested": 3}});
        assert_eq!(engine_capacity_from_health(&strata), Some(3));

        let hw = json!({"engine_slots": 6, "gpu_util": 0.0});
        assert_eq!(engine_capacity_from_hardware(&hw), Some(6));
        assert_eq!(
            engine_capacity_from_hardware(&json!({"gpu_util": 1.0})),
            None
        );
    }

    #[test]
    fn slot_capacity_is_not_part_of_serialized_backend_config() {
        let cfg: BackendCfg = serde_json::from_str(
            r#"{"name":"legacy","base_url":"http://a.test","default_slots":6}"#,
        )
        .unwrap();
        let encoded = serde_json::to_value(&cfg).unwrap();
        assert!(encoded.get("default_slots").is_none());
        assert_eq!(cfg.name, "legacy");
    }

    #[test]
    fn backend_kind_defaults_to_strata() {
        let balancer = balancer_from_test_json(
            r#"{"backends":[{"name":"a","base_url":"http://a","default_slots":3}]}"#,
        );
        assert_eq!(balancer.backend("a").unwrap().kind, "strata");
    }

    #[test]
    fn config_accepts_vllm_kind() {
        let balancer = balancer_from_test_json(
            r#"{"backends":[
                {"name":"atlant","base_url":"http://a","default_slots":3},
                {"name":"spark","base_url":"http://s","default_slots":4,"kind":"vllm"}
            ]}"#,
        );
        assert_eq!(balancer.backend("spark").unwrap().kind, "vllm");
        assert_eq!(balancer.backends().len(), 2);
    }

    #[test]
    fn shutdown_drain_defaults_and_overrides() {
        let cfg: Config = serde_json::from_str(
            r#"{"backends":[{"name":"a","base_url":"http://a","default_slots":1}]}"#,
        )
        .unwrap();
        assert_eq!(cfg.shutdown_drain_s, 300.0);

        let cfg: Config = serde_json::from_str(
            r#"{"shutdown_drain_s":120,"backends":[{"name":"a","base_url":"http://a","default_slots":1}]}"#,
        )
        .unwrap();
        assert_eq!(cfg.shutdown_drain_s, 120.0);
    }

    #[test]
    fn outstanding_counts_inflight_and_queued() {
        let balancer = balancer_from_test_json(
            r#"{"backends":[
                {"name":"atlant","base_url":"http://a","default_slots":2},
                {"name":"spark","base_url":"http://s","default_slots":2}
            ]}"#,
        );
        assert_eq!(balancer.outstanding(), 0);
        balancer
            .inflight_counter("atlant")
            .expect("counter exists")
            .store(2, Ordering::Relaxed);
        balancer.queued_here.store(1, Ordering::Relaxed);
        // A restart must treat queued work as work too, or it cuts a request
        // that has not even reached an engine yet.
        assert_eq!(balancer.outstanding(), 3);
    }

    #[test]
    fn sidecar_payload_accepts_an_array_and_an_object_with_totals() {
        let (records, totals) =
            parse_sidecar_payload(json!([{"prompt_tokens": 10}, {"prompt_tokens": 20}]));
        assert_eq!(records.map(|r| r.len()), Some(2));
        assert_eq!(totals, None);

        let (records, totals) = parse_sidecar_payload(json!({
            "requests": [{"prompt_tokens": 10}],
            "totals": {"requests": 1234.0, "output_tokens": 56789.0}
        }));
        assert_eq!(records.map(|r| r.len()), Some(1));
        assert_eq!(totals, Some((1234.0, 56789.0)));

        // The Mac MTPLX sidecar names the cumulative output total
        // `completion_tokens`; it must feed the same dashboard counter.
        let (_, totals) = parse_sidecar_payload(json!({
            "requests": [],
            "totals": {"requests": 7.0, "completion_tokens": 42.0}
        }));
        assert_eq!(totals, Some((7.0, 42.0)));

        // Unknown shapes must not panic and must not pretend to have data.
        let (records, totals) = parse_sidecar_payload(json!({"detail": "nope"}));
        assert_eq!(records, None);
        assert_eq!(totals, None);
    }
}
