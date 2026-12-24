//! Peer balancers of the fleet: health views and queue depth.

use super::*;

/// A peer's /health view is trusted for this long after it was fetched.
pub(crate) const PEER_FRESH_S: u64 = 30;

/// One backend as a peer balancer last saw it. `serving`/`gate_slots`/
/// `max_context`/`models` are kept for the dashboard's via-peer line and
/// future routing merges, though only `up`/`busy` are read today.
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub(crate) struct PeerBackend {
    pub(crate) up: bool,
    pub(crate) busy: u32,
    serving: u32,
    pub(crate) gate_slots: u32,
    max_context: u32,
    pub(crate) models: Vec<String>,
    at: Instant,
}

/// A peer balancer's view of the fleet: its /health backends by name.
pub(crate) type PeerView = HashMap<String, PeerBackend>;

/// Queue depth of one peer, tagged with the peer's own node name so the queue
/// widget can label rows with names instead of URLs.
#[derive(Debug, Clone)]
pub(crate) struct PeerQueue {
    pub(crate) node: String,
    pub(crate) queue: u32,
    pub(crate) at: Instant,
}

/// Parse a peer's /health payload into a view. Public function for tests.
pub(crate) fn parse_peer_health(health: &Value, at: Instant) -> PeerView {
    let mut view = PeerView::new();
    let Some(items) = health.get("backends").and_then(Value::as_array) else {
        return view;
    };
    for item in items {
        let Some(name) = item.get("name").and_then(Value::as_str) else {
            continue;
        };
        view.insert(
            name.to_string(),
            PeerBackend {
                up: item.get("up").and_then(Value::as_bool).unwrap_or(false),
                busy: item.get("busy").and_then(Value::as_u64).unwrap_or(0) as u32,
                serving: item.get("serving").and_then(Value::as_u64).unwrap_or(0) as u32,
                gate_slots: item.get("gate_slots").and_then(Value::as_u64).unwrap_or(0) as u32,
                max_context: item.get("max_context").and_then(Value::as_u64).unwrap_or(0) as u32,
                models: item
                    .get("models")
                    .and_then(Value::as_array)
                    .map(|a| {
                        a.iter()
                            .filter_map(Value::as_str)
                            .map(str::to_string)
                            .collect()
                    })
                    .unwrap_or_default(),
                at,
            },
        );
    }
    view
}

impl Balancer {
    /// Poll every configured peer balancer's /health so this fleet's
    /// dashboard stays truthful about nodes this balancer cannot reach
    /// itself (a degraded network path reads as "down" locally while the
    /// node is alive and busy). Freshness window: PEER_FRESH_S seconds.
    /// One task walks the current peer list every tick, so a store change to
    /// the peers applies without a restart.
    pub(crate) fn spawn_peer_pollers(self: &Arc<Self>) {
        let balancer = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                let peers = balancer
                    .peers
                    .read()
                    .unwrap_or_else(|p| p.into_inner())
                    .clone();
                for url in peers {
                    let request = balancer
                        .client
                        .get(format!("{url}/health"))
                        .timeout(Duration::from_secs(5));
                    let parsed = match request.send().await {
                        Ok(response) => match response.json::<Value>().await {
                            Ok(health) => {
                                let node = health
                                    .get("node")
                                    .and_then(Value::as_str)
                                    .unwrap_or("")
                                    .to_string();
                                // The peer roster is shared by the whole fleet,
                                // so each node meets itself in it. Skip that
                                // entry: polling yourself doubles the load and
                                // makes "via peer" report our own backends.
                                if !node.is_empty() && node == balancer.node_label() {
                                    balancer
                                        .peer_queue
                                        .write()
                                        .unwrap_or_else(|p| p.into_inner())
                                        .remove(&url);
                                    balancer
                                        .peer_views
                                        .lock()
                                        .unwrap_or_else(|p| p.into_inner())
                                        .remove(&url);
                                    continue;
                                }
                                let view = parse_peer_health(&health, Instant::now());
                                // The peer's own proxy queue, for the queue
                                // widget's "all balancers" mode.
                                let queue = health
                                    .get("queue_waiting")
                                    .and_then(Value::as_u64)
                                    .unwrap_or(0)
                                    as u32;
                                {
                                    let mut map = balancer
                                        .peer_queue
                                        .write()
                                        .unwrap_or_else(|p| p.into_inner());
                                    map.insert(
                                        url.clone(),
                                        PeerQueue {
                                            node: if node.is_empty() {
                                                url.clone()
                                            } else {
                                                node.clone()
                                            },
                                            queue,
                                            at: Instant::now(),
                                        },
                                    );
                                }
                                Some((url.clone(), view))
                            }
                            Err(_) => None,
                        },
                        Err(_) => None,
                    };
                    {
                        let mut views = balancer
                            .peer_views
                            .lock()
                            .unwrap_or_else(|p| p.into_inner());
                        if let Some((url, view)) = parsed {
                            views.insert(url, view);
                        }
                    }
                }
                let interval = Duration::from_secs_f64(balancer.hot().poll_interval_s.max(1.0));
                tokio::time::sleep(interval).await;
            }
        });
    }

    /// Queue depth of every peer, fresh only. The queue widget's "all
    /// balancers" mode uses it and highlights the local node.
    /// What this balancer is doing right now: the waiters (queue) and the
    /// requests being served (live). One shape for the queue widget and the
    /// routing board, which colours lanes by `request_id`.
    pub(crate) fn live_snapshot(&self) -> Value {
        let mut waiting: Vec<Value> = self
            .pending
            .lock()
            .map(|map| map.values().map(|p| p.snapshot()).collect())
            .unwrap_or_default();
        let waiting_total = waiting.len();
        waiting.sort_by(|a, b| {
            let left = a.get("elapsed_s").and_then(Value::as_f64).unwrap_or(0.0);
            let right = b.get("elapsed_s").and_then(Value::as_f64).unwrap_or(0.0);
            right.total_cmp(&left)
        });
        // A pathological backlog must not turn every 2 s poll into a megabyte:
        // the board shows the oldest 200 and the true count travels separately.
        waiting.truncate(200);
        let mut running = Vec::new();
        for backend in self.backends() {
            for row in self.live_store.snapshot(&backend.name) {
                let mut row = row;
                if let Some(obj) = row.as_object_mut() {
                    obj.insert("engine".to_string(), Value::from(backend.name.clone()));
                }
                running.push(row);
            }
        }
        json!({
            "node": self.node_label(),
            "waiting": waiting,
            "running": running,
            "counts": { "waiting": waiting_total, "running": running.len() },
        })
    }

    pub(crate) fn peer_queue_snapshot(&self) -> Vec<Value> {
        let views = self.peer_views.lock().unwrap_or_else(|p| p.into_inner());
        let queues = self.peer_queue.read().unwrap_or_else(|p| p.into_inner());
        let mut rows = Vec::new();
        for (url, entry) in queues.iter() {
            if entry.at.elapsed() > Duration::from_secs(PEER_FRESH_S) {
                continue;
            }
            let view = views.get(url);
            let busy: u32 = view
                .map(|v| v.values().filter(|b| b.up).map(|b| b.busy).sum())
                .unwrap_or(0);
            let slots: u32 = view
                .map(|v| v.values().filter(|b| b.up).map(|b| b.gate_slots).sum())
                .unwrap_or(0);
            rows.push(json!({
                "url": url,
                "node": entry.node,
                "queue_waiting": entry.queue,
                "busy": busy,
                "slots": slots,
                "seen_ago_s": entry.at.elapsed().as_secs_f64(),
                "up_backends": view.map(|v| v.values().filter(|b| b.up).count()).unwrap_or(0),
            }));
        }
        rows.sort_by(|a, b| a["node"].as_str().cmp(&b["node"].as_str()));
        rows
    }

    pub(crate) fn node_label(&self) -> String {
        let id = self.store_node_id();
        if !id.is_empty() {
            return id;
        }
        std::env::var("HOSTNAME").unwrap_or_else(|_| "local".to_string())
    }

    /// The freshest peer view of one backend, within the freshness window.
    pub(crate) fn peer_backend(&self, name: &str) -> Option<PeerBackend> {
        let views = self.peer_views.lock().unwrap_or_else(|p| p.into_inner());
        let mut best: Option<&PeerBackend> = None;
        for view in views.values() {
            if let Some(pb) = view.get(name) {
                if pb.at.elapsed() > Duration::from_secs(PEER_FRESH_S) {
                    continue;
                }
                if best.is_none_or(|b| pb.at > b.at) {
                    best = Some(pb);
                }
            }
        }
        best.cloned()
    }
}
