//! Per-model aggregates the dashboard and the gate derive from engine telemetry.

use super::*;

impl Balancer {
    /// Per-model aggregates for the dashboard. Backends sharing a label form
    /// one block; only live (up) engines contribute TPS, slots, queue and the
    /// cache metric, so a stale down engine cannot pollute the numbers.
    pub(crate) fn model_groups(&self, snapshots: &[(String, BackendState)]) -> Vec<Value> {
        #[derive(Default)]
        struct Acc {
            label: String,
            backends: Vec<String>,
            kinds: Vec<String>,
            engines: Vec<String>,
            up: u32,
            total: u32,
            tps: f64,
            prefill: f64,
            busy: u32,
            capacity: u32,
            waiting: u32,
            outside: u32,
            solo: u32,
            served: f64,
            output_tokens: f64,
            kv: Option<f64>,
            hit_sum: f64,
            hit_weight: f64,
            hit_kind: Option<String>,
            max_context: u32,
            models: Vec<String>,
        }
        fn backend_tps(s: &BackendState) -> f64 {
            let live = s.detail.get("live");
            let live_tps = live
                .and_then(|l| l.get("tok_s"))
                .and_then(Value::as_f64)
                .unwrap_or(0.0);
            if live_tps > 0.0 {
                return live_tps;
            }
            let slot_sum = live
                .and_then(|l| l.get("slots"))
                .and_then(Value::as_array)
                .map(|slots| {
                    slots
                        .iter()
                        .filter_map(|x| x.get("tok_s").and_then(Value::as_f64))
                        .sum()
                })
                .unwrap_or(0.0);
            if slot_sum > 0.0 {
                slot_sum
            } else {
                live_tps
            }
        }
        fn backend_hit(s: &BackendState) -> Option<(f64, f64, String)> {
            if let Some(rs) = s.detail.get("requests").and_then(Value::as_array) {
                let hs: Vec<f64> = rs
                    .iter()
                    .filter_map(|r| r.get("hit_rate").and_then(Value::as_f64))
                    .take(12)
                    .collect();
                if !hs.is_empty() {
                    let kind = s
                        .detail
                        .get("request_hit_kind")
                        .and_then(Value::as_str)
                        .unwrap_or("expert");
                    return Some((
                        hs.iter().sum::<f64>() / hs.len() as f64,
                        hs.len() as f64,
                        kind.to_string(),
                    ));
                }
            }
            if let Some(v) = s.detail.get("vllm") {
                let q = v
                    .get("prefix_cache_queries")
                    .and_then(Value::as_f64)
                    .unwrap_or(0.0);
                let h = v
                    .get("prefix_cache_hits")
                    .and_then(Value::as_f64)
                    .unwrap_or(0.0);
                if q > 0.0 {
                    return Some((h / q, 1.0, "prefix".to_string()));
                }
            }
            None
        }
        let mut accs: Vec<Acc> = Vec::new();
        for (name, state) in snapshots {
            let Some(cfg) = self.backend(name) else {
                continue;
            };
            // Disabled nodes are shown as cards but contribute neither slots
            // nor live load to a model group.
            if !self.enabled(name) {
                continue;
            }
            let label = cfg
                .label
                .clone()
                .or_else(|| state.model.clone())
                .unwrap_or_else(|| name.clone());
            let idx = match accs.iter().position(|a| a.label == label) {
                Some(idx) => idx,
                None => {
                    accs.push(Acc {
                        label: label.clone(),
                        ..Acc::default()
                    });
                    accs.len() - 1
                }
            };
            let acc = &mut accs[idx];
            acc.total += 1;
            if !acc.backends.contains(name) {
                acc.backends.push(name.clone());
            }
            if !acc.kinds.contains(&cfg.kind) {
                acc.kinds.push(cfg.kind.clone());
            }
            if let Some(engine) = state.engine.as_deref() {
                if !engine.is_empty() && !acc.engines.iter().any(|e| e == engine) {
                    acc.engines.push(engine.to_string());
                }
            }
            for model in &state.models {
                if !acc.models.contains(model) {
                    acc.models.push(model.clone());
                }
            }
            acc.max_context = acc.max_context.max(state.max_context);
            // Capacity is the live slot count reported by the engine; a down
            // engine's last known capacity still describes the model's fleet.
            acc.capacity += state.requested;
            // Cumulative counters survive a temporary outage: excluding them
            // would make the dashboard's "done" count go down.
            if let Some(totals) = state.detail.get("totals") {
                acc.served += totals
                    .get("requests")
                    .and_then(Value::as_f64)
                    .unwrap_or(0.0);
                acc.output_tokens += totals
                    .get("output_tokens")
                    .and_then(Value::as_f64)
                    .unwrap_or(0.0);
            }
            if !state.up {
                continue;
            }
            acc.up += 1;
            acc.tps += backend_tps(state);
            let live = state.detail.get("live");
            let active = live
                .and_then(|l| l.get("state"))
                .and_then(Value::as_str)
                .is_some_and(|s| s == "generating" || s == "reading")
                || state.busy_slots > 0
                || state.waiting > 0
                || state.outside > 0;
            if active {
                acc.prefill += live
                    .and_then(|l| l.get("prefill_tok_s_mean"))
                    .and_then(Value::as_f64)
                    .or_else(|| {
                        state
                            .detail
                            .get("hardware")
                            .and_then(|h| h.get("prefill_tok_s_mean"))
                            .and_then(Value::as_f64)
                    })
                    .unwrap_or(0.0);
            }
            acc.busy += state.busy_slots.max(self.inflight(name));
            let running = live
                .and_then(|l| l.get("running"))
                .and_then(Value::as_u64)
                .map(|v| v as u32)
                .unwrap_or(state.serving);
            let over = running.saturating_sub(state.requested);
            let solo = state
                .outside
                .saturating_sub(over)
                .saturating_sub(state.waiting);
            acc.waiting += state.waiting;
            acc.outside += over;
            acc.solo += solo;
            if let Some(kv) = state
                .detail
                .get("vllm")
                .and_then(|v| v.get("kv_cache_usage"))
                .and_then(Value::as_f64)
            {
                acc.kv = Some(acc.kv.map_or(kv, |cur| cur.max(kv)));
            }
            if let Some((value, weight, kind)) = backend_hit(state) {
                acc.hit_sum += value * weight;
                acc.hit_weight += weight;
                match acc.hit_kind.as_deref() {
                    None => acc.hit_kind = Some(kind.to_string()),
                    Some(existing) if existing == kind => {}
                    Some(_) => acc.hit_kind = Some("mixed".to_string()),
                }
            }
        }
        // A disabled node's slots are gone, but its completed requests are
        // history: fold them into the model group if an active node still
        // keeps that group on the dashboard, so the "done" counter never
        // jumps backwards when a node is switched off.
        for (name, state) in snapshots {
            if self.enabled(name) {
                continue;
            }
            let Some(cfg) = self.backend(name) else {
                continue;
            };
            let label = cfg
                .label
                .clone()
                .or_else(|| state.model.clone())
                .unwrap_or_else(|| name.clone());
            let Some(acc) = accs.iter_mut().find(|a| a.label == label) else {
                continue;
            };
            if let Some(totals) = state.detail.get("totals") {
                acc.served += totals
                    .get("requests")
                    .and_then(Value::as_f64)
                    .unwrap_or(0.0);
                acc.output_tokens += totals
                    .get("output_tokens")
                    .and_then(Value::as_f64)
                    .unwrap_or(0.0);
            }
        }
        // The gate's queue is per model too: a request waiting for a slot has
        // a model but no backend yet, so the backend scan above cannot count
        // it. Without this the Models "queue" column read 0 while the Queue
        // widget and the banner showed requests waiting for that model.
        if let Ok(pending) = self.pending.lock() {
            for request in pending.values() {
                let Some(model) = request.model.as_deref() else {
                    continue;
                };
                if model.is_empty() {
                    continue;
                }
                if let Some(acc) = accs
                    .iter_mut()
                    .find(|acc| acc.label == model || acc.models.iter().any(|known| known == model))
                {
                    acc.waiting += 1;
                }
            }
        }
        accs.into_iter()
            .map(|a| {
                json!({
                    "label": a.label,
                    "backends": a.backends,
                    "kind": if a.kinds.len() == 1 { a.kinds[0].clone() } else { "mixed".to_string() },
                    "kinds": a.kinds,
                    "engines": a.engines,
                    "up": a.up,
                    "total": a.total,
                    "tps": a.tps,
                    "prefill": a.prefill,
                    "busy": a.busy,
                    "capacity": a.capacity,
                    "waiting": a.waiting,
                    "outside": a.outside,
                    "solo": a.solo,
                    "served": a.served,
                    "output_tokens": a.output_tokens,
                    "kv": a.kv,
                    "hit": match a.hit_kind.as_deref() {
                        Some(kind) if a.hit_weight > 0.0 => json!({
                            "kind": kind,
                            "value": a.hit_sum / a.hit_weight,
                            "samples": a.hit_weight.round() as u64,
                        }),
                        _ => Value::Null,
                    },
                    "max_context": a.max_context,
                    "models": a.models,
                })
            })
            .collect()
    }
}
