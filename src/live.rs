//! Live and waiting requests as the proxy sees them (queue and routing views).

use super::*;

#[derive(Clone, Copy, Default)]
pub(crate) struct RateSample {
    pub(crate) gen: f64,
    pub(crate) prompt: f64,
    pub(crate) at: Option<Instant>,
    pub(crate) tok_s: f64,
    pub(crate) prefill_tok_s: f64,
}

/// Proxy-side live record for an OpenAI-compatible backend. The engine only
/// reports aggregate counters; this tracks the request while its SSE chunks
/// pass through the balancer, so Live requests can show prompt/output/elapsed
/// and an observed decode rate before the engine writes its final log line.
pub(crate) struct LiveRequest {
    id: u64,
    model: Option<String>,
    prompt_tokens: Option<u32>,
    /// Who is asking: the routing widget draws client → engine lanes, and a
    /// lane without an identity is just a number.
    user: Option<String>,
    ip: Option<String>,
    started: Instant,
    first_token: Mutex<Option<Instant>>,
    chunks: AtomicU64,
    output_chars: AtomicU64,
    output_tokens: AtomicU64,
}

impl LiveRequest {
    pub(crate) fn touch(&self, chars: usize) {
        if chars == 0 {
            return;
        }
        let now = Instant::now();
        if let Ok(mut first) = self.first_token.lock() {
            first.get_or_insert(now);
        }
        self.chunks.fetch_add(1, Ordering::Relaxed);
        self.output_chars.fetch_add(chars as u64, Ordering::Relaxed);
    }

    pub(crate) fn set_usage(&self, tokens: u64) {
        self.output_tokens.fetch_max(tokens, Ordering::Relaxed);
    }

    pub(crate) fn snapshot(&self) -> Value {
        let first = self.first_token.lock().ok().and_then(|v| *v);
        let chunks = self.chunks.load(Ordering::Relaxed);
        let usage = self.output_tokens.load(Ordering::Relaxed);
        let chars = self.output_chars.load(Ordering::Relaxed);
        let generated = usage.max(chunks).max(chars / 4);
        let elapsed_s = self.started.elapsed().as_secs_f64();
        // Proxy-observed chunks arrive in bursts (and elapsed includes prefill),
        // so a first/last delta can show 400+ tok/s. Use the end-to-end proxy
        // rate for the live row; the exact decode rate is in the completed
        // request/sidecar record.
        let tok_s = (generated > 0 && elapsed_s > 0.0).then_some(generated as f64 / elapsed_s);
        json!({
            "request_id": format!("proxy-{}", self.id),
            "state": if first.is_some() { "decoding" } else { "reading" },
            "model": self.model,
            "user": self.user,
            "ip": self.ip,
            "prompt_tokens": self.prompt_tokens,
            "generated": generated,
            "tok_s": tok_s,
            "elapsed_s": elapsed_s,
            "approx": true,
        })
    }
}

#[derive(Default)]
pub(crate) struct LiveStore {
    seq: AtomicU64,
    by_backend: Mutex<HashMap<String, Vec<Arc<LiveRequest>>>>,
}

/// A request that has not been admitted to an engine yet. It has no backend,
/// so the queue view shows who is asking and how long they have been waiting —
/// the identity the routing board colours its lanes with.
pub(crate) struct PendingRequest {
    pub(crate) id: u64,
    pub(crate) model: Option<String>,
    pub(crate) user: Option<String>,
    pub(crate) ip: Option<String>,
    pub(crate) est_tokens: u32,
    pub(crate) started: Instant,
}

impl PendingRequest {
    pub(crate) fn snapshot(&self) -> Value {
        json!({
            "request_id": format!("queue-{}", self.id),
            "state": "queued",
            "model": self.model,
            "user": self.user,
            "ip": self.ip,
            "prompt_tokens": self.est_tokens,
            "generated": 0,
            "tok_s": Value::Null,
            "elapsed_s": self.started.elapsed().as_secs_f64(),
            "approx": true,
        })
    }
}

impl LiveStore {
    pub(crate) fn register(
        self: &Arc<Self>,
        backend: String,
        model: Option<String>,
        prompt_tokens: Option<u32>,
        user: Option<String>,
        ip: Option<String>,
        started: Instant,
    ) -> LiveHandle {
        let id = self.seq.fetch_add(1, Ordering::Relaxed) + 1;
        let request = Arc::new(LiveRequest {
            id,
            model,
            prompt_tokens,
            user,
            ip,
            started,
            first_token: Mutex::new(None),
            chunks: AtomicU64::new(0),
            output_chars: AtomicU64::new(0),
            output_tokens: AtomicU64::new(0),
        });
        if let Ok(mut map) = self.by_backend.lock() {
            map.entry(backend).or_default().push(Arc::clone(&request));
        }
        LiveHandle {
            store: Arc::clone(self),
            id,
            request,
        }
    }

    pub(crate) fn snapshot(&self, backend: &str) -> Vec<Value> {
        let Ok(map) = self.by_backend.lock() else {
            return Vec::new();
        };
        map.get(backend)
            .map(|rows| rows.iter().map(|row| row.snapshot()).collect())
            .unwrap_or_default()
    }
}

pub(crate) struct LiveHandle {
    store: Arc<LiveStore>,
    id: u64,
    pub(crate) request: Arc<LiveRequest>,
}

impl Drop for LiveHandle {
    fn drop(&mut self) {
        if let Ok(mut map) = self.store.by_backend.lock() {
            for rows in map.values_mut() {
                rows.retain(|row| row.id != self.id);
            }
            map.retain(|_, rows| !rows.is_empty());
        }
    }
}
