//! The inference proxy: forwarding, relaying, admission and refusal of requests.

use super::*;

pub(crate) const MAX_BODY_BYTES: usize = 64 * 1024 * 1024;

/// A vLLM backend is treated as full for admission once its KV pool reaches
/// this share: the scheduler would otherwise preempt running requests.
pub(crate) const KV_FULL_USAGE: f64 = 0.90;

pub(crate) type BoxError = Box<dyn std::error::Error + Send + Sync>;

pub(crate) type ByteStream = std::pin::Pin<Box<dyn Stream<Item = Result<Bytes, BoxError>> + Send>>;

/// HTTP/1.1 over a Unix domain socket; used for local IPC backends.
fn unix_client() -> HyperClient<UnixConnector, Full<Bytes>> {
    HyperClient::unix()
}

/// A backend response normalised across the two transports: TCP (reqwest) and
/// a Unix socket (hyper). The body stays streaming, so SSE reaches the client
/// chunk by chunk on both.
pub(crate) struct ProxyResponse {
    status: u16,
    headers: HeaderMap,
    stream: ByteStream,
}

impl Balancer {
    pub(crate) fn unix_client_for(&self, sock: &str) -> HyperClient<UnixConnector, Full<Bytes>> {
        let mut clients = self
            .unix_clients
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        clients
            .entry(sock.to_string())
            .or_insert_with(unix_client)
            .clone()
    }
}

/// JSON error in the OpenAI shape so SDK clients surface the message.
pub(crate) fn api_error(status: StatusCode, code: &str, message: &str) -> Response {
    (
        status,
        axum::Json(json!({
            "error": { "code": code, "message": message, "type": "invalid_request_error" }
        })),
    )
        .into_response()
}

pub(crate) async fn proxy_handler(
    State(balancer): State<Arc<Balancer>>,
    axum::extract::ConnectInfo(peer): axum::extract::ConnectInfo<std::net::SocketAddr>,
    req: Request,
) -> Response {
    let started = Instant::now();
    let (parts, body) = req.into_parts();
    let body = match axum::body::to_bytes(body, MAX_BODY_BYTES).await {
        Ok(bytes) => bytes,
        Err(err) => return (StatusCode::PAYLOAD_TOO_LARGE, format!("body: {err}")).into_response(),
    };
    let key = conversation_key(&parts.headers, &body);
    let req_model = body_model(&body);
    let path = parts
        .uri
        .path_and_query()
        .map(|p| p.as_str().to_string())
        .unwrap_or_else(|| parts.uri.path().to_string());
    let infer = parts.uri.path().starts_with("/v1/") && !parts.uri.path().starts_with("/v1/models");
    // Identity is resolved for every path: a token that does not match is an
    // error even on discovery, and the log row carries it either way.
    let identity = match balancer.identify(&parts.headers) {
        Ok(identity) => identity,
        Err(response) => return response,
    };
    let ctx = RequestContext {
        identity: RequestIdentity {
            client_ip: client_ip(&parts.headers, Some(peer), balancer.trust_forwarded_for()),
            user: identity.as_ref().and_then(|i| i.token.user.clone()),
            token_id: identity.as_ref().map(|i| i.token.id.clone()),
            token_hint: identity.as_ref().map(|i| i.token.hint.clone()),
        },
        usage: identity.as_ref().map(|identity| UsageSink {
            map: Arc::clone(&balancer.usage_local),
            token: identity.token.id.clone(),
            day: utc_day(),
            month: utc_month(),
            rollup: Some(RollupSink {
                map: Arc::clone(&balancer.rollup_local),
                dirty: Arc::clone(&balancer.rollup_dirty),
                token: identity.token.id.clone(),
                hour: utc_hour(),
                day: utc_day(),
                user: identity.token.user.clone(),
            }),
        }),
    };
    // Anonymous lane caps key on the TCP peer only: X-Forwarded-For is
    // client-controlled (a prepended value would hand out a fresh lane pool
    // per request). Behind a local reverse proxy all anonymous callers then
    // share one pool per model, which is the safe direction.
    let lane_ip = Some(peer.ip().to_string());
    if !infer {
        // A cluster with more than one model answers discovery itself: the
        // client must see every model the fleet serves, not just the first
        // backend's list.
        if parts.uri.path() == "/v1/models" && parts.method == axum::http::Method::GET {
            let ids = balancer.served_models().await;
            if !ids.is_empty() {
                let data: Vec<Value> = ids
                    .iter()
                    .map(|id| json!({ "id": id, "object": "model", "created": 0, "owned_by": "inference-balancer" }))
                    .collect();
                return axum::Json(json!({ "object": "list", "data": data })).into_response();
            }
        }
        // Discovery (/v1/models) and unknown paths are not load: walk the
        // backends in config order without reserving a slot, so they keep
        // answering while the fleet is fully busy.
        let mut last_error = String::from("no backend");
        let backend_list = balancer.backends();
        for backend in backend_list.iter().filter(|b| balancer.enabled(&b.name)) {
            match forward(
                &balancer,
                &backend.name,
                &parts,
                &body,
                &path,
                started,
                &ctx,
            )
            .await
            {
                // relay()'s LogGuard logs the request once the body finishes;
                // no duplicate entry here.
                Ok((response, _status)) => return response,
                Err(err) => last_error = format!("{}: {err}", backend.name),
            }
        }
        return (
            StatusCode::BAD_GATEWAY,
            axum::Json(
                json!({ "error": { "message": format!("all backends failed ({last_error})") } }),
            ),
        )
            .into_response();
    }

    // Inference request: the hard gate. Wait for a backend with a free slot;
    // the engine never sees more concurrent requests than it has slots.
    // Token limits are checked before any slot is reserved, so a throttled
    // client costs the fleet nothing.
    if let Some(identity) = identity.as_ref() {
        if let Err(response) = balancer.admit(identity, req_model.as_deref()) {
            return response;
        }
    }
    let allowed: Option<HashSet<String>> = identity.as_ref().and_then(|identity| {
        (!identity.token.backends.is_empty())
            .then(|| identity.token.backends.iter().cloned().collect())
    });
    // The per-token concurrency slot is a fleet-wide CAS counter too (subject
    // `c:<token>`, pool `all`), so two parallel requests on two different
    // balancers cannot both pass a limit of one, and the slot follows the
    // response body: a stream keeps it until its last byte.
    let token_slot = match identity.as_ref() {
        Some(identity) => match identity.token.concurrency.filter(|limit| *limit > 0) {
            Some(limit) => {
                let cap = LaneCap {
                    subject: format!("c:{}", identity.token.id),
                    pool: "all".to_string(),
                    cap: limit,
                    source: "concurrency",
                };
                match balancer.acquire_one_lane(&cap).await {
                    Some(slot) => Some(slot),
                    None => {
                        return api_error(
                            StatusCode::TOO_MANY_REQUESTS,
                            "concurrency_limited",
                            &format!("this token allows {limit} concurrent requests"),
                        );
                    }
                }
            }
            None => None,
        },
        None => None,
    };
    if let Some(model) = req_model.as_deref() {
        if !balancer.model_served(model).await {
            push_recent(
                &balancer.recent,
                "model",
                &path,
                StatusCode::NOT_FOUND.as_u16(),
                started.elapsed().as_millis() as u64,
                req_model.as_deref(),
            );
            let available = balancer.served_models().await;
            return (
                StatusCode::NOT_FOUND,
                axum::Json(json!({
                    "error": {
                        "type": "model_not_found",
                        "message": format!("no backend serves model {model}"),
                        "available": available
                    }
                })),
            )
                .into_response();
        }
    }
    if balancer.paused() {
        push_recent(
            &balancer.recent,
            "admin",
            &path,
            StatusCode::SERVICE_UNAVAILABLE.as_u16(),
            started.elapsed().as_millis() as u64,
            None,
        );
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            [(header::RETRY_AFTER, "5")],
            axum::Json(json!({
                "error": {
                    "type": "balancer_paused",
                    "message": "the balancer is paused by an administrator"
                }
            })),
        )
            .into_response();
    }
    if balancer.shutting_down() {
        push_recent(
            &balancer.recent,
            "shutdown",
            &path,
            StatusCode::SERVICE_UNAVAILABLE.as_u16(),
            started.elapsed().as_millis() as u64,
            None,
        );
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            [(header::RETRY_AFTER, "5")],
            axum::Json(json!({
                "error": {
                    "type": "balancer_draining",
                    "message": "the balancer is shutting down; retry the request"
                }
            })),
        )
            .into_response();
    }
    let est_tokens = est_prompt_tokens(&body);
    // Media requests route only to vision-capable backends; fail fast when
    // the whole fleet is text-only (a queue wait could never end well).
    let need_vision = body_needs_vision(&body);
    if need_vision && !balancer.any_vision_backend().await {
        push_recent(
            &balancer.recent,
            "vision",
            &path,
            StatusCode::BAD_REQUEST.as_u16(),
            started.elapsed().as_millis() as u64,
            req_model.as_deref(),
        );
        return (
            StatusCode::BAD_REQUEST,
            axum::Json(json!({
                "error": {
                    "type": "no_vision_backend",
                    "message": "the request carries images/video but no enabled backend accepts media"
                }
            })),
        )
            .into_response();
    }
    if balancer.no_backend_fits(est_tokens).await {
        push_recent(
            &balancer.recent,
            "context",
            &path,
            StatusCode::PAYLOAD_TOO_LARGE.as_u16(),
            started.elapsed().as_millis() as u64,
            None,
        );
        return (
            StatusCode::PAYLOAD_TOO_LARGE,
            axum::Json(json!({
                "error": {
                    "type": "context_too_long",
                    "message": format!(
                        "the prompt (~{est_tokens} tokens) does not fit any backend's context window"
                    )
                }
            })),
        )
            .into_response();
    }
    // Model lanes (fleet defaults, per-user and per-token caps; anonymous
    // callers are counted per client IP) and a backend slot are waited for in
    // one queue: a request over its lane cap is parked, not refused, and the
    // lane guards travel with the response body so a stream keeps its lane
    // until the last byte. A request without a model still hits the fleet
    // default, so omitting `model` cannot lift the cap.
    let admission = match admit_with_lanes(
        &balancer,
        identity.as_ref(),
        lane_ip.as_deref(),
        req_model.as_deref(),
        key.as_deref(),
        est_tokens,
        need_vision,
        allowed.as_ref(),
        Some(&ctx),
    )
    .await
    {
        Ok(done) => done,
        Err(reason) => {
            let (tag, message) = match &reason {
                WaitReason::Lanes(block) => (
                    "lanes",
                    format!(
                        "no lane to {} became free within the queue timeout ({} cap {})",
                        block.target, block.source, block.cap
                    ),
                ),
                WaitReason::Queue => (
                    "queue",
                    "no engine slot became free within the queue timeout".to_string(),
                ),
            };
            push_recent_with(
                &balancer.recent,
                tag,
                &path,
                StatusCode::GATEWAY_TIMEOUT.as_u16(),
                started.elapsed().as_millis() as u64,
                req_model.as_deref(),
                ctx.identity.to_json(),
            );
            return (
                StatusCode::GATEWAY_TIMEOUT,
                [(header::RETRY_AFTER, "5")],
                axum::Json(json!({
                    "error": {
                        "type": "queue_timeout",
                        "message": message
                    }
                })),
            )
                .into_response();
        }
    };
    let mut name = admission.backend;
    let mut guard = admission.guard;
    let lane_slots = admission.lanes;

    for attempt in 0..2 {
        let send = forward_reserved(
            &balancer,
            &name,
            &parts,
            &body,
            &path,
            guard,
            started,
            req_model.as_deref(),
            &ctx,
        )
        .await;
        match send {
            ForwardResult::Sent {
                response,
                status: _status,
            } => {
                // The guard/log bookkeeping lives in relay's LogGuard; the
                // model lanes and the token slot follow the body so a stream
                // keeps its lane until the last byte.
                return hold_request_slots(response, lane_slots, token_slot);
            }
            ForwardResult::ServerError { status, guard: g } => {
                // The engine answered with 5xx: it is up, but the request
                // failed there. First attempt: cool it down briefly and move
                // to another backend; second: surface the error.
                guard = g;
                drop(guard); // release the slot of the failing engine
                if attempt == 0 {
                    balancer.mark_down(&name).await;
                    match reserve_with_queue_with(
                        &balancer,
                        key.as_deref(),
                        est_tokens,
                        None,
                        req_model.as_deref(),
                        need_vision,
                        allowed.as_ref(),
                        Some(&ctx),
                    )
                    .await
                    {
                        Some((next, g)) => {
                            name = next;
                            guard = g;
                            continue;
                        }
                        None => {
                            return (
                                StatusCode::BAD_GATEWAY,
                                axum::Json(json!({ "error": { "message": format!("backend {name} failed with HTTP {status}, no queue slot available") } })),
                            )
                                .into_response();
                        }
                    }
                }
                return (
                    StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY),
                    axum::Json(json!({ "error": { "message": format!("backend {name} returned HTTP {status}") } })),
                )
                    .into_response();
            }
            ForwardResult::ContextOverflow {
                status,
                body: err_body,
                guard: g,
            } => {
                guard = g;
                drop(guard); // the rejecting engine must not keep the slot
                if attempt == 0 {
                    let excluded = name.clone();
                    if let Some((next, g2)) = reserve_with_queue_with(
                        &balancer,
                        key.as_deref(),
                        est_tokens,
                        Some(excluded.as_str()),
                        req_model.as_deref(),
                        need_vision,
                        allowed.as_ref(),
                        Some(&ctx),
                    )
                    .await
                    {
                        name = next;
                        guard = g2;
                        continue;
                    }
                }
                // No larger-window backend became free: surface the engine's
                // own explanation (the client can trim the history and retry).
                return Response::builder()
                    .status(StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_REQUEST))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(err_body))
                    .unwrap_or_else(|_| {
                        (StatusCode::BAD_REQUEST, "response build failed").into_response()
                    });
            }
            ForwardResult::ConnectError { err, guard: g } => {
                guard = g;
                drop(guard);
                balancer.mark_down(&name).await;
                // Retry through the gate: another backend may have a free
                // slot now; never forward unreserved inference traffic.
                if attempt == 0 {
                    let wait = Duration::from_secs_f64(balancer.hot().queue_timeout_s.max(0.0));
                    match tokio::time::timeout(
                        wait.min(Duration::from_secs(60)),
                        reserve_with_queue_with(
                            &balancer,
                            key.as_deref(),
                            est_tokens,
                            None,
                            req_model.as_deref(),
                            need_vision,
                            allowed.as_ref(),
                            Some(&ctx),
                        ),
                    )
                    .await
                    {
                        Ok(Some((next, g2))) => {
                            name = next;
                            guard = g2;
                            continue;
                        }
                        Ok(None) => {
                            return (
                                StatusCode::BAD_GATEWAY,
                                axum::Json(json!({ "error": { "message": err } })),
                            )
                                .into_response()
                        }
                        Err(_) => {
                            return (
                                StatusCode::GATEWAY_TIMEOUT,
                                axum::Json(
                                    json!({ "error": { "message": "no backend reachable" } }),
                                ),
                            )
                                .into_response()
                        }
                    }
                }
                return (
                    StatusCode::BAD_GATEWAY,
                    axum::Json(json!({ "error": { "message": err } })),
                )
                    .into_response();
            }
        }
    }
    unreachable!("retry loop returns")
}

enum ForwardResult {
    Sent {
        response: Response,
        status: u16,
    },
    ServerError {
        status: u16,
        guard: InflightGuard,
    },
    /// The engine rejected the prompt as longer than its served window (vLLM
    /// answers 400 "maximum context length is N"). The slot is released and
    /// the request is re-issued on a backend with a larger window; the
    /// buffered error is the fallback if no such backend is free.
    ContextOverflow {
        status: u16,
        body: Vec<u8>,
        guard: InflightGuard,
    },
    ConnectError {
        err: String,
        guard: InflightGuard,
    },
}

#[allow(clippy::too_many_arguments)]
/// Send a reserved request; the guard returns back to the caller on retry
/// paths so it can be dropped (releasing the slot) before moving on.
async fn forward_reserved(
    balancer: &Arc<Balancer>,
    name: &str,
    parts: &axum::http::request::Parts,
    body: &[u8],
    path: &str,
    guard: InflightGuard,
    started: Instant,
    model: Option<&str>,
    ctx: &RequestContext,
) -> ForwardResult {
    match forward_inner(balancer, name, parts, body, path).await {
        Ok(response) => {
            let status = response.status;
            if status >= 500 {
                return ForwardResult::ServerError { status, guard };
            }
            // A JSON 400/413 is small and worth reading: vLLM reports a
            // context overflow this way, and routing it to another engine
            // beats surfacing it to the client while a 512K backend exists.
            let is_json_error = matches!(status, 400 | 413)
                && response
                    .headers
                    .get(header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok())
                    .is_some_and(|ct| ct.contains("json"));
            if is_json_error {
                // Drain the (bounded) error body so it can be inspected and,
                // if needed, re-sent to another backend.
                let bytes = match response
                    .stream
                    .try_fold(Vec::new(), |mut acc, chunk| async move {
                        acc.extend_from_slice(&chunk);
                        Ok::<_, BoxError>(acc)
                    })
                    .await
                {
                    Ok(bytes) => Bytes::from(bytes),
                    Err(err) => {
                        return ForwardResult::Sent {
                            response: (StatusCode::BAD_GATEWAY, format!("backend {name}: {err}"))
                                .into_response(),
                            status: 502,
                        };
                    }
                };
                let text = String::from_utf8_lossy(&bytes).to_ascii_lowercase();
                let overflow = ["context length", "context_length", "too long", "exceeds"]
                    .iter()
                    .any(|needle| text.contains(needle));
                if overflow {
                    return ForwardResult::ContextOverflow {
                        status,
                        body: bytes.to_vec(),
                        guard,
                    };
                }
                let rebuilt = Response::builder()
                    .status(StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_REQUEST))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(bytes))
                    .unwrap_or_else(|_| {
                        (StatusCode::BAD_REQUEST, "response build failed").into_response()
                    });
                return ForwardResult::Sent {
                    response: rebuilt,
                    status,
                };
            }
            let relayed = relay(
                response,
                name,
                path,
                started,
                Some(guard),
                Arc::clone(&balancer.recent),
                Some(Arc::clone(&balancer.live_store)),
                model,
                Some(est_prompt_tokens(body)),
                ctx,
            );
            ForwardResult::Sent {
                response: relayed,
                status,
            }
        }
        Err(err) => ForwardResult::ConnectError {
            err: err.to_string(),
            guard,
        },
    }
}

/// Send without reservation (discovery/other paths).
async fn forward(
    balancer: &Arc<Balancer>,
    name: &str,
    parts: &axum::http::request::Parts,
    body: &[u8],
    path: &str,
    started: Instant,
    ctx: &RequestContext,
) -> anyhow::Result<(Response, u16)> {
    let response = forward_inner(balancer, name, parts, body, path).await?;
    let status = response.status;
    let relayed = relay(
        response,
        name,
        path,
        started,
        None,
        Arc::clone(&balancer.recent),
        None,
        None,
        None,
        ctx,
    );
    Ok((relayed, status))
}

/// Client headers worth forwarding; hop-by-hop headers and the body length are
/// recomputed by the outbound client.
pub(crate) fn forwarded_headers(parts: &axum::http::request::Parts) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for (header_name, header_value) in parts.headers.iter() {
        let lower = header_name.as_str().to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "host"
                | "connection"
                | "content-length"
                | "accept-encoding"
                | "transfer-encoding"
                | "expect"
                | "authorization"
        ) {
            continue;
        }
        headers.insert(header_name.clone(), header_value.clone());
    }
    headers
}

pub(crate) async fn forward_inner(
    balancer: &Arc<Balancer>,
    name: &str,
    parts: &axum::http::request::Parts,
    body: &[u8],
    path: &str,
) -> anyhow::Result<ProxyResponse> {
    let Some(backend) = balancer.backend(name) else {
        anyhow::bail!("unknown backend {name}");
    };
    // A cloud node may map a client model name onto the provider's own id.
    let remapped = remap_model_body(body, &backend.model_map);
    let body: &[u8] = remapped.as_deref().unwrap_or(body);
    if let Some(sock) = backend.unix_path() {
        // Local IPC: HTTP/1.1 over a Unix domain socket. The URI's authority
        // is a placeholder; hyperlocal's connector owns the socket.
        let client = balancer.unix_client_for(sock);
        let uri = UnixUri::new(sock, path);
        let mut request = hyper::Request::builder()
            .method(parts.method.clone())
            .uri(uri)
            .body(Full::new(Bytes::copy_from_slice(body)))?;
        *request.headers_mut() = forwarded_headers(parts);
        if let Some(key) = &backend.api_key {
            request.headers_mut().insert(
                header::AUTHORIZATION,
                hyper::header::HeaderValue::from_str(&format!("Bearer {key}"))?,
            );
        }
        let response = timeout(
            Duration::from_secs_f64(balancer.hot().read_timeout_s.max(1.0)),
            client.request(request),
        )
        .await??;
        let status = response.status().as_u16();
        let headers = response.headers().clone();
        let stream = response
            .into_body()
            .into_data_stream()
            .map(|chunk| chunk.map_err(|e| Box::new(e) as BoxError))
            .boxed();
        return Ok(ProxyResponse {
            status,
            headers,
            stream,
        });
    }
    let url = format!("{}{}", backend.http_base(), path);
    let mut request = balancer
        .client
        .request(parts.method.clone(), &url)
        .body(body.to_vec());
    for (header_name, header_value) in forwarded_headers(parts).iter() {
        request = request.header(header_name, header_value);
    }
    if let Some(key) = &backend.api_key {
        request = request.bearer_auth(key);
    }
    let response = request.send().await?;
    let status = response.status().as_u16();
    let headers = response.headers().clone();
    let stream = response
        .bytes_stream()
        .map(|chunk| chunk.map_err(|e| Box::new(e) as BoxError))
        .boxed();
    Ok(ProxyResponse {
        status,
        headers,
        stream,
    })
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn relay(
    response: ProxyResponse,
    name: &str,
    path: &str,
    started: Instant,
    guard: Option<InflightGuard>,
    recent: Arc<Mutex<VecDeque<Value>>>,
    live_store: Option<Arc<LiveStore>>,
    model: Option<&str>,
    prompt_est: Option<u32>,
    ctx: &RequestContext,
) -> Response {
    let status = response.status;
    let content_type = response
        .headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/json")
        .to_string();
    let cache_control = response
        .headers
        .get(header::CACHE_CONTROL)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let request_id = response
        .headers
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);

    let live = live_store.map(|store| {
        store.register(
            name.to_string(),
            model.map(str::to_string),
            prompt_est,
            ctx.identity.user.clone(),
            ctx.identity.client_ip.clone(),
            started,
        )
    });
    let live_request = live.as_ref().map(|handle| Arc::clone(&handle.request));
    let mut telemetry = RequestTelemetry::new(&content_type);
    telemetry.live = live_request;

    let body = Body::from_stream(GuardedStream {
        inner: response.stream,
        _inflight: guard,
        _log: LogGuard {
            name: name.to_string(),
            path: path.to_string(),
            status,
            model: model.map(str::to_string),
            started,
            prompt_est,
            telemetry,
            identity: ctx.identity.clone(),
            usage: ctx.usage.clone(),
            _live: live,
            recent,
        },
    });
    let mut builder = Response::builder()
        .status(StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY))
        .header(header::CONTENT_TYPE, content_type.clone());
    if let Some(value) = cache_control {
        builder = builder.header(header::CACHE_CONTROL, value);
    }
    if let Some(value) = request_id {
        builder = builder.header("x-request-id", value);
    }
    builder.body(body).unwrap_or_else(|_| {
        (StatusCode::INTERNAL_SERVER_ERROR, "response build failed").into_response()
    })
}
