//! Client identity: tokens, users, limits, admin sessions, dashboard access.

use super::*;

/// Admin login session lifetime.
pub(crate) const ADMIN_SESSION_TTL: Duration = Duration::from_secs(8 * 3600);

static SESSION_SEQ: AtomicU64 = AtomicU64::new(1);

impl Balancer {
    /// Admin access = dashboard token/cookie, or a live password session, or a
    /// client token explicitly flagged `admin`. With no admin_password
    /// configured the admin stays open (as before). The password is read from
    /// the live (hot) config so a fleet-store change takes effect without a
    /// restart — the same source the admin UI reports from.
    pub(crate) async fn admin_authorized(&self, headers: &HeaderMap) -> bool {
        // With a password configured the admin is password-only: a dashboard
        // token (or no token at all) must not bypass it.
        let hot = self.hot();
        let Some(password) = hot
            .admin_password
            .as_deref()
            .filter(|password| !password.is_empty())
        else {
            return dashboard_allowed(self, headers);
        };
        if let Some(sid) = cookie_value(headers, "inference_admin") {
            let sessions = self.admin_sessions.read().await;
            let fingerprint = password_fingerprint(password);
            if sessions.get(&sid).is_some_and(|(at, fp)| {
                at.elapsed() <= ADMIN_SESSION_TTL && fp == &fingerprint
            }) {
                return true;
            }
        }
        // A client token flagged `admin` opens the admin with its own key; the
        // owning user must still exist and be enabled, exactly as in identify().
        if let Some(secret) = client_token(headers) {
            let token = {
                let tokens = self.tokens.read().unwrap_or_else(|p| p.into_inner());
                tokens.get(&hash_secret(&secret)).cloned()
            };
            if let Some(token) = token {
                if !token.enabled || !token.admin {
                    return false;
                }
                if let Some(user) = token.user.as_deref() {
                    let users = self.users.read().unwrap_or_else(|p| p.into_inner());
                    return users.get(user).is_some_and(|row| row.enabled);
                }
                return true;
            }
        }
        false
    }

    /// Sensitive read endpoints used by admin tabs (statistics, billing): a
    /// configured dashboard token still grants access, but the open-dashboard
    /// fallback (no dashboard_token) must not bypass an admin_password. With
    /// neither secret configured the dashboard remains open, as before.
    pub(crate) async fn admin_or_dashboard_authorized(&self, headers: &HeaderMap) -> bool {
        let dashboard_configured = self
            .hot()
            .dashboard_token
            .as_deref()
            .is_some_and(|token| !token.is_empty());
        if dashboard_configured && dashboard_allowed(self, headers) {
            return true;
        }
        self.admin_authorized(headers).await
    }
}

/// Sessions are bound to the password that created them: rotating the fleet
/// admin_password invalidates every cookie issued for the previous one.
pub(crate) fn password_fingerprint(password: &str) -> String {
    hex(&Sha256::digest(password.as_bytes()))
}

/// Compare through SHA-256 so the comparison does not leak the token length; the value itself is
/// configured as URL/Cookie-safe text.
pub(crate) fn token_matches(expected: &str, provided: &str) -> bool {
    Sha256::digest(expected.as_bytes()) == Sha256::digest(provided.as_bytes())
}

pub(crate) fn cookie_value(headers: &HeaderMap, wanted: &str) -> Option<String> {
    headers
        .get(header::COOKIE)
        .and_then(|value| value.to_str().ok())
        .and_then(|cookies| {
            cookies.split(';').find_map(|part| {
                let (name, value) = part.trim().split_once('=')?;
                (name == wanted).then(|| value.to_string())
            })
        })
}

fn cookie_token(headers: &HeaderMap) -> Option<String> {
    cookie_value(headers, "strata_dashboard")
}

// ── client identity, tokens and limits ───────────────────────────────────
/// A resolved client token: everything the proxy needs to admit the request
/// and to tag its log row.
#[derive(Clone, Debug)]
pub(crate) struct Identity {
    pub(crate) token: store::TokenCfg,
}

/// Who made the request, as it appears in the request log. Engine-side
/// telemetry rows have no identity; the dashboard renders them as "—".
#[derive(Clone, Default, Debug)]
pub(crate) struct RequestIdentity {
    pub(crate) client_ip: Option<String>,
    pub(crate) user: Option<String>,
    pub(crate) token_id: Option<String>,
    pub(crate) token_hint: Option<String>,
}

impl RequestIdentity {
    pub(crate) fn to_json(&self) -> Value {
        json!({
            "client_ip": self.client_ip,
            "user": self.user,
            "token_id": self.token_id,
            "token_hint": self.token_hint,
        })
    }
}

/// What the proxy carries into every forward/relay of one request: the log
/// identity and the quota sink (both absent for anonymous traffic).
#[derive(Clone, Default)]
pub(crate) struct RequestContext {
    pub(crate) identity: RequestIdentity,
    pub(crate) usage: Option<UsageSink>,
}

/// The client's token: `Authorization: Bearer …` (OpenAI style) or `x-api-key`.
fn client_token(headers: &HeaderMap) -> Option<String> {
    if let Some(value) = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
    {
        if let Some((scheme, token)) = value.split_once(' ') {
            if scheme.eq_ignore_ascii_case("Bearer") {
                let token = token.trim();
                if !token.is_empty() {
                    return Some(token.to_string());
                }
            }
        }
    }
    headers
        .get("x-api-key")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|token| !token.is_empty())
        .map(str::to_string)
}

/// The `ib_xxxxxx…yyyy` label the admin shows for a token. Safe for any input:
/// the secret here may come straight from a client (`identify` logs it for a
/// rejected key), and byte-slicing a short or non-ASCII string would panic.
pub(crate) fn token_hint(secret: &str) -> String {
    let chars: Vec<char> = secret.chars().collect();
    if chars.len() >= 13 {
        let head: String = chars[..9].iter().collect();
        let tail: String = chars[chars.len() - 4..].iter().collect();
        format!("{head}…{tail}")
    } else {
        format!("len={} chars", chars.len())
    }
}

pub(crate) fn hash_secret(secret: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(secret.as_bytes());
    hasher
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// `*` and `?` globs, enough for model allowlists (`qwen3.8-*`).
pub(crate) fn glob_match(pattern: &str, text: &str) -> bool {
    fn helper(pattern: &[u8], text: &[u8]) -> bool {
        match pattern.first() {
            None => text.is_empty(),
            Some(b'*') => {
                helper(&pattern[1..], text) || (!text.is_empty() && helper(pattern, &text[1..]))
            }
            Some(b'?') => !text.is_empty() && helper(&pattern[1..], &text[1..]),
            Some(byte) => !text.is_empty() && *byte == text[0] && helper(&pattern[1..], &text[1..]),
        }
    }
    helper(pattern.as_bytes(), text.as_bytes())
}

/// The hop a request came from. `X-Forwarded-For` is only trusted when the
/// bootstrap config says so (a reverse proxy in front of the balancer).
pub(crate) fn client_ip(
    headers: &HeaderMap,
    peer: Option<std::net::SocketAddr>,
    trust_xff: bool,
) -> Option<String> {
    if trust_xff {
        if let Some(value) = headers
            .get("x-forwarded-for")
            .and_then(|value| value.to_str().ok())
        {
            if let Some(first) = value
                .split(',')
                .next()
                .map(str::trim)
                .filter(|part| !part.is_empty())
            {
                return Some(first.to_string());
            }
        }
    }
    peer.map(|addr| addr.ip().to_string())
}

impl Balancer {
    fn auth_mode(&self) -> String {
        self.hot().auth_mode
    }

    pub(crate) fn trust_forwarded_for(&self) -> bool {
        self.hot().trust_forwarded_for
    }

    /// Resolve the caller's token. A token that is presented but unknown is an
    /// error even in open mode: silently ignoring it would turn a typo into
    /// anonymous traffic. In `token` mode a missing token is an error too.
    // The error path is a ready-to-send 401/403: boxing it would only move the
    // allocation to every call site that returns it.
    #[allow(clippy::result_large_err)]
    pub(crate) fn identify(&self, headers: &HeaderMap) -> Result<Option<Identity>, Response> {
        let Some(secret) = client_token(headers) else {
            if self.auth_mode() == "token" {
                return Err(api_error(
                    StatusCode::UNAUTHORIZED,
                    "missing_api_key",
                    "an API token is required: Authorization: Bearer <token>",
                ));
            }
            return Ok(None);
        };
        let hash = hash_secret(&secret);
        let token = self.tokens.read().unwrap().get(&hash).cloned();
        let Some(token) = token else {
            // A client-reported "unknown API token" is invisible otherwise:
            // the request never reaches the access log. The hint is enough to
            // tell a stale key from a missing store entry.
            let hint = token_hint(&secret);
            self.audit(
                "token_rejected",
                json!({"reason": "unknown token", "hint": hint}),
            );
            eprintln!("[balancer] rejected an unknown API token ({hint})");
            return Err(api_error(
                StatusCode::UNAUTHORIZED,
                "invalid_api_key",
                "unknown API token",
            ));
        };
        if !token.enabled {
            return Err(api_error(
                StatusCode::FORBIDDEN,
                "token_disabled",
                "this API token is disabled",
            ));
        }
        if let Some(user) = token.user.as_deref() {
            let users = self.users.read().unwrap();
            match users.get(user) {
                None => {
                    return Err(api_error(
                        StatusCode::FORBIDDEN,
                        "user_unknown",
                        "the token's user is not defined",
                    ))
                }
                Some(row) if !row.enabled => {
                    return Err(api_error(
                        StatusCode::FORBIDDEN,
                        "user_disabled",
                        "the token's user is disabled",
                    ))
                }
                Some(_) => {}
            }
        }
        // Record the use at most once a minute per node: `last_used` is a UI
        // hint, not an audit log, and a write per request would put Raft on
        // the hot path.
        let due = {
            let mut last = self.token_last_used.write().unwrap();
            let entry = last
                .entry(token.id.clone())
                .or_insert_with(|| Instant::now() - Duration::from_secs(3600));
            let due = entry.elapsed() > Duration::from_secs(60);
            if due {
                *entry = Instant::now();
            }
            due
        };
        if due {
            if let Some(store) = self.store.clone() {
                let mut updated = token.clone();
                updated.last_used = Some(format!("{} {}", utc_day(), utc_clock()));
                tokio::spawn(async move {
                    let _ = store.put_token(&updated).await;
                });
            }
        }
        Ok(Some(Identity { token }))
    }

    /// Model allowlist, rpm and token quotas. Called once per inference
    /// request, before a slot is reserved. The concurrency slot and the model
    /// lanes need atomics and are taken right after this check.
    // Same as `identify`: the Err variant is the exact refusal response.
    #[allow(clippy::result_large_err)]
    pub(crate) fn admit(&self, identity: &Identity, model: Option<&str>) -> Result<(), Response> {
        let token = &identity.token;
        if !token.models.is_empty() {
            let allowed = model.is_some_and(|requested| {
                token
                    .models
                    .iter()
                    .any(|pattern| glob_match(pattern, requested))
            });
            if !allowed {
                return Err(api_error(
                    StatusCode::FORBIDDEN,
                    "model_not_allowed",
                    &format!("this token may only use {:?}", token.models),
                ));
            }
        }
        if let Some(limit) = token.rpm.filter(|limit| *limit > 0) {
            let mut windows = self.token_rpm.write().unwrap();
            let entry = windows.entry(token.id.clone()).or_default();
            let cutoff = Instant::now() - Duration::from_secs(60);
            while entry.front().is_some_and(|at| *at < cutoff) {
                entry.pop_front();
            }
            if entry.len() as u32 >= limit {
                return Err(api_error(
                    StatusCode::TOO_MANY_REQUESTS,
                    "rate_limited",
                    &format!("this token allows {limit} requests per minute"),
                ));
            }
            entry.push_back(Instant::now());
        }
        // The concurrency slot is a fleet CAS counter taken right after
        // `admit` (see `acquire_one_lane`): checking a local counter here and
        // incrementing it later let two parallel requests both pass the check.
        if let Some(limit) = token.daily_tokens.filter(|limit| *limit > 0) {
            if self.token_usage(&token.id, &utc_day()) >= limit {
                return Err(api_error(
                    StatusCode::TOO_MANY_REQUESTS,
                    "quota_exceeded",
                    "the token's daily token quota is exhausted",
                ));
            }
        }
        if let Some(limit) = token.monthly_tokens.filter(|limit| *limit > 0) {
            if self.token_usage(&token.id, &utc_month()) >= limit {
                return Err(api_error(
                    StatusCode::TOO_MANY_REQUESTS,
                    "quota_exceeded",
                    "the token's monthly token quota is exhausted",
                ));
            }
        }
        Ok(())
    }
}

/// Unpredictable-enough session id without a new dependency: SHA-256 over the
/// clock, a process counter and the configured password.
pub(crate) fn new_session_id(password: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(password.as_bytes());
    hasher.update(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos().to_le_bytes())
            .unwrap_or([0u8; 16]),
    );
    hasher.update(SESSION_SEQ.fetch_add(1, Ordering::Relaxed).to_le_bytes());
    hex(&hasher.finalize())
}

/// The dashboard and its API are open unless `dashboard_token` is configured. A browser gets the
/// cookie from `/dashboard?token=...`; scripts may use `Authorization: Bearer` or X-Dashboard-Token.
pub(crate) fn dashboard_allowed(balancer: &Balancer, headers: &HeaderMap) -> bool {
    let hot = balancer.hot();
    let Some(expected) = hot
        .dashboard_token
        .as_deref()
        .filter(|token| !token.is_empty())
    else {
        return true;
    };
    if let Some(token) = cookie_token(headers) {
        if token_matches(expected, &token) {
            return true;
        }
    }
    if let Some(value) = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
    {
        if let Some((scheme, token)) = value.split_once(' ') {
            if scheme.eq_ignore_ascii_case("Bearer") && token_matches(expected, token.trim()) {
                return true;
            }
        }
    }
    if let Some(token) = headers
        .get("x-dashboard-token")
        .and_then(|value| value.to_str().ok())
    {
        if token_matches(expected, token) {
            return true;
        }
    }
    false
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
