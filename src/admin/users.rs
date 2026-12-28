//! Users, tokens, client authentication mode and the fleet-wide model lane defaults.

use super::*;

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
    /// Billing marker. Absent = keep the stored value.
    #[serde(default)]
    pub(crate) commercial: Option<bool>,
    /// Subscription set from the price list. Absent = keep the stored plan;
    /// an empty string clears it.
    #[serde(default)]
    pub(crate) plan: Option<String>,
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
                "commercial": user.commercial.unwrap_or(false),
                "plan": user.plan,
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
        commercial: body
            .commercial
            .or_else(|| previous.as_ref().and_then(|user| user.commercial)),
        plan: match body.plan {
            None => previous.as_ref().and_then(|user| user.plan.clone()),
            Some(plan) => {
                let plan = plan.trim().to_string();
                (!plan.is_empty()).then_some(plan)
            }
        },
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
    // A token naming an unknown user would land in `unassigned` and answer
    // 403 user_unknown on every call — reject it instead of storing a dud.
    if let Some(user) = body.user.as_deref().filter(|u| !u.is_empty()) {
        if !store.snapshot().users.contains_key(user) {
            return (
                StatusCode::BAD_REQUEST,
                axum::Json(json!({"ok": false, "error": format!("no such user '{user}': create the user first, or leave it unassigned")})),
            )
                .into_response();
        }
    }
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
        if !user.is_empty() && !store.snapshot().users.contains_key(&user) {
            return (
                StatusCode::BAD_REQUEST,
                axum::Json(json!({"ok": false, "error": format!("no such user '{user}': create the user first, or leave it unassigned")})),
            )
                .into_response();
        }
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
