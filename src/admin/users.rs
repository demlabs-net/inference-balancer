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

/// Users and tokens as the fleet sees them (hashes never leave the store).
pub(crate) async fn admin_users(
    State(balancer): State<Arc<Balancer>>,
    _gate: AdminGate,
) -> Response {
    let Some(store) = balancer.store.as_ref() else {
        return no_store("users and tokens need one");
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
    // One token view for both lists below; the parent is implied for the
    // per-user list and named (possibly dangling) for orphans.
    let render_token = |token: &crate::store::TokenCfg| -> Value {
        let day_usage = snapshot.usage_total(&token.id, &day);
        let month_usage = snapshot.usage_total(&token.id, &month);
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
            "day": { "tokens": day_usage.tokens(), "requests": day_usage.requests },
            "month": { "tokens": month_usage.tokens(), "requests": month_usage.requests },
        })
    };
    let users: Vec<Value> = snapshot
        .users
        .values()
        .map(|user| {
            let tokens: Vec<Value> = snapshot
                .tokens
                .values()
                .filter(|token| token.user.as_deref() == Some(user.name.as_str()))
                .map(render_token)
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
        .map(render_token)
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

/// Apply an admin create/update body to a user object. Absent fields keep the
/// stored value (lane map, commercial flag, plan); `null`/empty clears where
/// documented. Used both for CAS updates of an existing user and for creation.
fn apply_user_body(user: &mut store::UserCfg, body: &UserBody) {
    user.display = body.display.clone();
    user.note = body.note.clone();
    user.enabled = body.enabled;
    match &body.model_lanes {
        None => {}
        Some(Some(lanes)) if !lanes.is_empty() => user.model_lanes = Some(lanes.clone()),
        Some(_) => user.model_lanes = None,
    }
    if let Some(commercial) = body.commercial {
        user.commercial = Some(commercial);
    }
    if let Some(plan) = &body.plan {
        let plan = plan.trim();
        user.plan = (!plan.is_empty()).then(|| plan.to_string());
    }
}

pub(crate) async fn admin_user_save(
    State(balancer): State<Arc<Balancer>>,
    _gate: AdminGate,
    axum::Json(body): axum::Json<UserBody>,
) -> Response {
    let Some(store) = balancer.store.as_ref() else {
        return no_store("users and tokens need one");
    };
    let name = body.name.trim().to_string();
    if name.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            axum::Json(json!({"ok": false, "error": "a user needs a name"})),
        )
            .into_response();
    }
    if let Some(plan) = body.plan.as_deref().map(str::trim).filter(|p| !p.is_empty()) {
        if let Some(pricing) = store.snapshot().pricing.as_ref() {
            if !pricing.plans.contains_key(plan) {
                return (
                    StatusCode::BAD_REQUEST,
                    axum::Json(json!({"ok": false, "error": format!("unknown plan '{plan}': it is not in the price list")})),
                )
                    .into_response();
            }
        }
    }
    // Freeze the previous month's terms before a plan/commercial change can
    // overwrite them (the month is already closed).
    let _ = crate::billing::freeze_closed_month(store).await;
    let existing = store.snapshot().users.contains_key(&name);
    let result = if existing {
        store
            .update_user(&name, |user| apply_user_body(user, &body))
            .await
            .map(|updated| updated.is_some())
    } else {
        let mut user = store::UserCfg {
            name: name.clone(),
            enabled: body.enabled,
            created_at: Some(utc_day()),
            ..Default::default()
        };
        apply_user_body(&mut user, &body);
        user.name = name.clone();
        user.created_at = Some(utc_day());
        store.put_user(&user).await.map(|_| true)
    };
    match result {
        Ok(true) => {
            balancer.audit("user_saved", json!({"name": name}));
            axum::Json(json!({"ok": true, "name": name})).into_response()
        }
        Ok(false) => (
            StatusCode::NOT_FOUND,
            axum::Json(json!({"ok": false, "error": "user disappeared while saving"})),
        )
            .into_response(),
        Err(err) => store_err(&err),
    }
}

pub(crate) async fn admin_user_delete(
    State(balancer): State<Arc<Balancer>>,
    _gate: AdminGate,
    axum::extract::Path(name): axum::extract::Path<String>,
) -> Response {
    let Some(store) = balancer.store.as_ref() else {
        return no_store("users and tokens need one");
    };
    let _ = crate::billing::freeze_closed_month(store).await;
    match store.delete_user(&name).await {
        Ok(()) => {
            balancer.audit("user_deleted", json!({"name": name}));
            axum::Json(json!({"ok": true})).into_response()
        }
        Err(err) => store_err(&err),
    }
}

/// A token allowlist naming a backend that does not exist would pass admission
/// and then park every request until the queue timeout; reject it up front.
fn unknown_token_backends(store: &store::Store, backends: &[String]) -> Option<String> {
    if backends.is_empty() {
        return None;
    }
    let snapshot = store.snapshot();
    let unknown: Vec<&str> = backends
        .iter()
        .map(String::as_str)
        .filter(|name| !snapshot.backends.contains_key(*name))
        .collect();
    (!unknown.is_empty()).then(|| format!("unknown backend(s): {}", unknown.join(", ")))
}

/// Create a token: the secret is generated here, stored as sha256 and shown
/// exactly once in the response.
pub(crate) async fn admin_token_create(
    State(balancer): State<Arc<Balancer>>,
    _gate: AdminGate,
    axum::Json(body): axum::Json<TokenCreate>,
) -> Response {
    let Some(store) = balancer.store.as_ref() else {
        return no_store("users and tokens need one");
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
    if let Some(error) = unknown_token_backends(store, &body.backends) {
        return (
            StatusCode::BAD_REQUEST,
            axum::Json(json!({"ok": false, "error": error})),
        )
            .into_response();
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
        Err(err) => store_err(&err),
    }
}

pub(crate) async fn admin_token_patch(
    State(balancer): State<Arc<Balancer>>,
    _gate: AdminGate,
    axum::extract::Path(id): axum::extract::Path<String>,
    axum::Json(body): axum::Json<TokenPatch>,
) -> Response {
    let Some(store) = balancer.store.as_ref() else {
        return no_store("users and tokens need one");
    };
    if let Some(user) = body.user.as_deref() {
        if !user.is_empty() && !store.snapshot().users.contains_key(user) {
            return (
                StatusCode::BAD_REQUEST,
                axum::Json(json!({"ok": false, "error": format!("no such user '{user}': create the user first, or leave it unassigned")})),
            )
                .into_response();
        }
    }
    if let Some(backends) = body.backends.as_ref() {
        if let Some(error) = unknown_token_backends(store, backends) {
            return (
                StatusCode::BAD_REQUEST,
                axum::Json(json!({"ok": false, "error": error})),
            )
                .into_response();
        }
    }
    let result = store
        .update_token(&id, |token| {
            if let Some(enabled) = body.enabled {
                token.enabled = enabled;
            }
            if let Some(note) = &body.note {
                token.note = Some(note.clone());
            }
            if let Some(user) = &body.user {
                token.user = (!user.is_empty()).then(|| user.clone());
            }
            if let Some(models) = &body.models {
                token.models = models.clone();
            }
            if let Some(backends) = &body.backends {
                token.backends = backends.clone();
            }
            if let Some(value) = body.rpm {
                token.rpm = (value > 0).then_some(value);
            }
            if let Some(value) = body.concurrency {
                token.concurrency = (value > 0).then_some(value);
            }
            if let Some(lanes) = &body.model_lanes {
                token.model_lanes = (!lanes.is_empty()).then(|| lanes.clone());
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
        })
        .await;
    match result {
        Ok(Some(_)) => {
            balancer.audit("token_updated", json!({"id": id}));
            axum::Json(json!({"ok": true})).into_response()
        }
        Ok(None) => (
            StatusCode::NOT_FOUND,
            axum::Json(json!({"ok": false, "error": "unknown token"})),
        )
            .into_response(),
        Err(err) => store_err(&err),
    }
}

/// Replace a token's secret, keeping its id, limits and history.
pub(crate) async fn admin_token_rotate(
    State(balancer): State<Arc<Balancer>>,
    _gate: AdminGate,
    axum::extract::Path(id): axum::extract::Path<String>,
) -> Response {
    let Some(store) = balancer.store.as_ref() else {
        return no_store("users and tokens need one");
    };
    let secret = format!("ib_{}", random_hex(32));
    let hint = token_hint(&secret);
    let hash = hash_secret(&secret);
    match store
        .update_token(&id, |token| {
            token.hash = hash.clone();
            token.hint = hint.clone();
        })
        .await
    {
        Ok(Some(_)) => {
            balancer.audit("token_rotated", json!({"id": id}));
            axum::Json(json!({
                "ok": true,
                "id": id,
                "hint": hint,
                "token": secret,
                "message": "the previous secret stops working now",
            }))
            .into_response()
        }
        Ok(None) => (
            StatusCode::NOT_FOUND,
            axum::Json(json!({"ok": false, "error": "unknown token"})),
        )
            .into_response(),
        Err(err) => store_err(&err),
    }
}

pub(crate) async fn admin_token_delete(
    State(balancer): State<Arc<Balancer>>,
    _gate: AdminGate,
    axum::extract::Path(id): axum::extract::Path<String>,
) -> Response {
    let Some(store) = balancer.store.as_ref() else {
        return no_store("users and tokens need one");
    };
    match store.delete_token(&id).await {
        Ok(()) => {
            balancer.audit("token_deleted", json!({"id": id}));
            axum::Json(json!({"ok": true})).into_response()
        }
        Err(err) => store_err(&err),
    }
}

#[derive(Deserialize)]
pub(crate) struct AuthModeBody {
    mode: String,
}

/// Switch client authentication between open and token-required, fleet-wide.
pub(crate) async fn admin_auth_mode(
    State(balancer): State<Arc<Balancer>>,
    _gate: AdminGate,
    axum::Json(body): axum::Json<AuthModeBody>,
) -> Response {
    let mode = body.mode.trim().to_ascii_lowercase();
    if mode != "open" && mode != "token" {
        return (
            StatusCode::BAD_REQUEST,
            axum::Json(json!({"ok": false, "error": "mode must be open or token"})),
        )
            .into_response();
    }
    let Some(store) = balancer.store.as_ref() else {
        return no_store("users and tokens need one");
    };
    let chosen = mode.clone();
    match store
        .update_settings(|settings| settings.auth_mode = Some(chosen.clone()))
        .await
    {
        Ok(_) => {
            balancer.audit("auth_mode", json!({"mode": mode}));
            axum::Json(json!({"ok": true, "auth_mode": mode})).into_response()
        }
        Err(err) => store_err(&err),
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
    _gate: AdminGate,
    axum::Json(body): axum::Json<ModelLanesBody>,
) -> Response {
    let Some(store) = balancer.store.as_ref() else {
        return no_store("users and tokens need one");
    };
    let policy = match body.policy.as_deref() {
        Some(policy) => {
            let policy = policy.trim().to_ascii_lowercase();
            if policy != "local" && policy != "closed" {
                return (
                    StatusCode::BAD_REQUEST,
                    axum::Json(json!({"ok": false, "error": "policy must be local or closed"})),
                )
                    .into_response();
            }
            Some(policy)
        }
        None => None,
    };
    let models = (!body.models.is_empty()).then_some(body.models);
    let default_lanes = body.default_lanes.filter(|limit| *limit > 0);
    let totals = (!body.totals.is_empty()).then_some(body.totals);
    let total_default = body.total_default.filter(|limit| *limit > 0);
    let update = store
        .update_settings(|settings| {
            settings.model_lanes = models.clone();
            settings.model_lanes_default = default_lanes;
            settings.model_lanes_total = totals.clone();
            settings.model_lanes_total_default = total_default;
            if let Some(policy) = &policy {
                settings.lane_store_policy = Some(policy.clone());
            }
        })
        .await;
    match update {
        Ok(_) => {
            let settings = store.snapshot().settings;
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
        Err(err) => store_err(&err),
    }
}
