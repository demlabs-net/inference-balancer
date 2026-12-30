//! What the bucket holds: keys, value types, and the snapshot they build.

use super::*;

pub(super) const KEY_SETTINGS: &str = "settings";

/// The fleet price list of subscription sets (single key): token limits and
/// per-model overage tariffs, the base of `/api/billing`.
pub(super) const KEY_PRICING: &str = "pricing";

const KEY_BACKEND_PREFIX: &str = "backend.";

const KEY_USER_PREFIX: &str = "user.";

const KEY_TOKEN_PREFIX: &str = "token.";

const KEY_USAGE_PREFIX: &str = "usage.";

/// Time-bucketed usage rollups (ledger v2, the statistics and billing source):
/// `rollup.<node>.<token>.<bucket>.<model-slug>.<user-slug>`, bucket = `2026-12-28`
/// (day) or `2026-12-28T14` (hour). Each node owns and prunes its own buckets.
const KEY_ROLLUP_PREFIX: &str = "rollup.";

/// Frozen billing terms for a closed month: `billing.<YYYY-MM>`. Written once
/// when the month closes (or right before its terms would change) so editing
/// the price list or a user's plan/commercial flag later cannot rewrite the
/// already-closed month's bill.
pub(super) const KEY_BILLING_PREFIX: &str = "billing.";

/// Legacy fleet-wide boards (`dashboard.<name>`). Read once at startup and
/// copied into each node's own namespace.
const KEY_DASHBOARD_PREFIX: &str = "dashboard.";

/// Per-node boards (`board.<node>.<name>`): every balancer keeps its own set.
pub(super) const KEY_BOARD_PREFIX: &str = "board.";

/// Per-node default board (`board_default.<node>`).
pub(super) const KEY_BOARD_DEFAULT_PREFIX: &str = "board_default.";

/// A person (or team) the fleet recognises. Tokens belong to a user; a token
/// without one is still valid and shows as "anonymous".
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
pub(crate) struct UserCfg {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Per-model lane caps for this user: `model -> max concurrent requests`.
    /// A value replaces the fleet default for that model; `0` explicitly
    /// removes it for this user. Missing models fall back to the fleet values.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_lanes: Option<BTreeMap<String, u32>>,
    /// This user is a customer: their spend is billed per the price list.
    /// Internal (non-commercial) users still see the computed cost — it is
    /// what their usage would cost — but it is marked informational.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commercial: Option<bool>,
    /// Name of the subscription set in the price list that covers this user.
    /// A commercial user without a plan is billed pay-as-you-go on the
    /// price list's `default` plan.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
}

/// A client credential. Only `sha256(secret)` is stored here; the secret is
/// shown once when the admin creates the token.
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
pub(crate) struct TokenCfg {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub hash: String,
    /// `ib_1a2b…9f` — safe to show in lists and request rows.
    #[serde(default)]
    pub hint: String,
    /// Model globs (`qwen3.8-*`); empty = every model the fleet serves.
    #[serde(default)]
    pub models: Vec<String>,
    /// Backend names this token may use; empty = every node.
    #[serde(default)]
    pub backends: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rpm: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrency: Option<u32>,
    /// Per-model lane caps for this token (a role), tighter than the user's:
    /// `model -> max concurrent requests`; `0` = no token-level cap.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_lanes: Option<BTreeMap<String, u32>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub daily_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub monthly_tokens: Option<u64>,
    /// May authenticate the admin UI/API when `admin.allow_token_auth` is on.
    #[serde(default)]
    pub admin: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_used: Option<String>,
}

/// Token usage counters. Each node publishes its own absolute totals for a
/// window; the fleet total is the sum of the per-node keys. `cached` and
/// `reasoning` are parts of `prompt`/`completion`, kept apart for the price
/// model (cache hits and thinking tokens are usually cheaper).
#[derive(Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq)]
pub(crate) struct Usage {
    #[serde(default)]
    pub prompt: u64,
    #[serde(default)]
    pub completion: u64,
    #[serde(default)]
    pub requests: u64,
    #[serde(default)]
    pub cached: u64,
    #[serde(default)]
    pub reasoning: u64,
}

impl Usage {
    pub fn tokens(&self) -> u64 {
        self.prompt.saturating_add(self.completion)
    }

    pub fn add(&mut self, prompt: u64, completion: u64, cached: u64, reasoning: u64) {
        self.prompt = self.prompt.saturating_add(prompt);
        self.completion = self.completion.saturating_add(completion);
        self.requests = self.requests.saturating_add(1);
        self.cached = self.cached.saturating_add(cached);
        self.reasoning = self.reasoning.saturating_add(reasoning);
    }

    pub fn merge(&mut self, other: &Usage) {
        self.prompt = self.prompt.saturating_add(other.prompt);
        self.completion = self.completion.saturating_add(other.completion);
        self.requests = self.requests.saturating_add(other.requests);
        self.cached = self.cached.saturating_add(other.cached);
        self.reasoning = self.reasoning.saturating_add(other.reasoning);
    }
}

/// One time bucket of usage for one token and model. The key carries a
/// NATS-safe slug of the model; the original name lives in the value so the
/// statistics page can label rows honestly. `user` is recorded at accounting
/// time so a deleted or reassigned token cannot rewrite closed periods; rows
/// written before this field existed resolve through the live snapshot.
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
pub(crate) struct Rollup {
    #[serde(default)]
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user: Option<String>,
    #[serde(flatten)]
    pub usage: Usage,
}

/// Tunables that live in the bucket. Absent fields keep the bootstrap value.
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub(crate) struct Settings {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub poll_interval_s: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stick_ttl_s: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub connect_timeout_s: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_timeout_s: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub down_cooldown_s: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_timeout_s: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shutdown_drain_s: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admin_password: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dashboard_token: Option<String>,
    /// Other balancers of the fleet (display-only peer views).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peers: Option<Vec<String>>,
    /// `open` (default) or `token` — the stage-2 client auth mode.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_mode: Option<String>,
    /// Trust `X-Forwarded-For` for the client address.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trust_forwarded_for: Option<bool>,
    /// Dashboard opened by default in the UI.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dashboard_default: Option<String>,
    /// Fleet-wide default lane cap per user for each model:
    /// `model -> max concurrent requests`. A user's own map overrides it.
    /// `0` (or a missing entry) means unlimited.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_lanes: Option<BTreeMap<String, u32>>,
    /// Lane cap for models that are not listed in `model_lanes`
    /// (`0`/absent = unlimited). Applies per user, like the per-model values.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_lanes_default: Option<u32>,
    /// Fleet-wide total lane cap per model (all users together). This is the
    /// ceiling for the model itself, independent of the per-user maps.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_lanes_total: Option<BTreeMap<String, u32>>,
    /// Fleet-wide total cap for models without an entry in
    /// `model_lanes_total` (`0`/absent = unlimited).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_lanes_total_default: Option<u32>,
    /// What to do with lane caps when the counter store is unreachable:
    /// `local` (default) keeps serving with per-node counters, `closed` parks
    /// the request until the store is back (no over-admission, no inference
    /// with an unenforceable fleet cap).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lane_store_policy: Option<String>,
}

/// A subscription set on the price list: how many tokens are included per
/// month and what the overage costs per million tokens, model by model.
/// `overage` maps a model name (`"*"` = any model not listed) to a rate.
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq)]
pub(crate) struct Plan {
    /// Included token allowance per calendar month (`prompt + completion`).
    #[serde(default)]
    pub monthly_tokens: u64,
    /// Flat price of the set per month, in the price list's currency.
    #[serde(default)]
    pub price: f64,
    /// Overage tariffs per million tokens. `cached` is a part of `prompt`
    /// and `reasoning` a part of `completion`, priced separately when set.
    #[serde(default)]
    pub overage: BTreeMap<String, ModelPrice>,
}

/// One model's overage tariff per million tokens (a missing/zero part is
/// simply not charged).
#[derive(Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq)]
pub(crate) struct ModelPrice {
    #[serde(default)]
    pub prompt: f64,
    #[serde(default)]
    pub completion: f64,
    #[serde(default)]
    pub cached: f64,
    #[serde(default)]
    pub reasoning: f64,
}

/// The fleet price list, stored under the single `pricing` key. A commercial
/// user without their own plan is billed on the `default` plan pay-as-you-go.
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq)]
pub(crate) struct PriceList {
    #[serde(default)]
    pub currency: String,
    #[serde(default)]
    pub plans: BTreeMap<String, Plan>,
}

/// A user's billing-relevant terms captured in a closed-month snapshot.
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
pub(crate) struct BillingUser {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commercial: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan: Option<String>,
}

/// The frozen billing terms of one closed month (price list + user plans).
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq)]
pub(crate) struct BillingMonth {
    #[serde(default)]
    pub pricing: Option<PriceList>,
    #[serde(default)]
    pub users: BTreeMap<String, BillingUser>,
}

/// What the fleet agrees on right now.
#[derive(Debug, Clone, Default)]
pub(crate) struct Snapshot {
    pub settings: Settings,
    /// The price list (`pricing` key), absent until the admin sets one.
    pub pricing: Option<PriceList>,
    /// Frozen billing terms per closed month (`billing.<YYYY-MM>`).
    pub billing: BTreeMap<String, BillingMonth>,
    pub backends: BTreeMap<String, BackendCfg>,
    pub users: BTreeMap<String, UserCfg>,
    pub tokens: BTreeMap<String, TokenCfg>,
    /// Per-node token usage, keyed by the full KV key
    /// `usage.<node>.<token>.<window>`; the fleet total is the sum.
    pub usage: BTreeMap<String, Usage>,
    /// Per-node time-bucket rollups, keyed by the full KV key
    /// `rollup.<node>.<token>.<bucket>.<model-slug>`; see [`Rollup`].
    pub rollup: BTreeMap<String, Rollup>,
    /// Legacy fleet-wide layouts (`dashboard.<name>`), kept for migration.
    pub dashboards: BTreeMap<String, serde_json::Value>,
    /// Per-node layouts, keyed `<node>.<name>` (`board.<node>.<name>`).
    pub boards: BTreeMap<String, serde_json::Value>,
    /// Per-node default board name (`board_default.<node>`).
    pub board_defaults: BTreeMap<String, String>,
}

impl Snapshot {
    pub fn backend_order(&self) -> Vec<String> {
        self.backends.keys().cloned().collect()
    }

    /// Usage for one token and window summed over every node.
    pub fn usage_total(&self, token: &str, window: &str) -> Usage {
        self.usage_total_inner(None, token, window)
    }

    /// The same sum without one node's own published key: the caller holds
    /// that node's live counter and must not count it twice.
    pub fn usage_total_excluding(&self, node: &str, token: &str, window: &str) -> Usage {
        self.usage_total_inner(Some(node), token, window)
    }

    fn usage_total_inner(&self, exclude_node: Option<&str>, token: &str, window: &str) -> Usage {
        let suffix = format!(".{token}.{window}");
        let own_prefix =
            exclude_node.map(|node| format!("{KEY_USAGE_PREFIX}{}.", entity_key("", node)));
        let mut total = Usage::default();
        for (key, usage) in &self.usage {
            if !key.starts_with(KEY_USAGE_PREFIX) || !key.ends_with(&suffix) {
                continue;
            }
            if let Some(prefix) = own_prefix.as_deref() {
                if key.starts_with(prefix) {
                    continue;
                }
            }
            total.merge(usage);
        }
        total
    }
}

/// A NATS KV key may only contain letters, digits, `-` and `_` in each dotted
/// token, so a display name like "Mira Mac Studio" is slugged and tagged with a
/// short hash (uniqueness) instead of being used verbatim. The real name lives
/// inside the value, so lookups never depend on the key text.
pub(crate) fn entity_key(prefix: &str, name: &str) -> String {
    let safe = !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
    if safe {
        return format!("{prefix}{name}");
    }
    let slug: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect();
    let slug: String = slug.trim_matches('_').chars().take(32).collect();
    let digest = {
        use sha2::{Digest, Sha256};
        let mut hasher = Sha256::new();
        hasher.update(name.as_bytes());
        let bytes = hasher.finalize();
        bytes[..4]
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
    };
    format!("{prefix}{slug}-{digest}")
}

pub(super) fn backend_key(name: &str) -> String {
    entity_key(KEY_BACKEND_PREFIX, name)
}

pub(super) fn user_key(name: &str) -> String {
    entity_key(KEY_USER_PREFIX, name)
}

pub(super) fn token_key(id: &str) -> String {
    entity_key(KEY_TOKEN_PREFIX, id)
}

/// Prefix of one node's own usage keys (`usage.<node>.`). The balancer seeds
/// its in-memory counters from it at startup, so a restart neither resets the
/// daily quota nor overwrites the fleet's totals with zeros.
pub(crate) fn usage_prefix_for_node(node: &str) -> String {
    format!("{KEY_USAGE_PREFIX}{}.", entity_key("", node))
}

pub(super) fn usage_key(node: &str, token: &str, window: &str) -> String {
    let node = entity_key("", node);
    format!("{KEY_USAGE_PREFIX}{node}.{token}.{window}")
}

/// Prefix of one node's own rollup keys (`rollup.<node>.`).
pub(crate) fn rollup_prefix_for_node(node: &str) -> String {
    format!("{KEY_ROLLUP_PREFIX}{}.", entity_key("", node))
}

/// Current rollup key: `rollup.<node>.<token>.<bucket>.<model-slug>.<user-slug>`.
/// The trailing user segment keeps rows booked to different users under the
/// same token/bucket/model apart (token reassignment mid-day starts a new row).
pub(crate) fn rollup_key(
    node: &str,
    token: &str,
    bucket: &str,
    model: &str,
    user: Option<&str>,
) -> String {
    format!(
        "{KEY_ROLLUP_PREFIX}{}.{}.{}.{}.{}",
        entity_key("", node),
        token,
        bucket,
        entity_key("", model),
        entity_key("u_", user.unwrap_or(""))
    )
}

/// The pre-attribution four-segment key; only used to delete a legacy row once
/// its totals have been republished under the current key.
pub(crate) fn legacy_rollup_key(node: &str, token: &str, bucket: &str, model: &str) -> String {
    format!(
        "{KEY_ROLLUP_PREFIX}{}.{}.{}.{}",
        entity_key("", node),
        token,
        bucket,
        entity_key("", model)
    )
}

/// Split a rollup key into its four identity segments (node, token, bucket,
/// model slug); the optional trailing user slug of the current format is
/// ignored here (the booked user lives in the row value). Every segment is
/// dot-free by construction (entity_key slugs dots away).
pub(crate) fn parse_rollup_key(key: &str) -> Option<(&str, &str, &str, &str)> {
    let rest = key.strip_prefix(KEY_ROLLUP_PREFIX)?;
    let mut parts = rest.split('.');
    let (Some(node), Some(token), Some(bucket), Some(model)) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return None;
    };
    (parts.count() <= 1).then_some((node, token, bucket, model))
}

pub(super) fn apply_entry(snapshot: &mut Snapshot, key: &str, value: &[u8]) -> bool {
    if key == KEY_SETTINGS {
        match serde_json::from_slice::<Settings>(value) {
            Ok(settings) => {
                let same = serde_json::to_value(&settings).ok()
                    == serde_json::to_value(&snapshot.settings).ok();
                snapshot.settings = settings;
                return !same;
            }
            Err(err) => {
                eprintln!("[balancer] store: settings is not valid JSON: {err}");
                return false;
            }
        }
    }
    if key == KEY_PRICING {
        match serde_json::from_slice::<PriceList>(value) {
            Ok(list) => {
                let same = snapshot.pricing.as_ref().is_some_and(|old| old == &list);
                snapshot.pricing = Some(list);
                return !same;
            }
            Err(err) => {
                eprintln!("[balancer] store: pricing is not valid JSON: {err}");
                return false;
            }
        }
    }
    if let Some(month) = key.strip_prefix(KEY_BILLING_PREFIX) {
        if month.is_empty() {
            return false;
        }
        return match serde_json::from_slice::<BillingMonth>(value) {
            Ok(frozen) => {
                let same = snapshot
                    .billing
                    .get(month)
                    .is_some_and(|old| old == &frozen);
                snapshot.billing.insert(month.to_string(), frozen);
                !same
            }
            Err(err) => {
                eprintln!("[balancer] store: billing snapshot {month} is not valid JSON: {err}");
                false
            }
        };
    }
    if key.starts_with(KEY_BACKEND_PREFIX)
        || key.starts_with(KEY_USER_PREFIX)
        || key.starts_with(KEY_TOKEN_PREFIX)
        || key.starts_with(KEY_USAGE_PREFIX)
        || key.starts_with(KEY_ROLLUP_PREFIX)
        || key.starts_with(KEY_DASHBOARD_PREFIX)
        || key.starts_with(KEY_BOARD_PREFIX)
        || key.starts_with(KEY_BOARD_DEFAULT_PREFIX)
    {
        return key_backend(snapshot, key, value);
    }
    false
}

fn key_backend(snapshot: &mut Snapshot, key: &str, value: &[u8]) -> bool {
    if let Some(key_name) = key.strip_prefix(KEY_BACKEND_PREFIX) {
        match serde_json::from_slice::<BackendCfg>(value) {
            Ok(mut backend) => {
                if backend.name.is_empty() {
                    backend.name = key_name.to_string();
                }
                let name = backend.name.clone();
                let same = snapshot
                    .backends
                    .get(&name)
                    .is_some_and(|old| backend_equivalent(old, &backend));
                snapshot.backends.insert(name, backend);
                return !same;
            }
            Err(err) => {
                eprintln!("[balancer] store: backend {key_name} is not valid JSON: {err}");
                return false;
            }
        }
    }
    if let Some(key_name) = key.strip_prefix(KEY_USER_PREFIX) {
        match serde_json::from_slice::<UserCfg>(value) {
            Ok(mut user) => {
                if user.name.is_empty() {
                    user.name = key_name.to_string();
                }
                let name = user.name.clone();
                let same = snapshot.users.get(&name).is_some_and(|old| old == &user);
                snapshot.users.insert(name, user);
                return !same;
            }
            Err(err) => {
                eprintln!("[balancer] store: user {key_name} is not valid JSON: {err}");
                return false;
            }
        }
    }
    if let Some(key_name) = key.strip_prefix(KEY_TOKEN_PREFIX) {
        match serde_json::from_slice::<TokenCfg>(value) {
            Ok(mut token) => {
                if token.id.is_empty() {
                    token.id = key_name.to_string();
                }
                let id = token.id.clone();
                let same = snapshot.tokens.get(&id).is_some_and(|old| old == &token);
                snapshot.tokens.insert(id, token);
                return !same;
            }
            Err(err) => {
                eprintln!("[balancer] store: token {key_name} is not valid JSON: {err}");
                return false;
            }
        }
    }
    if key.starts_with(KEY_USAGE_PREFIX) {
        match serde_json::from_slice::<Usage>(value) {
            Ok(usage) => {
                let same = snapshot.usage.get(key).is_some_and(|old| old == &usage);
                snapshot.usage.insert(key.to_string(), usage);
                return !same;
            }
            Err(err) => {
                eprintln!("[balancer] store: usage {key} is not valid JSON: {err}");
                return false;
            }
        }
    }
    if key.starts_with(KEY_ROLLUP_PREFIX) {
        match serde_json::from_slice::<Rollup>(value) {
            Ok(rollup) => {
                let same = snapshot.rollup.get(key).is_some_and(|old| old == &rollup);
                snapshot.rollup.insert(key.to_string(), rollup);
                return !same;
            }
            Err(err) => {
                eprintln!("[balancer] store: rollup {key} is not valid JSON: {err}");
                return false;
            }
        }
    }
    if let Some(rest) = key.strip_prefix(KEY_BOARD_DEFAULT_PREFIX) {
        return match serde_json::from_slice::<String>(value) {
            Ok(name) => {
                let same = snapshot
                    .board_defaults
                    .get(rest)
                    .is_some_and(|old| *old == name);
                snapshot.board_defaults.insert(rest.to_string(), name);
                !same
            }
            Err(err) => {
                eprintln!("[balancer] store: board_default {rest} is not valid JSON: {err}");
                false
            }
        };
    }
    if let Some(rest) = key.strip_prefix(KEY_BOARD_PREFIX) {
        // `board.<node>.<name>`; neither a node id nor a slugged name has dots.
        let Some((node, name)) = rest.split_once('.') else {
            eprintln!("[balancer] store: board key {key} has no board name");
            return false;
        };
        let id = format!("{node}.{name}");
        return match serde_json::from_slice::<serde_json::Value>(value) {
            Ok(layout) => {
                let same = snapshot.boards.get(&id).is_some_and(|old| old == &layout);
                snapshot.boards.insert(id, layout);
                !same
            }
            Err(err) => {
                eprintln!("[balancer] store: board {key} is not valid JSON: {err}");
                false
            }
        };
    }
    if let Some(key_name) = key.strip_prefix(KEY_DASHBOARD_PREFIX) {
        match serde_json::from_slice::<serde_json::Value>(value) {
            Ok(layout) => {
                let same = snapshot
                    .dashboards
                    .get(key_name)
                    .is_some_and(|old| old == &layout);
                snapshot.dashboards.insert(key_name.to_string(), layout);
                return !same;
            }
            Err(err) => {
                eprintln!("[balancer] store: dashboard {key_name} is not valid JSON: {err}");
                return false;
            }
        }
    }
    false
}

pub(super) fn remove_entry(snapshot: &mut Snapshot, key: &str) -> bool {
    if key == KEY_SETTINGS {
        snapshot.settings = Settings::default();
        return true;
    }
    if key == KEY_PRICING {
        snapshot.pricing = None;
        return true;
    }
    if let Some(month) = key.strip_prefix(KEY_BILLING_PREFIX) {
        return snapshot.billing.remove(month).is_some();
    }
    if key.starts_with(KEY_USAGE_PREFIX) {
        return snapshot.usage.remove(key).is_some();
    }
    if key.starts_with(KEY_ROLLUP_PREFIX) {
        return snapshot.rollup.remove(key).is_some();
    }
    if let Some(name) = key.strip_prefix(KEY_DASHBOARD_PREFIX) {
        return snapshot.dashboards.remove(name).is_some();
    }
    if let Some(node) = key.strip_prefix(KEY_BOARD_DEFAULT_PREFIX) {
        return snapshot.board_defaults.remove(node).is_some();
    }
    if let Some(rest) = key.strip_prefix(KEY_BOARD_PREFIX) {
        return snapshot.boards.remove(rest).is_some();
    }
    // The key is derived from the name (slugged when needed), so match the
    // stored entries by their own key rather than parsing the suffix.
    if key.starts_with(KEY_BACKEND_PREFIX) {
        let victim = snapshot
            .backends
            .keys()
            .find(|name| backend_key(name) == key)
            .cloned();
        return victim
            .and_then(|name| snapshot.backends.remove(&name))
            .is_some();
    }
    if key.starts_with(KEY_USER_PREFIX) {
        let victim = snapshot
            .users
            .keys()
            .find(|name| user_key(name) == key)
            .cloned();
        return victim
            .and_then(|name| snapshot.users.remove(&name))
            .is_some();
    }
    if key.starts_with(KEY_TOKEN_PREFIX) {
        let victim = snapshot
            .tokens
            .keys()
            .find(|id| token_key(id) == key)
            .cloned();
        return victim.and_then(|id| snapshot.tokens.remove(&id)).is_some();
    }
    false
}

/// Two backend configs are the same when their JSON is the same; a change in
/// any field (endpoint, slots, key, context rules) is a real change.
pub(super) fn backend_equivalent(a: &BackendCfg, b: &BackendCfg) -> bool {
    serde_json::to_value(a).ok() == serde_json::to_value(b).ok()
}

pub(crate) fn settings_from_config(cfg: &Config) -> Settings {
    Settings {
        poll_interval_s: Some(cfg.poll_interval_s),
        stick_ttl_s: Some(cfg.stick_ttl_s),
        connect_timeout_s: Some(cfg.connect_timeout_s),
        read_timeout_s: Some(cfg.read_timeout_s),
        down_cooldown_s: Some(cfg.down_cooldown_s),
        queue_timeout_s: Some(cfg.queue_timeout_s),
        shutdown_drain_s: Some(cfg.shutdown_drain_s),
        admin_password: cfg.admin_password.clone(),
        dashboard_token: cfg.dashboard_token.clone(),
        peers: Some(cfg.peers.clone()),
        auth_mode: None,
        trust_forwarded_for: Some(cfg.trust_forwarded_for),
        dashboard_default: None,
        model_lanes: None,
        model_lanes_default: None,
        model_lanes_total: None,
        model_lanes_total_default: None,
        lane_store_policy: None,
    }
}

/// Remove the pre-dynamic `default_slots` field from backend KV values.
/// Serde already ignores it, but the bucket should not keep stale slot data
/// that the engine now reports live.
pub(super) async fn strip_legacy_slot_field(
    kv: &async_nats::jetstream::kv::Store,
) -> anyhow::Result<usize> {
    let mut keys = kv.keys().await.context("store: list keys")?;
    let mut writes = 0usize;
    while let Some(key) = keys.next().await {
        let key = key.context("store: key stream")?;
        if !key.starts_with(KEY_BACKEND_PREFIX) {
            continue;
        }
        let Some(value) = kv.get(&key).await.context("store: get key")? else {
            continue;
        };
        let Ok(mut parsed) = serde_json::from_slice::<serde_json::Value>(&value) else {
            continue;
        };
        let Some(map) = parsed.as_object_mut() else {
            continue;
        };
        if map.remove("default_slots").is_some() {
            kv.put(key, bytes::Bytes::from(serde_json::to_vec(&parsed)?))
                .await
                .context("store: cleanup backend")?;
            writes += 1;
        }
    }
    Ok(writes)
}

pub(super) async fn snapshot_from_kv(
    kv: &async_nats::jetstream::kv::Store,
) -> anyhow::Result<Snapshot> {
    let mut snapshot = Snapshot::default();
    let mut keys = kv.keys().await.context("store: list keys")?;
    while let Some(key) = keys.next().await {
        let key = key.context("store: key stream")?;
        if let Some(value) = kv.get(&key).await.context("store: get key")? {
            apply_entry(&mut snapshot, &key, &value);
        }
    }
    Ok(snapshot)
}

pub(super) async fn seed_bucket(
    kv: &async_nats::jetstream::kv::Store,
    cfg: &Config,
) -> anyhow::Result<()> {
    eprintln!("[balancer] store: the bucket is empty, seeding it from config.json");
    for backend in &cfg.backends {
        let key = backend_key(&backend.name);
        kv.put(key, bytes::Bytes::from(serde_json::to_vec(backend)?))
            .await
            .context("store: seed backend")?;
    }
    kv.put(
        KEY_SETTINGS,
        bytes::Bytes::from(serde_json::to_vec(&settings_from_config(cfg))?),
    )
    .await
    .context("store: seed settings")?;
    Ok(())
}

pub(super) fn load_cache(path: &Path) -> Option<Snapshot> {
    #[derive(Deserialize)]
    struct Cached {
        settings: Settings,
        #[serde(default)]
        pricing: Option<PriceList>,
        #[serde(default)]
        billing: BTreeMap<String, BillingMonth>,
        #[serde(default)]
        backends: BTreeMap<String, BackendCfg>,
        #[serde(default)]
        users: BTreeMap<String, UserCfg>,
        #[serde(default)]
        tokens: BTreeMap<String, TokenCfg>,
        #[serde(default)]
        usage: BTreeMap<String, Usage>,
        #[serde(default)]
        rollup: BTreeMap<String, Rollup>,
        #[serde(default)]
        dashboards: BTreeMap<String, serde_json::Value>,
        #[serde(default)]
        boards: BTreeMap<String, serde_json::Value>,
        #[serde(default)]
        board_defaults: BTreeMap<String, String>,
    }
    let raw = std::fs::read(path).ok()?;
    let cached: Cached = serde_json::from_slice(&raw).ok()?;
    Some(Snapshot {
        settings: cached.settings,
        pricing: cached.pricing,
        billing: cached.billing,
        backends: cached.backends,
        users: cached.users,
        tokens: cached.tokens,
        usage: cached.usage,
        // Rollups live in the cache too: detached mode (no JetStream quorum)
        // must not blank the statistics history, and after a restart the
        // publisher re-ships this node's rows as absolute totals — seeding
        // from the cache prevents it from overwriting the store's bigger
        // numbers with a ledger that started at zero. The watch replay
        // refreshes everything from NATS once quorum is back.
        rollup: cached.rollup,
        dashboards: cached.dashboards,
        boards: cached.boards,
        board_defaults: cached.board_defaults,
    })
}

pub(super) fn save_cache(path: &Path, snapshot: &Snapshot) -> anyhow::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).ok();
    }
    #[derive(Serialize)]
    struct Cached<'a> {
        settings: &'a Settings,
        pricing: Option<&'a PriceList>,
        #[serde(default)]
        billing: &'a BTreeMap<String, BillingMonth>,
        backends: &'a BTreeMap<String, BackendCfg>,
        users: &'a BTreeMap<String, UserCfg>,
        tokens: &'a BTreeMap<String, TokenCfg>,
        #[serde(default)]
        usage: &'a BTreeMap<String, Usage>,
        #[serde(default)]
        rollup: &'a BTreeMap<String, Rollup>,
        dashboards: &'a BTreeMap<String, serde_json::Value>,
        boards: &'a BTreeMap<String, serde_json::Value>,
        board_defaults: &'a BTreeMap<String, String>,
    }
    let body = serde_json::to_vec_pretty(&Cached {
        settings: &snapshot.settings,
        pricing: snapshot.pricing.as_ref(),
        billing: &snapshot.billing,
        backends: &snapshot.backends,
        users: &snapshot.users,
        tokens: &snapshot.tokens,
        usage: &snapshot.usage,
        rollup: &snapshot.rollup,
        dashboards: &snapshot.dashboards,
        boards: &snapshot.boards,
        board_defaults: &snapshot.board_defaults,
    })?;
    // Unique temp name: publish(), cache_local_accounting() and the usage
    // publisher can save concurrently; sharing one `.tmp` path lets two writers
    // truncate/rename each other's file and leave a corrupted cache.
    static CACHE_TMP_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let seq = CACHE_TMP_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let stem = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("cache");
    let tmp = path.with_file_name(format!(".{stem}.{}.{seq}.tmp", std::process::id()));
    std::fs::write(&tmp, body)?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}
