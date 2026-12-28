//! Unit tests, grouped by the module they exercise. Fixtures and helpers stay
//! here; each domain file reaches both them and the crate through `use super::*`.

mod billing;
mod config;
mod fleet;
mod gate;
mod identity;
mod lanes;
mod live;
mod proxy;
mod stats;
mod telemetry;
mod usage;

// A re-export, not a plain import: a test file's `use super::*` has to receive
// the crate's names through this module, and a private import is not passed on.
pub(crate) use super::*;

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
                    let slots = b.get("default_slots").and_then(Value::as_u64).unwrap_or(1) as u32;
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

async fn acquire(
    balancer: &Balancer,
    identity: Option<&Identity>,
    ip: Option<&str>,
    model: Option<&str>,
) -> Result<Vec<ModelLaneSlot>, LaneBlock> {
    balancer.try_acquire_model_lanes(identity, ip, model).await
}
