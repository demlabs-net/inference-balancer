//! Tests: Client identity: tokens, users, limits, admin sessions, dashboard access.

use super::*;

#[tokio::test]
async fn admin_password_session_authorizes() {
    use axum::http::HeaderValue;
    let balancer = balancer_from_test_json(
        r#"{"admin_password":"secret","backends":[
            {"name":"a","base_url":"http://a.test","default_slots":1}]}"#,
    );
    let mut headers = HeaderMap::new();
    assert!(!balancer.admin_authorized(&headers).await);
    balancer.admin_sessions.write().await.insert(
        "sid".into(),
        (Instant::now(), password_fingerprint("secret")),
    );
    headers.insert(
        header::COOKIE,
        HeaderValue::from_static("inference_admin=sid"),
    );
    assert!(balancer.admin_authorized(&headers).await);
}

#[tokio::test]
async fn admin_session_is_invalidated_when_the_password_changes() {
    use axum::http::HeaderValue;
    let balancer = balancer_from_test_json(
        r#"{"admin_password":"secret","backends":[
            {"name":"a","base_url":"http://a.test","default_slots":1}]}"#,
    );
    balancer.admin_sessions.write().await.insert(
        "sid".into(),
        (Instant::now(), password_fingerprint("secret")),
    );
    let mut headers = HeaderMap::new();
    headers.insert(
        header::COOKIE,
        HeaderValue::from_static("inference_admin=sid"),
    );
    assert!(balancer.admin_authorized(&headers).await);
    balancer.hot.write().unwrap().admin_password = Some("rotated".into());
    assert!(!balancer.admin_authorized(&headers).await);
}

#[tokio::test]
async fn admin_token_honours_its_users_enabled_flag() {
    let balancer = balancer_from_test_json(
        r#"{"admin_password":"secret","backends":[
            {"name":"a","base_url":"http://a.test","default_slots":1}]}"#,
    );
    let mut token = plain_token("ops", "secret-ops");
    token.admin = true;
    token.user = Some("ops".to_string());
    seed_token(&balancer, token);
    balancer.users.write().unwrap().insert(
        "ops".to_string(),
        store::UserCfg {
            name: "ops".to_string(),
            enabled: false,
            ..Default::default()
        },
    );
    assert!(!balancer.admin_authorized(&bearer("secret-ops")).await);
    balancer
        .users
        .write()
        .unwrap()
        .get_mut("ops")
        .unwrap()
        .enabled = true;
    assert!(balancer.admin_authorized(&bearer("secret-ops")).await);
}

#[tokio::test]
async fn sensitive_admin_tabs_require_login_when_admin_password_is_set() {
    let balancer = balancer_from_test_json(
        r#"{"admin_password":"secret","backends":[
            {"name":"a","base_url":"http://a.test","default_slots":1}]}"#,
    );
    // No dashboard token: the dashboard itself stays open, but stats/billing
    // must not be readable without the admin session when a password is set.
    assert!(dashboard_allowed(&balancer, &HeaderMap::new()));
    assert!(
        !balancer
            .admin_or_dashboard_authorized(&HeaderMap::new())
            .await
    );
    balancer.admin_sessions.write().await.insert(
        "sid".into(),
        (Instant::now(), password_fingerprint("secret")),
    );
    let mut headers = HeaderMap::new();
    headers.insert(
        header::COOKIE,
        "inference_admin=sid".parse().unwrap(),
    );
    assert!(balancer.admin_or_dashboard_authorized(&headers).await);
}

#[test]
fn glob_allowlists_match_model_families() {
    assert!(glob_match("qwen3.8-*", "qwen3.8-27b"));
    assert!(glob_match("*", "anything"));
    assert!(glob_match("qwen?.8-27b", "qwen3.8-27b"));
    assert!(!glob_match("qwen3.8-27b", "qwen3.8-27b-lr"));
    assert!(!glob_match("glm-*", "qwen3.8-27b"));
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
    let body: UserBody = serde_json::from_str(r#"{"name":"alice","model_lanes":null}"#).unwrap();
    assert!(matches!(body.model_lanes, Some(None)));
    let body: UserBody = serde_json::from_str(r#"{"name":"alice","model_lanes":{}}"#).unwrap();
    assert!(matches!(body.model_lanes, Some(Some(map)) if map.is_empty()));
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

#[test]
fn token_hint_is_safe_for_arbitrary_client_input() {
    let hint = token_hint("ib_d9a52e11aa22bb33cc44dd55ee66ff7707ad");
    assert_eq!(hint, "ib_d9a52e…07ad");
    // A client can send anything; none of it may panic.
    assert_eq!(token_hint("short"), "len=5 chars");
    assert_eq!(token_hint(""), "len=0 chars");
    assert_eq!(token_hint("токен-на-кириллице-длинный"), "токен-на-…нный");
}
