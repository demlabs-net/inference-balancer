//! Tests: Configuration file: schema, validation, placeholders, secrets, backups.

use super::*;

#[test]
fn vision_flag_round_trips_through_the_config() {
    let cfg: Config = serde_json::from_str(
        r#"{"backends":[
            {"name":"a","base_url":"http://a.test","default_slots":2,"vision":true},
            {"name":"b","base_url":"http://b.test","default_slots":2}
        ]}"#,
    )
    .unwrap();
    assert!(cfg.backends[0].vision);
    assert!(!cfg.backends[1].vision, "default is text-only");
}

#[test]
fn context_slot_rules_are_validated() {
    let cfg: Config = serde_json::from_str(
        r#"{"backends":[{"name":"x","base_url":"http://x.test","default_slots":4,
            "context_slots":[{"min_tokens":0,"slots":2},{"min_tokens":100,"slots":9}]}]}"#,
    )
    .unwrap();
    let errors = validate_config(&cfg);
    assert!(
        errors
            .iter()
            .any(|e| e.contains("min_tokens must be at least 1")),
        "errors: {errors:?}"
    );
    assert!(
        !errors.iter().any(|e| e.contains("must not exceed")),
        "rule slots are capped at runtime against live capacity: {errors:?}"
    );
}

#[test]
fn config_validation_rejects_unknown_kinds_and_bad_endpoints() {
    let cfg: Config = serde_json::from_str(
        r#"{"backends":[
            {"name":"a","base_url":"http://x.test","default_slots":1,"kind":"strata"},
            {"name":"a","base_url":"ftp://x","default_slots":99,"kind":"nope"},
            {"name":"u","base_url":"unix:run/x.sock","default_slots":1,"kind":"vllm"}
        ]}"#,
    )
    .unwrap();
    let joined = validate_config(&cfg).join("\n");
    assert!(joined.contains("duplicate"), "{joined}");
    assert!(joined.contains("unknown kind"), "{joined}");
    assert!(joined.contains("endpoint must be"), "{joined}");
    assert!(joined.contains("absolute"), "{joined}");
}

#[test]
fn unix_endpoints_are_ipc_and_map_to_the_right_protocol() {
    let cfg: BackendCfg = serde_json::from_str(
        r#"{"name":"lm","base_url":"unix:/run/lmstudio.sock","default_slots":2,"kind":"lmstudio"}"#,
    )
    .unwrap();
    let backend = backend_from_cfg(&cfg);
    assert_eq!(backend.unix_path(), Some("/run/lmstudio.sock"));
    assert_eq!(backend.protocol(), Protocol::OpenAi);
    let cfg: BackendCfg = serde_json::from_str(
        r#"{"name":"inf","base_url":"http://127.0.0.1:8000","default_slots":1,"kind":"inference"}"#,
    )
    .unwrap();
    let backend = backend_from_cfg(&cfg);
    assert_eq!(backend.protocol(), Protocol::Strata);
    assert_eq!(backend.max_context_override, None);
}

#[test]
fn admin_state_masks_and_restores_secrets() {
    let original = json!({
        "dashboard_token": "tok",
        "backends": [{"name": "a", "api_key": "k1"}, {"name": "b"}]
    });
    let mut shown = original.clone();
    redact_config(&mut shown);
    assert_eq!(shown["dashboard_token"], "***");
    assert_eq!(shown["backends"][0]["api_key"], "***");
    assert!(shown["backends"][1].get("api_key").is_none());
    // An env placeholder is not a secret: keep it visible so the editor
    // round-trips it instead of writing the expanded key back to disk.
    let mut templated = json!({"backends": [{"name": "p", "api_key": "${INFERNIX_API_KEY}"}]});
    redact_config(&mut templated);
    assert_eq!(templated["backends"][0]["api_key"], "${INFERNIX_API_KEY}");
    let current = templated.clone();
    restore_secrets(&mut templated, &current);
    assert_eq!(templated["backends"][0]["api_key"], "${INFERNIX_API_KEY}");
    restore_secrets(&mut shown, &original);
    assert_eq!(shown["dashboard_token"], "tok");
    assert_eq!(shown["backends"][0]["api_key"], "k1");
    // An explicit empty value removes the secret instead of restoring it.
    let mut cleared = json!({
        "dashboard_token": "",
        "backends": [{"name": "a", "api_key": ""}]
    });
    restore_secrets(&mut cleared, &original);
    assert!(cleared.get("dashboard_token").is_none());
    assert!(cleared["backends"][0].get("api_key").is_none());
    // A new node never inherits another node's key.
    let mut fresh = json!({"backends": [{"name": "c", "api_key": "***"}]});
    restore_secrets(&mut fresh, &original);
    assert!(fresh["backends"][0].get("api_key").is_none());
}

#[test]
fn env_placeholders_expand_only_when_defined() {
    fn lookup(name: &str) -> Option<String> {
        (name == "KEY").then(|| "secret".to_string())
    }
    assert_eq!(expand_env_with("Bearer ${KEY}", lookup), "Bearer secret");
    assert_eq!(expand_env_with("${KEY}-${KEY}", lookup), "secret-secret");
    assert_eq!(expand_env_with("${MISSING}", lookup), "${MISSING}");
    assert_eq!(expand_env_with("plain", lookup), "plain");
}

#[test]
fn local_overrides_rewrite_the_fleet_address_for_one_host() {
    let mut cfg: Config = serde_json::from_str(
        r#"{
        "backends": [{"name":"mira","base_url":"http://10.0.44.4:8010",
                      "hw_url":"http://10.0.44.4:8099/hw",
                      "requests_url":"http://10.0.44.4:8099/requests"}],
        "local_overrides": {"mira": "http://host.docker.internal:8010"}
    }"#,
    )
    .unwrap();
    apply_local_overrides(&mut cfg);
    assert_eq!(cfg.backends[0].base_url, "http://host.docker.internal:8010");
    assert_eq!(
        cfg.backends[0].hw_url.as_deref(),
        Some("http://host.docker.internal:8099/hw")
    );
    assert_eq!(
        cfg.backends[0].requests_url.as_deref(),
        Some("http://host.docker.internal:8099/requests")
    );
    // A second pass is idempotent: the base already is the override.
    apply_local_overrides(&mut cfg);
    assert_eq!(cfg.backends[0].base_url, "http://host.docker.internal:8010");
}

#[test]
fn a_cloud_node_carries_a_static_catalog_and_a_model_map() {
    let cfg: Config = serde_json::from_str(
        r#"{"backends":[{"name":"cloud","kind":"cloud","base_url":"https://api.example.com",
                         "cloud":true,"models":["qwen3.8-flash-next"],
                         "model_map":{"qwen3.8-flash-next":"vendor/model-v1"}}]}"#,
    )
    .unwrap();
    assert!(
        validate_config(&cfg).is_empty(),
        "{:?}",
        validate_config(&cfg)
    );
    let backend = backend_from_cfg(&cfg.backends[0]);
    assert!(backend.cloud);
    assert_eq!(backend.static_models, vec!["qwen3.8-flash-next"]);
    assert_eq!(
        backend
            .model_map
            .get("qwen3.8-flash-next")
            .map(String::as_str),
        Some("vendor/model-v1")
    );
    // Unknown kinds are still rejected; cloud is not a licence for typos.
    let bad: Config = serde_json::from_str(
        r#"{"backends":[{"name":"x","kind":"clod","base_url":"http://h:1"}]}"#,
    )
    .unwrap();
    assert!(!validate_config(&bad).is_empty());
}

#[test]
fn poll_interval_has_a_server_side_floor_and_ceiling() {
    // The raw JSON editor in Settings bypasses the client form's min/max, so
    // the range has to be enforced here too.
    let mut cfg: Config = serde_json::from_str(
        r#"{"backends":[{"name":"n","kind":"vllm","base_url":"http://h:1"}]}"#,
    )
    .unwrap();
    assert!(
        validate_config(&cfg).is_empty(),
        "{:?}",
        validate_config(&cfg)
    );
    cfg.poll_interval_s = 0.01;
    assert!(validate_config(&cfg)
        .iter()
        .any(|e| e.contains("poll_interval_s")));
    cfg.poll_interval_s = 600.0;
    assert!(validate_config(&cfg)
        .iter()
        .any(|e| e.contains("poll_interval_s")));
    cfg.poll_interval_s = 0.05;
    assert!(validate_config(&cfg).is_empty());
}

#[test]
fn url_host_port_defaults_by_scheme() {
    assert_eq!(
        url_host_port("https://api.example.com/v1"),
        Some(("api.example.com".to_string(), 443))
    );
    assert_eq!(
        url_host_port("http://10.0.44.10:8095"),
        Some(("10.0.44.10".to_string(), 8095))
    );
    assert_eq!(url_host_port("unix:/run/x.sock"), None);
}

#[test]
fn telemetry_token_is_redacted_and_restored() {
    let mut current = json!({
        "backends": [{"name": "spark", "telemetry_token": "s3cret"}]
    });
    let mut redacted = current.clone();
    redact_config(&mut redacted);
    assert_eq!(redacted["backends"][0]["telemetry_token"], "***");

    let mut incoming = json!({
        "backends": [{"name": "spark", "telemetry_token": "***"}]
    });
    restore_secrets(&mut incoming, &current);
    assert_eq!(incoming["backends"][0]["telemetry_token"], "s3cret");

    current["backends"][0]["telemetry_token"] = json!("${SPARK_TELEMETRY_TOKEN}");
    let mut placeholder = current.clone();
    redact_config(&mut placeholder);
    assert_eq!(
        placeholder["backends"][0]["telemetry_token"],
        "${SPARK_TELEMETRY_TOKEN}"
    );
}

#[test]
fn unified_memory_is_tri_state() {
    let balancer = balancer_from_test_json(
        r#"{"backends":[
            {"name":"auto","base_url":"http://a.test"},
            {"name":"on","base_url":"http://b.test","unified_memory":true},
            {"name":"off","base_url":"http://c.test","unified_memory":false}
        ]}"#,
    );
    assert_eq!(balancer.backend("auto").unwrap().unified_memory, None);
    assert_eq!(balancer.backend("on").unwrap().unified_memory, Some(true));
    assert_eq!(balancer.backend("off").unwrap().unified_memory, Some(false));
}

#[test]
fn unresolved_placeholders_are_recognised() {
    assert!(unresolved_placeholder("${ADMIN_PASSWORD}"));
    assert!(unresolved_placeholder(" ${DASHBOARD_TOKEN} "));
    assert!(!unresolved_placeholder("secret-value"));
    assert!(!unresolved_placeholder(""));
    assert!(!unresolved_placeholder("${not-closed"));
    // A resolved value that merely starts with a dollar is fine.
    assert!(!unresolved_placeholder("$ecret"));
}

#[test]
fn assets_revalidate_by_etag_instead_of_a_long_max_age() {
    let (kind, dashboard) = asset("dashboard.js").expect("dashboard.js is embedded");
    let script = asset("gridstack.js").expect("gridstack.js is embedded").1;
    let style = asset("gridstack.css").expect("gridstack.css is embedded").1;
    assert_eq!(kind, "text/javascript; charset=utf-8");
    // The ETag has to be stable for one body and distinct between assets;
    // a deploy changes the body, so the browser sees a new validator.
    assert_eq!(asset_etag(dashboard), asset_etag(dashboard));
    assert_ne!(asset_etag(dashboard), asset_etag(script));
    assert_ne!(asset_etag(script), asset_etag(style));
    assert!(asset_etag(dashboard).starts_with('"'));
    assert!(asset_etag(dashboard).ends_with('"'));
    // Only listed names are served: no path, no traversal, no guesses.
    assert!(asset("nope.js").is_none());
    assert!(asset("../Cargo.toml").is_none());
    assert!(asset_names().len() >= 3);
}

#[test]
fn every_static_file_is_embedded_and_no_entry_is_stale() {
    // A file in src/static/ that the macro forgot 404s only in the browser;
    // a renamed-away file breaks the build. Walk the tree and compare.
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/static");
    let mut on_disk: HashSet<String> = HashSet::new();
    let mut dirs = vec![root.clone()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(&dir).expect("read src/static") {
            let path = entry.expect("dir entry").path();
            if path.is_dir() {
                dirs.push(path);
            } else {
                let rel = path
                    .strip_prefix(&root)
                    .unwrap()
                    .to_string_lossy()
                    .replace(std::path::MAIN_SEPARATOR, "/");
                on_disk.insert(format!("static/{rel}"));
            }
        }
    }
    let embedded: HashSet<String> = asset_files().iter().map(|s| s.to_string()).collect();
    let missing: Vec<&String> = on_disk.difference(&embedded).collect();
    assert!(
        missing.is_empty(),
        "src/static files not embedded: {missing:?}"
    );
    let stale: Vec<&String> = embedded.difference(&on_disk).collect();
    assert!(
        stale.is_empty(),
        "embedded entries point at missing files: {stale:?}"
    );
}

#[test]
fn slot_capacity_is_not_part_of_serialized_backend_config() {
    let cfg: BackendCfg =
        serde_json::from_str(r#"{"name":"legacy","base_url":"http://a.test","default_slots":6}"#)
            .unwrap();
    let encoded = serde_json::to_value(&cfg).unwrap();
    assert!(encoded.get("default_slots").is_none());
    assert_eq!(cfg.name, "legacy");
}

#[test]
fn backend_kind_defaults_to_strata() {
    let balancer = balancer_from_test_json(
        r#"{"backends":[{"name":"a","base_url":"http://a","default_slots":3}]}"#,
    );
    assert_eq!(balancer.backend("a").unwrap().kind, "strata");
}

#[test]
fn config_accepts_vllm_kind() {
    let balancer = balancer_from_test_json(
        r#"{"backends":[
            {"name":"atlant","base_url":"http://a","default_slots":3},
            {"name":"spark","base_url":"http://s","default_slots":4,"kind":"vllm"}
        ]}"#,
    );
    assert_eq!(balancer.backend("spark").unwrap().kind, "vllm");
    assert_eq!(balancer.backends().len(), 2);
}

#[test]
fn shutdown_drain_defaults_and_overrides() {
    let cfg: Config = serde_json::from_str(
        r#"{"backends":[{"name":"a","base_url":"http://a","default_slots":1}]}"#,
    )
    .unwrap();
    assert_eq!(cfg.shutdown_drain_s, 300.0);

    let cfg: Config = serde_json::from_str(
        r#"{"shutdown_drain_s":120,"backends":[{"name":"a","base_url":"http://a","default_slots":1}]}"#,
    )
    .unwrap();
    assert_eq!(cfg.shutdown_drain_s, 120.0);
}

#[test]
fn duration_settings_are_bounded_before_from_secs_f64() {
    let mut cfg: Config = serde_json::from_str(
        r#"{"backends":[{"name":"a","base_url":"http://a","default_slots":1}]}"#,
    )
    .unwrap();
    cfg.queue_timeout_s = 1e300;
    assert!(validate_config(&cfg)
        .iter()
        .any(|e| e.contains("queue_timeout_s")));
    cfg.queue_timeout_s = 1800.0;
    cfg.shutdown_drain_s = 1e300;
    assert!(validate_config(&cfg)
        .iter()
        .any(|e| e.contains("shutdown_drain_s")));
}

#[test]
fn store_password_is_redacted_and_restored() {
    let original = json!({
        "store": {"servers": ["nats://127.0.0.1:4222"], "password": "nats-secret"}
    });
    let mut shown = original.clone();
    redact_config(&mut shown);
    assert_eq!(shown["store"]["password"], "***");
    restore_secrets(&mut shown, &original);
    assert_eq!(shown["store"]["password"], "nats-secret");
    // An env placeholder stays visible and an empty value removes the key.
    let templated = json!({"store": {"password": "${NATS_PASSWORD}"}});
    let mut hidden = templated.clone();
    redact_config(&mut hidden);
    assert_eq!(hidden["store"]["password"], "${NATS_PASSWORD}");
    let mut cleared = json!({"store": {"password": ""}});
    restore_secrets(&mut cleared, &original);
    assert!(cleared["store"].get("password").is_none());
}
