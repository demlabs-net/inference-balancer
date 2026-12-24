//! Tests: Forwarding details: headers, conversation keys, model maps.

use super::*;

#[test]
fn model_map_rewrites_only_mapped_models() {
    let map: HashMap<String, String> = [(
        "qwen3.8-flash-next".to_string(),
        "vendor/model-v1".to_string(),
    )]
    .into_iter()
    .collect();
    let body = br#"{"model":"qwen3.8-flash-next","messages":[]}"#;
    let rewritten = remap_model_body(body, &map).expect("mapped");
    let value: Value = serde_json::from_slice(&rewritten).unwrap();
    assert_eq!(value["model"], "vendor/model-v1");
    // Unmapped model and a non-JSON body are passed through untouched.
    assert!(remap_model_body(br#"{"model":"other"}"#, &map).is_none());
    assert!(remap_model_body(b"not json", &map).is_none());
    assert!(remap_model_body(body, &HashMap::new()).is_none());
}

#[test]
fn incoming_authorization_is_not_forwarded() {
    let request = axum::http::Request::builder()
        .header(header::AUTHORIZATION, "Bearer client-key")
        .header("x-conversation-id", "c1")
        .body(())
        .unwrap();
    let (parts, _) = request.into_parts();
    let headers = forwarded_headers(&parts);
    assert!(!headers.contains_key(header::AUTHORIZATION));
    assert_eq!(headers.get("x-conversation-id").unwrap(), "c1");
}

#[test]
fn request_model_is_read_from_the_body() {
    assert_eq!(
        body_model(br#"{"model":"qwen3.8-27b","messages":[]}"#).as_deref(),
        Some("qwen3.8-27b")
    );
    assert_eq!(body_model(br#"{"messages":[]}"#), None);
    assert_eq!(body_model(br#"not json"#), None);
}

#[test]
fn conversation_key_is_stable_across_turns() {
    let first = br#"{"model":"m","messages":[{"role":"system","content":"sys"},{"role":"user","content":"hello"}]}"#;
    let later = br#"{"model":"m","messages":[{"role":"system","content":"sys"},{"role":"user","content":"hello"},{"role":"assistant","content":"hi"},{"role":"user","content":"next"}]}"#;
    assert_eq!(
        conversation_key(&HeaderMap::new(), first),
        conversation_key(&HeaderMap::new(), later)
    );
}

#[test]
fn conversation_key_separates_conversations() {
    let a = br#"{"model":"m","messages":[{"role":"user","content":"one"}]}"#;
    let b = br#"{"model":"m","messages":[{"role":"user","content":"two"}]}"#;
    assert_ne!(
        conversation_key(&HeaderMap::new(), a),
        conversation_key(&HeaderMap::new(), b)
    );
}

#[test]
fn explicit_session_header_wins() {
    let mut headers = HeaderMap::new();
    headers.insert("x-session-id", "s1".parse().unwrap());
    assert_eq!(conversation_key(&headers, b"{}"), Some("h:s1".to_string()));
}
