//! Tests: Live request tracking.

use super::*;

#[test]
fn live_request_tracks_proxy_output_and_removes_itself() {
    let store = Arc::new(LiveStore::default());
    let handle = store.register(
        "mera".to_string(),
        Some("m".to_string()),
        Some(42),
        Some("alice".to_string()),
        Some("10.0.0.7".to_string()),
        Instant::now(),
    );
    handle.request.touch(8);
    let rows = store.snapshot("mera");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["user"], "alice");
    assert_eq!(rows[0]["ip"], "10.0.0.7");
    assert_eq!(rows[0]["prompt_tokens"], 42);
    assert_eq!(rows[0]["generated"], 2);
    assert_eq!(rows[0]["model"], "m");
    drop(handle);
    assert!(store.snapshot("mera").is_empty());
}
