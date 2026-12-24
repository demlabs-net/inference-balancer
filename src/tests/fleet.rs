//! Tests: Peer views and per-node dashboard boards.

use super::*;

#[test]
fn peer_health_is_parsed_into_a_fresh_view() {
    let health: Value = serde_json::from_str(
        r#"{"backends":[
            {"name":"atlant","up":true,"busy":2,"serving":2,"gate_slots":2,"max_context":262144,
             "models":["qwen3.8-flash-next"]},
            {"name":"spark","up":false,"busy":0,"serving":0,"gate_slots":8,"max_context":196608,
             "models":["qwen3.8-27b"]}
        ]}"#,
    )
    .unwrap();
    let view = parse_peer_health(&health, Instant::now());
    assert_eq!(view.len(), 2);
    let atlant = view.get("atlant").unwrap();
    assert!(atlant.up);
    assert_eq!(atlant.busy, 2);
    assert_eq!(atlant.gate_slots, 2);
    assert_eq!(atlant.models, vec!["qwen3.8-flash-next".to_string()]);
    assert!(!view.get("spark").unwrap().up);
    // An empty/garbage payload yields an empty view, not an error.
    assert!(parse_peer_health(&json!({}), Instant::now()).is_empty());
    assert!(parse_peer_health(&json!(null), Instant::now()).is_empty());
}

#[tokio::test]
async fn a_locally_down_node_with_a_fresh_peer_view_reports_via_peer() {
    let balancer = balancer_from_test_json(
        r#"{"poll_interval_s":0.05,"peers":["http://peer.test"],
            "backends":[{"name":"n","base_url":"http://n.test","default_slots":2,"vision":true}]}"#,
    );
    // Nodes start `up` before their first poll; the peer path only
    // matters when our own view is down.
    {
        let mut states = balancer.states.write().await;
        states.get_mut("n").unwrap().up = false;
    }
    let local_up = balancer
        .states
        .read()
        .await
        .get("n")
        .map(|s| s.up)
        .unwrap_or(false);
    assert!(!balancer.up_via_peer(local_up, "n"), "no peer view yet");
    // Inject a fresh peer view.
    let view = parse_peer_health(
        &serde_json::json!({"backends":[{"name":"n","up":true,"busy":2,"serving":2,
                                         "gate_slots":2,"max_context":262144,"models":[]}]}),
        Instant::now(),
    );
    balancer
        .peer_views
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .insert("http://peer.test".to_string(), view);
    assert!(balancer.up_via_peer(false, "n"));
    assert_eq!(balancer.via_peer_busy(false, "n"), Some(2));
    // Once the node answers locally again, the peer view is irrelevant.
    {
        let mut states = balancer.states.write().await;
        states.get_mut("n").unwrap().up = true;
    }
    assert!(
        !balancer.up_via_peer(true, "n"),
        "a locally healthy node never reports via a peer"
    );
}

#[test]
fn peer_queue_rows_are_labelled_by_node_and_skipped_when_stale() {
    let balancer = test_balancer();
    {
        let mut map = balancer
            .peer_queue
            .write()
            .unwrap_or_else(|p| p.into_inner());
        map.insert(
            "http://peer-a.test:20129".to_string(),
            PeerQueue {
                node: "atlant".to_string(),
                queue: 3,
                at: Instant::now(),
            },
        );
        map.insert(
            "http://peer-b.test:20129".to_string(),
            PeerQueue {
                node: "mira".to_string(),
                queue: 7,
                at: Instant::now() - Duration::from_secs(PEER_FRESH_S + 10),
            },
        );
    }
    let rows = balancer.peer_queue_snapshot();
    assert_eq!(rows.len(), 1, "a stale peer must not be listed");
    assert_eq!(rows[0]["node"], "atlant");
    assert_eq!(rows[0]["queue_waiting"], 3);
    assert_eq!(rows[0]["url"], "http://peer-a.test:20129");
}
