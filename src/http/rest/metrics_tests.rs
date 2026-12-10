use super::*;

fn snapshot_with_one_app(app_id: &str, conns: u64, channels: u64, subs: u64) -> MetricsSnapshot {
    let mut apps = HashMap::new();
    apps.insert(
        app_id.to_string(),
        AppMetrics {
            connections: conns,
            channels_occupied: channels,
            subscriptions: subs,
        },
    );
    MetricsSnapshot {
        apps,
        saturation: None,
        percore: None,
        webhook: None,
        webhook_queue_depth: None,
        cluster: None,
        rest_rate_limited: RestRateLimitedCounts::default(),
        app_store_up: false,
    }
}

#[test]
fn encode_renders_the_cluster_publish_failure_counter() {
    let cm = Arc::new(ClusterMetrics::new());
    cm.publish_failed
        .store(3, std::sync::atomic::Ordering::Relaxed);
    let mut s = snapshot_with_one_app("app1", 0, 0, 0);
    s.cluster = Some(cm);
    let text = encode(&s);
    assert!(text.contains("# TYPE pylon_cluster_publish_failed_total counter"));
    assert!(
        text.contains("pylon_cluster_publish_failed_total 3\n"),
        "{text}"
    );
}

#[test]
fn encode_pylon_up_always_present() {
    let s = snapshot_with_one_app("app1", 0, 0, 0);
    let text = encode(&s);
    assert!(text.contains("# HELP pylon_up "), "missing HELP pylon_up");
    assert!(
        text.contains("# TYPE pylon_up gauge"),
        "missing TYPE pylon_up"
    );
    assert!(text.contains("pylon_up 1\n"), "missing pylon_up 1");
}

#[test]
fn encode_per_app_metrics() {
    let s = snapshot_with_one_app("myapp", 42, 7, 15);
    let text = encode(&s);
    assert!(
        text.contains("pylon_connections{app=\"myapp\"} 42\n"),
        "connections missing: {text}"
    );
    assert!(
        text.contains("pylon_channels_occupied{app=\"myapp\"} 7\n"),
        "channels missing: {text}"
    );
    assert!(
        text.contains("pylon_subscriptions{app=\"myapp\"} 15\n"),
        "subscriptions missing: {text}"
    );
    assert!(
        text.contains("# HELP pylon_connections "),
        "missing HELP connections"
    );
    assert!(
        text.contains("# TYPE pylon_connections gauge"),
        "missing TYPE connections"
    );
}

/// Regression for #19: the encoder gates the per-app block on the `apps` map
/// being non-empty, NOT on any individual app's counters being non-zero — an
/// app present in the snapshot with all-zero counters (e.g. seeded by
/// `AppManager::known_app_ids` for a configured-but-idle static-file app)
/// must still render its `0` series plus HELP/TYPE, not vanish.
#[test]
fn encode_per_app_metrics_zero_connections_still_emits_series_and_help_type() {
    let s = snapshot_with_one_app("idle-app", 0, 0, 0);
    let text = encode(&s);
    assert!(
        text.contains("pylon_connections{app=\"idle-app\"} 0\n"),
        "zero connections series missing: {text}"
    );
    assert!(
        text.contains("pylon_channels_occupied{app=\"idle-app\"} 0\n"),
        "zero channels series missing: {text}"
    );
    assert!(
        text.contains("pylon_subscriptions{app=\"idle-app\"} 0\n"),
        "zero subscriptions series missing: {text}"
    );
    assert!(
        text.contains("# HELP pylon_connections "),
        "missing HELP connections: {text}"
    );
    assert!(
        text.contains("# TYPE pylon_connections gauge"),
        "missing TYPE connections: {text}"
    );
    assert!(
        text.contains("# HELP pylon_channels_occupied "),
        "missing HELP channels_occupied: {text}"
    );
    assert!(
        text.contains("# HELP pylon_subscriptions "),
        "missing HELP subscriptions: {text}"
    );
}

#[test]
fn encode_saturation_flag_present_when_some() {
    let s = MetricsSnapshot {
        apps: HashMap::new(),
        saturation: Some(true),
        percore: None,
        webhook: None,
        webhook_queue_depth: None,
        cluster: None,
        rest_rate_limited: RestRateLimitedCounts::default(),
        app_store_up: false,
    };
    let text = encode(&s);
    assert!(
        text.contains("pylon_saturation_flag 1\n"),
        "saturation flag missing: {text}"
    );

    let s2 = MetricsSnapshot {
        apps: HashMap::new(),
        saturation: Some(false),
        percore: None,
        webhook: None,
        webhook_queue_depth: None,
        cluster: None,
        rest_rate_limited: RestRateLimitedCounts::default(),
        app_store_up: false,
    };
    let text2 = encode(&s2);
    assert!(
        text2.contains("pylon_saturation_flag 0\n"),
        "saturation=0 missing: {text2}"
    );
}

#[test]
fn encode_saturation_flag_omitted_when_none() {
    let s = MetricsSnapshot {
        apps: HashMap::new(),
        saturation: None,
        percore: None,
        webhook: None,
        webhook_queue_depth: None,
        cluster: None,
        rest_rate_limited: RestRateLimitedCounts::default(),
        app_store_up: false,
    };
    let text = encode(&s);
    assert!(
        !text.contains("pylon_saturation_flag"),
        "saturation flag must be absent: {text}"
    );
}

#[test]
fn encode_label_escaping() {
    // Label value with backslash, double-quote, and newline.
    let app_id = "my\\app\"with\nnewline";
    let s = snapshot_with_one_app(app_id, 1, 0, 0);
    let text = encode(&s);
    // Expect escaping: \ → \\, " → \", newline → \n
    assert!(
        text.contains(r#"pylon_connections{app="my\\app\"with\nnewline"} 1"#),
        "label escaping incorrect:\n{text}"
    );
}

#[test]
fn encode_percore_metrics_present_when_some() {
    use crate::transport::PercoreMetricsSnapshot;
    let pc = PercoreMetricsSnapshot {
        inflight: vec![100, 200],
        dropped: vec![5, 3],
        accepted: vec![10, 20],
        codel_dropped: vec![1, 2],
        drophead_dropped: vec![0, 0],
        mailbox_dropped: vec![0, 0],
        frame_limited: vec![0, 0],
        accept_limited: vec![0, 0],
        handshake_timeout: vec![0, 0],
        inflight_total: 300,
        budget_factor: 0.9,
        worker_budget_bytes: 1024 * 1024 * 512,
    };
    let s = MetricsSnapshot {
        apps: HashMap::new(),
        saturation: None,
        percore: Some(pc),
        webhook: None,
        webhook_queue_depth: None,
        cluster: None,
        rest_rate_limited: RestRateLimitedCounts::default(),
        app_store_up: false,
    };
    let text = encode(&s);
    assert!(
        text.contains("pylon_inflight_bytes{worker=\"0\"} 100\n"),
        "worker 0 inflight: {text}"
    );
    assert!(
        text.contains("pylon_inflight_bytes{worker=\"1\"} 200\n"),
        "worker 1 inflight: {text}"
    );
    assert!(
        text.contains("pylon_broadcast_dropped_total{worker=\"0\"} 5\n"),
        "worker 0 dropped: {text}"
    );
    assert!(
        text.contains("pylon_broadcast_dropped_total{worker=\"1\"} 3\n"),
        "worker 1 dropped: {text}"
    );
    assert!(
        text.contains("pylon_inflight_bytes_sum 300\n"),
        "inflight_total: {text}"
    );
    assert!(
        text.contains("pylon_budget_factor 0.900\n"),
        "budget_factor: {text}"
    );
    assert!(
        text.contains(&format!(
            "pylon_worker_budget_bytes {}\n",
            1024 * 1024 * 512
        )),
        "budget_bytes: {text}"
    );
    assert!(
        text.contains("# TYPE pylon_broadcast_dropped_total counter"),
        "type counter: {text}"
    );
    assert!(
        text.contains("# TYPE pylon_inflight_bytes gauge"),
        "type gauge: {text}"
    );
}

#[test]
fn encode_percore_metrics_absent_when_none() {
    let s = MetricsSnapshot {
        apps: HashMap::new(),
        saturation: None,
        percore: None,
        webhook: None,
        webhook_queue_depth: None,
        cluster: None,
        rest_rate_limited: RestRateLimitedCounts::default(),
        app_store_up: false,
    };
    let text = encode(&s);
    assert!(
        !text.contains("pylon_inflight_bytes"),
        "percore must be absent: {text}"
    );
    assert!(
        !text.contains("pylon_broadcast_dropped_total"),
        "percore must be absent: {text}"
    );
}

#[test]
fn encode_help_type_before_series() {
    let s = snapshot_with_one_app("a", 1, 0, 0);
    let text = encode(&s);
    let help_pos = text.find("# HELP pylon_connections").unwrap();
    let type_pos = text.find("# TYPE pylon_connections").unwrap();
    let series_pos = text.find("pylon_connections{").unwrap();
    assert!(help_pos < type_pos, "HELP must precede TYPE");
    assert!(type_pos < series_pos, "TYPE must precede series");
}

#[test]
fn encode_percore_accepted_and_codel_present_when_some() {
    use crate::transport::PercoreMetricsSnapshot;
    let pc = PercoreMetricsSnapshot {
        inflight: vec![0, 0],
        dropped: vec![0, 0],
        accepted: vec![42, 17],
        codel_dropped: vec![3, 0],
        drophead_dropped: vec![0, 0],
        mailbox_dropped: vec![0, 0],
        frame_limited: vec![0, 0],
        accept_limited: vec![0, 0],
        handshake_timeout: vec![0, 0],
        inflight_total: 0,
        budget_factor: 1.0,
        worker_budget_bytes: 1,
    };
    let s = MetricsSnapshot {
        apps: HashMap::new(),
        saturation: None,
        percore: Some(pc),
        webhook: None,
        webhook_queue_depth: None,
        cluster: None,
        rest_rate_limited: RestRateLimitedCounts::default(),
        app_store_up: false,
    };
    let text = encode(&s);
    assert!(
        text.contains("pylon_accepted_connections_total{worker=\"0\"} 42\n"),
        "accepted w0: {text}"
    );
    assert!(
        text.contains("pylon_accepted_connections_total{worker=\"1\"} 17\n"),
        "accepted w1: {text}"
    );
    assert!(
        text.contains("pylon_codel_dropped_total{worker=\"0\"} 3\n"),
        "codel_dropped w0: {text}"
    );
    assert!(
        text.contains("pylon_codel_dropped_total{worker=\"1\"} 0\n"),
        "codel_dropped w1: {text}"
    );
    assert!(
        text.contains("# TYPE pylon_accepted_connections_total counter"),
        "type counter accepted: {text}"
    );
    assert!(
        text.contains("# TYPE pylon_codel_dropped_total counter"),
        "type counter codel: {text}"
    );
}

#[test]
fn encode_percore_drophead_present_when_some() {
    use crate::transport::PercoreMetricsSnapshot;
    let pc = PercoreMetricsSnapshot {
        inflight: vec![0, 0],
        dropped: vec![0, 0],
        accepted: vec![0, 0],
        codel_dropped: vec![0, 0],
        drophead_dropped: vec![7, 0],
        mailbox_dropped: vec![0, 0],
        frame_limited: vec![0, 0],
        accept_limited: vec![0, 0],
        handshake_timeout: vec![0, 0],
        inflight_total: 0,
        budget_factor: 1.0,
        worker_budget_bytes: 1,
    };
    let s = MetricsSnapshot {
        apps: HashMap::new(),
        saturation: None,
        percore: Some(pc),
        webhook: None,
        webhook_queue_depth: None,
        cluster: None,
        rest_rate_limited: RestRateLimitedCounts::default(),
        app_store_up: false,
    };
    let text = encode(&s);
    assert!(
        text.contains("pylon_drophead_dropped_total{worker=\"0\"} 7\n"),
        "drophead_dropped w0: {text}"
    );
    assert!(
        text.contains("pylon_drophead_dropped_total{worker=\"1\"} 0\n"),
        "drophead_dropped w1 must be present at 0 (quiescent convention, like codel): {text}"
    );
    assert!(
        text.contains("# HELP pylon_drophead_dropped_total "),
        "missing HELP drophead: {text}"
    );
    assert!(
        text.contains("# TYPE pylon_drophead_dropped_total counter"),
        "type counter drophead: {text}"
    );
    // HELP/TYPE precede the series (format invariant).
    let help_pos = text.find("# HELP pylon_drophead_dropped_total").unwrap();
    let type_pos = text.find("# TYPE pylon_drophead_dropped_total").unwrap();
    let series_pos = text.find("pylon_drophead_dropped_total{").unwrap();
    assert!(help_pos < type_pos && type_pos < series_pos);
}

#[test]
fn encode_percore_flood_limit_counters_present_when_some() {
    use crate::transport::PercoreMetricsSnapshot;
    let pc = PercoreMetricsSnapshot {
        inflight: vec![0, 0],
        dropped: vec![0, 0],
        accepted: vec![0, 0],
        codel_dropped: vec![0, 0],
        drophead_dropped: vec![0, 0],
        mailbox_dropped: vec![0, 0],
        frame_limited: vec![2, 0],
        accept_limited: vec![0, 7],
        handshake_timeout: vec![0, 0],
        inflight_total: 0,
        budget_factor: 1.0,
        worker_budget_bytes: 1,
    };
    let s = MetricsSnapshot {
        apps: HashMap::new(),
        saturation: None,
        percore: Some(pc),
        webhook: None,
        webhook_queue_depth: None,
        cluster: None,
        rest_rate_limited: RestRateLimitedCounts::default(),
        app_store_up: false,
    };
    let text = encode(&s);
    assert!(
        text.contains("pylon_frame_limited_total{worker=\"0\"} 2\n"),
        "frame_limited w0: {text}"
    );
    assert!(
        text.contains("pylon_frame_limited_total{worker=\"1\"} 0\n"),
        "frame_limited w1 must be present at 0: {text}"
    );
    assert!(
        text.contains("pylon_accept_limited_total{worker=\"1\"} 7\n"),
        "accept_limited w1: {text}"
    );
    assert!(
        text.contains("pylon_accept_limited_total{worker=\"0\"} 0\n"),
        "accept_limited w0 must be present at 0: {text}"
    );
    assert!(
        text.contains("# TYPE pylon_frame_limited_total counter"),
        "type counter frame_limited: {text}"
    );
    assert!(
        text.contains("# TYPE pylon_accept_limited_total counter"),
        "type counter accept_limited: {text}"
    );
}

#[test]
fn encode_percore_handshake_timeout_counter_present_when_some() {
    use crate::transport::PercoreMetricsSnapshot;
    let pc = PercoreMetricsSnapshot {
        inflight: vec![0, 0],
        dropped: vec![0, 0],
        accepted: vec![0, 0],
        codel_dropped: vec![0, 0],
        drophead_dropped: vec![0, 0],
        mailbox_dropped: vec![0, 0],
        frame_limited: vec![0, 0],
        accept_limited: vec![0, 0],
        handshake_timeout: vec![3, 0],
        inflight_total: 0,
        budget_factor: 1.0,
        worker_budget_bytes: 1,
    };
    let s = MetricsSnapshot {
        apps: HashMap::new(),
        saturation: None,
        percore: Some(pc),
        webhook: None,
        webhook_queue_depth: None,
        cluster: None,
        rest_rate_limited: RestRateLimitedCounts::default(),
        app_store_up: false,
    };
    let text = encode(&s);
    assert!(
        text.contains("# HELP pylon_handshake_timeout_total "),
        "help handshake_timeout: {text}"
    );
    assert!(
        text.contains("# TYPE pylon_handshake_timeout_total counter"),
        "type counter handshake_timeout: {text}"
    );
    assert!(
        text.contains("pylon_handshake_timeout_total{worker=\"0\"} 3\n"),
        "handshake_timeout w0: {text}"
    );
    assert!(
        text.contains("pylon_handshake_timeout_total{worker=\"1\"} 0\n"),
        "handshake_timeout w1 must be present at 0: {text}"
    );
}

#[test]
fn encode_webhook_metrics_present_when_some() {
    use crate::webhook::WebhookMetrics;
    use std::sync::atomic::Ordering;
    let wm = Arc::new(WebhookMetrics::new(100));
    wm.enqueued.store(10, Ordering::Relaxed);
    wm.dropped.store(2, Ordering::Relaxed);
    wm.delivered_ok.store(7, Ordering::Relaxed);
    wm.delivered_failed.store(1, Ordering::Relaxed);
    let s = MetricsSnapshot {
        apps: HashMap::new(),
        saturation: None,
        percore: None,
        webhook: Some(wm),
        webhook_queue_depth: Some(3),
        cluster: None,
        rest_rate_limited: RestRateLimitedCounts::default(),
        app_store_up: false,
    };
    let text = encode(&s);
    assert!(
        text.contains("pylon_webhook_enqueued_total 10\n"),
        "enqueued: {text}"
    );
    assert!(
        text.contains("pylon_webhook_dropped_total 2\n"),
        "dropped: {text}"
    );
    assert!(
        text.contains("pylon_webhook_delivered_total{status=\"ok\"} 7\n"),
        "ok: {text}"
    );
    assert!(
        text.contains("pylon_webhook_delivered_total{status=\"failed\"} 1\n"),
        "failed: {text}"
    );
    assert!(
        text.contains("pylon_webhook_queue_depth 3\n"),
        "queue_depth: {text}"
    );
    assert!(
        text.contains("# TYPE pylon_webhook_enqueued_total counter"),
        "type enqueued: {text}"
    );
    assert!(
        text.contains("# TYPE pylon_webhook_delivered_total counter"),
        "type delivered: {text}"
    );
}

#[test]
fn encode_webhook_metrics_absent_when_none() {
    let s = MetricsSnapshot {
        apps: HashMap::new(),
        saturation: None,
        percore: None,
        webhook: None,
        webhook_queue_depth: None,
        cluster: None,
        rest_rate_limited: RestRateLimitedCounts::default(),
        app_store_up: false,
    };
    let text = encode(&s);
    assert!(
        !text.contains("pylon_webhook_enqueued_total"),
        "webhook must be absent: {text}"
    );
    assert!(
        !text.contains("pylon_webhook_queue_depth"),
        "queue_depth must be absent: {text}"
    );
}

#[test]
fn encode_rest_rate_limited_renders_every_scope_with_its_own_value() {
    let mut s = snapshot_with_one_app("app1", 0, 0, 0);
    s.rest_rate_limited = RestRateLimitedCounts {
        node: 7,
        app_events: 11,
        app_reads: 13,
    };
    let text = encode(&s);
    assert!(
        text.contains("# TYPE pylon_rest_rate_limited_total counter\n"),
        "missing TYPE: {text}"
    );
    for (scope, value) in [("node", 7), ("app_events", 11), ("app_reads", 13)] {
        assert!(
            text.contains(&format!(
                "pylon_rest_rate_limited_total{{scope=\"{scope}\"}} {value}\n"
            )),
            "scope {scope} must carry its own value: {text}"
        );
    }
}

#[test]
fn encode_rest_rate_limited_reports_zero_rather_than_vanishing() {
    let text = encode(&snapshot_with_one_app("app1", 0, 0, 0));
    for scope in ["node", "app_events", "app_reads"] {
        assert!(
            text.contains(&format!(
                "pylon_rest_rate_limited_total{{scope=\"{scope}\"}} 0\n"
            )),
            "a counter that disappears when its limit is off is worse than one reading 0: {text}"
        );
    }
}

#[test]
fn encode_cluster_metrics_present_when_some() {
    use crate::cluster::bridge::ClusterMetrics;
    use std::sync::atomic::Ordering;
    let cm = Arc::new(ClusterMetrics::new());
    cm.cmd_dropped.store(5, Ordering::Relaxed);
    cm.redis_connected.store(true, Ordering::Relaxed);
    let s = MetricsSnapshot {
        apps: HashMap::new(),
        saturation: None,
        percore: None,
        webhook: None,
        webhook_queue_depth: None,
        cluster: Some(cm),
        rest_rate_limited: RestRateLimitedCounts::default(),
        app_store_up: false,
    };
    let text = encode(&s);
    assert!(
        text.contains("pylon_cluster_cmd_dropped_total 5\n"),
        "cmd_dropped: {text}"
    );
    assert!(
        text.contains("pylon_redis_connected 1\n"),
        "redis_connected 1: {text}"
    );
    assert!(
        text.contains("# TYPE pylon_cluster_cmd_dropped_total counter"),
        "type counter cluster: {text}"
    );
    assert!(
        text.contains("# TYPE pylon_redis_connected gauge"),
        "type gauge redis: {text}"
    );
}

#[test]
fn encode_cluster_metrics_absent_when_none() {
    let s = MetricsSnapshot {
        apps: HashMap::new(),
        saturation: None,
        percore: None,
        webhook: None,
        webhook_queue_depth: None,
        cluster: None,
        rest_rate_limited: RestRateLimitedCounts::default(),
        app_store_up: false,
    };
    let text = encode(&s);
    assert!(
        !text.contains("pylon_cluster_cmd_dropped_total"),
        "cluster must be absent: {text}"
    );
    assert!(
        !text.contains("pylon_redis_connected"),
        "redis_connected must be absent: {text}"
    );
}

// ── S1: optional bearer-token gate on /metrics ────────────────────────────

/// Minimal `AppState` driving the handler directly, with an optional
/// `metrics_token` (mirrors admin.rs's `test_state` harness).
fn gate_state(token: Option<&str>) -> AppState {
    let config = crate::server::config::ServerConfig {
        metrics_token: token.map(|t| t.to_string()),
        ..crate::server::config::ServerConfig::default()
    };
    AppState {
        rest_limits: Arc::new(crate::http::rest::ratelimit::RestRateLimits::new(&config)),
        config,
        apps: Arc::new(crate::app::static_file::StaticFileAppManager::from_json("[]").unwrap()),
        adapter: Arc::new(crate::adapter::local::LocalAdapter::new(
            Arc::new(crate::channel::registry::Registry::new()),
            Arc::new(crate::adapter::app_registry::AppRegistry::new()),
        )),
        conn_counts: Arc::new(Default::default()),
        webhooks: crate::webhook::WebhookHandle::null(),
        saturated: None,
        draining: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        app_store_up: Arc::new(std::sync::atomic::AtomicBool::new(true)),
        cluster_metrics: None,
        invalidator: None,
    }
}

fn bearer(token: &str) -> axum::http::HeaderMap {
    let mut h = axum::http::HeaderMap::new();
    h.insert(
        axum::http::header::AUTHORIZATION,
        format!("Bearer {token}").parse().unwrap(),
    );
    h
}

/// Token unset → metrics open (back-compat: the gate must be inert).
#[tokio::test]
async fn token_unset_metrics_open() {
    let resp = get_metrics(State(gate_state(None)), axum::http::HeaderMap::new())
        .await
        .into_response();
    assert_eq!(resp.status(), axum::http::StatusCode::OK);
}

/// Token set + no Authorization header → 404 (not 401: no existence disclosure).
#[tokio::test]
async fn token_set_missing_header_is_404_not_401() {
    let resp = get_metrics(
        State(gate_state(Some("sekrit"))),
        axum::http::HeaderMap::new(),
    )
    .await
    .into_response();
    assert_eq!(
        resp.status(),
        axum::http::StatusCode::NOT_FOUND,
        "missing token must 404, not 401"
    );
}

/// Token set + wrong token (same length) → 404.
#[tokio::test]
async fn token_set_wrong_token_is_404() {
    let resp = get_metrics(
        State(gate_state(Some("sekret"))),
        bearer("sekrit"), // same length, differs in the last two bytes
    )
    .await
    .into_response();
    assert_eq!(resp.status(), axum::http::StatusCode::NOT_FOUND);
}

/// Token set + correct token → 200 with the real metrics body.
#[tokio::test]
async fn token_set_correct_token_is_200_with_body() {
    let resp = get_metrics(State(gate_state(Some("sekrit"))), bearer("sekrit"))
        .await
        .into_response();
    assert_eq!(resp.status(), axum::http::StatusCode::OK);
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    let text = String::from_utf8(body.to_vec()).unwrap();
    assert!(text.contains("pylon_up 1"), "body: {text}");
}

/// A non-Bearer Authorization scheme is treated as no token at all.
#[tokio::test]
async fn token_set_basic_scheme_is_404() {
    let mut h = axum::http::HeaderMap::new();
    h.insert(
        axum::http::header::AUTHORIZATION,
        "Basic c2Vrcml0OnNla3JpdA==".parse().unwrap(),
    );
    let resp = get_metrics(State(gate_state(Some("sekrit"))), h)
        .await
        .into_response();
    assert_eq!(resp.status(), axum::http::StatusCode::NOT_FOUND);
}

/// Fix-round 1: RFC 7235 auth schemes are case-INSENSITIVE — a scraper
/// sending `bearer <token>` (lowercase) must be accepted exactly like
/// `Bearer <token>`.
#[tokio::test]
async fn token_set_lowercase_and_uppercase_bearer_scheme_accepted() {
    for scheme in ["bearer", "BEARER", "BeArEr"] {
        let mut h = axum::http::HeaderMap::new();
        h.insert(
            axum::http::header::AUTHORIZATION,
            format!("{scheme} sekrit").parse().unwrap(),
        );
        let resp = get_metrics(State(gate_state(Some("sekrit"))), h)
            .await
            .into_response();
        assert_eq!(
            resp.status(),
            axum::http::StatusCode::OK,
            "scheme {scheme:?} must be accepted (RFC 7235 case-insensitive)"
        );
    }
}

/// Case-insensitive scheme + WRONG token is still 404 (the scheme fix
/// must not loosen the token check).
#[tokio::test]
async fn token_set_lowercase_bearer_wrong_token_is_404() {
    let mut h = axum::http::HeaderMap::new();
    h.insert(
        axum::http::header::AUTHORIZATION,
        "bearer wrong".parse().unwrap(),
    );
    let resp = get_metrics(State(gate_state(Some("sekrit"))), h)
        .await
        .into_response();
    assert_eq!(resp.status(), axum::http::StatusCode::NOT_FOUND);
}

// ── S1: the constant-time token compare (pure function) ───────────────────

#[test]
fn token_matches_accepts_identical() {
    assert!(token_matches("sekrit", "sekrit"));
    assert!(!token_matches("", ""));
}

#[test]
fn token_matches_rejects_same_length_difference() {
    assert!(!token_matches(
        "sekrit",
        "sekrit".replace('t', "x").as_str()
    ));
    // Differ only in the FIRST byte (an early-exit compare would return
    // fastest here; the fold must behave identically for every position).
    assert!(!token_matches("aekrit", "sekrit"));
    // Differ only in the LAST byte.
    assert!(!token_matches("sekris", "sekrit"));
}

#[test]
fn token_matches_rejects_length_mismatch_both_ways() {
    assert!(!token_matches("", "sekrit"));
    assert!(!token_matches("sekrit", ""));
    assert!(!token_matches("sekrit-with-a-much-longer-length", "sekrit"));
    assert!(!token_matches("s", "sekrit"));
}

#[test]
fn encode_renders_the_app_store_gauge_in_both_states() {
    let mut s = snapshot_with_one_app("app1", 0, 0, 0);
    s.app_store_up = true;
    let up = encode(&s);
    assert!(up.contains("# TYPE pylon_app_store_up gauge"));
    assert!(up.contains("pylon_app_store_up 1\n"), "{up}");
    s.app_store_up = false;
    let down = encode(&s);
    assert!(down.contains("pylon_app_store_up 0\n"), "{down}");
}
