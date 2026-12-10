use super::*;

#[test]
fn defaults_follow_spec() {
    let c = ServerConfig::default();
    assert_eq!(c.port, 7000);
    assert_eq!(c.activity_timeout, 120);
    assert_eq!(c.pong_timeout, 30);
    // Max connection lifetime: Pusher parity — 24h default, 0 = disabled.
    assert_eq!(c.max_conn_lifetime_secs, 86_400);
    // G3 slowloris hardening: 16 KiB head cap, 10s handshake deadline.
    assert_eq!(c.max_head_bytes, 16_384);
    assert_eq!(c.handshake_timeout_ms, 10_000);
    assert!(!c.strict_protocol);
    assert_eq!(c.max_presence_members, 100);
    assert_eq!(c.max_event_payload_bytes, 10_000);
    assert_eq!(c.max_channels_per_publish, 100);
    assert_eq!(c.rest_auth_window_secs, 600);
    assert_eq!(c.max_batch_events, 10);
    assert_eq!(c.cache_ttl_secs, 1800);
    assert_eq!(c.max_watchlist_size, 100);
    assert_eq!(c.max_channel_name_length, 200);
    assert_eq!(c.max_event_name_length, 200);
    assert_eq!(c.max_client_events_per_second, 10);
    assert_eq!(c.max_frames_per_second, 100);
    assert_eq!(c.max_frames_burst, 250);
    assert_eq!(c.max_accepts_per_second, 0);
    assert_eq!(c.max_rest_requests_per_second, 0);
    assert_eq!(c.max_backend_events_per_second, 0);
    assert_eq!(c.max_read_requests_per_second, 0);
    assert_eq!(c.max_presence_user_id_length, 128);
    assert_eq!(c.max_presence_user_info_bytes, 1024);
    // webhook tunables (spec §6 + Pusher retry parity: exponential backoff
    // 1s doubling to a 60s cap, for a ~5-minute total budget).
    assert_eq!(c.webhook_batch_ms, 50);
    assert_eq!(c.webhook_timeout_ms, 5000);
    assert_eq!(c.webhook_backoff_base_ms, 1000);
    assert_eq!(c.webhook_backoff_cap_ms, 60000);
    assert_eq!(c.webhook_retry_budget_ms, 300000);
    assert_eq!(c.webhook_max_concurrency, 100);
    // S2 SSRF guard: private webhook targets refused by default.
    assert!(!c.webhook_allow_private_targets);
    // adapter + redis tunables
    assert_eq!(c.adapter, "local");
    assert_eq!(c.redis_url, "redis://127.0.0.1:6379");
    assert_eq!(c.redis_prefix, "pylon");
    assert_eq!(c.redis_pool_size, 6);
    assert_eq!(c.redis_membership_ttl_secs, 60);
    assert_eq!(c.redis_presence_heartbeat_secs, 25);
    assert_eq!(c.redis_node_heartbeat_secs, 5);
    assert_eq!(c.redis_sweep_interval_secs, 10);
    assert_eq!(c.webhook_vacated_grace_ms, 3000);
    assert!(!c.redis_sharded_pubsub);
    // F-1: compat double-carry is on by default (mixed-fleet safety).
    assert!(c.cluster_envelope_compat);
    // SP10 adaptive-overload defaults (all auto).
    assert_eq!(c.memory_budget_bytes, 0);
    assert_eq!(c.memory_budget_fraction, 0.0);
    assert_eq!(c.expected_conns_per_worker, 50_000);
    assert_eq!(c.perconn_queue_min_bytes, 256 << 10);
    assert_eq!(c.perconn_queue_max_bytes, 8 << 20);
    assert_eq!(c.broadcast_handoff_cap, 1024);
    // SP10 §7/§8 CoDel + PSI defaults.
    assert_eq!(c.codel_target_ms, 5);
    assert_eq!(c.codel_interval_ms, 100);
    assert_eq!(c.psi_backstop, None); // auto
    assert_eq!(c.psi_threshold, 15.0);
    // C2a graceful-shutdown defaults.
    assert_eq!(c.shutdown_grace_ms, 10_000);
    assert_eq!(c.shutdown_predrain_ms, 2_000);
    // TLS defaults — all off.
    assert!(c.tls_cert_path.is_none());
    assert!(c.tls_key_path.is_none());
    assert!(c.tls_ca_path.is_none());
    assert_eq!(c.app_store_probe_interval_secs, 15);
    assert_eq!(c.app_store_probe_timeout_ms, 2_000);
    // codel_params() folds ms → ns with the folly defaults.
    let p = c.codel_params();
    assert_eq!(p.target_ns, 5_000_000);
    assert_eq!(p.interval_ns, 100_000_000);
    // target_ms = 0 ⇒ disabled overlay (target_ns == 0).
    let mut off = c.clone();
    off.codel_target_ms = 0;
    assert_eq!(off.codel_params().target_ns, 0);
}

#[test]
fn frames_burst_default_tracks_the_subscription_cap() {
    let _env = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    std::env::remove_var("PYLON_MAX_FRAMES_BURST");
    std::env::remove_var("PYLON_MAX_SUBSCRIPTIONS_PER_CONNECTION");
    assert_eq!(
        ServerConfig::from_env().max_frames_burst,
        250,
        "the 200-subscription default cap leaves the 250 floor in charge"
    );

    std::env::set_var("PYLON_MAX_SUBSCRIPTIONS_PER_CONNECTION", "300");
    assert_eq!(
        ServerConfig::from_env().max_frames_burst,
        350,
        "a 300-subscription cap must buy a burst of cap + 50"
    );

    std::env::set_var("PYLON_MAX_SUBSCRIPTIONS_PER_CONNECTION", "0");
    assert_eq!(
        ServerConfig::from_env().max_frames_burst,
        250,
        "an unlimited subscription cap keeps the 250 floor"
    );

    std::env::set_var("PYLON_MAX_FRAMES_BURST", "64");
    std::env::set_var("PYLON_MAX_SUBSCRIPTIONS_PER_CONNECTION", "50");
    assert_eq!(
        ServerConfig::from_env().max_frames_burst,
        64,
        "an explicit burst wins over the derived default it is below"
    );

    std::env::remove_var("PYLON_MAX_FRAMES_BURST");
    std::env::remove_var("PYLON_MAX_SUBSCRIPTIONS_PER_CONNECTION");
}

#[test]
fn sp10_overload_env_overrides_apply() {
    let _env = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    std::env::set_var("PYLON_MEMORY_BUDGET_BYTES", "67108864");
    std::env::set_var("PYLON_EXPECTED_CONNS_PER_WORKER", "1000");
    std::env::set_var("PYLON_PERCONN_QUEUE_MIN_BYTES", "4096");
    std::env::set_var("PYLON_PERCONN_QUEUE_MAX_BYTES", "1048576");
    std::env::set_var("PYLON_BROADCAST_HANDOFF_CAP", "16");
    let c = ServerConfig::from_env();
    assert_eq!(c.memory_budget_bytes, 67_108_864);
    assert_eq!(c.expected_conns_per_worker, 1000);
    assert_eq!(c.perconn_queue_min_bytes, 4096);
    assert_eq!(c.perconn_queue_max_bytes, 1_048_576);
    assert_eq!(c.broadcast_handoff_cap, 16);
    // An explicit byte budget wins over the formula.
    assert_eq!(c.resolved_memory_budget(8u64 << 30), 67_108_864);
    std::env::remove_var("PYLON_MEMORY_BUDGET_BYTES");
    std::env::remove_var("PYLON_EXPECTED_CONNS_PER_WORKER");
    std::env::remove_var("PYLON_PERCONN_QUEUE_MIN_BYTES");
    std::env::remove_var("PYLON_PERCONN_QUEUE_MAX_BYTES");
    std::env::remove_var("PYLON_BROADCAST_HANDOFF_CAP");
}

#[test]
fn sp10_codel_psi_env_overrides_apply() {
    let _env = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    std::env::set_var("PYLON_CODEL_TARGET_MS", "0"); // disables CoDel
    std::env::set_var("PYLON_CODEL_INTERVAL_MS", "250");
    std::env::set_var("PYLON_PSI_BACKSTOP", "false");
    std::env::set_var("PYLON_PSI_THRESHOLD", "30");
    let c = ServerConfig::from_env();
    assert_eq!(c.codel_target_ms, 0);
    assert_eq!(c.codel_interval_ms, 250);
    assert_eq!(c.psi_backstop, Some(false));
    assert_eq!(c.psi_threshold, 30.0);
    // target_ms 0 ⇒ disabled overlay; interval still folds to ns.
    let p = c.codel_params();
    assert_eq!(p.target_ns, 0);
    assert_eq!(p.interval_ns, 250_000_000);
    std::env::remove_var("PYLON_CODEL_TARGET_MS");
    std::env::remove_var("PYLON_CODEL_INTERVAL_MS");
    std::env::remove_var("PYLON_PSI_BACKSTOP");
    std::env::remove_var("PYLON_PSI_THRESHOLD");
}

#[test]
fn max_conn_lifetime_env_overrides_apply() {
    let _env = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    // Override …
    std::env::set_var("PYLON_MAX_CONN_LIFETIME_SECS", "3600");
    let c = ServerConfig::from_env();
    assert_eq!(c.max_conn_lifetime_secs, 3600);
    // … and the explicit disable value (0 = no lifetime close).
    std::env::set_var("PYLON_MAX_CONN_LIFETIME_SECS", "0");
    let c = ServerConfig::from_env();
    assert_eq!(c.max_conn_lifetime_secs, 0);
    std::env::remove_var("PYLON_MAX_CONN_LIFETIME_SECS");
}

#[test]
fn slowloris_env_overrides_apply() {
    let _env = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    std::env::set_var("PYLON_MAX_HEAD_BYTES", "4096");
    std::env::set_var("PYLON_HANDSHAKE_TIMEOUT_MS", "2500");
    let c = ServerConfig::from_env();
    assert_eq!(c.max_head_bytes, 4096);
    assert_eq!(c.handshake_timeout_ms, 2500);
    // The explicit disable values (0 = no cap / no deadline).
    std::env::set_var("PYLON_MAX_HEAD_BYTES", "0");
    std::env::set_var("PYLON_HANDSHAKE_TIMEOUT_MS", "0");
    let c = ServerConfig::from_env();
    assert_eq!(c.max_head_bytes, 0);
    assert_eq!(c.handshake_timeout_ms, 0);
    std::env::remove_var("PYLON_MAX_HEAD_BYTES");
    std::env::remove_var("PYLON_HANDSHAKE_TIMEOUT_MS");
}

#[test]
fn resolved_budget_falls_back_to_formula() {
    let c = ServerConfig::default();
    // No override → the max(1.5 GiB, 7%) reserve formula.
    assert_eq!(
        c.resolved_memory_budget(4u64 << 30),
        crate::server::resources::memory_budget(4u64 << 30)
    );
}

#[test]
fn redis_env_overrides_apply() {
    let _env = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    std::env::set_var("PYLON_ADAPTER", "redis");
    std::env::set_var("PYLON_REDIS_URL", "redis://10.0.0.1:6379");
    std::env::set_var("PYLON_REDIS_PREFIX", "mypylon");
    std::env::set_var("PYLON_REDIS_POOL_SIZE", "12");
    std::env::set_var("PYLON_REDIS_MEMBERSHIP_TTL", "120");
    std::env::set_var("PYLON_REDIS_PRESENCE_HEARTBEAT", "50");
    std::env::set_var("PYLON_REDIS_NODE_HEARTBEAT", "10");
    std::env::set_var("PYLON_REDIS_SWEEP_INTERVAL", "20");
    std::env::set_var("PYLON_WEBHOOK_VACATED_GRACE_MS", "5000");
    std::env::set_var("PYLON_REDIS_SHARDED_PUBSUB", "true");
    let c = ServerConfig::from_env();
    assert_eq!(c.adapter, "redis");
    assert_eq!(c.redis_url, "redis://10.0.0.1:6379");
    assert_eq!(c.redis_prefix, "mypylon");
    assert_eq!(c.redis_pool_size, 12);
    assert_eq!(c.redis_membership_ttl_secs, 120);
    assert_eq!(c.redis_presence_heartbeat_secs, 50);
    assert_eq!(c.redis_node_heartbeat_secs, 10);
    assert_eq!(c.redis_sweep_interval_secs, 20);
    assert_eq!(c.webhook_vacated_grace_ms, 5000);
    assert!(c.redis_sharded_pubsub);
    std::env::remove_var("PYLON_ADAPTER");
    std::env::remove_var("PYLON_REDIS_URL");
    std::env::remove_var("PYLON_REDIS_PREFIX");
    std::env::remove_var("PYLON_REDIS_POOL_SIZE");
    std::env::remove_var("PYLON_REDIS_MEMBERSHIP_TTL");
    std::env::remove_var("PYLON_REDIS_PRESENCE_HEARTBEAT");
    std::env::remove_var("PYLON_REDIS_NODE_HEARTBEAT");
    std::env::remove_var("PYLON_REDIS_SWEEP_INTERVAL");
    std::env::remove_var("PYLON_WEBHOOK_VACATED_GRACE_MS");
    std::env::remove_var("PYLON_REDIS_SHARDED_PUBSUB");
}

#[test]
fn node_ceiling_defaults_unlimited() {
    let c = ServerConfig::default();
    assert_eq!(c.max_connections, 0);
    assert_eq!(c.expected_per_conn_bytes, 8192);
    // max_connections == 0 with budget == 0 → unlimited (0).
    assert_eq!(c.resolved_max_connections(0), 0);
    // max_connections == 0 with non-zero budget → auto-derive.
    assert_eq!(c.resolved_max_connections(8192), 1);
}

#[test]
fn node_ceiling_explicit_override_wins() {
    let c = ServerConfig {
        max_connections: 500,
        ..ServerConfig::default()
    };
    assert_eq!(c.resolved_max_connections(0), 500);
    assert_eq!(c.resolved_max_connections(1 << 30), 500);
}

#[test]
fn node_ceiling_auto_from_budget() {
    let c = ServerConfig {
        expected_per_conn_bytes: 8192,
        ..ServerConfig::default()
    };
    // budget = 8 MiB → 8 MiB / 8 KiB = 1024 connections
    assert_eq!(c.resolved_max_connections(8 << 20), 1024);
    // budget = 0 → unlimited (0)
    assert_eq!(c.resolved_max_connections(0), 0);
}

#[test]
fn node_ceiling_env_overrides_apply() {
    let _env = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    std::env::set_var("PYLON_MAX_CONNECTIONS", "1000");
    std::env::set_var("PYLON_EXPECTED_PER_CONN_BYTES", "4096");
    let c = ServerConfig::from_env();
    assert_eq!(c.max_connections, 1000);
    assert_eq!(c.expected_per_conn_bytes, 4096);
    std::env::remove_var("PYLON_MAX_CONNECTIONS");
    std::env::remove_var("PYLON_EXPECTED_PER_CONN_BYTES");
}

#[test]
fn workers_default_is_auto() {
    let c = ServerConfig::default();
    assert_eq!(c.workers, 0);
    // Auto resolves to >= 1 (available_parallelism, or the fallback of 1).
    assert!(c.worker_count() >= 1);
}

#[test]
fn worker_count_uses_explicit_value() {
    let c = ServerConfig {
        workers: 4,
        ..ServerConfig::default()
    };
    assert_eq!(c.worker_count(), 4);
}

#[test]
fn workers_env_override_applies() {
    let _env = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    std::env::set_var("PYLON_WORKERS", "3");
    let c = ServerConfig::from_env();
    assert_eq!(c.workers, 3);
    assert_eq!(c.worker_count(), 3);
    std::env::remove_var("PYLON_WORKERS");
}

#[test]
fn parse_app_manager_maps_kinds() {
    assert_eq!(parse_app_manager(None), Ok(AppManagerKind::StaticFile));
    assert_eq!(
        parse_app_manager(Some("static")),
        Ok(AppManagerKind::StaticFile)
    );
    assert_eq!(
        parse_app_manager(Some("sqlite")),
        Ok(AppManagerKind::Sqlite)
    );
    assert_eq!(parse_app_manager(Some("mysql")), Ok(AppManagerKind::Mysql));
    assert_eq!(
        parse_app_manager(Some("postgres")),
        Ok(AppManagerKind::Postgres)
    );
    assert_eq!(parse_app_manager(Some("mongo")), Ok(AppManagerKind::Mongo));
    assert!(parse_app_manager(Some("weird")).is_err());
}

#[test]
fn cache_defaults_are_sane() {
    let c = ServerConfig::default();
    assert!(c.app_cache); // on by default
    assert_eq!(c.app_cache_max, 100_000);
    assert_eq!(c.app_cache_ttl, 300);
    assert_eq!(c.app_cache_neg_ttl, 30);
}

#[test]
fn admin_token_defaults_none() {
    assert!(ServerConfig::default().app_admin_token.is_none());
}

#[test]
fn metrics_token_defaults_none() {
    // Secure-by-default in the back-compat sense: unset token = open metrics.
    assert!(ServerConfig::default().metrics_token.is_none());
}

#[test]
fn metrics_token_env_overrides_apply() {
    let _env = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    std::env::set_var("PYLON_METRICS_TOKEN", "opensesame");
    let c = ServerConfig::from_env();
    assert_eq!(c.metrics_token.as_deref(), Some("opensesame"));
    // An empty value is treated as unset (a locked-down-by-"" footgun).
    std::env::set_var("PYLON_METRICS_TOKEN", "");
    let c = ServerConfig::from_env();
    assert!(c.metrics_token.is_none(), "empty token must be None");
    std::env::remove_var("PYLON_METRICS_TOKEN");
}

#[test]
fn tls_env_overrides_apply() {
    let _env = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    std::env::set_var("PYLON_TLS_CERT", "/path/to/cert.pem");
    std::env::set_var("PYLON_TLS_KEY", "/path/to/key.pem");
    std::env::set_var("PYLON_TLS_CA", "/path/to/ca.pem");
    let c = ServerConfig::from_env();
    assert_eq!(c.tls_cert_path.as_deref(), Some("/path/to/cert.pem"));
    assert_eq!(c.tls_key_path.as_deref(), Some("/path/to/key.pem"));
    assert_eq!(c.tls_ca_path.as_deref(), Some("/path/to/ca.pem"));
    // Empty string is treated as absent (same test, same lock on the env vars
    // — avoids a parallel-test race on the shared process environment).
    std::env::set_var("PYLON_TLS_CERT", "");
    std::env::set_var("PYLON_TLS_KEY", "");
    std::env::set_var("PYLON_TLS_CA", "");
    let c2 = ServerConfig::from_env();
    assert!(
        c2.tls_cert_path.is_none(),
        "empty PYLON_TLS_CERT should be None"
    );
    assert!(
        c2.tls_key_path.is_none(),
        "empty PYLON_TLS_KEY should be None"
    );
    assert!(
        c2.tls_ca_path.is_none(),
        "empty PYLON_TLS_CA should be None"
    );
    std::env::remove_var("PYLON_TLS_CERT");
    std::env::remove_var("PYLON_TLS_KEY");
    std::env::remove_var("PYLON_TLS_CA");
}

/// Serializes tests that mutate `PYLON_*` env vars and read them back
/// through `from_env`. The process environment and tracing's callsite
/// interest cache are process-global, so parallel runs would race (a
/// foreign thread evaluating a warn! callsite under the no-op global
/// subscriber can cache it as disabled, dropping the event).
static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

// `try_env_parse` is the pure decision behind `env_parse`'s hard-fail
// policy; `std::process::exit` can't be caught in-process, so these test
// the `Result` directly rather than the exiting wrapper.

#[test]
fn try_env_parse_sets_slot_on_a_good_value() {
    let _env = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    std::env::set_var("PYLON_TEST_ENV_PARSE_GOOD", "42");
    let mut slot: u32 = 7;
    assert!(try_env_parse("PYLON_TEST_ENV_PARSE_GOOD", &mut slot).is_ok());
    assert_eq!(slot, 42);
    std::env::remove_var("PYLON_TEST_ENV_PARSE_GOOD");
}

#[test]
fn try_env_parse_reports_a_bad_value_and_leaves_the_slot_untouched() {
    let _env = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    std::env::set_var("PYLON_TEST_ENV_PARSE_BAD", "not_a_number");
    let mut slot: u32 = 7;
    let err = try_env_parse("PYLON_TEST_ENV_PARSE_BAD", &mut slot)
        .expect_err("an unparseable value must be reported, not silently dropped");
    // The message names the variable and the offending value so an
    // operator can find and fix the typo without reading source.
    assert!(err.contains("PYLON_TEST_ENV_PARSE_BAD"), "{err}");
    assert!(err.contains("not_a_number"), "{err}");
    assert_eq!(slot, 7, "a bad value must not mutate the slot");
    std::env::remove_var("PYLON_TEST_ENV_PARSE_BAD");
}

#[test]
fn try_env_parse_leaves_the_slot_untouched_when_unset() {
    let _env = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    std::env::remove_var("PYLON_TEST_ENV_PARSE_UNSET");
    let mut slot: u32 = 7;
    assert!(try_env_parse("PYLON_TEST_ENV_PARSE_UNSET", &mut slot).is_ok());
    assert_eq!(slot, 7, "an unset variable must not touch the default");
}

#[test]
fn mailbox_capacity_zero_falls_back_to_default_not_an_error() {
    let _env = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    // `0` PARSES fine but isn't a meaningful capacity — the pre-existing
    // `> 0` guard is preserved verbatim: it's a silent fallback, not a
    // hard-fail (only genuinely unparseable values exit now).
    std::env::set_var("PYLON_MAILBOX_CAPACITY", "0");
    let c = ServerConfig::from_env();
    assert_eq!(
        c.mailbox_capacity, 256,
        "0 must keep the default, not zero it out"
    );
    std::env::set_var("PYLON_MAILBOX_CAPACITY", "128");
    let c = ServerConfig::from_env();
    assert_eq!(c.mailbox_capacity, 128);
    std::env::remove_var("PYLON_MAILBOX_CAPACITY");
}

#[test]
fn webhook_env_overrides_apply() {
    let _env = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    // Use a guarded set/remove to avoid cross-test env bleed.
    std::env::set_var("PYLON_WEBHOOK_BATCH_MS", "25");
    std::env::set_var("PYLON_WEBHOOK_TIMEOUT_MS", "1234");
    std::env::set_var("PYLON_WEBHOOK_BACKOFF_BASE_MS", "10");
    std::env::set_var("PYLON_WEBHOOK_BACKOFF_CAP_MS", "20");
    std::env::set_var("PYLON_WEBHOOK_RETRY_BUDGET_MS", "30");
    std::env::set_var("PYLON_WEBHOOK_MAX_CONCURRENCY", "5");
    std::env::set_var("PYLON_WEBHOOK_ALLOW_PRIVATE_TARGETS", "1");
    let c = ServerConfig::from_env();
    assert_eq!(c.webhook_batch_ms, 25);
    assert_eq!(c.webhook_timeout_ms, 1234);
    assert_eq!(c.webhook_backoff_base_ms, 10);
    assert_eq!(c.webhook_backoff_cap_ms, 20);
    assert_eq!(c.webhook_retry_budget_ms, 30);
    assert_eq!(c.webhook_max_concurrency, 5);
    assert!(c.webhook_allow_private_targets, "the SSRF escape hatch");
    // "true" also enables; anything else leaves it off.
    std::env::set_var("PYLON_WEBHOOK_ALLOW_PRIVATE_TARGETS", "true");
    assert!(ServerConfig::from_env().webhook_allow_private_targets);
    std::env::set_var("PYLON_WEBHOOK_ALLOW_PRIVATE_TARGETS", "0");
    assert!(!ServerConfig::from_env().webhook_allow_private_targets);
    std::env::remove_var("PYLON_WEBHOOK_BATCH_MS");
    std::env::remove_var("PYLON_WEBHOOK_TIMEOUT_MS");
    std::env::remove_var("PYLON_WEBHOOK_BACKOFF_BASE_MS");
    std::env::remove_var("PYLON_WEBHOOK_BACKOFF_CAP_MS");
    std::env::remove_var("PYLON_WEBHOOK_RETRY_BUDGET_MS");
    std::env::remove_var("PYLON_WEBHOOK_MAX_CONCURRENCY");
    std::env::remove_var("PYLON_WEBHOOK_ALLOW_PRIVATE_TARGETS");
}

#[test]
fn app_sweep_interval_parses_from_env() {
    let _env = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    std::env::set_var("PYLON_APP_SWEEP_INTERVAL", "30");
    let c = ServerConfig::from_env();
    assert_eq!(c.app_sweep_interval_secs, 30);
    std::env::remove_var("PYLON_APP_SWEEP_INTERVAL");
}

#[test]
fn app_sweep_interval_defaults_to_zero() {
    assert_eq!(ServerConfig::default().app_sweep_interval_secs, 0);
}

#[test]
fn app_store_probe_interval_secs_parses_from_env() {
    let _env = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    std::env::set_var("PYLON_APP_STORE_PROBE_INTERVAL_SECS", "30");
    let c = ServerConfig::from_env();
    assert_eq!(c.app_store_probe_interval_secs, 30);
    std::env::remove_var("PYLON_APP_STORE_PROBE_INTERVAL_SECS");
}

#[test]
fn app_store_probe_timeout_ms_parses_from_env() {
    let _env = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    std::env::set_var("PYLON_APP_STORE_PROBE_TIMEOUT_MS", "5000");
    let c = ServerConfig::from_env();
    assert_eq!(c.app_store_probe_timeout_ms, 5000);
    std::env::remove_var("PYLON_APP_STORE_PROBE_TIMEOUT_MS");
}

#[test]
fn cluster_envelope_compat_env_overrides_apply() {
    let _env = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    // Hermetic under any ambient environment (the cluster gate itself runs
    // with this var exported): clear it before asserting the default.
    std::env::remove_var("PYLON_CLUSTER_ENVELOPE_COMPAT");
    // Default (unset): compat double-carry ON.
    assert!(ServerConfig::from_env().cluster_envelope_compat);
    // The explicit opt-outs for a fleet of knob-shipping builds.
    std::env::set_var("PYLON_CLUSTER_ENVELOPE_COMPAT", "0");
    assert!(!ServerConfig::from_env().cluster_envelope_compat);
    std::env::set_var("PYLON_CLUSTER_ENVELOPE_COMPAT", "false");
    assert!(!ServerConfig::from_env().cluster_envelope_compat);
    std::env::set_var("PYLON_CLUSTER_ENVELOPE_COMPAT", "FALSE");
    assert!(!ServerConfig::from_env().cluster_envelope_compat);
    // `off` also opts out (the PYLON_APP_CACHE sibling parsing shape).
    std::env::set_var("PYLON_CLUSTER_ENVELOPE_COMPAT", "off");
    assert!(!ServerConfig::from_env().cluster_envelope_compat);
    std::env::set_var("PYLON_CLUSTER_ENVELOPE_COMPAT", "OFF");
    assert!(!ServerConfig::from_env().cluster_envelope_compat);
    // The explicit re-enables.
    std::env::set_var("PYLON_CLUSTER_ENVELOPE_COMPAT", "1");
    assert!(ServerConfig::from_env().cluster_envelope_compat);
    std::env::set_var("PYLON_CLUSTER_ENVELOPE_COMPAT", "true");
    assert!(ServerConfig::from_env().cluster_envelope_compat);
    std::env::remove_var("PYLON_CLUSTER_ENVELOPE_COMPAT");
}

#[test]
fn log_format_parses_its_two_documented_values_case_insensitively() {
    assert_eq!("text".parse::<LogFormat>().unwrap(), LogFormat::Text);
    assert_eq!("json".parse::<LogFormat>().unwrap(), LogFormat::Json);
    assert_eq!("JSON".parse::<LogFormat>().unwrap(), LogFormat::Json);
    assert_eq!(LogFormat::default(), LogFormat::Text);
}

#[test]
fn an_unknown_log_format_is_a_parse_error_naming_the_valid_values() {
    let err = "nope".parse::<LogFormat>().unwrap_err();
    assert!(err.contains("text"), "got: {err}");
    assert!(err.contains("json"), "got: {err}");
}
