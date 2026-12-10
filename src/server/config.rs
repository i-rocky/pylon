#[derive(Debug, Clone, PartialEq)]
pub enum AppManagerKind {
    StaticFile,
    Sqlite,
    Mysql,
    Postgres,
    Mongo,
}

pub fn parse_app_manager(kind: Option<&str>) -> Result<AppManagerKind, String> {
    match kind.map(|s| s.to_ascii_lowercase()).as_deref() {
        None | Some("") | Some("static") => Ok(AppManagerKind::StaticFile),
        Some("sqlite") => Ok(AppManagerKind::Sqlite),
        Some("mysql") => Ok(AppManagerKind::Mysql),
        Some("postgres") => Ok(AppManagerKind::Postgres),
        Some("mongo") => Ok(AppManagerKind::Mongo),
        Some(other) => Err(format!(
            "unknown app manager '{other}' (expected static, sqlite, mysql, postgres, or mongo)"
        )),
    }
}

pub fn redact_url_credentials(url: &str) -> String {
    if let Some(scheme_end) = url.find("://") {
        let rest = &url[scheme_end + 3..];
        let authority_end = rest.find('/').unwrap_or(rest.len());
        let authority = &rest[..authority_end];
        if let Some(at) = authority.rfind('@') {
            return format!("{}://[REDACTED]@{}", &url[..scheme_end], &rest[at + 1..]);
        }
    }
    url.to_string()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum LogFormat {
    #[default]
    Text,
    Json,
}

impl std::str::FromStr for LogFormat {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "text" => Ok(LogFormat::Text),
            "json" => Ok(LogFormat::Json),
            other => Err(format!(
                "unknown log format '{other}' (expected text or json)"
            )),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub max_presence_members: usize,
    pub max_event_payload_bytes: usize,
    pub max_watchlist_size: usize,
    pub max_channel_name_length: usize,
    pub max_event_name_length: usize,
    pub max_client_events_per_second: u32,
    pub max_presence_user_id_length: usize,
    pub max_presence_user_info_bytes: usize,
    pub max_subscriptions_per_connection: usize,
}

#[derive(Clone)]
pub struct ServerConfig {
    pub bind: String,
    pub port: u16,
    pub activity_timeout: u32,
    pub pong_timeout: u32,
    pub max_conn_lifetime_secs: u64,
    pub max_head_bytes: usize,
    pub handshake_timeout_ms: u64,
    pub strict_protocol: bool,
    pub apps_path: String,
    pub max_presence_members: usize,
    pub max_event_payload_bytes: usize,
    pub max_channels_per_publish: usize,
    pub rest_auth_window_secs: u64,
    pub max_batch_events: usize,
    pub cache_ttl_secs: u64,
    pub max_watchlist_size: usize,
    pub webhook_batch_ms: u64,
    pub webhook_timeout_ms: u64,
    pub webhook_backoff_base_ms: u64,
    pub webhook_backoff_cap_ms: u64,
    pub webhook_retry_budget_ms: u64,
    pub webhook_max_concurrency: usize,
    pub webhook_allow_private_targets: bool,
    pub max_channel_name_length: usize,
    pub max_event_name_length: usize,
    pub max_client_events_per_second: u32,
    pub max_frames_per_second: u32,
    pub max_frames_burst: u32,
    pub max_accepts_per_second: u32,
    pub max_rest_requests_per_second: u32,
    pub max_backend_events_per_second: u32,
    pub max_read_requests_per_second: u32,
    pub max_presence_user_id_length: usize,
    pub max_presence_user_info_bytes: usize,
    pub max_subscriptions_per_connection: usize,
    pub adapter: String,
    pub redis_url: String,
    pub redis_prefix: String,
    pub redis_pool_size: u32,
    pub redis_membership_ttl_secs: u64,
    pub redis_presence_heartbeat_secs: u64,
    pub redis_node_heartbeat_secs: u64,
    pub redis_sweep_interval_secs: u64,
    pub webhook_vacated_grace_ms: u64,
    pub redis_sharded_pubsub: bool,
    pub cluster_envelope_compat: bool,
    pub workers: usize,
    pub memory_budget_bytes: u64,
    pub memory_budget_fraction: f64,
    pub expected_conns_per_worker: u64,
    pub perconn_queue_min_bytes: u64,
    pub perconn_queue_max_bytes: u64,
    pub broadcast_handoff_cap: usize,
    pub codel_target_ms: u64,
    pub codel_interval_ms: u64,
    pub psi_backstop: Option<bool>,
    pub psi_threshold: f64,
    pub shutdown_grace_ms: u64,
    pub shutdown_predrain_ms: u64,
    pub max_connections: usize,
    pub expected_per_conn_bytes: usize,
    pub tls_cert_path: Option<String>,
    pub tls_key_path: Option<String>,
    pub tls_ca_path: Option<String>,
    pub mailbox_capacity: usize,
    pub app_manager: AppManagerKind,
    pub app_dsn: Option<String>,
    pub app_cache: bool,
    pub app_cache_max: u64,
    pub app_cache_ttl: u64,
    pub app_cache_neg_max: u64,
    pub app_cache_neg_ttl: u64,
    pub app_cache_redis_url: Option<String>,
    pub app_admin_token: Option<String>,
    pub metrics_token: Option<String>,
    /// Interval (seconds) for the app-purge sweep backstop. `0` disables it
    /// (default). `PYLON_APP_SWEEP_INTERVAL`. The sweep enumerates distinct
    /// connected apps and purges any the authoritative (uncached) driver reports
    /// as absent/disabled — closing the gap if a `remove` signal is ever missed.
    pub app_sweep_interval_secs: u64,
    pub app_store_probe_interval_secs: u64,
    pub app_store_probe_timeout_ms: u64,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind: "0.0.0.0".into(),
            port: 7000,
            activity_timeout: 120,
            pong_timeout: 30,
            max_conn_lifetime_secs: 86_400,
            max_head_bytes: 16_384,
            handshake_timeout_ms: 10_000,
            strict_protocol: false,
            apps_path: "apps.json".into(),
            max_presence_members: 100,
            max_event_payload_bytes: 10_000,
            max_channels_per_publish: 100,
            rest_auth_window_secs: 600,
            max_batch_events: 10,
            cache_ttl_secs: 1800,
            max_watchlist_size: 100,
            webhook_batch_ms: 50,
            webhook_timeout_ms: 5000,
            webhook_backoff_base_ms: 1000,
            webhook_backoff_cap_ms: 60000,
            webhook_retry_budget_ms: 300000,
            webhook_max_concurrency: 100,
            webhook_allow_private_targets: false,
            max_channel_name_length: 200,
            max_event_name_length: 200,
            max_client_events_per_second: 10,
            max_frames_per_second: 100,
            max_frames_burst: 250,
            max_accepts_per_second: 0,
            max_rest_requests_per_second: 0,
            max_backend_events_per_second: 0,
            max_read_requests_per_second: 0,
            max_presence_user_id_length: 128,
            max_presence_user_info_bytes: 1024,
            max_subscriptions_per_connection: 200,
            adapter: "local".into(),
            redis_url: "redis://127.0.0.1:6379".into(),
            redis_prefix: "pylon".into(),
            redis_pool_size: 6,
            redis_membership_ttl_secs: 60,
            redis_presence_heartbeat_secs: 25,
            redis_node_heartbeat_secs: 5,
            redis_sweep_interval_secs: 10,
            webhook_vacated_grace_ms: 3000,
            redis_sharded_pubsub: false,
            cluster_envelope_compat: true,
            workers: 0,
            memory_budget_bytes: 0,
            memory_budget_fraction: 0.0,
            expected_conns_per_worker: 50_000,
            perconn_queue_min_bytes: 256 << 10,
            perconn_queue_max_bytes: 8 << 20,
            broadcast_handoff_cap: crate::transport::fanout::DEFAULT_BROADCAST_HANDOFF_CAP,
            codel_target_ms: 5,
            codel_interval_ms: 100,
            psi_backstop: None,
            psi_threshold: 15.0,
            shutdown_grace_ms: 10_000,
            shutdown_predrain_ms: 2_000,
            tls_cert_path: None,
            tls_key_path: None,
            tls_ca_path: None,
            max_connections: 0,
            expected_per_conn_bytes: 8192,
            mailbox_capacity: 256,
            app_manager: AppManagerKind::StaticFile,
            app_dsn: None,
            app_cache: true,
            app_cache_max: 100_000,
            app_cache_ttl: 300,
            app_cache_neg_max: 10_000,
            app_cache_neg_ttl: 30,
            app_cache_redis_url: None,
            app_admin_token: None,
            metrics_token: None,
            app_sweep_interval_secs: 0,
            app_store_probe_interval_secs: 15,
            app_store_probe_timeout_ms: 2_000,
        }
    }
}

fn try_env_parse<T>(name: &str, slot: &mut T) -> Result<(), String>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    let Ok(raw) = std::env::var(name) else {
        return Ok(());
    };
    match raw.parse::<T>() {
        Ok(v) => {
            *slot = v;
            Ok(())
        }
        Err(e) => Err(format!(
            "invalid {name}={raw:?}: {e} (expected {})",
            std::any::type_name::<T>()
        )),
    }
}

pub(crate) fn env_parse<T>(name: &str, slot: &mut T)
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    if let Err(msg) = try_env_parse(name, slot) {
        if tracing::dispatcher::has_been_set() {
            tracing::error!("{msg}");
        } else {
            eprintln!("{msg}");
        }
        std::process::exit(1);
    }
}

impl ServerConfig {
    pub fn try_from_env() -> Result<Self, String> {
        let mut c = Self::default();
        if let Ok(v) = std::env::var("PYLON_BIND") {
            c.bind = v;
        }
        try_env_parse("PYLON_PORT", &mut c.port)?;
        try_env_parse("PYLON_ACTIVITY_TIMEOUT", &mut c.activity_timeout)?;
        try_env_parse("PYLON_PONG_TIMEOUT", &mut c.pong_timeout)?;
        try_env_parse(
            "PYLON_MAX_CONN_LIFETIME_SECS",
            &mut c.max_conn_lifetime_secs,
        )?;
        try_env_parse("PYLON_MAX_HEAD_BYTES", &mut c.max_head_bytes)?;
        try_env_parse("PYLON_HANDSHAKE_TIMEOUT_MS", &mut c.handshake_timeout_ms)?;
        if let Ok(v) = std::env::var("PYLON_STRICT_PROTOCOL") {
            c.strict_protocol = v == "1" || v.eq_ignore_ascii_case("true");
        }
        if let Ok(v) = std::env::var("PYLON_APPS_PATH") {
            c.apps_path = v;
        }
        c.app_manager = parse_app_manager(std::env::var("PYLON_APP_MANAGER").ok().as_deref())
            .map_err(|msg| format!("invalid PYLON_APP_MANAGER: {msg}"))?;
        if let Ok(v) = std::env::var("PYLON_APP_DSN") {
            if !v.is_empty() {
                c.app_dsn = Some(v);
            }
        }
        if let Ok(v) = std::env::var("PYLON_APP_CACHE") {
            c.app_cache = v != "0" && v.to_lowercase() != "off" && v.to_lowercase() != "false";
        }
        try_env_parse("PYLON_APP_CACHE_MAX", &mut c.app_cache_max)?;
        try_env_parse("PYLON_APP_CACHE_TTL", &mut c.app_cache_ttl)?;
        try_env_parse("PYLON_APP_CACHE_NEG_MAX", &mut c.app_cache_neg_max)?;
        try_env_parse("PYLON_APP_CACHE_NEG_TTL", &mut c.app_cache_neg_ttl)?;
        if let Ok(v) = std::env::var("PYLON_APP_CACHE_REDIS_URL") {
            if !v.is_empty() {
                c.app_cache_redis_url = Some(v);
            }
        }
        if let Ok(v) = std::env::var("PYLON_ADMIN_TOKEN") {
            if !v.is_empty() {
                c.app_admin_token = Some(v);
            }
        }
        if let Ok(v) = std::env::var("PYLON_METRICS_TOKEN") {
            if !v.is_empty() {
                c.metrics_token = Some(v);
            }
        }
        try_env_parse("PYLON_APP_SWEEP_INTERVAL", &mut c.app_sweep_interval_secs)?;
        try_env_parse(
            "PYLON_APP_STORE_PROBE_INTERVAL_SECS",
            &mut c.app_store_probe_interval_secs,
        )?;
        try_env_parse(
            "PYLON_APP_STORE_PROBE_TIMEOUT_MS",
            &mut c.app_store_probe_timeout_ms,
        )?;
        if c.app_store_probe_interval_secs == 0 {
            return Err("invalid PYLON_APP_STORE_PROBE_INTERVAL_SECS=0: minimum is 1".into());
        }
        if c.app_store_probe_timeout_ms == 0 {
            return Err("invalid PYLON_APP_STORE_PROBE_TIMEOUT_MS=0: minimum is 1".into());
        }
        try_env_parse("PYLON_MAX_PRESENCE_MEMBERS", &mut c.max_presence_members)?;
        try_env_parse(
            "PYLON_MAX_EVENT_PAYLOAD_BYTES",
            &mut c.max_event_payload_bytes,
        )?;
        try_env_parse(
            "PYLON_MAX_CHANNELS_PER_PUBLISH",
            &mut c.max_channels_per_publish,
        )?;
        try_env_parse("PYLON_REST_AUTH_WINDOW_SECS", &mut c.rest_auth_window_secs)?;
        try_env_parse("PYLON_MAX_BATCH_EVENTS", &mut c.max_batch_events)?;
        try_env_parse("PYLON_CACHE_TTL_SECS", &mut c.cache_ttl_secs)?;
        try_env_parse("PYLON_MAX_WATCHLIST_SIZE", &mut c.max_watchlist_size)?;
        try_env_parse("PYLON_WEBHOOK_BATCH_MS", &mut c.webhook_batch_ms)?;
        try_env_parse("PYLON_WEBHOOK_TIMEOUT_MS", &mut c.webhook_timeout_ms)?;
        try_env_parse(
            "PYLON_WEBHOOK_BACKOFF_BASE_MS",
            &mut c.webhook_backoff_base_ms,
        )?;
        try_env_parse(
            "PYLON_WEBHOOK_BACKOFF_CAP_MS",
            &mut c.webhook_backoff_cap_ms,
        )?;
        try_env_parse(
            "PYLON_WEBHOOK_RETRY_BUDGET_MS",
            &mut c.webhook_retry_budget_ms,
        )?;
        try_env_parse(
            "PYLON_WEBHOOK_MAX_CONCURRENCY",
            &mut c.webhook_max_concurrency,
        )?;
        if let Ok(v) = std::env::var("PYLON_WEBHOOK_ALLOW_PRIVATE_TARGETS") {
            c.webhook_allow_private_targets = v == "1" || v.eq_ignore_ascii_case("true");
        }
        try_env_parse(
            "PYLON_MAX_CHANNEL_NAME_LENGTH",
            &mut c.max_channel_name_length,
        )?;
        try_env_parse("PYLON_MAX_EVENT_NAME_LENGTH", &mut c.max_event_name_length)?;
        try_env_parse(
            "PYLON_MAX_CLIENT_EVENTS_PER_SECOND",
            &mut c.max_client_events_per_second,
        )?;
        try_env_parse("PYLON_MAX_FRAMES_PER_SECOND", &mut c.max_frames_per_second)?;
        try_env_parse("PYLON_MAX_FRAMES_BURST", &mut c.max_frames_burst)?;
        try_env_parse(
            "PYLON_MAX_ACCEPTS_PER_SECOND",
            &mut c.max_accepts_per_second,
        )?;
        try_env_parse(
            "PYLON_MAX_REST_REQUESTS_PER_SECOND",
            &mut c.max_rest_requests_per_second,
        )?;
        try_env_parse(
            "PYLON_MAX_BACKEND_EVENTS_PER_SECOND",
            &mut c.max_backend_events_per_second,
        )?;
        try_env_parse(
            "PYLON_MAX_READ_REQUESTS_PER_SECOND",
            &mut c.max_read_requests_per_second,
        )?;
        try_env_parse(
            "PYLON_MAX_PRESENCE_USER_ID_LENGTH",
            &mut c.max_presence_user_id_length,
        )?;
        try_env_parse(
            "PYLON_MAX_PRESENCE_USER_INFO_BYTES",
            &mut c.max_presence_user_info_bytes,
        )?;
        try_env_parse(
            "PYLON_MAX_SUBSCRIPTIONS_PER_CONNECTION",
            &mut c.max_subscriptions_per_connection,
        )?;
        if let Ok(v) = std::env::var("PYLON_ADAPTER") {
            let norm = v.to_ascii_lowercase();
            match norm.as_str() {
                "local" | "redis" => c.adapter = norm,
                _ => {
                    return Err(format!(
                        "invalid PYLON_ADAPTER={v:?} (expected local or redis)"
                    ));
                }
            }
        }
        if let Ok(v) = std::env::var("PYLON_REDIS_URL") {
            c.redis_url = v;
        }
        if let Ok(v) = std::env::var("PYLON_REDIS_PREFIX") {
            c.redis_prefix = v;
        }
        try_env_parse("PYLON_REDIS_POOL_SIZE", &mut c.redis_pool_size)?;
        try_env_parse(
            "PYLON_REDIS_MEMBERSHIP_TTL",
            &mut c.redis_membership_ttl_secs,
        )?;
        try_env_parse(
            "PYLON_REDIS_PRESENCE_HEARTBEAT",
            &mut c.redis_presence_heartbeat_secs,
        )?;
        try_env_parse(
            "PYLON_REDIS_NODE_HEARTBEAT",
            &mut c.redis_node_heartbeat_secs,
        )?;
        try_env_parse(
            "PYLON_REDIS_SWEEP_INTERVAL",
            &mut c.redis_sweep_interval_secs,
        )?;
        try_env_parse(
            "PYLON_WEBHOOK_VACATED_GRACE_MS",
            &mut c.webhook_vacated_grace_ms,
        )?;
        if let Ok(v) = std::env::var("PYLON_REDIS_SHARDED_PUBSUB") {
            c.redis_sharded_pubsub = v == "1" || v.eq_ignore_ascii_case("true");
        }
        if let Ok(v) = std::env::var("PYLON_CLUSTER_ENVELOPE_COMPAT") {
            c.cluster_envelope_compat =
                v != "0" && v.to_lowercase() != "off" && v.to_lowercase() != "false";
        }
        try_env_parse("PYLON_WORKERS", &mut c.workers)?;
        try_env_parse("PYLON_MEMORY_BUDGET_BYTES", &mut c.memory_budget_bytes)?;
        try_env_parse(
            "PYLON_MEMORY_BUDGET_FRACTION",
            &mut c.memory_budget_fraction,
        )?;
        try_env_parse(
            "PYLON_EXPECTED_CONNS_PER_WORKER",
            &mut c.expected_conns_per_worker,
        )?;
        try_env_parse(
            "PYLON_PERCONN_QUEUE_MIN_BYTES",
            &mut c.perconn_queue_min_bytes,
        )?;
        try_env_parse(
            "PYLON_PERCONN_QUEUE_MAX_BYTES",
            &mut c.perconn_queue_max_bytes,
        )?;
        try_env_parse("PYLON_BROADCAST_HANDOFF_CAP", &mut c.broadcast_handoff_cap)?;
        try_env_parse("PYLON_CODEL_TARGET_MS", &mut c.codel_target_ms)?;
        try_env_parse("PYLON_CODEL_INTERVAL_MS", &mut c.codel_interval_ms)?;
        if let Ok(v) = std::env::var("PYLON_PSI_BACKSTOP") {
            c.psi_backstop = Some(v == "1" || v.eq_ignore_ascii_case("true"));
        }
        try_env_parse("PYLON_PSI_THRESHOLD", &mut c.psi_threshold)?;
        try_env_parse("PYLON_SHUTDOWN_GRACE_MS", &mut c.shutdown_grace_ms)?;
        try_env_parse("PYLON_SHUTDOWN_PREDRAIN_MS", &mut c.shutdown_predrain_ms)?;
        if let Ok(v) = std::env::var("PYLON_TLS_CERT") {
            if !v.is_empty() {
                c.tls_cert_path = Some(v);
            }
        }
        if let Ok(v) = std::env::var("PYLON_TLS_KEY") {
            if !v.is_empty() {
                c.tls_key_path = Some(v);
            }
        }
        if let Ok(v) = std::env::var("PYLON_TLS_CA") {
            if !v.is_empty() {
                c.tls_ca_path = Some(v);
            }
        }
        try_env_parse("PYLON_MAX_CONNECTIONS", &mut c.max_connections)?;
        try_env_parse(
            "PYLON_EXPECTED_PER_CONN_BYTES",
            &mut c.expected_per_conn_bytes,
        )?;
        let mut mailbox_capacity = c.mailbox_capacity;
        try_env_parse("PYLON_MAILBOX_CAPACITY", &mut mailbox_capacity)?;
        if mailbox_capacity > 0 {
            c.mailbox_capacity = mailbox_capacity;
        }
        let burst_was_set = std::env::var("PYLON_MAX_FRAMES_BURST").is_ok();
        if !burst_was_set && c.max_subscriptions_per_connection > 0 {
            let subscribe_storm =
                u32::try_from(c.max_subscriptions_per_connection.saturating_add(50))
                    .unwrap_or(u32::MAX);
            c.max_frames_burst = c.max_frames_burst.max(subscribe_storm);
        }
        if burst_was_set
            && c.max_frames_burst > 0
            && c.max_subscriptions_per_connection > 0
            && u64::from(c.max_frames_burst) < c.max_subscriptions_per_connection as u64
        {
            return Err(format!(
                "invalid PYLON_MAX_FRAMES_BURST={}: below PYLON_MAX_SUBSCRIPTIONS_PER_CONNECTION={}, \
                 so a client subscribing to its full channel allowance would be closed with 4100",
                c.max_frames_burst, c.max_subscriptions_per_connection
            ));
        }
        if c.max_backend_events_per_second > 0
            && u64::from(c.max_backend_events_per_second) < c.max_batch_events as u64
        {
            return Err(format!(
                "invalid PYLON_MAX_BACKEND_EVENTS_PER_SECOND={}: below PYLON_MAX_BATCH_EVENTS={}, \
                 so a full batch costs more than the cap ever holds and every \
                 `POST /batch_events` is answered 429 with a `Retry-After` that can never succeed",
                c.max_backend_events_per_second, c.max_batch_events
            ));
        }
        Ok(c)
    }

    pub fn from_env() -> Self {
        match Self::try_from_env() {
            Ok(c) => c,
            Err(msg) => {
                if tracing::dispatcher::has_been_set() {
                    tracing::error!("{msg}");
                } else {
                    eprintln!("{msg}");
                }
                std::process::exit(1);
            }
        }
    }

    pub fn codel_params(&self) -> crate::transport::conn::CodelParams {
        crate::transport::conn::CodelParams {
            target_ns: self.codel_target_ms.saturating_mul(1_000_000),
            interval_ns: self.codel_interval_ms.max(1).saturating_mul(1_000_000),
        }
    }

    pub fn resolved_memory_budget(&self, effective_mem: u64) -> u64 {
        if self.memory_budget_bytes != 0 {
            self.memory_budget_bytes
        } else if self.memory_budget_fraction > 0.0 {
            ((effective_mem as f64) * self.memory_budget_fraction) as u64
        } else {
            crate::server::resources::memory_budget(effective_mem)
        }
    }

    pub fn worker_count(&self) -> usize {
        if self.workers == 0 {
            std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(1)
        } else {
            self.workers
        }
    }

    pub fn resolved_max_connections(&self, budget: u64) -> usize {
        if self.max_connections != 0 {
            self.max_connections
        } else if budget != 0 && self.expected_per_conn_bytes != 0 {
            (budget / self.expected_per_conn_bytes as u64) as usize
        } else {
            0
        }
    }

    pub fn limits(&self) -> Limits {
        Limits {
            max_presence_members: self.max_presence_members,
            max_event_payload_bytes: self.max_event_payload_bytes,
            max_watchlist_size: self.max_watchlist_size,
            max_channel_name_length: self.max_channel_name_length,
            max_event_name_length: self.max_event_name_length,
            max_client_events_per_second: self.max_client_events_per_second,
            max_presence_user_id_length: self.max_presence_user_id_length,
            max_presence_user_info_bytes: self.max_presence_user_info_bytes,
            max_subscriptions_per_connection: self.max_subscriptions_per_connection,
        }
    }
}

impl std::fmt::Debug for ServerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerConfig")
            .field("bind", &self.bind)
            .field("port", &self.port)
            .field("adapter", &self.adapter)
            .field("app_manager", &self.app_manager)
            .field("redis_url", &redact_url_credentials(&self.redis_url))
            .field(
                "app_dsn",
                &self.app_dsn.as_deref().map(redact_url_credentials),
            )
            .field(
                "app_cache_redis_url",
                &self
                    .app_cache_redis_url
                    .as_deref()
                    .map(redact_url_credentials),
            )
            .field(
                "app_admin_token",
                &self.app_admin_token.as_ref().map(|_| "[REDACTED]"),
            )
            .field(
                "metrics_token",
                &self.metrics_token.as_ref().map(|_| "[REDACTED]"),
            )
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
#[path = "config_tests.rs"]
mod tests;
