use dashmap::DashMap;
use pylon::adapter::local::LocalAdapter;
use pylon::adapter::Adapter;
use pylon::app::static_file::StaticFileAppManager;
use pylon::app::AppManager;
use pylon::channel::registry::Registry;
use pylon::cluster::adapter::ClusterAdapter;
use pylon::server::config::AppManagerKind;
use pylon::server::config::ServerConfig;
use pylon::server::router::{build_router, AppState};
use pylon::server::shutdown::{shutdown_signal, supervise_fleet};
use pylon::webhook::dispatcher::SystemClock;
use pylon::webhook::transport::{HttpTransport, WebhookTransport};
use pylon::webhook::{OccupancySource, WebhookHandle};
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::Arc;
use std::time::Duration;

#[cfg(not(feature = "dhat-heap"))]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[cfg(feature = "dhat-heap")]
#[global_allocator]
static GLOBAL: dhat::Alloc = dhat::Alloc;

fn spawn_webhooks(
    config: &ServerConfig,
    apps: Arc<dyn AppManager>,
    vacated_grace_ms: u64,
    occupancy: Option<Arc<dyn OccupancySource>>,
) -> anyhow::Result<WebhookHandle> {
    let backoff_base_ms = config.webhook_backoff_base_ms;
    let backoff_cap_ms = config.webhook_backoff_cap_ms;
    let retry_budget_ms = config.webhook_retry_budget_ms;
    let timeout_ms = config.webhook_timeout_ms;
    let max_concurrency = config.webhook_max_concurrency;
    let allow_private_targets = config.webhook_allow_private_targets;
    Ok(pylon::webhook::spawn(
        apps,
        move |metrics| {
            HttpTransport::new(
                backoff_base_ms,
                backoff_cap_ms,
                retry_budget_ms,
                timeout_ms,
                max_concurrency,
                allow_private_targets,
                metrics,
            )
            .map(|t| Arc::new(t) as Arc<dyn WebhookTransport>)
        },
        Arc::new(SystemClock),
        config.webhook_batch_ms,
        config.webhook_max_concurrency.saturating_mul(100).max(1024),
        vacated_grace_ms,
        occupancy,
    )?)
}

fn version_text() -> String {
    format!("pylon {}\n", env!("CARGO_PKG_VERSION"))
}

fn help_text() -> String {
    format!(
        concat!(
            "pylon {} — Pusher-compatible WebSocket server\n",
            "\n",
            "Usage: pylon [OPTIONS]\n",
            "\n",
            "Options:\n",
            "  -V, --version  Print version information and exit\n",
            "  -h, --help     Print this help message and exit\n",
            "\n",
            "All server configuration is read from PYLON_* environment variables\n",
            "(PYLON_ADAPTER, PYLON_APPS_PATH, PYLON_REDIS_URL, ...).\n",
            "Documentation: https://i-rocky.github.io/pylon/\n"
        ),
        env!("CARGO_PKG_VERSION")
    )
}

fn unknown_arg_text(arg: &str) -> String {
    format!("pylon: unexpected argument '{arg}'\nTry 'pylon --help' for more information.\n")
}

fn handle_cli_args<I>(args: I) -> Option<i32>
where
    I: IntoIterator,
    I::Item: AsRef<str>,
{
    let first = args.into_iter().next()?;
    match first.as_ref() {
        "--version" | "-V" => {
            print!("{}", version_text());
            Some(0)
        }
        "--help" | "-h" => {
            print!("{}", help_text());
            Some(0)
        }
        other => {
            eprint!("{}", unknown_arg_text(other));
            Some(1)
        }
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    if let Some(code) = handle_cli_args(std::env::args().skip(1)) {
        use std::io::Write as _;
        let _ = std::io::stdout().flush();
        std::process::exit(code);
    }
    #[cfg(feature = "dhat-heap")]
    let _dhat = dhat::Profiler::new_heap();
    pylon::init_tracing();
    pylon::transport::tls::install_crypto_provider();
    let config = ServerConfig::from_env();
    tracing::info!(
        predrain_ms = config.shutdown_predrain_ms,
        grace_ms = config.shutdown_grace_ms,
        "graceful shutdown timings"
    );
    let apps: Arc<dyn AppManager> = match config.app_manager {
        AppManagerKind::StaticFile => Arc::new(StaticFileAppManager::from_file(&config.apps_path)?),
        AppManagerKind::Sqlite | AppManagerKind::Mysql | AppManagerKind::Postgres => {
            let dsn = config.app_dsn.clone().ok_or_else(|| {
                anyhow::anyhow!("PYLON_APP_MANAGER=sqlite|mysql|postgres requires PYLON_APP_DSN")
            })?;
            Arc::new(pylon::app::sql::SqlAppManager::connect(&dsn).await?)
        }
        AppManagerKind::Mongo => {
            let dsn = config.app_dsn.clone().ok_or_else(|| {
                anyhow::anyhow!(
                    "PYLON_APP_MANAGER=mongo requires PYLON_APP_DSN (mongodb://host/db)"
                )
            })?;
            Arc::new(pylon::app::mongo::MongoAppManager::connect(&dsn).await?)
        }
    };
    let (apps, caching_for_purge, uncached_driver) =
        if config.app_cache && config.app_manager != AppManagerKind::StaticFile {
            use pylon::app::cache::{CacheConfig, CachingAppManager};
            let l2 = match &config.app_cache_redis_url {
                Some(url) => Some(Arc::new(
                    pylon::app::l2::RedisAppCache::connect_with_prefix(
                        url,
                        &config.redis_prefix,
                        4,
                        config.app_cache_ttl,
                    )
                    .await?,
                )),
                None => None,
            };
            let cfg = CacheConfig {
                max_capacity: config.app_cache_max,
                ttl_secs: config.app_cache_ttl,
                neg_max: config.app_cache_neg_max,
                neg_ttl_secs: config.app_cache_neg_ttl,
            };
            let uncached_driver: Arc<dyn AppManager> = apps.clone();
            let caching = Arc::new(CachingAppManager::new(apps, cfg, l2));
            let apps_erased: Arc<dyn AppManager> = caching.clone();
            (apps_erased, Some(caching), Some(uncached_driver))
        } else {
            (apps, None, None)
        };

    if config.adapter == "redis" {
        return run_redis_percore(config, apps, caching_for_purge, uncached_driver).await;
    }

    let app_registry: Arc<pylon::adapter::app_registry::AppRegistry> =
        Arc::new(pylon::adapter::app_registry::AppRegistry::new());

    let local = Arc::new(LocalAdapter::new(
        Arc::new(Registry::new()),
        app_registry.clone(),
    ));
    let adapter: Arc<dyn Adapter> = local.clone();

    let local_occupancy: Option<Arc<dyn OccupancySource>> =
        Some(Arc::new(pylon::webhook::AdapterOccupancy(adapter.clone())));
    let webhooks = spawn_webhooks(
        &config,
        apps.clone(),
        config.webhook_vacated_grace_ms,
        local_occupancy,
    )?;

    let conn_counts: Arc<DashMap<String, Arc<AtomicUsize>>> = Arc::new(Default::default());
    let node_conns: Arc<AtomicUsize> = Arc::new(AtomicUsize::new(0));

    let invalidator = match (&caching_for_purge, &config.app_cache_redis_url) {
        (Some(cache), Some(url)) => {
            let purger = Arc::new(pylon::app::purger::AppPurger::new(
                adapter.clone(),
                conn_counts.clone(),
                cache.clone(),
            ));
            Some(
                pylon::app::invalidation::AppInvalidator::spawn_with_prefix(
                    url,
                    &config.redis_prefix,
                    purger,
                )
                .await?,
            )
        }
        _ => None,
    };

    if let (Some(cache), Some(driver)) = (&caching_for_purge, &uncached_driver) {
        if config.app_sweep_interval_secs > 0 {
            let purger = Arc::new(pylon::app::purger::AppPurger::new(
                adapter.clone(),
                conn_counts.clone(),
                cache.clone(),
            ));
            pylon::app::purger::spawn_sweep(
                config.app_sweep_interval_secs,
                app_registry.clone(),
                driver.clone(),
                cache.clone(),
                purger,
            );
        }
    }

    let (rest_tx, rest_rx) = tokio::sync::mpsc::unbounded_channel::<pylon::transport::RestConn>();
    let draining = Arc::new(AtomicBool::new(false));
    let draining_for_shutdown = draining.clone();
    let app_store_up = Arc::new(AtomicBool::new(true));
    pylon::app::probe::spawn_probe(
        apps.clone(),
        app_store_up.clone(),
        config.app_store_probe_interval_secs,
        config.app_store_probe_timeout_ms,
    );
    let rest_state = AppState {
        config: config.clone(),
        apps: apps.clone(),
        adapter: adapter.clone(),
        conn_counts: conn_counts.clone(),
        webhooks: webhooks.clone(),
        saturated: Some(local.saturation_flag()),
        draining,
        app_store_up,
        cluster_metrics: None,
        invalidator: invalidator.clone(),
        rest_limits: Arc::new(pylon::http::rest::ratelimit::RestRateLimits::new(&config)),
    };
    let rest_router = build_router(rest_state);
    tokio::spawn(pylon::transport::rest::serve(rest_rx, rest_router));

    let local_for_sink = Some(local.clone());

    let tls = pylon::transport::tls::resolve_tls(
        &config.tls_cert_path,
        &config.tls_key_path,
        &config.tls_ca_path,
    )
    .map_err(|e| anyhow::anyhow!("{e}"))?;

    if tls.is_some() {
        tracing::info!(cert = ?config.tls_cert_path, "TLS enabled");
    } else {
        tracing::info!("TLS disabled (plain mode)");
    }

    let shutdown = Arc::new(AtomicBool::new(false));
    let worker_shutdown = shutdown.clone();
    let worker_config = config.clone();
    let worker_runtime = tokio::runtime::Handle::current();
    let worker = tokio::task::spawn_blocking(move || {
        pylon::transport::run_percore(
            worker_config,
            apps,
            adapter,
            conn_counts,
            app_registry,
            node_conns,
            webhooks,
            Some(rest_tx),
            worker_shutdown,
            local_for_sink,
            false,
            None,
            tls,
            worker_runtime,
        )
    });

    supervise_fleet(
        worker,
        shutdown_signal(),
        &draining_for_shutdown,
        &shutdown,
        Duration::from_millis(config.shutdown_predrain_ms),
    )
    .await
}

async fn run_redis_percore(
    config: ServerConfig,
    apps: Arc<dyn AppManager>,
    caching_for_purge: Option<Arc<pylon::app::cache::CachingAppManager>>,
    uncached_driver: Option<Arc<dyn AppManager>>,
) -> anyhow::Result<()> {
    let app_registry: Arc<pylon::adapter::app_registry::AppRegistry> =
        Arc::new(pylon::adapter::app_registry::AppRegistry::new());

    let local = Arc::new(LocalAdapter::new(
        Arc::new(Registry::new()),
        app_registry.clone(),
    ));

    let conn_counts: Arc<DashMap<String, Arc<AtomicUsize>>> = Arc::new(Default::default());

    let bridge =
        pylon::cluster::bridge::start(&config, local.clone(), apps.clone(), conn_counts.clone())?;

    let adapter: Arc<dyn Adapter> = bridge.adapter();

    let occupancy: Option<Arc<dyn OccupancySource>> =
        Some(Arc::new(pylon::webhook::AdapterOccupancy(adapter.clone())));
    let webhooks = spawn_webhooks(
        &config,
        apps.clone(),
        config.webhook_vacated_grace_ms,
        occupancy,
    )?;

    bridge.attach_webhooks(webhooks.clone());

    let node_conns: Arc<AtomicUsize> = Arc::new(AtomicUsize::new(0));

    let invalidator = match (&caching_for_purge, &config.app_cache_redis_url) {
        (Some(cache), Some(url)) => {
            let purger = Arc::new(pylon::app::purger::AppPurger::new(
                adapter.clone(),
                conn_counts.clone(),
                cache.clone(),
            ));
            Some(
                pylon::app::invalidation::AppInvalidator::spawn_with_prefix(
                    url,
                    &config.redis_prefix,
                    purger,
                )
                .await?,
            )
        }
        _ => None,
    };

    if let (Some(cache), Some(driver)) = (&caching_for_purge, &uncached_driver) {
        if config.app_sweep_interval_secs > 0 {
            let purger = Arc::new(pylon::app::purger::AppPurger::new(
                adapter.clone(),
                conn_counts.clone(),
                cache.clone(),
            ));
            pylon::app::purger::spawn_sweep(
                config.app_sweep_interval_secs,
                app_registry.clone(),
                driver.clone(),
                cache.clone(),
                purger,
            );
        }
    }

    let (rest_tx, rest_rx) = tokio::sync::mpsc::unbounded_channel::<pylon::transport::RestConn>();
    let draining = Arc::new(AtomicBool::new(false));
    let draining_for_shutdown = draining.clone();
    let app_store_up = Arc::new(AtomicBool::new(true));
    pylon::app::probe::spawn_probe(
        apps.clone(),
        app_store_up.clone(),
        config.app_store_probe_interval_secs,
        config.app_store_probe_timeout_ms,
    );
    let rest_state = AppState {
        config: config.clone(),
        apps: apps.clone(),
        adapter: adapter.clone(),
        conn_counts: conn_counts.clone(),
        webhooks: webhooks.clone(),
        saturated: Some(local.saturation_flag()),
        draining,
        app_store_up,
        cluster_metrics: Some(bridge.metrics()),
        invalidator,
        rest_limits: Arc::new(pylon::http::rest::ratelimit::RestRateLimits::new(&config)),
    };
    tokio::spawn(pylon::transport::rest::serve(
        rest_rx,
        build_router(rest_state),
    ));

    let worker_adapter: Arc<dyn Adapter> =
        Arc::new(ClusterAdapter::new(local.clone(), bridge.handle()));

    let tls = pylon::transport::tls::resolve_tls(
        &config.tls_cert_path,
        &config.tls_key_path,
        &config.tls_ca_path,
    )
    .map_err(|e| anyhow::anyhow!("{e}"))?;

    if tls.is_some() {
        tracing::info!(cert = ?config.tls_cert_path, "TLS enabled (redis/cluster mode)");
    } else {
        tracing::info!("TLS disabled (plain mode, redis/cluster)");
    }

    let shutdown = Arc::new(AtomicBool::new(false));
    let worker_shutdown = shutdown.clone();
    let worker_config = config.clone();
    let worker_local = local.clone();
    let worker_cluster = bridge.handle();
    let worker_runtime = tokio::runtime::Handle::current();
    let worker = tokio::task::spawn_blocking(move || {
        pylon::transport::run_percore(
            worker_config,
            apps,
            worker_adapter,
            conn_counts,
            app_registry,
            node_conns,
            webhooks,
            Some(rest_tx),
            worker_shutdown,
            Some(worker_local),
            true,
            Some(worker_cluster),
            tls,
            worker_runtime,
        )
    });

    let outcome = supervise_fleet(
        worker,
        shutdown_signal(),
        &draining_for_shutdown,
        &shutdown,
        Duration::from_millis(config.shutdown_predrain_ms),
    )
    .await;
    drop(bridge);
    outcome
}

#[cfg(test)]
mod cli_tests {
    use super::*;

    #[test]
    fn no_args_returns_none_so_the_server_runs() {
        assert_eq!(handle_cli_args(Vec::<&str>::new()), None);
    }

    #[test]
    fn version_flags_print_the_version_and_exit_zero() {
        assert_eq!(handle_cli_args(vec!["--version"]), Some(0));
        assert_eq!(handle_cli_args(vec!["-V"]), Some(0));
        assert_eq!(
            version_text(),
            format!("pylon {}\n", env!("CARGO_PKG_VERSION"))
        );
    }

    #[test]
    fn help_flags_print_usage_and_exit_zero() {
        assert_eq!(handle_cli_args(vec!["--help"]), Some(0));
        assert_eq!(handle_cli_args(vec!["-h"]), Some(0));
        let help = help_text();
        assert!(help.contains("Usage: pylon"), "usage line missing: {help}");
        assert!(help.contains("-V, --version"), "--version missing: {help}");
        assert!(help.contains("-h, --help"), "--help missing: {help}");
        assert!(help.contains("PYLON_"), "env-var pointer missing: {help}");
        assert!(
            help.contains("https://i-rocky.github.io/pylon/"),
            "docs URL missing: {help}"
        );
    }

    #[test]
    fn unknown_argument_exits_one_with_a_hint() {
        assert_eq!(handle_cli_args(vec!["--bogus"]), Some(1));
        assert_eq!(handle_cli_args(vec!["positional"]), Some(1));
        let msg = unknown_arg_text("--bogus");
        assert!(msg.contains("'--bogus'"), "must name the argument: {msg}");
        assert!(msg.contains("--help"), "must hint at --help: {msg}");
    }
}
