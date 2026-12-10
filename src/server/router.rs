use crate::adapter::Adapter;
use crate::app::AppManager;
use crate::cluster::bridge::ClusterMetrics;
use crate::server::config::ServerConfig;
use crate::webhook::WebhookHandle;
use axum::routing::get;
use axum::Router;
use dashmap::DashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::Arc;

#[derive(Clone)]
pub struct AppState {
    pub config: ServerConfig,
    pub apps: Arc<dyn AppManager>,
    pub adapter: Arc<dyn Adapter>,
    pub conn_counts: Arc<DashMap<String, Arc<AtomicUsize>>>,
    pub webhooks: WebhookHandle,
    pub saturated: Option<crate::transport::fanout::SaturationFlag>,
    pub draining: Arc<AtomicBool>,
    pub app_store_up: Arc<AtomicBool>,
    pub cluster_metrics: Option<Arc<ClusterMetrics>>,
    pub invalidator: Option<Arc<crate::app::invalidation::AppInvalidator>>,
    pub rest_limits: Arc<crate::http::rest::ratelimit::RestRateLimits>,
}

impl AppState {
    pub fn is_saturated(&self) -> bool {
        self.saturated.as_ref().is_some_and(|s| s.is_saturated())
    }
}

async fn not_found_fallback() -> crate::http::error::RestError {
    crate::http::error::RestError::not_found("Not found")
}

async fn method_not_allowed_fallback() -> crate::http::error::RestError {
    crate::http::error::RestError::method_not_allowed("Method not allowed")
}

pub fn build_router(state: AppState) -> Router {
    let body_limit = state
        .config
        .max_batch_events
        .saturating_mul(state.config.max_event_payload_bytes)
        .saturating_add(64 * 1024);
    let router = Router::new().route("/", get(crate::http::root));
    crate::http::rest::merge(router, body_limit, state.clone())
        .fallback(not_found_fallback)
        .method_not_allowed_fallback(method_not_allowed_fallback)
        .with_state(state)
}
