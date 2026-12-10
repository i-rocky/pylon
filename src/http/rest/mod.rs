pub mod admin;
pub mod auth;
pub mod channels;
pub mod events;
pub mod health;
pub mod metrics;
pub mod ratelimit;
pub mod users;

use crate::http::error::RestError;
use crate::server::router::AppState;
use axum::extract::rejection::QueryRejection;
use axum::extract::{DefaultBodyLimit, Query};
use axum::routing::{get, post};
use axum::Router;
use std::collections::HashMap;

pub(crate) fn bearer_token(headers: &axum::http::HeaderMap) -> &str {
    headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| {
            let (scheme, token) = v.split_once(' ')?;
            scheme.eq_ignore_ascii_case("Bearer").then_some(token)
        })
        .unwrap_or("")
}

pub(crate) fn token_matches(expected: &str, presented: &str) -> bool {
    !expected.is_empty() && crate::auth::signature::constant_time_eq(presented, expected)
}

pub(crate) fn query_params(
    q: Result<Query<Vec<(String, String)>>, QueryRejection>,
) -> Result<HashMap<String, String>, RestError> {
    let pairs = q
        .map(|Query(p)| p)
        .map_err(|e| RestError::from_rejection(e.status(), e.body_text()))?;
    let mut map = HashMap::with_capacity(pairs.len());
    for (k, v) in pairs {
        if map.insert(k, v).is_some() {
            return Err(RestError::bad_request("duplicate query parameter"));
        }
    }
    Ok(map)
}

pub fn merge(router: Router<AppState>, body_limit: usize, state: AppState) -> Router<AppState> {
    let rest = Router::new()
        .route("/apps/{app_id}/events", post(events::post_events))
        .route("/apps/{app_id}/batch_events", post(events::post_batch))
        .route("/apps/{app_id}/channels", get(channels::get_channels))
        .route(
            "/apps/{app_id}/channels/{channel_name}",
            get(channels::get_channel),
        )
        .route(
            "/apps/{app_id}/channels/{channel_name}/users",
            get(users::get_users),
        )
        .route(
            "/apps/{app_id}/users/{user_id}/terminate_connections",
            post(users::terminate_user_connections),
        )
        .layer(DefaultBodyLimit::max(body_limit))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            ratelimit::node_rate_limit,
        ));
    let probes = Router::new()
        .route("/metrics", get(metrics::get_metrics))
        .route("/health", get(health::get_health))
        .route("/healthz", get(health::get_health))
        .route("/ready", get(health::get_ready))
        .route("/readyz", get(health::get_ready));
    let admin = Router::new()
        .route(
            "/admin/apps/{app_id}/invalidate",
            post(admin::post_invalidate),
        )
        .layer(DefaultBodyLimit::max(4 * 1024))
        .layer(axum::middleware::from_fn_with_state(
            state,
            ratelimit::node_rate_limit,
        ));
    router.merge(rest).merge(probes).merge(admin)
}
