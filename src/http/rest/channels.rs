use crate::channel::kind::{AuthKind, ChannelInfo};
use crate::http::error::RestError;
use crate::http::rest::auth::authenticate;
use crate::http::rest::query_params;
use crate::http::rest::ratelimit::RateDecision;
use crate::server::router::AppState;
use axum::extract::rejection::QueryRejection;
use axum::extract::{OriginalUri, Path, Query, State};
use axum::Json;
use serde_json::{json, Map, Value};
use std::collections::HashMap;

fn wants(params: &HashMap<String, String>, attr: &str) -> bool {
    params
        .get("info")
        .is_some_and(|s| s.split(',').any(|a| a.trim() == attr))
}

pub async fn get_channels(
    State(state): State<AppState>,
    Path(app_id): Path<String>,
    OriginalUri(uri): OriginalUri,
    query: Result<Query<Vec<(String, String)>>, QueryRejection>,
) -> Result<Json<Value>, RestError> {
    let params = query_params(query)?;
    let app = authenticate(&state, &app_id, "GET", uri.path(), &params, &[]).await?;
    if let RateDecision::Limited(rate) = state.rest_limits.check_app_reads(&app) {
        return Err(RestError::too_many_requests("Rate limit exceeded", rate));
    }
    let prefix = params.get("filter_by_prefix").map(String::as_str);
    let want_user_count = wants(&params, "user_count");
    let want_subscription_count = wants(&params, "subscription_count");
    if want_user_count && !prefix.is_some_and(|p| p.starts_with("presence-")) {
        return Err(RestError::bad_request(
            "user_count is only allowed when filtering by presence channels",
        ));
    }
    if wants(&params, "cache") {
        return Err(RestError::bad_request(
            "cache is not available when listing channels",
        ));
    }
    let summaries = state.adapter.channels(&app.id, prefix).await;
    let mut chans = Map::new();
    for s in summaries {
        let mut attrs = Map::new();
        if want_user_count {
            if let Some(uc) = s.user_count {
                attrs.insert("user_count".into(), uc.into());
            }
        }
        if want_subscription_count && app.subscription_count_enabled {
            attrs.insert("subscription_count".into(), s.subscription_count.into());
        }
        chans.insert(s.name, Value::Object(attrs));
    }
    Ok(Json(json!({ "channels": chans })))
}

pub async fn get_channel(
    State(state): State<AppState>,
    Path((app_id, channel)): Path<(String, String)>,
    OriginalUri(uri): OriginalUri,
    query: Result<Query<Vec<(String, String)>>, QueryRejection>,
) -> Result<Json<Value>, RestError> {
    let params = query_params(query)?;
    let app = authenticate(&state, &app_id, "GET", uri.path(), &params, &[]).await?;
    if let RateDecision::Limited(rate) = state.rest_limits.check_app_reads(&app) {
        return Err(RestError::too_many_requests("Rate limit exceeded", rate));
    }
    let info = ChannelInfo::of(&channel);
    if wants(&params, "user_count") && info.auth != AuthKind::Presence {
        return Err(RestError::bad_request(
            "user_count is only available for presence channels",
        ));
    }
    if wants(&params, "subscription_count") && info.auth == AuthKind::Presence {
        return Err(RestError::bad_request(
            "subscription_count is not available for presence channels",
        ));
    }
    if wants(&params, "cache") && !info.cache {
        return Err(RestError::bad_request(
            "cache is only available for cache channels",
        ));
    }
    let s = state.adapter.channel(&app.id, &channel).await;
    let mut out = Map::new();
    out.insert("occupied".into(), Value::Bool(s.occupied));
    if wants(&params, "subscription_count") && app.subscription_count_enabled {
        out.insert("subscription_count".into(), s.subscription_count.into());
    }
    if wants(&params, "user_count") {
        if let Some(uc) = s.user_count {
            out.insert("user_count".into(), uc.into());
        }
    }
    if wants(&params, "cache") {
        let cached = state.adapter.cache_get(&app.id, &channel).await;
        let v = match cached {
            Some(e) => json!({ "data": e.data, "ttl": state.config.cache_ttl_secs }),
            None => Value::Null,
        };
        out.insert("cache".into(), v);
    }
    Ok(Json(Value::Object(out)))
}
