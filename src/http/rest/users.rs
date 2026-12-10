use crate::channel::kind::AuthKind;
use crate::channel::kind::ChannelInfo;
use crate::http::error::RestError;
use crate::http::rest::auth::authenticate;
use crate::http::rest::query_params;
use crate::http::rest::ratelimit::RateDecision;
use crate::server::router::AppState;
use axum::body::Bytes;
use axum::extract::rejection::{BytesRejection, QueryRejection};
use axum::extract::{OriginalUri, Path, Query, State};
use axum::Json;
use serde_json::{json, Value};

pub async fn get_users(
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
    if ChannelInfo::of(&channel).auth != AuthKind::Presence {
        return Err(RestError::bad_request(
            "Only presence channels allow this functionality",
        ));
    }
    let users: Vec<Value> = state
        .adapter
        .presence_members(&app.id, &channel)
        .await
        .into_iter()
        .map(|m| json!({ "id": m.user_id }))
        .collect();
    Ok(Json(json!({ "users": users })))
}

pub async fn terminate_user_connections(
    State(state): State<AppState>,
    Path((app_id, user_id)): Path<(String, String)>,
    OriginalUri(uri): OriginalUri,
    query: Result<Query<Vec<(String, String)>>, QueryRejection>,
    body: Result<Bytes, BytesRejection>,
) -> Result<Json<Value>, RestError> {
    let body = body.map_err(|e| RestError::from_rejection(e.status(), e.body_text()))?;
    let params = query_params(query)?;
    let app = authenticate(&state, &app_id, "POST", uri.path(), &params, &body).await?;
    if let RateDecision::Limited(rate) = state.rest_limits.check_app_events(&app, 1) {
        return Err(RestError::too_many_requests("Rate limit exceeded", rate));
    }
    state.adapter.terminate_user(&app.id, &user_id).await;
    Ok(Json(json!({})))
}
