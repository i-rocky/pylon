use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};

#[derive(Debug, Clone)]
pub struct RestError {
    pub status: StatusCode,
    pub message: String,
    pub rate: Option<crate::http::rest::ratelimit::RateHeaders>,
}

pub fn error_body(message: &str, status: u16) -> String {
    serde_json::json!({ "error": message, "status": status }).to_string()
}

impl RestError {
    pub fn not_found(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            message: message.into(),
            rate: None,
        }
    }
    pub fn method_not_allowed(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::METHOD_NOT_ALLOWED,
            message: message.into(),
            rate: None,
        }
    }
    pub fn bad_request(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            message: message.into(),
            rate: None,
        }
    }
    pub fn unauthorized(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::UNAUTHORIZED,
            message: message.into(),
            rate: None,
        }
    }
    pub fn forbidden(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::FORBIDDEN,
            message: message.into(),
            rate: None,
        }
    }
    pub fn payload_too_large(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::PAYLOAD_TOO_LARGE,
            message: message.into(),
            rate: None,
        }
    }
    pub fn service_unavailable(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            message: message.into(),
            rate: None,
        }
    }

    pub fn from_rejection(status: StatusCode, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
            rate: None,
        }
    }

    pub fn too_many_requests(
        message: impl Into<String>,
        rate: crate::http::rest::ratelimit::RateHeaders,
    ) -> Self {
        Self {
            status: StatusCode::TOO_MANY_REQUESTS,
            message: message.into(),
            rate: Some(rate),
        }
    }
}

impl IntoResponse for RestError {
    fn into_response(self) -> Response {
        let body = error_body(&self.message, self.status.as_u16());
        let mut headers = HeaderMap::new();
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        if self.status == StatusCode::SERVICE_UNAVAILABLE {
            headers.insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
        }
        if let Some(rate) = self.rate {
            if let Ok(v) = HeaderValue::from_str(&rate.retry_after_secs.to_string()) {
                headers.insert(header::RETRY_AFTER, v);
            }
            if let Ok(v) = HeaderValue::from_str(&rate.limit.to_string()) {
                headers.insert("x-ratelimit-limit", v);
            }
            if let Ok(v) = HeaderValue::from_str(&rate.remaining.to_string()) {
                headers.insert("x-ratelimit-remaining", v);
            }
        }
        (self.status, headers, body).into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    /// Render an error and return `(status, content-type, retry-after, body)`.
    async fn render(err: RestError) -> (StatusCode, String, Option<String>, String) {
        let resp = err.into_response();
        let status = resp.status();
        let ct = resp
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_string();
        let ra = resp
            .headers()
            .get(header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, ct, ra, String::from_utf8(body.to_vec()).unwrap())
    }

    /// Every status class must render the JSON shape with the right content-type.
    #[tokio::test]
    async fn renders_json_body_for_every_status_class() {
        for (err, code) in [
            (RestError::bad_request("bad"), 400),
            (RestError::unauthorized("no"), 401),
            (RestError::forbidden("app is disabled"), 403),
            (RestError::not_found("gone"), 404),
            (RestError::method_not_allowed("no"), 405),
            (RestError::payload_too_large("big"), 413),
            (RestError::service_unavailable("busy"), 503),
        ] {
            let (status, ct, _ra, body) = render(err).await;
            assert_eq!(status.as_u16(), code);
            assert!(
                ct.starts_with("application/json"),
                "content-type must be application/json, got {ct}"
            );
            let v: Value = serde_json::from_str(&body).unwrap();
            assert_eq!(
                v["status"], code,
                "`status` field must mirror the HTTP status, got {v}"
            );
            assert!(
                v["error"].as_str().is_some_and(|e| !e.is_empty()),
                "`error` must be a non-empty string, got {v}"
            );
        }
    }

    /// The 503 (overload) response keeps its `Retry-After: 1` back-off header.
    #[tokio::test]
    async fn service_unavailable_keeps_retry_after() {
        let (status, _ct, ra, _body) =
            render(RestError::service_unavailable("Server overloaded")).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(ra.as_deref(), Some("1"));
    }

    /// Non-503 errors must NOT carry a Retry-After header.
    #[tokio::test]
    async fn bad_request_has_no_retry_after() {
        let (_status, _ct, ra, _body) = render(RestError::bad_request("x")).await;
        assert!(ra.is_none());
    }

    /// The message is JSON-escaped (quotes must not break the body).
    #[tokio::test]
    async fn message_is_json_escaped() {
        let body = error_body("quote \" and \\ slash", 400);
        let v: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["error"], "quote \" and \\ slash");
    }

    #[tokio::test]
    async fn too_many_requests_carries_the_rate_headers() {
        let err = RestError::too_many_requests(
            "Rate limit exceeded",
            crate::http::rest::ratelimit::RateHeaders {
                limit: 50,
                remaining: 0,
                retry_after_secs: 3,
            },
        );
        let resp = err.into_response();
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(resp.headers().get(header::RETRY_AFTER).unwrap(), "3");
        assert_eq!(resp.headers().get("x-ratelimit-limit").unwrap(), "50");
        assert_eq!(resp.headers().get("x-ratelimit-remaining").unwrap(), "0");
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let v: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(v["status"], 429);
    }

    #[test]
    fn maps_to_status() {
        assert_eq!(RestError::bad_request("x").status, StatusCode::BAD_REQUEST);
        assert_eq!(
            RestError::unauthorized("x").status,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(RestError::forbidden("x").status, StatusCode::FORBIDDEN);
        assert_eq!(
            RestError::payload_too_large("x").status,
            StatusCode::PAYLOAD_TOO_LARGE
        );
        assert_eq!(RestError::not_found("x").status, StatusCode::NOT_FOUND);
        assert_eq!(
            RestError::method_not_allowed("x").status,
            StatusCode::METHOD_NOT_ALLOWED
        );
        assert_eq!(
            RestError::service_unavailable("x").status,
            StatusCode::SERVICE_UNAVAILABLE
        );
    }
}
