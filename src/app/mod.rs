pub mod cache;
pub mod invalidation;
pub mod l2;
pub mod mongo;
pub mod probe;
pub mod purger;
pub mod sql;
pub mod static_file;

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;

pub const WEBHOOK_EVENT_TYPES: [&str; 7] = [
    "channel_occupied",
    "channel_vacated",
    "member_added",
    "member_removed",
    "client_event",
    "cache_miss",
    "subscription_count",
];

#[derive(Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct WebhookConfig {
    pub url: String,
    pub event_types: Vec<String>,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
}

impl std::fmt::Debug for WebhookConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let redacted_headers: BTreeMap<&str, &str> = self
            .headers
            .keys()
            .map(|k| (k.as_str(), "[REDACTED]"))
            .collect();
        f.debug_struct("WebhookConfig")
            .field("url", &self.url)
            .field("event_types", &self.event_types)
            .field("headers", &redacted_headers)
            .finish()
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct App {
    pub name: String,
    pub id: String,
    pub key: String,
    pub secret: String,
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    #[serde(default)]
    pub client_messages_enabled: bool,
    #[serde(default)]
    pub capacity: u32,
    #[serde(default)]
    pub max_backend_events_per_second: Option<u32>,
    #[serde(default)]
    pub max_read_requests_per_second: Option<u32>,
    #[serde(default)]
    pub subscription_count_enabled: bool,
    #[serde(default)]
    pub webhooks: Vec<WebhookConfig>,

    #[serde(skip)]
    pub has_channel_occupied_webhooks: bool,
    #[serde(skip)]
    pub has_channel_vacated_webhooks: bool,
    #[serde(skip)]
    pub has_member_added_webhooks: bool,
    #[serde(skip)]
    pub has_member_removed_webhooks: bool,
    #[serde(skip)]
    pub has_client_event_webhooks: bool,
    #[serde(skip)]
    pub has_cache_miss_webhooks: bool,
    #[serde(skip)]
    pub has_subscription_count_webhooks: bool,
}

fn default_enabled() -> bool {
    true
}

impl std::fmt::Debug for App {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("App")
            .field("name", &self.name)
            .field("id", &self.id)
            .field("key", &self.key)
            .field("secret", &"[REDACTED]")
            .field("enabled", &self.enabled)
            .field("client_messages_enabled", &self.client_messages_enabled)
            .field("capacity", &self.capacity)
            .field(
                "max_backend_events_per_second",
                &self.max_backend_events_per_second,
            )
            .field(
                "max_read_requests_per_second",
                &self.max_read_requests_per_second,
            )
            .field(
                "subscription_count_enabled",
                &self.subscription_count_enabled,
            )
            .field("webhooks", &self.webhooks)
            .finish()
    }
}

impl App {
    pub fn recompute_has_flags(&mut self) {
        let any = |name: &str| {
            self.webhooks
                .iter()
                .any(|w| w.event_types.iter().any(|t| t == name))
        };
        self.has_channel_occupied_webhooks = any("channel_occupied");
        self.has_channel_vacated_webhooks = any("channel_vacated");
        self.has_member_added_webhooks = any("member_added");
        self.has_member_removed_webhooks = any("member_removed");
        self.has_client_event_webhooks = any("client_event");
        self.has_cache_miss_webhooks = any("cache_miss");
        self.has_subscription_count_webhooks = any("subscription_count");
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.id.trim().is_empty() {
            return Err(format!("app '{}': id is empty", self.id));
        }
        if self.key.trim().is_empty() {
            return Err(format!("app '{}': key is empty", self.id));
        }
        if self.key.contains(':') {
            return Err(format!(
                "app '{}': key must not contain ':' — the channel-auth and \
                 pusher:signin tokens are '<key>:<signature>' and split at the \
                 first colon, so such a key fails every websocket auth",
                self.id
            ));
        }
        if self.secret.trim().is_empty() {
            return Err(format!("app '{}': secret is empty", self.id));
        }
        for (i, w) in self.webhooks.iter().enumerate() {
            if w.url.trim().is_empty() {
                return Err(format!("app '{}' webhook[{i}]: url is empty", self.id));
            }
            if w.event_types.is_empty() {
                return Err(format!(
                    "app '{}' webhook[{i}]: event_types must be non-empty",
                    self.id
                ));
            }
            for t in &w.event_types {
                if !WEBHOOK_EVENT_TYPES.contains(&t.as_str()) {
                    return Err(format!(
                        "app '{}' webhook[{i}]: unknown event_type '{t}'",
                        self.id
                    ));
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub enum AppLookupError {
    Backend(String),
    Decode(String),
}
impl std::fmt::Display for AppLookupError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AppLookupError::Backend(m) => write!(f, "app store backend error: {m}"),
            AppLookupError::Decode(m) => write!(f, "app row decode error: {m}"),
        }
    }
}
impl std::error::Error for AppLookupError {}

/// The outcome of an app lookup, distinguishing a DISABLED app (found in the
/// store, `enabled=false` — Pusher documents HTTP **403 Forbidden** for it on
/// REST and close code **4003 "Application disabled"** on WS) from a NOT-FOUND
/// id/key (**401**, indistinguishable from a signature failure for
/// anti-enumeration). REST auth maps the three states to 200/403/401; the WS
/// establish path maps them to connection / 4003 / 4001.
#[derive(Debug)]
pub enum AppLookup {
    Found(Arc<App>),
    Disabled,
    NotFound,
}

impl AppLookup {
    pub fn into_enabled(self) -> Option<Arc<App>> {
        match self {
            AppLookup::Found(app) => Some(app),
            AppLookup::Disabled | AppLookup::NotFound => None,
        }
    }
}

impl From<Option<Arc<App>>> for AppLookup {
    fn from(v: Option<Arc<App>>) -> Self {
        match v {
            Some(app) => AppLookup::Found(app),
            None => AppLookup::NotFound,
        }
    }
}

#[async_trait::async_trait]
pub trait AppManager: Send + Sync {
    async fn by_key(&self, key: &str) -> Result<AppLookup, AppLookupError>;
    async fn by_id(&self, id: &str) -> Result<AppLookup, AppLookupError>;

    fn by_key_cached(&self, _key: &str) -> Option<Result<AppLookup, AppLookupError>> {
        None
    }

    /// The full set of configured app ids, when — and only when — that set is
    /// known and bounded in memory. Returns `Some(ids)` for a static-file store,
    /// where every app was loaded at startup and the id list can never grow
    /// without a restart. Returns `None` (the default) for a dynamic store
    /// (SQL, Mongo, or a cache wrapping either): app ids there are unbounded and
    /// only known by querying the backend, so there is nothing to enumerate
    /// cheaply.
    ///
    /// Used by the `/metrics` handler to seed per-app gauges at 0 for configured
    /// apps with no live connections, so `pylon_connections{app="x"}` keeps
    /// reporting a series (rather than vanishing) once the app goes idle. Same
    /// "static answers synchronously, dynamic opts out" split as
    /// [`Self::by_key_cached`].
    fn known_app_ids(&self) -> Option<Vec<String>> {
        None
    }

    async fn probe(&self) -> Result<(), AppLookupError> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(json: serde_json::Value) -> App {
        let mut a = serde_json::from_value::<App>(json).unwrap();
        a.recompute_has_flags();
        a
    }

    /// The two lookup failures read differently in a log line: an operator
    /// seeing "backend error" reaches for the store's health, one seeing "row
    /// decode error" reaches for the row. Both must name the underlying cause.
    #[test]
    fn lookup_errors_render_their_kind_and_cause() {
        assert_eq!(
            AppLookupError::Backend("connection refused".into()).to_string(),
            "app store backend error: connection refused"
        );
        assert_eq!(
            AppLookupError::Decode("app 'x': secret is empty".into()).to_string(),
            "app row decode error: app 'x': secret is empty"
        );
    }

    #[test]
    fn app_without_webhooks_has_all_flags_false() {
        let a = parse(serde_json::json!({
            "name": "t", "id": "app", "key": "k", "secret": "s"
        }));
        assert!(a.webhooks.is_empty());
        assert!(!a.has_channel_occupied_webhooks);
        assert!(!a.has_client_event_webhooks);
        assert!(a.validate().is_ok());
    }

    #[test]
    fn empty_secret_fails_validation() {
        let a = parse(serde_json::json!({
            "name": "t", "id": "app", "key": "k", "secret": ""
        }));
        let err = a.validate().unwrap_err();
        assert!(err.contains("secret is empty"), "got: {err}");
    }

    #[test]
    fn whitespace_only_secret_fails_validation() {
        let a = parse(serde_json::json!({
            "name": "t", "id": "app", "key": "k", "secret": "   "
        }));
        let err = a.validate().unwrap_err();
        assert!(err.contains("secret is empty"), "got: {err}");
    }

    #[test]
    fn empty_key_fails_validation() {
        let a = parse(serde_json::json!({
            "name": "t", "id": "app", "key": "", "secret": "s"
        }));
        let err = a.validate().unwrap_err();
        assert!(err.contains("key is empty"), "got: {err}");
    }

    #[test]
    fn empty_id_fails_validation() {
        let a = parse(serde_json::json!({
            "name": "t", "id": "", "key": "k", "secret": "s"
        }));
        let err = a.validate().unwrap_err();
        assert!(err.contains("id is empty"), "got: {err}");
    }

    /// A `:` in the key would be swallowed by the `<key>:<signature>` split in
    /// `auth::channel::verify` and `auth::user::verify`, breaking every private
    /// and presence subscribe and every `pusher:signin` while REST — which reads
    /// `auth_key` as its own query parameter — kept working.
    #[test]
    fn key_containing_colon_fails_validation() {
        let a = parse(serde_json::json!({
            "name": "t", "id": "app", "key": "team:web", "secret": "s"
        }));
        let err = a.validate().unwrap_err();
        assert!(err.contains("must not contain ':'"), "got: {err}");
    }

    #[test]
    fn parses_webhooks_and_computes_has_flags() {
        let a = parse(serde_json::json!({
            "name": "t", "id": "app", "key": "k", "secret": "s",
            "webhooks": [
                { "url": "https://e.test/a", "event_types": ["channel_occupied","cache_miss"] },
                { "url": "https://e.test/b", "event_types": ["client_event"],
                  "headers": { "X-Custom": "v" } }
            ]
        }));
        assert_eq!(a.webhooks.len(), 2);
        assert_eq!(a.webhooks[1].headers["X-Custom"], "v");
        assert!(a.has_channel_occupied_webhooks);
        assert!(a.has_cache_miss_webhooks);
        assert!(a.has_client_event_webhooks);
        assert!(!a.has_channel_vacated_webhooks);
        assert!(!a.has_member_added_webhooks);
        assert!(a.validate().is_ok());
    }

    #[test]
    fn subscription_count_is_a_valid_event_type_and_sets_its_flag() {
        let a = parse(serde_json::json!({
            "name": "t", "id": "app", "key": "k", "secret": "s",
            "webhooks": [{ "url": "https://e.test", "event_types": ["subscription_count"] }]
        }));
        assert!(a.has_subscription_count_webhooks);
        assert!(!a.has_channel_occupied_webhooks);
        assert!(a.validate().is_ok());
    }

    #[test]
    fn unknown_event_type_fails_validation() {
        let a = parse(serde_json::json!({
            "name": "t", "id": "app", "key": "k", "secret": "s",
            "webhooks": [{ "url": "https://e.test", "event_types": ["bogus"] }]
        }));
        let err = a.validate().unwrap_err();
        assert!(err.contains("unknown event_type 'bogus'"), "got: {err}");
    }

    #[test]
    fn empty_event_types_fails_validation() {
        let a = parse(serde_json::json!({
            "name": "t", "id": "app", "key": "k", "secret": "s",
            "webhooks": [{ "url": "https://e.test", "event_types": [] }]
        }));
        assert!(a.validate().unwrap_err().contains("non-empty"));
    }

    #[test]
    fn empty_url_fails_validation() {
        let a = parse(serde_json::json!({
            "name": "t", "id": "app", "key": "k", "secret": "s",
            "webhooks": [{ "url": "", "event_types": ["cache_miss"] }]
        }));
        assert!(a.validate().unwrap_err().contains("url is empty"));
    }

    #[test]
    fn app_json_round_trips_and_recomputes_flags() {
        let mut a = parse(serde_json::json!({
            "name":"t","id":"app","key":"k","secret":"s","capacity":5,
            "client_messages_enabled": true, "enabled": true,
            "webhooks":[{"url":"https://e.test","event_types":["channel_occupied"]}]
        }));
        a.recompute_has_flags();
        let json = serde_json::to_string(&a).expect("serialize");
        let mut back: App = serde_json::from_str(&json).expect("deserialize");
        back.recompute_has_flags();
        assert_eq!(back.id, "app");
        assert_eq!(back.capacity, 5);
        assert!(back.client_messages_enabled);
        assert_eq!(back.webhooks.len(), 1);
        assert!(back.has_channel_occupied_webhooks);
    }

    #[test]
    fn an_absent_rate_override_is_none_and_an_explicit_zero_is_some_zero() {
        let absent = parse(serde_json::json!({
            "name": "t", "id": "app", "key": "k", "secret": "s"
        }));
        assert_eq!(absent.max_backend_events_per_second, None);
        assert_eq!(absent.max_read_requests_per_second, None);
        let explicit = parse(serde_json::json!({
            "name": "t", "id": "app", "key": "k", "secret": "s",
            "max_backend_events_per_second": 0, "max_read_requests_per_second": 250
        }));
        assert_eq!(explicit.max_backend_events_per_second, Some(0));
        assert_eq!(explicit.max_read_requests_per_second, Some(250));
    }

    #[test]
    fn a_negative_rate_override_is_refused_rather_than_read_as_unlimited() {
        for field in [
            "max_backend_events_per_second",
            "max_read_requests_per_second",
        ] {
            let err = serde_json::from_value::<App>(serde_json::json!({
                "name": "t", "id": "app", "key": "k", "secret": "s",
                field: -1
            }))
            .expect_err("a negative limit must not deserialize into an app");
            assert!(
                err.to_string().contains("expected u32"),
                "{field}: the refusal must say what was expected, got: {err}"
            );
        }
    }

    #[test]
    fn app_lookup_error_is_clone() {
        let e = AppLookupError::Backend("x".into());
        let _c = e.clone();
    }

    #[test]
    fn app_lookup_into_enabled_collapses_disabled_and_not_found() {
        let app = Arc::new(parse(serde_json::json!({
            "name": "t", "id": "a", "key": "k", "secret": "s"
        })));
        assert!(AppLookup::Found(app).into_enabled().is_some());
        assert!(AppLookup::Disabled.into_enabled().is_none());
        assert!(AppLookup::NotFound.into_enabled().is_none());
    }

    #[test]
    fn app_lookup_from_option_lifts_found_and_not_found() {
        let app = Arc::new(parse(serde_json::json!({
            "name": "t", "id": "a", "key": "k", "secret": "s"
        })));
        assert!(matches!(AppLookup::from(Some(app)), AppLookup::Found(_)));
        assert!(matches!(AppLookup::from(None), AppLookup::NotFound));
    }
}
