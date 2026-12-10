use crate::channel::cache::CachedEvent;
use crate::channel::kind::{validate_channel_name, AuthKind, ChannelInfo};
use crate::http::error::RestError;
use crate::http::rest::auth::authenticate;
use crate::http::rest::query_params;
use crate::http::rest::ratelimit::RateDecision;
use crate::protocol::event::ServerEvent;
use crate::protocol::socket_id::SocketId;
use crate::server::router::AppState;
use axum::body::Bytes;
use axum::extract::rejection::{BytesRejection, QueryRejection};
use axum::extract::{OriginalUri, Path, Query, State};
use axum::Json;
use serde::Deserialize;
use serde_json::{Map, Value};
use std::collections::HashMap;
use std::time::Duration;

fn valid_trigger_channel(ch: &str, max_len: usize) -> bool {
    if let Some(uid) = ch.strip_prefix(crate::channel::kind::SERVER_TO_USER_PREFIX) {
        !uid.is_empty() && ch.len() <= max_len && !uid.bytes().any(|b| b.is_ascii_control())
    } else {
        validate_channel_name(ch, max_len)
    }
}

#[derive(Deserialize)]
struct TriggerBody {
    name: String,
    data: String,
    #[serde(default)]
    channels: Option<Vec<String>>,
    #[serde(default)]
    channel: Option<String>,
    #[serde(default)]
    socket_id: Option<String>,
    #[serde(default)]
    info: Option<String>,
}

#[derive(Deserialize)]
struct BatchBody {
    batch: Vec<BatchItem>,
}

#[derive(Deserialize)]
struct BatchItem {
    name: String,
    data: String,
    channel: String,
    #[serde(default)]
    socket_id: Option<String>,
    #[serde(default)]
    info: Option<String>,
}

fn wants(info: Option<&str>, attr: &str) -> bool {
    info.is_some_and(|s| s.split(',').any(|a| a.trim() == attr))
}

fn valid_socket_id(s: &str) -> bool {
    if s.is_empty() || s.len() > SocketId::CAPACITY {
        return false;
    }
    match s.split_once('.') {
        Some((a, b)) => {
            !a.is_empty()
                && !b.is_empty()
                && a.bytes().all(|c| c.is_ascii_digit())
                && b.bytes().all(|c| c.is_ascii_digit())
        }
        None => false,
    }
}

fn merged_trigger_body(
    body: &[u8],
    params: &HashMap<String, String>,
) -> Result<TriggerBody, RestError> {
    let mut root: Value = if body.is_empty() {
        Value::Object(Map::new())
    } else {
        serde_json::from_slice(body).map_err(|_| RestError::bad_request("invalid request body"))?
    };
    {
        let Some(obj) = root.as_object_mut() else {
            return Err(RestError::bad_request("invalid request body"));
        };
        for key in ["name", "data", "channel", "socket_id", "info"] {
            if !obj.contains_key(key) {
                if let Some(v) = params.get(key) {
                    obj.insert(key.to_string(), Value::String(v.clone()));
                }
            }
        }
        if !obj.contains_key("channels") {
            if let Some(c) = params.get("channels") {
                obj.insert(
                    "channels".to_string(),
                    Value::Array(vec![Value::String(c.clone())]),
                );
            }
        }
    }
    serde_json::from_value(root).map_err(|_| RestError::bad_request("invalid request body"))
}

async fn deliver(
    state: &AppState,
    app_id: &str,
    channel: &str,
    name: &str,
    data: &str,
    socket_id: Option<&str>,
) -> Result<(), RestError> {
    if let Some(user_id) = channel.strip_prefix(crate::channel::kind::SERVER_TO_USER_PREFIX) {
        if user_id.is_empty() {
            return Err(RestError::bad_request("Invalid channel name"));
        }
        state
            .adapter
            .send_to_user(
                app_id,
                user_id,
                ServerEvent::ChannelEvent {
                    channel: channel.to_string(),
                    event: name.to_string(),
                    data: Value::String(data.to_string()),
                    user_id: None,
                },
            )
            .await;
        return Ok(());
    }
    if ChannelInfo::of(channel).cache {
        state
            .adapter
            .cache_set(
                app_id,
                channel,
                CachedEvent {
                    event: name.to_string(),
                    data: data.to_string(),
                },
                Duration::from_secs(state.config.cache_ttl_secs),
            )
            .await;
    }
    let except = socket_id.map(SocketId::from_raw);
    state
        .adapter
        .broadcast(
            app_id,
            channel,
            ServerEvent::ChannelEvent {
                channel: channel.to_string(),
                event: name.to_string(),
                data: Value::String(data.to_string()),
                user_id: None,
            },
            except,
        )
        .await
        .map_err(|e| {
            if let Some(m) = state.cluster_metrics.as_ref() {
                m.publish_failed
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            tracing::warn!(app = %app_id, channel, error = %e, "rest publish failed");
            RestError::service_unavailable("cluster publish failed")
        })
}

async fn channel_attrs(
    state: &AppState,
    app_id: &str,
    channel: &str,
    info: Option<&str>,
    subscription_count_enabled: bool,
) -> Map<String, Value> {
    let mut attrs = Map::new();
    let want_sub = wants(info, "subscription_count") && subscription_count_enabled;
    let want_uc = wants(info, "user_count");
    if want_sub || want_uc {
        let s = state.adapter.channel(app_id, channel).await;
        if want_sub {
            attrs.insert("subscription_count".into(), s.subscription_count.into());
        }
        if want_uc {
            if let Some(uc) = s.user_count {
                attrs.insert("user_count".into(), uc.into());
            }
        }
    }
    attrs
}

pub async fn post_events(
    State(state): State<AppState>,
    Path(app_id): Path<String>,
    OriginalUri(uri): OriginalUri,
    query: Result<Query<Vec<(String, String)>>, QueryRejection>,
    body: Result<Bytes, BytesRejection>,
) -> Result<Json<Value>, RestError> {
    let body = body.map_err(|e| RestError::from_rejection(e.status(), e.body_text()))?;
    let params = query_params(query)?;
    let app = authenticate(&state, &app_id, "POST", uri.path(), &params, &body).await?;
    if state.is_saturated() {
        return Err(RestError::service_unavailable("Server overloaded"));
    }
    if let RateDecision::Limited(rate) = state.rest_limits.check_app_events(&app, 1) {
        return Err(RestError::too_many_requests("Rate limit exceeded", rate));
    }
    let t: TriggerBody = merged_trigger_body(&body, &params)?;
    if t.data.len() > state.config.max_event_payload_bytes {
        return Err(RestError::payload_too_large("Event message over 10k"));
    }
    if t.name.len() > state.config.max_event_name_length {
        return Err(RestError::bad_request("Event name too long"));
    }
    if let Some(sid) = t.socket_id.as_deref() {
        if !valid_socket_id(sid) {
            return Err(RestError::bad_request("Invalid socket id"));
        }
    }
    let channels = match (&t.channels, &t.channel) {
        (Some(list), _) => list.clone(),
        (None, Some(c)) => vec![c.clone()],
        (None, None) => return Err(RestError::bad_request("must provide channel or channels")),
    };
    if channels.is_empty() || channels.len() > state.config.max_channels_per_publish {
        return Err(RestError::bad_request("invalid channel count"));
    }
    for ch in &channels {
        if !valid_trigger_channel(ch, state.config.max_channel_name_length) {
            return Err(RestError::bad_request("Invalid channel name"));
        }
    }
    let encrypted = channels
        .iter()
        .filter(|c| ChannelInfo::of(c).auth == AuthKind::PrivateEncrypted)
        .count();
    if encrypted >= 1 && channels.len() > 1 {
        return Err(RestError::bad_request(
            "Cannot trigger to multiple channels when using encrypted channels",
        ));
    }
    for ch in &channels {
        deliver(
            &state,
            &app.id,
            ch,
            &t.name,
            &t.data,
            t.socket_id.as_deref(),
        )
        .await?;
    }
    let mut out = Map::new();
    if t.info.is_some() {
        let mut chans = Map::new();
        for ch in &channels {
            chans.insert(
                ch.clone(),
                Value::Object(
                    channel_attrs(
                        &state,
                        &app.id,
                        ch,
                        t.info.as_deref(),
                        app.subscription_count_enabled,
                    )
                    .await,
                ),
            );
        }
        out.insert("channels".into(), Value::Object(chans));
    }
    Ok(Json(Value::Object(out)))
}

pub async fn post_batch(
    State(state): State<AppState>,
    Path(app_id): Path<String>,
    OriginalUri(uri): OriginalUri,
    query: Result<Query<Vec<(String, String)>>, QueryRejection>,
    body: Result<Bytes, BytesRejection>,
) -> Result<Json<Value>, RestError> {
    let body = body.map_err(|e| RestError::from_rejection(e.status(), e.body_text()))?;
    let params = query_params(query)?;
    let app = authenticate(&state, &app_id, "POST", uri.path(), &params, &body).await?;
    if state.is_saturated() {
        return Err(RestError::service_unavailable("Server overloaded"));
    }
    let b: BatchBody = serde_json::from_slice(&body)
        .map_err(|_| RestError::bad_request("invalid request body"))?;
    if b.batch.is_empty() || b.batch.len() > state.config.max_batch_events {
        return Err(RestError::bad_request("invalid batch size"));
    }
    if let RateDecision::Limited(rate) = state
        .rest_limits
        .check_app_events(&app, b.batch.len() as u32)
    {
        return Err(RestError::too_many_requests("Rate limit exceeded", rate));
    }
    for item in &b.batch {
        if item.data.len() > state.config.max_event_payload_bytes {
            return Err(RestError::payload_too_large("Event message over 10k"));
        }
    }
    for item in &b.batch {
        if item.name.len() > state.config.max_event_name_length {
            return Err(RestError::bad_request("Event name too long"));
        }
    }
    for item in &b.batch {
        if !valid_trigger_channel(&item.channel, state.config.max_channel_name_length) {
            return Err(RestError::bad_request("Invalid channel name"));
        }
    }
    for item in &b.batch {
        if let Some(sid) = item.socket_id.as_deref() {
            if !valid_socket_id(sid) {
                return Err(RestError::bad_request("Invalid socket id"));
            }
        }
    }
    for item in &b.batch {
        deliver(
            &state,
            &app.id,
            &item.channel,
            &item.name,
            &item.data,
            item.socket_id.as_deref(),
        )
        .await?;
    }
    let any_info = b.batch.iter().any(|i| i.info.is_some());
    let mut out = Map::new();
    if any_info {
        let mut arr = Vec::new();
        for item in &b.batch {
            arr.push(Value::Object(
                channel_attrs(
                    &state,
                    &app.id,
                    &item.channel,
                    item.info.as_deref(),
                    app.subscription_count_enabled,
                )
                .await,
            ));
        }
        out.insert("batch".into(), Value::Array(arr));
    }
    Ok(Json(Value::Object(out)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wants_parses_csv() {
        assert!(wants(Some("user_count,subscription_count"), "user_count"));
        assert!(wants(Some("subscription_count"), "subscription_count"));
        assert!(!wants(Some("user_count"), "subscription_count"));
        assert!(!wants(None, "user_count"));
    }

    fn q(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect()
    }

    /// R9: empty body + trigger fields in the query map parses fully from the
    /// query (the `%22hi%22` wire form is ALREADY decoded by the extractor, so
    /// `data` arrives as the quoted string, matching the body form).
    #[test]
    fn merged_trigger_body_fills_from_query_when_body_empty() {
        let params = q(&[
            ("name", "qse"),
            ("channel", "qc"),
            ("data", "\"hi\""),
            ("socket_id", "1234.5678"),
            ("info", "user_count"),
        ]);
        let t = merged_trigger_body(b"", &params).unwrap();
        assert_eq!(t.name, "qse");
        assert_eq!(t.channel.as_deref(), Some("qc"));
        assert_eq!(t.data, "\"hi\"");
        assert_eq!(t.socket_id.as_deref(), Some("1234.5678"));
        assert_eq!(t.info.as_deref(), Some("user_count"));
        assert!(t.channels.is_none());
    }

    /// R9 precedence: fields present in the body win; the query fills only the
    /// absent ones.
    #[test]
    fn merged_trigger_body_body_wins_on_conflict() {
        let body = br#"{"name":"ev","data":"{}","channel":"body-ch"}"#;
        let params = q(&[("channel", "query-ch"), ("name", "query-name")]);
        let t = merged_trigger_body(body, &params).unwrap();
        assert_eq!(t.name, "ev");
        assert_eq!(t.channel.as_deref(), Some("body-ch"));
    }

    /// A plain `channels=<name>` query value becomes a one-element list; the
    /// doc's repeated `channels[]=` form is unsupported (duplicate keys collapse
    /// in the query map — see the handler note).
    #[test]
    fn merged_trigger_body_query_channels_becomes_single_element_list() {
        let params = q(&[("name", "e"), ("data", "1"), ("channels", "solo")]);
        let t = merged_trigger_body(b"", &params).unwrap();
        assert_eq!(t.channels.as_deref(), Some(&["solo".to_string()][..]));
    }

    /// Neither body nor query carries the required fields → the same 400 the
    /// invalid-body path has always produced.
    #[test]
    fn merged_trigger_body_missing_fields_is_400() {
        assert!(merged_trigger_body(b"", &HashMap::new()).is_err());
        assert!(merged_trigger_body(b"definitely not json", &HashMap::new()).is_err());
        // Valid JSON but not an object (and no query rescue possible).
        assert!(merged_trigger_body(b"[1,2]", &HashMap::new()).is_err());
    }

    /// `\A\d+\.\d+\z` — two non-empty runs of ASCII digits joined by exactly
    /// one `.`. Matches hosted Pusher / `pusher-http-node`'s `validateSocketId`.
    #[test]
    fn valid_socket_id_accepts_the_documented_shape() {
        assert!(valid_socket_id("123.456"));
        assert!(valid_socket_id("1.1"));
    }

    #[test]
    fn valid_socket_id_rejects_malformed_strings() {
        assert!(!valid_socket_id(""));
        assert!(!valid_socket_id("not-a-socket-id"));
        assert!(!valid_socket_id("123")); // no dot
        assert!(!valid_socket_id("123.")); // empty second run
        assert!(!valid_socket_id(".456")); // empty first run
        assert!(!valid_socket_id("1.2.3")); // extra dot
        assert!(!valid_socket_id("12 3.4")); // whitespace
        assert!(!valid_socket_id("-1.2")); // sign
        assert!(!valid_socket_id(&"1".repeat(100))); // huge, no dot
    }

    /// A well-formed id longer than a `SocketId` can hold must be REJECTED, not
    /// accepted and then truncated by `from_raw` into an id that matches no
    /// connection — which would exclude nobody while still returning 200.
    #[test]
    fn valid_socket_id_rejects_ids_longer_than_socket_id_capacity() {
        let at_capacity = format!("{}.2", "1".repeat(SocketId::CAPACITY - 2));
        assert_eq!(at_capacity.len(), SocketId::CAPACITY);
        assert!(valid_socket_id(&at_capacity));

        let over_capacity = format!("{}.2", "1".repeat(SocketId::CAPACITY - 1));
        assert!(!valid_socket_id(&over_capacity));
    }

    use crate::adapter::local::LocalAdapter;
    use crate::adapter::Adapter;
    use crate::channel::outcome::{ChannelSummary, SubscribeOutcome, UnsubscribeOutcome};
    use crate::connection::handle::{ConnectionHandle, Mailbox};
    use crate::presence::member::PresenceMember;
    use crate::user::{UserJoinOutcome, UserLeaveOutcome};
    use std::sync::{Arc, Mutex};

    /// A `LocalAdapter` that records the order in which `deliver` makes the two
    /// writes a cache-channel publish makes.
    struct WriteOrderAdapter {
        inner: Arc<LocalAdapter>,
        writes: Mutex<Vec<&'static str>>,
    }

    #[async_trait::async_trait]
    impl Adapter for WriteOrderAdapter {
        async fn broadcast(
            &self,
            app: &str,
            channel: &str,
            event: ServerEvent,
            except: Option<SocketId>,
        ) -> Result<(), crate::adapter::BroadcastError> {
            self.writes.lock().unwrap().push("broadcast");
            self.inner.broadcast(app, channel, event, except).await
        }
        async fn cache_set(&self, app: &str, channel: &str, event: CachedEvent, ttl: Duration) {
            self.writes.lock().unwrap().push("cache_set");
            self.inner.cache_set(app, channel, event, ttl).await
        }
        async fn subscribe(
            &self,
            app: &str,
            channel: &str,
            handle: ConnectionHandle,
            member: Option<PresenceMember>,
        ) -> SubscribeOutcome {
            self.inner.subscribe(app, channel, handle, member).await
        }
        async fn unsubscribe(
            &self,
            app: &str,
            channel: &str,
            socket_id: &SocketId,
        ) -> UnsubscribeOutcome {
            self.inner.unsubscribe(app, channel, socket_id).await
        }
        async fn channels(&self, app: &str, prefix: Option<&str>) -> Vec<ChannelSummary> {
            self.inner.channels(app, prefix).await
        }
        async fn channel(&self, app: &str, channel: &str) -> ChannelSummary {
            self.inner.channel(app, channel).await
        }
        async fn presence_members(&self, app: &str, channel: &str) -> Vec<PresenceMember> {
            self.inner.presence_members(app, channel).await
        }
        async fn resend_presence_ack(&self, app: &str, channel: &str, mailbox: Mailbox) {
            self.inner.resend_presence_ack(app, channel, mailbox).await
        }
        async fn cache_get(&self, app: &str, channel: &str) -> Option<CachedEvent> {
            self.inner.cache_get(app, channel).await
        }
        async fn signin_user(
            &self,
            app: &str,
            user_id: &str,
            handle: ConnectionHandle,
        ) -> UserJoinOutcome {
            self.inner.signin_user(app, user_id, handle).await
        }
        async fn signout_user(
            &self,
            app: &str,
            user_id: &str,
            socket_id: &SocketId,
        ) -> UserLeaveOutcome {
            self.inner.signout_user(app, user_id, socket_id).await
        }
        async fn is_user_online(&self, app: &str, user_id: &str) -> bool {
            self.inner.is_user_online(app, user_id).await
        }
        async fn send_to_user(&self, app: &str, user_id: &str, event: ServerEvent) {
            self.inner.send_to_user(app, user_id, event).await
        }
        async fn terminate_user(&self, app: &str, user_id: &str) -> Vec<SocketId> {
            self.inner.terminate_user(app, user_id).await
        }
        async fn purge_app(&self, app_id: &str) -> Vec<SocketId> {
            self.inner.purge_app(app_id).await
        }
        async fn watch(
            &self,
            app: &str,
            handle: ConnectionHandle,
            watched: Vec<String>,
        ) -> Vec<String> {
            self.inner.watch(app, handle, watched).await
        }
        async fn unwatch(&self, app: &str, socket_id: &SocketId) {
            self.inner.unwatch(app, socket_id).await
        }
        async fn watchers_of(&self, app: &str, user_id: &str) -> Vec<ConnectionHandle> {
            self.inner.watchers_of(app, user_id).await
        }
    }

    fn write_order_state(adapter: Arc<WriteOrderAdapter>) -> AppState {
        let config = crate::server::config::ServerConfig::default();
        AppState {
            rest_limits: Arc::new(crate::http::rest::ratelimit::RestRateLimits::new(&config)),
            config,
            apps: Arc::new(crate::app::static_file::StaticFileAppManager::from_json("[]").unwrap()),
            adapter,
            conn_counts: Arc::new(dashmap::DashMap::new()),
            webhooks: crate::webhook::WebhookHandle::null(),
            saturated: None,
            draining: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            app_store_up: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            cluster_metrics: None,
            invalidator: None,
        }
    }

    fn write_order_adapter() -> Arc<WriteOrderAdapter> {
        Arc::new(WriteOrderAdapter {
            inner: Arc::new(LocalAdapter::new(
                Arc::new(crate::channel::registry::Registry::new()),
                Arc::new(crate::adapter::app_registry::AppRegistry::new()),
            )),
            writes: Mutex::new(Vec::new()),
        })
    }

    /// A subscriber joining a cache channel replays the stored last event
    /// asynchronously, so a cache still holding the PREVIOUS event once this one
    /// is already on the wire hands that subscriber stale data after fresh. The
    /// store must therefore be written before the broadcast, never after.
    #[tokio::test]
    async fn cache_channel_publish_stores_before_it_broadcasts() {
        let adapter = write_order_adapter();
        let state = write_order_state(adapter.clone());
        deliver(&state, "app1", "cache-x", "ev", "\"payload\"", None)
            .await
            .unwrap();
        assert_eq!(
            adapter.writes.lock().unwrap().as_slice(),
            ["cache_set", "broadcast"],
            "a cache channel's store must be written before the event is broadcast"
        );
    }

    /// The store is for cache channels only — an ordinary channel publishes with
    /// a single write.
    #[tokio::test]
    async fn ordinary_channel_publish_only_broadcasts() {
        let adapter = write_order_adapter();
        let state = write_order_state(adapter.clone());
        deliver(&state, "app1", "plain-x", "ev", "\"payload\"", None)
            .await
            .unwrap();
        assert_eq!(adapter.writes.lock().unwrap().as_slice(), ["broadcast"]);
    }

    /// A `#server-to-user-` trigger is routed to the user registry, never
    /// broadcast to a channel — and it is NEVER cached, because a user channel
    /// has no subscribers to replay it to.
    #[tokio::test]
    async fn server_to_user_trigger_is_routed_to_the_user_never_broadcast() {
        let adapter = write_order_adapter();
        let state = write_order_state(adapter.clone());
        let (tx, mut rx) = tokio::sync::mpsc::channel(8);
        let socket_id = SocketId::generate();
        adapter
            .inner
            .signin_user(
                "app1",
                "u7",
                ConnectionHandle {
                    socket_id,
                    mailbox: Mailbox::new(tx, None, None),
                },
            )
            .await;

        deliver(
            &state,
            "app1",
            "#server-to-user-u7",
            "ev",
            "\"payload\"",
            None,
        )
        .await
        .unwrap();

        assert!(
            adapter.writes.lock().unwrap().is_empty(),
            "a server-to-user trigger must neither broadcast nor cache"
        );
        // The frame is byte-identical to a normal channel event so pusher-js's
        // `#server-to-user-<id>` handler processes it unchanged.
        let expected = crate::protocol::wire::encode(
            7,
            &ServerEvent::ChannelEvent {
                channel: "#server-to-user-u7".to_string(),
                event: "ev".to_string(),
                data: Value::String("\"payload\"".to_string()),
                user_id: None,
            },
        );
        match rx.try_recv().map(|b| *b) {
            Ok(ServerEvent::Raw(frame)) => assert_eq!(&*frame, &expected),
            other => panic!("the user's connection must receive the event, got {other:?}"),
        }
    }

    /// An empty user id (`#server-to-user-` and nothing else) names nobody: the
    /// trigger is dropped rather than broadcast onto a channel by that literal
    /// name, which no client can subscribe to anyway.
    #[tokio::test]
    async fn server_to_user_trigger_with_an_empty_user_id_writes_nothing() {
        let adapter = write_order_adapter();
        let state = write_order_state(adapter.clone());
        let err = deliver(&state, "app1", "#server-to-user-", "ev", "\"p\"", None)
            .await
            .expect_err("empty user id must be rejected with 400");
        assert_eq!(err.status, axum::http::StatusCode::BAD_REQUEST);
        assert!(
            adapter.writes.lock().unwrap().is_empty(),
            "an empty user id must produce neither a broadcast nor a cache write"
        );
    }

    /// Sign `params` for `path` the way a Pusher SDK does, so a handler test can
    /// get past `authenticate` to the behaviour it is actually pinning.
    fn signed_params(secret: &str, key: &str, path: &str, body: &[u8]) -> HashMap<String, String> {
        use crate::auth::signature::{hmac_sha256_hex, md5_hex};
        let mut p: std::collections::BTreeMap<String, String> = std::collections::BTreeMap::new();
        p.insert("auth_key".into(), key.to_string());
        p.insert(
            "auth_timestamp".into(),
            crate::http::rest::auth::now_unix().to_string(),
        );
        p.insert("auth_version".into(), "1.0".into());
        if !body.is_empty() {
            p.insert("body_md5".into(), md5_hex(body));
        }
        let canon = p
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join("&");
        let sig = hmac_sha256_hex(secret, &format!("POST\n{path}\n{canon}"));
        let mut out: HashMap<String, String> = p.into_iter().collect();
        out.insert("auth_signature".into(), sig);
        out
    }

    const SATURATION_APPS: &str = r#"[{"name":"T","id":"app1","key":"k","secret":"s"}]"#;

    fn saturable_state(
        flag: crate::transport::fanout::SaturationFlag,
        max_backend_events_per_second: u32,
    ) -> AppState {
        let config = crate::server::config::ServerConfig {
            max_backend_events_per_second,
            ..crate::server::config::ServerConfig::default()
        };
        AppState {
            rest_limits: Arc::new(crate::http::rest::ratelimit::RestRateLimits::new(&config)),
            config,
            apps: Arc::new(
                crate::app::static_file::StaticFileAppManager::from_json(SATURATION_APPS).unwrap(),
            ),
            adapter: write_order_adapter(),
            conn_counts: Arc::new(dashmap::DashMap::new()),
            webhooks: crate::webhook::WebhookHandle::null(),
            saturated: Some(flag),
            draining: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            app_store_up: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            cluster_metrics: None,
            invalidator: None,
        }
    }

    #[tokio::test]
    async fn a_saturated_publish_is_not_billed_against_the_per_app_budget() {
        let flag = crate::transport::fanout::SaturationFlag::default();
        let state = saturable_state(flag.clone(), 2);
        let path = "/apps/app1/events";
        let body = br#"{"name":"ev","data":"1","channels":["room-a"]}"#;
        let params = signed_params("s", "k", path, body);

        let call = |state: AppState, params: HashMap<String, String>| async move {
            post_events(
                axum::extract::State(state),
                Path("app1".to_string()),
                OriginalUri(path.parse().unwrap()),
                Ok(Query(params.into_iter().collect())),
                Ok(Bytes::from_static(body)),
            )
            .await
        };

        let _ = call(state.clone(), params.clone())
            .await
            .expect("fixture precondition: the first publish is inside the budget of 2");

        flag.set_inbox_full();
        let err = call(state.clone(), params.clone())
            .await
            .expect_err("a saturated node must reject the publish");
        assert_eq!(err.status, axum::http::StatusCode::SERVICE_UNAVAILABLE);

        flag.clear_inbox_full();
        let _ = call(state.clone(), params.clone()).await.expect(
            "the 503 published nothing, so it must not have spent the second unit of budget",
        );

        let spent = call(state, params)
            .await
            .expect_err("the budget of 2 is now genuinely spent");
        assert_eq!(spent.status, axum::http::StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(
            spent
                .rate
                .expect("a 429 carries its rate headers")
                .remaining,
            0
        );
    }

    /// SP10 admission control on the BATCH endpoint: a saturated broadcast
    /// pipeline rejects the publish with 503 instead of piling more fan-out on a
    /// pipeline that is already behind. Driven at the handler because the flag is
    /// cleared by the worker loop on every pass, so a live server cannot be held
    /// in the saturated state long enough to assert on.
    #[tokio::test]
    async fn a_saturated_node_rejects_batch_publishes_with_503() {
        let flag = crate::transport::fanout::SaturationFlag::default();
        let state = saturable_state(flag.clone(), 0);
        let path = "/apps/app1/batch_events";
        let body = br#"{"batch":[{"name":"ev","data":"1","channel":"room-a"}]}"#;
        let params = signed_params("s", "k", path, body);

        let call = |state: AppState, params: HashMap<String, String>| async move {
            post_batch(
                axum::extract::State(state),
                Path("app1".to_string()),
                OriginalUri(path.parse().unwrap()),
                Ok(Query(params.into_iter().collect())),
                Ok(Bytes::from_static(body)),
            )
            .await
        };

        let _ = call(state.clone(), params.clone())
            .await
            .expect("fixture precondition: the signed batch is accepted when healthy");

        flag.set_inbox_full();
        let err = call(state.clone(), params.clone())
            .await
            .expect_err("a saturated node must reject the publish");
        assert_eq!(err.status, axum::http::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(err.message, "Server overloaded");

        flag.clear_inbox_full();
        let _ = call(state, params)
            .await
            .expect("the gate must lift as soon as the pipeline drains");
    }
}
