use super::{Adapter, BroadcastError};
use crate::adapter::app_registry::AppRegistry;
use crate::channel::cache::{CacheStore, CachedEvent};
use crate::channel::outcome::{ChannelSummary, SubscribeOutcome, UnsubscribeOutcome};
use crate::channel::registry::Registry;
use crate::connection::handle::ConnectionHandle;
use crate::presence::member::PresenceMember;
use crate::protocol::error::PusherError;
use crate::protocol::event::ServerEvent;
use crate::protocol::socket_id::SocketId;
use crate::user::registry::UserRegistry;
use crate::user::{UserJoinOutcome, UserLeaveOutcome};
use async_trait::async_trait;
use std::sync::Arc;
use std::time::Duration;

fn close_handles_4009(handles: Vec<ConnectionHandle>) -> Vec<SocketId> {
    let ids = handles.iter().map(|h| h.socket_id).collect();
    for h in handles {
        let _ = h.mailbox.send(ServerEvent::Error(PusherError::new(
            4009,
            "You got disconnected by the app.",
        )));
        let _ = h.mailbox.send(ServerEvent::Close {
            code: 4009,
            reason: "You got disconnected by the app.".to_string(),
        });
        h.mailbox.force_close();
    }
    ids
}

pub struct LocalAdapter {
    registry: Arc<Registry>,
    cache: CacheStore,
    users: UserRegistry,
    app_registry: Arc<AppRegistry>,
    bcast_sink: std::sync::OnceLock<crate::transport::fanout::BroadcastSink>,
    saturated: crate::transport::fanout::SaturationFlag,
}

impl LocalAdapter {
    pub fn new(registry: Arc<Registry>, app_registry: Arc<AppRegistry>) -> Self {
        Self {
            registry,
            cache: CacheStore::new(),
            users: UserRegistry::new(),
            app_registry,
            bcast_sink: std::sync::OnceLock::new(),
            saturated: Default::default(),
        }
    }

    pub fn set_broadcast_sink(&self, sink: crate::transport::fanout::BroadcastSink) {
        let _ = self.bcast_sink.set(sink);
    }

    pub fn saturation_flag(&self) -> crate::transport::fanout::SaturationFlag {
        self.saturated.clone()
    }

    fn broadcast_sink(&self) -> Option<&crate::transport::fanout::BroadcastSink> {
        self.bcast_sink.get()
    }

    pub fn local_members(&self) -> Vec<((String, String), Vec<SocketId>)> {
        self.registry.local_members()
    }

    pub fn local_user_bindings(&self) -> Vec<((String, String), Vec<SocketId>)> {
        self.users.local_bindings()
    }

    pub fn watch_edges(
        &self,
        app: &str,
        handle: ConnectionHandle,
        watched: Vec<String>,
    ) -> (Vec<String>, Vec<String>) {
        self.users.watch(app, handle, watched)
    }

    pub fn unwatch_edges(&self, app: &str, socket_id: &SocketId) -> Vec<String> {
        self.users.unwatch(app, socket_id)
    }
}

#[async_trait]
impl Adapter for LocalAdapter {
    async fn subscribe(
        &self,
        app: &str,
        channel: &str,
        handle: ConnectionHandle,
        member: Option<PresenceMember>,
    ) -> SubscribeOutcome {
        self.registry.subscribe(app, channel, handle, member)
    }

    async fn unsubscribe(
        &self,
        app: &str,
        channel: &str,
        socket_id: &SocketId,
    ) -> UnsubscribeOutcome {
        self.registry.unsubscribe(app, channel, socket_id)
    }

    async fn broadcast(
        &self,
        app: &str,
        channel: &str,
        event: ServerEvent,
        except: Option<SocketId>,
    ) -> Result<(), BroadcastError> {
        if let Some(sink) = self.broadcast_sink() {
            let frames = crate::transport::fanout::frames_for(
                crate::protocol::wire::ACTIVE_VERSIONS,
                &event,
            );
            sink.broadcast(Arc::from(app), Arc::from(channel), frames, except);
        } else {
            self.registry
                .broadcast(app, channel, &event, except.as_ref());
        }
        Ok(())
    }

    async fn channels(&self, app: &str, prefix: Option<&str>) -> Vec<ChannelSummary> {
        self.registry.channels(app, prefix)
    }

    async fn channel(&self, app: &str, channel: &str) -> ChannelSummary {
        self.registry.channel_summary(app, channel)
    }

    async fn presence_members(&self, app: &str, channel: &str) -> Vec<PresenceMember> {
        self.registry.presence_members(app, channel)
    }

    async fn resend_presence_ack(
        &self,
        app: &str,
        channel: &str,
        mailbox: crate::connection::handle::Mailbox,
    ) {
        if let Some(frame) = self.registry.roster_frame(app, channel) {
            let _ = mailbox.send(ServerEvent::Raw(frame));
        }
    }

    async fn cache_set(&self, app: &str, channel: &str, event: CachedEvent, ttl: Duration) {
        self.cache.set(app, channel, event, ttl);
    }

    async fn cache_get(&self, app: &str, channel: &str) -> Option<CachedEvent> {
        self.cache.get(app, channel)
    }

    async fn signin_user(
        &self,
        app: &str,
        user_id: &str,
        handle: ConnectionHandle,
    ) -> UserJoinOutcome {
        self.users.signin(app, user_id, handle)
    }

    async fn signout_user(
        &self,
        app: &str,
        user_id: &str,
        socket_id: &SocketId,
    ) -> UserLeaveOutcome {
        self.users.signout(app, user_id, socket_id)
    }

    async fn is_user_online(&self, app: &str, user_id: &str) -> bool {
        self.users.is_online(app, user_id)
    }

    async fn send_to_user(&self, app: &str, user_id: &str, event: ServerEvent) {
        let handles = self.users.handles(app, user_id);
        if handles.is_empty() {
            return;
        }
        let frame = crate::protocol::wire::encode_raw(&event);
        for h in handles {
            let _ = h.mailbox.send(ServerEvent::Raw(frame.clone()));
        }
    }

    async fn watch(
        &self,
        app: &str,
        handle: ConnectionHandle,
        watched: Vec<String>,
    ) -> Vec<String> {
        self.users.watch(app, handle, watched).0
    }

    async fn unwatch(&self, app: &str, socket_id: &SocketId) {
        let _ = self.users.unwatch(app, socket_id);
    }

    async fn watchers_of(&self, app: &str, user_id: &str) -> Vec<ConnectionHandle> {
        self.users.watchers_of(app, user_id)
    }

    async fn terminate_user(&self, app: &str, user_id: &str) -> Vec<SocketId> {
        close_handles_4009(self.users.handles(app, user_id))
    }

    async fn purge_app(&self, app_id: &str) -> Vec<SocketId> {
        close_handles_4009(self.app_registry.drain_app(app_id))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::mpsc;

    #[tokio::test]
    async fn subscribe_then_broadcast_delegates_to_registry() {
        let reg = Arc::new(Registry::new());
        let adapter = LocalAdapter::new(
            reg.clone(),
            Arc::new(crate::adapter::app_registry::AppRegistry::new()),
        );
        let (tx, mut rx) = mpsc::channel(1024);
        let out = adapter
            .subscribe(
                "app",
                "c",
                ConnectionHandle {
                    socket_id: SocketId::generate(),
                    mailbox: crate::connection::handle::Mailbox::new(tx, None, None),
                },
                None,
            )
            .await;
        assert_eq!(out.subscription_count, 1);
        adapter
            .broadcast("app", "c", ServerEvent::Pong, None)
            .await
            .unwrap();
        // `broadcast` now encodes once and fans out `Raw` frames; assert the wire
        // bytes match a freshly-encoded `Pong` rather than the structured variant.
        match rx.try_recv().map(|b| *b) {
            Ok(ServerEvent::Raw(f)) => {
                assert_eq!(&*f, crate::protocol::wire::encode(7, &ServerEvent::Pong))
            }
            other => panic!("expected Raw(Pong), got {other:?}"),
        }
    }

    #[tokio::test]
    async fn presence_members_round_trip() {
        let reg = Arc::new(Registry::new());
        let adapter = LocalAdapter::new(
            reg.clone(),
            Arc::new(crate::adapter::app_registry::AppRegistry::new()),
        );
        let (tx, _rx) = mpsc::channel(1024);
        adapter
            .subscribe(
                "app",
                "presence-x",
                ConnectionHandle {
                    socket_id: SocketId::generate(),
                    mailbox: crate::connection::handle::Mailbox::new(tx, None, None),
                },
                Some(PresenceMember {
                    user_id: "u1".into(),
                    user_info: serde_json::json!({}),
                }),
            )
            .await;
        let members = adapter.presence_members("app", "presence-x").await;
        assert_eq!(members.len(), 1);
        assert_eq!(members[0].user_id, "u1");
        assert_eq!(
            adapter.channel("app", "presence-x").await.user_count,
            Some(1)
        );
    }

    #[tokio::test]
    async fn cache_set_then_get_round_trips() {
        let adapter = LocalAdapter::new(
            Arc::new(Registry::new()),
            Arc::new(crate::adapter::app_registry::AppRegistry::new()),
        );
        adapter
            .cache_set(
                "app",
                "cache-x",
                crate::channel::cache::CachedEvent {
                    event: "e".into(),
                    data: "d".into(),
                },
                std::time::Duration::from_secs(60),
            )
            .await;
        let got = adapter.cache_get("app", "cache-x").await;
        assert_eq!(
            got,
            Some(crate::channel::cache::CachedEvent {
                event: "e".into(),
                data: "d".into()
            })
        );
    }

    #[tokio::test]
    async fn cache_set_overwrites_last_event() {
        let adapter = LocalAdapter::new(
            Arc::new(Registry::new()),
            Arc::new(crate::adapter::app_registry::AppRegistry::new()),
        );
        for data in ["one", "two"] {
            adapter
                .cache_set(
                    "app",
                    "cache-x",
                    crate::channel::cache::CachedEvent {
                        event: "e".into(),
                        data: data.into(),
                    },
                    std::time::Duration::from_secs(60),
                )
                .await;
        }
        assert_eq!(
            adapter.cache_get("app", "cache-x").await.unwrap().data,
            "two"
        );
    }

    #[tokio::test]
    async fn cache_get_is_none_when_absent() {
        let adapter = LocalAdapter::new(
            Arc::new(Registry::new()),
            Arc::new(crate::adapter::app_registry::AppRegistry::new()),
        );
        assert_eq!(adapter.cache_get("app", "cache-missing").await, None);
    }

    #[tokio::test]
    async fn cache_entry_expires_after_ttl() {
        let adapter = LocalAdapter::new(
            Arc::new(Registry::new()),
            Arc::new(crate::adapter::app_registry::AppRegistry::new()),
        );
        adapter
            .cache_set(
                "app",
                "cache-x",
                crate::channel::cache::CachedEvent {
                    event: "e".into(),
                    data: "d".into(),
                },
                std::time::Duration::from_millis(0), // already expired
            )
            .await;
        assert_eq!(adapter.cache_get("app", "cache-x").await, None);
    }

    #[tokio::test]
    async fn send_to_user_fans_out_to_all_connections() {
        let adapter = LocalAdapter::new(
            Arc::new(Registry::new()),
            Arc::new(crate::adapter::app_registry::AppRegistry::new()),
        );
        let (tx1, mut rx1) = mpsc::channel(1024);
        let (tx2, mut rx2) = mpsc::channel(1024);
        let s1 = SocketId::generate();
        let s2 = SocketId::generate();
        adapter
            .signin_user(
                "app",
                "u",
                ConnectionHandle {
                    socket_id: s1,
                    mailbox: crate::connection::handle::Mailbox::new(tx1, None, None),
                },
            )
            .await;
        adapter
            .signin_user(
                "app",
                "u",
                ConnectionHandle {
                    socket_id: s2,
                    mailbox: crate::connection::handle::Mailbox::new(tx2, None, None),
                },
            )
            .await;
        adapter.send_to_user("app", "u", ServerEvent::Pong).await;
        // `send_to_user` encodes once and fans out `Raw` frames (F10); assert
        // each recipient's wire bytes match a freshly-encoded `Pong`.
        for rx in [&mut rx1, &mut rx2] {
            match rx.try_recv().map(|b| *b) {
                Ok(ServerEvent::Raw(f)) => {
                    assert_eq!(&*f, crate::protocol::wire::encode(7, &ServerEvent::Pong))
                }
                other => panic!("expected Raw(Pong), got {other:?}"),
            }
        }
    }

    /// F10 pinning test: every recipient of a user event must receive an event
    /// whose wire encoding is IDENTICAL — byte-for-byte — to a fresh encode of
    /// the sent event, and identical to every other recipient's. This pins the
    /// observable contract that the encode-once/Raw-clone fan-out refactor must
    /// preserve.
    #[tokio::test]
    async fn send_to_user_delivers_identical_bytes_to_every_recipient() {
        let adapter = LocalAdapter::new(
            Arc::new(Registry::new()),
            Arc::new(crate::adapter::app_registry::AppRegistry::new()),
        );
        const RECIPIENTS: usize = 3;
        let mut rxs = Vec::with_capacity(RECIPIENTS);
        for _ in 0..RECIPIENTS {
            let (tx, rx) = mpsc::channel(1024);
            rxs.push(rx);
            adapter
                .signin_user(
                    "app",
                    "u",
                    ConnectionHandle {
                        socket_id: SocketId::generate(),
                        mailbox: crate::connection::handle::Mailbox::new(tx, None, None),
                    },
                )
                .await;
        }
        let sent = ServerEvent::ChannelEvent {
            channel: "private-u".into(),
            event: "client-greeting".into(),
            data: serde_json::json!({"hello": "user"}),
            user_id: None,
        };
        adapter.send_to_user("app", "u", sent.clone()).await;

        let expected = crate::protocol::wire::encode(7, &sent);
        let mut encoded: Vec<String> = rxs
            .iter_mut()
            .map(|rx| match rx.try_recv() {
                Ok(b) => crate::protocol::wire::encode(7, &b),
                other => panic!("recipient mailbox empty: {other:?}"),
            })
            .collect();
        // All recipients' encodings collapse to exactly the expected bytes.
        encoded.sort();
        encoded.dedup();
        assert_eq!(
            encoded,
            vec![expected],
            "every recipient must see identical wire bytes for the user event"
        );
    }

    #[tokio::test]
    async fn terminate_user_pushes_error_then_close_and_returns_ids() {
        let adapter = LocalAdapter::new(
            Arc::new(Registry::new()),
            Arc::new(crate::adapter::app_registry::AppRegistry::new()),
        );
        let (tx, mut rx) = mpsc::channel(1024);
        let s = SocketId::generate();
        adapter
            .signin_user(
                "app",
                "u",
                ConnectionHandle {
                    socket_id: s,
                    mailbox: crate::connection::handle::Mailbox::new(tx, None, None),
                },
            )
            .await;
        let ids = adapter.terminate_user("app", "u").await;
        assert_eq!(ids, vec![s]);
        assert!(matches!(rx.try_recv().map(|b| *b), Ok(ServerEvent::Error(e)) if e.code == 4009));
        assert!(matches!(
            rx.try_recv().map(|b| *b),
            Ok(ServerEvent::Close { code: 4009, .. })
        ));
    }

    #[tokio::test]
    async fn purge_app_closes_subscribed_and_idle_connections_with_4009() {
        let app_registry = Arc::new(crate::adapter::app_registry::AppRegistry::new());
        let adapter = LocalAdapter::new(Arc::new(Registry::new()), app_registry.clone());

        // An IDLE (registered-but-unsubscribed) connection.
        let (tx_idle, mut rx_idle) = mpsc::channel(1024);
        let s_idle = SocketId::generate();
        app_registry.insert(
            "app",
            ConnectionHandle {
                socket_id: s_idle,
                mailbox: crate::connection::handle::Mailbox::new(tx_idle, None, None),
            },
        );
        // A SUBSCRIBED connection (also registered in app_registry).
        let (tx_sub, mut rx_sub) = mpsc::channel(1024);
        let s_sub = SocketId::generate();
        let sub_handle = ConnectionHandle {
            socket_id: s_sub,
            mailbox: crate::connection::handle::Mailbox::new(tx_sub, None, None),
        };
        app_registry.insert("app", sub_handle.clone());
        adapter.subscribe("app", "c", sub_handle, None).await;

        // purge_app enumerates via app_registry (complete), not the channel registry
        // (which would miss the idle connection).
        let mut ids = adapter.purge_app("app").await;
        ids.sort();
        let mut want = vec![s_idle, s_sub];
        want.sort();
        assert_eq!(
            ids, want,
            "purge must return BOTH the idle and subscribed socket ids"
        );

        // BOTH connections received Error(4009) then Close(4009).
        for rx in [&mut rx_idle, &mut rx_sub] {
            assert!(
                matches!(rx.try_recv().map(|b| *b), Ok(ServerEvent::Error(e)) if e.code == 4009)
            );
            assert!(matches!(
                rx.try_recv().map(|b| *b),
                Ok(ServerEvent::Close { code: 4009, .. })
            ));
        }
        // The registry entry is fully drained.
        assert!(app_registry.connected_app_ids().is_empty());
        // A second purge is a no-op (no handles).
        assert!(adapter.purge_app("app").await.is_empty());
    }
}
