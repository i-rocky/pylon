pub mod app_registry;
#[cfg(any(test, feature = "test-hooks"))]
pub mod failing;
pub mod local;
pub mod redis;

use crate::channel::cache::CachedEvent;
use crate::channel::outcome::{ChannelSummary, SubscribeOutcome, UnsubscribeOutcome};
use crate::connection::handle::ConnectionHandle;
use crate::presence::member::PresenceMember;
use crate::protocol::event::ServerEvent;
use crate::protocol::socket_id::SocketId;
use crate::user::{UserJoinOutcome, UserLeaveOutcome};
use async_trait::async_trait;
use std::time::Duration;

#[derive(Debug, thiserror::Error)]
pub enum BroadcastError {
    #[error("cluster publish failed: {0}")]
    Publish(String),
}

#[async_trait]
pub trait Adapter: Send + Sync {
    async fn subscribe(
        &self,
        app: &str,
        channel: &str,
        handle: ConnectionHandle,
        member: Option<PresenceMember>,
    ) -> SubscribeOutcome;

    async fn unsubscribe(
        &self,
        app: &str,
        channel: &str,
        socket_id: &SocketId,
    ) -> UnsubscribeOutcome;

    async fn broadcast(
        &self,
        app: &str,
        channel: &str,
        event: ServerEvent,
        except: Option<SocketId>,
    ) -> Result<(), BroadcastError>;

    async fn channels(&self, app: &str, prefix: Option<&str>) -> Vec<ChannelSummary>;

    async fn channel(&self, app: &str, channel: &str) -> ChannelSummary;

    async fn presence_members(&self, app: &str, channel: &str) -> Vec<PresenceMember>;

    async fn resend_presence_ack(
        &self,
        app: &str,
        channel: &str,
        mailbox: crate::connection::handle::Mailbox,
    );

    async fn cache_set(&self, app: &str, channel: &str, event: CachedEvent, ttl: Duration);

    async fn cache_get(&self, app: &str, channel: &str) -> Option<CachedEvent>;

    async fn signin_user(
        &self,
        app: &str,
        user_id: &str,
        handle: ConnectionHandle,
    ) -> UserJoinOutcome;

    async fn signout_user(
        &self,
        app: &str,
        user_id: &str,
        socket_id: &SocketId,
    ) -> UserLeaveOutcome;

    async fn is_user_online(&self, app: &str, user_id: &str) -> bool;

    async fn send_to_user(&self, app: &str, user_id: &str, event: ServerEvent);

    async fn terminate_user(&self, app: &str, user_id: &str) -> Vec<SocketId>;

    async fn purge_app(&self, app_id: &str) -> Vec<SocketId>;

    async fn watch(&self, app: &str, handle: ConnectionHandle, watched: Vec<String>)
        -> Vec<String>;

    async fn unwatch(&self, app: &str, socket_id: &SocketId);

    async fn watchers_of(&self, app: &str, user_id: &str) -> Vec<ConnectionHandle>;
}
