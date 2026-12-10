use crate::protocol::error::PusherError;
use crate::protocol::socket_id::SocketId;
use serde_json::{Map, Value};

#[derive(Debug, Clone, PartialEq)]
pub struct WatchlistChange {
    pub name: String,
    pub user_ids: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct PresencePayload {
    pub ids: Vec<String>,
    pub hash: Map<String, Value>,
    pub count: usize,
}

#[derive(Debug, Clone, PartialEq)]
pub enum ServerEvent {
    ConnectionEstablished {
        socket_id: SocketId,
        activity_timeout: u32,
    },
    Ping,
    Pong,
    SubscriptionSucceeded {
        channel: String,
        presence: Option<PresencePayload>,
    },
    SubscriptionCount {
        channel: String,
        count: usize,
    },
    Error(PusherError),
    ChannelEvent {
        channel: String,
        event: String,
        data: Value,
        user_id: Option<String>,
    },
    SubscriptionError {
        channel: String,
        error_type: String,
        error: String,
        status: u16,
    },
    MemberAdded {
        channel: String,
        user_id: String,
        user_info: Value,
    },
    MemberRemoved {
        channel: String,
        user_id: String,
    },
    CacheMiss {
        channel: String,
    },
    SigninSuccess {
        user_data: String,
    },
    WatchlistEvents {
        events: Vec<WatchlistChange>,
    },
    ClientEventError {
        code: u16,
        message: String,
    },
    Close {
        code: u16,
        reason: String,
    },
    Raw(std::sync::Arc<str>),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn events_construct_and_match() {
        let e = ServerEvent::SubscriptionSucceeded {
            channel: "c".into(),
            presence: None,
        };
        match e {
            ServerEvent::SubscriptionSucceeded { channel, presence } => {
                assert_eq!(channel, "c");
                assert!(presence.is_none());
            }
            _ => panic!("wrong variant"),
        }
    }
}
