use crate::presence::member::PresenceMember;
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq)]
pub struct SubscribeOutcome {
    pub subscription_count: usize,
    pub presence: Option<PresenceJoin>,
    pub occupied: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PresenceJoin {
    pub first_for_user: bool,
    pub roster_frame: Arc<str>,
    pub member: PresenceMember,
}

#[derive(Debug, Clone, PartialEq)]
pub struct UnsubscribeOutcome {
    pub subscription_count: usize,
    pub presence: Option<PresenceLeave>,
    pub vacated: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PresenceLeave {
    pub last_for_user: bool,
    pub user_id: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ChannelSummary {
    pub name: String,
    pub occupied: bool,
    pub subscription_count: usize,
    pub user_count: Option<usize>,
}
