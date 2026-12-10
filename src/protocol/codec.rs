use crate::protocol::command::ClientCommand;
use crate::protocol::event::ServerEvent;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Capabilities {
    pub client_events: bool,
    pub presence: bool,
    pub encrypted_channels: bool,
    pub cache_channels: bool,
    pub user_auth: bool,
    pub watchlist: bool,
}

impl Capabilities {
    pub fn v7() -> Self {
        Self {
            client_events: true,
            presence: true,
            encrypted_channels: true,
            cache_channels: true,
            user_auth: true,
            watchlist: true,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum DecodeError {
    #[error("invalid JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("missing field: {0}")]
    MissingField(&'static str),
}

pub trait Codec: Send + Sync + std::fmt::Debug {
    fn version(&self) -> u8;
    fn capabilities(&self) -> Capabilities;
    fn decode(&self, text: &str) -> Result<ClientCommand, DecodeError>;

    fn encode_into(&self, event: &ServerEvent, out: &mut String);

    fn encode(&self, event: &ServerEvent) -> String {
        let mut out = String::new();
        self.encode_into(event, &mut out);
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// U1 / Task 7.2 pin: the v7 codec reports the FULL feature set — this is
    /// the invariant that makes the dispatch capability gates a no-op for v7
    /// (wire behavior byte-identical to the pre-capability code).
    #[test]
    fn v7_codec_reports_the_full_capability_set() {
        assert_eq!(
            crate::protocol::v7::V7Codec.capabilities(),
            Capabilities::v7()
        );
        let caps = Capabilities::v7();
        assert!(caps.client_events);
        assert!(caps.presence);
        assert!(caps.encrypted_channels);
        assert!(caps.cache_channels);
        assert!(caps.user_auth);
        assert!(caps.watchlist);
    }
}
