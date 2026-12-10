use serde_json::Value;

#[derive(Debug, Clone, PartialEq)]
pub enum ClientCommand {
    Ping,
    Subscribe {
        channel: String,
        auth: Option<String>,
        channel_data: Option<String>,
    },
    Unsubscribe {
        channel: String,
    },
    ClientEvent {
        event: String,
        channel: String,
        data: Value,
    },
    Signin {
        auth: String,
        user_data: String,
    },
    Unknown(String),
}
