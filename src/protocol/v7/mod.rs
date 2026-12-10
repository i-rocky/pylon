pub(super) mod frames;

use crate::protocol::codec::{Capabilities, Codec, DecodeError};
use crate::protocol::command::ClientCommand;
use crate::protocol::event::ServerEvent;

#[derive(Debug)]
pub struct V7Codec;

impl Codec for V7Codec {
    fn version(&self) -> u8 {
        7
    }
    fn capabilities(&self) -> Capabilities {
        Capabilities::v7()
    }
    fn decode(&self, text: &str) -> Result<ClientCommand, DecodeError> {
        frames::decode(text)
    }
    fn encode_into(&self, event: &ServerEvent, out: &mut String) {
        frames::encode_into(event, out)
    }
}
