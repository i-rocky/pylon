use super::v7;
use super::{MAX_PROTOCOL, MIN_PROTOCOL};
use crate::protocol::event::ServerEvent;

pub const ACTIVE_VERSIONS: &[u8] = &all_versions();

const fn all_versions() -> [u8; (MAX_PROTOCOL - MIN_PROTOCOL + 1) as usize] {
    let mut out = [0u8; (MAX_PROTOCOL - MIN_PROTOCOL + 1) as usize];
    let mut i = 0;
    while i < out.len() {
        out[i] = MIN_PROTOCOL + i as u8;
        i += 1;
    }
    out
}

pub fn encode_raw(event: &ServerEvent) -> std::sync::Arc<str> {
    match event {
        ServerEvent::Raw(frame) => frame.clone(),
        other => std::sync::Arc::from(encode(ACTIVE_VERSIONS[0], other).as_str()),
    }
}

pub fn encode_into(version: u8, event: &ServerEvent, out: &mut String) {
    match version {
        7 => v7::frames::encode_into(event, out),
        #[cfg(any(test, feature = "test-hooks"))]
        8 => test_v8_encode_into(event, out),
        _ => unreachable!("version {version} outside MIN..=MAX; negotiate validated the range"),
    }
}

#[cfg(any(test, feature = "test-hooks"))]
fn test_v8_encode_into(event: &ServerEvent, out: &mut String) {
    out.push_str("[8,");
    v7::frames::encode_into(event, out);
    out.push(']');
}

pub fn encode(version: u8, event: &ServerEvent) -> String {
    let mut out = String::new();
    encode_into(version, event, &mut out);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The materialized range is exactly MIN..=MAX, element for element.
    #[test]
    fn active_versions_is_the_negotiation_range() {
        let mut want = Vec::new();
        let mut v = MIN_PROTOCOL;
        while v <= MAX_PROTOCOL {
            want.push(v);
            v += 1;
        }
        assert_eq!(ACTIVE_VERSIONS, &want[..]);
    }

    /// `wire::encode` produces the codec's bytes, verbatim — a REAL cross-check
    /// of the two sanctioned paths (free function vs `Codec` trait object) —
    /// and `encode_into` keeps append semantics.
    #[test]
    fn encode_matches_the_codec_and_appends() {
        use crate::protocol::codec::Codec;
        let ev = ServerEvent::SubscriptionSucceeded {
            channel: "c".into(),
            presence: None,
        };
        assert_eq!(encode(7, &ev), v7::V7Codec.encode(&ev));
        let mut buf = String::from("<sentinel>");
        encode_into(7, &ev, &mut buf);
        assert!(buf.starts_with("<sentinel>"));
        assert_eq!(&buf["<sentinel>".len()..], &encode(7, &ev));
    }

    /// A version outside `MIN..=MAX` must PANIC rather than silently encode
    /// something a client cannot read: `negotiate` validated the range before
    /// any connection reached an encode, so reaching here is a broken invariant,
    /// not a runtime condition to paper over.
    #[test]
    #[should_panic(expected = "outside MIN..=MAX")]
    fn an_unnegotiable_version_panics_rather_than_encoding_silently() {
        let ev = ServerEvent::SubscriptionSucceeded {
            channel: "c".into(),
            presence: None,
        };
        let _ = encode(MAX_PROTOCOL + 2, &ev);
    }

    /// Every version the sink builds frames for must actually be encodable —
    /// `ACTIVE_VERSIONS` and `encode_into`'s arms cannot drift apart without the
    /// fan-out panicking on a live broadcast.
    #[test]
    fn every_active_version_is_encodable() {
        let ev = ServerEvent::SubscriptionSucceeded {
            channel: "c".into(),
            presence: None,
        };
        for &v in ACTIVE_VERSIONS {
            assert!(
                !encode(v, &ev).is_empty(),
                "ACTIVE_VERSIONS lists {v}, which encode_into cannot encode"
            );
        }
    }
}
