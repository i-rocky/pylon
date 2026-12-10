//! HTTP request-head parsing and the RFC 6455 server handshake for the
//! per-core transport.
//!
//! A per-core `mio` worker accepts raw TCP and reads the
//! HTTP request head out of the connection's initial bytes. This module is the
//! pure, socket-free logic that decides what that head *is*:
//!
//! * a WebSocket upgrade (any path — a wrong path still completes the 101 and
//!   is rejected with 4005 "Path not found" by the worker's path parsing) →
//!   [`HeadResult::WsUpgrade`], for which the worker replies with
//!   [`accept_response`] and keeps the connection; or
//! * any other complete HTTP request (the REST API `/apps/...`) →
//!   [`HeadResult::Rest`], which the worker hands off to the tokio/axum control
//!   plane (replaying the consumed head bytes).
//!
//! Everything here is total functions over byte buffers — no sockets, no `mio`,
//! 100% safe Rust (the crate root sets `#![forbid(unsafe_code)]`).

use base64::Engine as _;
use sha1::{Digest, Sha1};

const WS_GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

pub const MAX_HEADERS: usize = 128;

#[derive(Debug, PartialEq)]
pub enum HeadResult {
    WsUpgrade { key: String, path: String },
    Rest { consumed: usize },
    NeedMore,
    TooManyHeaders,
    Bad(&'static str),
}

pub fn read_head(buf: &[u8], max_head_bytes: usize) -> HeadResult {
    if max_head_bytes != 0 && buf.len() > max_head_bytes {
        let head_within_cap = buf[..max_head_bytes].windows(4).any(|w| w == b"\r\n\r\n");
        if !head_within_cap {
            return HeadResult::Bad("request head too large");
        }
    }
    let mut headers = [httparse::EMPTY_HEADER; MAX_HEADERS];
    let mut req = httparse::Request::new(&mut headers);

    let consumed = match req.parse(buf) {
        Ok(httparse::Status::Complete(n)) => n,
        Ok(httparse::Status::Partial) => return HeadResult::NeedMore,
        Err(httparse::Error::TooManyHeaders) => return HeadResult::TooManyHeaders,
        Err(_) => return HeadResult::Bad("malformed http request"),
    };

    let method = req.method.unwrap_or("");
    let path = req.path.unwrap_or("");

    if method != "GET" {
        return HeadResult::Rest { consumed };
    }

    let mut upgrade_ok = false;
    let mut connection_upgrade = false;
    let mut version_ok = false;
    let mut ws_key: Option<String> = None;

    for h in req.headers.iter() {
        if h.name.eq_ignore_ascii_case("upgrade") {
            if header_value_eq_ignore_ascii_case(h.value, b"websocket") {
                upgrade_ok = true;
            }
        } else if h.name.eq_ignore_ascii_case("connection") {
            if connection_contains_upgrade(h.value) {
                connection_upgrade = true;
            }
        } else if h.name.eq_ignore_ascii_case("sec-websocket-version") {
            if header_value_eq_ignore_ascii_case(h.value, b"13") {
                version_ok = true;
            }
        } else if h.name.eq_ignore_ascii_case("sec-websocket-key") {
            if let Ok(v) = std::str::from_utf8(h.value) {
                let trimmed = v.trim();
                if !trimmed.is_empty() {
                    ws_key = Some(trimmed.to_owned());
                }
            }
        }
    }

    match (upgrade_ok, connection_upgrade, version_ok, ws_key) {
        (true, true, true, Some(key)) => HeadResult::WsUpgrade {
            key,
            path: path.to_owned(),
        },
        _ if path.starts_with("/app/") => HeadResult::Bad("invalid websocket upgrade"),
        _ => HeadResult::Rest { consumed },
    }
}

fn header_value_eq_ignore_ascii_case(value: &[u8], expected: &[u8]) -> bool {
    trim_ascii(value).eq_ignore_ascii_case(expected)
}

fn connection_contains_upgrade(value: &[u8]) -> bool {
    let Ok(s) = std::str::from_utf8(value) else {
        return false;
    };
    s.split(',')
        .any(|tok| tok.trim().eq_ignore_ascii_case("upgrade"))
}

fn trim_ascii(mut v: &[u8]) -> &[u8] {
    while let [first, rest @ ..] = v {
        if first.is_ascii_whitespace() {
            v = rest;
        } else {
            break;
        }
    }
    while let [rest @ .., last] = v {
        if last.is_ascii_whitespace() {
            v = rest;
        } else {
            break;
        }
    }
    v
}

pub fn accept_response(ws_key: &str) -> Vec<u8> {
    let mut hasher = Sha1::new();
    hasher.update(ws_key.as_bytes());
    hasher.update(WS_GUID.as_bytes());
    let digest = hasher.finalize();
    let accept = base64::engine::general_purpose::STANDARD.encode(digest);

    format!(
        "HTTP/1.1 101 Switching Protocols\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Accept: {accept}\r\n\
         \r\n"
    )
    .into_bytes()
}

pub fn header_fields_too_large_response() -> Vec<u8> {
    let body = crate::http::error::error_body("Request header fields too large", 431);
    format!(
        "HTTP/1.1 431 Request Header Fields Too Large\r\n\
         Content-Type: application/json\r\n\
         Content-Length: {len}\r\n\
         Connection: close\r\n\
         \r\n\
         {body}",
        len = body.len()
    )
    .into_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A complete `GET /app/app-key` WebSocket upgrade with all required
    /// headers. The `Sec-WebSocket-Key` is the canonical RFC 6455 §1.3 nonce.
    const WS_UPGRADE: &[u8] = b"GET /app/app-key HTTP/1.1\r\n\
        Host: example.com\r\n\
        Upgrade: websocket\r\n\
        Connection: Upgrade\r\n\
        Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
        Sec-WebSocket-Version: 13\r\n\
        \r\n";

    /// Head cap for the parse tests — far above any legitimate head, so the
    /// cap never interferes with the parsing assertions.
    const DEFAULT_TEST_HEAD_CAP: usize = 1 << 20;

    /// G3: a headerless buffer that has grown past the cap is `Bad` (not
    /// `NeedMore`) — the FIRST read crossing the line trips it, whether or not
    /// the bytes so far parse as a partial head.
    #[test]
    fn head_over_the_cap_is_bad_even_when_incomplete() {
        let dribble = vec![b'x'; 1025];
        assert_eq!(
            read_head(&dribble, 1024),
            HeadResult::Bad("request head too large")
        );
        // Exactly AT the cap is still fine (the cap is exclusive: `>`).
        assert_eq!(read_head(&dribble[..1024], 1024), HeadResult::NeedMore);
    }

    /// G3: `0` disables the cap — a giant headerless buffer stays `NeedMore`.
    #[test]
    fn head_cap_zero_disables_the_limit() {
        let dribble = vec![b'x'; 64 * 1024];
        assert_eq!(read_head(&dribble, 0), HeadResult::NeedMore);
    }

    /// G3: a COMPLETE head within the cap parses normally even when the cap is
    /// tight — real handshakes are unaffected.
    #[test]
    fn real_upgrade_parses_under_a_tight_cap() {
        assert_eq!(
            read_head(WS_UPGRADE, WS_UPGRADE.len()),
            HeadResult::WsUpgrade {
                key: "dGhlIHNhbXBsZSBub25jZQ==".to_owned(),
                path: "/app/app-key".to_owned(),
            }
        );
    }

    /// G3: the cap bounds the HEAD, not the buffer — a REST request whose small
    /// head is followed by a huge body must still parse (regression pin for the
    /// REST 413 body-limit path, whose 200 KiB body lands in the same buffer).
    #[test]
    fn large_rest_body_after_a_small_head_is_not_capped() {
        let head = b"POST /apps/app/events HTTP/1.1\r\nHost: x\r\nContent-Length: 204800\r\n\r\n";
        let mut buf = head.to_vec();
        buf.extend_from_slice(vec![b'x'; 200 * 1024].as_slice());
        assert_eq!(
            read_head(&buf, 1024),
            HeadResult::Rest {
                consumed: head.len()
            }
        );
    }

    /// G3: a head whose TERMINATOR sits beyond the cap is over-size even though
    /// it is otherwise well-formed — the giant-complete-head variant of the
    /// slowloris.
    #[test]
    fn giant_complete_head_beyond_the_cap_is_bad() {
        // A syntactically fine head: start line + one header with a huge value,
        // terminator just past the 1024-byte cap.
        let mut buf = b"POST /apps/app/events HTTP/1.1\r\nX-Pad: ".to_vec();
        buf.extend(vec![b'x'; 1100]);
        buf.extend_from_slice(b"\r\n\r\n");
        assert_eq!(
            read_head(&buf, 1024),
            HeadResult::Bad("request head too large")
        );
    }

    /// Build a `GET /metrics` head carrying `n` distinct `X-Pad-{i}` header
    /// fields on top of the mandatory `Host`, terminated by CRLFCRLF.
    fn head_with_headers(n: usize) -> Vec<u8> {
        let mut buf = b"GET /metrics HTTP/1.1\r\nHost: x\r\n".to_vec();
        for i in 0..n {
            buf.extend_from_slice(format!("X-Pad-{i}: v\r\n").as_bytes());
        }
        buf.extend_from_slice(b"\r\n");
        buf
    }

    /// A head with 33 fields — one past the old 32-slot ceiling, which a CDN or
    /// proxy chain clears without being remotely abusive — parses normally
    /// instead of being closed as malformed.
    #[test]
    fn head_past_the_old_thirty_two_slot_ceiling_parses() {
        let req = head_with_headers(33);
        assert_eq!(
            read_head(&req, DEFAULT_TEST_HEAD_CAP),
            HeadResult::Rest {
                consumed: req.len()
            }
        );
    }

    /// The boundary itself: exactly [`MAX_HEADERS`] fields still parses, and one
    /// more is `TooManyHeaders` — NOT `NeedMore` (the head is complete) and NOT
    /// the generic `Bad` (its syntax is fine), so the worker can answer 431
    /// rather than close silently.
    #[test]
    fn over_max_headers_is_its_own_variant() {
        // `Host` occupies one slot, so `MAX_HEADERS - 1` pads fill the array.
        let at_limit = head_with_headers(MAX_HEADERS - 1);
        assert_eq!(
            read_head(&at_limit, DEFAULT_TEST_HEAD_CAP),
            HeadResult::Rest {
                consumed: at_limit.len()
            }
        );
        let over = head_with_headers(MAX_HEADERS);
        assert_eq!(
            read_head(&over, DEFAULT_TEST_HEAD_CAP),
            HeadResult::TooManyHeaders
        );
    }

    /// An over-limit WS upgrade reports the same variant as an over-limit REST
    /// head: once the slots run out there is nothing left to tell them apart,
    /// and both get the 431 rather than a bare FIN.
    #[test]
    fn over_max_headers_on_a_ws_upgrade_is_too_many_headers() {
        let mut req = b"GET /app/app-key HTTP/1.1\r\n\
            Host: example.com\r\n\
            Upgrade: websocket\r\n\
            Connection: Upgrade\r\n\
            Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
            Sec-WebSocket-Version: 13\r\n"
            .to_vec();
        for i in 0..MAX_HEADERS {
            req.extend_from_slice(format!("X-Pad-{i}: v\r\n").as_bytes());
        }
        req.extend_from_slice(b"\r\n");
        assert_eq!(
            read_head(&req, DEFAULT_TEST_HEAD_CAP),
            HeadResult::TooManyHeaders
        );
    }

    /// G3 still wins over the header count: an over-limit head that is ALSO
    /// past the size cap is `Bad("request head too large")`, because the cap is
    /// checked before the parse. The answerable 431 must not become a way to
    /// make the server write to a slowloris.
    #[test]
    fn the_size_cap_is_checked_before_the_header_count() {
        let over = head_with_headers(MAX_HEADERS);
        assert_eq!(
            read_head(&over, 64),
            HeadResult::Bad("request head too large")
        );
    }

    /// The 431 is a complete, parseable HTTP response carrying the same Pusher
    /// JSON error shape (R10) as every other REST error.
    #[test]
    fn header_fields_too_large_response_shape() {
        let resp = header_fields_too_large_response();
        let text = std::str::from_utf8(&resp).unwrap();
        assert!(
            text.starts_with("HTTP/1.1 431 Request Header Fields Too Large\r\n"),
            "bad start line:\n{text}"
        );
        assert!(
            text.contains("Content-Type: application/json\r\n"),
            "missing JSON content type:\n{text}"
        );
        let body = text
            .split_once("\r\n\r\n")
            .expect("blank-line terminator")
            .1;
        assert!(
            text.contains(&format!("Content-Length: {}\r\n", body.len())),
            "content-length does not match the body:\n{text}"
        );
        let json: serde_json::Value = serde_json::from_str(body).expect("body is JSON");
        assert_eq!(json["status"], 431);
        assert_eq!(json["error"], "Request header fields too large");
    }

    /// 1. RFC 6455 §1.3 canonical accept Known-Answer-Test.
    #[test]
    fn accept_response_rfc6455_kat() {
        let resp = accept_response("dGhlIHNhbXBsZSBub25jZQ==");
        let text = std::str::from_utf8(&resp).unwrap();
        assert!(
            text.contains("Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n"),
            "response did not contain the canonical RFC 6455 accept value:\n{text}"
        );
    }

    /// 2. A full WS upgrade parses to `WsUpgrade` with the key and path.
    #[test]
    fn parses_ws_upgrade() {
        assert_eq!(
            read_head(WS_UPGRADE, DEFAULT_TEST_HEAD_CAP),
            HeadResult::WsUpgrade {
                key: "dGhlIHNhbXBsZSBub25jZQ==".to_owned(),
                path: "/app/app-key".to_owned(),
            }
        );
    }

    /// 3. A complete non-WS request is `Rest { consumed: <head len> }`.
    #[test]
    fn parses_rest_request() {
        let req = b"POST /apps/app/events HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\n\r\n";
        assert_eq!(
            read_head(req, DEFAULT_TEST_HEAD_CAP),
            HeadResult::Rest {
                consumed: req.len()
            }
        );
    }

    /// 3b. A WS upgrade to a path outside `/app/{key}` is STILL a `WsUpgrade`:
    /// the 101 completes and the worker rejects the path with 4005 (Pusher
    /// parity) — the client asked for a WebSocket, so it gets a
    /// protocol-level rejection, not a REST handoff.
    #[test]
    fn ws_upgrade_off_app_path_still_upgrades() {
        let req = b"GET /nope/?protocol=7 HTTP/1.1\r\n\
            Host: example.com\r\n\
            Upgrade: websocket\r\n\
            Connection: Upgrade\r\n\
            Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
            Sec-WebSocket-Version: 13\r\n\
            \r\n";
        assert_eq!(
            read_head(req, DEFAULT_TEST_HEAD_CAP),
            HeadResult::WsUpgrade {
                key: "dGhlIHNhbXBsZSBub25jZQ==".to_owned(),
                path: "/nope/?protocol=7".to_owned(),
            }
        );
    }

    /// 3c. A plain GET (no complete WS-upgrade header set) to a non-`/app/`
    /// path stays REST — health checks / metrics probes are unaffected by the
    /// 4005 path rejection.
    #[test]
    fn plain_get_off_app_path_is_rest() {
        let req = b"GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n";
        assert_eq!(
            read_head(req, DEFAULT_TEST_HEAD_CAP),
            HeadResult::Rest {
                consumed: req.len()
            }
        );
    }

    /// 4. A head truncated before CRLFCRLF is `NeedMore`.
    #[test]
    fn incomplete_head_needs_more() {
        // Drop the terminating CRLFCRLF (and the last header is incomplete).
        let truncated = b"GET /app/app-key HTTP/1.1\r\n\
            Host: example.com\r\n\
            Upgrade: websocket\r\n\
            Connection: Upgrade\r\n";
        assert_eq!(
            read_head(truncated, DEFAULT_TEST_HEAD_CAP),
            HeadResult::NeedMore
        );
    }

    /// 5. `GET /app/` with a missing `Sec-WebSocket-Key` is a bad upgrade.
    #[test]
    fn missing_ws_key_is_bad() {
        let req = b"GET /app/app-key HTTP/1.1\r\n\
            Host: example.com\r\n\
            Upgrade: websocket\r\n\
            Connection: Upgrade\r\n\
            Sec-WebSocket-Version: 13\r\n\
            \r\n";
        assert_eq!(
            read_head(req, DEFAULT_TEST_HEAD_CAP),
            HeadResult::Bad("invalid websocket upgrade")
        );
    }

    /// 6. Header names *and* values compare case-insensitively, and the
    ///    `Connection` token list is searched for `upgrade`.
    #[test]
    fn case_insensitive_headers_parse() {
        let req = b"GET /app/app-key HTTP/1.1\r\n\
            Host: example.com\r\n\
            upgrade: WebSocket\r\n\
            connection: keep-alive, Upgrade\r\n\
            Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
            Sec-WebSocket-Version: 13\r\n\
            \r\n";
        assert_eq!(
            read_head(req, DEFAULT_TEST_HEAD_CAP),
            HeadResult::WsUpgrade {
                key: "dGhlIHNhbXBsZSBub25jZQ==".to_owned(),
                path: "/app/app-key".to_owned(),
            }
        );
    }

    /// 7. The 101 response has the exact RFC 6455 shape (correct start line and
    ///    a blank-line terminator).
    #[test]
    fn response_shape_is_well_formed() {
        let resp = accept_response("dGhlIHNhbXBsZSBub25jZQ==");
        let text = std::str::from_utf8(&resp).unwrap();
        assert!(
            text.starts_with("HTTP/1.1 101 Switching Protocols\r\n"),
            "bad start line:\n{text}"
        );
        assert!(text.ends_with("\r\n\r\n"), "bad terminator:\n{text}");
    }
}
