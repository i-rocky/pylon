use super::*;
use crate::transport::fanout::{BroadcastMsg, SaturationFlag, WorkerSlot};
use futures_util::{SinkExt, StreamExt};
use std::sync::atomic::AtomicBool;
use tokio_tungstenite::tungstenite::Message;

/// Reserve a free port via a throwaway std listener, then drop it. The OS
/// won't immediately hand the same port to a different process, so the
/// worker re-binding it moments later is race-free in practice.
fn free_port() -> u16 {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().port()
}

/// A plain-TCP `Mode::Echo` worker config for tests.
fn echo_worker_config(addr: std::net::SocketAddr) -> WorkerConfig {
    WorkerConfig {
        addr,
        max_payload: 1 << 20,
        max_message_bytes: 1 << 20,
        max_head_bytes: 16_384,
        handshake_timeout_ms: 10_000,
        high_water: 1 << 20,
        mode: Mode::Echo,
        rest_handoff: None,
        worker_id: 0,
        broadcast: None,
        per_worker_budget: 0,
        inflight_slot: None,
        accepted_slot: None,
        codel_dropped_slot: None,
        drophead_dropped_slot: None,
        mailbox_dropped_slot: None,
        frame_limited_slot: None,
        accept_limited_slot: None,
        handshake_timeout_slot: None,
        max_frames_per_second: 0,
        max_frames_burst: 0,
        max_accepts_per_second: 0,
        codel: crate::transport::conn::CodelParams::DISABLED,
        budget_factor: None,
        shutdown_grace_ms: 0,
        tls: None,
    }
}

/// Spawn the worker on its own OS thread bound to `addr` in [`Mode::Echo`],
/// returning the shutdown flag and the join handle.
fn spawn_worker(addr: std::net::SocketAddr) -> (Arc<AtomicBool>, std::thread::JoinHandle<()>) {
    let shutdown = Arc::new(AtomicBool::new(false));
    let sd = shutdown.clone();
    let handle = std::thread::spawn(move || {
        run(echo_worker_config(addr), sd).expect("worker run failed");
    });
    (shutdown, handle)
}

/// Block until the listener signals the readiness `run` only ever calls
/// [`accept_ready`] under: a peer sitting in the accept queue, rather than
/// a `connect` that has merely returned on the client's side.
fn await_listener_readable(poll: &mut Poll) {
    let mut events = Events::with_capacity(4);
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        poll.poll(&mut events, Some(Duration::from_millis(50)))
            .unwrap();
        if events.iter().any(|e| e.token() == LISTENER) {
            return;
        }
    }
    panic!("listener never reported a pending connection");
}

/// F3 (Nagle): `accept_ready` must disable Nagle on every accepted socket.
/// The server-side socket isn't reachable through a client connection (the
/// client only sees its own half), and a loopback ping/pong latency
/// assertion is probabilistic, so this asserts the option observably on the
/// accepted stream itself, driven through the real accept path.
#[test]
fn accept_ready_sets_nodelay_on_accepted_socket() {
    let std_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    // `mio::net::TcpListener::from_std` expects a listener already in
    // nonblocking mode (as `reuseport_listener` arms it) — otherwise the
    // drain loop's trailing `accept()` would block forever.
    std_listener.set_nonblocking(true).unwrap();
    let addr = std_listener.local_addr().unwrap();
    let mut listener = TcpListener::from_std(std_listener);

    let mut poll = Poll::new().unwrap();
    poll.registry()
        .register(&mut listener, LISTENER, Interest::READABLE)
        .unwrap();
    let _client = std::net::TcpStream::connect(addr).unwrap();
    await_listener_readable(&mut poll);

    let mut conns = slab::Slab::new();
    let mut wheel = TimerWheel::new();
    let cfg = echo_worker_config(addr);

    let accepted = accept_ready(
        &poll,
        &mut listener,
        &mut conns,
        &cfg,
        crate::transport::conn::CodelParams::DISABLED,
        &mut wheel,
        None,
        0,
        &mut crate::rate::TokenBucket::new(0, 0),
    );
    assert_eq!(accepted, 1);
    assert_eq!(conns.len(), 1);
    let entry = conns.iter_mut().next().unwrap().1;
    assert!(
        entry.conn.stream_mut().nodelay().unwrap(),
        "accepted socket must have TCP_NODELAY set (F3)"
    );
}

/// THE GATE: a real `tokio-tungstenite` client completes the RFC 6455
/// handshake against the worker and gets its text frame echoed back.
#[tokio::test]
async fn worker_handshakes_and_echoes() {
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let (shutdown, handle) = spawn_worker(addr);

    // Give the worker a moment to bind before the client connects.
    tokio::time::sleep(Duration::from_millis(150)).await;

    let url = format!("ws://127.0.0.1:{port}/app/app-key");
    let (mut ws, _resp) = tokio_tungstenite::connect_async(url)
        .await
        .expect("ws connect/handshake");

    ws.send(Message::Text("hello".into()))
        .await
        .expect("send text");

    let msg = tokio::time::timeout(Duration::from_secs(5), ws.next())
        .await
        .expect("echo within 5s")
        .expect("stream not ended")
        .expect("frame ok");
    assert_eq!(msg.into_text().unwrap(), "hello");

    // A ping must be answered with a pong carrying the same payload.
    ws.send(Message::Ping(b"ping-payload".as_slice().into()))
        .await
        .expect("send ping");
    // tungstenite auto-responds to pongs at the protocol layer, so drive the
    // stream until we observe the pong (or our own buffered messages).
    let pong = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match ws.next().await {
                Some(Ok(Message::Pong(p))) => return Some(p),
                Some(Ok(_)) => continue,
                _ => return None,
            }
        }
    })
    .await
    .expect("pong within 5s");
    assert_eq!(pong.as_deref(), Some(&b"ping-payload"[..]));

    shutdown.store(true, Ordering::SeqCst);
    handle.join().unwrap();
}

/// A second connection on the same worker also handshakes and echoes,
/// exercising the slab's multi-connection path (distinct tokens).
#[tokio::test]
async fn worker_handles_multiple_connections() {
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let (shutdown, handle) = spawn_worker(addr);
    tokio::time::sleep(Duration::from_millis(150)).await;

    let url = format!("ws://127.0.0.1:{port}/app/app-key");
    let (mut a, _) = tokio_tungstenite::connect_async(url.clone())
        .await
        .expect("connect a");
    let (mut b, _) = tokio_tungstenite::connect_async(url)
        .await
        .expect("connect b");

    a.send(Message::Text("aaa".into())).await.unwrap();
    b.send(Message::Text("bbb".into())).await.unwrap();

    let ma = tokio::time::timeout(Duration::from_secs(5), a.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let mb = tokio::time::timeout(Duration::from_secs(5), b.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(ma.into_text().unwrap(), "aaa");
    assert_eq!(mb.into_text().unwrap(), "bbb");

    shutdown.store(true, Ordering::SeqCst);
    handle.join().unwrap();
}

#[test]
fn parse_app_path_extracts_key_protocol_and_version() {
    assert_eq!(
        parse_app_path("/app/app-key?protocol=7&version=7.4.1"),
        (
            Some("app-key".to_string()),
            Some("7".to_string()),
            Some("7.4.1".to_string())
        )
    );
    assert_eq!(
        parse_app_path("/app/app-key"),
        (Some("app-key".to_string()), None, None)
    );
    assert_eq!(
        parse_app_path("/app/k?foo=1&protocol=7&version=8.2.0&bar=2"),
        (
            Some("k".to_string()),
            Some("7".to_string()),
            Some("8.2.0".to_string())
        )
    );
    // `version` without `protocol` (the inference path's input shape).
    assert_eq!(
        parse_app_path("/app/k?version=7.4.1"),
        (Some("k".to_string()), None, Some("7.4.1".to_string()))
    );
}

#[test]
fn parse_app_path_rejects_non_app_shapes_with_none() {
    // No `/app/` prefix → 4005, not an empty-key app lookup (4001).
    assert_eq!(
        parse_app_path("/nope/?protocol=7"),
        (None, Some("7".to_string()), None)
    );
    // Empty key → 4005.
    assert_eq!(
        parse_app_path("/app/?protocol=7"),
        (None, Some("7".to_string()), None)
    );
    // Multi-segment key (a `/` inside the key) → 4005.
    assert_eq!(
        parse_app_path("/app/a/b?protocol=7"),
        (None, Some("7".to_string()), None)
    );
    // No path at all → 4005.
    assert_eq!(parse_app_path("/"), (None, None, None));
}

// ---- G2: TLS handshake flight blocked on a full send buffer ---------------

/// The WS upgrade head the raw TLS client sends once its TLS handshake is
/// complete (RFC 6455 §4.2.1 sample key).
const G2_UPGRADE_HEAD: &str = "GET /app/g2-key?protocol=7 HTTP/1.1\r\n\
    Host: localhost\r\n\
    Upgrade: websocket\r\n\
    Connection: Upgrade\r\n\
    Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
    Sec-WebSocket-Version: 13\r\n\
    \r\n";

/// THE G2 SCENARIO, driven through the REAL worker handlers: a TLS client
/// with a tiny receive window lets the server's ServerHello flight (a
/// deliberately bloated certificate) fill every socket buffer
/// mid-handshake, so `drain_head_bytes` exits with `tls.wants_write()`
/// still true. Pre-fix nothing re-armed `WRITABLE` — connections register
/// READABLE-only at accept — so the flight was never completed and the
/// handshake hung forever (a zero-window client pins it). This test runs
/// the worker's own event dispatch (`handle_readable` / `handle_writable`)
/// over a real `mio::Poll` and asserts the handshake — and the WS 101
/// upgrade behind it — completes within a bounded wait once the client
/// starts draining.
///
/// Forced at this level rather than in `tests/tls.rs` because a real
/// server's accepted socket keeps the kernel-default `SO_SNDBUF` (128 KiB
/// on this macOS loopback, auto-growing), which a TLS flight can never
/// exceed: rustls caps inbound handshake messages at 64 KiB, so even a
/// maximally bloated flight always fits and the write never blocks.
/// Shrinking the accepted socket's `SO_SNDBUF` from the test process is
/// impossible (the accept happens inside the worker), so the deterministic
/// reproduction needs a socket pair the test owns — driven here through the
/// production handlers.
#[test]
fn tls_handshake_completes_when_flight_write_blocks() {
    use crate::transport::conn::tls_test_support as tlsup;
    use std::io::Read as _;

    let (server_stream, mut client_sock) = tlsup::pair_tiny_tls();
    let (server_cfg, cert_der) = tlsup::bloated_server_config();
    let tls = rustls::server::ServerConnection::new(server_cfg).unwrap();
    let mut conn = Connection::new_tls(server_stream, Box::new(tls), 1 << 20);
    let mut client = tlsup::tls_client(&cert_der);

    // Real poll + slab entry, registered READABLE-only exactly as
    // `accept_ready` does (mirrors the worker-loop preconditions of G2).
    let mut poll = Poll::new().unwrap();
    let mut events = Events::with_capacity(16);
    let mut conns: slab::Slab<Entry> = slab::Slab::new();
    let vacant = conns.vacant_entry();
    let key = vacant.key();
    poll.registry()
        .register(conn.stream_mut(), Token(key), Interest::READABLE)
        .unwrap();
    vacant.insert(Entry {
        conn,
        inbuf: BytesMut::new(),
        token: Token(key),
        session: None,
        fragment: None,
        pending_establish: None,
        frames: crate::rate::TokenBucket::new(0, 0),
    });

    // Echo-mode worker config + the notifier plumbing handle_handshake
    // needs (unused on the happy path, but part of its signature).
    let cfg = WorkerConfig {
        addr: "127.0.0.1:0".parse().unwrap(),
        max_payload: 1 << 20,
        max_message_bytes: 1 << 20,
        max_head_bytes: 16_384,
        handshake_timeout_ms: 10_000,
        high_water: 1 << 20,
        mode: Mode::Echo,
        rest_handoff: None,
        worker_id: 0,
        broadcast: None,
        per_worker_budget: 0,
        inflight_slot: None,
        accepted_slot: None,
        codel_dropped_slot: None,
        drophead_dropped_slot: None,
        mailbox_dropped_slot: None,
        frame_limited_slot: None,
        accept_limited_slot: None,
        handshake_timeout_slot: None,
        max_frames_per_second: 0,
        max_frames_burst: 0,
        max_accepts_per_second: 0,
        codel: crate::transport::conn::CodelParams::DISABLED,
        budget_factor: None,
        shutdown_grace_ms: 0,
        tls: None,
    };
    let (dirty_tx, _dirty_rx) = std::sync::mpsc::channel::<usize>();
    let mailbox_waker = Arc::new(mio::Waker::new(poll.registry(), WORKER_WAKER).unwrap());
    let (resolved_tx, _resolved_rx) = std::sync::mpsc::channel::<ResolvedApp>();
    let mut next_gen = 0u64;
    let mut wheel = TimerWheel::with_timeouts(0, 0);

    // The client writes its ClientHello (small — the bloated SAN list is
    // only in the server's certificate).
    while client.wants_write() {
        client.write_tls(&mut client_sock).unwrap();
    }

    // Drive exactly like `run`'s event loop: readable → handle_readable,
    // writable → handle_writable; pump the raw client between polls.
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut writable_drives = 0usize;
    let mut sent_head = false;
    let mut plaintext = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        assert!(
            Instant::now() < deadline,
            "blocked TLS handshake never completed: the mid-flight write was \
             never re-driven (G2: WRITABLE not armed in Handshaking state)"
        );
        poll.poll(&mut events, Some(Duration::from_millis(5)))
            .unwrap();
        for ev in events.iter() {
            if ev.token() == WORKER_WAKER {
                continue;
            }
            let k = ev.token().0;
            if ev.is_readable() {
                let action = handle_readable(
                    &poll,
                    &mut conns,
                    k,
                    &cfg,
                    0,
                    &dirty_tx,
                    &mailbox_waker,
                    &resolved_tx,
                    &mut next_gen,
                    &mut wheel,
                );
                assert_ne!(action, Action::Close, "handshake readable handling");
            }
            if ev.is_writable() && conns.contains(k) {
                writable_drives += 1;
                let action = handle_writable(
                    &poll,
                    &mut conns,
                    k,
                    &cfg,
                    0,
                    &dirty_tx,
                    &mailbox_waker,
                    &resolved_tx,
                    &mut next_gen,
                    &mut wheel,
                );
                assert_ne!(action, Action::Close, "handshake writable handling");
            }
        }
        // Pump the raw client: ingest ciphertext, run TLS, send its flight.
        tlsup::pump_client(&mut client, &mut client_sock);
        // TLS done → send the WS upgrade head as TLS application data.
        if !client.is_handshaking() && !sent_head {
            use std::io::Write as _;
            client
                .writer()
                .write_all(G2_UPGRADE_HEAD.as_bytes())
                .expect("queue WS upgrade head");
            sent_head = true;
        }
        // Collect any server plaintext (the 101 response).
        loop {
            match client.reader().read(&mut chunk) {
                Ok(0) => break,
                Ok(n) => plaintext.extend_from_slice(&chunk[..n]),
                Err(ref e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(ref e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => panic!("client plaintext read failed: {e}"),
            }
        }
        if sent_head && plaintext.starts_with(b"HTTP/1.1 101") {
            break;
        }
        std::thread::sleep(Duration::from_millis(1));
    }

    assert!(
        writable_drives > 0,
        "the blocked flight must be completed by writable-event drives"
    );
    assert_eq!(conns[key].conn.state, ConnState::Open);
    assert!(
        !conns[key].conn.writable_armed(),
        "WRITABLE interest cleared once the flight + 101 drained"
    );
}

// ---- U3 / Task 7.3: per-version sink frames (two-version fixture) ---------

/// The fixture's connection table: the same `ConnIndex` shape the
/// fan-out bench drives (a slab of `Open` connections — the seam the
/// production `slab::Slab<Entry>` impl resolves with its session check).
struct FixtureConns {
    slab: slab::Slab<Connection>,
}

impl ConnIndex for FixtureConns {
    fn open_conn(&mut self, token: usize) -> Option<&mut Connection> {
        let conn = self.slab.get_mut(token)?;
        (conn.state == ConnState::Open).then_some(conn)
    }
}

/// One accepted loopback socket wrapped as a `Connection` (the bench's
/// setup shape, minus the port-pool concerns of 100k scales): connect,
/// accept, nonblocking, mio. Returns (connection, client half) so the
/// test can read the bytes the drain actually flushed to the subscriber.
fn fixture_conn(listener: &std::net::TcpListener) -> (Connection, std::net::TcpStream) {
    use std::os::fd::OwnedFd;
    let client = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (accepted, _) = listener.accept().unwrap();
    accepted.set_nonblocking(true).unwrap();
    let mut conn = Connection::new(mio::net::TcpStream::from(OwnedFd::from(accepted)), 1 << 20);
    conn.state = ConnState::Open; // model an established session
    (conn, client)
}

/// The finished WS frame for `event` at `version` — exactly what
/// `fanout::frames_for` builds per slot (encode through the wire seam,
/// wrap with the shared framing helper), reconstructed here so the
/// assertion is over EXPECTED bytes, not the builder's own output.
fn expected_frame(version: u8, event: &ServerEvent) -> Bytes {
    let json = crate::protocol::wire::encode(version, event);
    let mut buf = BytesMut::new();
    frame::encode_text(&mut buf, json.as_bytes());
    buf.freeze()
}

/// U3 / Task 7.3 fixture: TWO subscribers with DIFFERENT negotiated
/// protocol versions on the SAME broadcast each receive THEIR version's
/// frame bytes.
///
/// The two-version world is built the test-safe way: the sink's frame
/// builder is parameterized by the version list, so the fixture passes a
/// LOCAL `&[7, 8]` slice (production passes `wire::ACTIVE_VERSIONS`) —
/// no global `ACTIVE_VERSIONS` override, no state to leak across tests.
/// Version 8 is a `#[cfg(test)]` wire arm whose bytes differ
/// deterministically from v7's (`[8,<v7 json>]`), so a wrong-slot
/// delivery cannot pass by aliasing.
///
/// Delivery is asserted END TO END: after the drain, each connection is
/// flushed and the exact bytes on each subscriber's socket must equal
/// that subscriber's version's frame — and the two must differ.
#[test]
fn drain_delivers_each_subscriber_its_negotiated_versions_frame() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let (conn7, client7) = fixture_conn(&listener);
    let (conn8, client8) = fixture_conn(&listener);

    let mut conns = FixtureConns {
        slab: slab::Slab::new(),
    };
    let token7 = conns.slab.insert(conn7);
    let token8 = conns.slab.insert(conn8);

    // The worker's single-layout subscriber index: `(app, channel) →
    // socket_id → (slab token, negotiated version)`. One subscriber
    // negotiated v7, the other the test v8 — the entry values carry the
    // tokens the fixture's slab assigned.
    let sid7 = SocketId::generate();
    let sid8 = SocketId::generate();
    let app: Arc<str> = Arc::from("app");
    let channel: Arc<str> = Arc::from("presence-room-42");
    let mut local_subs: LocalSubs = HashMap::new();
    let mut subs: HashMap<SocketId, (usize, u8)> = HashMap::new();
    subs.insert(sid7, (token7, 7));
    subs.insert(sid8, (token8, 8));
    local_subs.insert((app.clone(), channel.clone()), subs);

    let event = ServerEvent::ChannelEvent {
        channel: "presence-room-42".to_string(),
        event: "client-message".to_string(),
        data: serde_json::json!({"msg": "per-version fan-out"}),
        user_id: None,
    };

    // The production builder over a TWO-version list (test-only; the
    // production call site passes `wire::ACTIVE_VERSIONS`).
    let frames = crate::transport::fanout::frames_for(&[7, 8], &event);
    // Fixture precondition: the two versions' frames are distinct bytes
    // (otherwise the delivery assertion could pass on the wrong slot).
    assert_ne!(frames[0].1, frames[1].1);

    let (tx, rx) = std::sync::mpsc::sync_channel(4);
    tx.send(crate::transport::fanout::BroadcastMsg {
        app,
        channel,
        frames,
        except: None,
    })
    .unwrap();
    drop(tx);

    let mut touched: HashSet<usize> = HashSet::new();
    let mut inflight: u64 = 0;
    let mut outbound: u64 = 0;
    let mut drophead: u64 = 0;
    drain_broadcast_inbox(
        &rx,
        &local_subs,
        &mut conns,
        64 << 20, // Normal band: every subscriber delivered
        &mut inflight,
        &mut outbound,
        &mut drophead,
        None,
        1,
        &mut touched,
        &HashSet::new(),
    );
    assert_eq!(touched.len(), 2, "both subscribers queued onto");

    // Flush + read each subscriber's socket: the EXACT frame bytes of
    // that subscriber's negotiated version, and nothing else.
    let expect7 = expected_frame(7, &event);
    let expect8 = expected_frame(8, &event);
    for (token, mut client, expect) in [(token7, client7, &expect7), (token8, client8, &expect8)] {
        let conn = conns.slab.get_mut(token).unwrap();
        assert_eq!(conn.flush(1), WriteStatus::Drained, "loopback flush");
        let mut got = vec![0u8; expect.len()];
        use std::io::Read as _;
        client
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        client.read_exact(&mut got).expect("read flushed frame");
        assert_eq!(&got[..], &expect[..], "subscriber's own version frame");
    }
}

/// A `BroadcastMsg` carrying no frames is skipped, not indexed into.
/// `frames_for` returns an empty vec for an empty version list, and both
/// it and the drain are public seams, so an empty `frames` must not take
/// the whole core's connection set down with it.
///
/// A second, normal message on the SAME channel and subscriber follows it
/// through the same drain: its delivery is what proves the empty message
/// really did reach a live, deliverable subscriber rather than being
/// skipped by an unwired fixture.
#[test]
fn drain_skips_a_broadcast_with_no_frames() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let (conn, mut client) = fixture_conn(&listener);

    let mut conns = FixtureConns {
        slab: slab::Slab::new(),
    };
    let token = conns.slab.insert(conn);

    let app: Arc<str> = Arc::from("app");
    let channel: Arc<str> = Arc::from("room-1");
    let mut local_subs: LocalSubs = HashMap::new();
    let mut subs: HashMap<SocketId, (usize, u8)> = HashMap::new();
    subs.insert(SocketId::generate(), (token, 7));
    local_subs.insert((app.clone(), channel.clone()), subs);

    let event = ServerEvent::ChannelEvent {
        channel: "room-1".to_string(),
        event: "client-message".to_string(),
        data: serde_json::json!({"msg": "after the empty one"}),
        user_id: None,
    };

    let (tx, rx) = std::sync::mpsc::sync_channel(4);
    tx.send(crate::transport::fanout::BroadcastMsg {
        app: app.clone(),
        channel: channel.clone(),
        frames: Vec::new(),
        except: None,
    })
    .unwrap();
    tx.send(crate::transport::fanout::BroadcastMsg {
        app,
        channel,
        frames: crate::transport::fanout::frames_for(&[7], &event),
        except: None,
    })
    .unwrap();
    drop(tx);

    let mut touched: HashSet<usize> = HashSet::new();
    let mut inflight: u64 = 0;
    let mut outbound: u64 = 0;
    let mut drophead: u64 = 0;
    drain_broadcast_inbox(
        &rx,
        &local_subs,
        &mut conns,
        64 << 20,
        &mut inflight,
        &mut outbound,
        &mut drophead,
        None,
        1,
        &mut touched,
        &HashSet::new(),
    );

    assert_eq!(touched, HashSet::from([token]), "only the framed message");
    let expect = expected_frame(7, &event);
    assert_eq!(
        inflight,
        expect.len() as u64,
        "the empty message queued nothing"
    );

    let conn = conns.slab.get_mut(token).unwrap();
    assert_eq!(conn.flush(1), WriteStatus::Drained, "loopback flush");
    let mut got = vec![0u8; expect.len()];
    use std::io::Read as _;
    client
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    client.read_exact(&mut got).expect("read flushed frame");
    assert_eq!(&got[..], &expect[..], "exactly the one framed broadcast");
}

// ---- Issue #48: the two saturation producers have separate lifetimes ------

/// One fixture worker: the sink slot it OWNS (carrying its budget bit), the
/// hand-off inbox it drains, and `subs` subscribers on one channel that
/// never read — so everything queued onto them stays queued.
struct FixtureWorker {
    slot: Arc<WorkerSlot>,
    rx: std::sync::mpsc::Receiver<BroadcastMsg>,
    conns: FixtureConns,
    local_subs: LocalSubs,
    app: Arc<str>,
    channel: Arc<str>,
    inflight: u64,
    _clients: Vec<std::net::TcpStream>,
}

impl FixtureWorker {
    fn new(listener: &std::net::TcpListener, subs: usize) -> Self {
        let mut conns = FixtureConns {
            slab: slab::Slab::new(),
        };
        let mut clients = Vec::with_capacity(subs);
        let mut subscribers: HashMap<SocketId, (usize, u8)> = HashMap::new();
        for _ in 0..subs {
            let (conn, client) = fixture_conn(listener);
            let token = conns.slab.insert(conn);
            subscribers.insert(SocketId::generate(), (token, 7));
            clients.push(client);
        }
        let app: Arc<str> = Arc::from("app");
        let channel: Arc<str> = Arc::from("budget-chan");
        let mut local_subs: LocalSubs = HashMap::new();
        local_subs.insert((app.clone(), channel.clone()), subscribers);
        let (tx, rx) = std::sync::mpsc::sync_channel(8);
        Self {
            slot: Arc::new(WorkerSlot {
                tx,
                waker: std::sync::OnceLock::new(),
                dropped: AtomicU64::new(0),
                budget_saturated: AtomicBool::new(false),
                inbox_full: AtomicBool::new(false),
            }),
            rx,
            conns,
            local_subs,
            app,
            channel,
            inflight: 0,
            _clients: clients,
        }
    }

    /// Hand this worker one broadcast, returning the framed byte length —
    /// exactly what ONE subscriber's enqueue adds to `inflight`.
    fn publish(&self) -> u64 {
        let frames = crate::transport::fanout::frames_for(
            &[7],
            &ServerEvent::ChannelEvent {
                channel: self.channel.to_string(),
                event: "flood".to_string(),
                data: serde_json::json!({"pad": "0123456789abcdef"}),
                user_id: None,
            },
        );
        let len = frames[0].1.len() as u64;
        self.slot
            .tx
            .send(BroadcastMsg {
                app: self.app.clone(),
                channel: self.channel.clone(),
                frames,
                except: None,
            })
            .unwrap();
        len
    }

    /// One worker-loop pass: drain the inbox to empty, then run the SAME
    /// post-drain flag maintenance the real loop runs.
    fn loop_pass(&mut self, flag: &SaturationFlag, budget: u64) {
        let mut touched: HashSet<usize> = HashSet::new();
        let mut outbound: u64 = 0;
        let mut drophead: u64 = 0;
        drain_broadcast_inbox(
            &self.rx,
            &self.local_subs,
            &mut self.conns,
            budget,
            &mut self.inflight,
            &mut outbound,
            &mut drophead,
            Some(&self.slot.budget_saturated),
            1,
            &mut touched,
            &HashSet::new(),
        );
        flag.clear_inbox_full();
        update_budget_pressure(&self.slot.budget_saturated, self.inflight, budget);
    }
}

fn flag_over(slots: Vec<Arc<WorkerSlot>>) -> SaturationFlag {
    let flag = SaturationFlag::default();
    flag.bind_workers(Arc::new(slots));
    flag
}

/// Issue #48: a worker that blows its byte budget mid-fan-out must still
/// read as saturated to an ADMISSION-PATH consumer AFTER the drain returns.
/// The pre-fix code set the shared bit inside the drain and stored `false`
/// over it on the very next statement, so no consumer could ever observe it.
#[test]
fn budget_saturation_is_observable_after_the_drain_returns() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mut w = FixtureWorker::new(&listener, 3);
    let flag = flag_over(vec![w.slot.clone()]);

    // One frame's worth of budget: the first subscriber's enqueue puts the
    // worker AT 100%, so the rest of the fan-out classifies `Saturated`.
    let budget = w.publish();
    w.loop_pass(&flag, budget);

    assert!(
        w.inflight >= budget,
        "the fan-out must have blown the budget"
    );
    assert!(
        flag.is_saturated(),
        "budget pressure must survive the drain that observed it"
    );
}

/// Issue #48, the cross-worker stomp: the flag is node-wide, so a SECOND
/// worker completing a trivially-empty drain used to clear what the first
/// had just set. Each worker now owns its own bit.
#[test]
fn an_idle_workers_drain_cannot_clear_another_workers_pressure() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mut busy = FixtureWorker::new(&listener, 3);
    let mut idle = FixtureWorker::new(&listener, 0);
    let flag = flag_over(vec![busy.slot.clone(), idle.slot.clone()]);

    let budget = busy.publish();
    busy.loop_pass(&flag, budget);
    assert!(flag.is_saturated());

    // The idle worker's loop pass: empty inbox, zero inflight, nothing owed.
    idle.loop_pass(&flag, budget);
    assert_eq!(idle.inflight, 0);
    assert!(
        flag.is_saturated(),
        "an idle worker's drain must not clear another worker's budget pressure"
    );
}

/// Producer 1 is unchanged: a publisher's full hand-off raises the
/// inbox-full half, and a drain to empty releases it.
#[test]
fn inbox_full_still_clears_once_the_inbox_drains_empty() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mut w = FixtureWorker::new(&listener, 1);
    let flag = flag_over(vec![w.slot.clone()]);

    flag.set_inbox_full();
    assert!(flag.is_saturated());

    // A budget nothing here can reach keeps producer 2 out of the verdict.
    w.publish();
    w.loop_pass(&flag, 64 << 20);
    assert!(
        !flag.is_saturated(),
        "a drain to empty must release the inbox-full half"
    );
}

// ---- #58 / #60: fragmented-TEXT reassembly bounds + byte accounting ------

/// A slab entry over a real registered loopback socket, without a session:
/// enough to drive the fragmentation state machine, which touches `conn`
/// only for the reassembly accounting. `_client` keeps the peer end alive.
struct FragmentFixture {
    poll: Poll,
    entry: Entry,
    _client: std::net::TcpStream,
}

fn fragment_fixture() -> FragmentFixture {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let client = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (server, _) = listener.accept().unwrap();
    server.set_nonblocking(true).unwrap();
    let mut conn = Connection::new(mio::net::TcpStream::from_std(server), 1 << 20);
    let poll = Poll::new().unwrap();
    poll.registry()
        .register(conn.stream_mut(), Token(0), Interest::READABLE)
        .unwrap();
    FragmentFixture {
        poll,
        entry: Entry {
            conn,
            inbuf: BytesMut::new(),
            token: Token(0),
            session: None,
            fragment: None,
            pending_establish: None,
            frames: crate::rate::TokenBucket::new(0, 0),
        },
        _client: client,
    }
}

impl FragmentFixture {
    fn feed(&mut self, opcode: OpCode, fin: bool, payload: Vec<u8>, cap: usize) -> Action {
        let f = frame::Frame {
            fin,
            opcode,
            payload: bytes::Bytes::from(payload),
        };
        dispatch_frames(&self.poll, &mut self.entry, vec![f], cap, 0)
    }
}

/// Issue #58: an opening fragment over the per-message cap must never be
/// buffered. Pre-fix it was copied wholesale onto the entry (bounded only by
/// the 1 MiB per-frame ceiling) and billed to nothing.
#[test]
fn an_oversize_first_text_fragment_buffers_nothing() {
    let mut fx = fragment_fixture();

    let action = fx.feed(OpCode::Text, false, vec![b'x'; 64 * 1024], 1024);

    assert_eq!(action, Action::Keep);
    assert!(matches!(fx.entry.fragment, Some(Fragment::Oversize)));
    assert_eq!(fx.entry.conn.reassembly_bytes(), 0);
    assert_eq!(fx.entry.conn.take_inflight_delta(), 0);
}

/// Issue #58, the memory pin: a peer opens an oversize message and keeps
/// feeding it without ever setting FIN. Nothing accumulates across the
/// fragments, and the connection is never closed.
#[test]
fn an_unfinished_oversize_message_accumulates_nothing() {
    let mut fx = fragment_fixture();
    fx.feed(OpCode::Text, false, vec![b'x'; 64 * 1024], 1024);

    for _ in 0..64 {
        assert_eq!(
            fx.feed(OpCode::Continuation, false, vec![b'x'; 64 * 1024], 1024),
            Action::Keep
        );
        assert_eq!(fx.entry.conn.reassembly_bytes(), 0);
    }
    assert_eq!(fx.entry.conn.take_inflight_delta(), 0);
}

/// Issue #60: the fragments that follow an overflow are swallowed, not read
/// as strays — the documented drop is silent and the connection survives.
#[test]
fn an_oversize_fragmented_message_is_dropped_without_closing() {
    let mut fx = fragment_fixture();

    assert_eq!(
        fx.feed(OpCode::Text, false, vec![b'a'; 800], 1024),
        Action::Keep
    );
    assert_eq!(
        fx.feed(OpCode::Continuation, false, vec![b'b'; 800], 1024),
        Action::Keep,
        "the overflowing fragment must not close the connection"
    );
    assert!(matches!(fx.entry.fragment, Some(Fragment::Oversize)));
    assert_eq!(
        fx.entry.conn.reassembly_bytes(),
        0,
        "the partial message's bytes are released on overflow"
    );
    assert_eq!(
        fx.feed(OpCode::Continuation, true, vec![b'c'; 8], 1024),
        Action::Keep,
        "the final fragment of a dropped message must not close the connection"
    );
    assert!(fx.entry.fragment.is_none());
}

/// The reassembly buffer of a legitimate message is billed to the
/// connection, so the worker's `inflight_bytes` — and the shedding built on
/// it — sees memory held on the peer's behalf.
#[test]
fn an_open_text_fragment_is_billed_to_the_connection() {
    let mut fx = fragment_fixture();

    fx.feed(OpCode::Text, false, vec![b'a'; 600], 4096);
    assert_eq!(fx.entry.conn.reassembly_bytes(), 600);
    assert_eq!(fx.entry.conn.accounted_bytes(), 600);
    assert_eq!(fx.entry.conn.take_inflight_delta(), 600);

    fx.feed(OpCode::Continuation, false, vec![b'b'; 200], 4096);
    assert_eq!(fx.entry.conn.reassembly_bytes(), 800);
    assert_eq!(
        fx.entry.conn.take_inflight_delta(),
        200,
        "an append bills only its growth"
    );

    fx.feed(OpCode::Continuation, false, vec![b'c'; 4096], 4096);
    assert_eq!(fx.entry.conn.reassembly_bytes(), 0);
    assert_eq!(
        fx.entry.conn.take_inflight_delta(),
        -800,
        "dropping the message returns its bytes to the budget"
    );
}

/// An ignored fragmented BINARY message keeps its ignore-mode across
/// Continuations and bills nothing.
#[test]
fn a_fragmented_binary_message_is_ignored_and_bills_nothing() {
    let mut fx = fragment_fixture();

    assert_eq!(
        fx.feed(OpCode::Binary, false, vec![0u8; 4096], 1024),
        Action::Keep
    );
    assert!(matches!(fx.entry.fragment, Some(Fragment::Binary)));
    assert_eq!(
        fx.feed(OpCode::Continuation, true, vec![0u8; 4096], 1024),
        Action::Keep
    );
    assert!(fx.entry.fragment.is_none());
    assert_eq!(fx.entry.conn.take_inflight_delta(), 0);
}

/// RFC 6455 §5.4: a Continuation with no message open still fails the
/// connection — the ignore-modes must not soften the stray guard.
#[test]
fn a_stray_continuation_still_closes_the_connection() {
    let mut fx = fragment_fixture();

    assert_eq!(
        fx.feed(OpCode::Continuation, true, b"stray".to_vec(), 1024),
        Action::Close
    );
}

/// Hysteresis: the bit is raised at the `Saturated` boundary and released
/// only back in [`BUDGET_PRESSURE_RELEASE_BAND`]. The band between the two
/// neither sets nor clears, so the signal cannot flap at either edge.
#[test]
fn budget_pressure_holds_between_the_set_and_release_bands() {
    const BUDGET: u64 = 1_000;
    let bit = AtomicBool::new(false);
    let raised = || bit.load(Ordering::Relaxed);

    update_budget_pressure(&bit, 799, BUDGET);
    assert!(!raised(), "below the release band: stays down");

    // Climbing through the hold band does NOT raise it — only ≥100% does.
    for inflight in [800, 949, 950, 999] {
        update_budget_pressure(&bit, inflight, BUDGET);
        assert!(!raised(), "{inflight} is under budget; must not raise");
    }
    update_budget_pressure(&bit, BUDGET, BUDGET);
    assert!(raised(), "at 100% the budget bit is raised");

    // Falling back through the same band does NOT release it.
    for inflight in [999, 950, 900, 800] {
        update_budget_pressure(&bit, inflight, BUDGET);
        assert!(
            raised(),
            "{inflight} is inside the hold band; must not release"
        );
    }
    update_budget_pressure(&bit, 799, BUDGET);
    assert!(!raised(), "back under the release band: released");
}

// ---- teardown paths keep `inflight_bytes` exact --------------------------

/// The worker-total bundle every teardown path has to keep in step.
struct Totals {
    inflight: u64,
    outbound: u64,
    codel: u64,
    drophead: u64,
    local_subs: LocalSubs,
    wheel: TimerWheel,
    conn_counts: Arc<DashMap<String, Arc<AtomicUsize>>>,
    app_registry: Arc<crate::adapter::app_registry::AppRegistry>,
    node_conns: Arc<AtomicUsize>,
}

impl Totals {
    fn new() -> Self {
        Totals {
            inflight: 0,
            outbound: 0,
            codel: 0,
            drophead: 0,
            local_subs: HashMap::new(),
            wheel: TimerWheel::new(),
            conn_counts: Arc::new(DashMap::new()),
            app_registry: Arc::new(crate::adapter::app_registry::AppRegistry::new()),
            node_conns: Arc::new(AtomicUsize::new(0)),
        }
    }
}

/// One `Open` connection over `stream`, in a slab and registered with
/// `poll` exactly as `accept_ready` leaves it.
fn slab_with_conn(poll: &Poll, stream: mio::net::TcpStream) -> (slab::Slab<Entry>, usize) {
    let mut conns: slab::Slab<Entry> = slab::Slab::new();
    let key = conns.insert(Entry {
        conn: Connection::new(stream, 1 << 20),
        inbuf: BytesMut::new(),
        token: Token(0),
        session: None,
        fragment: None,
        pending_establish: None,
        frames: crate::rate::TokenBucket::new(0, 0),
    });
    let entry = &mut conns[key];
    entry.token = Token(key);
    entry.conn.state = ConnState::Open;
    poll.registry()
        .register(entry.conn.stream_mut(), Token(key), Interest::READABLE)
        .unwrap();
    (conns, key)
}

/// An accepted loopback socket whose peer has gone away with an RST, held
/// until writes on it genuinely fail — the rolling-restart shape, where the
/// LB drops clients while the node is being stopped.
fn write_dead_stream() -> mio::net::TcpStream {
    use std::io::Write as _;
    use std::os::fd::OwnedFd;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let client = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (accepted, _) = listener.accept().unwrap();
    accepted.set_nonblocking(true).unwrap();
    // Data the client never reads, plus a zero linger, makes its close an
    // RST rather than a FIN.
    (&accepted).write_all(b"unread").unwrap();
    socket2::SockRef::from(&client)
        .set_linger(Some(Duration::ZERO))
        .unwrap();
    drop(client);

    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while (&accepted)
        .write(b"probe")
        .err()
        .is_none_or(|e| e.kind() == ErrorKind::WouldBlock)
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the peer's RST never landed"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    mio::net::TcpStream::from(OwnedFd::from(accepted))
}

/// Issue #61: the drain must honour the `Close` its flush reports. A peer
/// that has already RST'd can never receive the 4200 frames, and the flush
/// arms no WRITABLE interest for them — so leaving it in the slab pins
/// `inflight_bytes` above zero, the drain's fast exit can never fire, and
/// shutdown burns the whole grace window on every restart where one peer
/// has gone away.
#[test]
fn drain_removes_a_connection_whose_close_frames_can_never_flush() {
    let poll = Poll::new().unwrap();
    let (mut conns, key) = slab_with_conn(&poll, write_dead_stream());
    let mut t = Totals::new();

    drain_close_connection(
        &poll,
        &mut conns,
        key,
        0,
        &mut t.local_subs,
        &mut t.wheel,
        &mut t.inflight,
        &mut t.outbound,
        &mut t.codel,
        &mut t.drophead,
        &t.conn_counts,
        &t.app_registry,
        &t.node_conns,
        &None,
    );

    assert!(
        conns.is_empty(),
        "a write-dead peer is torn down, not left holding unsendable frames"
    );
    assert_eq!(
        t.inflight, 0,
        "its queued 4200 frames leave the worker total with it"
    );
    assert_eq!(
        t.outbound, 0,
        "its queued 4200 frames leave the outbound total with it too"
    );
}

/// Issue #62: a REST handoff must return the connection's queued bytes to
/// the worker total, exactly as `remove` does. The drain queues its 4200
/// frames onto `Handshaking` entries too, so a request head arriving
/// mid-drain hands off a connection with a non-empty queue; bytes left
/// behind there are a phantom floor no connection holds, which the drain's
/// `inflight_bytes == 0` exit can never clear again.
#[test]
fn rest_handoff_returns_the_connections_queued_bytes() {
    use std::os::fd::OwnedFd;
    let poll = Poll::new().unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let _client = std::net::TcpStream::connect(addr).unwrap();
    let (accepted, _) = listener.accept().unwrap();
    accepted.set_nonblocking(true).unwrap();
    let (mut conns, key) =
        slab_with_conn(&poll, mio::net::TcpStream::from(OwnedFd::from(accepted)));
    conns[key].conn.state = ConnState::Handshaking;
    let mut t = Totals::new();

    // The drain's shape: frames queued on a connection that has not flushed.
    queue_shutdown_error(&mut conns, key, 0);
    fold_delta(&mut conns, key, &mut t.inflight, &mut t.outbound);
    let queued = conns[key].conn.out_bytes() as u64;
    assert!(queued > 0, "the drain really queued something");
    assert_eq!(t.inflight, queued);
    assert_eq!(t.outbound, queued);

    handoff_rest(
        &poll,
        &mut conns,
        key,
        &echo_worker_config(addr),
        Vec::new(),
        &mut t.inflight,
        &mut t.outbound,
    );

    assert!(conns.is_empty(), "the entry left the slab");
    assert_eq!(t.inflight, 0, "and its bytes left the worker total with it");
    assert_eq!(t.outbound, 0, "and the outbound total with it too");
}

// ---- #74: a partially-received frame is billed to the connection --------

/// A connected loopback pair: the server half as the worker sees it, plus
/// the client half for the test to trickle bytes down.
fn trickle_pair() -> (
    mio::net::TcpStream,
    std::net::TcpStream,
    std::net::SocketAddr,
) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let client = std::net::TcpStream::connect(addr).unwrap();
    let (server, _) = listener.accept().unwrap();
    server.set_nonblocking(true).unwrap();
    (mio::net::TcpStream::from_std(server), client, addr)
}

/// The header of a masked client TEXT frame (RFC 6455 §5.2) declaring
/// `payload_len` bytes, in the 16-bit extended-length form.
fn masked_text_header(payload_len: u16) -> Vec<u8> {
    let mut head = vec![0x81, 0x80 | 126];
    head.extend_from_slice(&payload_len.to_be_bytes());
    head.extend_from_slice(&[0x37, 0xfa, 0x21, 0x3d]);
    head
}

/// Drive the production read path until `done` holds, folding the worker's
/// `inflight_bytes`/`outbound_bytes` after every pass exactly as the event
/// loop does.
fn read_until(
    poll: &Poll,
    conns: &mut slab::Slab<Entry>,
    key: usize,
    cfg: &WorkerConfig,
    inflight: &mut u64,
    outbound: &mut u64,
    done: impl Fn(&Entry) -> bool,
) {
    for _ in 0..1000 {
        assert_eq!(handle_frames(poll, &mut conns[key], cfg, 0), Action::Keep);
        fold_delta(conns, key, inflight, outbound);
        if done(&conns[key]) {
            return;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    panic!("the peer's bytes never landed");
}

/// Issue #74: a peer that sends a large frame's header and then trickles the
/// payload parks it in `Entry::inbuf` until the frame completes. Pre-fix
/// those bytes were billed to nothing, so `inflight_bytes` — and the REST
/// 503 admission path, the `client-*` ingress drop and the graduated shed
/// bands that read it — could not see memory the peer was holding.
#[test]
fn a_partially_received_frame_is_billed_to_the_connection() {
    use std::io::Write as _;

    let poll = Poll::new().unwrap();
    let (server, mut client, addr) = trickle_pair();
    let (mut conns, key) = slab_with_conn(&poll, server);
    let cfg = echo_worker_config(addr);

    let mut partial = masked_text_header(32 * 1024);
    partial.extend_from_slice(&vec![b'x'; 4096]);
    client.write_all(&partial).unwrap();
    client.flush().unwrap();

    let mut inflight = 0u64;
    let mut outbound = 0u64;
    let want = partial.len();
    read_until(
        &poll,
        &mut conns,
        key,
        &cfg,
        &mut inflight,
        &mut outbound,
        |e| e.inbuf.len() >= want,
    );

    let conn = &conns[key].conn;
    assert_eq!(
        conn.out_bytes(),
        0,
        "an incomplete frame draws no reply, so every accounted byte is the buffer's"
    );
    assert_eq!(conn.frame_buffer_bytes(), want);
    assert_eq!(conn.accounted_bytes(), want);
    assert_eq!(inflight, want as u64, "and the worker total carries them");
    assert_eq!(
        outbound, 0,
        "a partial inbound frame owes nothing outbound, so the drain must not wait on it"
    );
}

/// The billing follows the buffer back down: completing the frame hands its
/// payload to the parser and returns those bytes to the worker's budget.
#[test]
fn completing_a_frame_returns_its_buffered_bytes() {
    use std::io::Write as _;

    let poll = Poll::new().unwrap();
    let (server, mut client, addr) = trickle_pair();
    let (mut conns, key) = slab_with_conn(&poll, server);
    let cfg = echo_worker_config(addr);

    let payload = vec![b'x'; 512];
    let mut head = masked_text_header(payload.len() as u16);
    head.extend_from_slice(&payload[..256]);
    client.write_all(&head).unwrap();
    client.flush().unwrap();

    let mut inflight = 0u64;
    let mut outbound = 0u64;
    let buffered = head.len();
    read_until(
        &poll,
        &mut conns,
        key,
        &cfg,
        &mut inflight,
        &mut outbound,
        |e| e.inbuf.len() >= buffered,
    );
    assert_eq!(inflight, buffered as u64);
    assert_eq!(
        outbound, 0,
        "still just a buffered partial frame, nothing to send"
    );

    client.write_all(&payload[256..]).unwrap();
    client.flush().unwrap();
    read_until(
        &poll,
        &mut conns,
        key,
        &cfg,
        &mut inflight,
        &mut outbound,
        |e| e.inbuf.is_empty(),
    );

    let conn = &conns[key].conn;
    assert_eq!(conn.frame_buffer_bytes(), 0);
    assert_eq!(
        inflight,
        conn.out_bytes() as u64,
        "only the echoed reply is still owed"
    );
    assert_eq!(
        outbound,
        conn.out_bytes() as u64,
        "the echoed reply is outbound too, once the frame completed"
    );
}
