// `Read`/`Write` come in via `super::*` (the parent module imports them);
// the tests call `.read`/`.write_all` on the std peer socket through those.
use super::*;
use std::net::TcpStream as StdTcpStream;

/// A connected socket pair: a non-blocking mio server end (the side under
/// test) and a blocking std client end (the test's "peer", kept blocking so
/// reads/writes in the test are simple and deterministic).
fn pair() -> (mio::net::TcpStream, StdTcpStream) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let client = StdTcpStream::connect(addr).unwrap();
    let (server, _) = listener.accept().unwrap();
    server.set_nonblocking(true).unwrap();
    let mio_server = mio::net::TcpStream::from_std(server);
    client.set_nonblocking(false).unwrap(); // blocking peer for test simplicity
    (mio_server, client)
}

/// A socket pair like [`pair`], but with a tiny `SO_SNDBUF` on the server end
/// so a multi-MB frame cannot be written in one `flush` — the first flush
/// fills the kernel send buffer and stops partway, leaving `out_cursor > 0`
/// on the front frame. The blocking peer is returned but deliberately *not*
/// drained by the caller, so the send buffer stays full and the front stays
/// mid-write.
fn pair_tiny_sndbuf() -> (mio::net::TcpStream, StdTcpStream) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let client = StdTcpStream::connect(addr).unwrap();
    let (server, _) = listener.accept().unwrap();
    server.set_nonblocking(true).unwrap();
    // Shrink the send buffer so a 4 MB frame is forced into a partial write.
    socket2::SockRef::from(&server)
        .set_send_buffer_size(8 * 1024)
        .unwrap();
    let mio_server = mio::net::TcpStream::from_std(server);
    client.set_nonblocking(false).unwrap();
    (mio_server, client)
}

/// Encode an unmasked server text frame into a fresh `Bytes` (frozen
/// zero-copy from the encode buffer, like the production producers).
fn text_frame(payload: &[u8]) -> Bytes {
    let mut out = BytesMut::new();
    frame::encode_text(&mut out, payload);
    out.freeze()
}

/// Read exactly `n` bytes from the blocking peer.
fn read_exact_n(client: &mut StdTcpStream, n: usize) -> Vec<u8> {
    let mut buf = vec![0u8; n];
    client.read_exact(&mut buf).unwrap();
    buf
}

/// Append everything a non-blocking peer has available right now.
/// `false` on EOF.
fn drain_ready(peer: &mut StdTcpStream, into: &mut Vec<u8>) -> bool {
    let mut chunk = [0u8; 32 * 1024];
    loop {
        match peer.read(&mut chunk) {
            Ok(0) => return false,
            Ok(n) => into.extend_from_slice(&chunk[..n]),
            Err(ref e) if e.kind() == ErrorKind::WouldBlock => return true,
            Err(e) => panic!("peer read failed: {e}"),
        }
    }
}

/// Block until the peer has received `want` bytes in total, so an index
/// into `into` names a known point in the written stream.
fn drain_until(peer: &mut StdTcpStream, into: &mut Vec<u8>, want: usize) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while into.len() < want {
        assert!(
            drain_ready(peer, into),
            "peer hit EOF with {} of {want} bytes received",
            into.len()
        );
        assert!(
            std::time::Instant::now() < deadline,
            "peer drain stalled at {} of {want} bytes",
            into.len()
        );
        std::thread::sleep(std::time::Duration::from_micros(50));
    }
}

// ---- queue + flush drains -------------------------------------------------
#[test]
fn queue_then_flush_drains_all_frames() {
    let (server, mut client) = pair();
    let mut conn = Connection::new(server, 1 << 20);

    let f1 = text_frame(b"one");
    let f2 = text_frame(b"two");
    let f3 = text_frame(b"three");
    let mut expected = Vec::new();
    expected.extend_from_slice(&f1);
    expected.extend_from_slice(&f2);
    expected.extend_from_slice(&f3);

    assert_eq!(conn.queue(f1, 0), 0);
    assert_eq!(conn.queue(f2, 0), 0);
    assert_eq!(conn.queue(f3, 0), 0);
    assert!(conn.has_pending_writes());

    assert_eq!(conn.flush(0), WriteStatus::Drained);
    assert!(!conn.has_pending_writes());
    assert_eq!(conn.out_bytes, 0);

    // The peer receives exactly the three frames, back-to-back.
    let got = read_exact_n(&mut client, expected.len());
    assert_eq!(got, expected);
}

// ---- F4: writev coalescing ------------------------------------------------

/// A call-counting stand-in for the flush sink (the same [`WriteSink`]
/// interface the production `mio`/TLS sinks implement): records the bytes
/// each `write_batch` call actually ACCEPTED (the scripted prefix — a
/// short write's tail never left the queue) plus the offered slice count,
/// and can script short writes or errors per call — deterministic
/// partial-write driving that a real socket cannot force.
struct CountingSink {
    /// The bytes each `write_batch` call accepted, in order.
    calls: Vec<Vec<u8>>,
    /// How many iovecs each call was offered.
    slice_counts: Vec<usize>,
    /// Total bytes each call was offered (a short write accepts less).
    offered: Vec<usize>,
    /// Scripted results, consumed one per call; missing entries mean
    /// "accept the whole batch".
    script: Vec<std::io::Result<usize>>,
}

impl CountingSink {
    fn accepting() -> Self {
        CountingSink {
            calls: Vec::new(),
            slice_counts: Vec::new(),
            offered: Vec::new(),
            script: Vec::new(),
        }
    }

    fn scripted(script: Vec<std::io::Result<usize>>) -> Self {
        CountingSink {
            calls: Vec::new(),
            slice_counts: Vec::new(),
            offered: Vec::new(),
            script,
        }
    }

    /// All bytes ever accepted by the sink, in order.
    fn received(&self) -> Vec<u8> {
        self.calls.iter().flatten().copied().collect()
    }
}

impl WriteSink for CountingSink {
    fn write_batch(&mut self, bufs: &[IoSlice<'_>]) -> std::io::Result<usize> {
        let total: usize = bufs.iter().map(|b| b.len()).sum();
        let ret = match self.script.get(self.calls.len()) {
            Some(Ok(n)) => Ok(*n),
            Some(Err(e)) => Err(std::io::Error::from(e.kind())),
            None => Ok(total),
        };
        // Record only the accepted prefix of the offered batch.
        let accepted = match ret {
            Ok(n) => n.min(total),
            Err(_) => 0,
        };
        let mut got = Vec::with_capacity(accepted);
        let mut need = accepted;
        for b in bufs {
            if need == 0 {
                break;
            }
            let take = need.min(b.len());
            got.extend_from_slice(&b[..take]);
            need -= take;
        }
        self.calls.push(got);
        self.slice_counts.push(bufs.len());
        self.offered.push(total);
        ret
    }
}

/// Standalone out-queue state (exactly the fields [`Connection`] keeps)
/// for driving [`flush_coalesced`] directly against a mock sink.
struct OutState {
    out: VecDeque<OutFrame>,
    out_cursor: usize,
    out_bytes: usize,
    inflight_delta: i64,
    outbound_delta: i64,
    codel: CodelParams,
    codel_state: CodelState,
    codel_dropped: u64,
    batch: Vec<OutFrame>,
}

impl OutState {
    fn new() -> Self {
        OutState {
            out: VecDeque::new(),
            out_cursor: 0,
            out_bytes: 0,
            inflight_delta: 0,
            outbound_delta: 0,
            codel: CodelParams::DISABLED,
            codel_state: CodelState::default(),
            codel_dropped: 0,
            batch: Vec::new(),
        }
    }

    fn queue(&mut self, frame: Bytes, now_ns: u64) {
        self.out_bytes += frame.len();
        self.inflight_delta += frame.len() as i64;
        self.out.push_back((frame, now_ns));
    }

    fn flush_with<W: WriteSink>(&mut self, sink: &mut W, now_ns: u64) -> WriteStatus {
        flush_coalesced(
            &mut self.out,
            &mut self.out_cursor,
            &mut self.out_bytes,
            &mut self.inflight_delta,
            &mut self.outbound_delta,
            self.codel,
            &mut self.codel_state,
            &mut self.codel_dropped,
            &mut self.batch,
            WRITEV_MAX_BYTES,
            sink,
            now_ns,
        )
    }

    /// Independent sum of the deque (cross-checks `out_bytes`).
    fn true_bytes(&self) -> usize {
        self.out.iter().map(|f| f.0.len()).sum()
    }
}

/// (a) Three small frames that fit one batch go out as exactly ONE
/// vectored write carrying their concatenation, and the queue plus the
/// inflight accounting fully drain.
#[test]
fn writev_coalesces_three_frames_into_one_call() {
    let mut st = OutState::new();
    let mut expected = Vec::new();
    for tag in 1..=3u8 {
        let f = small(tag);
        expected.extend_from_slice(&f[..]);
        st.queue(f, 0);
    }

    let mut sink = CountingSink::accepting();
    assert_eq!(st.flush_with(&mut sink, 0), WriteStatus::Drained);

    assert_eq!(sink.calls.len(), 1, "3 fitting frames must be ONE writev");
    assert_eq!(sink.slice_counts, vec![3], "one iovec per frame");
    assert_eq!(sink.received(), expected);
    assert!(st.out.is_empty());
    assert_eq!(st.out_cursor, 0);
    assert_eq!(st.out_bytes, 0);
    assert_eq!(st.true_bytes(), 0);
    assert_eq!(st.inflight_delta, 0, "+30 queued, then −30 sent");
}

/// (b) A short vectored write advances `out_cursor` across frame
/// boundaries correctly: fully-covered frames pop (folding their FULL
/// lengths into the accounting, like the one-frame-per-write loop), the
/// mid-write remainder stays at the front, and the byte stream is
/// identical to sequential per-frame writes. Sweeps cuts that land
/// mid-frame and exactly on frame boundaries.
#[test]
fn writev_partial_write_advances_cursor_across_frames() {
    for short in [7usize, 10, 15, 20, 29] {
        let mut st = OutState::new();
        let mut expected = Vec::new();
        for tag in 1..=3u8 {
            let f = small(tag);
            expected.extend_from_slice(&f[..]);
            st.queue(f, 0);
        }

        // First call accepts only `short` of the 30 batch bytes; the
        // corkscrew keeps flushing, and the (now accepting) sink drains
        // the remainder.
        let mut sink = CountingSink::scripted(vec![Ok(short)]);
        assert_eq!(
            st.flush_with(&mut sink, 0),
            WriteStatus::Drained,
            "short={short}: a short write is not a block"
        );
        assert_eq!(sink.received(), expected, "short={short}: byte stream");
        assert_eq!(
            sink.calls.first().map(|c| c.len()),
            Some(short),
            "short={short}: first call carried exactly the short count"
        );
        assert!(st.out.is_empty());
        assert_eq!(st.out_cursor, 0);
        assert_eq!(st.out_bytes, 0);
        assert_eq!(st.inflight_delta, 0, "short={short}: +30 −30");
    }
}

/// (b, cont.) A short write followed by a BLOCKED socket: the flush
/// surfaces `WouldBlock` with the partial state persisted — full frames
/// gone, cursor pointing into the mid-write frame — and a later flush
/// completes the stream with no duplication and no loss.
#[test]
fn writev_partial_then_blocked_persists_and_resumes() {
    let mut st = OutState::new();
    let mut expected = Vec::new();
    for tag in 1..=3u8 {
        let f = small(tag);
        expected.extend_from_slice(&f[..]);
        st.queue(f, 0);
    }

    // 15 bytes land: frame 1 fully (10), 5 into frame 2 — then the socket
    // blocks.
    let mut sink = CountingSink::scripted(vec![
        Ok(15),
        Err(std::io::Error::from(ErrorKind::WouldBlock)),
    ]);
    assert_eq!(st.flush_with(&mut sink, 0), WriteStatus::WouldBlock);

    // Persistent partial state: frames 2 (mid-write) and 3 remain, cursor
    // 5 into frame 2, accounting exact.
    assert_eq!(st.out.len(), 2);
    assert_eq!(st.out_cursor, 5);
    assert_eq!(st.out.front().unwrap().0.len(), 10);
    assert_eq!(st.out_bytes, 20, "counts FULL frames, cursor or not");
    assert_eq!(st.true_bytes(), 20);
    assert_eq!(st.inflight_delta, 20, "+30 queued, −10 sent so far");
    // The mid-write pairing the drop-head guard keys on: the cursor is an
    // offset into the CURRENT front.
    assert!(st.out_cursor < st.out.front().unwrap().0.len());

    // Resume: a fresh accepting flush drains the rest; total bytes are
    // exactly the concatenation (no dup, no gap).
    let mut sink2 = CountingSink::accepting();
    assert_eq!(st.flush_with(&mut sink2, 0), WriteStatus::Drained);
    let mut all = sink.received();
    all.extend(sink2.received());
    assert_eq!(all, expected);
    assert_eq!(st.out_bytes, 0);
    assert_eq!(st.inflight_delta, 0, "+30 −30 across both flushes");
}

/// `WouldBlock` before anything is written restores the queue verbatim:
/// nothing lost, nothing folded.
#[test]
fn writev_blocked_flush_restores_queue_verbatim() {
    let mut st = OutState::new();
    for tag in 1..=3u8 {
        st.queue(small(tag), tag as u64);
    }
    let before: Vec<(u8, usize)> = st.out.iter().map(|f| (f.0[0], f.0.len())).collect();

    let mut sink = CountingSink::scripted(vec![Err(std::io::Error::from(ErrorKind::WouldBlock))]);
    assert_eq!(st.flush_with(&mut sink, 0), WriteStatus::WouldBlock);
    let after: Vec<(u8, usize)> = st.out.iter().map(|f| (f.0[0], f.0.len())).collect();
    assert_eq!(before, after, "frame order and identity preserved");
    assert_eq!(st.out_cursor, 0);
    assert_eq!(st.out_bytes, 30);
    // Net delta over the flush is zero (nothing sent, nothing dropped).
    assert_eq!(st.inflight_delta, 30);

    // And the queue is still flushable.
    let mut sink2 = CountingSink::accepting();
    assert_eq!(st.flush_with(&mut sink2, 0), WriteStatus::Drained);
    assert_eq!(sink2.calls.len(), 1);
}

/// `Interrupted` is retried with the batch restored verbatim (nothing was
/// consumed), and a zero-length write on a non-empty batch means the peer
/// is gone (`Closed`, queue still intact for post-mortem).
#[test]
fn writev_interrupted_retries_and_zero_write_closes() {
    let mut st = OutState::new();
    for tag in 1..=3u8 {
        st.queue(small(tag), 0);
    }
    let mut sink = CountingSink::scripted(vec![Err(std::io::Error::from(ErrorKind::Interrupted))]);
    assert_eq!(st.flush_with(&mut sink, 0), WriteStatus::Drained);
    assert_eq!(sink.calls.len(), 2, "EINTR then the retry");
    assert_eq!(sink.offered[0], sink.offered[1], "same batch both times");
    assert!(sink.calls[0].is_empty(), "EINTR consumed nothing");
    assert_eq!(sink.received().len(), 30);
    assert_eq!(st.out_bytes, 0);

    let mut st2 = OutState::new();
    for tag in 1..=3u8 {
        st2.queue(small(tag), 0);
    }
    let mut sink2 = CountingSink::scripted(vec![Ok(0)]);
    assert_eq!(st2.flush_with(&mut sink2, 0), WriteStatus::Closed);
    assert_eq!(st2.out.len(), 3, "closed with the queue untouched");
    assert_eq!(st2.out_bytes, 30);
    assert_eq!(st2.inflight_delta, 30);
}

/// The gather honours the IOV_MAX slice budget: 3000 tiny frames flush in
/// ceil(3000 / 1024) = 3 calls, the first two carrying exactly 1024
/// iovecs.
#[test]
fn writev_batch_respects_iov_max_slice_budget() {
    let mut st = OutState::new();
    for tag in 0..250u8 {
        for _ in 0..12 {
            st.queue(small(tag), 0);
        }
    }
    assert_eq!(st.out.len(), 3000);

    let mut sink = CountingSink::accepting();
    assert_eq!(st.flush_with(&mut sink, 0), WriteStatus::Drained);
    assert_eq!(
        sink.calls.len(),
        3,
        "3000 frames / 1024 iovecs = 3 syscalls"
    );
    assert_eq!(sink.slice_counts[0], 1024);
    assert_eq!(sink.slice_counts[1], 1024);
    assert_eq!(sink.slice_counts[2], 3000 - 2 * 1024);
    assert_eq!(st.out_bytes, 0);
}

/// The per-syscall byte budget splits oversized backlogs: three 100 KiB
/// frames (300 KiB total > 256 KiB budget) flush as [2 frames, 1 frame],
/// and the stream is still byte-exact.
#[test]
fn writev_batch_respects_byte_budget() {
    let mut st = OutState::new();
    let mut expected = Vec::new();
    for tag in 1..=3u8 {
        let f: Bytes = Bytes::from(vec![tag; 100 * 1024]);
        expected.extend_from_slice(&f[..]);
        st.queue(f, 0);
    }

    let mut sink = CountingSink::accepting();
    assert_eq!(st.flush_with(&mut sink, 0), WriteStatus::Drained);
    assert_eq!(
        sink.slice_counts,
        vec![2, 1],
        "200 KiB then the leftover 100 KiB"
    );
    assert_eq!(sink.received(), expected);
    assert_eq!(st.out_bytes, 0);
}

/// CoDel's per-frame dequeue decisions survive batching: once overloaded,
/// a flush of stale frames drops every stale leading frame on dequeue and
/// only the freshest reaches the sink — one writev, one frame's bytes.
#[test]
fn writev_batching_preserves_codel_staleness_drops() {
    let mut st = OutState::new();
    st.codel = CodelParams {
        target_ns: TARGET_NS,
        interval_ns: INTERVAL_NS,
    };

    // Drive one interval at 6 ms sojourn (> target, < 2×target: sent) to
    // flip into the overloaded regime — one frame per flush, like the
    // timeline tests.
    for k in 0..=20u8 {
        let now = (k as u64 + 1) * 6_000_000;
        st.queue(small(k), now - 6_000_000);
        let mut sink = CountingSink::accepting();
        assert_eq!(st.flush_with(&mut sink, now), WriteStatus::Drained);
    }
    assert!(st.codel_state.overloaded);

    // A batched flush of four stale frames (sojourn 13 ms > 2×target):
    // the first three drop on dequeue, the freshest is sent alone.
    let now = 200_000_000u64;
    for tag in 90..=93u8 {
        st.queue(small(tag), now - 13_000_000);
    }
    let mut sink = CountingSink::accepting();
    assert_eq!(st.flush_with(&mut sink, now), WriteStatus::Drained);
    assert_eq!(st.codel_dropped, 3, "three stale frames dropped");
    assert_eq!(sink.calls.len(), 1);
    assert_eq!(sink.received(), vec![93u8; 10], "only the freshest sent");
    assert_eq!(st.out_bytes, 0);
    assert_eq!(st.inflight_delta, 0, "+40 queued, −30 dropped, −10 sent");
}

/// A flush that resumes with a mid-write front must still CoDel-vet the
/// frames gathered BEHIND that front: a locked front must not suspend
/// freshness vetting for the whole batch.
///
/// Drive the queue into the overloaded regime, lock a partially-written
/// front with a short write plus a block, queue stale frames behind it
/// (sojourn 13 ms > 2×target 10 ms), then resume — the stale leading frames
/// must drop and only the freshest may follow the locked front out.
#[test]
fn codel_vetting_resumes_behind_mid_write_front() {
    let mut st = OutState::new();
    st.codel = CodelParams {
        target_ns: TARGET_NS,
        interval_ns: INTERVAL_NS,
    };

    // Drive one interval at 6 ms sojourn (> target, < 2×target) to flip
    // into the overloaded regime.
    for k in 0..=20u8 {
        let now = (k as u64 + 1) * 6_000_000;
        st.queue(small(k), now - 6_000_000);
        let mut sink = CountingSink::accepting();
        assert_eq!(st.flush_with(&mut sink, now), WriteStatus::Drained);
    }
    assert!(st.codel_state.overloaded);

    // A fresh front frame, partially written then blocked: the flush
    // accepts 5 of its 10 bytes and the socket fills — the front stays
    // mid-write (out_cursor 5). It must survive (locked, and fresh
    // regardless).
    let now = 200_000_000u64;
    st.queue(small(50), now - 1_000_000); // sojourn 1 ms — fresh
    let mut sink = CountingSink::scripted(vec![
        Ok(5),
        Err(std::io::Error::from(ErrorKind::WouldBlock)),
    ]);
    assert_eq!(st.flush_with(&mut sink, now), WriteStatus::WouldBlock);
    assert_eq!(st.out_cursor, 5, "front is mid-write");
    assert_eq!(st.out.len(), 1);

    // Three STALE frames queue behind the locked front (sojourn 13 ms >
    // 2×target 10 ms while overloaded).
    for tag in [60u8, 61, 62] {
        st.queue(small(tag), now - 13_000_000);
    }

    // RESUME the flush (same timestamp, so the staleness verdicts are
    // unchanged): the locked front completes; vetting must have resumed
    // behind it — tags 60 and 61 drop as stale, the freshest (62) follows
    // the front out.
    let mut sink2 = CountingSink::accepting();
    assert_eq!(st.flush_with(&mut sink2, now), WriteStatus::Drained);
    assert_eq!(
        st.codel_dropped, 2,
        "stale frames behind the mid-write front must drop on the resume"
    );
    let mut expected = vec![50u8; 5]; // the locked front's unwritten tail
    expected.extend_from_slice(&[62u8; 10]); // then the freshest frame
    assert_eq!(
        sink2.received(),
        expected,
        "no stale byte may reach the wire"
    );
    assert!(st.out.is_empty());
    assert_eq!(st.out_bytes, 0);
    assert_eq!(st.true_bytes(), 0);
    assert_eq!(
        st.inflight_delta, 0,
        "+40 queued, −10 front sent, −20 dropped, −10 freshest sent"
    );
}

// ---- partial write / WouldBlock ------------------------------------------
#[test]
fn partial_write_advances_cursor_across_flushes() {
    // Both ends non-blocking so the single-threaded test can interleave
    // flush (server) and drain (peer) without ever blocking on a read that
    // would deadlock when no more data is in flight.
    let (server, client) = pair();
    client.set_nonblocking(true).unwrap();

    // Shrink the send buffer so a multi-MB frame cannot go out in one write.
    socket2::SockRef::from(&server)
        .set_send_buffer_size(8 * 1024)
        .unwrap();

    // 4 MiB payload — far larger than any send/recv buffer, so writes are
    // forced partial and at least one flush must WouldBlock.
    let payload = vec![0xABu8; 4 * 1024 * 1024];
    let frame_bytes = text_frame(&payload);
    let total = frame_bytes.len();

    let mut conn = Connection::new(server, total + 1);
    assert_eq!(conn.queue(frame_bytes.clone(), 0), 0);

    // First flush: the kernel send buffer fills and we stop partway.
    assert_eq!(conn.flush(0), WriteStatus::WouldBlock);
    assert!(conn.has_pending_writes());
    let cursor_after_first = conn.out_cursor;
    assert!(
        cursor_after_first > 0 && cursor_after_first < total,
        "expected a partial write, cursor = {cursor_after_first}"
    );

    // Interleave: peer drains whatever is available (non-blocking), then the
    // server flushes more. Repeat until the queue drains. A single flush can
    // only push as much as the small send buffer holds, so the cursor
    // advances across many flushes.
    let mut received = Vec::with_capacity(total);
    let mut chunk = vec![0u8; 64 * 1024];
    let mut last_cursor = cursor_after_first;
    let mut advanced_again = false;
    let mut spins = 0usize;
    let mut drained = false;
    let mut client = client;
    while !drained {
        // Drain everything currently readable on the peer.
        loop {
            match client.read(&mut chunk) {
                Ok(0) => break, // EOF (won't happen; server still open)
                Ok(n) => received.extend_from_slice(&chunk[..n]),
                Err(ref e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) => panic!("peer read failed: {e}"),
            }
        }
        match conn.flush(0) {
            WriteStatus::Drained => drained = true,
            WriteStatus::WouldBlock => {
                if conn.out_cursor > last_cursor {
                    advanced_again = true;
                    last_cursor = conn.out_cursor;
                }
            }
            WriteStatus::Closed => panic!("unexpected Closed during partial drain"),
        }
        spins += 1;
        assert!(spins < 1_000_000, "drain made no progress");
        // Brief yield so the kernel moves bytes into the peer's recv buffer.
        std::thread::sleep(std::time::Duration::from_micros(50));
    }

    // Pull whatever the final flush pushed but the peer hasn't read yet.
    let mut tail_spins = 0usize;
    while received.len() < total {
        match client.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => received.extend_from_slice(&chunk[..n]),
            Err(ref e) if e.kind() == ErrorKind::WouldBlock => {
                tail_spins += 1;
                assert!(tail_spins < 1_000_000, "tail drain stalled");
                std::thread::sleep(std::time::Duration::from_micros(50));
            }
            Err(e) => panic!("peer tail read failed: {e}"),
        }
    }

    assert!(advanced_again, "cursor never advanced on a second flush");
    assert!(!conn.has_pending_writes());
    assert_eq!(conn.out_bytes, 0);
    assert_eq!(received.len(), total);
    // Server frames are unmasked (the codec's client-only `parse` would
    // reject them), so just assert the payload bytes survived intact.
    let payload_start = total - payload.len();
    assert_eq!(&received[payload_start..], &payload[..]);
}

// ---- drop-head (SP10) -----------------------------------------------------
#[test]
fn queue_drops_oldest_when_over_cap_keeping_newest() {
    let (mio_s, _peer) = pair(); // existing test helper
    let mut c = Connection::new(mio_s, 100); // 100-byte cap
                                             // frames of 40 bytes each; 3 of them = 120 > 100 → oldest dropped, newest kept
    let f = |n: u8| -> Bytes { Bytes::from(vec![n; 40]) };
    assert_eq!(c.queue(f(1), 0), 0); // returns dropped count = 0
    assert_eq!(c.queue(f(2), 0), 0); // out_bytes = 80
    let dropped = c.queue(f(3), 0); // 120 > 100 → drop oldest (f(1)) → out = [f2,f3], 80 bytes
    assert_eq!(dropped, 1);
    assert_eq!(c.out_bytes(), 80);
    assert_eq!(c.queued_len(), 2);
    // the surviving frames are the NEWEST two (f2, f3), not f1
    assert_eq!(c.peek_back_byte(), 3);
    assert_eq!(c.peek_front_byte(), 2);
}

#[test]
fn drop_head_never_evicts_the_partially_written_front() {
    let (mio_s, peer) = pair_tiny_sndbuf(); // tiny SO_SNDBUF so flush leaves a partial front
    let mut c = Connection::new(mio_s, 100);
    c.queue(Bytes::from(vec![1u8; 4_000_000]), 0); // huge → partial write
    let _ = c.flush(0); // out_cursor now > 0 on front
    assert!(c.out_cursor() > 0);
    // queue more small frames past the cap; the mid-write front MUST survive (peer would corrupt otherwise)
    for n in 0..50u8 {
        let _ = c.queue(Bytes::from(vec![n; 40]), 0);
    }
    assert!(c.out_cursor() > 0, "front still mid-write");
    assert!(c.front_is_the_huge_frame()); // i.e. index 0 is untouched
                                          // Keep the peer alive until here so the socket doesn't close mid-test and
                                          // turn the partial write into a Closed status.
    let _ = peer.peer_addr();
    drop(peer);
}

/// (a, real socket) Many queued frames flushed once arrive at the peer as
/// their exact concatenation — the writev path on a REAL `mio` stream.
#[test]
fn flush_many_frames_matches_sequential_writes() {
    let (server, mut client) = pair();
    let mut conn = Connection::new(server, 1 << 20);

    let mut expected = Vec::new();
    for k in 0..200u8 {
        let f = text_frame(&[k; 16]);
        expected.extend_from_slice(&f);
        assert_eq!(conn.queue(f, 0), 0);
    }

    assert_eq!(conn.flush(0), WriteStatus::Drained);
    assert!(!conn.has_pending_writes());
    assert_eq!(conn.out_bytes, 0);
    assert_eq!(read_exact_n(&mut client, expected.len()), expected);
}

/// (c, real socket) A front left MID-WRITE by a batched flush is never
/// evicted by drop-head, and once the backlog pressure clears, the peer
/// receives the surviving frames' bytes in order — the stream is never
/// spliced mid-frame. This drives the eviction guard against the REAL
/// partial-write states the writev path now produces.
#[test]
fn partial_writev_front_survives_drop_head_eviction() {
    // 1000 deliberately: the kernel accepts exactly the free send-buffer
    // space per flush — with SO_SNDBUF 8 KiB that is 8192 bytes, which 1000
    // does NOT divide, so partial writes reliably land MID-frame; 1024
    // would align perfectly and never produce a mid-write front here.
    const FRAME_LEN: usize = 1000;
    const BACKLOG_FRAMES: usize = 4096;
    const PRESSURE_FRAMES: usize = 500;

    let (server, mut peer) = pair_tiny_sndbuf();
    peer.set_nonblocking(true).unwrap();

    let mut c = Connection::new(server, 4_100_000);
    for i in 0..BACKLOG_FRAMES {
        let tag = (i % 251) as u8 + 1;
        let _ = c.queue(Bytes::from(vec![tag; FRAME_LEN]), 0);
    }
    assert!(c.out_bytes() > 3_000_000, "a real backlog must remain");

    // Flush until a batch stops MID-FRAME. A partial write can land
    // exactly on a frame boundary (cursor 0, front not mid-write — a
    // legal state where eviction is allowed); drain the peer and flush
    // again until the stop is genuinely mid-frame.
    let mut received = Vec::new();
    let mut rounds = 0usize;
    loop {
        rounds += 1;
        assert!(rounds < 500, "flush never stopped mid-frame");
        let status = c.flush(0);
        assert!(drain_ready(&mut peer, &mut received), "peer closed early");
        match status {
            WriteStatus::WouldBlock if c.out_cursor() > 0 => break,
            WriteStatus::WouldBlock => continue, // boundary-aligned stop; retry
            WriteStatus::Drained => panic!("the multi-MB backlog cannot fully fit"),
            WriteStatus::Closed => panic!("unexpected Closed"),
        }
    }

    // The mid-write front: cursor points INTO the front frame.
    let front_byte = c.peek_front_byte();
    let front_len = c.out.front().unwrap().0.len();
    assert!(c.out_cursor() > 0 && c.out_cursor() < front_len);

    // Pressure the cap with more queues → drop-head evictions take the
    // oldest droppable slot; the MID-WRITE front must survive untouched.
    for i in 0..PRESSURE_FRAMES {
        let tag = (i % 251) as u8 + 1;
        let _ = c.queue(Bytes::from(vec![tag; FRAME_LEN]), 0);
    }
    assert!(c.out_cursor() > 0, "front still mid-write");
    assert_eq!(
        c.peek_front_byte(),
        front_byte,
        "mid-write front never evicted"
    );
    assert_eq!(c.out.front().unwrap().0.len(), front_len);
    assert!(c.drophead_dropped() > 0, "evictions actually fired");

    // Snapshot the survivors (same module: private field access). The two
    // indices the final comparison uses must name the same point in the
    // stream, so derive the peer's from the WRITER's position rather than
    // from whatever it happens to have drained: SO_SNDBUF is tiny here, so
    // the kernel legitimately holds bytes the peer has not read yet.
    let expected: Vec<u8> = c.out.iter().flat_map(|f| f.0.iter().copied()).collect();
    let cursor_at_snapshot = c.out_cursor();
    let owed = expected.len() - cursor_at_snapshot;
    assert_eq!(c.codel_dropped(), 0, "CoDel is disabled on this connection");
    // Every queued byte has been written, evicted, or is still owed.
    let written = (BACKLOG_FRAMES + PRESSURE_FRAMES) * FRAME_LEN
        - c.drophead_dropped() as usize * FRAME_LEN
        - owed;
    drain_until(&mut peer, &mut received, written);
    assert_eq!(received.len(), written, "peer is at the writer's position");

    // Drive the drain to completion, interleaving peer reads like the
    // classic partial-write test.
    loop {
        assert!(drain_ready(&mut peer, &mut received), "peer closed early");
        if c.flush(0) == WriteStatus::Drained {
            break;
        }
        std::thread::sleep(std::time::Duration::from_micros(50));
    }
    drain_until(&mut peer, &mut received, written + owed);

    // Everything still owed after the snapshot arrived, in order, with no
    // duplication and no gap.
    assert_eq!(&received[written..], &expected[cursor_at_snapshot..]);
    assert_eq!(c.out_bytes, 0);
    assert!(!c.has_pending_writes());
}

/// (TLS, real rustls pair) The batched `flush_tls` path delivers every
/// queued frame through rustls byte-exact: 30 frames queued, flushed in
/// batches, the raw client decrypts exactly their concatenation. Drives
/// the TlsBatchSink pre/post ciphertext drains and the plaintext-batch
/// apply logic end to end.
#[test]
fn flush_tls_batches_frames_and_delivers_concatenation() {
    use crate::transport::conn::tls_test_support as tlsup;

    let (server_stream, mut client_sock) = tlsup::pair_tiny_tls();
    let (server_cfg, cert_der) = tlsup::bloated_server_config();
    let tls = rustls::server::ServerConnection::new(server_cfg).unwrap();
    let mut conn = Connection::new_tls(server_stream, Box::new(tls), 1 << 20);
    let mut client = tlsup::tls_client(&cert_der);

    // Client sends its ClientHello.
    while client.wants_write() {
        client.write_tls(&mut client_sock).unwrap();
    }

    // Drive the handshake to completion (both sides), like the G2 test.
    let mut buf = BytesMut::new();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while client.is_handshaking() {
        assert!(std::time::Instant::now() < deadline, "handshake stalled");
        match conn.drain_head_bytes(&mut buf) {
            DrainStatus::Ok | DrainStatus::NeedsWrite => {}
            DrainStatus::Closed => panic!("unexpected Closed mid-handshake"),
        }
        tlsup::pump_client(&mut client, &mut client_sock);
        std::thread::sleep(std::time::Duration::from_millis(1));
    }

    // Queue 30 tagged frames and flush them in batches (tiny socket
    // buffers force WouldBlock + resume through Phase 1 redrains).
    let mut expected = Vec::new();
    for tag in 0..30u8 {
        let f = small(tag);
        expected.extend_from_slice(&f[..]);
        assert_eq!(conn.queue(f, 0), 0);
    }

    let mut plaintext = Vec::with_capacity(expected.len());
    let mut chunk = [0u8; 4096];
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        assert!(
            std::time::Instant::now() < deadline,
            "app-data drain stalled"
        );
        tlsup::pump_client(&mut client, &mut client_sock);
        loop {
            match client.reader().read(&mut chunk) {
                Ok(0) => break,
                Ok(n) => plaintext.extend_from_slice(&chunk[..n]),
                Err(ref e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(ref e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => panic!("client plaintext read failed: {e}"),
            }
        }
        if plaintext.len() >= expected.len() {
            break;
        }
        // Let the server ingest any client ciphertext (handshake tail),
        // then push another batch.
        match conn.drain_head_bytes(&mut buf) {
            DrainStatus::Ok | DrainStatus::NeedsWrite => {}
            DrainStatus::Closed => panic!("unexpected Closed ingesting client data"),
        }
        match conn.flush(0) {
            WriteStatus::Drained => {}
            WriteStatus::WouldBlock => {}
            WriteStatus::Closed => panic!("unexpected Closed flushing app data"),
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }

    assert_eq!(plaintext, expected, "decrypted stream == concatenation");
    assert!(!conn.has_pending_writes());
    assert_eq!(conn.out_bytes, 0);
}

/// (TLS, real rustls pair) Issue #59: the out-queue releases a frame the
/// moment rustls accepts the plaintext, so a batch stuck inside rustls
/// behind a full socket must stay billed to the connection — otherwise a
/// backpressured TLS connection reports zero inflight bytes while holding
/// tens of KiB, and the shutdown drain's "everything flushed" exit fires
/// over unsent Close frames.
#[test]
fn tls_bills_plaintext_rustls_has_not_put_on_the_wire() {
    use crate::transport::conn::tls_test_support as tlsup;

    let (server_stream, mut client_sock) = tlsup::pair_tiny_tls();
    let (server_cfg, cert_der) = tlsup::bloated_server_config();
    let tls = rustls::server::ServerConnection::new(server_cfg).unwrap();
    let mut conn = Connection::new_tls(server_stream, Box::new(tls), 1 << 20);
    let mut client = tlsup::tls_client(&cert_der);

    while client.wants_write() {
        client.write_tls(&mut client_sock).unwrap();
    }
    let mut buf = BytesMut::new();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while client.is_handshaking() {
        assert!(std::time::Instant::now() < deadline, "handshake stalled");
        match conn.drain_head_bytes(&mut buf) {
            DrainStatus::Ok | DrainStatus::NeedsWrite => {}
            DrainStatus::Closed => panic!("unexpected Closed mid-handshake"),
        }
        tlsup::pump_client(&mut client, &mut client_sock);
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    // Round-trip one frame so the server has ingested the client's Finished:
    // until it has, rustls buffers plaintext instead of encrypting it, and
    // no amount of flushing puts a byte on the wire.
    let probe = Bytes::from_static(b"ready");
    assert_eq!(conn.queue(probe.clone(), 0), 0);
    let mut chunk = [0u8; 8192];
    let mut echo = Vec::new();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while echo.len() < probe.len() {
        assert!(
            std::time::Instant::now() < deadline,
            "post-handshake settle stalled"
        );
        match conn.drain_head_bytes(&mut buf) {
            DrainStatus::Ok | DrainStatus::NeedsWrite => {}
            DrainStatus::Closed => panic!("unexpected Closed settling the handshake"),
        }
        assert_ne!(conn.flush(0), WriteStatus::Closed);
        tlsup::pump_client(&mut client, &mut client_sock);
        loop {
            match client.reader().read(&mut chunk) {
                Ok(0) => break,
                Ok(n) => echo.extend_from_slice(&chunk[..n]),
                Err(ref e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(ref e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => panic!("client plaintext read failed: {e}"),
            }
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    assert_eq!(echo, probe);
    assert_eq!(conn.flush(0), WriteStatus::Drained);
    let mut billed = conn.take_inflight_delta();
    assert_eq!(billed, 0, "an idle settled connection owes nothing");

    // One frame per batch (2 * FRAME > TLS_BATCH_MAX_BYTES), so rustls
    // always takes the whole queue. Keep pushing, without letting the
    // client read, until the ciphertext stops fitting on the wire.
    const FRAME: usize = 56 * 1024;
    let mut sent = 0usize;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        assert!(
            std::time::Instant::now() < deadline,
            "the socket never stopped accepting ciphertext"
        );
        assert_eq!(conn.queue(Bytes::from(vec![7u8; FRAME]), 0), 0);
        sent += FRAME;
        billed += conn.take_inflight_delta();
        let status = conn.flush(0);
        billed += conn.take_inflight_delta();
        assert_eq!(conn.out_bytes, 0, "rustls took the whole plaintext batch");
        if status == WriteStatus::WouldBlock {
            break;
        }
        assert_eq!(status, WriteStatus::Drained);
        assert_eq!(billed, 0, "a fully flushed batch owes nothing");
    }

    assert_eq!(
        conn.accounted_bytes(),
        FRAME,
        "plaintext stuck inside rustls is still this connection's live heap"
    );
    assert_eq!(billed, FRAME as i64, "the delta sum tracks it too");
    assert!(conn.has_pending_writes(), "the wire is still owed bytes");

    // Only reaching the client releases the billing.
    let mut plaintext = Vec::with_capacity(sent);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while plaintext.len() < sent {
        assert!(
            std::time::Instant::now() < deadline,
            "app-data drain stalled"
        );
        tlsup::pump_client(&mut client, &mut client_sock);
        loop {
            match client.reader().read(&mut chunk) {
                Ok(0) => break,
                Ok(n) => plaintext.extend_from_slice(&chunk[..n]),
                Err(ref e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(ref e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => panic!("client plaintext read failed: {e}"),
            }
        }
        assert_ne!(conn.flush(0), WriteStatus::Closed);
        billed += conn.take_inflight_delta();
        std::thread::sleep(std::time::Duration::from_millis(1));
    }

    assert_eq!(plaintext, vec![7u8; sent]);
    assert_eq!(conn.flush(0), WriteStatus::Drained);
    billed += conn.take_inflight_delta();
    assert_eq!(billed, 0, "every byte released once it reached the wire");
    assert_eq!(conn.accounted_bytes(), 0);
    assert!(!conn.has_pending_writes());
}

// ---- incremental inflight-delta accounting --------------------------------

/// The signed `out_bytes` accumulator tracks queue/flush/drop exactly: queue N
/// bytes → delta +N; flush all → delta −N; a drop-head eviction reflects the
/// evicted bytes; and the running sum of every delta taken equals the final
/// `out_bytes`.
#[test]
fn inflight_delta_tracks_queue_flush_and_drop_head() {
    let (server, mut client) = pair();
    let mut c = Connection::new(server, 100); // 100-byte cap → drop-head fires
    let f = |n: u8, len: usize| -> Bytes { Bytes::from(vec![n; len]) };

    // Running sum of all deltas taken; must always equal out_bytes().
    let mut running: i64 = 0;
    let take = |c: &mut Connection, running: &mut i64| {
        *running += c.take_inflight_delta();
        assert_eq!(
            *running,
            c.out_bytes() as i64,
            "delta sum must track out_bytes"
        );
    };

    // queue N bytes → delta +N.
    assert_eq!(c.queue(f(1, 40), 0), 0);
    assert_eq!(c.take_inflight_delta(), 40, "queue 40 → +40");
    running += 40;
    assert_eq!(running, c.out_bytes() as i64);

    assert_eq!(c.queue(f(2, 40), 0), 0); // out_bytes = 80, no drop
    take(&mut c, &mut running);

    // queue past the cap → drop-head evicts the oldest; delta = +new − evicted.
    let dropped = c.queue(f(3, 40), 0); // 120 > 100 → drop f(1) (40), add f(3) (40)
    assert_eq!(dropped, 1);
    // Net out_bytes unchanged (80), so the delta over this op is 0 (+40 − 40).
    assert_eq!(
        c.take_inflight_delta(),
        0,
        "drop-head: +40 added − 40 evicted = 0 net"
    );
    // running stays at 80 (matches out_bytes).
    assert_eq!(running, c.out_bytes() as i64);

    // flush all → delta −(bytes sent). Drain the peer so the writes complete.
    assert_eq!(c.flush(0), WriteStatus::Drained);
    let after_flush = c.take_inflight_delta();
    assert_eq!(after_flush, -80, "flush drained 80 queued bytes → −80");
    running += after_flush;
    assert_eq!(running, 0, "sum of all deltas == final out_bytes (0)");
    assert_eq!(c.out_bytes(), 0);
    // Consume what the peer received so the socket buffer doesn't wedge the test.
    let mut sink = [0u8; 256];
    let _ = client.read(&mut sink);
}

/// A CoDel staleness drop folds its evicted bytes into the delta too, so the
/// running sum still equals `out_bytes` when CoDel drops a stale frame.
#[test]
fn inflight_delta_tracks_codel_staleness_drop() {
    let (server, peer) = pair();
    peer.set_nonblocking(true).unwrap();
    let mut c = Connection::new(server, 1 << 20);
    c.set_codel(CodelParams {
        target_ns: TARGET_NS,
        interval_ns: INTERVAL_NS,
    });

    let mut running: i64 = 0;
    // Drive one interval at 6 ms sojourn to flip into the overloaded regime.
    for k in 0..=20u8 {
        let now = (k as u64 + 1) * 6_000_000;
        let enqueue = now - 6_000_000;
        c.queue(small(k), enqueue);
        assert_eq!(c.flush(now), WriteStatus::Drained);
        running += c.take_inflight_delta();
        assert_eq!(running, c.out_bytes() as i64);
    }
    assert!(c.is_overloaded());

    // Two stale frames: the older is CoDel-dropped on dequeue, the newer sent.
    let now = 200_000_000;
    c.queue(small(98), now - 13_000_000);
    c.queue(small(99), now - 12_000_000);
    running += c.take_inflight_delta(); // two +10 enqueues
    assert_eq!(running, c.out_bytes() as i64);
    let dropped_before = c.codel_dropped();
    assert_eq!(c.flush(now), WriteStatus::Drained);
    assert_eq!(
        c.codel_dropped(),
        dropped_before + 1,
        "older stale frame dropped"
    );
    running += c.take_inflight_delta(); // −10 (CoDel drop) and −10 (sent)
    assert_eq!(
        running,
        c.out_bytes() as i64,
        "delta tracks CoDel drop + send"
    );
    assert_eq!(c.out_bytes(), 0);
}

// ---- CoDel time-in-queue freshness drop (SP10 §7) -------------------------

// folly defaults used by the deterministic timeline below.
const TARGET_NS: u64 = 5_000_000; // 5 ms
const INTERVAL_NS: u64 = 100_000_000; // 100 ms

/// A small frame (10 bytes) tagged by its first byte so we can identify which
/// frames the peer received. Small enough that every `flush` write succeeds
/// outright (no partial writes), keeping the CoDel timeline deterministic.
fn small(tag: u8) -> Bytes {
    Bytes::from(vec![tag; 10])
}

/// Drain the peer until exactly `expected` tags have been received in total
/// (cumulative). Retries on WouldBlock — macOS loopback delivers writes
/// asynchronously, so a byte written by `flush` may not be readable on the
/// peer until a later scheduler turn. Panics with a clear message after a
/// 2 s deadline so a real delivery bug still fails the test loudly.
fn drain_tags_until(peer: &mut StdTcpStream, into: &mut Vec<u8>, expected: usize) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    while into.len() < expected {
        let mut chunk = [0u8; 4096];
        match peer.read(&mut chunk) {
            Ok(0) => {}
            Ok(n) => {
                // Frames are a fixed 10 bytes; record each frame's tag byte.
                let mut i = 0;
                while i < n {
                    into.push(chunk[i]);
                    i += 10;
                }
            }
            Err(ref e) if e.kind() == ErrorKind::WouldBlock => {}
            Err(e) => panic!("peer read failed: {e}"),
        }
        if into.len() < expected {
            assert!(
                std::time::Instant::now() < deadline,
                "timed out waiting for tags: expected {expected}, got {}",
                into.len()
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }
}

/// (a) Frames whose sojourn stays under `target` are ALL sent — CoDel never
/// drops a fresh consumer's frames.
#[test]
fn codel_sends_all_fresh_frames() {
    let (server, mut peer) = pair();
    peer.set_nonblocking(true).unwrap();
    let mut c = Connection::new(server, 1 << 20);
    c.set_codel(CodelParams {
        target_ns: TARGET_NS,
        interval_ns: INTERVAL_NS,
    });

    let mut got = Vec::new();
    // Enqueue and flush 200 frames, each with sojourn = 1 ms (< target). Span
    // several interval boundaries (now climbs to ~600 ms): the interval
    // minimum is always 1 ms ≤ target, so `overloaded` never sets and nothing
    // drops.
    for k in 0..200u8 {
        let now = (k as u64) * 3_000_000; // 3 ms apart → ~600 ms total
        let enqueue = now.saturating_sub(1_000_000); // sojourn = 1 ms
        assert_eq!(c.queue(small(k), enqueue), 0);
        assert_eq!(c.flush(now), WriteStatus::Drained);
        drain_tags_until(&mut peer, &mut got, k as usize + 1);
    }

    assert_eq!(c.codel_dropped(), 0, "no fresh frame should be dropped");
    assert_eq!(got.len(), 200, "every fresh frame was delivered");
    assert_eq!(got, (0..200u8).collect::<Vec<_>>());
}

/// (b)+(c) Once the per-interval minimum sojourn exceeds `target`, the queue
/// enters the overloaded regime and drops frames whose sojourn > 2×target on
/// dequeue; when latency recovers below `target`, dropping stops and frames
/// flow again.
#[test]
fn codel_drops_stale_when_overloaded_then_recovers() {
    let (server, mut peer) = pair();
    peer.set_nonblocking(true).unwrap();
    let mut c = Connection::new(server, 1 << 20);
    c.set_codel(CodelParams {
        target_ns: TARGET_NS,
        interval_ns: INTERVAL_NS,
    });
    let mut got = Vec::new();

    // ── Phase 1: drive one full interval with every sojourn = 6 ms (> target
    // 5 ms but < 2×target 10 ms, so these are SENT, not dropped). This makes
    // the interval minimum 6 ms; crossing the interval boundary flips the
    // queue into the overloaded regime. tag bytes 0..=20.
    for k in 0..=20u8 {
        let now = (k as u64 + 1) * 6_000_000; // 6,12,…,126 ms → spans 100 ms
        let enqueue = now - 6_000_000; // sojourn = 6 ms for every frame
        assert_eq!(c.queue(small(k), enqueue), 0);
        assert_eq!(c.flush(now), WriteStatus::Drained);
        drain_tags_until(&mut peer, &mut got, k as usize + 1);
    }
    // All 6-ms-sojourn frames were sent (sojourn < 2×target); none dropped yet.
    assert_eq!(c.codel_dropped(), 0);
    assert_eq!(got.len(), 21);
    assert!(c.is_overloaded(), "interval min 6 ms > target ⇒ overloaded");

    // ── Phase 2: now overloaded. Enqueue TWO stale frames (sojourn 12 ms >
    // 2×target 10 ms): tag 98 (older) then tag 99 (newest). On dequeue the
    // OLDER one is DROPPED (counter up, its bytes reclaimed) but the NEWEST is
    // KEPT and sent — CoDel never drops the last/freshest frame, so
    // freshest-wins still holds even when the whole backlog is stale.
    let now = 200_000_000; // 200 ms (within the next interval)
    let before_dropped = c.codel_dropped();
    let before_got = got.len();
    c.queue(small(98), now - 13_000_000); // older stale frame, sojourn 13 ms
    c.queue(small(99), now - 12_000_000); // newest stale frame, sojourn 12 ms
    assert_eq!(c.out_bytes(), 20);
    assert_eq!(c.flush(now), WriteStatus::Drained);
    drain_tags_until(&mut peer, &mut got, before_got + 1);
    assert_eq!(
        c.codel_dropped(),
        before_dropped + 1,
        "older stale frame dropped"
    );
    assert_eq!(
        c.out_bytes(),
        0,
        "queue fully drained (one dropped, one sent)"
    );
    assert_eq!(
        got.len(),
        before_got + 1,
        "the freshest frame still reached peer"
    );
    assert_eq!(
        *got.last().unwrap(),
        99,
        "freshest-wins: newest frame delivered"
    );

    // ── Phase 3: latency recovers. Drive a full interval with sojourn = 1 ms
    // (< target). The interval minimum is now 1 ms ≤ target, so crossing the
    // boundary clears `overloaded`; a subsequent stale frame is no longer
    // dropped — it flows. tag bytes 100..=130 (1 ms sojourn, sent).
    let base = 300_000_000u64; // 300 ms
    let phase3_got = got.len(); // tags received so far (Phase 1 + tag 99)
    for k in 0..=30u8 {
        let now = base + (k as u64) * 5_000_000; // 5 ms apart → spans 150 ms
        let enqueue = now - 1_000_000; // sojourn 1 ms
        c.queue(small(100 + k), enqueue);
        assert_eq!(c.flush(now), WriteStatus::Drained);
        drain_tags_until(&mut peer, &mut got, phase3_got + k as usize + 1);
    }
    assert!(!c.is_overloaded(), "interval min 1 ms ≤ target ⇒ recovered");
    let recovered_sent = got.len();
    assert_eq!(
        c.codel_dropped(),
        before_dropped + 1,
        "no new drops once fresh"
    );

    // A frame that WOULD have been dropped while overloaded (sojourn 12 ms) is
    // now sent, because the queue recovered.
    let now = 500_000_000;
    c.queue(small(200), now - 12_000_000);
    assert_eq!(c.flush(now), WriteStatus::Drained);
    drain_tags_until(&mut peer, &mut got, recovered_sent + 1);
    assert_eq!(c.codel_dropped(), before_dropped + 1, "recovered ⇒ no drop");
    assert_eq!(got.len(), recovered_sent + 1, "the once-stale frame flowed");
    assert_eq!(*got.last().unwrap(), 200);
}

/// `target_ns == 0` disables CoDel: even a wildly stale frame is sent (pure
/// drop-head behaviour, the Phase-1/2 invariant).
#[test]
fn codel_disabled_sends_even_stale_frames() {
    let (server, mut peer) = pair();
    peer.set_nonblocking(true).unwrap();
    let mut c = Connection::new(server, 1 << 20); // CoDel disabled by default
    let mut got = Vec::new();

    // A frame 1 full second stale, flushed with CoDel off → still sent.
    c.queue(small(7), 0);
    assert_eq!(c.flush(1_000_000_000), WriteStatus::Drained);
    drain_tags_until(&mut peer, &mut got, 1);
    assert_eq!(c.codel_dropped(), 0);
    assert_eq!(got, vec![7]);
}

// ---- read_frames parses a masked client frame ----------------------------
#[test]
fn read_frames_parses_masked_hello() {
    let (server, mut client) = pair();
    let mut conn = Connection::new(server, 1 << 20);

    // RFC 6455 §5.7 masked "Hello".
    client
        .write_all(&[
            0x81, 0x85, 0x37, 0xfa, 0x21, 0x3d, 0x7f, 0x9f, 0x4d, 0x51, 0x58,
        ])
        .unwrap();
    client.flush().unwrap();

    // Give the bytes a moment to land, then read until we get the frame.
    let mut scratch = BytesMut::new();
    let frames = read_until_frames(&mut conn, &mut scratch, 1);
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].opcode, frame::OpCode::Text);
    assert_eq!(&frames[0].payload[..], b"Hello");
}

// ---- read_frames partial --------------------------------------------------
#[test]
fn read_frames_keeps_incomplete_remainder() {
    let (server, mut client) = pair();
    let mut conn = Connection::new(server, 1 << 20);
    let mut scratch = BytesMut::new();

    let full = [
        0x81u8, 0x85, 0x37, 0xfa, 0x21, 0x3d, 0x7f, 0x9f, 0x4d, 0x51, 0x58,
    ];
    // Send only the first 3 bytes.
    client.write_all(&full[..3]).unwrap();
    client.flush().unwrap();

    // Spin until those 3 bytes have landed in scratch, asserting no frame
    // is ever produced from the partial header.
    let mut tries = 0;
    loop {
        let frames = conn.read_frames(&mut scratch, 1 << 20).unwrap();
        assert!(frames.is_empty(), "no frame from a partial header");
        if scratch.len() == 3 {
            break;
        }
        tries += 1;
        assert!(tries < 1000, "partial bytes never arrived");
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    assert_eq!(scratch.len(), 3, "remainder kept for next read");

    // Send the rest; the next read completes the frame.
    client.write_all(&full[3..]).unwrap();
    client.flush().unwrap();
    let frames = read_until_frames(&mut conn, &mut scratch, 1);
    assert_eq!(frames.len(), 1);
    assert_eq!(&frames[0].payload[..], b"Hello");
    assert!(scratch.is_empty(), "buffer fully consumed");
}

// ---- read scratch capacity ------------------------------------------------
/// A masked client text frame (RFC 6455 §5.3): FIN+text, masked, with the
/// 16-bit extended length used by payloads >= 126 bytes.
fn masked_text_frame(payload: &[u8]) -> Vec<u8> {
    assert!(payload.len() < 65536, "test helper: 16-bit length only");
    let mut out = Vec::with_capacity(payload.len() + 8);
    out.push(0x81); // FIN + text
    out.push(0x80 | 126); // MASK + 16-bit extended length follows
    out.extend_from_slice(&(payload.len() as u16).to_be_bytes());
    let key = [0x37u8, 0xfa, 0x21, 0x3d];
    out.extend_from_slice(&key);
    for (i, b) in payload.iter().enumerate() {
        out.push(b ^ key[i % 4]);
    }
    out
}

/// F14: the read scratch is per-connection state that must not pin a
/// burst-sized allocation forever. After a read cycle that ends FULLY
/// drained (no partial-frame remainder), the buffer's spare capacity must
/// shrink back toward the 8 KiB floor — otherwise every connection that
/// ever received one large frame holds that frame's buffer for its whole
/// (possibly hours-long) lifetime.
#[test]
fn read_scratch_shrinks_after_fully_drained_cycle() {
    let (server, mut client) = pair();
    let mut conn = Connection::new(server, 1 << 20);
    let mut scratch = BytesMut::new();

    // One 32 KiB text frame — well past the 8 KiB floor — so the parse
    // pass must grow the scratch to hold it.
    let payload = vec![b'x'; 32 * 1024];
    client.write_all(&masked_text_frame(&payload)).unwrap();
    client.flush().unwrap();

    let frames = read_until_frames(&mut conn, &mut scratch, 1);
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].payload.len(), 32 * 1024);

    // The cycle ended fully drained: the oversized capacity must not persist.
    assert!(scratch.is_empty(), "no remainder after the full frame");
    assert!(
        scratch.capacity() <= 8 * 1024,
        "scratch capacity {} must shrink to the 8 KiB floor after a drained cycle",
        scratch.capacity()
    );
}

/// F14 counterpart: a cycle that ends with a partial-frame remainder must
/// KEEP its capacity — the buffered bytes belong to a large frame in flight
/// and the completion read needs the space.
#[test]
fn read_scratch_keeps_capacity_while_remainder_pending() {
    let (server, mut client) = pair();
    let mut conn = Connection::new(server, 1 << 20);
    let mut scratch = BytesMut::new();

    // Send a 32 KiB frame, then a second one of which only the header
    // lands: the cycle ends with a partial remainder in the scratch.
    let payload = vec![b'y'; 32 * 1024];
    let mut wire = masked_text_frame(&payload);
    let second = masked_text_frame(&payload);
    wire.extend_from_slice(&second[..14]); // base header + ext len + mask key
    client.write_all(&wire).unwrap();
    client.flush().unwrap();

    let frames = read_until_frames(&mut conn, &mut scratch, 1);
    assert_eq!(frames.len(), 1);
    assert_eq!(scratch.len(), 14, "partial second frame buffered");
    assert!(
        scratch.capacity() > 8 * 1024,
        "a pending large frame keeps its capacity"
    );
}

// ---- read EOF -------------------------------------------------------------
#[test]
fn read_frames_eof_with_empty_scratch_is_closed() {
    let (server, client) = pair();
    let mut conn = Connection::new(server, 1 << 20);
    let mut scratch = BytesMut::new();

    // Peer closes its end.
    drop(client);

    // Spin until the EOF is observed (the close may take a moment to
    // propagate; before it does, read() returns WouldBlock -> empty Ok).
    let mut tries = 0;
    loop {
        match conn.read_frames(&mut scratch, 1 << 20) {
            Err(ConnError::Closed) => break,
            Ok(frames) => {
                assert!(frames.is_empty());
                tries += 1;
                assert!(tries < 1000, "EOF never observed");
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            Err(other) => panic!("unexpected error: {other:?}"),
        }
    }
}

/// Repeatedly read (sleeping briefly between tries to let the loopback
/// deliver) until at least `want` frames have been collected.
fn read_until_frames(conn: &mut Connection, scratch: &mut BytesMut, want: usize) -> Vec<Frame> {
    let mut collected = Vec::new();
    for _ in 0..1000 {
        let frames = conn.read_frames(scratch, 1 << 20).expect("read_frames ok");
        collected.extend(frames);
        if collected.len() >= want {
            return collected;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    panic!("did not collect {want} frame(s); got {}", collected.len());
}

// ---- G2: TLS handshake flight blocked on a full send buffer ---------------

/// A TLS handshake flight write that hits `WouldBlock` with
/// `wants_write()` still true must surface [`DrainStatus::NeedsWrite`], the
/// caller's cue to arm WRITABLE, and a later re-drive must complete the
/// flight. `worker::tests::tls_handshake_completes_when_flight_write_blocks`
/// is the same scenario through the real event handlers.
#[test]
fn drain_head_bytes_signals_needs_write_when_flight_blocks() {
    use crate::transport::conn::tls_test_support as tlsup;

    let (server_stream, mut client_sock) = tlsup::pair_tiny_tls();
    let (server_cfg, cert_der) = tlsup::bloated_server_config();
    let tls = rustls::server::ServerConnection::new(server_cfg).unwrap();
    let mut conn = Connection::new_tls(server_stream, Box::new(tls), 1 << 20);
    let mut client = tlsup::tls_client(&cert_der);

    // The client sends its ClientHello (small — only the server cert is
    // bloated).
    while client.wants_write() {
        client.write_tls(&mut client_sock).unwrap();
    }

    // (a) The first drain that sees the ClientHello generates the flight
    // and blocks mid-write: NeedsWrite with wants_write still true. (Loop
    // until the hello has landed; earlier drains just return Ok.)
    let mut buf = BytesMut::new();
    let mut attempts = 0;
    loop {
        attempts += 1;
        assert!(attempts < 1000, "ClientHello never arrived");
        match conn.drain_head_bytes(&mut buf) {
            DrainStatus::NeedsWrite => break,
            DrainStatus::Ok => {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            DrainStatus::Closed => panic!("unexpected Closed mid-handshake"),
        }
    }
    assert!(
        conn.tls_wants_write(),
        "NeedsWrite must mean the flight is half-written"
    );

    // (b) The worker's writable-drive behaviour: pump the client (opening
    // its receive window) and re-drive the drain until the flight
    // completes, bounded so a real stall fails fast.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        assert!(
            std::time::Instant::now() < deadline,
            "flight never completed across writable re-drives"
        );
        tlsup::pump_client(&mut client, &mut client_sock);
        match conn.drain_head_bytes(&mut buf) {
            DrainStatus::Ok => break,
            DrainStatus::NeedsWrite => {}
            DrainStatus::Closed => panic!("unexpected Closed completing the flight"),
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    assert!(!conn.tls_wants_write(), "flight fully written");
    // The client now needs a final pump round (or two) to ingest the tail
    // of the flight and finish its side of the handshake.
    let client_deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while client.is_handshaking() {
        assert!(
            std::time::Instant::now() < client_deadline,
            "client never completed the handshake behind the completed flight"
        );
        tlsup::pump_client(&mut client, &mut client_sock);
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
}
