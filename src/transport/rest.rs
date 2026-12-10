//! REST handoff for the per-core transport (SP9 §3.4).
//!
//! The `mio` worker owns the listener and accepts every connection. WebSocket
//! clients are driven on the worker thread; a plain HTTP request (a Pusher REST
//! publish, `POST /apps/{id}/events`) cannot be served there. Instead the worker
//! hands the raw connection — plus the request head bytes it already read — to the
//! tokio runtime, where the axum [`Router`] serves it.
//!
//! The pieces:
//!
//! * [`RestConn`] — the unit of handoff: a `std::net::TcpStream` (ownership of
//!   the accepted fd, moved out of mio) plus the `prefix` bytes already consumed
//!   from the socket during head detection (these MUST be replayed before any
//!   further reads, or the HTTP parser sees a truncated request). For TLS
//!   connections, the live rustls `ServerConnection` is also carried so the
//!   async REST plane can continue driving the encrypted session.
//! * [`mio_to_std`] — the single audited `unsafe` site: transfer fd ownership
//!   from a `mio::net::TcpStream` to a `std::net::TcpStream` with no
//!   double-close. The crate root is `#![deny(unsafe_code)]`; this function
//!   opts in locally.
//! * `Rewind` — an `AsyncRead`/`AsyncWrite` adapter that yields `prefix`
//!   first, then delegates to the live tokio stream (plain path).
//! * `TlsRestStream` — an `AsyncRead`/`AsyncWrite` adapter that drives the
//!   synchronous rustls `ServerConnection` over a tokio `TcpStream`. It replays
//!   `prefix` (the already-decrypted HTTP head bytes) first, then pulls further
//!   plaintext from the TLS session. Reads process EVERY TLS record found in a
//!   single socket read ([`drain_tls_records`], G4) and stash any plaintext
//!   that overflows the caller's buffer. Waker-driven: uses
//!   `poll_read_ready`/`poll_write_ready` + `try_read`/`try_write` and returns
//!   `Poll::Pending` (never busy-loops) when the TCP socket isn't ready.
//! * [`serve`] — the tokio task: loop on the handoff channel, wrap each
//!   `RestConn` in the appropriate adapter, and serve it with hyper-util's auto
//!   (HTTP/1+2) connection builder against the cloned `Router` (each connection
//!   on its own `tokio::spawn` so a slow REST client never blocks the handoff
//!   loop).

use axum::Router;
use rustls::server::ServerConnection as TlsConn;
use std::io::{self, Read, Write};
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::mpsc::UnboundedReceiver;

pub struct RestConn {
    pub fd_stream: std::net::TcpStream,
    pub prefix: Vec<u8>,
    pub tls: Option<Box<TlsConn>>,
}

/// Transfer ownership of the accepted fd from a `mio::net::TcpStream` to a
/// `std::net::TcpStream`.
///
/// This is the sole `unsafe` site in the crate (root is `#![deny(unsafe_code)]`).
/// The caller MUST have deregistered `mio_stream` from its `Poll` and dropped
/// its slab entry first, so mio's registry no longer references the fd.
#[allow(unsafe_code)]
pub fn mio_to_std(mio_stream: mio::net::TcpStream) -> std::net::TcpStream {
    use std::os::fd::{FromRawFd, IntoRawFd};
    // SAFETY: into_raw_fd transfers ownership of the fd out of the mio stream
    // (mio will NOT close it — it forgets the fd); from_raw_fd takes sole
    // ownership into the std stream (which WILL close it on drop). Exactly one
    // owner at all times — no double-close, no use-after-close.
    let raw = mio_stream.into_raw_fd();
    unsafe { std::net::TcpStream::from_raw_fd(raw) }
}

struct Rewind {
    prefix: Vec<u8>,
    pos: usize,
    inner: tokio::net::TcpStream,
}

impl Rewind {
    fn new(prefix: Vec<u8>, inner: tokio::net::TcpStream) -> Self {
        Self {
            prefix,
            pos: 0,
            inner,
        }
    }
}

impl AsyncRead for Rewind {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.pos < this.prefix.len() {
            let remaining = &this.prefix[this.pos..];
            let n = remaining.len().min(buf.remaining());
            buf.put_slice(&remaining[..n]);
            this.pos += n;
            if this.pos >= this.prefix.len() {
                this.prefix = Vec::new();
                this.pos = 0;
            }
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut this.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for Rewind {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }
}

struct TlsRestStream {
    tcp: tokio::net::TcpStream,
    tls: Box<TlsConn>,
    prefix: Vec<u8>,
    prefix_pos: usize,
    out_ct: Vec<u8>,
    out_pos: usize,
    in_pt: Vec<u8>,
    in_pos: usize,
}

impl TlsRestStream {
    fn poll_flush_ct(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        loop {
            while self.out_pos < self.out_ct.len() {
                match self.tcp.poll_write_ready(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                    Poll::Ready(Ok(())) => {}
                }
                match self.tcp.try_write(&self.out_ct[self.out_pos..]) {
                    Ok(0) => {
                        return Poll::Ready(Err(io::Error::new(
                            io::ErrorKind::WriteZero,
                            "tls rest: socket closed",
                        )));
                    }
                    Ok(n) => self.out_pos += n,
                    Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                        continue;
                    }
                    Err(ref e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) => return Poll::Ready(Err(e)),
                }
            }
            self.out_ct.clear();
            self.out_pos = 0;

            if !self.tls.wants_write() {
                return Poll::Ready(Ok(()));
            }
            match self.tls.write_tls(&mut self.out_ct) {
                Ok(0) => {
                    return Poll::Ready(Ok(()));
                }
                Ok(_) => {
                    self.out_pos = 0;
                }
                Err(e) => return Poll::Ready(Err(e)),
            }
        }
    }

    fn take_in_pt(&mut self, buf: &mut ReadBuf<'_>) -> usize {
        if self.in_pos >= self.in_pt.len() {
            return 0;
        }
        let remaining = &self.in_pt[self.in_pos..];
        let n = remaining.len().min(buf.remaining());
        buf.put_slice(&remaining[..n]);
        self.in_pos += n;
        if self.in_pos >= self.in_pt.len() {
            self.in_pt = Vec::new();
            self.in_pos = 0;
        }
        n
    }
}

fn drain_tls_records(
    tls: &mut TlsConn,
    cursor: &mut std::io::Cursor<&[u8]>,
    plaintext: &mut Vec<u8>,
) -> io::Result<()> {
    let mut chunk = [0u8; 16 * 1024];
    while cursor.position() < cursor.get_ref().len() as u64 {
        match tls.read_tls(cursor) {
            Ok(0) => return Ok(()),
            Ok(_) => {}
            Err(e) => return Err(e),
        }
        if let Err(e) = tls.process_new_packets() {
            return Err(io::Error::new(io::ErrorKind::InvalidData, e));
        }
        loop {
            match tls.reader().read(&mut chunk) {
                Ok(0) => return Ok(()),
                Ok(n) => plaintext.extend_from_slice(&chunk[..n]),
                Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) => return Err(e),
            }
        }
    }
    Ok(())
}

impl AsyncRead for TlsRestStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();

        if this.prefix_pos < this.prefix.len() {
            let remaining = &this.prefix[this.prefix_pos..];
            let n = remaining.len().min(buf.remaining());
            buf.put_slice(&remaining[..n]);
            this.prefix_pos += n;
            if this.prefix_pos >= this.prefix.len() {
                this.prefix = Vec::new();
                this.prefix_pos = 0;
            }
            return Poll::Ready(Ok(()));
        }

        if this.take_in_pt(buf) > 0 {
            return Poll::Ready(Ok(()));
        }

        let mut chunk = [0u8; 16 * 1024];

        match this.tls.reader().read(&mut chunk) {
            Ok(0) => return Poll::Ready(Ok(())),
            Ok(n) => {
                this.in_pt.extend_from_slice(&chunk[..n]);
                this.take_in_pt(buf);
                return Poll::Ready(Ok(()));
            }
            Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {}
            Err(e) => return Poll::Ready(Err(e)),
        }

        match this.tcp.poll_read_ready(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            Poll::Ready(Ok(())) => {}
        }

        let mut ct_buf = [0u8; 16 * 1024];
        let n = match this.tcp.try_read(&mut ct_buf) {
            Ok(0) => {
                return Poll::Ready(Ok(()));
            }
            Ok(n) => n,
            Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                match this.tcp.poll_read_ready(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                    Poll::Ready(Ok(())) => {
                        cx.waker().wake_by_ref();
                        return Poll::Pending;
                    }
                }
            }
            Err(e) => return Poll::Ready(Err(e)),
        };

        let mut cursor = std::io::Cursor::new(&ct_buf[..n]);
        if let Err(e) = drain_tls_records(&mut this.tls, &mut cursor, &mut this.in_pt) {
            return Poll::Ready(Err(e));
        }

        let _ = this.poll_flush_ct(cx);

        if this.take_in_pt(buf) > 0 {
            return Poll::Ready(Ok(()));
        }

        match this.tls.reader().read(&mut chunk) {
            Ok(0) => Poll::Ready(Ok(())), // TLS close_notify received
            Ok(n) => {
                this.in_pt.extend_from_slice(&chunk[..n]);
                this.take_in_pt(buf);
                Poll::Ready(Ok(()))
            }
            Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                match this.tcp.poll_read_ready(cx) {
                    Poll::Pending => Poll::Pending,
                    Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
                    Poll::Ready(Ok(())) => {
                        cx.waker().wake_by_ref();
                        Poll::Pending
                    }
                }
            }
            Err(e) => Poll::Ready(Err(e)),
        }
    }
}

impl AsyncWrite for TlsRestStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();

        if this.out_pos < this.out_ct.len() || this.tls.wants_write() {
            match this.poll_flush_ct(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Ready(Ok(())) => {}
            }
        }

        let n = match this.tls.writer().write(buf) {
            Ok(n) => n,
            Err(e) => return Poll::Ready(Err(e)),
        };

        if let Poll::Ready(Err(e)) = this.poll_flush_ct(cx) {
            return Poll::Ready(Err(e));
        }

        Poll::Ready(Ok(n))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();

        match this.poll_flush_ct(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            Poll::Ready(Ok(())) => {}
        }

        Pin::new(&mut this.tcp).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();

        this.tls.send_close_notify();

        match this.poll_flush_ct(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
            Poll::Ready(Ok(())) => {}
        }

        Pin::new(&mut this.tcp).poll_shutdown(cx)
    }
}

const MAX_ACTIVE_REST_CONNS: usize = 4096;

pub async fn serve(mut rx: UnboundedReceiver<RestConn>, router: Router) {
    let sem = std::sync::Arc::new(tokio::sync::Semaphore::new(MAX_ACTIVE_REST_CONNS));
    while let Some(conn) = rx.recv().await {
        let Ok(permit) = sem.clone().try_acquire_owned() else {
            tracing::warn!("percore REST handoff saturated; dropping incoming connection");
            drop(conn);
            continue;
        };
        let router = router.clone();
        tokio::spawn(async move {
            let _permit = permit;
            if let Err(e) = serve_one(conn, router).await {
                tracing::debug!(error = %e, "percore REST connection ended with error");
            }
        });
    }
}

async fn serve_one(
    conn: RestConn,
    router: Router,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let RestConn {
        fd_stream,
        prefix,
        tls,
    } = conn;
    fd_stream.set_nonblocking(true)?;
    let tokio_stream = tokio::net::TcpStream::from_std(fd_stream)?;

    let service = hyper_util::service::TowerToHyperService::new(router);
    let mut builder =
        hyper_util::server::conn::auto::Builder::new(hyper_util::rt::TokioExecutor::new());
    builder
        .http1()
        .max_headers(crate::transport::handshake::MAX_HEADERS)
        .header_read_timeout(std::time::Duration::from_secs(10));
    builder.http1().timer(hyper_util::rt::TokioTimer::new());

    const REST_CONN_MAX_LIFETIME: std::time::Duration = std::time::Duration::from_secs(120);

    match tls {
        None => {
            let rewind = Rewind::new(prefix, tokio_stream);
            let io = hyper_util::rt::TokioIo::new(rewind);
            tokio::time::timeout(
                REST_CONN_MAX_LIFETIME,
                builder.serve_connection(io, service),
            )
            .await
            .map_err(|_| -> Box<dyn std::error::Error + Send + Sync> {
                "REST connection idle/lifetime timeout".into()
            })??;
        }
        Some(tls_conn) => {
            let tls_stream = TlsRestStream {
                tcp: tokio_stream,
                tls: tls_conn,
                prefix,
                prefix_pos: 0,
                out_ct: Vec::new(),
                out_pos: 0,
                in_pt: Vec::new(),
                in_pos: 0,
            };
            let io = hyper_util::rt::TokioIo::new(tls_stream);
            tokio::time::timeout(
                REST_CONN_MAX_LIFETIME,
                builder.serve_connection(io, service),
            )
            .await
            .map_err(|_| -> Box<dyn std::error::Error + Send + Sync> {
                "REST connection idle/lifetime timeout".into()
            })??;
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustls::ClientConnection;
    use std::sync::Arc;

    /// Build an in-memory rustls pair with the handshake already complete: the
    /// server end is exactly what `TlsRestStream` drives (a
    /// `ServerConnection`), and the paired raw client is what produces its
    /// ciphertext. Follows the conn.rs `tls_test_support` conventions (raw
    /// client/server pairs driven by hand) but stays fully in memory — no
    /// sockets, so record boundaries are exactly what the test writes.
    pub(super) fn tls_pair() -> (TlsConn, ClientConnection) {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])
            .expect("rcgen: generate self-signed cert");
        let key = rustls::pki_types::PrivateKeyDer::Pkcs8(cert.signing_key.serialize_der().into());
        let server_config = rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert.cert.der().clone()], key)
            .expect("build rustls server config");

        let mut roots = rustls::RootCertStore::empty();
        roots.add(cert.cert.der().clone()).expect("trust test cert");
        let client_config = rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let name = rustls::pki_types::ServerName::try_from("localhost").expect("parse name");

        let mut server = TlsConn::new(Arc::new(server_config)).expect("server connection");
        let mut client =
            ClientConnection::new(Arc::new(client_config), name).expect("client connection");
        complete_handshake(&mut server, &mut client);
        (server, client)
    }

    /// Shuttle handshake flights between the pair through a scratch buffer
    /// until neither side is handshaking. Feeding the server reuses
    /// [`drain_tls_records`] (dogfooding: the same record-drain the fix owns);
    /// feeding the client loops `read_tls`/`process_new_packets` until the
    /// flight's bytes are exhausted — `read_tls` ingests at most ~4 KiB per
    /// call, the exact chunking G4 is about.
    fn complete_handshake(server: &mut TlsConn, client: &mut ClientConnection) {
        let mut wire = Vec::new();
        for _ in 0..20 {
            if !server.is_handshaking() && !client.is_handshaking() {
                return;
            }
            if client.wants_write() {
                client.write_tls(&mut wire).expect("client flight");
                let mut scratch = Vec::new();
                drain_tls_records(server, &mut io::Cursor::new(&wire), &mut scratch)
                    .expect("server ingests client flight");
                assert!(scratch.is_empty(), "no plaintext during handshake");
                wire.clear();
            }
            if server.wants_write() {
                server.write_tls(&mut wire).expect("server flight");
                let mut cursor = io::Cursor::new(&wire);
                while cursor.position() < wire.len() as u64 {
                    client
                        .read_tls(&mut cursor)
                        .expect("client read_tls of flight");
                    client
                        .process_new_packets()
                        .expect("client TLS state machine");
                }
                wire.clear();
            }
        }
        panic!("in-memory TLS handshake did not complete in 20 rounds");
    }

    /// Have the client emit one application-data record per `write_tls` call:
    /// `writer().write_all` buffers the plaintext, `write_tls` drains it into
    /// exactly one record on the wire (payloads stay under the 16 KiB max
    /// fragment). Consecutive calls append, so one buffer ends up holding
    /// several complete records back-to-back — like one big TCP read.
    pub(super) fn emit_record(client: &mut ClientConnection, wire: &mut Vec<u8>, payload: &[u8]) {
        client
            .writer()
            .write_all(payload)
            .expect("client buffers plaintext");
        client.write_tls(wire).expect("client emits record");
    }

    /// G4: a single buffer holding TWO complete records — both plaintexts must
    /// surface, in order, with nothing lost. The payloads are 4 KiB each so the
    /// combined wire size exceeds the ~4 KiB chunk `read_tls` ingests per call:
    /// this is exactly the burst the single-record handoff truncated (it
    /// dropped every ciphertext byte past the first chunk, cutting the second
    /// record's tail out of the HTTP byte stream).
    #[test]
    fn drain_tls_records_yields_every_record_in_a_multi_record_buffer() {
        let (mut server, mut client) = tls_pair();

        let p1: Vec<u8> = (0..4000u32).map(|i| (i % 251) as u8).collect();
        let p2: Vec<u8> = (0..4000u32).map(|i| 0x80 | (i % 128) as u8).collect();

        let mut wire = Vec::new();
        emit_record(&mut client, &mut wire, &p1);
        emit_record(&mut client, &mut wire, &p2);
        assert!(
            wire.len() > 4096,
            "precondition: two records must exceed one read_tls chunk, wire={}B",
            wire.len()
        );

        let mut plaintext = Vec::new();
        drain_tls_records(&mut server, &mut io::Cursor::new(&wire), &mut plaintext)
            .expect("drain must not fail");

        let mut expected = p1.clone();
        expected.extend_from_slice(&p2);
        assert_eq!(
            plaintext,
            expected,
            "both records' plaintext must surface in order (got {} of {} bytes)",
            plaintext.len(),
            expected.len()
        );
    }

    /// Two small pipelined requests in one buffer (well under one ~4 KiB
    /// chunk) — the common pipelining case: `process_new_packets` parses both
    /// records in one go and the drain must keep both plaintexts surfacing.
    #[test]
    fn drain_tls_records_yields_both_small_pipelined_records() {
        let (mut server, mut client) = tls_pair();

        let p1 = b"GET /apps/tls-app/channels HTTP/1.1\r\nHost: pylon\r\n\r\n";
        let p2 = b"GET /apps/tls-app/channels?filter=prefix HTTP/1.1\r\nHost: pylon\r\n\r\n";

        let mut wire = Vec::new();
        emit_record(&mut client, &mut wire, p1);
        emit_record(&mut client, &mut wire, p2);
        assert!(wire.len() <= 4096, "precondition: small pipelined pair");

        let mut plaintext = Vec::new();
        drain_tls_records(&mut server, &mut io::Cursor::new(&wire), &mut plaintext)
            .expect("drain must not fail");

        assert!(plaintext.starts_with(p1), "first request first");
        assert!(plaintext.ends_with(p2), "second request second");
        assert_eq!(plaintext.len(), p1.len() + p2.len(), "nothing lost");
    }

    /// A complete record followed by a PARTIAL second record: the first must
    /// surface now; the partial bytes live inside rustls's deframer and must
    /// complete — not be lost or double-fed — when the remainder arrives
    /// (models a request split across TCP segments). The two feeds go through
    /// SEPARATE cursors exactly like two `try_read` calls in `poll_read`.
    #[test]
    fn drain_tls_records_partial_tail_completes_on_next_feed() {
        let (mut server, mut client) = tls_pair();

        let p1 = b"first complete record";
        let p2: Vec<u8> = (0..2000u32).map(|i| (i % 199) as u8).collect();

        let mut wire = Vec::new();
        emit_record(&mut client, &mut wire, p1);
        let rec1_len = wire.len();
        emit_record(&mut client, &mut wire, &p2);
        // Split the second record's wire bytes 30 bytes in (a partial record),
        // keeping the large majority for the second feed.
        let split = rec1_len + 30;

        let mut plaintext = Vec::new();
        drain_tls_records(
            &mut server,
            &mut io::Cursor::new(&wire[..split]),
            &mut plaintext,
        )
        .expect("first drain");
        assert_eq!(plaintext, p1, "only the complete record surfaces");

        let mut rest = Vec::new();
        drain_tls_records(&mut server, &mut io::Cursor::new(&wire[split..]), &mut rest)
            .expect("second drain");
        assert_eq!(rest, p2, "the partial record completes from its remainder");
    }

    /// An empty ciphertext buffer is a no-op: Ok(()), nothing appended, no
    /// state consumed.
    #[test]
    fn drain_tls_records_empty_buffer_is_noop() {
        let (mut server, _client) = tls_pair();
        let mut plaintext = vec![1u8, 2, 3]; // pre-filled: must stay untouched
        drain_tls_records(&mut server, &mut io::Cursor::new(&[]), &mut plaintext)
            .expect("empty drain");
        assert_eq!(plaintext, vec![1, 2, 3]);
    }
}

#[cfg(test)]
mod stream_tests {
    use super::tests::{emit_record, tls_pair};
    use super::*;
    use rustls::ClientConnection;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// A connected TCP pair: the async server end the adapters drive, and a
    /// blocking client end the test drives by hand. The client gets a read
    /// timeout so a broken expectation fails the test instead of hanging it.
    fn tcp_pair() -> (tokio::net::TcpStream, std::net::TcpStream) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback");
        let addr = listener.local_addr().expect("listener addr");
        let client = std::net::TcpStream::connect(addr).expect("connect loopback");
        let (server, _) = listener.accept().expect("accept loopback");
        server
            .set_nonblocking(true)
            .expect("nonblocking server end");
        client
            .set_read_timeout(Some(std::time::Duration::from_secs(5)))
            .expect("client read timeout");
        (
            tokio::net::TcpStream::from_std(server).expect("adopt into tokio"),
            client,
        )
    }

    fn tls_rest_stream(tcp: tokio::net::TcpStream, tls: TlsConn, prefix: &[u8]) -> TlsRestStream {
        TlsRestStream {
            tcp,
            tls: Box::new(tls),
            prefix: prefix.to_vec(),
            prefix_pos: 0,
            out_ct: Vec::new(),
            out_pos: 0,
            in_pt: Vec::new(),
            in_pos: 0,
        }
    }

    /// Encrypt `payload` as one record and put it on the wire.
    fn client_send(client: &mut ClientConnection, sock: &mut std::net::TcpStream, payload: &[u8]) {
        let mut wire = Vec::new();
        emit_record(client, &mut wire, payload);
        sock.write_all(&wire).expect("client writes ciphertext");
    }

    /// Read from the socket until the client has `want` plaintext bytes or the
    /// peer closes. Returns `(plaintext, saw_close_notify)`.
    fn client_recv(
        client: &mut ClientConnection,
        sock: &mut std::net::TcpStream,
        want: usize,
    ) -> (Vec<u8>, bool) {
        let mut out = Vec::new();
        let mut ct = [0u8; 16 * 1024];
        let mut pt = [0u8; 16 * 1024];
        let mut closed = false;
        while out.len() < want && !closed {
            let n = match sock.read(&mut ct) {
                Ok(0) => break,
                Ok(n) => n,
                Err(e) => panic!("client socket read: {e}"),
            };
            let mut cursor = io::Cursor::new(&ct[..n]);
            while cursor.position() < n as u64 {
                client.read_tls(&mut cursor).expect("client read_tls");
                client.process_new_packets().expect("client TLS state");
            }
            loop {
                match client.reader().read(&mut pt) {
                    Ok(0) => {
                        closed = true;
                        break;
                    }
                    Ok(k) => out.extend_from_slice(&pt[..k]),
                    Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => break,
                    Err(e) => panic!("client plaintext read: {e}"),
                }
            }
        }
        (out, closed)
    }

    // ── Rewind (plain handoff) ────────────────────────────────────────────────

    /// The worker has already consumed the request head off the socket, so the
    /// HTTP parser must see those bytes FIRST and then continue seamlessly into
    /// whatever the client sends next — otherwise every handed-off request
    /// arrives truncated.
    #[tokio::test]
    async fn rewind_replays_the_prefix_before_the_sockets_own_bytes() {
        let (server, mut client) = tcp_pair();
        let mut rewind = Rewind::new(b"POST /apps/x/events HTTP/1.1\r\n".to_vec(), server);

        client
            .write_all(b"Host: pylon\r\n\r\n")
            .expect("client head tail");

        let want = b"POST /apps/x/events HTTP/1.1\r\nHost: pylon\r\n\r\n";
        let mut got = Vec::new();
        while got.len() < want.len() {
            let mut buf = [0u8; 8];
            let n = rewind.read(&mut buf).await.expect("rewind read");
            assert_ne!(n, 0, "unexpected EOF after {} bytes", got.len());
            got.extend_from_slice(&buf[..n]);
        }
        assert_eq!(
            got,
            want.to_vec(),
            "the prefix must precede the live socket bytes, with nothing lost at the seam"
        );
    }

    /// Writes are prefix-free: they go straight to the socket. hyper reaches
    /// `poll_write` (not only the vectored path) whenever it has a single
    /// buffer to send.
    #[tokio::test]
    async fn rewind_writes_and_shuts_down_through_to_the_socket() {
        let (server, mut client) = tcp_pair();
        let mut rewind = Rewind::new(Vec::new(), server);

        rewind
            .write_all(b"HTTP/1.1 200 OK\r\n\r\n")
            .await
            .expect("write");
        rewind.flush().await.expect("flush");
        rewind.shutdown().await.expect("shutdown");

        let mut got = Vec::new();
        client.read_to_end(&mut got).expect("client reads to EOF");
        assert_eq!(
            got,
            b"HTTP/1.1 200 OK\r\n\r\n".to_vec(),
            "the response must reach the peer, and shutdown must close the write side"
        );
    }

    // ── TlsRestStream ─────────────────────────────────────────────────────────

    /// Same contract as `Rewind`, but the prefix was decrypted by the worker
    /// and everything after it has to come through the live TLS session.
    #[tokio::test]
    async fn tls_stream_replays_the_decrypted_prefix_then_reads_through_the_session() {
        let (server_tls, mut client_tls) = tls_pair();
        let (tcp, mut sock) = tcp_pair();
        let mut stream = tls_rest_stream(tcp, server_tls, b"GET /health HTTP/1.1\r\n");

        client_send(&mut client_tls, &mut sock, b"Host: pylon\r\n\r\n");

        let want = b"GET /health HTTP/1.1\r\nHost: pylon\r\n\r\n";
        let mut got = Vec::new();
        while got.len() < want.len() {
            let mut buf = [0u8; 16];
            let n = stream.read(&mut buf).await.expect("tls read");
            assert_ne!(n, 0, "unexpected EOF after {} bytes", got.len());
            got.extend_from_slice(&buf[..n]);
        }
        assert_eq!(got, want.to_vec());
    }

    /// One TLS record can decrypt to far more plaintext than the caller's
    /// buffer accepts. The overflow has to be stashed and handed over across
    /// later reads — `ReadBuf::put_slice` panics past `remaining()`, and
    /// dropping the excess would corrupt the request body.
    #[tokio::test]
    async fn tls_stream_hands_over_plaintext_larger_than_the_callers_buffer() {
        let (server_tls, mut client_tls) = tls_pair();
        let (tcp, mut sock) = tcp_pair();
        let mut stream = tls_rest_stream(tcp, server_tls, &[]);

        let payload: Vec<u8> = (0..8000u32).map(|i| (i % 251) as u8).collect();
        client_send(&mut client_tls, &mut sock, &payload);

        let mut got = Vec::new();
        while got.len() < payload.len() {
            // Deliberately tiny: forces many partial hand-overs out of `in_pt`.
            let mut buf = [0u8; 97];
            let n = stream.read(&mut buf).await.expect("tls read");
            assert_ne!(
                n,
                0,
                "unexpected EOF after {} of {} bytes",
                got.len(),
                payload.len()
            );
            got.extend_from_slice(&buf[..n]);
        }
        assert_eq!(
            got, payload,
            "every decrypted byte must survive the hand-over"
        );
    }

    /// The response path: plaintext written to the adapter must come out of the
    /// peer's TLS session intact, and `shutdown` must queue a `close_notify` the
    /// peer can see (a bare TCP FIN would look like a truncation attack).
    #[tokio::test]
    async fn tls_stream_writes_are_decryptable_and_shutdown_sends_close_notify() {
        let (server_tls, mut client_tls) = tls_pair();
        let (tcp, mut sock) = tcp_pair();
        let mut stream = tls_rest_stream(tcp, server_tls, &[]);

        let body = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok";
        stream.write_all(body).await.expect("tls write");
        stream.flush().await.expect("tls flush");
        let (plaintext, _) = client_recv(&mut client_tls, &mut sock, body.len());
        assert_eq!(
            plaintext,
            body.to_vec(),
            "the peer must decrypt the response"
        );

        stream.shutdown().await.expect("tls shutdown");
        let (extra, closed) = client_recv(&mut client_tls, &mut sock, 1);
        assert!(extra.is_empty(), "no plaintext may follow the response");
        assert!(
            closed,
            "shutdown must send a TLS close_notify, not just a FIN"
        );
    }

    /// A peer that vanishes mid-session is a clean EOF for the reader, not an
    /// error and not a hang.
    #[tokio::test]
    async fn tls_stream_read_reports_eof_when_the_peer_disconnects() {
        let (server_tls, _client_tls) = tls_pair();
        let (tcp, sock) = tcp_pair();
        let mut stream = tls_rest_stream(tcp, server_tls, &[]);
        drop(sock);

        let mut buf = [0u8; 64];
        let n = stream.read(&mut buf).await.expect("EOF is not an error");
        assert_eq!(n, 0, "a closed peer must read as EOF");
    }

    /// Corrupt ciphertext must surface as an I/O error rather than being
    /// skipped: silently dropping an undecryptable record would splice
    /// unrelated bytes into the HTTP stream.
    #[tokio::test]
    async fn tls_stream_surfaces_a_corrupt_record_as_an_error() {
        let (server_tls, mut client_tls) = tls_pair();
        let (tcp, mut sock) = tcp_pair();
        let mut stream = tls_rest_stream(tcp, server_tls, &[]);

        let mut wire = Vec::new();
        emit_record(&mut client_tls, &mut wire, b"GET / HTTP/1.1\r\n\r\n");
        let last = wire.len() - 1;
        wire[last] ^= 0xff;
        sock.write_all(&wire)
            .expect("client writes a corrupt record");

        let mut buf = [0u8; 64];
        let err = stream
            .read(&mut buf)
            .await
            .expect_err("a record that fails to decrypt must not read as data");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData, "got: {err}");
    }

    /// `drain_tls_records` maps a decryption failure to `InvalidData` — the
    /// mapping `poll_read` depends on to distinguish "bad peer" from "need more
    /// bytes".
    #[test]
    fn drain_tls_records_maps_a_decrypt_failure_to_invalid_data() {
        let (mut server, mut client) = tls_pair();
        let mut wire = Vec::new();
        emit_record(&mut client, &mut wire, b"hello");
        let last = wire.len() - 1;
        wire[last] ^= 0xff;

        let mut plaintext = Vec::new();
        let err = drain_tls_records(&mut server, &mut io::Cursor::new(&wire), &mut plaintext)
            .expect_err("a corrupt record must not drain silently");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData, "got: {err}");
    }

    /// RFC 8446 §6.1: bytes after `close_notify` are ignored. The drain must
    /// stop cleanly on them rather than erroring or looping.
    #[test]
    fn drain_tls_records_ignores_data_after_close_notify() {
        let (mut server, mut client) = tls_pair();

        let mut goodbye = Vec::new();
        client.send_close_notify();
        client.write_tls(&mut goodbye).expect("client close_notify");
        let mut drained = Vec::new();
        drain_tls_records(&mut server, &mut io::Cursor::new(&goodbye), &mut drained)
            .expect("close_notify is a clean end");
        assert!(drained.is_empty(), "close_notify carries no plaintext");

        let mut trailing = Vec::new();
        emit_record(&mut client, &mut trailing, b"ignored");
        let mut after = Vec::new();
        drain_tls_records(&mut server, &mut io::Cursor::new(&trailing), &mut after)
            .expect("post-close_notify bytes are ignored, not an error");
        assert!(after.is_empty(), "nothing may surface after close_notify");
    }

    // ── serve (the handoff loop) ──────────────────────────────────────────────

    /// Hand off a connected socket to the REST plane; the returned client end
    /// is the "browser".
    fn handoff(
        tx: &tokio::sync::mpsc::UnboundedSender<RestConn>,
        prefix: &[u8],
    ) -> std::net::TcpStream {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind loopback");
        let addr = listener.local_addr().expect("listener addr");
        let client = std::net::TcpStream::connect(addr).expect("connect loopback");
        let (server, _) = listener.accept().expect("accept loopback");
        client
            .set_read_timeout(Some(std::time::Duration::from_secs(5)))
            .expect("client read timeout");
        tx.send(RestConn {
            fd_stream: server,
            prefix: prefix.to_vec(),
            tls: None,
        })
        .expect("handoff accepted");
        client
    }

    /// One malformed handed-off connection must not take the handoff loop with
    /// it: each connection is served on its own task, so the NEXT connection
    /// still gets a response. Multi-threaded because the client ends here are
    /// blocking sockets — on a current-thread runtime they would starve the
    /// very tasks whose output they are waiting for, and both assertions would
    /// then pass on an empty read.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn serve_survives_a_failed_connection_and_keeps_serving_the_next() {
        let router = Router::new().route("/ping", axum::routing::get(|| async { "pong" }));
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<RestConn>();
        let task = tokio::spawn(serve(rx, router));

        let mut bad = handoff(&tx, b"\x16\x03\x01 this is not HTTP\r\n\r\n");
        let mut junk = Vec::new();
        bad.read_to_end(&mut junk)
            .expect("the server must close a connection it cannot parse");
        let junk = String::from_utf8_lossy(&junk).into_owned();
        assert!(
            !junk.starts_with("HTTP/1.1 200"),
            "a malformed request must not be answered 200: {junk:?}"
        );

        let mut good = handoff(
            &tx,
            b"GET /ping HTTP/1.1\r\nHost: pylon\r\nConnection: close\r\n\r\n",
        );
        let mut answer = Vec::new();
        good.read_to_end(&mut answer).expect("read the response");
        let answer = String::from_utf8_lossy(&answer).into_owned();
        assert!(
            answer.starts_with("HTTP/1.1 200 OK") && answer.ends_with("pong"),
            "the handoff loop must still serve after a failed connection: {answer}"
        );

        drop(tx);
        task.await
            .expect("serve exits when the handoff channel closes");
    }
}
