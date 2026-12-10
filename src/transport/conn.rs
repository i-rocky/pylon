//! Per-connection state and non-blocking I/O for the SP9 per-core transport.
//!
//! A [`Connection`] wraps a single non-blocking [`mio::net::TcpStream`] and owns
//! the two halves of a Pusher WebSocket session:
//!
//! * **Outbound.** A queue of pre-encoded frames, so a broadcast payload is
//!   encoded once and fanned out as refcount clones. [`Connection::flush`]
//!   gathers whole frames into `IoSlice` batches and hands each to the socket
//!   in one `writev(2)`, advancing a cursor across partial writes and reporting
//!   backpressure via [`WriteStatus::WouldBlock`]. [`Connection::queue`]
//!   enforces a high-water mark so a slow consumer cannot buffer without bound.
//!
//! * **Inbound.** [`Connection::read_frames`] reads what the socket has into a
//!   caller-supplied scratch [`BytesMut`] and parses every complete frame out
//!   of it, leaving any remainder for next time.
//!
//! Every method is non-blocking and 100% safe Rust (the crate root sets
//! `#![deny(unsafe_code)]`). None of them ever loops on `WouldBlock`; the
//! worker re-arms epoll interest and calls back.

use crate::transport::frame::{self, Frame, ParseError};
use bytes::{Bytes, BytesMut};
use rustls::server::ServerConnection as TlsConn;
use std::collections::VecDeque;
use std::io::{ErrorKind, IoSlice, Read, Write};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnState {
    Handshaking,
    Open,
}

#[derive(Debug, PartialEq)]
pub enum WriteStatus {
    Drained,
    WouldBlock,
    Closed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DrainStatus {
    Ok,
    NeedsWrite,
    Closed,
}

#[derive(Debug, PartialEq)]
pub enum ConnError {
    Closed,
    Protocol(&'static str),
}

#[derive(Debug, Clone, Copy)]
pub struct CodelParams {
    pub target_ns: u64,
    pub interval_ns: u64,
}

impl CodelParams {
    pub const DEFAULT: CodelParams = CodelParams {
        target_ns: 5_000_000,
        interval_ns: 100_000_000,
    };

    pub const DISABLED: CodelParams = CodelParams {
        target_ns: 0,
        interval_ns: 100_000_000,
    };

    fn enabled(&self) -> bool {
        self.target_ns != 0
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct CodelState {
    interval_min: Option<u64>,
    interval_end: u64,
    overloaded: bool,
}

type OutFrame = (Bytes, u64);

const WRITEV_MAX_SLICES: usize = 1024;
const WRITEV_MAX_BYTES: usize = 256 * 1024;
const TLS_BATCH_MAX_BYTES: usize = 60 * 1024;

trait WriteSink {
    fn write_batch(&mut self, bufs: &[IoSlice<'_>]) -> std::io::Result<usize>;
}

impl WriteSink for mio::net::TcpStream {
    fn write_batch(&mut self, bufs: &[IoSlice<'_>]) -> std::io::Result<usize> {
        self.write_vectored(bufs)
    }
}

fn write_ciphertext(tls: &mut TlsConn, stream: &mut mio::net::TcpStream) -> std::io::Result<bool> {
    while tls.wants_write() {
        match tls.write_tls(stream) {
            Ok(0) => return Err(std::io::Error::from(ErrorKind::WriteZero)),
            Ok(_) => {}
            Err(ref e) if e.kind() == ErrorKind::WouldBlock => return Ok(false),
            Err(ref e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(true)
}

struct TlsBatchSink<'a> {
    stream: &'a mut mio::net::TcpStream,
    tls: &'a mut TlsConn,
    scratch: &'a mut Vec<u8>,
    unflushed: &'a mut usize,
}

impl WriteSink for TlsBatchSink<'_> {
    fn write_batch(&mut self, bufs: &[IoSlice<'_>]) -> std::io::Result<usize> {
        if !write_ciphertext(self.tls, self.stream)? {
            return Err(std::io::Error::from(ErrorKind::WouldBlock));
        }
        *self.unflushed = 0;
        self.scratch.clear();
        for b in bufs {
            self.scratch.extend_from_slice(b);
        }
        #[allow(clippy::needless_borrow)]
        let n = self.tls.writer().write(&self.scratch)?;
        *self.unflushed = n;
        // Plaintext is already encrypted and buffered inside rustls — never
        // propagate `Interrupted` after `writer().write`, or the caller would
        // restore and double-encrypt the batch.
        match write_ciphertext(self.tls, self.stream) {
            Ok(true) => *self.unflushed = 0,
            Ok(false) => {}
            Err(e) => return Err(e),
        }
        Ok(n)
    }
}

enum Io {
    Plain(mio::net::TcpStream),
    Tls(mio::net::TcpStream, Box<TlsConn>),
}

pub enum IoHandoff {
    Plain(mio::net::TcpStream),
    Tls(mio::net::TcpStream, Box<TlsConn>),
}

impl Io {
    fn stream_mut(&mut self) -> &mut mio::net::TcpStream {
        match self {
            Io::Plain(s) | Io::Tls(s, _) => s,
        }
    }
}

pub struct Connection {
    io: Io,
    pub state: ConnState,
    out: VecDeque<OutFrame>,
    out_cursor: usize,
    out_bytes: usize,
    high_water: usize,
    codel: CodelParams,
    codel_state: CodelState,
    codel_dropped: u64,
    drophead_dropped: u64,
    writev_batch: Vec<OutFrame>,
    tls_batch: Vec<u8>,
    tls_unflushed_bytes: usize,
    writable_armed: bool,
    reassembly_bytes: usize,
    frame_buffer_bytes: usize,
    inflight_delta: i64,
    outbound_delta: i64,
}

impl Connection {
    pub fn new(stream: mio::net::TcpStream, high_water: usize) -> Self {
        Connection {
            io: Io::Plain(stream),
            state: ConnState::Handshaking,
            out: VecDeque::new(),
            out_cursor: 0,
            out_bytes: 0,
            high_water,
            codel: CodelParams::DISABLED,
            codel_state: CodelState::default(),
            codel_dropped: 0,
            drophead_dropped: 0,
            writev_batch: Vec::new(),
            tls_batch: Vec::new(),
            tls_unflushed_bytes: 0,
            writable_armed: false,
            reassembly_bytes: 0,
            frame_buffer_bytes: 0,
            inflight_delta: 0,
            outbound_delta: 0,
        }
    }

    pub fn new_tls(stream: mio::net::TcpStream, mut tls: Box<TlsConn>, high_water: usize) -> Self {
        tls.set_buffer_limit(Some(256 * 1024));
        Connection {
            io: Io::Tls(stream, tls),
            state: ConnState::Handshaking,
            out: VecDeque::new(),
            out_cursor: 0,
            out_bytes: 0,
            high_water,
            codel: CodelParams::DISABLED,
            codel_state: CodelState::default(),
            codel_dropped: 0,
            drophead_dropped: 0,
            writev_batch: Vec::new(),
            tls_batch: Vec::new(),
            tls_unflushed_bytes: 0,
            writable_armed: false,
            reassembly_bytes: 0,
            frame_buffer_bytes: 0,
            inflight_delta: 0,
            outbound_delta: 0,
        }
    }

    pub fn stream_mut(&mut self) -> &mut mio::net::TcpStream {
        self.io.stream_mut()
    }

    pub fn set_codel(&mut self, codel: CodelParams) {
        self.codel = codel;
    }

    pub fn codel_dropped(&self) -> u64 {
        self.codel_dropped
    }

    pub fn take_codel_dropped(&mut self) -> u64 {
        std::mem::take(&mut self.codel_dropped)
    }

    pub fn drophead_dropped(&self) -> u64 {
        self.drophead_dropped
    }

    pub fn take_drophead_dropped(&mut self) -> u64 {
        std::mem::take(&mut self.drophead_dropped)
    }

    pub fn into_io_handoff(self) -> IoHandoff {
        match self.io {
            Io::Plain(s) => IoHandoff::Plain(s),
            Io::Tls(s, tls) => IoHandoff::Tls(s, tls),
        }
    }

    pub fn send_close_notify(&mut self) {
        if let Io::Tls(stream, tls) = &mut self.io {
            tls.send_close_notify();
            while tls.wants_write() {
                match tls.write_tls(stream) {
                    Ok(0) => break,
                    Ok(_) => {}
                    Err(ref e) if e.kind() == ErrorKind::Interrupted => continue,
                    Err(_) => break,
                }
            }
        }
    }

    pub fn drain_head_bytes(&mut self, buf: &mut BytesMut) -> DrainStatus {
        const MAX_HEAD_DRAIN_PER_TICK: usize = 64 * 1024;
        let mut chunk = [0u8; 16 * 1024];
        let mut drained = 0usize;
        match &mut self.io {
            Io::Plain(stream) => loop {
                if drained >= MAX_HEAD_DRAIN_PER_TICK {
                    return DrainStatus::Ok;
                }
                match stream.read(&mut chunk) {
                    Ok(0) => return DrainStatus::Closed,
                    Ok(n) => {
                        buf.extend_from_slice(&chunk[..n]);
                        drained += n;
                    }
                    Err(ref e) if e.kind() == ErrorKind::WouldBlock => return DrainStatus::Ok,
                    Err(ref e) if e.kind() == ErrorKind::Interrupted => continue,
                    Err(_) => return DrainStatus::Closed,
                }
            },
            Io::Tls(stream, tls) => {
                let mut hit_eof = false;
                loop {
                    if drained >= MAX_HEAD_DRAIN_PER_TICK {
                        break;
                    }
                    match tls.read_tls(stream) {
                        Ok(0) => return DrainStatus::Closed,
                        Ok(n) => {
                            drained += n;
                            if tls.process_new_packets().is_err() {
                                return DrainStatus::Closed;
                            }
                            loop {
                                match tls.reader().read(&mut chunk) {
                                    Ok(0) => {
                                        hit_eof = true;
                                        break;
                                    }
                                    Ok(pt) => buf.extend_from_slice(&chunk[..pt]),
                                    Err(ref e) if e.kind() == ErrorKind::WouldBlock => break,
                                    Err(ref e) if e.kind() == ErrorKind::Interrupted => continue,
                                    Err(_) => return DrainStatus::Closed,
                                }
                            }
                            if hit_eof {
                                break;
                            }
                        }
                        Err(ref e) if e.kind() == ErrorKind::WouldBlock => break,
                        Err(ref e) if e.kind() == ErrorKind::Interrupted => continue,
                        Err(_) => return DrainStatus::Closed,
                    }
                }
                let mut flight_blocked = false;
                while tls.wants_write() {
                    match tls.write_tls(stream) {
                        Ok(0) => return DrainStatus::Closed,
                        Ok(_) => {}
                        Err(ref e) if e.kind() == ErrorKind::WouldBlock => {
                            flight_blocked = true;
                            break;
                        }
                        Err(ref e) if e.kind() == ErrorKind::Interrupted => continue,
                        Err(_) => return DrainStatus::Closed,
                    }
                }
                if hit_eof && buf.is_empty() {
                    return DrainStatus::Closed;
                }
                if flight_blocked {
                    DrainStatus::NeedsWrite
                } else {
                    DrainStatus::Ok
                }
            }
        }
    }

    pub fn queue(&mut self, frame: Bytes, now_ns: u64) -> usize {
        let flen = frame.len();
        let mut dropped = 0;
        let locked = if self.out_cursor > 0 { 1 } else { 0 };
        while self.out_bytes + flen > self.high_water && self.out.len() > locked {
            let (victim, _ts) = self.out.remove(locked).expect("len checked");
            self.out_bytes -= victim.len();
            self.inflight_delta -= victim.len() as i64;
            self.outbound_delta -= victim.len() as i64;
            self.drophead_dropped += 1;
            dropped += 1;
        }
        self.out_bytes += flen;
        self.inflight_delta += flen as i64;
        self.outbound_delta += flen as i64;
        self.out.push_back((frame, now_ns));
        dropped
    }

    pub fn flush(&mut self, now_ns: u64) -> WriteStatus {
        match &self.io {
            Io::Plain(_) => self.flush_plain(now_ns),
            Io::Tls(_, _) => self.flush_tls(now_ns),
        }
    }

    fn flush_plain(&mut self, now_ns: u64) -> WriteStatus {
        let Io::Plain(stream) = &mut self.io else {
            unreachable!("flush_plain only called for Io::Plain")
        };
        flush_coalesced(
            &mut self.out,
            &mut self.out_cursor,
            &mut self.out_bytes,
            &mut self.inflight_delta,
            &mut self.outbound_delta,
            self.codel,
            &mut self.codel_state,
            &mut self.codel_dropped,
            &mut self.writev_batch,
            WRITEV_MAX_BYTES,
            stream,
            now_ns,
        )
    }

    fn flush_tls(&mut self, now_ns: u64) -> WriteStatus {
        let before = self.tls_unflushed_bytes;
        let status = self.flush_tls_phases(now_ns);
        let delta = self.tls_unflushed_bytes as i64 - before as i64;
        self.inflight_delta += delta;
        self.outbound_delta += delta;
        status
    }

    fn flush_tls_phases(&mut self, now_ns: u64) -> WriteStatus {
        if let Some(status) = self.drain_ciphertext() {
            return status;
        }

        let status = {
            let Io::Tls(stream, tls) = &mut self.io else {
                unreachable!("flush_tls only called for Io::Tls")
            };
            let mut sink = TlsBatchSink {
                stream,
                tls,
                scratch: &mut self.tls_batch,
                unflushed: &mut self.tls_unflushed_bytes,
            };
            flush_coalesced(
                &mut self.out,
                &mut self.out_cursor,
                &mut self.out_bytes,
                &mut self.inflight_delta,
                &mut self.outbound_delta,
                self.codel,
                &mut self.codel_state,
                &mut self.codel_dropped,
                &mut self.writev_batch,
                TLS_BATCH_MAX_BYTES,
                &mut sink,
                now_ns,
            )
        };
        if status != WriteStatus::Drained {
            return status;
        }
        self.drain_ciphertext().unwrap_or(WriteStatus::Drained)
    }

    fn drain_ciphertext(&mut self) -> Option<WriteStatus> {
        let flushed = {
            let Io::Tls(stream, tls) = &mut self.io else {
                unreachable!("drain_ciphertext only called for Io::Tls")
            };
            write_ciphertext(tls, stream)
        };
        match flushed {
            Ok(true) => {
                self.tls_unflushed_bytes = 0;
                None
            }
            Ok(false) => Some(WriteStatus::WouldBlock),
            Err(_) => Some(WriteStatus::Closed),
        }
    }

    pub fn read_frames(
        &mut self,
        scratch: &mut BytesMut,
        max_payload: usize,
    ) -> Result<Vec<Frame>, ConnError> {
        const MAX_FRAME_READ_PER_TICK: usize = 256 * 1024;
        let mut hit_eof = false;
        let mut chunk = [0u8; 16 * 1024];
        let mut bytes_read = 0usize;

        match &mut self.io {
            Io::Plain(stream) => loop {
                if bytes_read >= MAX_FRAME_READ_PER_TICK {
                    break;
                }
                match stream.read(&mut chunk) {
                    Ok(0) => {
                        hit_eof = true;
                        break;
                    }
                    Ok(n) => {
                        scratch.extend_from_slice(&chunk[..n]);
                        bytes_read += n;
                    }
                    Err(ref e) if e.kind() == ErrorKind::WouldBlock => break,
                    Err(ref e) if e.kind() == ErrorKind::Interrupted => continue,
                    Err(_) => return Err(ConnError::Closed),
                }
            },
            Io::Tls(stream, tls) => {
                loop {
                    if bytes_read >= MAX_FRAME_READ_PER_TICK {
                        break;
                    }
                    match tls.read_tls(stream) {
                        Ok(0) => {
                            hit_eof = true;
                            break;
                        }
                        Ok(n) => {
                            bytes_read += n;
                            if tls.process_new_packets().is_err() {
                                return Err(ConnError::Closed);
                            }
                            loop {
                                match tls.reader().read(&mut chunk) {
                                    Ok(0) => {
                                        hit_eof = true;
                                        break;
                                    }
                                    Ok(pt) => scratch.extend_from_slice(&chunk[..pt]),
                                    Err(ref e) if e.kind() == ErrorKind::WouldBlock => break,
                                    Err(ref e) if e.kind() == ErrorKind::Interrupted => continue,
                                    Err(_) => {
                                        hit_eof = true;
                                        break;
                                    }
                                }
                            }
                            if hit_eof {
                                break;
                            }
                        }
                        Err(ref e) if e.kind() == ErrorKind::WouldBlock => break,
                        Err(ref e) if e.kind() == ErrorKind::Interrupted => continue,
                        Err(_) => return Err(ConnError::Closed),
                    }
                }
                while tls.wants_write() {
                    match tls.write_tls(stream) {
                        Ok(0) => return Err(ConnError::Closed),
                        Ok(_) => {}
                        Err(ref e) if e.kind() == ErrorKind::WouldBlock => break,
                        Err(ref e) if e.kind() == ErrorKind::Interrupted => continue,
                        Err(_) => return Err(ConnError::Closed),
                    }
                }
            }
        }

        let mut frames = Vec::new();
        loop {
            match frame::parse(scratch, max_payload) {
                Ok(f) => frames.push(f),
                Err(ParseError::Incomplete) => break,
                Err(ParseError::Protocol(m)) => return Err(ConnError::Protocol(m)),
                Err(ParseError::TooLarge) => return Err(ConnError::Protocol("frame too large")),
            }
        }

        if scratch.is_empty() && scratch.capacity() > 8 * 1024 {
            *scratch = BytesMut::with_capacity(8 * 1024);
        }

        if hit_eof && frames.is_empty() {
            return Err(ConnError::Closed);
        }
        Ok(frames)
    }

    pub fn has_pending_writes(&self) -> bool {
        !self.out.is_empty() || self.tls_wants_write()
    }

    pub fn tls_wants_write(&self) -> bool {
        match &self.io {
            Io::Tls(_, tls) => tls.wants_write(),
            Io::Plain(_) => false,
        }
    }

    pub fn writable_armed(&self) -> bool {
        self.writable_armed
    }

    pub fn set_writable_armed(&mut self, armed: bool) {
        self.writable_armed = armed;
    }

    pub fn high_water(&self) -> usize {
        self.high_water
    }

    pub fn out_bytes(&self) -> usize {
        self.out_bytes
    }

    pub fn reassembly_bytes(&self) -> usize {
        self.reassembly_bytes
    }

    pub fn set_reassembly_bytes(&mut self, bytes: usize) {
        self.inflight_delta += bytes as i64 - self.reassembly_bytes as i64;
        self.reassembly_bytes = bytes;
    }

    pub fn frame_buffer_bytes(&self) -> usize {
        self.frame_buffer_bytes
    }

    pub fn set_frame_buffer_bytes(&mut self, bytes: usize) {
        self.inflight_delta += bytes as i64 - self.frame_buffer_bytes as i64;
        self.frame_buffer_bytes = bytes;
    }

    pub fn accounted_bytes(&self) -> usize {
        self.out_bytes + self.reassembly_bytes + self.frame_buffer_bytes + self.tls_unflushed_bytes
    }

    pub fn take_inflight_delta(&mut self) -> i64 {
        std::mem::take(&mut self.inflight_delta)
    }

    pub fn outbound_bytes(&self) -> usize {
        self.out_bytes + self.tls_unflushed_bytes
    }

    pub fn take_outbound_delta(&mut self) -> i64 {
        std::mem::take(&mut self.outbound_delta)
    }

    #[cfg(test)]
    pub fn queued_len(&self) -> usize {
        self.out.len()
    }

    #[cfg(test)]
    pub fn out_cursor(&self) -> usize {
        self.out_cursor
    }

    #[cfg(test)]
    pub fn peek_front_byte(&self) -> u8 {
        self.out.front().map(|f| f.0[0]).unwrap()
    }

    #[cfg(test)]
    pub fn peek_back_byte(&self) -> u8 {
        self.out.back().map(|f| f.0[0]).unwrap()
    }

    #[cfg(test)]
    pub fn front_is_the_huge_frame(&self) -> bool {
        self.out
            .front()
            .map(|f| f.0.len() == 4_000_000)
            .unwrap_or(false)
    }

    #[cfg(test)]
    pub fn is_overloaded(&self) -> bool {
        self.codel_state.overloaded
    }
}

impl CodelState {
    fn note_interval(&mut self, codel: CodelParams, now_ns: u64, sojourn: u64) {
        let interval = codel.interval_ns;
        let target = codel.target_ns;
        if self.interval_end == 0 {
            self.interval_end = now_ns.saturating_add(interval);
        }
        self.interval_min = Some(match self.interval_min {
            Some(m) => m.min(sojourn),
            None => sojourn,
        });
        if now_ns >= self.interval_end {
            let min = self.interval_min.unwrap_or(sojourn);
            self.overloaded = min > target;
            self.interval_min = Some(sojourn);
            self.interval_end = now_ns.saturating_add(interval);
        }
    }

    fn age_empty(&mut self, codel: CodelParams, now_ns: u64) {
        if self.interval_end != 0 && now_ns >= self.interval_end {
            self.overloaded = false;
            self.interval_min = None;
            self.interval_end = now_ns.saturating_add(codel.interval_ns);
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn codel_dequeue(
    out: &mut VecDeque<OutFrame>,
    front_locked: bool,
    out_bytes: &mut usize,
    inflight_delta: &mut i64,
    outbound_delta: &mut i64,
    codel: CodelParams,
    codel_state: &mut CodelState,
    codel_dropped: &mut u64,
    now_ns: u64,
) {
    if !codel.enabled() {
        return;
    }
    let two_target = codel.target_ns.saturating_mul(2);
    loop {
        let Some(&(_, enqueue_ns)) = out.front() else {
            codel_state.age_empty(codel, now_ns);
            return;
        };
        let sojourn = now_ns.saturating_sub(enqueue_ns);
        codel_state.note_interval(codel, now_ns, sojourn);

        if front_locked {
            return;
        }
        if codel_state.overloaded && sojourn > two_target && out.len() > 1 {
            let (victim, _ts) = out.pop_front().expect("front checked");
            *out_bytes -= victim.len();
            *inflight_delta -= victim.len() as i64;
            *outbound_delta -= victim.len() as i64;
            *codel_dropped += 1;
            continue;
        }
        return;
    }
}

#[allow(clippy::too_many_arguments)]
fn flush_coalesced<W: WriteSink>(
    out: &mut VecDeque<OutFrame>,
    out_cursor: &mut usize,
    out_bytes: &mut usize,
    inflight_delta: &mut i64,
    outbound_delta: &mut i64,
    codel: CodelParams,
    codel_state: &mut CodelState,
    codel_dropped: &mut u64,
    batch: &mut Vec<OutFrame>,
    max_bytes: usize,
    sink: &mut W,
    now_ns: u64,
) -> WriteStatus {
    loop {
        codel_dequeue(
            out,
            *out_cursor > 0 && batch.is_empty(),
            out_bytes,
            inflight_delta,
            outbound_delta,
            codel,
            codel_state,
            codel_dropped,
            now_ns,
        );
        if out.is_empty() {
            batch.clear();
            break;
        }

        let start_cursor = *out_cursor;
        batch.clear();
        let mut batch_bytes = 0usize;
        while let Some((front, _ts)) = out.front() {
            let take = front.len() - if batch.is_empty() { start_cursor } else { 0 };
            if !batch.is_empty()
                && (batch.len() >= WRITEV_MAX_SLICES || batch_bytes + take > max_bytes)
            {
                break;
            }
            let frame = out.pop_front().expect("front checked");
            batch_bytes += take;
            batch.push(frame);
            codel_dequeue(
                out,
                *out_cursor > 0 && batch.is_empty(),
                out_bytes,
                inflight_delta,
                outbound_delta,
                codel,
                codel_state,
                codel_dropped,
                now_ns,
            );
        }

        let slices: Vec<IoSlice<'_>> = batch
            .iter()
            .enumerate()
            .map(|(i, (f, _))| IoSlice::new(if i == 0 { &f[start_cursor..] } else { &f[..] }))
            .collect();
        match sink.write_batch(&slices) {
            Ok(0) => {
                restore_batch(out, batch);
                return WriteStatus::Closed;
            }
            Ok(mut n) => {
                debug_assert!(n <= batch_bytes, "sink reported more than it was given");
                let mut idx = 0;
                while idx < batch.len() {
                    let rem = batch[idx].0.len() - if idx == 0 { start_cursor } else { 0 };
                    if n < rem {
                        break;
                    }
                    n -= rem;
                    *out_bytes -= batch[idx].0.len();
                    *inflight_delta -= batch[idx].0.len() as i64;
                    *outbound_delta -= batch[idx].0.len() as i64;
                    idx += 1;
                }
                if idx == batch.len() {
                    *out_cursor = 0;
                    batch.clear();
                    continue;
                }
                *out_cursor = if idx == 0 { start_cursor + n } else { n };
                for frame in batch.drain(..).skip(idx).rev() {
                    out.push_front(frame);
                }
            }
            Err(ref e) if e.kind() == ErrorKind::WouldBlock => {
                restore_batch(out, batch);
                return WriteStatus::WouldBlock;
            }
            Err(ref e) if e.kind() == ErrorKind::Interrupted => {
                restore_batch(out, batch);
            }
            Err(_) => {
                restore_batch(out, batch);
                return WriteStatus::Closed;
            }
        }
    }
    WriteStatus::Drained
}

fn restore_batch(out: &mut VecDeque<OutFrame>, batch: &mut Vec<OutFrame>) {
    for frame in batch.drain(..).rev() {
        out.push_front(frame);
    }
}

#[cfg(test)]
pub(crate) mod tls_test_support {
    use std::io::ErrorKind;
    use std::net::TcpStream as StdTcpStream;
    use std::sync::Arc;

    const SERVER_SNDBUF: usize = 1024;
    const PEER_RCVBUF: usize = 1024;
    const SAN_COUNT: usize = 1500;

    pub(crate) fn pair_tiny_tls() -> (mio::net::TcpStream, StdTcpStream) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        let peer_sock = socket2::Socket::new(
            socket2::Domain::for_address(addr),
            socket2::Type::STREAM,
            Some(socket2::Protocol::TCP),
        )
        .unwrap();
        peer_sock.set_recv_buffer_size(PEER_RCVBUF).unwrap();
        peer_sock.connect(&addr.into()).unwrap();
        let peer = StdTcpStream::from(peer_sock);
        peer.set_nonblocking(true).unwrap();

        let (server, _) = listener.accept().unwrap();
        socket2::SockRef::from(&server)
            .set_send_buffer_size(SERVER_SNDBUF)
            .unwrap();
        server.set_nonblocking(true).unwrap();
        (mio::net::TcpStream::from_std(server), peer)
    }

    pub(crate) fn bloated_server_config() -> (
        Arc<rustls::ServerConfig>,
        rustls::pki_types::CertificateDer<'static>,
    ) {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let mut sans: Vec<String> = Vec::with_capacity(SAN_COUNT + 1);
        sans.push("localhost".to_string());
        sans.extend((0..SAN_COUNT).map(|i| format!("san-{i:04}-abcdefghijklmnopqrst")));
        let params = rcgen::CertificateParams::new(sans).unwrap();
        let key_pair = rcgen::KeyPair::generate().unwrap();
        let cert = params.self_signed(&key_pair).unwrap();

        let key = rustls::pki_types::PrivateKeyDer::Pkcs8(key_pair.serialize_der().into());
        let config = rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert.der().clone()], key)
            .expect("build rustls server config");
        (Arc::new(config), cert.der().clone())
    }

    pub(crate) fn tls_client(
        cert: &rustls::pki_types::CertificateDer<'static>,
    ) -> rustls::ClientConnection {
        let mut roots = rustls::RootCertStore::empty();
        roots.add(cert.clone()).expect("trust test cert");
        let config = rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let name = rustls::pki_types::ServerName::try_from("localhost").expect("parse server name");
        rustls::ClientConnection::new(Arc::new(config), name).expect("build client connection")
    }

    pub(crate) fn pump_client(client: &mut rustls::ClientConnection, sock: &mut StdTcpStream) {
        loop {
            match client.read_tls(sock) {
                Ok(0) => panic!("server closed the socket mid-handshake"),
                Ok(_) => {
                    client
                        .process_new_packets()
                        .expect("client TLS state machine");
                }
                Err(ref e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(ref e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => panic!("client read_tls failed: {e}"),
            }
        }
        while client.wants_write() {
            match client.write_tls(sock) {
                Ok(_) => {}
                Err(ref e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(ref e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => panic!("client write_tls failed: {e}"),
            }
        }
    }
}

#[cfg(test)]
#[path = "conn_tests.rs"]
mod tests;
