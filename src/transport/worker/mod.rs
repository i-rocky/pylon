//! Single-worker `mio` event loop for the per-core transport (SP9).
//!
//! [`run`] binds a listener, then drives a non-blocking accept → handshake →
//! frame loop entirely on the calling thread with one [`mio::Poll`]. A
//! [`slab::Slab`] is the connection table: the slab key *is* the connection's
//! [`mio::Token`] value, so a readiness event maps to its [`Connection`] in
//! O(1). The listener uses a reserved token (`LISTENER`) that no slab key can
//! collide with.
//!
//! Readiness is managed edge-friendly: a connection is registered
//! `READABLE`-only and only gains `WRITABLE` interest when a [`Connection::flush`] returns
//! [`WriteStatus::WouldBlock`] or (G2) a TLS handshake flight write blocks
//! mid-handshake (see [`crate::transport::conn::DrainStatus::NeedsWrite`]);
//! the interest is dropped back to `READABLE` once
//! the queue drains. This keeps the loop from spinning on a writable socket with
//! nothing to send. It is also what lets the loop poll with a real (50ms)
//! timeout whenever the previous iteration did no work: a backpressured
//! connection's queued bytes are guaranteed a wake-up on socket-drain, so the
//! loop never needs to busy-poll them.
//!
//! Two behaviours are supported:
//!
//! * [`Mode::Echo`] — every inbound data frame is re-encoded and queued straight
//!   back, pings are answered with pongs, a close tears the connection down.
//!   Used by the transport's own unit tests.
//! * [`Mode::Dispatch`] — the real Pusher v7 protocol. On handshake completion
//!   the worker resolves the `/app/{key}` tenant, builds a
//!   [`ConnectionContext`], emits
//!   `pusher:connection_established`, and from then on decodes each inbound Text
//!   frame to a [`ClientCommand`] and drives `ctx.dispatch(..)` via
//!   `block_on`. After every dispatch (and once per loop iteration) every Open
//!   connection's mailbox is drained: queued [`ServerEvent`]s are encoded and
//!   written, so broadcast fan-out reaches its subscribers. This REUSES all
//!   subscribe/presence/client-event/signin logic — it does not reimplement the
//!   protocol.
//!
//! `block_on` is safe here because the [`LocalAdapter`](crate::adapter::local)
//! async methods never await real I/O; they complete synchronously.
//!
//! Safe Rust — the crate root sets `#![deny(unsafe_code)]`; this module adds no
//! `unsafe`.
//!
//! Multiple of these worker loops run in the percore transport (one per CPU),
//! each with its own `SO_REUSEPORT` listener on the same `bind:port`, so the
//! kernel spreads accepts across workers; see [`crate::transport::run_percore`].

use crate::adapter::app_registry::AppRegistry;
use crate::adapter::Adapter;
use crate::app::{App, AppManager};
use crate::connection::handle::MailboxNotify;
use crate::protocol::command::ClientCommand;
use crate::protocol::event::ServerEvent;
use crate::protocol::socket_id::SocketId;
use crate::protocol::{codec::Codec, negotiate};
use crate::transport::conn::{ConnError, ConnState, Connection, DrainStatus, WriteStatus};
use crate::transport::frame::{self, OpCode};
use crate::transport::handshake::{self, HeadResult};
use crate::transport::timer::{Due, TimerWheel};
use crate::ws::handler::ConnectionContext;
use bytes::{Bytes, BytesMut};
use dashmap::DashMap;
use mio::net::TcpListener;
use mio::{Events, Interest, Poll, Token};
use std::collections::{HashMap, HashSet};
use std::io::ErrorKind;
#[cfg(any(test, feature = "test-hooks"))]
use std::sync::atomic::AtomicI64;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

const LISTENER: Token = Token(usize::MAX);

#[cfg(any(test, feature = "test-hooks"))]
pub static SELECTIVE_DRAIN_VISITS: AtomicU64 = AtomicU64::new(0);

#[cfg(any(test, feature = "test-hooks"))]
pub fn percore_selective_drain_visits() -> u64 {
    SELECTIVE_DRAIN_VISITS.load(Ordering::Relaxed)
}

#[cfg(any(test, feature = "test-hooks"))]
pub static POLL_ZERO_TIMEOUTS: AtomicU64 = AtomicU64::new(0);

#[cfg(any(test, feature = "test-hooks"))]
pub fn percore_poll_zero_timeouts() -> u64 {
    POLL_ZERO_TIMEOUTS.load(Ordering::Relaxed)
}

#[cfg(any(test, feature = "test-hooks"))]
pub static LOCAL_SUBS_SLOTS: AtomicI64 = AtomicI64::new(0);

#[cfg(any(test, feature = "test-hooks"))]
pub fn percore_local_subs_len() -> i64 {
    LOCAL_SUBS_SLOTS.load(Ordering::Relaxed)
}

#[doc(hidden)]
pub type LocalSubs = HashMap<(Arc<str>, Arc<str>), HashMap<SocketId, (usize, u8)>>;

const WORKER_WAKER: Token = Token(usize::MAX - 1);

pub struct DispatchEnv {
    pub apps: Arc<dyn AppManager>,
    pub adapter: Arc<dyn Adapter>,
    pub limits: crate::server::config::Limits,
    pub activity_timeout: u32,
    pub pong_timeout: u32,
    pub max_conn_lifetime_secs: u64,
    pub strict_protocol: bool,
    pub conn_counts: Arc<DashMap<String, Arc<AtomicUsize>>>,
    pub node_conns: Arc<AtomicUsize>,
    pub webhooks: crate::webhook::WebhookHandle,
    pub saturated: Option<crate::transport::fanout::SaturationFlag>,
    pub clustered: bool,
    pub cluster: Option<crate::cluster::bridge::ClusterHandle>,
    pub max_connections: usize,
    pub mailbox_capacity: usize,
    pub app_registry: Arc<AppRegistry>,
    pub runtime: tokio::runtime::Handle,
}

pub struct WorkerConfig {
    pub addr: std::net::SocketAddr,
    pub max_payload: usize,
    pub max_message_bytes: usize,
    pub max_head_bytes: usize,
    pub handshake_timeout_ms: u64,
    pub high_water: usize,
    pub mode: Mode,
    pub rest_handoff: Option<mpsc::UnboundedSender<crate::transport::rest::RestConn>>,
    pub worker_id: usize,
    pub per_worker_budget: u64,
    pub inflight_slot: Option<Arc<AtomicU64>>,
    pub accepted_slot: Option<Arc<AtomicU64>>,
    pub codel_dropped_slot: Option<Arc<AtomicU64>>,
    pub drophead_dropped_slot: Option<Arc<AtomicU64>>,
    pub mailbox_dropped_slot: Option<Arc<AtomicU64>>,
    pub frame_limited_slot: Option<Arc<AtomicU64>>,
    pub accept_limited_slot: Option<Arc<AtomicU64>>,
    pub handshake_timeout_slot: Option<Arc<AtomicU64>>,
    pub max_frames_per_second: u32,
    pub max_frames_burst: u32,
    pub max_accepts_per_second: u32,
    pub codel: crate::transport::conn::CodelParams,
    pub budget_factor: Option<Arc<AtomicU32>>,
    pub broadcast: Option<BroadcastWiring>,
    pub shutdown_grace_ms: u64,
    pub tls: Option<Arc<rustls::ServerConfig>>,
}

pub struct BroadcastWiring {
    pub rx: std::sync::mpsc::Receiver<crate::transport::fanout::BroadcastMsg>,
    pub slot: Arc<crate::transport::fanout::WorkerSlot>,
    pub saturated: crate::transport::fanout::SaturationFlag,
}

pub enum Mode {
    #[cfg(test)]
    Echo,
    Dispatch(Arc<DispatchEnv>),
}

impl Mode {
    fn dispatch_env(&self) -> Option<&Arc<DispatchEnv>> {
        match self {
            Mode::Dispatch(env) => Some(env),
            #[cfg(test)]
            Mode::Echo => None,
        }
    }
}

struct Session {
    ctx: ConnectionContext,
    rx: mpsc::Receiver<Box<ServerEvent>>,
    codec: Box<dyn Codec>,
    conn_count: Arc<AtomicUsize>,
    subs: HashSet<String>,
    cluster_admitted: bool,
}

enum Fragment {
    Text(Vec<u8>),
    Binary,
    Oversize,
}

struct Entry {
    conn: Connection,
    inbuf: BytesMut,
    token: Token,
    session: Option<Session>,
    fragment: Option<Fragment>,
    pending_establish: Option<PendingEstablish>,
    frames: crate::rate::TokenBucket,
}

impl Entry {
    fn set_fragment(&mut self, fragment: Option<Fragment>) {
        self.conn.set_reassembly_bytes(match &fragment {
            Some(Fragment::Text(buf)) => buf.len(),
            _ => 0,
        });
        self.fragment = fragment;
    }

    fn take_fragment(&mut self) -> Option<Fragment> {
        self.conn.set_reassembly_bytes(0);
        self.fragment.take()
    }
}

struct PendingEstablish {
    key: String,
    codec: Box<dyn Codec>,
    notify: MailboxNotify,
    mailbox_dropped: Option<Arc<AtomicU64>>,
    gen: u64,
}

struct ResolvedApp {
    token: usize,
    gen: u64,
    result: Result<crate::app::AppLookup, crate::app::AppLookupError>,
}

fn reuseport_listener(addr: std::net::SocketAddr) -> std::io::Result<TcpListener> {
    let mut last_err: Option<std::io::Error> = None;
    for _ in 0..10 {
        let sock = socket2::Socket::new(
            socket2::Domain::for_address(addr),
            socket2::Type::STREAM,
            Some(socket2::Protocol::TCP),
        )?;
        sock.set_reuse_address(true)?;
        sock.set_reuse_port(true)?; // SO_REUSEPORT — kernel load-balances accepts across workers
        sock.set_nonblocking(true)?;
        match sock.bind(&addr.into()) {
            Ok(()) => {
                sock.listen(1024)?;
                return Ok(TcpListener::from_std(std::net::TcpListener::from(sock)));
            }
            Err(e) if e.kind() == std::io::ErrorKind::AddrInUse => {
                last_err = Some(e);
                std::thread::sleep(std::time::Duration::from_millis(25));
            }
            Err(e) => return Err(e),
        }
    }
    Err(last_err.unwrap_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::AddrInUse,
            "address in use after retries",
        )
    }))
}

pub fn run(mut cfg: WorkerConfig, shutdown: Arc<AtomicBool>) -> std::io::Result<()> {
    let mut poll = Poll::new()?;
    let mut listener = reuseport_listener(cfg.addr)?;
    poll.registry()
        .register(&mut listener, LISTENER, Interest::READABLE)?;

    let worker_waker = Arc::new(mio::Waker::new(poll.registry(), WORKER_WAKER)?);

    let broadcast = cfg.broadcast.take();
    if let Some(w) = &broadcast {
        let _ = w.slot.waker.set(worker_waker.clone());
    }

    let (dirty_tx, dirty_rx) = std::sync::mpsc::channel::<usize>();
    let mailbox_waker = worker_waker;
    let mut dirty_set: HashSet<usize> = HashSet::new();

    let (resolved_tx, resolved_rx) = std::sync::mpsc::channel::<ResolvedApp>();
    let mut next_gen: u64 = 0;

    let per_worker_budget = cfg.per_worker_budget;
    let inflight_slot = cfg.inflight_slot.clone();
    let accepted_slot = cfg.accepted_slot.clone();
    let codel_dropped_slot = cfg.codel_dropped_slot.clone();
    let drophead_dropped_slot = cfg.drophead_dropped_slot.clone();
    let budget_factor = cfg.budget_factor.clone();
    let codel = cfg.codel;
    let mut accepts =
        crate::rate::TokenBucket::new(cfg.max_accepts_per_second, cfg.max_accepts_per_second);
    let mut inflight_bytes: u64 = 0;
    let mut outbound_bytes: u64 = 0;
    let mut codel_dropped_total: u64 = 0;
    let mut drophead_dropped_total: u64 = 0;

    let mut local_subs: LocalSubs = HashMap::new();

    let (mut wheel, liveness) = match &cfg.mode {
        Mode::Dispatch(env) => (
            TimerWheel::with_timeouts(env.activity_timeout, env.pong_timeout),
            true,
        ),
        #[cfg(test)]
        Mode::Echo => (TimerWheel::with_timeouts(0, 0), false),
    };

    #[allow(clippy::type_complexity)]
    let (conn_counts, app_registry, node_conns): (
        Arc<DashMap<String, Arc<AtomicUsize>>>,
        Arc<AppRegistry>,
        Arc<AtomicUsize>,
    ) = match &cfg.mode {
        Mode::Dispatch(env) => (
            env.conn_counts.clone(),
            env.app_registry.clone(),
            env.node_conns.clone(),
        ),
        #[cfg(test)]
        Mode::Echo => (
            Arc::new(DashMap::new()),
            Arc::new(AppRegistry::new()),
            Arc::new(AtomicUsize::new(0)),
        ),
    };

    let cluster: Option<crate::cluster::bridge::ClusterHandle> = match &cfg.mode {
        Mode::Dispatch(env) => env.cluster.clone(),
        #[cfg(test)]
        Mode::Echo => None,
    };

    let mut events = Events::with_capacity(1024);
    let mut conns: slab::Slab<Entry> = slab::Slab::new();

    let mut did_work = true;
    let dispatch = matches!(cfg.mode, Mode::Dispatch(_));
    let mut accepted_total: u64 = 0;

    let worker_epoch = Instant::now();

    let mut drain_started = false;
    let mut drain_deadline: Option<Instant> = None;

    loop {
        if shutdown.load(Ordering::Relaxed) {
            let now_ns = worker_epoch.elapsed().as_nanos() as u64;
            if !drain_started {
                drain_started = true;
                drain_deadline = if cfg.shutdown_grace_ms > 0 {
                    Some(Instant::now() + Duration::from_millis(cfg.shutdown_grace_ms))
                } else {
                    None // grace_ms == 0 ⇒ immediate exit (old behaviour)
                };
                let _ = poll.registry().deregister(&mut listener);
                let keys: Vec<usize> = conns.iter().map(|(k, _)| k).collect();
                for k in keys {
                    drain_close_connection(
                        &poll,
                        &mut conns,
                        k,
                        now_ns,
                        &mut local_subs,
                        &mut wheel,
                        &mut inflight_bytes,
                        &mut outbound_bytes,
                        &mut codel_dropped_total,
                        &mut drophead_dropped_total,
                        &conn_counts,
                        &app_registry,
                        &node_conns,
                        &cluster,
                    );
                }
                tracing::info!(
                    worker = cfg.worker_id,
                    conns = conns.len(),
                    "percore worker draining"
                );
            }
            let expired = drain_deadline.is_none_or(|d| Instant::now() >= d);
            if outbound_bytes == 0 || expired {
                let keys: Vec<usize> = conns.iter().map(|(k, _)| k).collect();
                for k in keys {
                    remove(
                        &poll,
                        &mut conns,
                        k,
                        &mut local_subs,
                        &mut wheel,
                        &mut inflight_bytes,
                        &mut outbound_bytes,
                        &conn_counts,
                        &app_registry,
                        &node_conns,
                        &cluster,
                    );
                }
                tracing::debug!(
                    worker = cfg.worker_id,
                    accepted = accepted_total,
                    "percore worker drained, stopping"
                );
                return Ok(());
            }
        }

        debug_assert_eq!(
            inflight_bytes,
            conns
                .iter()
                .map(|(_, e)| e.conn.accounted_bytes() as u64)
                .sum::<u64>(),
            "incremental inflight_bytes drifted from the true accounted_bytes sum",
        );
        debug_assert_eq!(
            outbound_bytes,
            conns
                .iter()
                .map(|(_, e)| e.conn.outbound_bytes() as u64)
                .sum::<u64>(),
            "incremental outbound_bytes drifted from the true outbound_bytes sum",
        );

        debug_assert!(
            conns
                .iter()
                .all(|(_, e)| !e.conn.has_pending_writes() || e.conn.writable_armed()),
            "connection owes outbound bytes but has no WRITABLE interest armed; \
             the idle poll could strand them"
        );

        if let Some(slot) = &inflight_slot {
            slot.store(inflight_bytes, Ordering::Relaxed);
        }
        if codel_dropped_total > 0 {
            if let Some(slot) = &codel_dropped_slot {
                slot.store(codel_dropped_total, Ordering::Relaxed);
            }
        }
        if drophead_dropped_total > 0 {
            if let Some(slot) = &drophead_dropped_slot {
                slot.store(drophead_dropped_total, Ordering::Relaxed);
            }
        }
        let timeout = if did_work {
            #[cfg(any(test, feature = "test-hooks"))]
            POLL_ZERO_TIMEOUTS.fetch_add(1, Ordering::Relaxed);
            Some(Duration::from_millis(0))
        } else {
            Some(Duration::from_millis(50))
        };

        if let Err(e) = poll.poll(&mut events, timeout) {
            if e.kind() == ErrorKind::Interrupted {
                continue;
            }
            return Err(e);
        }

        let now_ns = worker_epoch.elapsed().as_nanos() as u64;
        let now_ms = now_ns / 1_000_000;

        let effective_budget = match &budget_factor {
            Some(f) => {
                let factor = f.load(Ordering::Relaxed) as u64;
                per_worker_budget.saturating_mul(factor) / 1000
            }
            None => per_worker_budget,
        };

        let mut work = !events.is_empty();

        for event in events.iter() {
            match event.token() {
                LISTENER => {
                    let handshake_deadline = if liveness && cfg.handshake_timeout_ms > 0 {
                        Some(now_ms.saturating_add(cfg.handshake_timeout_ms))
                    } else {
                        None
                    };
                    let n = accept_ready(
                        &poll,
                        &mut listener,
                        &mut conns,
                        &cfg,
                        codel,
                        &mut wheel,
                        handshake_deadline,
                        now_ns,
                        &mut accepts,
                    );
                    accepted_total += n;
                    if n > 0 {
                        if let Some(slot) = &accepted_slot {
                            slot.fetch_add(n, Ordering::Relaxed);
                        }
                    }
                }
                WORKER_WAKER => {}
                token => {
                    let key = token.0;
                    if !conns.contains(key) {
                        continue;
                    }

                    // Fatal socket error: tear down immediately. `is_read_closed`
                    // (EPOLLRDHUP) can arrive alongside `is_readable` when a peer
                    // sends final bytes + TCP FIN (half-close), so drain readable
                    // data first before tearing down on hangup.
                    if event.is_error() {
                        remove(
                            &poll,
                            &mut conns,
                            key,
                            &mut local_subs,
                            &mut wheel,
                            &mut inflight_bytes,
                            &mut outbound_bytes,
                            &conn_counts,
                            &app_registry,
                            &node_conns,
                            &cluster,
                        );
                        continue;
                    }

                    if event.is_readable() {
                        if liveness {
                            wheel.touch(key, now_ms);
                        }
                        match handle_readable(
                            &poll,
                            &mut conns,
                            key,
                            &cfg,
                            now_ns,
                            &dirty_tx,
                            &mailbox_waker,
                            &resolved_tx,
                            &mut next_gen,
                            &mut wheel,
                        ) {
                            Action::Close => {
                                fold_codel(&mut conns, key, &mut codel_dropped_total);
                                fold_drophead(&mut conns, key, &mut drophead_dropped_total);
                                remove(
                                    &poll,
                                    &mut conns,
                                    key,
                                    &mut local_subs,
                                    &mut wheel,
                                    &mut inflight_bytes,
                                    &mut outbound_bytes,
                                    &conn_counts,
                                    &app_registry,
                                    &node_conns,
                                    &cluster,
                                );
                                continue;
                            }
                            Action::Handoff(prefix) => {
                                fold_codel(&mut conns, key, &mut codel_dropped_total);
                                fold_drophead(&mut conns, key, &mut drophead_dropped_total);
                                wheel.remove(key);
                                handoff_rest(
                                    &poll,
                                    &mut conns,
                                    key,
                                    &cfg,
                                    prefix,
                                    &mut inflight_bytes,
                                    &mut outbound_bytes,
                                );
                                continue;
                            }
                            Action::Keep => {
                                fold_delta(
                                    &mut conns,
                                    key,
                                    &mut inflight_bytes,
                                    &mut outbound_bytes,
                                );
                                fold_codel(&mut conns, key, &mut codel_dropped_total);
                                fold_drophead(&mut conns, key, &mut drophead_dropped_total);
                                if let Some(entry) = conns.get_mut(key) {
                                    if let Some(session) = entry.session.as_mut() {
                                        reconcile_membership(session, key, &mut local_subs);
                                    }
                                }
                            }
                        }
                    }

                    if event.is_writable() && conns.contains(key) {
                        let action = handle_writable(
                            &poll,
                            &mut conns,
                            key,
                            &cfg,
                            now_ns,
                            &dirty_tx,
                            &mailbox_waker,
                            &resolved_tx,
                            &mut next_gen,
                            &mut wheel,
                        );
                        fold_delta(&mut conns, key, &mut inflight_bytes, &mut outbound_bytes);
                        fold_codel(&mut conns, key, &mut codel_dropped_total);
                        fold_drophead(&mut conns, key, &mut drophead_dropped_total);
                        match action {
                            Action::Close => {
                                remove(
                                    &poll,
                                    &mut conns,
                                    key,
                                    &mut local_subs,
                                    &mut wheel,
                                    &mut inflight_bytes,
                                    &mut outbound_bytes,
                                    &conn_counts,
                                    &app_registry,
                                    &node_conns,
                                    &cluster,
                                );
                            }
                            Action::Handoff(prefix) => {
                                wheel.remove(key);
                                handoff_rest(
                                    &poll,
                                    &mut conns,
                                    key,
                                    &cfg,
                                    prefix,
                                    &mut inflight_bytes,
                                    &mut outbound_bytes,
                                );
                            }
                            Action::Keep => {
                                if let Some(entry) = conns.get_mut(key) {
                                    if let Some(session) = entry.session.as_mut() {
                                        reconcile_membership(session, key, &mut local_subs);
                                    }
                                }
                            }
                        }
                    }

                    if (event.is_read_closed() || event.is_write_closed()) && conns.contains(key) {
                        remove(
                            &poll,
                            &mut conns,
                            key,
                            &mut local_subs,
                            &mut wheel,
                            &mut inflight_bytes,
                            &mut outbound_bytes,
                            &conn_counts,
                            &app_registry,
                            &node_conns,
                            &cluster,
                        );
                    }
                }
            }
        }

        if let Some(wiring) = &broadcast {
            if drain_broadcasts(
                &poll,
                &mut conns,
                &wiring.rx,
                &mut local_subs,
                &mut wheel,
                effective_budget,
                &mut inflight_bytes,
                &mut outbound_bytes,
                &mut codel_dropped_total,
                &mut drophead_dropped_total,
                Some(&wiring.slot.budget_saturated),
                now_ns,
                &conn_counts,
                &app_registry,
                &node_conns,
                &cluster,
            ) {
                work = true;
            }
            if let Some(slot) = &inflight_slot {
                slot.store(inflight_bytes, Ordering::Relaxed);
            }
            wiring.slot.inbox_full.store(false, Ordering::Relaxed);
            update_budget_pressure(
                &wiring.slot.budget_saturated,
                inflight_bytes,
                effective_budget,
            );
        }

        if dispatch
            && drain_dirty_sessions(
                &poll,
                &mut conns,
                &dirty_rx,
                &mut dirty_set,
                &mut local_subs,
                &mut wheel,
                &mut inflight_bytes,
                &mut outbound_bytes,
                &mut codel_dropped_total,
                &mut drophead_dropped_total,
                now_ns,
                &conn_counts,
                &app_registry,
                &node_conns,
                &cluster,
            )
        {
            work = true;
        }

        if dispatch {
            if let Some(env) = cfg.mode.dispatch_env() {
                if drain_resolved(
                    &poll,
                    &mut conns,
                    &resolved_rx,
                    env,
                    &mut local_subs,
                    &mut wheel,
                    &mut inflight_bytes,
                    &mut outbound_bytes,
                    &mut codel_dropped_total,
                    &mut drophead_dropped_total,
                    now_ns,
                    &conn_counts,
                    &app_registry,
                    &node_conns,
                    &cluster,
                ) {
                    work = true;
                }
            }
        }

        if liveness {
            for due in wheel.due(now_ms) {
                match due {
                    Due::Ping(key) => match queue_ping(&poll, &mut conns, key, now_ns) {
                        Some(action) => {
                            fold_delta(&mut conns, key, &mut inflight_bytes, &mut outbound_bytes);
                            if action == Action::Close {
                                fold_codel(&mut conns, key, &mut codel_dropped_total);
                                fold_drophead(&mut conns, key, &mut drophead_dropped_total);
                                remove(
                                    &poll,
                                    &mut conns,
                                    key,
                                    &mut local_subs,
                                    &mut wheel,
                                    &mut inflight_bytes,
                                    &mut outbound_bytes,
                                    &conn_counts,
                                    &app_registry,
                                    &node_conns,
                                    &cluster,
                                );
                            } else {
                                wheel.mark_ping_sent(key, now_ms);
                            }
                            work = true;
                        }
                        None => {
                            wheel.clear_liveness(key);
                        }
                    },
                    Due::Close4201(key) => {
                        send_close_4201(&poll, &mut conns, key, now_ns);
                        fold_delta(&mut conns, key, &mut inflight_bytes, &mut outbound_bytes);
                        fold_codel(&mut conns, key, &mut codel_dropped_total);
                        fold_drophead(&mut conns, key, &mut drophead_dropped_total);
                        remove(
                            &poll,
                            &mut conns,
                            key,
                            &mut local_subs,
                            &mut wheel,
                            &mut inflight_bytes,
                            &mut outbound_bytes,
                            &conn_counts,
                            &app_registry,
                            &node_conns,
                            &cluster,
                        );
                        work = true;
                    }
                    Due::Close4202(key) => {
                        queue_lifetime_error(&mut conns, key, now_ns);
                        send_close_4202(&poll, &mut conns, key, now_ns);
                        fold_delta(&mut conns, key, &mut inflight_bytes, &mut outbound_bytes);
                        fold_codel(&mut conns, key, &mut codel_dropped_total);
                        fold_drophead(&mut conns, key, &mut drophead_dropped_total);
                        remove(
                            &poll,
                            &mut conns,
                            key,
                            &mut local_subs,
                            &mut wheel,
                            &mut inflight_bytes,
                            &mut outbound_bytes,
                            &conn_counts,
                            &app_registry,
                            &node_conns,
                            &cluster,
                        );
                        work = true;
                    }
                    Due::HandshakeTimeout(key) => {
                        let pre_session =
                            conns.get(key).is_some_and(|entry| entry.session.is_none());
                        if pre_session {
                            if let Some(slot) = &cfg.handshake_timeout_slot {
                                slot.fetch_add(1, Ordering::Relaxed);
                            }
                            remove(
                                &poll,
                                &mut conns,
                                key,
                                &mut local_subs,
                                &mut wheel,
                                &mut inflight_bytes,
                                &mut outbound_bytes,
                                &conn_counts,
                                &app_registry,
                                &node_conns,
                                &cluster,
                            );
                        } else {
                            wheel.clear_handshake(key);
                        }
                        work = true;
                    }
                }
            }
        }

        did_work = work;
    }
}

mod broadcast;
mod close;
mod establish;
mod frames;

use broadcast::*;
use close::*;
use establish::*;
use frames::*;

pub use broadcast::{drain_broadcast_inbox, ConnIndex};

#[derive(Debug, PartialEq, Eq)]
enum Action {
    Keep,
    Close,
    Handoff(Vec<u8>),
}

#[allow(clippy::too_many_arguments)]
fn accept_ready(
    poll: &Poll,
    listener: &mut TcpListener,
    conns: &mut slab::Slab<Entry>,
    cfg: &WorkerConfig,
    codel: crate::transport::conn::CodelParams,
    wheel: &mut TimerWheel,
    handshake_deadline: Option<u64>,
    now_ns: u64,
    accepts: &mut crate::rate::TokenBucket,
) -> u64 {
    let mut accepted = 0;
    loop {
        match listener.accept() {
            Ok((mut stream, _peer)) => {
                if !accepts.take_at_ns(now_ns, 1) {
                    if let Some(slot) = &cfg.accept_limited_slot {
                        slot.fetch_add(1, Ordering::Relaxed);
                    }
                    drop(stream);
                    continue;
                }
                let entry = conns.vacant_entry();
                let key = entry.key();
                if let Err(e) =
                    poll.registry()
                        .register(&mut stream, Token(key), Interest::READABLE)
                {
                    tracing::debug!(error = %e, "failed to register accepted socket");
                    continue;
                }
                let _ = stream.set_nodelay(true);
                let mut conn = if let Some(tls_cfg) = &cfg.tls {
                    match rustls::server::ServerConnection::new(tls_cfg.clone()) {
                        Ok(sc) => Connection::new_tls(stream, Box::new(sc), cfg.high_water),
                        Err(e) => {
                            tracing::debug!(error = %e, "failed to create TLS ServerConnection; dropping");
                            continue;
                        }
                    }
                } else {
                    Connection::new(stream, cfg.high_water)
                };
                conn.set_codel(codel);
                entry.insert(Entry {
                    conn,
                    inbuf: BytesMut::new(),
                    token: Token(key),
                    session: None,
                    fragment: None,
                    pending_establish: None,
                    frames: crate::rate::TokenBucket::new(
                        cfg.max_frames_per_second,
                        cfg.max_frames_burst,
                    ),
                });
                if let Some(deadline_ms) = handshake_deadline {
                    wheel.arm_handshake(key, deadline_ms);
                }
                accepted += 1;
            }
            Err(ref e) if e.kind() == ErrorKind::WouldBlock => break,
            Err(ref e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) => {
                tracing::debug!(error = %e, "listener accept error");
                break;
            }
        }
    }
    accepted
}

#[allow(clippy::too_many_arguments)]
fn handle_readable(
    poll: &Poll,
    conns: &mut slab::Slab<Entry>,
    key: usize,
    cfg: &WorkerConfig,
    now_ns: u64,
    dirty_tx: &std::sync::mpsc::Sender<usize>,
    mailbox_waker: &Arc<mio::Waker>,
    resolved_tx: &std::sync::mpsc::Sender<ResolvedApp>,
    next_gen: &mut u64,
    wheel: &mut TimerWheel,
) -> Action {
    let entry = &mut conns[key];
    match entry.conn.state {
        ConnState::Handshaking => handle_handshake(
            poll,
            entry,
            key,
            cfg,
            now_ns,
            dirty_tx,
            mailbox_waker,
            resolved_tx,
            next_gen,
            wheel,
        ),
        ConnState::Open => handle_frames(poll, entry, cfg, now_ns),
    }
}

#[allow(clippy::too_many_arguments)]
fn handle_writable(
    poll: &Poll,
    conns: &mut slab::Slab<Entry>,
    key: usize,
    cfg: &WorkerConfig,
    now_ns: u64,
    dirty_tx: &std::sync::mpsc::Sender<usize>,
    mailbox_waker: &Arc<mio::Waker>,
    resolved_tx: &std::sync::mpsc::Sender<ResolvedApp>,
    next_gen: &mut u64,
    wheel: &mut TimerWheel,
) -> Action {
    let entry = &mut conns[key];
    match entry.conn.state {
        ConnState::Handshaking => handle_handshake(
            poll,
            entry,
            key,
            cfg,
            now_ns,
            dirty_tx,
            mailbox_waker,
            resolved_tx,
            next_gen,
            wheel,
        ),
        ConnState::Open => flush_and_arm(poll, entry, now_ns),
    }
}

fn flush_and_arm(poll: &Poll, entry: &mut Entry, now_ns: u64) -> Action {
    let token = entry.token;
    match entry.conn.flush(now_ns) {
        WriteStatus::Drained => {
            if poll
                .registry()
                .reregister(entry.conn.stream_mut(), token, Interest::READABLE)
                .is_err()
            {
                return Action::Close;
            }
            entry.conn.set_writable_armed(false);
            Action::Keep
        }
        WriteStatus::WouldBlock => {
            if poll
                .registry()
                .reregister(
                    entry.conn.stream_mut(),
                    token,
                    Interest::READABLE | Interest::WRITABLE,
                )
                .is_err()
            {
                return Action::Close;
            }
            entry.conn.set_writable_armed(true);
            Action::Keep
        }
        WriteStatus::Closed => Action::Close,
    }
}

fn handoff_rest(
    poll: &Poll,
    conns: &mut slab::Slab<Entry>,
    key: usize,
    cfg: &WorkerConfig,
    prefix: Vec<u8>,
    inflight_bytes: &mut u64,
    outbound_bytes: &mut u64,
) {
    let Some(mut entry) = conns.try_remove(key) else {
        return;
    };
    *inflight_bytes = inflight_bytes
        .wrapping_add(entry.conn.take_inflight_delta() as u64)
        .wrapping_sub(entry.conn.accounted_bytes() as u64);
    *outbound_bytes = outbound_bytes
        .wrapping_add(entry.conn.take_outbound_delta() as u64)
        .wrapping_sub(entry.conn.outbound_bytes() as u64);
    let _ = poll.registry().deregister(entry.conn.stream_mut());

    let Some(tx) = cfg.rest_handoff.as_ref() else {
        return;
    };

    let handoff = entry.conn.into_io_handoff();
    let (std_stream, tls) = match handoff {
        crate::transport::conn::IoHandoff::Plain(mio_stream) => {
            (crate::transport::rest::mio_to_std(mio_stream), None)
        }
        crate::transport::conn::IoHandoff::Tls(mio_stream, tls_conn) => (
            crate::transport::rest::mio_to_std(mio_stream),
            Some(tls_conn),
        ),
    };
    if let Err(e) = tx.send(crate::transport::rest::RestConn {
        fd_stream: std_stream,
        prefix,
        tls,
    }) {
        tracing::debug!(error = %e, "REST handoff channel closed; dropping connection");
    }
}

fn fold_delta(
    conns: &mut slab::Slab<Entry>,
    key: usize,
    inflight_bytes: &mut u64,
    outbound_bytes: &mut u64,
) {
    if let Some(entry) = conns.get_mut(key) {
        let delta = entry.conn.take_inflight_delta();
        if delta != 0 {
            *inflight_bytes = inflight_bytes.wrapping_add(delta as u64);
        }
        let out_delta = entry.conn.take_outbound_delta();
        if out_delta != 0 {
            *outbound_bytes = outbound_bytes.wrapping_add(out_delta as u64);
        }
    }
}

fn fold_codel(conns: &mut slab::Slab<Entry>, key: usize, codel_total: &mut u64) {
    if let Some(entry) = conns.get_mut(key) {
        let dropped = entry.conn.take_codel_dropped();
        if dropped > 0 {
            *codel_total = codel_total.wrapping_add(dropped);
        }
    }
}

fn fold_drophead(conns: &mut slab::Slab<Entry>, key: usize, drophead_total: &mut u64) {
    if let Some(entry) = conns.get_mut(key) {
        let dropped = entry.conn.take_drophead_dropped();
        if dropped > 0 {
            *drophead_total = drophead_total.wrapping_add(dropped);
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn remove(
    poll: &Poll,
    conns: &mut slab::Slab<Entry>,
    key: usize,
    local_subs: &mut LocalSubs,
    wheel: &mut TimerWheel,
    inflight_bytes: &mut u64,
    outbound_bytes: &mut u64,
    conn_counts: &Arc<DashMap<String, Arc<AtomicUsize>>>,
    app_registry: &Arc<AppRegistry>,
    node_conns: &Arc<AtomicUsize>,
    cluster: &Option<crate::cluster::bridge::ClusterHandle>,
) {
    wheel.remove(key);
    if let Some(mut entry) = conns.try_remove(key) {
        *inflight_bytes = inflight_bytes
            .wrapping_add(entry.conn.take_inflight_delta() as u64)
            .wrapping_sub(entry.conn.accounted_bytes() as u64);
        *outbound_bytes = outbound_bytes
            .wrapping_add(entry.conn.take_outbound_delta() as u64)
            .wrapping_sub(entry.conn.outbound_bytes() as u64);
        entry.conn.send_close_notify();
        if let Some(mut session) = entry.session.take() {
            deindex_connection(&session, local_subs);
            futures_executor::block_on(session.ctx.on_close());
            let app_id = &session.ctx.app.id;
            app_registry.remove(app_id, &session.ctx.socket_id);
            session.conn_count.fetch_sub(1, Ordering::SeqCst);
            conn_counts.remove_if(app_id, |_, c| c.load(Ordering::SeqCst) == 0);
            node_conns.fetch_sub(1, Ordering::SeqCst);
            if session.cluster_admitted {
                if let Some(bridge) = cluster {
                    bridge.release_app(app_id);
                }
            }
        }
        let _ = poll.registry().deregister(entry.conn.stream_mut());
    }
}

#[cfg(test)]
mod tests;
