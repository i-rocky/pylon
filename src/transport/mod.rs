pub mod conn;
pub mod fanout;
pub mod frame;
pub mod handshake;
pub mod rest;
pub mod timer;
pub mod tls;
pub mod worker;

use crate::adapter::app_registry::AppRegistry;
use crate::adapter::local::LocalAdapter;
use crate::adapter::Adapter;
use crate::app::AppManager;
use crate::server::config::ServerConfig;
use crate::server::resources;
use crate::webhook::WebhookHandle;
use dashmap::DashMap;
use fanout::{BroadcastSink, WorkerSlot};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize};
use std::sync::Arc;
use tokio::sync::mpsc::UnboundedSender;
use worker::{BroadcastWiring, DispatchEnv, Mode, WorkerConfig};

pub use rest::RestConn;

static PERCORE_REGISTRY: std::sync::OnceLock<std::sync::Mutex<PercoreRegistry>> =
    std::sync::OnceLock::new();

struct PercoreRegistry {
    inflight_slots: Vec<Arc<AtomicU64>>,
    worker_slots: Vec<Arc<fanout::WorkerSlot>>,
    accepted_slots: Vec<Arc<AtomicU64>>,
    codel_dropped_slots: Vec<Arc<AtomicU64>>,
    drophead_dropped_slots: Vec<Arc<AtomicU64>>,
    mailbox_dropped_slots: Vec<Arc<AtomicU64>>,
    frame_limited_slots: Vec<Arc<AtomicU64>>,
    accept_limited_slots: Vec<Arc<AtomicU64>>,
    handshake_timeout_slots: Vec<Arc<AtomicU64>>,
    budget_factor: Arc<AtomicU32>,
    worker_budget_bytes: u64,
}

pub struct PercoreMetricsSnapshot {
    pub inflight: Vec<u64>,
    pub dropped: Vec<u64>,
    pub accepted: Vec<u64>,
    pub codel_dropped: Vec<u64>,
    pub drophead_dropped: Vec<u64>,
    pub mailbox_dropped: Vec<u64>,
    pub frame_limited: Vec<u64>,
    pub accept_limited: Vec<u64>,
    pub handshake_timeout: Vec<u64>,
    pub inflight_total: u64,
    pub budget_factor: f64,
    pub worker_budget_bytes: u64,
}

pub fn percore_metrics_snapshot() -> Option<PercoreMetricsSnapshot> {
    use std::sync::atomic::Ordering;
    let guard = PERCORE_REGISTRY
        .get()?
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let inflight: Vec<u64> = guard
        .inflight_slots
        .iter()
        .map(|s| s.load(Ordering::Relaxed))
        .collect();
    let dropped: Vec<u64> = guard
        .worker_slots
        .iter()
        .map(|s| s.dropped.load(Ordering::Relaxed))
        .collect();
    let accepted: Vec<u64> = guard
        .accepted_slots
        .iter()
        .map(|s| s.load(Ordering::Relaxed))
        .collect();
    let codel_dropped: Vec<u64> = guard
        .codel_dropped_slots
        .iter()
        .map(|s| s.load(Ordering::Relaxed))
        .collect();
    let drophead_dropped: Vec<u64> = guard
        .drophead_dropped_slots
        .iter()
        .map(|s| s.load(Ordering::Relaxed))
        .collect();
    let mailbox_dropped: Vec<u64> = guard
        .mailbox_dropped_slots
        .iter()
        .map(|s| s.load(Ordering::Relaxed))
        .collect();
    let frame_limited: Vec<u64> = guard
        .frame_limited_slots
        .iter()
        .map(|s| s.load(Ordering::Relaxed))
        .collect();
    let accept_limited: Vec<u64> = guard
        .accept_limited_slots
        .iter()
        .map(|s| s.load(Ordering::Relaxed))
        .collect();
    let handshake_timeout: Vec<u64> = guard
        .handshake_timeout_slots
        .iter()
        .map(|s| s.load(Ordering::Relaxed))
        .collect();
    let inflight_total = inflight.iter().sum();
    let budget_factor = guard.budget_factor.load(Ordering::Relaxed) as f64 / 1000.0;
    let worker_budget_bytes = guard.worker_budget_bytes;
    Some(PercoreMetricsSnapshot {
        inflight,
        dropped,
        accepted,
        codel_dropped,
        drophead_dropped,
        mailbox_dropped,
        frame_limited,
        accept_limited,
        handshake_timeout,
        inflight_total,
        budget_factor,
        worker_budget_bytes,
    })
}

#[cfg(any(test, feature = "test-hooks"))]
pub fn percore_total_inflight_bytes() -> u64 {
    percore_metrics_snapshot()
        .map(|s| s.inflight_total)
        .unwrap_or(0)
}

fn lock_percore_registry_for_write() -> std::sync::MutexGuard<'static, PercoreRegistry> {
    PERCORE_REGISTRY
        .get_or_init(|| {
            std::sync::Mutex::new(PercoreRegistry {
                inflight_slots: Vec::new(),
                worker_slots: Vec::new(),
                accepted_slots: Vec::new(),
                codel_dropped_slots: Vec::new(),
                drophead_dropped_slots: Vec::new(),
                mailbox_dropped_slots: Vec::new(),
                frame_limited_slots: Vec::new(),
                accept_limited_slots: Vec::new(),
                handshake_timeout_slots: Vec::new(),
                budget_factor: Arc::new(AtomicU32::new(1000)),
                worker_budget_bytes: 0,
            })
        })
        .lock()
        .unwrap_or_else(|p| p.into_inner())
}

struct StopFleetOnPanic(Arc<AtomicBool>);

impl Drop for StopFleetOnPanic {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }
}

/// Run the per-core transport as the actual server.
///
/// Takes the already-built shared pieces (the same ones `main`/`AppState`
/// assemble), builds ONE shared [`DispatchEnv`], then spawns
/// `config.worker_count()` worker threads — each pinned to a CPU and each with
/// its OWN `SO_REUSEPORT` listener on `config.bind:config.port`. The kernel
/// load-balances incoming connections across the workers' accept queues, so
/// fan-out parallelizes across cores. The `Arc`'d adapter/env (the `LocalAdapter`
/// registry is `DashMap`-concurrent) and a clone of the REST handoff `Sender`
/// are shared by all workers; cross-worker delivery already works because each
/// per-conn mailbox is `Send + Sync` and every worker drains its own
/// connections. Blocks until `shutdown` is observed by all workers (or a fatal
/// bind/poll error occurs), joining every worker thread before returning.
///
/// REST handling (SP9 §3.4): a worker no longer closes non-WS connections. On a
/// `HeadResult::Rest` head it transfers the accepted fd (plus the head bytes
/// already read) over `rest_handoff` to the tokio/axum REST plane spawned by the
/// caller via [`rest::serve`]. WS connections + the full v7 protocol run on the
/// worker threads. `rest_handoff` is `None` only in tests that exercise a worker
/// without a REST plane.
#[allow(clippy::too_many_arguments)]
pub fn run_percore(
    config: ServerConfig,
    apps: Arc<dyn AppManager>,
    adapter: Arc<dyn Adapter>,
    conn_counts: Arc<DashMap<String, Arc<AtomicUsize>>>,
    app_registry: Arc<AppRegistry>,
    node_conns: Arc<AtomicUsize>,
    webhooks: WebhookHandle,
    rest_handoff: Option<UnboundedSender<RestConn>>,
    shutdown: Arc<AtomicBool>,
    local: Option<Arc<LocalAdapter>>,
    clustered: bool,
    cluster: Option<crate::cluster::bridge::ClusterHandle>,
    tls: Option<Arc<rustls::ServerConfig>>,
    runtime: tokio::runtime::Handle,
) -> std::io::Result<()> {
    let addr: std::net::SocketAddr = format!("{}:{}", config.bind, config.port)
        .parse()
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;

    let saturated_flag = local.as_ref().map(|l| l.saturation_flag());

    let worker_count = config.worker_count();
    let effective_mem = resources::detect_effective_mem();
    let budget = config.resolved_memory_budget(effective_mem);

    let env = Arc::new(DispatchEnv {
        apps,
        adapter,
        limits: config.limits(),
        activity_timeout: config.activity_timeout,
        pong_timeout: config.pong_timeout,
        max_conn_lifetime_secs: config.max_conn_lifetime_secs,
        strict_protocol: config.strict_protocol,
        conn_counts,
        node_conns,
        app_registry,
        webhooks,
        saturated: saturated_flag,
        clustered,
        cluster,
        max_connections: config.resolved_max_connections(budget),
        mailbox_capacity: config.mailbox_capacity,
        runtime,
    });
    let max_payload = config.max_event_payload_bytes.max(1 << 20);

    let per_worker_budget = budget / worker_count.max(1) as u64;
    let per_conn_cap = resources::per_conn_cap(per_worker_budget, config.expected_conns_per_worker)
        .clamp(
            config.perconn_queue_min_bytes,
            config.perconn_queue_max_bytes,
        );
    let high_water = per_conn_cap as usize;

    let core_ids = core_affinity::get_core_ids().unwrap_or_default();

    if budget == 0 {
        tracing::warn!(
            %addr,
            workers = worker_count,
            "pylon percore: memory budget resolved to 0 — overload shedding and the \
             memory-derived connection ceiling are both disabled; set \
             PYLON_MEMORY_BUDGET_BYTES to a non-zero value to restore them",
        );
    }

    tracing::info!(
        %addr,
        workers = worker_count,
        budget_mib = budget >> 20,
        per_conn_cap_kib = per_conn_cap >> 10,
        "pylon percore: {worker_count} workers, budget {} MiB, per-conn cap {} KiB",
        budget >> 20,
        per_conn_cap >> 10,
    );

    let inflight_slots: Vec<Arc<AtomicU64>> = (0..worker_count)
        .map(|_| Arc::new(AtomicU64::new(0)))
        .collect();

    let accepted_slots: Vec<Arc<AtomicU64>> = (0..worker_count)
        .map(|_| Arc::new(AtomicU64::new(0)))
        .collect();
    let codel_dropped_slots: Vec<Arc<AtomicU64>> = (0..worker_count)
        .map(|_| Arc::new(AtomicU64::new(0)))
        .collect();
    let drophead_dropped_slots: Vec<Arc<AtomicU64>> = (0..worker_count)
        .map(|_| Arc::new(AtomicU64::new(0)))
        .collect();
    let mailbox_dropped_slots: Vec<Arc<AtomicU64>> = (0..worker_count)
        .map(|_| Arc::new(AtomicU64::new(0)))
        .collect();
    let frame_limited_slots: Vec<Arc<AtomicU64>> = (0..worker_count)
        .map(|_| Arc::new(AtomicU64::new(0)))
        .collect();
    let accept_limited_slots: Vec<Arc<AtomicU64>> = (0..worker_count)
        .map(|_| Arc::new(AtomicU64::new(0)))
        .collect();
    let handshake_timeout_slots: Vec<Arc<AtomicU64>> = (0..worker_count)
        .map(|_| Arc::new(AtomicU64::new(0)))
        .collect();

    let handoff_cap = config.broadcast_handoff_cap;

    let mut worker_slots_for_metrics: Vec<Arc<WorkerSlot>> = Vec::new();

    let mut wirings: Vec<Option<BroadcastWiring>> = Vec::with_capacity(worker_count);
    if let Some(local) = &local {
        let mut slots: Vec<Arc<WorkerSlot>> = Vec::with_capacity(worker_count);
        let mut receivers = Vec::with_capacity(worker_count);
        for _ in 0..worker_count {
            let (tx, rx) = std::sync::mpsc::sync_channel(handoff_cap);
            slots.push(Arc::new(WorkerSlot {
                tx,
                waker: std::sync::OnceLock::new(),
                dropped: AtomicU64::new(0),
                budget_saturated: AtomicBool::new(false),
                inbox_full: AtomicBool::new(false),
            }));
            receivers.push(rx);
        }
        worker_slots_for_metrics.extend(slots.iter().cloned());
        let saturated = local.saturation_flag();
        let workers = Arc::new(slots.clone());
        saturated.bind_workers(workers.clone());
        let sink = BroadcastSink {
            workers,
            saturated: saturated.clone(),
        };
        local.set_broadcast_sink(sink);
        for (slot, rx) in slots.into_iter().zip(receivers) {
            wirings.push(Some(BroadcastWiring {
                rx,
                slot,
                saturated: saturated.clone(),
            }));
        }
    } else {
        for _ in 0..worker_count {
            wirings.push(None);
        }
    }

    let codel = config.codel_params();

    let budget_factor = Arc::new(AtomicU32::new(1000));
    let psi_path = resources::psi_pressure_path();
    let psi_enabled = config.psi_backstop.unwrap_or(psi_path.is_some());
    if psi_enabled {
        if let Some(path) = psi_path {
            env.runtime.spawn(psi_backstop_loop(
                path,
                config.psi_threshold,
                budget_factor.clone(),
                shutdown.clone(),
            ));
            tracing::info!(
                psi_path = path,
                threshold = config.psi_threshold,
                "pylon percore: PSI memory-pressure backstop enabled"
            );
        } else {
            tracing::debug!("PSI backstop requested but unavailable; budget factor pinned");
        }
    }

    {
        let mut g = lock_percore_registry_for_write();
        g.inflight_slots.clear();
        g.inflight_slots.extend(inflight_slots.iter().cloned());
        g.worker_slots.clear();
        g.worker_slots
            .extend(worker_slots_for_metrics.iter().cloned());
        g.accepted_slots.clear();
        g.accepted_slots.extend(accepted_slots.iter().cloned());
        g.codel_dropped_slots.clear();
        g.codel_dropped_slots
            .extend(codel_dropped_slots.iter().cloned());
        g.drophead_dropped_slots.clear();
        g.drophead_dropped_slots
            .extend(drophead_dropped_slots.iter().cloned());
        g.mailbox_dropped_slots.clear();
        g.mailbox_dropped_slots
            .extend(mailbox_dropped_slots.iter().cloned());
        g.frame_limited_slots.clear();
        g.frame_limited_slots
            .extend(frame_limited_slots.iter().cloned());
        g.accept_limited_slots.clear();
        g.accept_limited_slots
            .extend(accept_limited_slots.iter().cloned());
        g.handshake_timeout_slots.clear();
        g.handshake_timeout_slots
            .extend(handshake_timeout_slots.iter().cloned());
        g.budget_factor = budget_factor.clone();
        g.worker_budget_bytes = per_worker_budget;
    }

    let mut handles = Vec::with_capacity(worker_count);
    for (i, wiring) in wirings.into_iter().enumerate() {
        let cfg = WorkerConfig {
            addr,
            max_payload,
            max_message_bytes: config.max_event_payload_bytes,
            max_head_bytes: config.max_head_bytes,
            handshake_timeout_ms: config.handshake_timeout_ms,
            high_water,
            mode: Mode::Dispatch(env.clone()),
            rest_handoff: rest_handoff.clone(),
            worker_id: i,
            broadcast: wiring,
            per_worker_budget,
            inflight_slot: Some(inflight_slots[i].clone()),
            accepted_slot: Some(accepted_slots[i].clone()),
            codel_dropped_slot: Some(codel_dropped_slots[i].clone()),
            drophead_dropped_slot: Some(drophead_dropped_slots[i].clone()),
            mailbox_dropped_slot: Some(mailbox_dropped_slots[i].clone()),
            frame_limited_slot: Some(frame_limited_slots[i].clone()),
            accept_limited_slot: Some(accept_limited_slots[i].clone()),
            handshake_timeout_slot: Some(handshake_timeout_slots[i].clone()),
            max_frames_per_second: config.max_frames_per_second,
            max_frames_burst: config.max_frames_burst,
            max_accepts_per_second: if config.max_accepts_per_second == 0 {
                0
            } else {
                config.max_accepts_per_second.div_ceil(worker_count as u32)
            },
            codel,
            budget_factor: Some(budget_factor.clone()),
            shutdown_grace_ms: config.shutdown_grace_ms,
            tls: tls.clone(),
        };
        let shutdown = shutdown.clone();
        let core = core_ids.get(i % core_ids.len().max(1)).copied();
        let handle = std::thread::Builder::new()
            .name(format!("pylon-worker-{i}"))
            .spawn(move || {
                let _stop_fleet_on_panic = StopFleetOnPanic(shutdown.clone());
                if let Some(core) = core {
                    if core_affinity::set_for_current(core) {
                        tracing::debug!(worker = i, core = ?core, "pinned percore worker to core");
                    } else {
                        tracing::debug!(worker = i, core = ?core, "core pinning unsupported; running unpinned");
                    }
                }
                worker::run(cfg, shutdown)
            })?;
        handles.push(handle);
    }

    let mut first_err = None;
    for handle in handles {
        match handle.join() {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                if first_err.is_none() {
                    first_err = Some(e);
                }
            }
            Err(_) => {
                if first_err.is_none() {
                    first_err = Some(std::io::Error::other("percore worker thread panicked"));
                }
            }
        }
    }
    match first_err {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

async fn psi_backstop_loop(
    path: &'static str,
    threshold: f64,
    budget_factor: Arc<AtomicU32>,
    shutdown: Arc<AtomicBool>,
) {
    use std::sync::atomic::Ordering;
    let mut tick = tokio::time::interval(std::time::Duration::from_secs(1));
    loop {
        tick.tick().await;
        if shutdown.load(Ordering::SeqCst) {
            return;
        }
        let pressure = std::fs::read_to_string(path)
            .ok()
            .and_then(|s| resources::psi_full_avg10(&s));
        if let Some(p) = pressure {
            let cur = budget_factor.load(Ordering::Relaxed);
            let next = compute_factor(cur, p, threshold);
            if next != cur {
                budget_factor.store(next, Ordering::Relaxed);
                tracing::debug!(
                    full_avg10 = p,
                    factor = next,
                    "PSI backstop adjusted budget factor"
                );
            }
        }
    }
}

fn compute_factor(current: u32, full_avg10: f64, threshold: f64) -> u32 {
    const FLOOR: u32 = 800; // 0.8×
    const CEIL: u32 = 1000; // 1.0×
    if full_avg10 > threshold {
        (current * 9 / 10).max(FLOOR)
    } else if full_avg10 < threshold / 2.0 {
        (current + CEIL / 10).min(CEIL)
    } else {
        current.clamp(FLOOR, CEIL)
    }
}

#[cfg(test)]
mod psi_tests {
    use super::compute_factor;

    #[test]
    fn factor_shrinks_under_pressure_and_recovers() {
        let threshold = 15.0;
        let f1 = compute_factor(1000, 40.0, threshold);
        assert!(
            (800..1000).contains(&f1),
            "stepped down but not below floor: {f1}"
        );
        let mut f = 1000;
        for _ in 0..20 {
            f = compute_factor(f, 40.0, threshold);
        }
        assert_eq!(f, 800, "clamps at the 0.8x floor");
        assert_eq!(compute_factor(900, 10.0, threshold), 900);
        let up = compute_factor(800, 1.0, threshold);
        assert!(up > 800 && up <= 1000, "ramped up: {up}");
        let mut g = 800;
        for _ in 0..20 {
            g = compute_factor(g, 0.0, threshold);
        }
        assert_eq!(g, 1000, "recovers to full budget");
    }
}

#[cfg(test)]
mod psi_loop_tests {
    use super::{psi_backstop_loop, Arc, AtomicBool, AtomicU32};
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    fn block(p: f64) -> String {
        format!(
            "some avg10=0.00 avg60=0.00 avg300=0.00 total=0\n\
             full avg10={p:.2} avg60=0.00 avg300=0.00 total=1\n"
        )
    }

    async fn advance_until(max_ticks: u32, mut pred: impl FnMut() -> bool) -> bool {
        for _ in 0..max_ticks {
            if pred() {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(1100)).await;
        }
        pred()
    }

    #[tokio::test(start_paused = true)]
    async fn psi_backstop_shrinks_the_budget_under_pressure_and_restores_it_when_clear() {
        let dir = tempfile::tempdir().expect("temp dir for the pressure file");
        let path = dir.path().join("memory.pressure");
        std::fs::write(&path, block(40.0)).expect("write a high-pressure block");
        let leaked: &'static str = Box::leak(path.to_string_lossy().into_owned().into_boxed_str());

        let factor = Arc::new(AtomicU32::new(1000));
        let shutdown = Arc::new(AtomicBool::new(false));
        let task = tokio::spawn(psi_backstop_loop(
            leaked,
            15.0,
            factor.clone(),
            shutdown.clone(),
        ));

        assert!(
            advance_until(40, || factor.load(Ordering::Relaxed) == 800).await,
            "sustained pressure must walk the factor down to the 0.8x floor, stalled at {}",
            factor.load(Ordering::Relaxed)
        );

        std::fs::write(&path, block(0.0)).expect("write a cleared-pressure block");
        assert!(
            advance_until(40, || factor.load(Ordering::Relaxed) == 1000).await,
            "cleared pressure must ramp the factor back to full, stalled at {}",
            factor.load(Ordering::Relaxed)
        );

        shutdown.store(true, Ordering::SeqCst);
        assert!(
            advance_until(10, || task.is_finished()).await,
            "the backstop must exit once the shutdown flag is set"
        );
        task.await.expect("the backstop task must not panic");
    }

    #[tokio::test(start_paused = true)]
    async fn psi_backstop_holds_the_factor_when_the_pressure_file_is_unreadable() {
        let factor = Arc::new(AtomicU32::new(880));
        let shutdown = Arc::new(AtomicBool::new(false));
        let task = tokio::spawn(psi_backstop_loop(
            "/nonexistent/pylon-test/memory.pressure",
            15.0,
            factor.clone(),
            shutdown.clone(),
        ));

        for _ in 0..5 {
            tokio::time::sleep(Duration::from_millis(1100)).await;
        }
        assert_eq!(
            factor.load(Ordering::Relaxed),
            880,
            "an unreadable pressure file must leave the factor untouched"
        );

        shutdown.store(true, Ordering::SeqCst);
        assert!(
            advance_until(10, || task.is_finished()).await,
            "the backstop must exit once the shutdown flag is set"
        );
    }
}

#[cfg(test)]
mod registry_tests {
    use super::{lock_percore_registry_for_write, percore_metrics_snapshot, PERCORE_REGISTRY};
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::sync::atomic::AtomicU64;
    use std::sync::Arc;

    #[test]
    fn registry_recovers_from_lock_poisoning() {
        drop(lock_percore_registry_for_write());
        let _ = catch_unwind(AssertUnwindSafe(|| {
            let _g = lock_percore_registry_for_write();
            panic!("intentional: poison the percore registry lock");
        }));
        assert!(
            PERCORE_REGISTRY.get().is_some_and(|m| m.is_poisoned()),
            "precondition: the lock really is poisoned"
        );

        let snap = percore_metrics_snapshot();
        assert!(snap.is_some(), "reader recovers from a poisoned registry");

        {
            let mut g = lock_percore_registry_for_write();
            g.inflight_slots.clear();
            g.inflight_slots.push(Arc::new(AtomicU64::new(7)));
        }
        let snap = percore_metrics_snapshot().expect("reader still answers after re-install");
        assert_eq!(snap.inflight, vec![7], "write landed despite the poison");
    }
}
