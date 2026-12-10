//! Per-core SHARDED broadcast fan-out sink (SP9).
//!
//! The legacy delivery path ([`ChannelState::broadcast`](crate::channel::state))
//! enqueues a broadcast onto every subscriber's per-connection `mpsc` mailbox
//! from ONE thread. With N (e.g. 10k) subscribers on a channel that is N
//! `UnboundedSender::send` calls — each an alloc + a futex wake — serialized on
//! the publishing thread, which walls fan-out long before the CPU is the bound.
//!
//! This sink replaces that with a per-WORKER hand-off: a broadcast notifies each
//! worker exactly ONCE (W messages, not N), and each worker then fans the
//! (already WS-framed) bytes out to its OWN local subscribers by direct
//! slab-enqueue (a refcount bump per subscriber, no per-connection mpsc, no
//! per-connection wake). The work to actually copy bytes onto each connection's
//! send queue is thereby spread across all worker cores instead of running
//! serially on the publisher.
//!
//! Only DELIVERY of channel broadcasts moves here; membership/counts still flow
//! through the registry, and DIRECT sends (connection_established, rosters,
//! send_to_user, terminate, …) still use the per-connection mailbox.
//!
//! Safe Rust — the crate root sets `#![deny(unsafe_code)]`; this module adds no
//! `unsafe`.

use crate::protocol::event::ServerEvent;
use crate::protocol::socket_id::SocketId;
use bytes::{Bytes, BytesMut};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

pub const DEFAULT_BROADCAST_HANDOFF_CAP: usize = 1024;

pub struct BroadcastMsg {
    pub app: Arc<str>,
    pub channel: Arc<str>,
    pub frames: Vec<(u8, Bytes)>,
    pub except: Option<SocketId>,
}

pub fn frames_for(versions: &[u8], event: &ServerEvent) -> Vec<(u8, Bytes)> {
    match event {
        ServerEvent::Raw(f) => {
            let mut buf = BytesMut::new();
            crate::transport::frame::encode_text(&mut buf, f.as_bytes());
            let frame = buf.freeze();
            versions.iter().map(|&v| (v, frame.clone())).collect()
        }
        other => versions
            .iter()
            .map(|&v| {
                let json = crate::protocol::wire::encode(v, other);
                let mut buf = BytesMut::new();
                crate::transport::frame::encode_text(&mut buf, json.as_bytes());
                (v, buf.freeze())
            })
            .collect(),
    }
}

pub struct WorkerSlot {
    pub tx: std::sync::mpsc::SyncSender<BroadcastMsg>,
    pub waker: std::sync::OnceLock<Arc<mio::Waker>>,
    pub dropped: AtomicU64,
    pub budget_saturated: AtomicBool,
    pub inbox_full: AtomicBool,
}

#[derive(Clone, Default)]
pub struct SaturationFlag {
    state: Arc<SaturationState>,
}

#[derive(Default)]
struct SaturationState {
    inbox_full: AtomicBool,
    workers: std::sync::OnceLock<Arc<Vec<Arc<WorkerSlot>>>>,
}

impl SaturationFlag {
    pub fn bind_workers(&self, workers: Arc<Vec<Arc<WorkerSlot>>>) {
        let _ = self.state.workers.set(workers);
    }

    pub fn set_inbox_full(&self) {
        self.state.inbox_full.store(true, Ordering::Relaxed);
    }

    pub fn clear_inbox_full(&self) {
        self.state.inbox_full.store(false, Ordering::Relaxed);
    }

    pub fn is_saturated(&self) -> bool {
        self.state.inbox_full.load(Ordering::Relaxed)
            || self.state.workers.get().is_some_and(|workers| {
                workers.iter().any(|w| {
                    w.budget_saturated.load(Ordering::Relaxed)
                        || w.inbox_full.load(Ordering::Relaxed)
                })
            })
    }
}

#[derive(Clone, Default)]
pub struct BroadcastSink {
    pub workers: Arc<Vec<Arc<WorkerSlot>>>,
    pub saturated: SaturationFlag,
}

impl BroadcastSink {
    pub fn broadcast(
        &self,
        app: Arc<str>,
        channel: Arc<str>,
        frames: Vec<(u8, Bytes)>,
        except: Option<SocketId>,
    ) {
        for slot in self.workers.iter() {
            match slot.tx.try_send(BroadcastMsg {
                app: app.clone(),
                channel: channel.clone(),
                frames: frames.clone(),
                except,
            }) {
                Ok(()) => {}
                Err(std::sync::mpsc::TrySendError::Full(_)) => {
                    slot.dropped.fetch_add(1, Ordering::Relaxed);
                    slot.inbox_full.store(true, Ordering::Relaxed);
                    continue;
                }
                Err(std::sync::mpsc::TrySendError::Disconnected(_)) => continue,
            }
            if let Some(w) = slot.waker.get() {
                let _ = w.wake();
            }
        }
    }

    pub fn is_saturated(&self) -> bool {
        self.saturated.is_saturated()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn arc(s: &str) -> Arc<str> {
        Arc::from(s)
    }
    fn bytes(b: &[u8]) -> Bytes {
        Bytes::copy_from_slice(b)
    }
    fn slot(tx: std::sync::mpsc::SyncSender<BroadcastMsg>) -> WorkerSlot {
        WorkerSlot {
            tx,
            waker: std::sync::OnceLock::new(),
            dropped: AtomicU64::new(0),
            budget_saturated: AtomicBool::new(false),
            inbox_full: AtomicBool::new(false),
        }
    }
    /// A sink whose flag is bound to its own slots, exactly as `run_percore`
    /// wires it — so `is_saturated` sees both producers.
    fn sink_over(slots: Vec<Arc<WorkerSlot>>) -> BroadcastSink {
        let workers = Arc::new(slots);
        let saturated = SaturationFlag::default();
        saturated.bind_workers(workers.clone());
        BroadcastSink { workers, saturated }
    }

    /// A bounded hand-off with no draining receiver: capacity 2, send 5 → exactly
    /// 2 queue and 3 are dropped + counted, and the sink reports saturated.
    #[test]
    fn bounded_handoff_drops_on_full_and_flags_saturation() {
        let (tx, _rx) = std::sync::mpsc::sync_channel::<BroadcastMsg>(2);
        let sink = sink_over(vec![Arc::new(slot(tx))]);
        for _ in 0..5 {
            sink.broadcast(arc("a"), arc("c"), vec![(7, bytes(b"x"))], None);
        }
        assert_eq!(sink.workers[0].dropped.load(Ordering::Relaxed), 3);
        assert!(sink.is_saturated());
    }

    /// U3 v7-only guard: over the production version list (`ACTIVE_VERSIONS`,
    /// `[7]` today) the builder yields EXACTLY the 6.3 single-frame shape —
    /// one slot, version 7, the same bytes encode+WS-frame would have
    /// produced — so one active version means zero behavioral change.
    #[test]
    fn frames_for_over_active_versions_is_the_single_frame() {
        let ev = ServerEvent::ChannelEvent {
            channel: "c".to_string(),
            event: "e".to_string(),
            data: serde_json::json!({"m": 1}),
            user_id: None,
        };
        let frames = frames_for(crate::protocol::wire::ACTIVE_VERSIONS, &ev);
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].0, 7);
        let mut want = BytesMut::new();
        crate::transport::frame::encode_text(
            &mut want,
            crate::protocol::wire::encode(7, &ev).as_bytes(),
        );
        assert_eq!(frames[0].1, want.freeze());
    }

    /// U3 Raw guard: a pre-encoded frame is WS-framed ONCE and SHARED by every
    /// version slot (refcount clones — the F17 no-copy property survives
    /// per-version fan-out; the vec holds N slots but only one buffer). The
    /// pointer-identity assertion pins the ONE-buffer property itself: content
    /// equality alone would still pass under a frame-per-slot regression
    /// (identical bytes, N allocations).
    #[test]
    fn frames_for_raw_shares_one_buffer_across_versions() {
        let ev = ServerEvent::Raw(Arc::from("{\"event\":\"e\"}"));
        let frames = frames_for(&[7, 8], &ev);
        assert_eq!(frames.len(), 2);
        assert_eq!(frames[0].0, 7);
        assert_eq!(frames[1].0, 8);
        assert_eq!(frames[0].1, frames[1].1);
        // Non-empty first, so the pointer check cannot pass vacuously (empty
        // `Bytes` all share the static dangling pointer).
        assert!(!frames[0].1.is_empty());
        // The two slots alias the SAME allocation (clones of one frozen
        // buffer), not merely equal copies.
        assert!(std::ptr::eq(frames[0].1.as_ptr(), frames[1].1.as_ptr()));
    }

    /// Issue #48, producer 1: the inbox-full bit is owned by the publisher and
    /// released by the drain, and clearing it leaves a worker's budget bit —
    /// producer 2, a different condition with a different lifetime — untouched.
    #[test]
    fn clearing_inbox_full_leaves_a_workers_budget_bit_set() {
        let (tx, _rx) = std::sync::mpsc::sync_channel::<BroadcastMsg>(1);
        let sink = sink_over(vec![Arc::new(slot(tx))]);
        assert!(!sink.is_saturated());

        sink.saturated.set_inbox_full();
        assert!(sink.is_saturated());
        sink.saturated.clear_inbox_full();
        assert!(!sink.is_saturated());

        sink.workers[0]
            .budget_saturated
            .store(true, Ordering::Relaxed);
        sink.saturated.clear_inbox_full();
        assert!(
            sink.is_saturated(),
            "a drain must not clear budget pressure"
        );
    }

    /// Issue #48, cross-worker stomp: with three workers, ONE over its budget is
    /// enough to hold the node saturated, and the other two clearing their own
    /// (unset) bits cannot release it.
    #[test]
    fn one_workers_budget_bit_holds_the_node_saturated() {
        let slots: Vec<Arc<WorkerSlot>> = (0..3)
            .map(|_| {
                let (tx, _rx) = std::sync::mpsc::sync_channel::<BroadcastMsg>(1);
                Arc::new(slot(tx))
            })
            .collect();
        let sink = sink_over(slots);

        sink.workers[1]
            .budget_saturated
            .store(true, Ordering::Relaxed);
        for idle in [0, 2] {
            sink.workers[idle]
                .budget_saturated
                .store(false, Ordering::Relaxed);
        }
        assert!(sink.is_saturated());

        sink.workers[1]
            .budget_saturated
            .store(false, Ordering::Relaxed);
        assert!(!sink.is_saturated());
    }
}
