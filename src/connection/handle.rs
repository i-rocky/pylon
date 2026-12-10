use crate::protocol::event::ServerEvent;
use crate::protocol::socket_id::SocketId;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::mpsc::Sender;

#[derive(Clone)]
pub struct MailboxNotify {
    pub token: usize,
    pub dirty: std::sync::mpsc::Sender<usize>,
    pub waker: Arc<mio::Waker>,
    pub force_close: Arc<AtomicBool>,
}

#[derive(Clone)]
pub struct Mailbox {
    inner: Sender<Box<ServerEvent>>,
    notify: Option<MailboxNotify>,
    mailbox_dropped: Option<Arc<AtomicU64>>,
}

impl Mailbox {
    pub fn new(
        inner: Sender<Box<ServerEvent>>,
        notify: Option<MailboxNotify>,
        mailbox_dropped: Option<Arc<AtomicU64>>,
    ) -> Self {
        Self {
            inner,
            notify,
            mailbox_dropped,
        }
    }

    pub fn send(
        &self,
        event: ServerEvent,
    ) -> Result<(), Box<tokio::sync::mpsc::error::SendError<ServerEvent>>> {
        use tokio::sync::mpsc::error::TrySendError;
        match self.inner.try_send(Box::new(event)) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => {
                if let Some(ctr) = &self.mailbox_dropped {
                    ctr.fetch_add(1, Ordering::Relaxed);
                }
                return Ok(());
            }
            Err(TrySendError::Closed(ev)) => {
                return Err(Box::new(tokio::sync::mpsc::error::SendError(*ev)));
            }
        }
        if let Some(n) = &self.notify {
            let _ = n.dirty.send(n.token);
            let _ = n.waker.wake();
        }
        Ok(())
    }

    pub fn force_close(&self) {
        if let Some(n) = &self.notify {
            n.force_close.store(true, Ordering::Release);
            let _ = n.dirty.send(n.token);
            let _ = n.waker.wake();
        }
    }
}

#[derive(Clone)]
pub struct ConnectionHandle {
    pub socket_id: SocketId,
    pub mailbox: Mailbox,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::event::ServerEvent;
    use tokio::sync::mpsc;

    /// Task 4 TDD: flood the mailbox past cap and assert:
    /// (a) sends beyond cap are DROPPED (not buffered unboundedly),
    /// (b) the `mailbox_dropped` counter increments for each dropped frame,
    /// (c) the worker stays LIVE (no panic/deadlock),
    /// (d) a subsequent drain delivers exactly the retained ≤cap messages.
    #[test]
    fn mailbox_flood_drops_excess_and_counts_them() {
        const CAP: usize = 4; // small cap for fast flood
        let drop_counter = Arc::new(AtomicU64::new(0));
        let (tx, mut rx) = mpsc::channel::<Box<ServerEvent>>(CAP);
        let mailbox = Mailbox::new(tx, None, Some(drop_counter.clone()));

        // Fill the mailbox to capacity.
        for _ in 0..CAP {
            assert!(mailbox.send(ServerEvent::Pong).is_ok());
        }
        // Now the channel is full; additional sends must be dropped.
        let extra = 3;
        for _ in 0..extra {
            assert!(
                mailbox.send(ServerEvent::Pong).is_ok(),
                "send must not return Err on full"
            );
        }
        // The drop counter must equal the number of excess sends.
        assert_eq!(
            drop_counter.load(Ordering::Relaxed),
            extra as u64,
            "drop counter must reflect every dropped frame"
        );
        // The channel holds exactly CAP messages, not CAP + extra.
        let mut received = 0usize;
        while rx.try_recv().is_ok() {
            received += 1;
        }
        assert_eq!(
            received, CAP,
            "channel must hold exactly CAP messages (no unbounded growth)"
        );
    }

    /// Task 4 TDD: under normal (non-full) load a single direct send is delivered
    /// with no spurious drop.
    #[test]
    fn mailbox_normal_load_delivers_without_drop() {
        const CAP: usize = 256;
        let drop_counter = Arc::new(AtomicU64::new(0));
        let (tx, mut rx) = mpsc::channel::<Box<ServerEvent>>(CAP);
        let mailbox = Mailbox::new(tx, None, Some(drop_counter.clone()));

        // Single send on a non-full mailbox must succeed and be receivable.
        assert!(mailbox.send(ServerEvent::Pong).is_ok());
        assert_eq!(
            drop_counter.load(Ordering::Relaxed),
            0,
            "no drop under normal load"
        );
        assert!(
            matches!(rx.try_recv().map(|b| *b), Ok(ServerEvent::Pong)),
            "event must be delivered"
        );
    }
}
