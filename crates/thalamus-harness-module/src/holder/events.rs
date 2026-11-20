//! Byte-bounded event transport. Control replies never wait for a subscriber to drain it.

use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

const BUDGET: usize = 8 << 20;
// Count channel nodes and small control events even when their payloads have no bytes.
const PER_EVENT: usize = 64;

#[derive(Default)]
struct Pending {
    bytes: usize,
    gap: bool,
}

struct Queued<T> {
    item: T,
    bytes: usize,
    gap: bool,
}

#[derive(Clone)]
pub(crate) struct Sender<T> {
    wire: mpsc::UnboundedSender<Queued<T>>,
    pending: Arc<Mutex<Pending>>,
}

pub(crate) struct Receiver<T> {
    wire: mpsc::UnboundedReceiver<Queued<T>>,
    pending: Arc<Mutex<Pending>>,
}

pub(crate) fn channel<T>() -> (Sender<T>, Receiver<T>) {
    let (send, read) = mpsc::unbounded_channel();
    let pending = Arc::new(Mutex::new(Pending::default()));
    (
        Sender {
            wire: send,
            pending: pending.clone(),
        },
        Receiver {
            wire: read,
            pending,
        },
    )
}

impl<T> Sender<T> {
    /// Once a hole begins, drop the rest of that burst until the queued gap reaches the
    /// reader. Its recovery then covers everything from the first drop onward.
    pub(crate) fn offer(&self, item: T, bytes: usize, gap: impl FnOnce() -> T) {
        let mut pending = self.pending.lock().unwrap();
        if pending.gap {
            return;
        }
        let bytes = bytes.saturating_add(PER_EVENT);
        let queued = if bytes > BUDGET - pending.bytes {
            Queued {
                item: gap(),
                bytes: 0,
                gap: true,
            }
        } else {
            Queued {
                item,
                bytes,
                gap: false,
            }
        };
        let (bytes, gap) = (queued.bytes, queued.gap);
        if self.wire.send(queued).is_ok() {
            pending.bytes += bytes;
            pending.gap = gap;
        }
    }
}

impl<T> Receiver<T> {
    pub(crate) async fn recv(&mut self) -> Option<T> {
        let queued = self.wire.recv().await?;
        let mut pending = self.pending.lock().unwrap();
        pending.bytes -= queued.bytes;
        if queued.gap {
            pending.gap = false;
        }
        Some(queued.item)
    }
}
