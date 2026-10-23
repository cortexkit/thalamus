use std::sync::Mutex;
use tokio::sync::Notify;

#[derive(Default)]
struct Counts {
    draining: bool,
    active: usize,
}

#[derive(Default)]
pub(super) struct Activity {
    counts: Mutex<Counts>,
    stopped: Notify,
    idle: Notify,
}

pub(super) struct Request<'a>(&'a Activity);

impl Activity {
    pub(super) fn enter(&self) -> Result<Request<'_>, &'static str> {
        let mut counts = self.counts.lock().map_err(|_| "shim_unavailable")?;
        if counts.draining {
            return Err("shim_unavailable");
        }
        counts.active += 1;
        Ok(Request(self))
    }

    pub(super) async fn stopped(&self) {
        let stopped = self.stopped.notified();
        tokio::pin!(stopped);
        stopped.as_mut().enable();
        if !self.counts.lock().expect("window activity lock").draining {
            stopped.await;
        }
    }

    /// Close admission, then wait without cancelling admitted requests. OPEN, BATCH,
    /// and CHUNK have no request timeout; idle WATCH requests wake immediately.
    pub(super) async fn drain(&self) {
        self.counts.lock().expect("window activity lock").draining = true;
        self.stopped.notify_waiters();
        loop {
            let idle = self.idle.notified();
            tokio::pin!(idle);
            idle.as_mut().enable();
            if self.counts.lock().expect("window activity lock").active == 0 {
                return;
            }
            idle.await;
        }
    }
}

impl Drop for Request<'_> {
    fn drop(&mut self) {
        let mut counts = self.0.counts.lock().expect("window activity lock");
        counts.active -= 1;
        if counts.active == 0 {
            self.0.idle.notify_waiters();
        }
    }
}
