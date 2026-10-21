//! Backup work owns its OS thread so its CPU and I/O priority cannot affect a
//! Tokio worker or another user of the shared blocking pool.
use std::{sync::mpsc, thread, time::Duration};

pub(crate) struct Worker {
    stop: mpsc::Sender<()>,
    done: Option<tokio::sync::oneshot::Receiver<()>>,
    thread: Option<thread::JoinHandle<()>>,
}

impl Worker {
    pub(crate) fn spawn(
        period: Duration,
        mut tick: impl FnMut() -> super::Result<()> + Send + 'static,
    ) -> super::Result<Self> {
        let (stop, stopped) = mpsc::channel();
        let (ready, initialized) = mpsc::sync_channel(1);
        let (finished, done) = tokio::sync::oneshot::channel();
        let thread = thread::Builder::new()
            .name("head-backup".into())
            .spawn(move || {
                let priority = lower_priority().map_err(|e| e.to_string());
                let enabled = priority.is_ok();
                let _ = ready.send(priority);
                if enabled {
                    let mut reported = false;
                    loop {
                        match tick() {
                            Ok(()) => reported = false,
                            Err(error) if !reported => {
                                tracing::warn!(target: "head_backup", reason = "head_backup_poll_failed", error = %error, "head backup poll refused");
                                reported = true;
                            }
                            Err(_) => {}
                        }
                        // Wait after work, never replay missed ticks in a burst.
                        if !matches!(stopped.recv_timeout(period), Err(mpsc::RecvTimeoutError::Timeout)) {
                            break;
                        }
                    }
                }
                let _ = finished.send(());
            })?;
        if let Err(error) = initialized.recv()? {
            let _ = thread.join();
            return Err(format!("head_backup_priority_failed: {error}").into());
        }
        Ok(Self {
            stop,
            done: Some(done),
            thread: Some(thread),
        })
    }

    pub(crate) async fn shutdown(mut self) {
        let _ = self.stop.send(());
        if let Some(done) = self.done.take() {
            let _ = done.await;
        }
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}
impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.stop.send(());
    }
}

fn lower_priority() -> std::io::Result<()> {
    thalamus_harness::background::lower_thread_priority()
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod tests {
    use super::*;

    fn priority() -> i32 {
        thalamus_harness::background::thread_priority().unwrap()
    }

    #[tokio::test]
    async fn dedicated_worker_runs_at_background_priority_without_changing_its_caller() {
        let caller = thread::current().id();
        let before = priority();
        let (send, mut receive) = tokio::sync::mpsc::unbounded_channel();
        let worker = Worker::spawn(Duration::from_millis(1), move || {
            send.send((thread::current().id(), priority())).unwrap();
            Ok(())
        })
        .unwrap();
        let first = receive.recv().await.unwrap();
        let second = receive.recv().await.unwrap();
        worker.shutdown().await;
        assert_ne!(caller, first.0);
        assert_eq!(first.0, second.0);
        #[cfg(target_os = "linux")]
        assert_eq!(first.1, 19);
        #[cfg(target_os = "macos")]
        assert_eq!(
            first.1,
            thalamus_harness::background::QOS_CLASS_BACKGROUND as i32
        );
        assert_eq!(second.1, first.1);
        assert_eq!(priority(), before);
    }
}
