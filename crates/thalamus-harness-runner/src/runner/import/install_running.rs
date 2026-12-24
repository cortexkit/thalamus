//! Conversions of OpenCode 1 chats that run apart from the calls that ask for them. The
//! first `import.prepare` of such a chat starts one, and each identical call is answered
//! within a few seconds: that it runs, or how it ended. One that nobody asks about any
//! more is stopped, so an app that went away leaves nothing running.

use super::{internal, opencode1::cancelled, Reply};
use crate::runner::{move_hosts::Stop, Runner};
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::watch, time::Instant};

/// How long a call waits for the end before it answers that the conversion runs. Most
/// chats are through by then.
const ANSWER_WITHIN: Duration = Duration::from_secs(3);
/// When the caller should ask again.
const RETRY_AFTER_MS: u64 = 2_000;
/// How long a conversion goes on without a question, and how long its refusal is kept for one.
pub const UNASKED: Duration = Duration::from_secs(2 * 60);

/// By request key.
pub(in crate::runner) type Conversions = Mutex<HashMap<String, Entry>>;

pub(in crate::runner) struct Entry {
    job: Arc<Job>,
    /// The conversion ends when this is dropped.
    keep: Option<watch::Sender<()>>,
}

pub struct Job {
    digest: String,
    /// The messages copied and to copy. OpenCode converts a chat in one step, so the count
    /// then stands still at the last one.
    progress: Mutex<Option<(u64, u64)>>,
    asked: Mutex<Instant>,
    ended: watch::Sender<Option<Reply>>,
}

impl Job {
    pub(super) fn new(digest: &str) -> Arc<Self> {
        Arc::new(Self {
            digest: digest.to_owned(),
            progress: Mutex::new(None),
            asked: Mutex::new(Instant::now()),
            ended: watch::channel(None).0,
        })
    }

    /// `total` messages will be copied, and none is yet.
    pub(super) fn copying(&self, total: u64) {
        *self.progress.lock().unwrap() = Some((0, total));
    }

    pub(super) fn copied_one(&self) {
        if let Some((done, _)) = self.progress.lock().unwrap().as_mut() {
            *done += 1;
        }
    }

    pub(super) fn answer(&self) -> Value {
        let mut answer = json!({"state": "running", "retry_after_ms": RETRY_AFTER_MS});
        if let Some((done, total)) = *self.progress.lock().unwrap() {
            answer["progress"] = json!({"done": done, "total": total});
        }
        answer
    }

    fn touch(&self) {
        *self.asked.lock().unwrap() = Instant::now();
    }

    async fn unasked(&self) {
        loop {
            let at = *self.asked.lock().unwrap() + UNASKED;
            if Instant::now() >= at {
                return;
            }
            tokio::time::sleep_until(at).await;
        }
    }

    /// How the conversion ended, by when nothing of it runs any more; `None` when it still
    /// does after `within`.
    async fn end(&self, within: Duration) -> Option<Reply> {
        let mut ended = self.ended.subscribe();
        let waited = tokio::time::timeout(within, ended.wait_for(Option::is_some)).await;
        let reply = waited.ok()?.ok()?;
        reply.clone()
    }
}

/// Start `work` for the request `digest` under its key. The work ends early when its
/// [`Stop`] does.
pub(super) fn start<F: Future<Output = Reply> + Send + 'static>(
    runner: &Runner,
    key: &str,
    digest: &str,
    work: impl FnOnce(Arc<Job>, Stop) -> F,
) {
    let job = Job::new(digest);
    let (keep, stop) = Stop::new();
    let mut work = tokio::spawn(work(job.clone(), stop));
    runner.import_running.lock().unwrap().insert(
        key.to_owned(),
        Entry {
            job: job.clone(),
            keep: Some(keep),
        },
    );
    let (runner, key) = (runner.self_ref.clone(), key.to_owned());
    tokio::spawn(async move {
        let done = tokio::select! {
            done = &mut work => done,
            () = job.unasked() => {
                tracing::info!(target: "import", "a conversion is stopped: nobody asks about it any more");
                if let Some(runner) = runner.upgrade() {
                    stop_running(&runner, &key, &job);
                }
                work.await
            }
        };
        let reply = done.unwrap_or_else(|error| Err(internal(error)));
        let failed = reply.is_err();
        job.ended.send_replace(Some(reply));
        let stopping = |runner: &Runner| {
            let running = runner.import_running.lock().unwrap();
            running
                .get(&key)
                .is_none_or(|entry| !Arc::ptr_eq(&entry.job, &job) || entry.keep.is_none())
        };
        // A finished preparation is in the store, but most refusals aren't kept there: the
        // next call gets this one from here.
        if failed && !runner.upgrade().is_none_or(|runner| stopping(&runner)) {
            job.unasked().await;
        }
        if let Some(runner) = runner.upgrade() {
            forget(&runner, &key, &job);
        }
    });
}

fn stop_running(runner: &Runner, key: &str, job: &Arc<Job>) {
    if let Some(entry) = runner.import_running.lock().unwrap().get_mut(key) {
        if Arc::ptr_eq(&entry.job, job) {
            entry.keep = None;
        }
    }
}

fn forget(runner: &Runner, key: &str, job: &Arc<Job>) {
    let mut running = runner.import_running.lock().unwrap();
    if running
        .get(key)
        .is_some_and(|entry| Arc::ptr_eq(&entry.job, job))
    {
        running.remove(key);
    }
}

/// The answer to a call whose conversion was started before; `None` when there is none, and
/// the call has to start it.
pub(super) async fn ask(runner: &Runner, key: &str, digest: &str) -> Option<Reply> {
    let (job, stopping) = {
        let running = runner.import_running.lock().unwrap();
        let entry = running.get(key)?;
        (entry.job.clone(), entry.keep.is_none())
    };
    if job.digest != digest {
        // The store refuses the key while its conversion runs. One that ended is over.
        return None;
    }
    job.touch();
    let ended = job.end(ANSWER_WITHIN).await;
    job.touch();
    let Some(reply) = ended else {
        return Some(Ok(job.answer()));
    };
    forget(runner, key, &job);
    // This call came after the conversion was given up, so it starts a new one.
    (!stopping).then_some(reply)
}

/// Stop the conversion of the request `key`, if one runs, and wait until nothing is left of
/// it.
pub(super) async fn discard(runner: &Runner, key: &str) {
    let job = {
        let mut running = runner.import_running.lock().unwrap();
        let Some(entry) = running.get_mut(key) else {
            return;
        };
        entry.keep = None;
        entry.job.clone()
    };
    job.end(Duration::MAX).await;
    forget(runner, key, &job);
}

impl Runner {
    /// Stop every conversion, for a module that is about to end. Nothing waits here: a
    /// program that doesn't end in time ends with the module, and the next start deletes
    /// what is left.
    pub fn stop_import_conversions(&self) {
        let mut running = self.import_running.lock().unwrap();
        running.values_mut().for_each(|entry| entry.keep = None);
    }
}

/// What the work answers when it was stopped.
pub(super) fn stopped() -> Reply {
    Err(cancelled())
}
