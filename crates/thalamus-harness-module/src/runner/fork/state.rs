//! What the module keeps in memory for fork answers: each head's newest served request,
//! and each question a fork is asking now.
//!
//! A head's served request is kept in memory only, newest per session, since writing it
//! to the store would cost a write on every head step. A fork copies it into its own
//! stored record when it is prepared, so a prepared fork survives a restart; a head with
//! no step since the module started has no served request, and prepare refuses it
//! `fork_base_unavailable` until its next step. So does a head whose newest request went
//! out without asking the module ([`Forks::sent_unanswered`]): the module holds only
//! requests it answered, and an older one is never a fork's base.
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// A head's served model request, as the plugin reported it: what a fork rebuilds it from
/// and checks it against.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Served {
    /// The module's answer to the request's step (`/oc2/surface` with `step: true`).
    pub surface: Value,
    /// The plugin's SHA-256 over the request it handed OpenCode
    /// (`servedDigest` in opencode2-plugin/thalamus/fork.ts).
    pub digest: String,
    /// Each part's own SHA-256 (`servedParts`), so a rebuild that doesn't match can say
    /// which part differs.
    #[serde(default)]
    pub parts: Value,
    /// The newest stored message the request carried.
    pub newest: Option<String>,
    /// The compaction marker the request was built from.
    pub marker: Option<String>,
    /// The model the request went to, as OpenCode names it: `{providerID, id, variant?}`.
    pub model: Value,
}

/// One question a fork is asking now: one attempt of one ask.
pub(crate) struct Flight {
    pub fork_id: String,
    pub ask_id: String,
    pub attempt: u64,
    /// The attempt's own run identity, under which its spend is recorded.
    pub run_id: String,
    /// The head's runner reference.
    pub session_ref: String,
    /// The fork's child session on the OpenCode 2 server.
    pub child: String,
    /// What the fork's model request is built from (`ForkStep` in opencode2-plugin/thalamus/wire.ts).
    pub step: Value,
    /// The head's account the fork must be served on, when the head's was routed.
    pub account: Option<super::FrozenAccount>,
    /// The head's system text and tools, which the child's sessions offer.
    pub tools: Value,
    /// How many model requests the attempt asked to make.
    steps: AtomicU64,
    /// Why the attempt's model request was refused, if it was.
    refusal: Mutex<Option<crate::runner::Refusal>>,
    /// The account routing admitted for the attempt.
    admission: Mutex<Option<crate::routing::ForkAdmitted>>,
}

impl Flight {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        fork_id: String,
        ask_id: String,
        attempt: u64,
        run_id: String,
        session_ref: String,
        child: String,
        step: Value,
        account: Option<super::FrozenAccount>,
        tools: Value,
    ) -> Self {
        Self {
            fork_id,
            ask_id,
            attempt,
            run_id,
            session_ref,
            child,
            step,
            account,
            tools,
            steps: AtomicU64::new(0),
            refusal: Mutex::new(None),
            admission: Mutex::new(None),
        }
    }

    /// Count a model request the attempt asks to make, answering how many it asked for
    /// with this one. An ask makes one model request; OpenCode asks for another only to
    /// carry on after a tool call, which a fork never runs.
    pub(crate) fn step(&self) -> u64 {
        self.steps.fetch_add(1, Ordering::SeqCst) + 1
    }

    /// How many model requests the attempt asked to make.
    pub(crate) fn steps(&self) -> u64 {
        self.steps.load(Ordering::SeqCst)
    }

    /// Record why the attempt's model request was refused. Only a refusal of its first
    /// request counts: a later request is OpenCode carrying on after a tool call, whose
    /// refusal the reply's own tool call already explains. The first refusal is kept.
    pub(crate) fn refuse(&self, refusal: crate::runner::Refusal) {
        if self.steps() <= 1 {
            self.refusal
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .get_or_insert(refusal);
        }
    }

    pub(crate) fn refusal(&self) -> Option<crate::runner::Refusal> {
        self.refusal
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    pub(crate) fn admit(&self, admitted: crate::routing::ForkAdmitted) {
        *self.admission.lock().unwrap_or_else(|p| p.into_inner()) = Some(admitted);
    }

    /// The admission the attempt holds, taken out so it is released once.
    pub(crate) fn take_admission(&self) -> Option<crate::routing::ForkAdmitted> {
        self.admission
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
    }

    /// The account the auth plugin is told for the attempt's model request, in the
    /// routing relay's shape, or null when routing admitted none.
    pub(crate) fn choice(&self) -> Value {
        match &*self.admission.lock().unwrap_or_else(|p| p.into_inner()) {
            Some(admitted) => json!({
                "account_id": admitted.account.account_id,
                "credential_id": admitted.account.credential_id,
            }),
            None => Value::Null,
        }
    }
}

/// The module's fork state for one OpenCode 2 server.
#[derive(Default)]
pub(crate) struct Forks {
    /// The number the next head step answer is given (`serve_id`).
    next_serve: AtomicU64,
    /// Per head OpenCode session: its newest step answer and its number, until the
    /// plugin reports the request it served from it.
    answered: Mutex<HashMap<String, (u64, Arc<Value>)>>,
    /// Per head OpenCode session: its newest served request.
    served: Mutex<HashMap<String, Arc<Served>>>,
    /// Per fork: the question it is asking now. A fork asks one at a time.
    busy: Mutex<HashMap<String, Option<Arc<Flight>>>>,
    /// Per child OpenCode session: the question its fork is asking now.
    children: Mutex<HashMap<String, Arc<Flight>>>,
    /// Per fork: its child session's failed deletes ([`Forks::delete_failed`]).
    delete_retries: Mutex<HashMap<String, DeleteRetry>>,
    /// The forks' clock as an in-process test set it, in Unix milliseconds; 0 when unset.
    #[cfg(test)]
    test_now_ms: AtomicU64,
    /// For an in-process test: the reason every child delete fails with, while set, and
    /// how many deletes were tried.
    #[cfg(test)]
    test_delete_failure: Mutex<Option<String>>,
    #[cfg(test)]
    test_delete_attempts: AtomicU64,
}

/// A fork child session the server didn't delete: when it may be tried again, the wait
/// before that, how many attempts failed, and the reason the last one gave.
struct DeleteRetry {
    next_at_ms: u64,
    wait_ms: u64,
    failures: u32,
    reason: String,
}

/// The wait after a child's first failed delete. Each later failure doubles it, up to
/// [`DELETE_RETRY_MAX_MS`].
const DELETE_RETRY_FIRST_MS: u64 = 2_000;
const DELETE_RETRY_MAX_MS: u64 = 300_000;

impl Forks {
    /// Number the step answer `surface` for head session `native` and keep it, until the
    /// plugin reports what it served from it.
    pub(crate) fn answered(&self, native: &str, surface: &mut Value) {
        let serve = self.next_serve.fetch_add(1, Ordering::SeqCst) + 1;
        surface["serve_id"] = json!(serve);
        let mut kept = surface.clone();
        if let Some(object) = kept.as_object_mut() {
            // Neither is part of what the request rendered from: `install` is answered by
            // the head's own confirmation, and the number only pairs the report.
            object.remove("serve_id");
            object.remove("install");
        }
        self.answered
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(native.to_owned(), (serve, Arc::new(kept)));
    }

    /// The plugin reported `served` for head session `native`: it becomes the session's
    /// served request when it names the session's newest step answer. A report for an
    /// older answer, or one that doesn't parse, changes nothing.
    pub(crate) fn served(&self, native: &str, served: &Value) {
        let (Some(serve), Some(digest)) = (served["serve_id"].as_u64(), served["digest"].as_str())
        else {
            return;
        };
        if digest.len() != 64 || !digest.bytes().all(|b| b.is_ascii_hexdigit()) {
            return;
        }
        let surface = {
            let answered = self.answered.lock().unwrap_or_else(|p| p.into_inner());
            match answered.get(native) {
                Some((number, surface)) if *number == serve => surface.clone(),
                _ => return,
            }
        };
        let text = |value: &Value| value.as_str().filter(|s| !s.is_empty()).map(str::to_owned);
        let served = Served {
            surface: (*surface).clone(),
            digest: digest.to_owned(),
            parts: served["parts"].clone(),
            newest: text(&served["newest"]),
            marker: text(&served["marker"]),
            model: served["model"].clone(),
        };
        self.served
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(native.to_owned(), Arc::new(served));
    }

    /// Head session `native`'s newest served request.
    pub(crate) fn served_request(&self, native: &str) -> Option<Arc<Served>> {
        self.served
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(native)
            .cloned()
    }

    /// Head session `native` sent a model request the module didn't answer: the plugin
    /// built it from the request it kept. The request the module last answered is then
    /// no longer the head's newest, and a fork must never be based on an older request
    /// than the head's newest, so the head has no served request until the module
    /// answers one again. The kept step answer goes too: a report for it that arrives
    /// late, after this one, must not bring the older request back.
    pub(crate) fn sent_unanswered(&self, native: &str) {
        self.served
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(native);
        self.answered
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(native);
    }

    /// Mark fork `fork_id` busy, unless it already is. The returned claim keeps it busy
    /// until it is dropped.
    pub(crate) fn claim(self: &Arc<Self>, fork_id: &str) -> Option<Claim> {
        let mut busy = self.busy.lock().unwrap_or_else(|p| p.into_inner());
        if busy.contains_key(fork_id) {
            return None;
        }
        busy.insert(fork_id.to_owned(), None);
        Some(Claim {
            forks: self.clone(),
            fork_id: fork_id.to_owned(),
            child: None,
        })
    }

    /// Whether fork `fork_id` is asking a question now.
    pub(crate) fn busy(&self, fork_id: &str) -> bool {
        self.busy
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains_key(fork_id)
    }

    /// The question the fork served by child session `child` is asking now.
    pub(crate) fn flight(&self, child: &str) -> Option<Arc<Flight>> {
        self.children
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(child)
            .cloned()
    }

    /// The forks' clock, in Unix milliseconds: the wall clock, or the time a test set
    /// ([`test_clock_ms`]).
    pub(crate) fn now_ms(&self) -> u64 {
        #[cfg(test)]
        {
            let set = self.test_now_ms.load(Ordering::SeqCst);
            if set != 0 {
                return set;
            }
        }
        test_clock_ms().unwrap_or_else(|| crate::now().0)
    }

    /// Whether fork `fork_id`'s child session may be tried for deletion at `now`: it never
    /// failed, or its wait since the last failure is over.
    pub(crate) fn delete_due(&self, fork_id: &str, now: u64) -> bool {
        self.delete_retries
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(fork_id)
            .is_none_or(|retry| now >= retry.next_at_ms)
    }

    /// Fork `fork_id`'s child session failed to delete at `now`, for `reason`. The next
    /// attempt waits twice as long as the last one did, two seconds at first and never
    /// more than five minutes. Answers whether to log it: on the first failure, and when
    /// the reason changes.
    pub(crate) fn delete_failed(&self, fork_id: &str, now: u64, reason: &str) -> bool {
        let mut retries = self
            .delete_retries
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        match retries.get_mut(fork_id) {
            None => {
                retries.insert(
                    fork_id.to_owned(),
                    DeleteRetry {
                        next_at_ms: now.saturating_add(DELETE_RETRY_FIRST_MS),
                        wait_ms: DELETE_RETRY_FIRST_MS,
                        failures: 1,
                        reason: reason.to_owned(),
                    },
                );
                true
            }
            Some(retry) => {
                retry.wait_ms = retry.wait_ms.saturating_mul(2).min(DELETE_RETRY_MAX_MS);
                retry.next_at_ms = now.saturating_add(retry.wait_ms);
                retry.failures += 1;
                let changed = retry.reason != reason;
                if changed {
                    reason.clone_into(&mut retry.reason);
                }
                changed
            }
        }
    }

    /// Fork `fork_id`'s child session is gone: forget its failed deletes. Answers how many
    /// attempts failed before, if any did.
    pub(crate) fn delete_done(&self, fork_id: &str) -> Option<u32> {
        self.delete_retries
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(fork_id)
            .map(|retry| retry.failures)
    }

    /// For an in-process test: make every child delete fail with `reason`, or stop that.
    #[cfg(test)]
    pub(crate) fn set_test_delete_failure(&self, reason: Option<&str>) {
        *self
            .test_delete_failure
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = reason.map(str::to_owned);
    }

    /// For an in-process test: count a child delete, and answer the reason it fails with,
    /// if the test made deletes fail.
    #[cfg(test)]
    pub(crate) fn test_delete_attempt(&self) -> Option<String> {
        self.test_delete_attempts.fetch_add(1, Ordering::SeqCst);
        self.test_delete_failure
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// For an in-process test: how many child deletes were tried.
    #[cfg(test)]
    pub(crate) fn test_delete_attempts(&self) -> u64 {
        self.test_delete_attempts.load(Ordering::SeqCst)
    }

    /// Stop the forks' clock at `ms` (Unix milliseconds), for an in-process test that
    /// moves a fork past its lifetime without waiting it out.
    #[cfg(test)]
    pub(crate) fn set_test_now_ms(&self, ms: u64) {
        self.test_now_ms.store(ms, Ordering::SeqCst);
    }
}

/// The environment variable naming the file a test build reads the forks' clock from.
/// The file holds the time in Unix milliseconds, and the clock stands still until the
/// test writes a later one, so a conformance case can put a fork exactly at the edge of
/// its idle lifetime without waiting it out. The module runs as its own process there,
/// so the case writes the file and the module reads it on every fork operation.
#[cfg(feature = "test-support")]
pub(crate) const TEST_CLOCK_FILE: &str = "THALAMUS_TEST_FORK_CLOCK_FILE";

/// The time a test set for the forks' clock ([`TEST_CLOCK_FILE`]); `None` outside test
/// builds, and while the file is missing or holds no number.
fn test_clock_ms() -> Option<u64> {
    #[cfg(feature = "test-support")]
    {
        if let Some(path) = std::env::var_os(TEST_CLOCK_FILE) {
            return std::fs::read_to_string(path)
                .ok()
                .and_then(|text| text.trim().parse().ok());
        }
    }
    None
}

/// A fork marked busy ([`Forks::claim`]). Dropping it frees the fork.
pub(crate) struct Claim {
    forks: Arc<Forks>,
    fork_id: String,
    child: Option<String>,
}

impl Claim {
    /// The claimed fork's question is `flight`: the plugin's calls for its child session
    /// are answered for it from now on.
    pub(crate) fn fly(&mut self, flight: Arc<Flight>) {
        self.forks
            .children
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(flight.child.clone(), flight.clone());
        self.forks
            .busy
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(self.fork_id.clone(), Some(flight.clone()));
        self.child = Some(flight.child.clone());
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        if let Some(child) = &self.child {
            self.forks
                .children
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(child);
        }
        self.forks
            .busy
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&self.fork_id);
    }
}
