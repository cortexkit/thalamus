//! Record each provider request's durable outcome after its body finishes, even
//! though the lineage actor is released as soon as provider headers arrive.

use std::{
    collections::HashSet,
    sync::{Arc, Mutex, OnceLock},
};

use thalamus_core::{
    mid::cc_step_state::{
        CompletionOutcome, Error, HeldActor, LineageActor, Refusal, Scope, SourceMessage,
        StepLedger,
    },
    transform::{
        CompletionHandle, CompletionObserver, CompletionUncleanReason, DispatchHandle,
        DispatchObserver,
    },
    TransformResult,
};

use super::{request_id, LaneInner};

static BOOT_ID: OnceLock<String> = OnceLock::new();
static LIVE: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
static TERMINAL_WAKE: OnceLock<tokio::sync::Notify> = OnceLock::new();

pub(in crate::cc_step_lane) async fn settle(
    actor: &LineageActor<'_>,
    deadline: tokio::time::Instant,
) -> Result<(), String> {
    loop {
        let wake = TERMINAL_WAKE
            .get_or_init(tokio::sync::Notify::new)
            .notified();
        tokio::pin!(wake);
        wake.as_mut().enable();
        let live = live_request_ids();
        if !actor
            .completions()
            .map_err(|e| e.to_string())?
            .iter()
            .any(|row| live.contains(&row.request_id))
        {
            return Ok(());
        }
        tokio::select! {_=&mut wake=>{},_=tokio::time::sleep_until(deadline)=>return Err("native_cut_response_inflight".into())}
    }
}

#[cfg(test)]
static TERMINALS: OnceLock<
    Mutex<std::collections::HashMap<String, tokio::sync::watch::Receiver<bool>>>,
> = OnceLock::new();

#[cfg(test)]
fn terminal_signal(request: &str) -> tokio::sync::watch::Sender<bool> {
    let (sender, receiver) = tokio::sync::watch::channel(false);
    TERMINALS
        .get_or_init(Mutex::default)
        .lock()
        .unwrap()
        .insert(request.to_string(), receiver);
    sender
}

#[cfg(test)]
pub(in crate::cc_step_lane) async fn wait_for_terminal(request: &str) {
    let mut receiver = TERMINALS.get().unwrap().lock().unwrap()[request].clone();
    tokio::time::timeout(
        std::time::Duration::from_secs(30),
        receiver.wait_for(|done| *done),
    )
    .await
    .expect("completion writer returned")
    .expect("completion signal remains available");
}

pub(in crate::cc_step_lane) fn boot_id() -> &'static str {
    BOOT_ID.get_or_init(|| {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        format!("completion-boot-{}-{nanos}", std::process::id())
    })
}

fn live() -> &'static Mutex<HashSet<String>> {
    LIVE.get_or_init(Mutex::default)
}

/// List the request ids whose completion writers have not returned yet. Request ids
/// are process-unique, so independent conversation lineages can share the set.
pub(in crate::cc_step_lane) fn live_request_ids() -> HashSet<String> {
    live()
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .clone()
}

pub(in crate::cc_step_lane) fn reconcile_before_admission(
    actor: &LineageActor<'_>,
) -> Result<(), Error> {
    actor.reconcile_completions(boot_id(), &live_request_ids())?;
    Ok(())
}

pub(super) fn open(
    lane: &LaneInner,
    held: &HeldActor,
    carried: &[SourceMessage],
    side: bool,
) -> Result<Sink, Error> {
    let ordinal = carried
        .last()
        .ok_or(Error::Refused(Refusal::UnknownSource))?
        .ordinal;
    let request = request_id(boot_id());
    if side {
        held.actor()
            .open_side_completion(&request, boot_id(), ordinal)?;
    } else {
        held.actor().open_completion(&request, boot_id(), ordinal)?;
    }
    live()
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .insert(request.clone());
    Ok(Sink {
        ledger: Arc::clone(&lane.ledger),
        scope: held.scope().clone(),
        #[cfg(test)]
        terminal: terminal_signal(&request),
        request,
        saw_headers: false,
        status: None,
        stats: Arc::clone(&lane.step_stats),
        finished: false,
    })
}

pub(super) struct Sink {
    ledger: Arc<StepLedger>,
    scope: Scope,
    request: String,
    saw_headers: bool,
    status: Option<u16>,
    stats: Arc<super::super::StepStats>,
    finished: bool,
    #[cfg(test)]
    terminal: tokio::sync::watch::Sender<bool>,
}

impl Sink {
    fn queue_terminal(
        &mut self,
        clean_eof: bool,
        write: impl FnOnce(CompletionOutcome) -> Result<bool, Error> + Send + 'static,
    ) -> bool {
        if self.finished {
            return false;
        }
        self.finished = true;
        let outcome = if clean_eof && self.status == Some(200) {
            CompletionOutcome::Clean
        } else {
            CompletionOutcome::Unclean {
                failed_before_headers: !self.saw_headers,
            }
        };
        let terminal = TerminalWrite {
            request: self.request.clone(),
            #[cfg(test)]
            terminal: self.terminal.clone(),
        };
        let task = move || terminal.run(outcome, write);
        // Response polling and drop must not wait for SQLite's connection or lease.
        // The queued writer keeps its request live until the transaction returns.
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn_blocking(task);
        } else {
            // A plain-thread drop has no runtime to own a background write. Finish
            // inline so the durable outcome and live-set removal are not abandoned.
            task();
        }
        true
    }
}

struct TerminalWrite {
    request: String,
    #[cfg(test)]
    terminal: tokio::sync::watch::Sender<bool>,
}

impl TerminalWrite {
    fn run(
        self,
        outcome: CompletionOutcome,
        write: impl FnOnce(CompletionOutcome) -> Result<bool, Error>,
    ) {
        let result = write(outcome);
        // Reconciliation must still see this writer as live while its transaction
        // commits or fails. Once it returns, an abandoned opened row can be recovered.
        live()
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(&self.request);
        TERMINAL_WAKE
            .get_or_init(tokio::sync::Notify::new)
            .notify_waiters();
        match result {
            Ok(true) => {}
            Ok(false) => {
                tracing::warn!(request_id = %self.request, "completion row was already terminal or reconciled")
            }
            Err(error) => {
                tracing::warn!(request_id = %self.request, %error, "completion terminal write failed")
            }
        }
        #[cfg(test)]
        let _ = self.terminal.send(true);
    }
}

impl CompletionObserver for Sink {
    fn after_headers(&mut self, status: u16, _headers: &[(String, String)]) {
        self.saw_headers = true;
        self.status = Some(status);
    }

    fn finish(&mut self, clean_eof: bool) {
        let outcome =
            thalamus_core::proxy::completion_without_body(clean_eof, self.status, self.saw_headers);
        self.finish_with(outcome);
    }

    fn finish_with(&mut self, outcome: Result<(), CompletionUncleanReason>) {
        self.finish_with_measurement(outcome, None);
    }

    fn finish_with_measurement(
        &mut self,
        outcome: Result<(), CompletionUncleanReason>,
        measurement: Option<thalamus_core::usage_store::RequestSizeMeasurement>,
    ) {
        let ledger = Arc::clone(&self.ledger);
        let scope = self.scope.clone();
        let request = self.request.clone();
        if self.queue_terminal(outcome.is_ok(), move |outcome| {
            ledger.finish_completion_with_measurement(&scope, &request, outcome, measurement)
        }) {
            self.stats.record(&self.scope.lineage_id(), outcome);
        }
    }
}

impl Drop for Sink {
    fn drop(&mut self) {
        self.finish(false);
    }
}

/// Carry the completion-row writer with the result's existing dispatch observer,
/// even when request timing/sequence metadata is absent. The pipeline detaches it
/// before sending; only the dispatch observer keeps the lineage actor until headers.
pub(super) fn attach(mut result: TransformResult, sink: Sink) -> TransformResult {
    result.dispatch_observer = Some(DispatchHandle(Box::new(Dispatch {
        inner: result.dispatch_observer.take(),
        sink: Some(sink),
    })));
    result
}

struct Dispatch {
    inner: Option<DispatchHandle>,
    sink: Option<Sink>,
}

impl DispatchObserver for Dispatch {
    fn before_dispatch(&self, final_body: &[u8]) -> Result<(), String> {
        match &self.inner {
            Some(inner) => inner.0.before_dispatch(final_body),
            None => Ok(()),
        }
    }

    fn after_headers(&self, status: u16) {
        if let Some(inner) = &self.inner {
            inner.0.after_headers(status);
        }
    }

    fn records_usage(&self) -> bool {
        self.inner
            .as_ref()
            .is_none_or(|inner| inner.0.records_usage())
    }

    fn error_body_observer(
        &self,
    ) -> Option<std::sync::Arc<dyn thalamus_core::transform::ErrorBodyObserver>> {
        self.inner
            .as_ref()
            .and_then(|inner| inner.0.error_body_observer())
    }

    fn take_completion(&mut self) -> Option<CompletionHandle> {
        self.sink
            .take()
            .map(|sink| CompletionHandle(Box::new(sink)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn completion_sink_stays_live_until_terminal_transaction_returns() {
        let dir = thalamus_core::test_scratch_dir("completion-live-writer");
        std::fs::create_dir_all(&dir).unwrap();
        let descriptor = cortexkit_store_types::StorageDescriptor {
            module_id: "thalamus".into(),
            storage_namespace: "thalamus".into(),
            isolation: cortexkit_store_types::Isolation::Module,
            backend: cortexkit_store_types::StorageBackend::Sqlite {
                path: dir.join("store.db").to_string_lossy().into_owned(),
            },
        };
        let ledger = Arc::new(StepLedger::open(&descriptor).unwrap());
        let scope = ledger.current_scope("/w/p", "completion-live").unwrap();
        let held = ledger.hold(scope.clone()).await.unwrap();
        let request = request_id(boot_id());
        held.actor()
            .open_completion(&request, boot_id(), 4)
            .unwrap();
        live().lock().unwrap().insert(request.clone());
        let mut sink = Sink {
            ledger: Arc::clone(&ledger),
            scope: scope.clone(),
            request: request.clone(),
            saw_headers: true,
            status: Some(200),
            stats: Arc::new(super::super::super::StepStats::default()),
            finished: false,
            terminal: terminal_signal(&request),
        };
        drop(held);
        let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(0);
        let (release_tx, release_rx) = std::sync::mpsc::sync_channel(0);
        let writer_ledger = Arc::clone(&ledger);
        let writer_scope = scope.clone();
        let writer_request = request.clone();
        assert!(sink.queue_terminal(true, move |outcome| {
            entered_tx.send(()).unwrap();
            release_rx.recv_timeout(Duration::from_secs(30)).unwrap();
            writer_ledger.finish_completion(&writer_scope, &writer_request, outcome)
        }));
        let scheduled_twice = sink.queue_terminal(false, |_| Ok(true));
        entered_rx.recv_timeout(Duration::from_secs(30)).unwrap();
        let held = ledger.hold(scope).await.unwrap();
        let live = live_request_ids();
        let still_live = live.contains(&request);
        reconcile_before_admission(&held.actor()).unwrap();
        let reconciled = held
            .actor()
            .reconcile_completions(boot_id(), &live)
            .unwrap();
        let during_write = held.actor().completions().unwrap();
        release_tx.send(()).unwrap();
        wait_for_terminal(&request).await;
        assert!(!scheduled_twice, "duplicate terminal transaction");
        assert!(still_live, "terminal transaction has not returned yet");
        assert!(reconciled.is_empty());
        assert_eq!(
            during_write[0].state,
            thalamus_core::mid::cc_step_state::CompletionState::Opened
        );
        assert!(!during_write[0].reconciled);
        assert!(!live_request_ids().contains(&request));
        assert_eq!(
            held.actor().completions().unwrap()[0].state,
            thalamus_core::mid::cc_step_state::CompletionState::Clean
        );
        assert_eq!(
            held.actor().service().unwrap().served_through_ordinal,
            Some(4)
        );
    }
}
