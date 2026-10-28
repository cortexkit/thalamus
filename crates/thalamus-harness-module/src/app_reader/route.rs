use super::{admit, AppReader, RouteBinding, DISPLAY_WATCH};
use async_trait::async_trait;
use serde_json::Value;
use std::sync::Arc;
use subc_protocol::{Flags, Frame, FrameType, Priority};
use thalamus_app_reader::{
    claim::NewestPageFit,
    display::{DisplayProjection, DisplayReadError, DisplayReadReply, DisplayReadRequest},
    display_watch::{self, DisplayWatchHost, DisplayWatchStopped},
    source::{ReadError, TranscriptSource},
    transcript_watch::{self, TranscriptWatchEnd, TranscriptWatchHost},
    watches::WatchSlot,
};
use tokio::sync::{mpsc, watch};

pub(super) async fn serve_read(
    app: Arc<AppReader>,
    method: String,
    params: Value,
    request: Frame,
    tx: mpsc::Sender<Frame>,
) {
    let session = params["session"].as_str().unwrap_or_default().to_string();
    let correlation = format!(
        "{}:{}:{}",
        request.header.channel, request.header.epoch, request.header.corr
    );
    super::observe::request(&method, &session, correlation, async {
        let work = async {
            let result = super::observe::step("reader", app.read(&method, params)).await;
            let response = super::observe::synchronous("reply_encode", || match result {
                Ok(value) => frame(
                    &request,
                    FrameType::Response,
                    serde_json::to_vec(&serde_json::json!({"result": value}))
                        .expect("a JSON value serializes"),
                ),
                Err(error) => {
                    super::observe::outcome(error.code);
                    read_error(&request, &error)
                }
            });
            match response {
                Ok(response) => {
                    // This is the handoff to the shared writer queue, not an assertion
                    // that the device has received the bytes. The writer has its own timeout.
                    if super::observe::step("reply_write_queue", crate::wire::send(&tx, response))
                        .await
                        .is_err()
                    {
                        super::observe::outcome("reply_write_failed");
                    }
                }
                Err(_) => super::observe::outcome("reply_encode_failed"),
            }
        };
        if super::observe::deadline(&method, work).await.is_err() {
            super::observe::outcome("deadline");
            let refusal = ReadError::new(
                "provider_unavailable",
                "reader request exceeded its 45 second deadline; retry this read",
            )
            .with_detail(serde_json::json!({"retryable":true}));
            if let Ok(response) = read_error(&request, &refusal) {
                // Do not start another wait after exhausting the overall budget.
                // A blocked or disconnected writer cannot accept a refusal either.
                if super::observe::synchronous("deadline_reply_queue", || tx.try_send(response))
                    .is_err()
                {
                    super::observe::outcome("deadline_reply_not_queued");
                }
            }
        }
    })
    .await;
}

pub(super) fn frame(request: &Frame, ty: FrameType, body: Vec<u8>) -> Result<Frame, crate::Error> {
    Ok(Frame::build_with_version(
        request.header.ver,
        ty,
        Flags::new(false, Priority::Passive, false),
        request.header.channel,
        request.header.epoch,
        request.header.corr,
        body,
    )?)
}

pub(super) fn error(request: &Frame, code: &str, message: &str) -> Result<Frame, crate::Error> {
    frame(
        request,
        FrameType::Error,
        serde_json::to_vec(&serde_json::json!({"code": code, "message": message}))?,
    )
}

pub(super) fn read_error(request: &Frame, error: &ReadError) -> Result<Frame, crate::Error> {
    detailed_error(request, error.code, &error.message, error.detail.as_ref())
}

fn detailed_error(
    request: &Frame,
    code: &str,
    message: &str,
    detail: Option<&Value>,
) -> Result<Frame, crate::Error> {
    let mut body = serde_json::json!({"code": code, "message": message});
    if let Some(detail) = detail {
        body["detail"] = detail.clone();
    }
    frame(request, FrameType::Error, serde_json::to_vec(&body)?)
}

struct Watch {
    app: Arc<AppReader>,
    binding: Option<RouteBinding>,
    params: Value,
    request: Frame,
    tx: mpsc::Sender<Frame>,
    ended: watch::Receiver<bool>,
    cancelled: watch::Receiver<bool>,
    source: Option<Arc<dyn TranscriptSource>>,
    quiet: watch::Sender<u64>,
}

async fn signalled(mut receiver: watch::Receiver<bool>) {
    loop {
        if *receiver.borrow_and_update() {
            return;
        }
        if receiver.changed().await.is_err() {
            return;
        }
    }
}

async fn source_lost(receiver: Option<watch::Receiver<bool>>) {
    let Some(mut receiver) = receiver else {
        return std::future::pending().await;
    };
    loop {
        let live = *receiver.borrow_and_update();
        if !live || receiver.changed().await.is_err() {
            return;
        }
    }
}

impl Watch {
    /// A transcript watch notice with the session's queued and unsent sends on it, as
    /// every page reply carries them. A notice the list would push past the notice
    /// bound goes out without it; the next page read carries the list.
    async fn with_queued(&self, body: Vec<u8>) -> Vec<u8> {
        let Some(session) = self.params["session"].as_str() else {
            return body;
        };
        let Ok(mut notice) = serde_json::from_slice::<Value>(&body) else {
            return body;
        };
        if !notice.is_object() {
            return body;
        }
        self.app.sends.attach_queued(&mut notice, session).await;
        match serde_json::to_vec(&notice) {
            Ok(enriched) if enriched.len() <= transcript_watch::NOTICE_BOUND => enriched,
            _ => body,
        }
    }

    async fn stop(&self) {
        tokio::select! {
            _ = signalled(self.ended.clone()) => {},
            _ = signalled(self.cancelled.clone()) => {},
        }
    }

    async fn emit_body(&self, body: Vec<u8>) -> Result<(), ()> {
        if body.len() > transcript_watch::NOTICE_BOUND {
            return Err(());
        }
        let data = frame(&self.request, FrameType::StreamData, body).map_err(|_| ())?;
        tokio::select! {
            biased;
            _ = self.stop() => Err(()),
            result = crate::wire::send(&self.tx, data) => result.map_err(|_| ()),
        }
    }
}

/// Put each late send outcome for `session` on its transcript watch, as its own
/// notice beside the claim replies: a worker steer that expired before a run took
/// it is the app's only word that the message was never delivered. Never returns;
/// the watch's own end stops it.
async fn forward_late(
    host: &Watch,
    mut outcomes: tokio::sync::broadcast::Receiver<super::send::LateOutcome>,
    mut queue: Option<tokio::sync::broadcast::Receiver<String>>,
    session: &str,
) -> std::convert::Infallible {
    use tokio::sync::broadcast::error::RecvError;
    loop {
        let changed = async {
            match queue.as_mut() {
                Some(queue) => queue.recv().await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            outcome = outcomes.recv() => match outcome {
                Ok(outcome) if outcome.session == session => {
                    let body = serde_json::to_vec(&outcome.notice).expect("a JSON value serializes");
                    if host.emit_body(body).await.is_err() {
                        return std::future::pending().await;
                    }
                }
                Ok(_) | Err(RecvError::Lagged(_)) => {}
                Err(RecvError::Closed) => return std::future::pending().await,
            },
            // A watch that opted in (`acceptQueuedSends`) is told when only the list
            // changed: a send queued or settled while nothing stored changed. A missed
            // change (`Lagged`) sends the current list too.
            change = changed => match change {
                Ok(changed) if changed != session => {}
                Ok(_) | Err(RecvError::Lagged(_)) => {
                    let list = host.app.sends.queued(session).await;
                    let mut notice = serde_json::json!({});
                    super::send_queue::attach(&mut notice, list);
                    // An emptied list is said as an empty one, so the phone clears it.
                    notice
                        .as_object_mut()
                        .expect("an object")
                        .entry("queuedSends")
                        .or_insert(serde_json::json!([]));
                    let body = serde_json::to_vec(&notice).expect("a JSON value serializes");
                    if host.emit_body(body).await.is_err() {
                        return std::future::pending().await;
                    }
                }
                Err(RecvError::Closed) => queue = None,
            },
        }
    }
}

/// A stop interrupts source reads and stalled writes, not just the loop's idle wait.
#[allow(clippy::too_many_arguments)]
pub(super) async fn serve(
    app: Arc<AppReader>,
    binding: Option<RouteBinding>,
    method: String,
    params: Value,
    request: Frame,
    tx: mpsc::Sender<Frame>,
    slot: WatchSlot,
    cancelled: watch::Receiver<bool>,
) {
    let mut host = Watch {
        app,
        binding,
        params,
        request,
        tx,
        ended: slot.ended(),
        cancelled,
        source: None,
        quiet: watch::channel(0).0,
    };
    let ended = slot.ended();
    let cancelled = host.cancelled.clone();
    // Subscribed before the watch starts, so an outcome settled while the session
    // is still being resolved is not missed.
    let late = host.app.sends.late_outcomes();
    // Only a watch that opted in gets a notice for a list change alone: a phone build
    // that predates it ends a watch on a notice kind it doesn't know.
    let queue_changes = (host.params["acceptQueuedSends"] == Value::Bool(true))
        .then(|| host.app.sends.queue_changes());
    let work = async {
        let selection = if method == DISPLAY_WATCH {
            let request = DisplayReadRequest::parse(&host.params)
                .map_err(|e| (e.code.to_owned(), e.message, None))?;
            let harness = thalamus_app_reader::page::optional_transcript_harness(&host.params)
                .map_err(|e| (e.code.to_owned(), e.message, None))?;
            Some((request.session.to_owned(), harness.map(str::to_string)))
        } else {
            thalamus_app_reader::page::PageRequest::parse(&host.params)
                .ok()
                .map(|request| (request.session_id, request.requested_harness))
        };
        let watched = selection.as_ref().map(|(session, _)| session.clone());
        let source_watch = if let Some((session, harness)) = selection {
            // A watch is logged once, for its opening: the session's resolution, which
            // either starts the watch or ends it at once with the refusal.
            let correlation = format!(
                "{}:{}:{}",
                host.request.header.channel, host.request.header.epoch, host.request.header.corr
            );
            let resolver = host.app.resolver.clone();
            let display = host.app.display.clone();
            super::observe::request(&method, &session, correlation, async {
                let opened = resolver.watch(&session, harness.as_deref(), display).await;
                if let Err(error) = &opened {
                    super::observe::outcome(error.code);
                }
                opened
            })
            .await
            .map_err(|e| (e.code.to_owned(), e.message, e.detail))?
        } else {
            super::SourceWatch::default()
        };
        host.source = source_watch.source;
        let _lease = source_watch.lease;
        let running = async {
            if method == DISPLAY_WATCH {
                return display_watch::run(&host, host.params.clone())
                    .await
                    .map_err(|e| (e.code.to_owned(), e.message, None));
            }
            match transcript_watch::run(&host, &host.params).await {
                TranscriptWatchEnd::Streamed => Ok(()),
                TranscriptWatchEnd::Error { code, message } => Err((code, message, None)),
                TranscriptWatchEnd::Refused(e) => Err((e.code.to_owned(), e.message, e.detail)),
            }
        };
        let forwarding = async {
            match (method == DISPLAY_WATCH, watched) {
                (false, Some(session)) => forward_late(&host, late, queue_changes, &session).await,
                _ => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            _ = source_lost(source_watch.live) => Ok(()),
            result = running => result,
            never = forwarding => match never {},
        }
    };
    // Keep independent receivers: `work` may be borrowing the host mutably during resolution.
    let result = tokio::select! {
        biased;
        _ = signalled(ended) => Ok(()),
        _ = signalled(cancelled) => Ok(()),
        result = work => result,
    };
    let terminal = match result {
        Ok(()) => frame(&host.request, FrameType::StreamEnd, Vec::new()),
        Err((code, message, detail)) => {
            detailed_error(&host.request, &code, &message, detail.as_ref())
        }
    };
    if let Ok(terminal) = terminal {
        let _ = crate::wire::send(&host.tx, terminal).await;
    }
    drop(slot);
}

#[async_trait]
impl TranscriptWatchHost for Watch {
    type Refusal = ReadError;

    async fn read(&self, params: Value) -> Result<Value, ReadError> {
        self.app
            .reader
            .read_for_watch(self.source.as_deref(), params)
            .await
    }

    fn trimmed_newest(
        &self,
        session: &str,
        version: &str,
        newest: &Value,
        fits: &mut (dyn FnMut(&Value) -> bool + Send),
    ) -> Option<NewestPageFit> {
        self.app
            .reader
            .trimmed_newest(session, version, newest, fits)
    }

    fn subscribe_changes(&self, _: &str) -> watch::Receiver<u64> {
        self.source
            .as_ref()
            .map_or_else(|| self.quiet.subscribe(), |source| source.changes())
    }

    fn readmit(&self) -> Result<Value, ReadError> {
        admit(self.binding.as_ref(), super::TRANSCRIPT_PAGE)?;
        Ok(self.params.clone())
    }

    async fn emit(&self, body: Vec<u8>) -> Result<(), ()> {
        let body = self.with_queued(body).await;
        self.emit_body(body).await
    }
    async fn stopped(&self) {
        self.stop().await;
    }
    fn is_stopped(&self) -> bool {
        *self.ended.borrow() || *self.cancelled.borrow()
    }
}

#[async_trait]
impl DisplayWatchHost for Watch {
    async fn read(&self, params: Value) -> Result<DisplayReadReply, DisplayReadError> {
        let request = DisplayReadRequest::parse(&params)?;
        Ok(request.read(self.app.display.projection(request.session).as_deref()))
    }
    fn projection(&self, session: &str) -> Option<Arc<DisplayProjection>> {
        self.app.display.projection(session)
    }
    fn projection_changes(&self, session: &str) -> watch::Receiver<u64> {
        self.app.display.changes(session)
    }
    fn readmit(&self) -> Result<(), DisplayReadError> {
        admit(self.binding.as_ref(), super::DISPLAY_READ)
            .map(|_| ())
            .map_err(|e| DisplayReadError {
                code: e.code,
                message: e.message,
            })
    }
    async fn emit(&self, body: Vec<u8>) -> Result<(), DisplayWatchStopped> {
        self.emit_body(body).await.map_err(|_| DisplayWatchStopped)
    }
    async fn stopped(&self) {
        self.stop().await;
    }
}
