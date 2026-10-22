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

impl Watch {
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
    let work = async {
        if method == DISPLAY_WATCH {
            return display_watch::run(&host, host.params.clone())
                .await
                .map_err(|e| (e.code.to_owned(), e.message));
        }
        if thalamus_app_reader::page::PageRequest::parse(&host.params).is_ok() {
            host.source = host
                .app
                .source(&host.params)
                .await
                .map_err(|e| (e.code.to_owned(), e.message))?;
        }
        match transcript_watch::run(&host, &host.params).await {
            TranscriptWatchEnd::Streamed => Ok(()),
            TranscriptWatchEnd::Error { code, message } => Err((code, message)),
            TranscriptWatchEnd::Refused(e) => Err((e.code.to_owned(), e.message)),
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
        Err((code, message)) => error(&host.request, &code, &message),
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
