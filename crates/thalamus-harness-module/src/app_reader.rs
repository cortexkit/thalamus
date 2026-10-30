//! App-facing reads share the page logic, but authorize from daemon route stamps.

pub mod broca;
pub mod display_hub;
pub mod local;
mod observe;
mod pi;
pub mod resolve;
mod route;
pub mod send;
pub mod send_queue;
pub mod send_store;
pub mod uploads;

use std::{collections::BTreeMap, path::PathBuf, sync::Arc};

use async_trait::async_trait;
use serde_json::Value;
use subc_protocol::{manifest::*, Frame, FrameType, Principal, RouteTarget};
use thalamus_app_reader::{
    display::DisplayReadRequest,
    page::PageRequest,
    source::{ReadError, TranscriptReader, TranscriptSource},
    watches::{OpenRefusal, WatchRegistry, WatchRoute},
};
use tokio::{sync::mpsc, task::JoinSet};

pub const TRANSCRIPT_PAGE: &str = "session.transcript_page";
pub const TRANSCRIPT_WATCH: &str = "session.transcript_watch";
pub const DISPLAY_READ: &str = "session.display_read";
pub const DISPLAY_WATCH: &str = "session.display_watch";
pub const DETAILS: &str = thalamus_app_reader::details::OPERATION;
pub const METHODS: [&str; 5] = [
    TRANSCRIPT_PAGE,
    TRANSCRIPT_WATCH,
    DISPLAY_READ,
    DISPLAY_WATCH,
    DETAILS,
];
/// The apps' send keeps core's operation name, so the apps change only the module
/// they address.
pub const SEND: &str = thalamus_app_reader::send::OPERATION;
/// The apps' Stop for the session's running turn (`send::stop`).
pub const STOP: &str = send::stop::OPERATION;

pub fn operations() -> Vec<ManagementOperation> {
    METHODS
        .into_iter()
        .map(|name| ManagementOperation {
            name: name.into(),
            kind: ManagementOperationKind::Query,
            description: None,
        })
        .chain([SEND, STOP].map(|name| ManagementOperation {
            name: name.into(),
            kind: ManagementOperationKind::Mutate,
            description: None,
        }))
        .chain(uploads::operations())
        .collect()
}

pub fn operation_delivery() -> BTreeMap<String, OperationDelivery> {
    [TRANSCRIPT_WATCH, DISPLAY_WATCH]
        .into_iter()
        .map(|name| (name.into(), OperationDelivery::WATCH))
        .collect()
}

pub type RouteBinding = (
    Option<Principal>,
    RouteTarget,
    Option<subc_protocol::scope::ScopeStamp>,
    Option<subc_protocol::BindIdentity>,
    Option<subc_protocol::peer::OperatorApp>,
);

/// Caller identity comes from daemon route metadata, never request parameters.
#[derive(Debug, PartialEq, Eq)]
pub enum Caller {
    /// An admitted local operator, not a paired device with an upload fingerprint.
    Operator,
    Device {
        class: String,
        fingerprint: String,
    },
}

/// Development admission. While the desktop app is being built it connects as a plain
/// local `direct` caller, which the daemon cannot yet tell apart from any other local
/// key-holder; until the daemon's `operator_app` stamp ships, such a caller gets what a
/// paired device gets: the reads, the send and uploads. The release replaces exactly
/// this admission with the stamp check, so it is one named place, never a setting.
const DEVELOPMENT_DIRECT_ADMITTED: bool = true;

/// The device fingerprint a development `direct` caller's uploads are bound to. Every
/// such caller shares it, which is acceptable only while direct callers are admitted
/// for development.
pub(crate) const DEVELOPMENT_DIRECT_FINGERPRINT: &str = "00000000000000000000000000000000";

pub fn admit(binding: Option<&RouteBinding>, method: &str) -> Result<Caller, ReadError> {
    if let Some(caller) = admit_principal(binding) {
        return Ok(caller);
    }
    // The daemon's operator-app stamp adds the five reads for the verified desktop app,
    // and nothing else. It is checked after `admit_principal` so that, while direct callers
    // are admitted for development, the stamp changes nothing for the desktop (its
    // sends, Stop and uploads keep working); once that admission is off, the desktop
    // reads and is refused everything else.
    let alfonso_desktop = binding.is_some_and(|(_, target, _, _, operator_app)| {
        matches!(target, RouteTarget::ManagementSurface { module_id } if module_id == crate::MODULE_ID)
            && operator_app.as_ref().is_some_and(|app| app.app == "alfonso-desktop")
    });
    if alfonso_desktop && METHODS.contains(&method) {
        return Ok(Caller::Operator);
    }
    Err(admission_refusal(binding, method))
}

/// The admission a route's principal earns on its own, whichever method it calls.
fn admit_principal(binding: Option<&RouteBinding>) -> Option<Caller> {
    if let Some((Some(Principal::Direct), target, None, _, _)) = binding {
        if DEVELOPMENT_DIRECT_ADMITTED
            && matches!(target, RouteTarget::ManagementSurface { module_id } if module_id == crate::MODULE_ID)
        {
            return Some(Caller::Device {
                class: "direct".into(),
                fingerprint: DEVELOPMENT_DIRECT_FINGERPRINT.into(),
            });
        }
    }
    if let Some((Some(Principal::Reserved { module_id }), target, None, identity, _)) = binding {
        if module_id == "callosum"
            && matches!(target, RouteTarget::ManagementSurface { module_id } if module_id == crate::MODULE_ID)
        {
            if let Some((class, fingerprint)) = identity
                .as_ref()
                .and_then(|identity| identity.harness.strip_prefix("fed-"))
                .and_then(|label| label.split_once(':'))
                .filter(|(class, fingerprint)| !class.is_empty() && !fingerprint.is_empty())
            {
                return Some(Caller::Device {
                    class: class.into(),
                    fingerprint: fingerprint.into(),
                });
            }
            return Some(Caller::Operator);
        }
    }
    None
}

fn admission_refusal(binding: Option<&RouteBinding>, method: &str) -> ReadError {
    ReadError::new(
        "carrier_op_not_permitted",
        format!(
            "principal {:?} is not permitted to call {method}",
            binding.and_then(|b| b.0.as_ref())
        ),
    )
}

/// Resolution is deliberately separate from authorization: refused callers never reach a source.
#[async_trait]
pub trait SourceResolver: Send + Sync {
    /// Check placement for a cached read without opening a transcript route.
    async fn validate_session(&self, _session: &str) -> Result<(), ReadError> {
        Ok(())
    }

    async fn resolve(
        &self,
        session: &str,
        harness: Option<&str>,
    ) -> Result<Option<Arc<dyn TranscriptSource>>, ReadError>;

    /// The session's project root, from its Entorhinal binding and never from the
    /// caller, for placing uploads. `harness` names a session of that harness, whatever
    /// runner hosts it; without it the session is a Broca one. A session held on another
    /// machine is refused `session_on_other_machine`.
    async fn project_root(
        &self,
        _session: &str,
        _harness: Option<&str>,
    ) -> Result<PathBuf, ReadError> {
        Err(ReadError::new(
            "provider_unavailable",
            "no session resolver is configured for uploads",
        ))
    }

    async fn watch(
        &self,
        session: &str,
        harness: Option<&str>,
        _: Arc<display_hub::DisplayHub>,
    ) -> Result<SourceWatch, ReadError> {
        Ok(SourceWatch {
            source: self.resolve(session, harness).await?,
            lease: None,
            live: None,
        })
    }
}

/// The lease keeps the source subscription active until the device watch ends.
#[derive(Default)]
pub struct SourceWatch {
    pub source: Option<Arc<dyn TranscriptSource>>,
    pub lease: Option<Box<dyn Send>>,
    /// Feed loss ends the device watch so its next subscription can attach afresh.
    pub live: Option<tokio::sync::watch::Receiver<bool>>,
}

struct UnwiredResolver;

#[async_trait]
impl SourceResolver for UnwiredResolver {
    async fn resolve(
        &self,
        _: &str,
        _: Option<&str>,
    ) -> Result<Option<Arc<dyn TranscriptSource>>, ReadError> {
        Ok(None)
    }
}

struct UnwiredTargets;

#[async_trait]
impl send::SendTargets for UnwiredTargets {
    async fn open(&self, _: &str, _: Option<&str>) -> Result<Arc<dyn send::SendTarget>, ReadError> {
        Err(ReadError::new(
            "provider_unavailable",
            "no runner connection is configured for app sends",
        ))
    }
}

pub struct AppReader {
    resolver: Arc<dyn SourceResolver>,
    reader: TranscriptReader,
    pub display: Arc<display_hub::DisplayHub>,
    pub watches: Arc<WatchRegistry>,
    pub sends: Arc<send::Sender>,
    /// Absent when the module's store could not be opened: uploads are then refused.
    pub uploads: Option<Arc<uploads::Uploads>>,
}

impl Default for AppReader {
    fn default() -> Self {
        Self::new(Arc::new(UnwiredResolver))
    }
}

impl AppReader {
    pub fn new(resolver: Arc<dyn SourceResolver>) -> Self {
        Self::with_sender(
            resolver,
            Arc::new(send::Sender::new(Arc::new(UnwiredTargets), None)),
        )
    }

    pub fn with_sender(resolver: Arc<dyn SourceResolver>, sends: Arc<send::Sender>) -> Self {
        Self {
            resolver,
            reader: TranscriptReader::default(),
            display: Arc::default(),
            watches: Arc::default(),
            sends,
            uploads: None,
        }
    }

    pub fn with_uploads(mut self, uploads: Option<Arc<uploads::Uploads>>) -> Self {
        self.uploads = uploads;
        self
    }

    async fn upload(
        &self,
        caller: &Caller,
        method: &str,
        params: Value,
        payload: Option<Vec<u8>>,
    ) -> Result<Value, ReadError> {
        let Some(uploads) = &self.uploads else {
            return Err(ReadError::new(
                "provider_unavailable",
                "upload storage is unavailable",
            ));
        };
        uploads
            .serve(caller, method, params, payload, self.resolver.clone())
            .await
    }

    async fn source(&self, params: &Value) -> Result<Option<Arc<dyn TranscriptSource>>, ReadError> {
        let request = PageRequest::parse(params).map_err(ReadError::from)?;
        observe::step(
            "resolution",
            self.resolver
                .resolve(&request.session_id, request.requested_harness.as_deref()),
        )
        .await
    }

    async fn read(&self, method: &str, params: Value) -> Result<Value, ReadError> {
        if method == STOP {
            return self.sends.stop(params).await.map_err(|refusal| ReadError {
                code: refusal.code,
                message: refusal.message,
                detail: refusal.detail,
            });
        }
        if method == SEND {
            return self.sends.send(params).await.map_err(|refusal| ReadError {
                code: refusal.code,
                message: refusal.message,
                detail: refusal.detail,
            });
        }
        if method == DISPLAY_READ {
            let request = DisplayReadRequest::parse(&params)
                .map_err(|e| ReadError::new(e.code, e.message))?;
            observe::step(
                "resolution",
                self.resolver.validate_session(request.session),
            )
            .await?;
            return Ok(serde_json::to_value(
                request.read(self.display.projection(request.session).as_deref()),
            )
            .expect("display reply serializes"));
        }
        if method == DETAILS {
            let request = thalamus_app_reader::details::DetailsRequest::parse(&params)?;
            // The same resolver as the transcript reads, so a session they refuse
            // is refused here too.
            let source = observe::step(
                "resolution",
                self.resolver
                    .resolve(&request.session, request.harness.as_deref()),
            )
            .await?;
            let mut reply = thalamus_app_reader::details::read(source.as_deref(), &request).await?;
            self.sends.attach_queued(&mut reply, &request.session).await;
            return Ok(reply);
        }
        // The reader owns typed claim refusals as well as malformed request errors.
        let Ok(request) = PageRequest::parse(&params) else {
            return self.reader.read(None, params).await;
        };
        let session = request.session_id.clone();
        let source = self.source(&params).await?;
        let mut reply = self.reader.read(source.as_deref(), params).await?;
        // Every page reply carries the session's queued and unsent sends, whatever its
        // verdict: a queued send changes nothing stored, so an `unchanged` claim is the
        // only reply a polling phone gets while one waits.
        self.sends.attach_queued(&mut reply, &session).await;
        Ok(reply)
    }
}

fn served(method: &str) -> bool {
    METHODS.contains(&method)
        || method == SEND
        || method == STOP
        || uploads::METHODS.contains(&method)
}

/// An app operation a request frame carries: its method, its params, and for a
/// framed request (`FLAG_BINARY`) the raw payload after the JSON head.
pub(crate) struct AppRequest {
    pub method: String,
    pub params: Value,
    pub payload: Option<Vec<u8>>,
}

/// Recognize names before inspecting params so admission cannot become a session-existence oracle.
///
/// A framed body is `u32 big-endian head length | JSON head | payload`; the head is the
/// same `{method, params}` object an unframed request carries. The payload is moved
/// out of `frame` rather than copied, so the frame kept for the reply holds only the
/// head. A framed body that doesn't decode is not recognized here.
pub(crate) fn request(frame: &mut Frame) -> Option<AppRequest> {
    let (mut head, payload_len) = if frame.header.flags.is_binary() {
        let (head, payload) = subc_protocol::framed_body::decode(&frame.body).ok()?;
        (head, Some(payload.len()))
    } else {
        (serde_json::from_slice::<Value>(&frame.body).ok()?, None)
    };
    let method = head.get("method")?.as_str()?.to_owned();
    if !served(&method) {
        return None;
    }
    let params = head
        .get_mut("params")
        .map(Value::take)
        .unwrap_or(Value::Null);
    let payload = payload_len.map(|len| frame.body.split_off(frame.body.len() - len));
    Some(AppRequest {
        method,
        params,
        payload,
    })
}

type Key = (u16, u32, u64);

pub(crate) struct Connection {
    app: Arc<AppReader>,
    reads: JoinSet<()>,
    jobs: JoinSet<()>,
    cancels: BTreeMap<Key, tokio::sync::watch::Sender<bool>>,
}

impl Connection {
    pub fn new(app: Arc<AppReader>) -> Self {
        Self {
            app,
            reads: JoinSet::new(),
            jobs: JoinSet::new(),
            cancels: BTreeMap::new(),
        }
    }

    /// Serve one app request. `payload` is the raw bytes of a framed request,
    /// which only an operation declaring a payload accepts.
    pub async fn dispatch(
        &mut self,
        frame: Frame,
        binding: Option<RouteBinding>,
        method: String,
        params: Value,
        payload: Option<Vec<u8>>,
        tx: &mpsc::Sender<Frame>,
    ) -> Result<(), crate::Error> {
        while self.reads.try_join_next().is_some() {}
        while self.jobs.try_join_next().is_some() {}
        self.cancels.retain(|_, sender| sender.receiver_count() > 0);
        let caller = match admit(binding.as_ref(), &method) {
            Ok(caller) => caller,
            Err(e) => {
                return crate::wire::send(tx, route::error(&frame, e.code, &e.message)?).await
            }
        };
        if uploads::METHODS.contains(&method.as_str()) {
            // The JSON head is held to the same 64 KiB as any app request; the
            // payload is bounded by the operation's declaration instead.
            if frame.body.len() > 4 + subc_protocol::framed_body::MAX_FRAMED_HEAD_BYTES {
                return crate::wire::send(
                    tx,
                    route::error(&frame, "invalid_request", "request exceeds 64 KiB")?,
                )
                .await;
            }
            if self.reads.len() >= 64 {
                return crate::wire::send(
                    tx,
                    route::error(&frame, "busy", "bounded app query queue full")?,
                )
                .await;
            }
            let app = self.app.clone();
            let tx = tx.clone();
            self.reads.spawn(async move {
                let response = match app.upload(&caller, &method, params, payload).await {
                    Ok(value) => route::frame(
                        &frame,
                        FrameType::Response,
                        serde_json::to_vec(&serde_json::json!({"result": value})).unwrap(),
                    ),
                    Err(e) => route::read_error(&frame, &e),
                };
                if let Ok(response) = response {
                    let _ = crate::wire::send(&tx, response).await;
                }
            });
            return Ok(());
        }
        if payload.is_some() {
            return crate::wire::send(
                tx,
                route::error(
                    &frame,
                    "invalid_request",
                    &format!("{method} takes no payload"),
                )?,
            )
            .await;
        }
        if frame.body.len() > 64 * 1024 {
            return crate::wire::send(
                tx,
                route::error(&frame, "invalid_request", "request exceeds 64 KiB")?,
            )
            .await;
        }
        let watching = matches!(method.as_str(), TRANSCRIPT_WATCH | DISPLAY_WATCH);
        if !watching {
            if self.reads.len() >= 64 {
                return crate::wire::send(
                    tx,
                    route::error(&frame, "busy", "bounded app query queue full")?,
                )
                .await;
            }
            let app = self.app.clone();
            let tx = tx.clone();
            self.reads
                .spawn(route::serve_read(app, method, params, frame, tx));
            return Ok(());
        }
        let key = (frame.header.channel, frame.header.epoch, frame.header.corr);
        if self.cancels.contains_key(&key) {
            return crate::wire::send(
                tx,
                route::error(
                    &frame,
                    "invalid_request",
                    "watch correlation is already open",
                )?,
            )
            .await;
        }
        let slot = match self.app.watches.open(WatchRoute {
            channel: key.0.into(),
            epoch: key.1.into(),
        }) {
            Ok(slot) => slot,
            Err(e) => {
                let code = match e {
                    OpenRefusal::Capacity => "watch_capacity",
                    OpenRefusal::Stopping => "module_stopping",
                };
                return crate::wire::send(
                    tx,
                    route::error(&frame, code, "app watch cannot be opened")?,
                )
                .await;
            }
        };
        let (cancel, cancelled) = tokio::sync::watch::channel(false);
        self.cancels.insert(key, cancel);
        self.jobs.spawn(route::serve(
            self.app.clone(),
            binding,
            method,
            params,
            frame,
            tx.clone(),
            slot,
            cancelled,
        ));
        Ok(())
    }

    pub fn cancel(&mut self, key: Key) {
        if let Some(cancel) = self.cancels.get(&key) {
            let _ = cancel.send(true);
        }
    }

    pub fn end_route(&self, channel: u16, epoch: u32) {
        self.app.watches.end_route(WatchRoute {
            channel: channel.into(),
            epoch: epoch.into(),
        });
    }

    pub async fn shutdown(&mut self) {
        self.app.watches.end_all();
        while self.jobs.join_next().await.is_some() {}
    }
}

#[cfg(test)]
mod tests;
