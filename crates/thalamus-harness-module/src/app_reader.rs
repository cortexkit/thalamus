//! App-facing reads share the page logic, but authorize from daemon route stamps.

pub mod broca;
pub mod display_hub;
pub mod resolve;
mod route;
pub mod send;
pub mod send_store;

use std::{collections::BTreeMap, sync::Arc};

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

pub fn operations() -> Vec<ManagementOperation> {
    METHODS
        .into_iter()
        .map(|name| ManagementOperation {
            name: name.into(),
            kind: ManagementOperationKind::Query,
            description: None,
        })
        .chain([ManagementOperation {
            name: SEND.into(),
            kind: ManagementOperationKind::Mutate,
            description: None,
        }])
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
);

/// Device class labels are descriptive; only the daemon-attested carrier grants access.
#[derive(Debug, PartialEq, Eq)]
pub enum Caller {
    Operator,
    Device { class: String, fingerprint: String },
}

pub fn admit(binding: Option<&RouteBinding>, method: &str) -> Result<Caller, ReadError> {
    if let Some((Some(Principal::Reserved { module_id }), target, None, identity)) = binding {
        if module_id == "callosum"
            && matches!(target, RouteTarget::ManagementSurface { module_id } if module_id == crate::MODULE_ID)
        {
            if let Some((class, fingerprint)) = identity
                .as_ref()
                .and_then(|identity| identity.harness.strip_prefix("fed-"))
                .and_then(|label| label.split_once(':'))
                .filter(|(class, fingerprint)| !class.is_empty() && !fingerprint.is_empty())
            {
                return Ok(Caller::Device {
                    class: class.into(),
                    fingerprint: fingerprint.into(),
                });
            }
            return Ok(Caller::Operator);
        }
    }
    Err(ReadError::new(
        "carrier_op_not_permitted",
        format!(
            "principal {:?} is not permitted to call {method}",
            binding.and_then(|b| b.0.as_ref())
        ),
    ))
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
    async fn open(&self, _: &str) -> Result<Arc<dyn send::SendTarget>, ReadError> {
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
        }
    }

    async fn source(&self, params: &Value) -> Result<Option<Arc<dyn TranscriptSource>>, ReadError> {
        let request = PageRequest::parse(params).map_err(ReadError::from)?;
        self.resolver
            .resolve(&request.session_id, request.requested_harness.as_deref())
            .await
    }

    async fn read(&self, method: &str, params: Value) -> Result<Value, ReadError> {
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
            self.resolver.validate_session(request.session).await?;
            return Ok(serde_json::to_value(
                request.read(self.display.projection(request.session).as_deref()),
            )
            .expect("display reply serializes"));
        }
        if method == DETAILS {
            let request = thalamus_app_reader::details::DetailsRequest::parse(&params)?;
            // The same resolver as the transcript reads, so a session they refuse
            // is refused here too.
            let source = self
                .resolver
                .resolve(&request.session, request.harness.as_deref())
                .await?;
            return thalamus_app_reader::details::read(source.as_deref(), &request).await;
        }
        // The reader owns typed claim refusals as well as malformed request errors.
        if PageRequest::parse(&params).is_err() {
            return self.reader.read(None, params).await;
        }
        let source = self.source(&params).await?;
        self.reader.read(source.as_deref(), params).await
    }
}

/// Recognize names before inspecting params so admission cannot become a session-existence oracle.
pub(crate) fn request(frame: &Frame) -> Option<(String, Value)> {
    let mut body: Value = serde_json::from_slice(&frame.body).ok()?;
    let method = body.get("method")?.as_str()?.to_owned();
    if !METHODS.contains(&method.as_str()) && method != SEND {
        return None;
    }
    Some((
        method,
        body.get_mut("params")
            .map(Value::take)
            .unwrap_or(Value::Null),
    ))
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

    pub async fn dispatch(
        &mut self,
        frame: Frame,
        binding: Option<RouteBinding>,
        method: String,
        params: Value,
        tx: &mpsc::Sender<Frame>,
    ) -> Result<(), crate::Error> {
        while self.reads.try_join_next().is_some() {}
        while self.jobs.try_join_next().is_some() {}
        self.cancels.retain(|_, sender| sender.receiver_count() > 0);
        if let Err(e) = admit(binding.as_ref(), &method) {
            return crate::wire::send(tx, route::error(&frame, e.code, &e.message)?).await;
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
            self.reads.spawn(async move {
                let response = match app.read(&method, params).await {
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
