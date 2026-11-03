//! Owner-free Broca reads and one lingering feed shared by transcript/display watches.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    path::Path,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, Weak,
    },
    time::Duration,
};

use async_trait::async_trait;
use cortexkit_role_llm_runner::{
    describe::{check_describe, RoleDescribe},
    display::DisplayPage,
    history::{HistoryForm, HistoryRequest},
    read::{ReadRequest, SenderGrant},
};
use futures_util::future::{BoxFuture, FutureExt, Shared};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subc_client_rs::consumer::{
    CallError, CallOptions, ConsumerOptions, SubcConsumer, SubscribeOptions, Subscription,
};
use subc_client_rs::ConsumerIdentity;
use subc_protocol::RouteTarget;
use thalamus_app_reader::{
    broca_entries,
    display_events::{self, DisplayInput},
    source::{
        Anchor, Attachments, Head, HistoryPage, InputCapability, Positioned, ReadError, Row,
        SendGrant, TranscriptSource,
    },
};
use tokio::sync::{broadcast, watch};

use super::{
    display_hub::DisplayHub,
    resolve::{DaemonEntorhinal, Resolved, Resolver, SessionRef, BROCA_RUNNER_MODULE_ID},
    send::{RunnerError, SendTarget, SendTargets},
    SourceResolver, SourceWatch,
};

#[async_trait]
pub trait SourceConnector: Send + Sync {
    async fn connect(&self) -> Result<Arc<BrocaSources>, ReadError>;
}

type ConnectAttempt = Shared<BoxFuture<'static, Result<Arc<BrocaSources>, ReadError>>>;

#[derive(Default)]
struct LazyState {
    next: u64,
    attempt: Option<(u64, ConnectAttempt)>,
    ready: Option<Arc<BrocaSources>>,
}

/// Open daemon client connections only when an app read or watch needs them.
/// Concurrent requests share an attempt; later requests retry after failure
/// without a module restart.
pub struct LazyBrocaSources {
    connector: Arc<dyn SourceConnector>,
    state: Mutex<LazyState>,
}

impl LazyBrocaSources {
    pub fn new(connector: Arc<dyn SourceConnector>) -> Self {
        Self {
            connector,
            state: Mutex::new(LazyState::default()),
        }
    }

    /// `local` serves sessions this module's own runner hosts; `None` when the module
    /// runs no runner.
    pub fn live(
        connection: std::path::PathBuf,
        principal: Option<ConsumerIdentity>,
        local: Option<Arc<dyn BrocaRoutes>>,
    ) -> Self {
        Self::new(Arc::new(LiveConnector {
            connection,
            principal,
            local,
        }))
    }

    pub(crate) async fn connected(&self) -> Result<Arc<BrocaSources>, ReadError> {
        let (generation, attempt) = {
            let mut state = self.state.lock().expect("lazy Broca sources");
            if let Some(ready) = &state.ready {
                return Ok(ready.clone());
            }
            if state.attempt.is_none() {
                state.next = state.next.wrapping_add(1);
                let connector = self.connector.clone();
                let attempt = async move { connector.connect().await }.boxed().shared();
                state.attempt = Some((state.next, attempt));
            }
            state
                .attempt
                .as_ref()
                .expect("connection attempt installed")
                .clone()
        };
        let result = attempt.await.map_err(|error| {
            ReadError::new(
                "provider_unavailable",
                format!("Broca reader connection unavailable: {}", error.message),
            )
        });
        let mut state = self.state.lock().expect("lazy Broca sources");
        if state
            .attempt
            .as_ref()
            .is_some_and(|(current, _)| *current == generation)
        {
            if let Ok(ready) = &result {
                state.ready = Some(ready.clone());
            }
            state.attempt = None;
        }
        result
    }
}

struct LiveConnector {
    connection: std::path::PathBuf,
    principal: Option<ConsumerIdentity>,
    local: Option<Arc<dyn BrocaRoutes>>,
}

#[async_trait]
impl SourceConnector for LiveConnector {
    async fn connect(&self) -> Result<Arc<BrocaSources>, ReadError> {
        let principal = self.principal.clone().ok_or_else(|| {
            ReadError::new(
                "provider_unavailable",
                "Broca reader requires the module launch nonce",
            )
        })?;
        BrocaSources::live(
            &self.connection,
            principal,
            subc_protocol::BindIdentity::new(crate::MODULE_ID, "app-reader"),
        )
        .await
        .map(|sources| Arc::new(sources.with_local(self.local.clone())))
    }
}

#[async_trait]
impl SourceResolver for LazyBrocaSources {
    async fn validate_session(&self, session: &str) -> Result<(), ReadError> {
        self.connected().await?.validate_session(session).await
    }

    async fn resolve(
        &self,
        session: &str,
        harness: Option<&str>,
    ) -> Result<Option<Arc<dyn TranscriptSource>>, ReadError> {
        SourceResolver::resolve(self.connected().await?.as_ref(), session, harness).await
    }

    async fn project_root(
        &self,
        session: &str,
        harness: Option<&str>,
    ) -> Result<std::path::PathBuf, ReadError> {
        self.connected().await?.project_root(session, harness).await
    }

    async fn watch(
        &self,
        session: &str,
        harness: Option<&str>,
        hub: Arc<DisplayHub>,
    ) -> Result<SourceWatch, ReadError> {
        self.connected().await?.watch(session, harness, hub).await
    }
}

#[async_trait]
impl SendTargets for LazyBrocaSources {
    async fn validate(&self, session: &str, harness: Option<&str>) -> Result<(), ReadError> {
        let sources = self.connected().await?;
        match harness.filter(|harness| *harness != "broca") {
            None => sources.validate_session(session).await,
            Some(_) => sources.reference(session, harness).await.map(|_| ()),
        }
    }

    async fn open(
        &self,
        session: &str,
        harness: Option<&str>,
    ) -> Result<Arc<dyn SendTarget>, ReadError> {
        self.connected().await?.send_target(session, harness).await
    }
}

pub const SUBSCRIPTION_LINGER: Duration = Duration::from_secs(60);
const SOURCE_PAGE_LIMIT: u32 = 100;

/// Only observation operations can cross this adapter's route boundary. In
/// particular, attaching a reader never opens a session or acquires its owner.
#[derive(Debug, Clone, Copy)]
pub enum ReadOp {
    Head,
    Read,
    History,
    Status,
    /// Learn the runner's capability groups before interpreting optional metadata
    /// or asking for display history.
    Describe,
}

impl ReadOp {
    pub(super) fn method(self) -> &'static str {
        match self {
            Self::Head => "session.head",
            Self::Read => "session.read",
            Self::History => "session.history",
            Self::Status => "run.status",
            Self::Describe => "role.describe",
        }
    }
}

#[async_trait]
pub trait EventStream: Send {
    async fn next(&mut self) -> Result<Option<Value>, ReadError>;
}

#[async_trait]
pub trait BrocaRoute: Send + Sync {
    async fn read(&self, op: ReadOp, params: Value) -> Result<Value, ReadError>;
    /// Dropping the returned stream cancels only the subscription, never the run.
    async fn subscribe(&self) -> Result<Box<dyn EventStream>, ReadError>;
}

#[async_trait]
pub trait BrocaRoutes: Send + Sync {
    async fn open(&self, resolved: &Resolved) -> Result<Arc<dyn BrocaRoute>, ReadError>;

    /// The session's send path, for the apps' send. Kept apart from [`BrocaRoute`],
    /// whose calls are observation only.
    fn sender(&self, _resolved: &Resolved) -> Option<Arc<dyn SendTarget>> {
        None
    }
}

struct DaemonRoutes {
    calls: Arc<SubcConsumer>,
    streams: Arc<SubcConsumer>,
    principal: ConsumerIdentity,
}

#[async_trait]
impl BrocaRoutes for DaemonRoutes {
    async fn open(&self, resolved: &Resolved) -> Result<Arc<dyn BrocaRoute>, ReadError> {
        Ok(Arc::new(DaemonRoute {
            calls: self.calls.clone(),
            streams: self.streams.clone(),
            principal: self.principal.clone(),
            resolved: resolved.clone(),
        }))
    }

    fn sender(&self, resolved: &Resolved) -> Option<Arc<dyn SendTarget>> {
        Some(Arc::new(DaemonSender {
            calls: self.calls.clone(),
            principal: self.principal.clone(),
            resolved: resolved.clone(),
        }))
    }
}

/// Calls into one Broca session as `thalamus-harness`, the sender core's plans
/// name. The route's attested principal, never a request field, is what Broca
/// checks against the plan.
struct DaemonSender {
    calls: Arc<SubcConsumer>,
    principal: ConsumerIdentity,
    resolved: Resolved,
}

#[async_trait]
impl SendTarget for DaemonSender {
    fn reference(&self) -> &SessionRef {
        &self.resolved.reference
    }

    async fn call(&self, method: &'static str, params: Value) -> Result<Value, RunnerError> {
        let bytes = self
            .calls
            .call(
                target(&self.resolved),
                self.resolved.identity(),
                json!({"method": method, "params": params})
                    .to_string()
                    .into_bytes(),
                CallOptions {
                    consumer_identity: Some(self.principal.clone()),
                    role_versions: versions(),
                    ..Default::default()
                },
            )
            .await
            .map_err(|error| match error {
                CallError::Module(body) => RunnerError::Refused {
                    code: body.code,
                    message: body.message,
                    detail: body.detail,
                },
                other => RunnerError::Unreachable(format!("Broca: {other}")),
            })?;
        let value: Value =
            serde_json::from_slice(&bytes).map_err(|error| RunnerError::Refused {
                code: "invalid_provider_reply".into(),
                message: error.to_string(),
                detail: None,
            })?;
        runner_result(value)
    }
}

/// A runner reply is either a result or a refusal envelope `{code, message, detail?}`.
pub(crate) fn runner_result(value: Value) -> Result<Value, RunnerError> {
    if let Some(code) = value.get("code").and_then(Value::as_str) {
        return Err(RunnerError::Refused {
            code: code.into(),
            message: value["message"].as_str().unwrap_or_default().into(),
            detail: value
                .get("detail")
                .filter(|detail| !detail.is_null())
                .cloned(),
        });
    }
    Ok(value.get("result").cloned().unwrap_or(value))
}

struct DaemonRoute {
    calls: Arc<SubcConsumer>,
    streams: Arc<SubcConsumer>,
    principal: ConsumerIdentity,
    resolved: Resolved,
}

fn target(resolved: &Resolved) -> RouteTarget {
    RouteTarget::ManagementSurface {
        module_id: resolved.reference.runner.clone(),
    }
}

fn versions() -> Option<BTreeMap<String, String>> {
    Some(BTreeMap::from([("llm-runner".into(), "v1".into())]))
}

fn body(op: ReadOp, params: Value) -> Vec<u8> {
    json!({"method":op.method(), "params":params})
        .to_string()
        .into_bytes()
}

fn call_error(error: CallError) -> ReadError {
    let code = match error.code() {
        Some("unknown_mid" | "unknown_ordinal" | "cursor_expired") => "cursor_expired",
        Some("session_unknown" | "unknown_session") => "session_unknown",
        _ => "provider_unavailable",
    };
    ReadError::new(code, format!("Broca: {error}"))
}

fn result(value: Value) -> Result<Value, ReadError> {
    if let Some(code) = value.get("code").and_then(Value::as_str) {
        return Err(ReadError::new(
            match code {
                "unknown_mid" | "unknown_ordinal" | "cursor_expired" => "cursor_expired",
                "session_unknown" | "unknown_session" => "session_unknown",
                _ => "provider_unavailable",
            },
            format!("Broca {code}: {}", value["message"]),
        ));
    }
    Ok(value.get("result").cloned().unwrap_or(value))
}

#[async_trait]
impl BrocaRoute for DaemonRoute {
    async fn read(&self, op: ReadOp, params: Value) -> Result<Value, ReadError> {
        let bytes = self
            .calls
            .call(
                target(&self.resolved),
                self.resolved.identity(),
                body(op, params),
                CallOptions {
                    consumer_identity: Some(self.principal.clone()),
                    role_versions: versions(),
                    ..Default::default()
                },
            )
            .await
            .map_err(|error| {
                if matches!(op, ReadOp::History) {
                    tracing::debug!(code = error.code().unwrap_or("provider_unavailable"), %error,
                        "Broca display history call failed");
                }
                call_error(error)
            })?;
        let value: Value =
            serde_json::from_slice(&bytes).map_err(|error| invalid(error.to_string()))?;
        if matches!(op, ReadOp::History) {
            if let Some(code) = value.get("code").and_then(Value::as_str) {
                tracing::debug!(code, "Broca display history refused");
            }
        }
        result(value)
    }

    async fn subscribe(&self) -> Result<Box<dyn EventStream>, ReadError> {
        let subscription = self
            .streams
            .subscribe(
                target(&self.resolved),
                self.resolved.identity(),
                json!({"method":"session.subscribe", "params":{"from":"live"}})
                    .to_string()
                    .into_bytes(),
                SubscribeOptions {
                    consumer_identity: Some(self.principal.clone()),
                    role_versions: versions(),
                    ..Default::default()
                },
            )
            .await
            .map_err(call_error)?;
        Ok(Box::new(DaemonEvents(subscription)))
    }
}

struct DaemonEvents(Subscription);

#[async_trait]
impl EventStream for DaemonEvents {
    async fn next(&mut self) -> Result<Option<Value>, ReadError> {
        match self.0.events().recv().await {
            Some(bytes) => decode_subscription_frame(&bytes).map(Some),
            None => {
                let end = self.0.ended().await;
                Err(ReadError::new(
                    "provider_unavailable",
                    format!("Broca subscription ended: {end:?}"),
                ))
            }
        }
    }
}

/// A session this module's own runner hosts, when the module runs no runner.
fn local_unavailable() -> ReadError {
    ReadError::new(
        "provider_unavailable",
        "Thalamus's OpenCode runner isn't running on this machine",
    )
}

fn decode_subscription_frame(bytes: &[u8]) -> Result<Value, ReadError> {
    serde_json::from_slice(bytes).map_err(|error| invalid(error.to_string()))
}

/// The serving layer keeps this registry for its lifetime. Repeated resolutions
/// share a source (and hence a feed) only while the bind identity is unchanged.
pub struct BrocaSources {
    resolver: Arc<Resolver>,
    routes: Arc<dyn BrocaRoutes>,
    /// Routes to sessions this module's own runner hosts, when it runs one.
    local: Option<Arc<dyn BrocaRoutes>>,
    sources: tokio::sync::Mutex<HashMap<SessionRef, SourceSlot>>,
    describes: Mutex<HashMap<SessionRef, DescribeSlot>>,
}

type SourceSlot = Arc<tokio::sync::Mutex<Weak<BrocaSource>>>;

/// A Broca reply in llm-runner 0.8's shape. Broca serves 0.7 until its 0.8 build is
/// live: a 0.7 head or page carries no `incarnation`, and a never-written 0.7 head no
/// `history_version`. Each is filled as 0.8 fills a record with no history yet: version
/// 0 and an empty incarnation, which no cursor binds to.
pub(crate) fn as_0_8(mut value: Value) -> Value {
    if let Some(object) = value.as_object_mut() {
        object.entry("history_version").or_insert(json!(0));
        object.entry("incarnation").or_insert(json!(""));
    }
    value
}

/// A runner's `session.head`, held to the rules of the contract it was served under:
/// a 0.8 head to 0.8's snapshot rule, a 0.7 head to 0.7's lineage rule, then read in
/// 0.8's shape ([`as_0_8`]). A 0.8 head carries an `incarnation` and never a
/// `lineage_id`; a 0.7 head may carry either, and a never-written one neither.
#[cfg(test)]
pub(crate) fn head_meta(
    value: &Value,
) -> Result<cortexkit_role_llm_runner::read::HeadMeta, String> {
    checked_head(value).map(|(meta, _)| meta)
}

/// [`head_meta`], plus the head as its own contract's type reads it. A 0.7 head's
/// `lineage_id` has no place in 0.8's shape, yet it is what changes when Broca rewrites a
/// 0.7 session, so anything that must notice a rewrite (the activity token) hashes this
/// value, not the 0.8 reading.
fn checked_head(
    value: &Value,
) -> Result<(cortexkit_role_llm_runner::read::HeadMeta, Value), String> {
    if value.get("lineage_id").is_none() && value.get("incarnation").is_some() {
        let meta: cortexkit_role_llm_runner::read::HeadMeta =
            serde_json::from_value(value.clone()).map_err(|error| error.to_string())?;
        if !meta.snapshot_consistent() {
            return Err("session.head has an inconsistent snapshot".into());
        }
        let served = serde_json::to_value(&meta).map_err(|error| error.to_string())?;
        return Ok((meta, served));
    }
    let old: llm_runner_07::read::HeadMeta =
        serde_json::from_value(value.clone()).map_err(|error| error.to_string())?;
    if !old.lineage_consistent() {
        return Err("session.head has inconsistent lineage metadata".into());
    }
    let served = serde_json::to_value(&old).map_err(|error| error.to_string())?;
    let meta = serde_json::from_value(as_0_8(value.clone())).map_err(|error| error.to_string())?;
    Ok((meta, served))
}

/// A runner's `role.describe`, checked under llm-runner 0.8's rules, or under 0.7's for
/// a runner (Broca) still serving 0.7, whose describe names only the old `send.status`.
pub(crate) fn checked_describe(value: &Value) -> Option<RoleDescribe> {
    check_describe(value).ok().or_else(|| {
        llm_runner_07::describe::check_describe(value).ok()?;
        serde_json::from_value(value.clone()).ok()
    })
}

/// A session's successfully checked `role.describe` answer, cached and shared by
/// every source built for the session until its route is lost or rebound. Two
/// reads that miss the cache at once may each ask; either answer is kept. A plain read builds a fresh
/// source each time, so the cache lives here rather than in the source.
type DescribeSlot = Arc<Mutex<Option<Arc<RoleDescribe>>>>;

impl BrocaSources {
    pub fn new(resolver: Arc<Resolver>, routes: Arc<dyn BrocaRoutes>) -> Self {
        Self {
            resolver,
            routes,
            local: None,
            sources: tokio::sync::Mutex::new(HashMap::new()),
            describes: Mutex::new(HashMap::new()),
        }
    }

    /// Serve sessions this module's own runner hosts through `local`.
    pub fn with_local(mut self, local: Option<Arc<dyn BrocaRoutes>>) -> Self {
        self.local = local;
        self
    }

    pub async fn live(
        connection: &Path,
        principal: ConsumerIdentity,
        lookup_identity: subc_protocol::BindIdentity,
    ) -> Result<Self, ReadError> {
        let consumer = Arc::new(
            SubcConsumer::connect(connection, ConsumerOptions::default())
                .await
                .map_err(|error| ReadError::new("provider_unavailable", error.to_string()))?,
        );
        let resolver = Arc::new(Resolver::new(Arc::new(DaemonEntorhinal {
            consumer,
            identity: lookup_identity,
            principal: principal.clone(),
        })));
        Self::connect(connection, principal, resolver).await
    }
    pub async fn connect(
        connection: &Path,
        principal: ConsumerIdentity,
        resolver: Arc<Resolver>,
    ) -> Result<Self, ReadError> {
        let connect = || SubcConsumer::connect(connection, ConsumerOptions::default());
        let calls = Arc::new(
            connect()
                .await
                .map_err(|error| ReadError::new("provider_unavailable", error.to_string()))?,
        );
        // A held request consumes a flow-control permit; keep ordinary reads on a separate connection.
        let streams = Arc::new(
            connect()
                .await
                .map_err(|error| ReadError::new("provider_unavailable", error.to_string()))?,
        );
        Ok(Self::new(
            resolver,
            Arc::new(DaemonRoutes {
                calls,
                streams,
                principal,
            }),
        ))
    }

    /// Resolve the app's session the way a read does, then open its send path.
    /// The send path into the session the app named, routed as reads are: a Broca
    /// session to Broca, a session this module's runner hosts in process, and any other
    /// runner's session refused `session_unknown` naming that runner.
    pub async fn send_target(
        &self,
        session: &str,
        harness: Option<&str>,
    ) -> Result<Arc<dyn SendTarget>, ReadError> {
        let reference = self.reference(session, harness).await?;
        let resolved = self.resolver.resolve(&reference).await?;
        let routes = if reference.runner == crate::MODULE_ID {
            self.local.as_ref().ok_or_else(local_unavailable)?
        } else {
            &self.routes
        };
        routes
            .sender(&resolved)
            .ok_or_else(|| ReadError::new("provider_unavailable", "no send path is connected"))
    }

    pub async fn source(&self, reference: &SessionRef) -> Result<Arc<BrocaSource>, ReadError> {
        let slot = {
            let mut sources = self.sources.lock().await;
            sources.retain(|_, slot| {
                Arc::strong_count(slot) > 1
                    || slot
                        .try_lock()
                        .map_or(true, |source| source.strong_count() != 0)
            });
            sources
                .entry(reference.clone())
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(Weak::new())))
                .clone()
        };
        // Only resolutions for this session wait for its network round trip.
        let mut slot = super::observe::step("source_slot", slot.lock()).await;
        if let Some(source) = slot.upgrade() {
            match source.refresh_binding().await {
                Ok(()) => return Ok(source),
                Err(error) if error.code == "session_binding_changed" => source.retire().await,
                Err(error) => return Err(error),
            }
        }
        let resolved = self.resolver.resolve(reference).await?;
        let routes = if reference.runner == crate::MODULE_ID {
            self.local.as_ref().ok_or_else(local_unavailable)?
        } else {
            &self.routes
        };
        let route = routes.open(&resolved).await?;
        let sendable = routes.sender(&resolved).is_some();
        let describe = self
            .describes
            .lock()
            .expect("Broca describes")
            .entry(reference.clone())
            .or_default()
            .clone();
        let source = BrocaSource::with_send_path(resolved, route, sendable, describe);
        *source.resolver.lock().expect("Broca resolver") = Some(self.resolver.clone());
        *slot = Arc::downgrade(&source);
        Ok(source)
    }
}

impl BrocaSources {
    /// The session the phone named, under the runner that serves it. A session named
    /// without a harness, or as Broca's, is a Broca session. Any other harness is routed
    /// by the runner Entorhinal records for the session: this module's own runner is
    /// served in process, and any other runner, or none, is refused `session_unknown`
    /// naming it (null for none), so the phone reads the runner again.
    async fn reference(
        &self,
        session: &str,
        harness: Option<&str>,
    ) -> Result<SessionRef, ReadError> {
        let Some(harness) = harness.filter(|harness| *harness != "broca") else {
            return Ok(SessionRef {
                runner: BROCA_RUNNER_MODULE_ID.into(),
                session: session.into(),
            });
        };
        match self.resolver.runner_by_harness(harness, session).await? {
            Some(runner) if runner == crate::MODULE_ID => {
                self.local.as_ref().ok_or_else(local_unavailable)?;
                Ok(SessionRef {
                    runner,
                    session: session.into(),
                })
            }
            runner => Err(ReadError::new(
                "session_unknown",
                format!(
                    "session {session} ({harness}) is not hosted by a runner this reader serves"
                ),
            )
            .with_detail(json!({"runner": runner}))),
        }
    }
}

#[async_trait]
impl SourceResolver for BrocaSources {
    async fn validate_session(&self, session: &str) -> Result<(), ReadError> {
        self.resolver
            .resolve(&SessionRef {
                runner: BROCA_RUNNER_MODULE_ID.into(),
                session: session.into(),
            })
            .await?;
        Ok(())
    }

    async fn project_root(
        &self,
        session: &str,
        harness: Option<&str>,
    ) -> Result<std::path::PathBuf, ReadError> {
        if let Some(harness) = harness.filter(|harness| *harness != "broca") {
            return self
                .resolver
                .project_root_by_harness(harness, session)
                .await;
        }
        Ok(self
            .resolver
            .resolve(&SessionRef {
                runner: BROCA_RUNNER_MODULE_ID.into(),
                session: session.into(),
            })
            .await?
            .project_root)
    }

    async fn resolve(
        &self,
        session: &str,
        harness: Option<&str>,
    ) -> Result<Option<Arc<dyn TranscriptSource>>, ReadError> {
        let reference = self.reference(session, harness).await?;
        Ok(Some(self.source(&reference).await?))
    }

    async fn watch(
        &self,
        session: &str,
        harness: Option<&str>,
        hub: Arc<DisplayHub>,
    ) -> Result<SourceWatch, ReadError> {
        let reference = self.reference(session, harness).await?;
        let source = self.source(&reference).await?;
        let lease = source.acquire_inner(Some((session, &hub))).await?;
        let live = Some(source.feed_state());
        Ok(SourceWatch {
            source: Some(source),
            lease: Some(Box::new(lease)),
            live,
        })
    }
}

struct Feed {
    users: watch::Sender<usize>,
    task: tokio::task::JoinHandle<()>,
}

pub struct BrocaSource {
    resolved: Mutex<Resolved>,
    resolver: Mutex<Option<Arc<Resolver>>>,
    binding_refresh: tokio::sync::Mutex<()>,
    retired: AtomicBool,
    route: Arc<dyn BrocaRoute>,
    changes: watch::Sender<u64>,
    display: broadcast::Sender<DisplayInput>,
    display_targets: Mutex<Vec<(String, Weak<DisplayHub>)>>,
    live: watch::Sender<bool>,
    activity: Mutex<Option<(&'static str, i64)>>,
    /// The rich UI stamp of the run the last head read found still running, in the
    /// phone's shape. The feed subscribes from the live tail, so a run already going
    /// when it attaches never replays its `run_started`; this seeds its stamp.
    running_rich_ui: Mutex<Option<Value>>,
    mids: Mutex<HashSet<String>>,
    feed: tokio::sync::Mutex<Option<Feed>>,
    feed_live: AtomicBool,
    /// Whether Thalamus has a send path to this session. Without one, the apps'
    /// send refuses it, so replies say the app may not send whatever the runner grants.
    sendable: bool,
    describe: DescribeSlot,
}

impl BrocaSource {
    /// The phone's rows for stored entries, by the session's message shape.
    fn rows(
        &self,
        entries: &[Value],
        full: bool,
        pruned_reasoning: &[cortexkit_role_llm_runner::archive_prunes_reasoning::PrunedReasoning],
    ) -> Result<Vec<Row>, ReadError> {
        match self.harness() {
            "opencode" => thalamus_app_reader::opencode_entries::rows(entries, full),
            "pi" => super::pi::rows(entries, full),
            _ => broca_entries::rows_with_pruned_reasoning(entries, full, pruned_reasoning),
        }
    }

    /// Construct a session-bound source; route implementations must use this resolved
    /// identity rather than accepting a second session in request bodies.
    pub fn new(resolved: Resolved, route: Arc<dyn BrocaRoute>) -> Arc<Self> {
        Self::with_send_path(resolved, route, true, DescribeSlot::default())
    }

    /// [`BrocaSource::new`], stating whether Thalamus can send to the session, and
    /// where its runner's `role.describe` answer is kept.
    fn with_send_path(
        resolved: Resolved,
        route: Arc<dyn BrocaRoute>,
        sendable: bool,
        describe: DescribeSlot,
    ) -> Arc<Self> {
        Arc::new(Self {
            resolved: Mutex::new(resolved),
            resolver: Mutex::new(None),
            binding_refresh: tokio::sync::Mutex::new(()),
            retired: AtomicBool::new(false),
            route,
            changes: watch::channel(0).0,
            display: broadcast::channel(256).0,
            display_targets: Mutex::new(Vec::new()),
            live: watch::channel(false).0,
            activity: Mutex::new(None),
            running_rich_ui: Mutex::new(None),
            mids: Mutex::new(HashSet::new()),
            feed: tokio::sync::Mutex::new(None),
            feed_live: AtomicBool::new(false),
            sendable,
            describe,
        })
    }

    pub fn feed_state(&self) -> watch::Receiver<bool> {
        self.live.subscribe()
    }

    pub fn network(&self) -> super::resolve::Network {
        self.resolved.lock().expect("Broca binding").network
    }

    fn attach_display(&self, session: &str, hub: &Arc<DisplayHub>) {
        let mut targets = self.display_targets.lock().expect("Broca display targets");
        let weak = Arc::downgrade(hub);
        if !targets
            .iter()
            .any(|(name, target)| name == session && target.ptr_eq(&weak))
        {
            targets.push((session.into(), weak));
            if self.activity_feed_live() {
                hub.attach(session);
            }
        }
    }

    fn display_input(&self, input: DisplayInput) {
        let _ = self.display.send(input.clone());
        let mut targets = self.display_targets.lock().expect("Broca display targets");
        targets.retain(|(session, target)| {
            if let Some(hub) = target.upgrade() {
                hub.ingest(session, input.clone());
                true
            } else {
                false
            }
        });
    }

    pub async fn acquire(self: &Arc<Self>) -> Result<SubscriptionLease, ReadError> {
        self.acquire_inner(None).await
    }

    async fn acquire_inner(
        self: &Arc<Self>,
        display: Option<(&str, &Arc<DisplayHub>)>,
    ) -> Result<SubscriptionLease, ReadError> {
        let mut feed = super::observe::step("feed_slot", self.feed.lock()).await;
        if self.retired.load(Ordering::Acquire) {
            return Err(ReadError::new(
                "session_binding_changed",
                format!(
                    "Broca session {} has been retired",
                    self.resolved
                        .lock()
                        .expect("Broca binding")
                        .reference
                        .session
                ),
            ));
        }
        let events = self.display.subscribe();
        if let Some(current) = feed
            .as_ref()
            .filter(|current| !current.task.is_finished() && self.feed_live.load(Ordering::Acquire))
        {
            if let Some((session, hub)) = display {
                self.attach_display(session, hub);
            }
            current.users.send_modify(|users| *users += 1);
            return Ok(SubscriptionLease {
                source: self.clone(),
                users: current.users.clone(),
                events,
            });
        }
        if let Some(old) = feed.take() {
            old.task.abort();
        }
        let stream =
            super::observe::remote("broca", "session.subscribe", self.route.subscribe()).await?;
        // Attach before reading so control events committed during the cold read
        // stay queued, rather than disappearing between the snapshot and attach.
        self.newest(SOURCE_PAGE_LIMIT).await?;
        if let Some((session, hub)) = display {
            self.attach_display(session, hub);
        }
        let (users, receiver) = watch::channel(1);
        self.feed_live.store(true, Ordering::Release);
        self.live.send_replace(true);
        self.bump();
        self.display_input(DisplayInput::Reset);
        // Events queued since the subscribe come after this, so a run that started or
        // ended after the cold read still sets or clears the stamp in order.
        let running = self.running_rich_ui.lock().expect("Broca stamp").clone();
        if let Some(rich_ui) = running {
            self.display_input(DisplayInput::RunStart {
                rich_ui: Some(rich_ui),
            });
        }
        let task = tokio::spawn(pump(self.clone(), stream, receiver));
        *feed = Some(Feed {
            users: users.clone(),
            task,
        });
        Ok(SubscriptionLease {
            source: self.clone(),
            users,
            events,
        })
    }

    fn bump(&self) {
        self.changes
            .send_modify(|revision| *revision = revision.wrapping_add(1));
    }

    async fn refresh_binding(&self) -> Result<(), ReadError> {
        // Serialize lookup and publication together; an older lookup completing late
        // must not overwrite a newer network policy.
        let _refresh = super::observe::step("binding_refresh", self.binding_refresh.lock()).await;
        let reference = self
            .resolved
            .lock()
            .expect("Broca binding")
            .reference
            .clone();
        if self.retired.load(Ordering::Acquire) {
            return Err(ReadError::new(
                "session_binding_changed",
                format!("Broca session {} changed bind identity", reference.session),
            ));
        }
        let resolver = self.resolver.lock().expect("Broca resolver").clone();
        if let Some(resolver) = resolver {
            let current = resolver.resolve(&reference).await?;
            let mut old = self.resolved.lock().expect("Broca binding");
            if old.project_root != current.project_root || old.harness != current.harness {
                drop(old);
                self.retired.store(true, Ordering::Release);
                self.lost();
                return Err(ReadError::new(
                    "session_binding_changed",
                    format!("Broca session {} changed bind identity", reference.session),
                ));
            }
            // A watch can outlive a network-plan change. Refresh its recorded policy
            // and invalidate cache tokens even when Broca's transcript did not change.
            if old.network != current.network || old.network_history != current.network_history {
                self.bump();
            }
            *old = current;
        }
        Ok(())
    }

    async fn retire(&self) {
        self.retired.store(true, Ordering::Release);
        let feed = self.feed.lock().await.take();
        if let Some(feed) = feed {
            feed.task.abort();
            let _ = feed.task.await;
        }
        self.lost();
    }

    fn lost(&self) {
        // The route this answer came from is gone; its replacement may describe
        // itself differently.
        *self.describe.lock().expect("Broca describe") = None;
        self.feed_live.store(false, Ordering::Release);
        self.live.send_replace(false);
        *self.activity.lock().expect("Broca activity") = None;
        self.display_input(DisplayInput::Reset);
        for (session, target) in self
            .display_targets
            .lock()
            .expect("Broca display targets")
            .drain(..)
        {
            if let Some(hub) = target.upgrade() {
                hub.remove(&session);
            }
        }
        self.bump();
    }

    async fn remote_read(&self, op: ReadOp, params: Value) -> Result<Value, ReadError> {
        super::observe::remote("broca", op.method(), self.route.read(op, params)).await
    }

    async fn read_head(&self) -> Result<Head, ReadError> {
        let value = self.remote_read(ReadOp::Head, json!({})).await?;
        let (meta, served) =
            checked_head(&value).map_err(|error| invalid(format!("Broca {error}")))?;
        let history_version = value.get("history_version").and_then(Value::as_u64);
        let lineage_id = value
            .get("lineage_id")
            .and_then(Value::as_str)
            .map(str::to_string);
        // Only a session with a lineage has a durable transcript update time.
        let at = meta.updated_at.and_then(|at| i64::try_from(at).ok());
        *self.activity.lock().expect("Broca activity") = at.and_then(|at| {
            meta.last_run_state
                .as_ref()
                .and_then(|run| activity_for(Some(&run.state)))
                .map(|activity| (activity, at))
        });
        *self.running_rich_ui.lock().expect("Broca stamp") = meta
            .last_run_rich_ui
            .as_ref()
            .filter(|_| {
                meta.last_run_state
                    .as_ref()
                    .is_some_and(|run| activity_for(Some(&run.state)) == Some("busy"))
            })
            .and_then(|stamp| serde_json::to_value(stamp).ok())
            .as_ref()
            .and_then(thalamus_app_reader::broca_entries::rich_ui);
        // The contract's head is a durable snapshot, including the last run and
        // transcript update time. Include rendering policy as well: changing it
        // changes served rows even when the transcript itself is untouched.
        let activity_token = {
            let resolved = self.resolved.lock().expect("Broca binding");
            let policy: Vec<_> = resolved
                .network_history
                .iter()
                .map(|change| json!([change.since_ms, change.network]))
                .collect();
            let facts = json!([served, resolved.reference.session, resolved.network, policy]);
            Some(format!(
                "broca-activity-{:x}",
                Sha256::digest(facts.to_string().as_bytes())
            ))
        };
        // For send grants, only a head without `sender` needs the capability
        // declaration. Display history consults the same cached declaration.
        let describe = if self.sendable && meta.sender.is_none() {
            self.describe().await
        } else {
            None
        };
        let sender = send_grant(&meta, describe.as_deref(), !self.sendable);
        // An identity outside the contract's 1 to 128 bytes is treated as unknown,
        // so claims fall back to the lineage rather than binding a malformed value.
        let incarnation = Some(meta.incarnation.clone())
            .filter(|incarnation| !incarnation.is_empty() && meta.incarnation_valid());
        Ok(Head {
            first_ordinal: value["first_ordinal"].as_u64(),
            last_ordinal: meta.last_ordinal,
            history_version,
            lineage_id,
            incarnation,
            activity_token,
            input: InputCapability {
                attachments: match value["input"]["attachments"].as_str() {
                    Some("yes") => Attachments::Yes,
                    Some("no") => Attachments::No,
                    _ => Attachments::Unknown,
                },
                mime_types: strings(&value["input"]["mime_types"]),
                modalities: strings(&value["input"]["modalities"]),
            },
            model: meta
                .model
                .as_ref()
                .map(|model| serde_json::to_value(model).expect("a head model serializes")),
            // Counts past 2^53 - 1 can't reach the phone exactly, so such a total is
            // left out as unknown rather than shown rounded.
            usage: meta
                .usage
                .as_ref()
                .filter(|usage| usage.consistent())
                .map(|usage| serde_json::to_value(usage).expect("session usage serializes")),
            sender,
            last_run: meta.last_run_state,
            last_run_error: meta.last_run_error,
        })
    }

    /// The runner's checked `role.describe`, cached. A failed or malformed answer
    /// isn't kept, so the next read asks again; until then it reads as `None`.
    async fn describe(&self) -> Option<Arc<RoleDescribe>> {
        if let Some(describe) = self.describe.lock().expect("Broca describe").clone() {
            return Some(describe);
        }
        let value = self.remote_read(ReadOp::Describe, json!({})).await.ok()?;
        let describe = Arc::new(checked_describe(&value)?);
        *self.describe.lock().expect("Broca describe") = Some(describe.clone());
        Some(describe)
    }

    async fn echo_client_message_ids(&self, entries: &mut [Value]) {
        // A Broca entry's message carries its role at the top; an OpenCode one, inside
        // its `info`.
        let is_user = |entry: &Value| {
            entry["message"]["role"] == "user" || entry["message"]["info"]["role"] == "user"
        };
        if !entries.iter().any(is_user)
            // Broca refuses the entire display range if even one write time is missing.
            || !entries.iter().all(|entry| entry["written_at"].as_u64().is_some())
        {
            return;
        }
        if !self
            .describe()
            .await
            .is_some_and(|describe| describe.declares("history_display"))
        {
            return;
        }
        let Some(from) = entries.first().and_then(|entry| entry["ordinal"].as_u64()) else {
            tracing::debug!("Broca display history range has no first ordinal");
            return;
        };
        let request = HistoryRequest::from_ordinal(from)
            .with_limit(entries.len() as u64)
            .with_form(HistoryForm::Display);
        // Use the same route and call deadline as session.read, with no retry:
        // reconciliation metadata must never make the raw transcript unavailable.
        let page = match self
            .remote_read(
                ReadOp::History,
                serde_json::to_value(request).expect("history request serializes"),
            )
            .await
            .and_then(|value| {
                serde_json::from_value::<DisplayPage>(as_0_8(value))
                    .map_err(|error| invalid(error.to_string()))
            }) {
            Ok(page) => page,
            Err(error) => {
                tracing::debug!(code = error.code, message = %error.message,
                    "Broca display history unavailable; keeping raw page");
                return;
            }
        };
        for history_entry in page.messages {
            if history_entry.row.role != "user" {
                continue;
            }
            let entry = entries.iter_mut().find(|entry| {
                entry["ordinal"].as_u64() == Some(history_entry.ordinal)
                    && entry["mid"].as_str() == Some(history_entry.mid.as_str())
            });
            let Some(entry) = entry else {
                tracing::debug!(ordinal = ?history_entry.ordinal, mid = %history_entry.mid,
                    "Broca display history row does not match raw page");
                continue;
            };
            if is_user(entry) {
                if let Some(id) = history_entry.row.client_message_id {
                    // Reuse the raw projection's clientMessageId member without
                    // replacing any content, ordering or timestamps from session.read.
                    entry["client_message_id"] = json!(id);
                }
            }
        }
    }

    async fn history_page(&self, request: HistoryRequest) -> Result<RawPage, ReadError> {
        let value = self
            .remote_read(
                ReadOp::History,
                serde_json::to_value(request.with_max_bytes(2_097_152))
                    .expect("history request serializes"),
            )
            .await?;
        serde_json::from_value(value).map_err(|error| invalid(error.to_string()))
    }

    async fn history_window(
        &self,
        head: Head,
        request: HistoryRequest,
    ) -> Result<Snapshot, ReadError> {
        let mut page = self.history_page(request).await?;
        self.echo_client_message_ids(&mut page.messages).await;
        let older = page.older.is_some();
        let newer = page.newer.is_some();
        self.project_window(head, page, older, newer).await
    }

    async fn project_window(
        &self,
        head: Head,
        page: RawPage,
        older: bool,
        newer: bool,
    ) -> Result<Snapshot, ReadError> {
        if (page.history_version.is_some() && page.history_version != head.history_version)
            || page.lineage_id != head.lineage_id
        {
            return Err(unstable());
        }
        let after = self.read_head().await?;
        if after.history_version != head.history_version || after.lineage_id != head.lineage_id {
            return Err(unstable());
        }
        let mut rows = super::observe::synchronous("projection", || {
            self.rows(&page.messages, false, &page.pruned_reasoning)
        })?;
        let mut seen = HashSet::new();
        let mut last = None;
        let mut numbered = false;
        for row in &rows {
            if !seen.insert(row.mid.clone())
                || (row.ordinal.is_none() && numbered)
                || row
                    .ordinal
                    .is_some_and(|ordinal| last.is_some_and(|previous| ordinal <= previous))
            {
                return Err(invalid(
                    "Broca session.read returned overlapping or unordered identities",
                ));
            }
            if let Some(ordinal) = row.ordinal {
                last = Some(ordinal);
                numbered = true;
            }
        }
        self.mids.lock().expect("Broca mids").extend(seen);
        let resolved = self.resolved.lock().expect("Broca binding");
        for row in &mut rows {
            row.display["network"] = json!(resolved.network_at(row.written_at));
        }
        Ok(Snapshot {
            rows,
            head,
            entries: page.messages,
            pruned_reasoning: page.pruned_reasoning,
            older,
            newer,
        })
    }

    async fn numbered_window(
        &self,
        head: Head,
        from: u64,
        end: u64,
    ) -> Result<Snapshot, ReadError> {
        let mut next = from;
        let mut entries = Vec::new();
        let mut pruned_reasoning = Vec::new();
        let mut older = from > head.first_ordinal.unwrap_or(0);
        // A runner declaring `rich_ui_stamp` adds each stamped assistant entry's stamp
        // to the same read when asked; any other runner refuses the field, so it is
        // asked for only where declared.
        let stamped = self
            .describe()
            .await
            .is_some_and(|describe| describe.declares("rich_ui_stamp"));
        while next < end {
            let request = ReadRequest::range(next)
                .with_limit((end - next).min(u64::from(SOURCE_PAGE_LIMIT)))
                .with_max_bytes(2_097_152)
                .with_include_rich_ui(stamped);
            let value = self
                .remote_read(
                    ReadOp::Read,
                    serde_json::to_value(request).expect("read request serializes"),
                )
                .await?;
            let mut page: RawPage =
                serde_json::from_value(value).map_err(|error| invalid(error.to_string()))?;
            if (page.history_version.is_some() && page.history_version != head.history_version)
                || page.lineage_id != head.lineage_id
            {
                return Err(unstable());
            }
            // The requested ordinal window, not total transcript length, bounds the work.
            if page.next_from_ordinal.is_some_and(|cursor| cursor <= next) {
                return Err(invalid("Broca session.read repeated its cursor"));
            }
            page.messages.retain(|entry| {
                entry["ordinal"]
                    .as_u64()
                    .is_some_and(|ordinal| ordinal >= next && ordinal >= from && ordinal < end)
            });
            self.echo_client_message_ids(&mut page.messages).await;
            entries.extend(page.messages);
            pruned_reasoning.extend(page.pruned_reasoning);
            let Some(cursor) = page.next_from_ordinal else {
                break;
            };
            next = cursor;
        }
        if !older {
            if let Some(mid) = entries.first().and_then(|entry| entry["mid"].as_str()) {
                // Ordinal zero can still have unnumbered host history before it.
                older = !self
                    .history_page(HistoryRequest::before_mid(mid).with_limit(1))
                    .await
                    .map(|page| page.messages.is_empty())
                    // Unavailable host history must not hide the readable numbered page
                    // or claim that the phone has reached the transcript's beginning.
                    .unwrap_or(false);
            }
        }
        let newer = head.last_ordinal.is_some_and(|last| end <= last);
        self.project_window(
            head.clone(),
            RawPage {
                messages: entries,
                pruned_reasoning,
                next_from_ordinal: None,
                older: None,
                newer: None,
                history_version: head.history_version,
                lineage_id: head.lineage_id.clone(),
            },
            older,
            newer,
        )
        .await
    }

    async fn window_head(&self) -> Result<Head, ReadError> {
        self.refresh_binding().await?;
        let mut head = self.read_head().await?;
        if head.last_ordinal.is_none() {
            // Older heads may omit the newest ordinal; the native tail is still bounded.
            let request = ReadRequest::tail().with_limit(1).with_max_bytes(2_097_152);
            let value = self
                .remote_read(
                    ReadOp::Read,
                    serde_json::to_value(request).expect("read request serializes"),
                )
                .await?;
            let page: RawPage =
                serde_json::from_value(value).map_err(|error| invalid(error.to_string()))?;
            if page.lineage_id != head.lineage_id
                || (page.history_version.is_some() && page.history_version != head.history_version)
            {
                return Err(unstable());
            }
            head.last_ordinal = page
                .messages
                .last()
                .and_then(|entry| entry["ordinal"].as_u64());
        }
        Ok(head)
    }

    async fn anchor_entry(&self, head: &Head, anchor: &Anchor) -> Result<Option<Value>, ReadError> {
        let mid = match anchor {
            Anchor::Mid(mid) => mid.clone(),
            Anchor::Cursor(cursor) => {
                let cursor: Cursor = serde_json::from_str(cursor).map_err(|_| expired())?;
                if cursor.history_version != head.history_version
                    || (cursor.incarnation, cursor.lineage_id) != log_identity(head)
                {
                    return Err(expired());
                }
                cursor.mid
            }
            _ => return Ok(None),
        };
        let page = self
            .history_page(HistoryRequest::from_mid(&mid).with_limit(1))
            .await?;
        let older = page.older.is_some();
        let newer = page.newer.is_some();
        let snapshot = self
            .project_window(head.clone(), page, older, newer)
            .await?;
        snapshot
            .entries
            .into_iter()
            .next()
            .filter(|entry| entry["mid"] == mid)
            .map(Some)
            .ok_or_else(expired)
    }

    fn observe(&self, envelope: Value) -> bool {
        if self.retired.load(Ordering::Acquire) {
            return false;
        }
        // A frame that carries no live event, such as the OpenCode runner's send status
        // (`runner_event: "send_accepted"`) or a run's held-call status (`unit: {type:
        // status}`), is skipped and keeps the feed; a control one still wakes the
        // transcript. A frame whose event is malformed still ends the feed.
        if envelope.is_object() && !carries_live_event(&envelope) {
            if envelope["kind"] == "control" {
                self.bump();
            }
            return true;
        }
        let Some(mut normalized) = normalize(envelope) else {
            return false;
        };
        let event = &mut normalized["event"];
        let name = event["type"].as_str().unwrap_or_default().to_string();
        if matches!(name.as_str(), "text_delta" | "reasoning_delta") {
            // An explicit runner mid can precede its durable message, including on
            // attach replay. Only legacy provider ids need the known-transcript check;
            // never infer their mapping from message order or a run id.
            let id = event
                .get("mid")
                .or_else(|| event.get("message_id"))
                .or_else(|| event.get("messageId"))
                .or_else(|| event.get("messageID"))
                .and_then(Value::as_str);
            let matches_mid = event.get("mid").and_then(Value::as_str).is_some()
                || id.is_some_and(|id| self.mids.lock().expect("Broca mids").contains(id));
            if !matches_mid {
                return true;
            }
            event["mid"] = json!(id);
            if event.get("delta").is_none() {
                event["delta"] = event["text"].clone();
            }
        }
        if normalized["kind"] == "control" {
            if matches!(name.as_str(), "run_started" | "run_finished" | "run_paused") {
                // A control event wakes the reader; only the next durable head
                // can supply a timestamp, never the wall clock of this observer.
                *self.activity.lock().expect("Broca activity") = None;
            }
            self.bump();
        }
        if let Some(input) = display_events::map(&normalized) {
            self.display_input(input);
        }
        true
    }
}

impl Drop for BrocaSource {
    fn drop(&mut self) {
        if let Some(feed) = self.feed.get_mut().take() {
            feed.task.abort();
        }
    }
}

pub struct SubscriptionLease {
    source: Arc<BrocaSource>,
    users: watch::Sender<usize>,
    pub events: broadcast::Receiver<DisplayInput>,
}

impl SubscriptionLease {
    pub fn source(&self) -> &Arc<BrocaSource> {
        &self.source
    }
}

impl Drop for SubscriptionLease {
    fn drop(&mut self) {
        self.users.send_modify(|users| *users -= 1);
    }
}

async fn pump(
    source: Arc<BrocaSource>,
    mut stream: Box<dyn EventStream>,
    mut users: watch::Receiver<usize>,
) {
    let mut deadline = None;
    loop {
        let count = *users.borrow_and_update();
        if count == 0 {
            deadline.get_or_insert_with(|| tokio::time::Instant::now() + SUBSCRIPTION_LINGER);
        } else {
            deadline = None;
        }
        let linger_elapsed = tokio::select! {
            biased;
            changed = users.changed() => { if changed.is_ok() { continue; } else { false } }
            _ = async { match deadline { Some(at) => tokio::time::sleep_until(at).await, None => std::future::pending().await } } => true,
            event = stream.next() => match event {
                Ok(Some(event)) => { if source.observe(event) { continue; } false },
                Ok(None) | Err(_) => false,
            }
        };
        // Serialize linger expiry with acquisition so a reconnect at the deadline
        // cannot receive a lease for a feed that is already being detached.
        let _feed = source.feed.lock().await;
        if linger_elapsed && *users.borrow() != 0 {
            continue;
        }
        source.lost();
        break;
    }
}

#[derive(Deserialize)]
struct RawPage {
    messages: Vec<Value>,
    #[serde(default)]
    pruned_reasoning: Vec<cortexkit_role_llm_runner::archive_prunes_reasoning::PrunedReasoning>,
    #[serde(default, alias = "nextFromOrdinal")]
    next_from_ordinal: Option<u64>,
    #[serde(default)]
    older: Option<String>,
    #[serde(default)]
    newer: Option<String>,
    lineage_id: Option<String>,
    history_version: Option<u64>,
}

struct Snapshot {
    rows: Vec<Row>,
    head: Head,
    entries: Vec<Value>,
    pruned_reasoning: Vec<cortexkit_role_llm_runner::archive_prunes_reasoning::PrunedReasoning>,
    older: bool,
    newer: bool,
}

#[derive(Deserialize, Serialize)]
struct Cursor {
    mid: String,
    after: bool,
    history_version: Option<u64>,
    /// Bound only when the head carries no `incarnation`; see [`log_identity`].
    lineage_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    incarnation: Option<String>,
}

/// What a cursor binds besides the history counter: the log's incarnation when the
/// runner reports one, which a compaction cut keeps and a recreated log changes, and
/// otherwise the lineage, which a cut also changes.
fn log_identity(head: &Head) -> (Option<String>, Option<String>) {
    match &head.incarnation {
        Some(incarnation) => (Some(incarnation.clone()), None),
        None => (None, head.lineage_id.clone()),
    }
}

impl Snapshot {
    fn page(&self, mut start: usize, end: usize) -> HistoryPage {
        if self.rows[start..end]
            .iter()
            .any(|row| row.ordinal.is_some())
        {
            // A history page must not mix unnumbered rows with numbered rows.
            start += self.rows[start..end]
                .iter()
                .position(|row| row.ordinal.is_some())
                .unwrap_or(0);
        }
        HistoryPage {
            rows: self.rows[start..end].to_vec(),
            older: ((start > 0 || self.older) && start < end).then(|| self.cursor(start, false)),
            newer: ((end < self.rows.len() || self.newer) && end > start)
                .then(|| self.cursor(end - 1, true)),
            history_version: self.head.history_version,
            lineage_id: self.head.lineage_id.clone(),
        }
    }

    fn cursor(&self, index: usize, after: bool) -> String {
        let (incarnation, lineage_id) = log_identity(&self.head);
        serde_json::to_string(&Cursor {
            mid: self.rows[index].mid.clone(),
            after,
            history_version: self.head.history_version,
            lineage_id,
            incarnation,
        })
        .expect("Broca cursor serializes")
    }
}

#[async_trait]
impl TranscriptSource for BrocaSource {
    fn harness(&self) -> &'static str {
        match self
            .resolved
            .lock()
            .expect("Broca binding")
            .harness
            .as_str()
        {
            "opencode" => "opencode",
            "pi" => "pi",
            _ => "broca",
        }
    }
    async fn head(&self) -> Result<Head, ReadError> {
        self.refresh_binding().await?;
        self.read_head().await
    }
    async fn newest(&self, limit: u32) -> Result<HistoryPage, ReadError> {
        let head = self.window_head().await?;
        let snapshot = if let Some(last) = head.last_ordinal {
            let end = last.saturating_add(1);
            let from = end
                .saturating_sub(u64::from(limit))
                .max(head.first_ordinal.unwrap_or(0));
            self.numbered_window(head, from, end).await?
        } else {
            self.history_window(head, HistoryRequest::newest().with_limit(u64::from(limit)))
                .await?
        };
        Ok(snapshot.page(0, snapshot.rows.len()))
    }
    async fn older(&self, anchor: &Anchor, limit: u32) -> Result<HistoryPage, ReadError> {
        let head = self.window_head().await?;
        let after = match anchor {
            Anchor::Cursor(cursor) => {
                serde_json::from_str::<Cursor>(cursor)
                    .map_err(|_| expired())?
                    .after
            }
            _ => false,
        };
        let entry = self.anchor_entry(&head, anchor).await?;
        let ordinal = match anchor {
            Anchor::Ordinal(ordinal) => Some(*ordinal),
            _ => entry.as_ref().and_then(|entry| entry["ordinal"].as_u64()),
        };
        let snapshot = if let Some(ordinal) = ordinal.filter(|ordinal| {
            *ordinal > head.first_ordinal.unwrap_or(0)
                || (after && Some(*ordinal) == head.first_ordinal)
        }) {
            if head.last_ordinal.is_none_or(|last| ordinal > last) {
                return Err(expired());
            }
            let (from, end) = if after {
                let from = ordinal.saturating_add(1);
                (
                    from,
                    from.saturating_add(u64::from(limit))
                        .min(head.last_ordinal.unwrap().saturating_add(1)),
                )
            } else {
                (
                    ordinal
                        .saturating_sub(u64::from(limit))
                        .max(head.first_ordinal.unwrap_or(0)),
                    ordinal,
                )
            };
            self.numbered_window(head, from, end).await?
        } else {
            let request = match anchor {
                Anchor::Ordinal(ordinal) => HistoryRequest::before_ordinal(*ordinal),
                Anchor::Newest => HistoryRequest::newest(),
                _ => {
                    let mid = entry
                        .as_ref()
                        .and_then(|entry| entry["mid"].as_str())
                        .ok_or_else(expired)?;
                    if after {
                        HistoryRequest::from_mid(mid)
                    } else {
                        HistoryRequest::before_mid(mid)
                    }
                }
            };
            self.history_window(
                head,
                request.with_limit(u64::from(limit) + u64::from(after)),
            )
            .await?
        };
        let start = usize::from(
            after
                && entry
                    .as_ref()
                    // Skip the after cursor's anchor by mid, even if client_message_id was added to the fresh page.
                    .is_some_and(|entry| {
                        snapshot
                            .entries
                            .first()
                            .is_some_and(|first| first["mid"] == entry["mid"])
                    }),
        );
        Ok(snapshot.page(start, snapshot.rows.len()))
    }
    async fn newer(&self, from_mid: &str, limit: u32) -> Result<HistoryPage, ReadError> {
        let head = self.window_head().await?;
        let (incarnation, lineage_id) = log_identity(&head);
        let cursor = serde_json::to_string(&Cursor {
            mid: from_mid.into(),
            after: true,
            history_version: head.history_version,
            lineage_id,
            incarnation,
        })
        .expect("Broca cursor serializes");
        self.older(&Anchor::Cursor(cursor), limit).await
    }
    async fn around(&self, mid: &str, limit: u32) -> Result<Option<Positioned>, ReadError> {
        // The message is found by its id through the runner's history, one row.
        if self.describe().await.is_some_and(|describe| {
            !describe.declares("host_history") && !describe.declares("history_display")
        }) {
            return Err(thalamus_app_reader::source::unsupported("aroundMessageId"));
        }
        let head = self.window_head().await?;
        let entry = match self.anchor_entry(&head, &Anchor::Mid(mid.into())).await {
            Ok(entry) => entry,
            // The runner knows no such message, or the one it found isn't this one.
            Err(error) if matches!(error.code, "unknown_mid" | "cursor_expired") => None,
            Err(error) => return Err(error),
        };
        let first = head.first_ordinal.unwrap_or(0);
        let (Some(ordinal), Some(last)) = (
            entry.and_then(|entry| entry["ordinal"].as_u64()),
            head.last_ordinal,
        ) else {
            return Ok(None);
        };
        // A message below this history line's first ordinal, or not yet numbered, is not
        // in this version of the transcript.
        if ordinal < first || ordinal > last {
            return Ok(None);
        }
        let from = ordinal.saturating_sub(u64::from(limit)).max(first);
        let end = ordinal
            .saturating_add(u64::from(limit))
            .saturating_add(1)
            .min(last.saturating_add(1));
        let snapshot = self.numbered_window(head, from, end).await?;
        Ok(Some(Positioned {
            page: snapshot.page(0, snapshot.rows.len()),
            anchor: Some(ordinal),
            newest: Some(last),
        }))
    }
    async fn after(&self, ordinal: u64, limit: u32) -> Result<Positioned, ReadError> {
        let head = self.window_head().await?;
        let newest = head.last_ordinal;
        let from = ordinal
            .saturating_add(1)
            .max(head.first_ordinal.unwrap_or(0));
        let Some(last) = newest.filter(|last| from <= *last && limit > 0) else {
            return Ok(Positioned {
                page: HistoryPage {
                    rows: Vec::new(),
                    older: None,
                    newer: None,
                    history_version: head.history_version,
                    lineage_id: head.lineage_id.clone(),
                },
                anchor: None,
                newest,
            });
        };
        let end = from
            .saturating_add(u64::from(limit))
            .min(last.saturating_add(1));
        let snapshot = self.numbered_window(head, from, end).await?;
        Ok(Positioned {
            page: snapshot.page(0, snapshot.rows.len()),
            anchor: None,
            newest,
        })
    }
    async fn exact(&self, anchor: &Anchor) -> Result<Option<Row>, ReadError> {
        let head = self.window_head().await?;
        let entry = self.anchor_entry(&head, anchor).await?;
        let ordinal = match anchor {
            Anchor::Ordinal(ordinal) => Some(*ordinal),
            _ => entry.as_ref().and_then(|entry| entry["ordinal"].as_u64()),
        };
        let snapshot = if let Some(ordinal) =
            ordinal.filter(|ordinal| *ordinal >= head.first_ordinal.unwrap_or(0))
        {
            let end = ordinal
                .saturating_add(u64::from(SOURCE_PAGE_LIMIT))
                .min(head.last_ordinal.unwrap_or(ordinal).saturating_add(1));
            self.numbered_window(head, ordinal, end).await?
        } else if let Some(ordinal) = ordinal {
            self.history_window(
                head,
                HistoryRequest::from_ordinal(ordinal).with_limit(u64::from(SOURCE_PAGE_LIMIT)),
            )
            .await?
        } else if let Some(entry) = entry {
            self.history_window(
                head,
                HistoryRequest::from_mid(entry["mid"].as_str().ok_or_else(expired)?)
                    .with_limit(u64::from(SOURCE_PAGE_LIMIT)),
            )
            .await?
        } else {
            return Ok(None);
        };
        if snapshot.entries.is_empty() {
            return Ok(None);
        }
        // Start result pairing at the selected message, as the full-message read
        // does, so an older unanswered call cannot consume an id-less result.
        let mut rows = self.rows(&snapshot.entries, true, &snapshot.pruned_reasoning)?;
        let mut row = rows.remove(0);
        if let Some(reason) = row
            .display
            .get("fullContentUnavailable")
            .and_then(Value::as_str)
        {
            return Err(ReadError::new("full_content_unavailable", reason));
        }
        let resolved = self.resolved.lock().expect("Broca binding");
        row.display["network"] = json!(resolved.network_at(row.written_at));
        Ok(Some(row))
    }
    async fn numbered_claim_anchor(&self, mid: &str) -> bool {
        let request = HistoryRequest::from_mid(mid)
            .with_limit(1)
            .with_form(HistoryForm::Raw);
        let Ok(value) = self
            .remote_read(
                ReadOp::History,
                serde_json::to_value(request).expect("history request serializes"),
            )
            .await
        else {
            return false;
        };
        let Ok(page) = serde_json::from_value::<RawPage>(value) else {
            return false;
        };
        page.messages
            .first()
            .is_some_and(|entry| entry["mid"] == mid && entry["ordinal"].as_u64().is_some())
    }
    fn changes(&self) -> watch::Receiver<u64> {
        self.changes.subscribe()
    }
    fn activity(&self) -> Option<(&'static str, i64)> {
        *self.activity.lock().expect("Broca activity")
    }
    fn activity_feed_live(&self) -> bool {
        self.feed_live.load(Ordering::Acquire)
    }
}

/// The unit names older Broca builds sent in place of a typed live event, with the
/// event type each stands for.
const LEGACY_UNIT_EVENTS: [(&str, &str); 7] = [
    ("TextDelta", "text_delta"),
    ("ReasoningDelta", "reasoning_delta"),
    ("DisplayGap", "display_gap"),
    ("DisplayReset", "display_reset"),
    ("RunStarted", "run_started"),
    ("RunFinished", "run_finished"),
    ("RunPaused", "run_paused"),
];

/// Whether a subscription frame carries a live event: a typed `event`, or, from an older
/// Broca, a unit named for one. A unit of any other type (a run's held-call `status`,
/// say) is a durable record with no live event, so it never reaches the display.
fn carries_live_event(envelope: &Value) -> bool {
    if envelope.get("event").is_some() {
        return true;
    }
    let unit = &envelope["unit"];
    let name = unit
        .get("type")
        .or_else(|| unit.get("kind"))
        .and_then(Value::as_str);
    LEGACY_UNIT_EVENTS
        .iter()
        .any(|(legacy, _)| Some(*legacy) == name)
}

fn normalize(mut envelope: Value) -> Option<Value> {
    envelope.as_object()?;
    if !carries_live_event(&envelope) {
        return None;
    }
    if envelope.get("event").is_none() {
        envelope["event"] = envelope["unit"].clone();
    }
    let event = &mut envelope["event"];
    event.as_object()?;
    let name = event
        .get("type")
        .or_else(|| event.get("kind"))
        .and_then(Value::as_str)
        .unwrap_or_default();
    let typed = LEGACY_UNIT_EVENTS
        .iter()
        .find(|(legacy, _)| *legacy == name)
        .map_or(name, |(_, typed)| typed)
        .to_owned();
    event["type"] = json!(typed);
    Some(envelope)
}

fn strings(value: &Value) -> Option<Vec<String>> {
    value
        .as_array()?
        .iter()
        .map(|item| item.as_str().map(str::to_string))
        .collect()
}

/// Decide what replies say about the app's send to this session. This is the one
/// place that decides it.
///
/// Thalamus refusing sends to the session itself (`thalamus_refuses`) wins: the
/// app may not send, whatever the runner grants. Otherwise the contract's
/// `HeadMeta::sender_grant` reads the head against the runner's `role.describe`.
/// Thalamus reads the head as itself, and it's the sender the app's messages go
/// through, so the head's `sender` is the app's grant. A missing `sender` means no
/// grant only when the runner declares the `head_sender` group. Without the
/// group, an older runner's silence is unknown.
///
/// `describe` is `None` when the runner's `role.describe` couldn't be read. That
/// leaves no group to read, so a missing `sender` stays unknown, never "no grant".
pub(crate) fn send_grant(
    head: &cortexkit_role_llm_runner::read::HeadMeta,
    describe: Option<&RoleDescribe>,
    thalamus_refuses: bool,
) -> SendGrant {
    if thalamus_refuses {
        return SendGrant::MayNotSend;
    }
    let no_groups = RoleDescribe::default();
    match head.sender_grant(describe.unwrap_or(&no_groups)) {
        SenderGrant::Granted(sender) => match serde_json::to_value(sender) {
            Ok(Value::Object(sender)) => SendGrant::Granted(sender),
            _ => SendGrant::Unknown,
        },
        SenderGrant::NoGrant => SendGrant::MayNotSend,
        // `SenderGrant::Unknown`, and any outcome a later contract adds.
        _ => SendGrant::Unknown,
    }
}
fn activity_for(state: Option<&str>) -> Option<&'static str> {
    match state {
        Some("active" | "running" | "pending" | "queued" | "paused") => Some("busy"),
        Some("idle" | "completed" | "interrupted" | "error" | "cancelled") => Some("idle"),
        _ => None,
    }
}
fn invalid(message: impl Into<String>) -> ReadError {
    ReadError::new("invalid_provider_reply", message)
}
fn unstable() -> ReadError {
    ReadError::new(
        "observation_unstable",
        "Broca history changed during session.read",
    )
}
fn expired() -> ReadError {
    ReadError::new("cursor_expired", "Broca transcript anchor no longer exists")
}

#[cfg(test)]
mod tests {
    mod contract_0748_1101;
    mod held;
    mod held_status_1029;
    mod live_frames;
    mod media_1030;
    mod provider_fallback_1028;
    mod pruned_reasoning;
    mod rich_ui;
    mod rich_ui_stamp_1028;
    mod service_tier_1101;
    mod session_change_1030;
    mod subscribe_flatten_1028;
    mod tool_outage_1027;
    mod turn_system_1101;

    use super::super::resolve::{Entorhinal, Network, NetworkChange};
    use super::*;
    use std::sync::atomic::{AtomicU64, AtomicUsize};
    use thalamus_app_reader::source::TranscriptReader;
    use tokio::sync::mpsc;

    struct FakeRoute {
        entries: Mutex<Vec<Value>>,
        calls: Mutex<Vec<Value>>,
        senders: Mutex<Vec<mpsc::Sender<Result<Value, ReadError>>>>,
        attaches: AtomicUsize,
        detaches: Arc<AtomicUsize>,
        history: AtomicU64,
        lineage: Mutex<String>,
        unavailable: AtomicBool,
        stuck: AtomicBool,
        updated_at: AtomicU64,
        run_state: Mutex<Value>,
        /// Members merged into every `session.head` answer, such as `model` or `incarnation`.
        head_extra: Mutex<serde_json::Map<String, Value>>,
        /// The `role.describe` answer, or `None` to refuse the call.
        describe: Mutex<Option<Value>>,
        history_replies: Mutex<HashMap<u64, Result<Value, ReadError>>>,
        anchor_replies: Mutex<HashMap<String, Result<Value, ReadError>>>,
        read_entries: AtomicUsize,
    }

    /// A `role.describe` answer that passes the contract's check, declaring `groups`.
    fn describe_with(groups: &[&str]) -> Value {
        use cortexkit_role_llm_runner::{describe::Major, ops, PROVIDES, REQUIRED_OPS};
        let mut served: Vec<String> = REQUIRED_OPS.iter().map(|op| op.to_string()).collect();
        served.push(ops::SESSION_HEAD.into());
        if groups.contains(&"history_display") {
            served.push(ops::SESSION_HISTORY.into());
        }
        if groups.contains(&"rich_ui_stamp") && !served.iter().any(|op| op == ops::SESSION_READ) {
            served.push(ops::SESSION_READ.into());
        }
        serde_json::to_value(
            RoleDescribe::new(vec![Major::new(PROVIDES, served, "alpha")], "fake-broca")
                .with_capabilities(groups.iter().map(|group| group.to_string()).collect())
                .with_session_capabilities_from("baseline"),
        )
        .unwrap()
    }

    fn raw_history(page: &Value, params: &Value) -> Result<Value, ReadError> {
        let entries = page["messages"].as_array().expect("raw fixture messages");
        let limit = params["limit"].as_u64().unwrap_or(100) as usize;
        let locate = |mid: &str| {
            entries
                .iter()
                .position(|entry| entry["mid"] == mid)
                .ok_or_else(expired)
        };
        let (start, end) = if let Some(mid) = params["from_mid"].as_str() {
            let start = locate(mid)?;
            (start, (start + limit).min(entries.len()))
        } else if let Some(ordinal) = params["from_ordinal"].as_u64() {
            let start = entries
                .iter()
                .position(|entry| entry["ordinal"] == ordinal)
                .ok_or_else(expired)?;
            (start, (start + limit).min(entries.len()))
        } else {
            let end = if let Some(mid) = params["before_mid"].as_str() {
                locate(mid)?
            } else if let Some(ordinal) = params["before_ordinal"].as_u64() {
                entries
                    .iter()
                    .position(|entry| entry["ordinal"] == ordinal)
                    .ok_or_else(expired)?
            } else {
                entries.len()
            };
            (end.saturating_sub(limit), end)
        };
        Ok(
            json!({"messages":entries[start..end], "older":(start > 0).then_some("older"),
            "newer":(end < entries.len()).then_some("newer"),
            "history_version":page["history_version"], "lineage_id":page["lineage_id"]}),
        )
    }

    fn entry(mid: &str, ordinal: Option<u64>, at: i64) -> Value {
        json!({"mid":mid, "ordinal":ordinal, "created_at_ms":at, "message":{"role":"assistant", "content":[{"type":"text", "text":mid}]}})
    }

    fn resolved() -> Resolved {
        Resolved {
            reference: SessionRef {
                runner: "broca".into(),
                session: "alfonso:s1".into(),
            },
            harness: "broca".into(),
            project_root: "/workspace/project".into(),
            network: Network::No,
            network_history: vec![
                NetworkChange {
                    network: Network::Yes,
                    since_ms: 700,
                },
                NetworkChange {
                    network: Network::No,
                    since_ms: 710,
                },
            ],
        }
    }

    impl FakeRoute {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                entries: Mutex::new(vec![
                    entry("old-a", None, 699),
                    entry("old-b", None, 700),
                    entry("m20", Some(20), 705),
                    entry("m21", Some(21), 710),
                    entry("m22", Some(22), 720),
                ]),
                calls: Mutex::new(Vec::new()),
                senders: Mutex::new(Vec::new()),
                attaches: AtomicUsize::new(0),
                detaches: Arc::new(AtomicUsize::new(0)),
                history: AtomicU64::new(7),
                lineage: Mutex::new("cut-a".into()),
                unavailable: AtomicBool::new(false),
                stuck: AtomicBool::new(false),
                updated_at: AtomicU64::new(730),
                run_state: Mutex::new(json!({"run_id":"r1", "state":"active"})),
                head_extra: Mutex::new(serde_json::Map::new()),
                describe: Mutex::new(Some(describe_with(&[]))),
                history_replies: Mutex::new(HashMap::new()),
                anchor_replies: Mutex::new(HashMap::new()),
                read_entries: AtomicUsize::new(0),
            })
        }
        async fn emit(&self, value: Value) {
            let sender = self.senders.lock().unwrap().last().unwrap().clone();
            sender.send(Ok(value)).await.unwrap();
        }
    }

    #[async_trait]
    impl BrocaRoute for FakeRoute {
        async fn read(&self, op: ReadOp, params: Value) -> Result<Value, ReadError> {
            let request: Value = serde_json::from_slice(&body(op, params.clone())).unwrap();
            self.calls.lock().unwrap().push(request.clone());
            if self.unavailable.load(Ordering::Relaxed) {
                return Err(ReadError::new("provider_unavailable", "Broca route lost"));
            }
            match request["method"].as_str().unwrap() {
                "session.head" => {
                    let first = self
                        .entries
                        .lock()
                        .unwrap()
                        .iter()
                        .find_map(|entry| entry["ordinal"].as_u64())
                        .unwrap_or(20);
                    let mut head = json!({"first_ordinal":first, "history_version":self.history.load(Ordering::Relaxed), "lineage_id":*self.lineage.lock().unwrap(),
                    "cut":{"mid":"m19", "digest":"0000000000000000000000000000000000000000000000000000000000000000", "written_at":699},
                    "updated_at":self.updated_at.load(Ordering::Relaxed), "last_run_state":*self.run_state.lock().unwrap(),
                    "input":{"attachments":"yes", "modalities":["image", "pdf"]}});
                    // `u64::MAX` omits the required update time for a malformed-head test.
                    if self.updated_at.load(Ordering::Relaxed) == u64::MAX {
                        head.as_object_mut().unwrap().remove("updated_at");
                    }
                    for (key, value) in self.head_extra.lock().unwrap().iter() {
                        head[key] = value.clone();
                    }
                    Ok(head)
                }
                "run.status" => Ok(json!({"state":"active"})),
                "role.describe" => {
                    self.describe.lock().unwrap().clone().ok_or_else(|| {
                        ReadError::new("provider_unavailable", "role.describe failed")
                    })
                }
                "session.read" => {
                    assert_eq!(params["max_bytes"], 2_097_152);
                    assert!(params.get("session").is_none());
                    let entries = self.entries.lock().unwrap();
                    let from = params["from_ordinal"].as_u64().unwrap_or_else(|| {
                        entries
                            .iter()
                            .rev()
                            .find_map(|entry| entry["ordinal"].as_u64())
                            .unwrap_or(0)
                    });
                    let limit = params["limit"].as_u64().unwrap_or(100).min(2) as usize;
                    let selected: Vec<_> = entries
                        .iter()
                        .filter(|entry| {
                            entry["ordinal"]
                                .as_u64()
                                .map_or(from == 0, |ordinal| ordinal >= from)
                        })
                        .collect();
                    let next = selected
                        .get(limit)
                        .and_then(|entry| entry["ordinal"].as_u64());
                    self.read_entries
                        .fetch_add(selected.len().min(limit), Ordering::Relaxed);
                    Ok(
                        json!({"messages":selected.into_iter().take(limit).collect::<Vec<_>>(), "next_from_ordinal":if self.stuck.load(Ordering::Relaxed) { Some(from) } else { next },
                        "history_version":self.history.load(Ordering::Relaxed), "lineage_id":*self.lineage.lock().unwrap()}),
                    )
                }
                "session.history" if params["form"] != "display" => {
                    if let Some(mid) = params["from_mid"]
                        .as_str()
                        .or_else(|| params["before_mid"].as_str())
                    {
                        if let Some(reply) = self.anchor_replies.lock().unwrap().get(mid) {
                            return reply.clone();
                        }
                    }
                    let entries = self.entries.lock().unwrap();
                    let limit = params["limit"].as_u64().unwrap_or(100) as usize;
                    let find_mid = |mid: &str| {
                        entries
                            .iter()
                            .position(|entry| entry["mid"] == mid)
                            .ok_or_else(expired)
                    };
                    let (start, end) = if let Some(mid) = params["from_mid"].as_str() {
                        let start = find_mid(mid)?;
                        (start, (start + limit).min(entries.len()))
                    } else if let Some(ordinal) = params["from_ordinal"].as_u64() {
                        let start = entries
                            .iter()
                            .position(|entry| entry["ordinal"] == ordinal)
                            .ok_or_else(expired)?;
                        (start, (start + limit).min(entries.len()))
                    } else {
                        let end = if let Some(mid) = params["before_mid"].as_str() {
                            find_mid(mid)?
                        } else if let Some(ordinal) = params["before_ordinal"].as_u64() {
                            entries
                                .iter()
                                .position(|entry| entry["ordinal"] == ordinal)
                                .ok_or_else(expired)?
                        } else {
                            entries.len()
                        };
                        (end.saturating_sub(limit), end)
                    };
                    Ok(
                        json!({"messages":entries[start..end], "older":(start > 0).then_some("older"),
                        "newer":(end < entries.len()).then_some("newer"),
                        "history_version":self.history.load(Ordering::Relaxed), "lineage_id":*self.lineage.lock().unwrap()}),
                    )
                }
                "session.history" => {
                    let from = params["from_ordinal"].as_u64().unwrap();
                    let entries = self.entries.lock().unwrap();
                    let count = entries
                        .iter()
                        .filter(|entry| entry["ordinal"].as_u64().is_some_and(|n| n >= from))
                        .take(params["limit"].as_u64().unwrap() as usize)
                        .count();
                    assert_eq!(
                        params,
                        json!({"from_ordinal":from, "limit":count, "form":"display"})
                    );
                    let replies = self.history_replies.lock().unwrap();
                    if let Some(reply) = replies.get(&from) {
                        reply.clone()
                    } else {
                        let mut messages: Vec<_> = replies
                            .values()
                            .filter_map(|reply| reply.as_ref().ok())
                            .filter_map(|page| page["messages"].as_array())
                            .flatten()
                            .filter(|entry| {
                                entry["ordinal"]
                                    .as_u64()
                                    .is_some_and(|ordinal| ordinal >= from)
                            })
                            .cloned()
                            .collect();
                        messages.sort_by_key(|entry| entry["ordinal"].as_u64());
                        messages.truncate(count);
                        Ok(
                            json!({"messages":messages, "history_version":self.history.load(Ordering::Relaxed), "lineage_id":*self.lineage.lock().unwrap()}),
                        )
                    }
                }
                method => Err(ReadError::new(
                    "scope_owner_mismatch",
                    format!("observer cannot call {method}"),
                )),
            }
        }
        async fn subscribe(&self) -> Result<Box<dyn EventStream>, ReadError> {
            self.attaches.fetch_add(1, Ordering::Relaxed);
            let (sender, receiver) = mpsc::channel(16);
            self.senders.lock().unwrap().push(sender);
            Ok(Box::new(FakeEvents {
                receiver,
                detaches: self.detaches.clone(),
            }))
        }
    }

    struct FakeEvents {
        receiver: mpsc::Receiver<Result<Value, ReadError>>,
        detaches: Arc<AtomicUsize>,
    }
    #[async_trait]
    impl EventStream for FakeEvents {
        async fn next(&mut self) -> Result<Option<Value>, ReadError> {
            self.receiver.recv().await.transpose()
        }
    }
    impl Drop for FakeEvents {
        fn drop(&mut self) {
            self.detaches.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[tokio::test]
    async fn newest_older_newer_and_exact_are_exclusive_across_the_boundary() {
        let route = FakeRoute::new();
        let source = BrocaSource::new(resolved(), route);
        let newest = source.newest(2).await.unwrap();
        assert_eq!(
            newest
                .rows
                .iter()
                .map(|row| row.mid.as_str())
                .collect::<Vec<_>>(),
            ["m21", "m22"]
        );
        let older = source
            .older(&Anchor::Cursor(newest.older.unwrap()), 10)
            .await
            .unwrap();
        assert_eq!(
            older
                .rows
                .iter()
                .map(|row| row.mid.as_str())
                .collect::<Vec<_>>(),
            ["m20"]
        );
        let history = source
            .older(&Anchor::Cursor(older.older.unwrap()), 10)
            .await
            .unwrap();
        assert_eq!(
            history
                .rows
                .iter()
                .map(|row| row.mid.as_str())
                .collect::<Vec<_>>(),
            ["old-a", "old-b"]
        );
        assert!(history.older.is_none());
        assert_eq!(history.rows[0].display["network"], "unknown");
        assert_eq!(history.rows[1].display["network"], "yes");
        let delta = source.newer("m20", 1).await.unwrap();
        assert_eq!(delta.rows[0].mid, "m21");
        assert_eq!(delta.rows[0].display["network"], "no");
        let continuation = source
            .older(&Anchor::Cursor(delta.newer.unwrap()), 1)
            .await
            .unwrap();
        assert_eq!(continuation.rows[0].mid, "m22");
        assert!(continuation.newer.is_none());
        assert!(source.newer("m22", 1).await.unwrap().rows.is_empty());
        assert_eq!(
            source
                .exact(&Anchor::Ordinal(20))
                .await
                .unwrap()
                .unwrap()
                .mid,
            "m20"
        );
        assert_eq!(
            source
                .older(&Anchor::Mid("old-a".into()), 1)
                .await
                .unwrap()
                .rows
                .len(),
            0
        );
        assert_eq!(
            source
                .older(&Anchor::Mid("missing".into()), 1)
                .await
                .unwrap_err()
                .code,
            "cursor_expired"
        );
    }

    /// A page around a message reads it and its numbered neighbours in one bounded read;
    /// pages after an ordinal walk forward to the newest message. A message the runner
    /// doesn't know, or one outside the numbered history, is not in this version.
    #[tokio::test]
    async fn pages_open_around_a_message_and_walk_forward() {
        let route = FakeRoute::new();
        *route.describe.lock().unwrap() = Some(describe_with(&["history_display"]));
        let source = BrocaSource::new(resolved(), route.clone());
        let mids = |page: &HistoryPage| {
            page.rows
                .iter()
                .map(|row| row.mid.clone())
                .collect::<Vec<_>>()
        };
        let around = source.around("m21", 1).await.unwrap().unwrap();
        assert_eq!((around.anchor, around.newest), (Some(21), Some(22)));
        assert_eq!(mids(&around.page), ["m20", "m21", "m22"]);
        let alone = source.around("m22", 0).await.unwrap().unwrap();
        assert_eq!(mids(&alone.page), ["m22"]);
        assert!(source.around("never-written", 1).await.unwrap().is_none());
        assert!(
            source.around("old-a", 1).await.unwrap().is_none(),
            "unnumbered"
        );
        route.anchor_replies.lock().unwrap().insert(
            "gone".into(),
            Err(ReadError::new("unknown_mid", "no such message")),
        );
        assert!(source.around("gone", 1).await.unwrap().is_none());
        assert_eq!(mids(&source.after(20, 1).await.unwrap().page), ["m21"]);
        assert_eq!(
            mids(&source.after(20, 5).await.unwrap().page),
            ["m21", "m22"]
        );
        assert!(source.after(22, 5).await.unwrap().page.rows.is_empty());

        // On the wire: the anchor's ordinal, both directions' next positions, the end.
        let reader = TranscriptReader::default();
        let around = reader
            .read(
                Some(source.as_ref()),
                json!({"session":"s1", "aroundMessageId":"m21", "limit":0}),
            )
            .await
            .unwrap();
        assert_eq!(around["anchorOrdinal"], 21, "{around}");
        assert_eq!(around["messages"][0]["messageId"], "m21");
        assert_eq!(around["nextBeforeOrdinal"], 21, "{around}");
        assert_eq!(around["nextAfterOrdinal"], 21, "{around}");
        assert_eq!(around["version"], "history:7:lineage:cut-a");
        let newer = reader
            .read(
                Some(source.as_ref()),
                json!({"session":"s1", "afterOrdinal":21, "limit":10}),
            )
            .await
            .unwrap();
        assert_eq!(newer["messages"][0]["messageId"], "m22");
        assert_eq!(newer["reachedNewest"], true, "{newer}");
        assert!(newer.get("nextAfterOrdinal").is_none());
        let missing = reader
            .read(
                Some(source.as_ref()),
                json!({"session":"s1", "aroundMessageId":"never-written", "limit":3}),
            )
            .await
            .unwrap_err();
        assert_eq!(missing.code, "message_not_found");
        assert_eq!(
            missing.detail,
            Some(json!({"version": "history:7:lineage:cut-a"}))
        );
        for mixed in [
            json!({"session":"s1", "aroundMessageId":"m21", "beforeOrdinal":21}),
            json!({"session":"s1", "aroundMessageId":"m21", "afterOrdinal":20}),
            json!({"session":"s1", "afterOrdinal":20, "messageOrdinal":21}),
        ] {
            let refused = reader
                .read(Some(source.as_ref()), mixed.clone())
                .await
                .unwrap_err();
            assert_eq!(refused.code, "invalid_request", "{mixed}");
        }
    }

    /// A runner whose description declares no history (the fake's default) can't find a
    /// message by its id.
    #[tokio::test]
    async fn a_runner_without_history_refuses_a_page_around_a_message() {
        let source = BrocaSource::new(resolved(), FakeRoute::new());
        let refused = TranscriptReader::default()
            .read(
                Some(source.as_ref()),
                json!({"session":"s1", "aroundMessageId":"m21", "limit":1}),
            )
            .await
            .unwrap_err();
        assert_eq!(refused.code, "unsupported");
        assert_eq!(refused.detail, Some(json!({"field": "aroundMessageId"})));
    }

    #[tokio::test]
    async fn shared_page_body_uses_boundary_cursors_and_history_counter_for_claims() {
        let route = FakeRoute::new();
        let source = BrocaSource::new(resolved(), route.clone());
        let reader = TranscriptReader::default();
        let newest = reader
            .read(Some(source.as_ref()), json!({"session":"s1", "limit":10}))
            .await
            .unwrap();
        assert_eq!(newest["historyVersion"], 7);
        assert_eq!(newest["version"], "history:7:lineage:cut-a");
        assert_eq!(newest["messages"].as_array().unwrap().len(), 3);
        assert!(newest.get("nextBeforeOrdinal").is_none());
        let history = reader
            .read(
                Some(source.as_ref()),
                json!({"session":"s1", "beforeCursor":newest["nextBeforeCursor"], "limit":10}),
            )
            .await
            .unwrap();
        assert_eq!(history["messages"].as_array().unwrap().len(), 2);
        assert_eq!(history["reachedStart"], true);
        let mut claim = json!({"session":"s1", "limit":3, "claim":{"heldFloorMessageId":"m20", "sinceMessageId":"m21", "heldVersion":newest["version"]}});
        *route.lineage.lock().unwrap() = "cut-b".into();
        let expired = reader
            .read(Some(source.as_ref()), claim.clone())
            .await
            .unwrap();
        assert_eq!(expired["claim"], "cursor_expired");
        claim["claim"]["heldVersion"] = json!("history:7:lineage:cut-b");
        let matched = reader
            .read(Some(source.as_ref()), claim.clone())
            .await
            .unwrap();
        assert_eq!(matched["claim"], "matched");
        assert_eq!(matched["newTurns"][0]["messageId"], "m22");
        route
            .entries
            .lock()
            .unwrap()
            .push(entry("m23", Some(23), 730));
        let matched = reader
            .read(Some(source.as_ref()), claim.clone())
            .await
            .unwrap();
        assert_eq!(matched["newTurns"].as_array().unwrap().len(), 2);
        route.history.store(8, Ordering::Relaxed);
        let expired = reader.read(Some(source.as_ref()), claim).await.unwrap();
        assert_eq!(expired["claim"], "cursor_expired");
        assert_eq!(expired["historyVersion"], 8);
    }

    #[tokio::test]
    async fn unmatched_provider_frames_are_dropped_without_guessing_a_mid() {
        let route = FakeRoute::new();
        let source = BrocaSource::new(resolved(), route.clone());
        let mut lease = source.acquire().await.unwrap();
        assert_eq!(lease.events.recv().await.unwrap(), DisplayInput::Reset);
        for id in ["", "provider-message-id", "new-unpersisted-id"] {
            route.emit(json!({"kind":"display", "event":{"type":"text_delta", "message_id":id, "text":"must not appear"}})).await;
        }
        route.emit(json!({"kind":"display", "event":{"type":"text_delta", "message_id":"m21", "text":"safe"}})).await;
        assert_eq!(
            lease.events.recv().await.unwrap(),
            DisplayInput::Delta {
                mid: "m21".into(),
                text: "safe".into(),
                part_type: thalamus_app_reader::display::DisplayPartType::Text
            }
        );
        assert!(lease.events.try_recv().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn transcript_and_display_watchers_share_one_feed_through_linger() {
        let route = FakeRoute::new();
        let source = BrocaSource::new(resolved(), route.clone());
        let weak = Arc::downgrade(&source);
        let a = source.acquire().await.unwrap();
        let b = source.acquire().await.unwrap();
        assert_eq!(route.attaches.load(Ordering::Relaxed), 1);
        drop(a);
        drop(b);
        drop(source);
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(59)).await;
        let source = weak.upgrade().expect("source stays alive through linger");
        let c = source.acquire().await.unwrap();
        assert_eq!(route.attaches.load(Ordering::Relaxed), 1);
        drop(c);
        tokio::task::yield_now().await;
        let mut live = source.feed_state();
        tokio::time::advance(SUBSCRIPTION_LINGER).await;
        live.changed().await.unwrap();
        assert!(!*live.borrow());
        assert_eq!(route.detaches.load(Ordering::Relaxed), 1);
        let _new = source.acquire().await.unwrap();
        assert_eq!(route.attaches.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn route_loss_resets_display_and_revalidates_durable_activity_tokens() {
        let route = FakeRoute::new();
        let source = BrocaSource::new(resolved(), route.clone());
        let mut lease = source.acquire().await.unwrap();
        lease.events.recv().await.unwrap();
        let reader = TranscriptReader::default();
        let initial = reader
            .read(Some(source.as_ref()), json!({"session":"s1"}))
            .await
            .unwrap();
        assert_eq!(initial["activity"], "busy");
        let token = initial["activityToken"].clone();
        let hit = reader
            .read(
                Some(source.as_ref()),
                json!({"session":"s1", "activityToken":token}),
            )
            .await
            .unwrap();
        assert_eq!(hit["unchanged"], true);
        let mut changes = source.changes();
        let sender = route.senders.lock().unwrap().last().unwrap().clone();
        sender
            .send(Err(ReadError::new("provider_unavailable", "route closed")))
            .await
            .unwrap();
        assert_eq!(lease.events.recv().await.unwrap(), DisplayInput::Reset);
        changes.changed().await.unwrap();
        assert!(!source.activity_feed_live());
        assert_eq!(source.activity(), None);
        let after = reader
            .read(
                Some(source.as_ref()),
                json!({"session":"s1", "activityToken":token}),
            )
            .await
            .unwrap();
        assert_eq!(after["unchanged"], true);
        route.unavailable.store(true, Ordering::Relaxed);
        assert_eq!(
            source.newest(10).await.unwrap_err().code,
            "provider_unavailable"
        );
    }

    #[tokio::test]
    async fn a_feed_attached_mid_run_seeds_the_running_runs_stamp() {
        // The feed subscribes from the live tail, so a run already going replays no
        // `run_started`; its stamp comes from the head the attach reads.
        let route = FakeRoute::new();
        route.head_extra.lock().unwrap().insert(
            "last_run_rich_ui".into(),
            json!({"dialect":"1.0", "catalog_digest":"a".repeat(64)}),
        );
        let source = BrocaSource::new(resolved(), route.clone());
        let mut lease = source.acquire().await.unwrap();
        assert_eq!(lease.events.recv().await.unwrap(), DisplayInput::Reset);
        // The seed is sent before the feed task starts, so it is already queued.
        assert_eq!(
            lease.events.try_recv().ok(),
            Some(DisplayInput::RunStart {
                rich_ui: Some(json!({"dialect":"1.0", "catalogDigest":"a".repeat(64)}))
            })
        );
    }

    #[tokio::test]
    async fn a_feed_attached_after_a_stamped_run_ended_seeds_no_stamp() {
        let route = FakeRoute::new();
        *route.run_state.lock().unwrap() = json!({"run_id":"r1", "state":"completed"});
        route.head_extra.lock().unwrap().insert(
            "last_run_rich_ui".into(),
            json!({"dialect":"1.0", "catalog_digest":"a".repeat(64)}),
        );
        let source = BrocaSource::new(resolved(), route.clone());
        let mut lease = source.acquire().await.unwrap();
        assert_eq!(lease.events.recv().await.unwrap(), DisplayInput::Reset);
        assert!(lease.events.try_recv().is_err());
    }

    #[tokio::test]
    async fn controls_wake_history_update_activity_and_unknown_events_reset_display() {
        let route = FakeRoute::new();
        let source = BrocaSource::new(resolved(), route.clone());
        let mut lease = source.acquire().await.unwrap();
        lease.events.recv().await.unwrap();
        let mut changes = source.changes();
        route
            .emit(json!({"kind":"control", "unit":{"type":"RunFinished", "run_id":"r1"}}))
            .await;
        assert_eq!(lease.events.recv().await.unwrap(), DisplayInput::TurnEnd);
        changes.changed().await.unwrap();
        *route.run_state.lock().unwrap() = json!({"run_id":"r1", "state":"completed"});
        route.updated_at.store(740, Ordering::Relaxed);
        source.head().await.unwrap();
        assert_eq!(source.activity().unwrap().0, "idle");
        route
            .emit(json!({"kind":"display", "event":{"type":"future_display"}}))
            .await;
        assert_eq!(lease.events.recv().await.unwrap(), DisplayInput::Reset);
        route
            .emit(json!({"kind":"control", "unit":{"type":"RunStarted", "run_id":"r2"}}))
            .await;
        assert_eq!(
            lease.events.recv().await.unwrap(),
            DisplayInput::RunStart { rich_ui: None }
        );
        *route.run_state.lock().unwrap() = json!({"run_id":"r2", "state":"active"});
        route.updated_at.store(750, Ordering::Relaxed);
        source.head().await.unwrap();
        assert_eq!(source.activity().unwrap().0, "busy");
    }

    #[tokio::test]
    async fn owner_free_reads_never_open_or_acquire_the_session() {
        let route = FakeRoute::new();
        let source = BrocaSource::new(resolved(), route.clone());
        source.head().await.unwrap();
        source.newest(10).await.unwrap();
        source.exact(&Anchor::Mid("m20".into())).await.unwrap();
        let _lease = source.acquire().await.unwrap();
        for request in route.calls.lock().unwrap().iter() {
            // `role.describe` is the one non-session read: it only tells what a
            // head without `sender` means.
            assert!(matches!(
                request["method"].as_str(),
                Some(
                    "session.head"
                        | "session.read"
                        | "session.history"
                        | "run.status"
                        | "role.describe"
                )
            ));
            for forbidden in ["owner", "grant", "scope", "session", "run_id"] {
                assert!(
                    request["params"].get(forbidden).is_none(),
                    "read must not claim {forbidden}"
                );
            }
        }
        let identity = resolved().identity();
        assert_eq!(
            serde_json::to_value(identity).unwrap()["session"],
            "alfonso:s1"
        );
        assert_eq!(
            serde_json::to_value(target(&resolved())).unwrap()["module_id"],
            "broca"
        );
    }

    #[tokio::test]
    async fn source_cursors_refuse_lineage_changes_rewrites_and_stuck_raw_cursors() {
        let route = FakeRoute::new();
        let source = BrocaSource::new(resolved(), route.clone());
        let cursor = source.newest(1).await.unwrap().older.unwrap();
        *route.lineage.lock().unwrap() = "new-cut".into();
        assert_eq!(
            source
                .older(&Anchor::Cursor(cursor.clone()), 1)
                .await
                .unwrap_err()
                .code,
            "cursor_expired"
        );
        route.history.store(8, Ordering::Relaxed);
        assert_eq!(
            source
                .older(&Anchor::Cursor(cursor), 1)
                .await
                .unwrap_err()
                .code,
            "cursor_expired"
        );
        route.stuck.store(true, Ordering::Relaxed);
        assert_eq!(
            source.newest(1).await.unwrap_err().code,
            "invalid_provider_reply"
        );
    }

    #[tokio::test]
    async fn exact_read_pairs_from_the_selected_message_and_names_missing_results() {
        let route = FakeRoute::new();
        let call = |mid: &str, ordinal: u64| json!({"mid":mid, "ordinal":ordinal, "message":{"role":"assistant", "content":[{"type":"tool_call", "name":"read", "input":{"path":"x"}}]}});
        *route.entries.lock().unwrap() = vec![
            call("m20", 20),
            call("m21", 21),
            json!({"mid":"m22", "ordinal":22, "message":{"role":"tool", "content":[{"type":"tool_result", "output":[{"type":"text", "text":"body"}]}]}}),
        ];
        let source = BrocaSource::new(resolved(), route.clone());
        let row = source
            .exact(&Anchor::Mid("m21".into()))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.display["parts"][0]["arguments"], json!({"path":"x"}));
        assert_eq!(row.display["parts"][0]["content"], "body");
        route.entries.lock().unwrap().pop();
        let error = source.exact(&Anchor::Mid("m21".into())).await.unwrap_err();
        assert_eq!(error.code, "full_content_unavailable");
        assert!(error.message.ends_with("for read"));
    }

    #[tokio::test]
    async fn malformed_event_ends_the_feed_instead_of_leaving_activity_live() {
        let route = FakeRoute::new();
        let source = BrocaSource::new(resolved(), route.clone());
        let mut lease = source.acquire().await.unwrap();
        assert_eq!(lease.events.recv().await.unwrap(), DisplayInput::Reset);
        route.emit(json!({"kind":"display", "event":[]})).await;
        assert_eq!(lease.events.recv().await.unwrap(), DisplayInput::Reset);
        assert!(!source.activity_feed_live());
        assert_eq!(route.detaches.load(Ordering::Relaxed), 1);
    }

    struct Lookup;
    #[async_trait]
    impl Entorhinal for Lookup {
        async fn request(&self, method: &str, params: Value) -> Result<Value, ReadError> {
            // A session named under another harness: Entorhinal knows none here.
            if method == "agent.session_for_harness" {
                return Ok(
                    json!({"code":"not_found", "detail":null, "message":"no agent session"}),
                );
            }
            assert_eq!(method, "agent.session_for_runner");
            assert_eq!(params, json!({"runner":"broca", "session":"alfonso:s1"}));
            Ok(
                json!({"result":{"agent_id":"agent-test", "ref_kind":"alfonso", "ref":"test-ref", "incarnation":"entorhinal-test", "ended_at_ms":null,
                "runner":"broca", "session":"alfonso:s1", "harness":"broca", "project_root":"/workspace/resolved-project",
                "network":"yes", "network_history":[{"network":"yes", "since_ms":700}]}}),
            )
        }
    }
    #[tokio::test]
    async fn resolved_identity_and_network_reach_the_source_without_owner_adoption() {
        let resolved = Resolver::new(Arc::new(Lookup))
            .resolve(&resolved().reference)
            .await
            .unwrap();
        let identity = serde_json::to_value(resolved.identity()).unwrap();
        // The route to Broca binds harness and session only; the project Entorhinal
        // records is not part of a route's binding.
        assert!(identity.get("project_root").is_none(), "{identity}");
        assert_eq!(identity["harness"], "broca");
        assert_eq!(identity["session"], "alfonso:s1");
        let source = BrocaSource::new(resolved, FakeRoute::new());
        assert_eq!(
            source.newest(1).await.unwrap().rows[0].display["network"],
            "yes"
        );
    }

    /// Entorhinal's answers for one head, with the runner it records: found by harness,
    /// and then, for a runner this reader serves, by that runner.
    struct ByHarness(Option<&'static str>);
    #[async_trait]
    impl Entorhinal for ByHarness {
        async fn request(&self, method: &str, params: Value) -> Result<Value, ReadError> {
            match method {
                "agent.session_for_harness" => {
                    assert_eq!(params, json!({"harness":"opencode", "session":"ses_head"}))
                }
                "agent.session_for_runner" => {
                    assert_eq!(params, json!({"runner": self.0, "session":"ses_head"}))
                }
                other => panic!("unexpected Entorhinal call {other}"),
            }
            Ok(match self.0 {
                Some("missing") => {
                    json!({"code":"not_found", "detail":null, "message":"no agent session"})
                }
                runner => {
                    json!({"result":{"agent_id":"agent-test", "ref_kind":"alfonso", "ref":"test-ref",
                    "incarnation":"entorhinal-test", "ended_at_ms":null, "runner":runner, "session":"ses_head",
                    "harness":"opencode", "project_root":"/workspace/head", "network":"unknown", "network_history":[]}})
                }
            })
        }
    }

    /// A session the phone names under another harness is routed by the runner
    /// Entorhinal records for it: one this reader doesn't serve, or none, is refused
    /// `session_unknown` naming that runner, so the phone routes again; reads and watches
    /// open no Broca route for it.
    #[tokio::test]
    async fn a_session_of_a_runner_this_reader_does_not_serve_is_refused_naming_it() {
        let opened = FakeRoute::new();
        for (recorded, code, runner) in [
            (None, "session_unknown", json!(null)),
            (Some("missing"), "session_unknown", json!(null)),
            (Some("elsewhere"), "session_unknown", json!("elsewhere")),
            (Some(crate::MODULE_ID), "provider_unavailable", Value::Null),
        ] {
            let sources = BrocaSources::new(
                Arc::new(Resolver::new(Arc::new(ByHarness(recorded)))),
                Arc::new(Routes(opened.clone())),
            );
            let read = match SourceResolver::resolve(&sources, "ses_head", Some("opencode")).await {
                Err(error) => error,
                Ok(_) => panic!("{recorded:?}: a source was opened"),
            };
            assert_eq!(read.code, code, "{recorded:?}: {read:?}");
            if code == "session_unknown" {
                assert_eq!(read.detail, Some(json!({"runner": runner})), "{recorded:?}");
            }
            let watch = match sources
                .watch(
                    "ses_head",
                    Some("opencode"),
                    Arc::new(DisplayHub::default()),
                )
                .await
            {
                Err(error) => error,
                Ok(_) => panic!("{recorded:?}: a watch was opened"),
            };
            assert_eq!(watch.code, read.code);
        }
        assert!(
            opened.calls.lock().unwrap().is_empty(),
            "no Broca call was made"
        );
    }

    /// Local routes that only count the send paths handed out.
    #[derive(Default)]
    struct CountingSends(std::sync::atomic::AtomicUsize);
    struct NoCalls(SessionRef);
    #[async_trait]
    impl SendTarget for NoCalls {
        fn reference(&self) -> &SessionRef {
            &self.0
        }
        async fn call(
            &self,
            _: &'static str,
            _: Value,
        ) -> Result<Value, super::super::send::RunnerError> {
            unreachable!("routing only")
        }
    }
    #[async_trait]
    impl BrocaRoutes for CountingSends {
        async fn open(&self, _: &Resolved) -> Result<Arc<dyn BrocaRoute>, ReadError> {
            unreachable!("routing only")
        }
        fn sender(&self, resolved: &Resolved) -> Option<Arc<dyn SendTarget>> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Some(Arc::new(NoCalls(resolved.reference.clone())))
        }
    }

    /// A send names its session's harness as a read does. A session this module's runner
    /// hosts gets the in-process send path. Another recorded runner is refused
    /// `session_unknown` with that runner in `detail.runner`, and no recorded runner with
    /// `detail.runner` null. Neither opens a send path.
    #[tokio::test]
    async fn a_send_routes_by_the_runner_entorhinal_records() {
        let local = Arc::new(CountingSends::default());
        let ours = BrocaSources::new(
            Arc::new(Resolver::new(Arc::new(ByHarness(Some(crate::MODULE_ID))))),
            Arc::new(Routes(FakeRoute::new())),
        )
        .with_local(Some(local.clone() as Arc<dyn BrocaRoutes>));
        let target = ours
            .send_target("ses_head", Some("opencode"))
            .await
            .unwrap();
        assert_eq!(target.reference().runner, crate::MODULE_ID);
        assert_eq!(target.reference().session, "ses_head");
        for (recorded, runner) in [(None, json!(null)), (Some("elsewhere"), json!("elsewhere"))] {
            let sources = BrocaSources::new(
                Arc::new(Resolver::new(Arc::new(ByHarness(recorded)))),
                Arc::new(Routes(FakeRoute::new())),
            )
            .with_local(Some(local.clone() as Arc<dyn BrocaRoutes>));
            let error = match sources.send_target("ses_head", Some("opencode")).await {
                Err(error) => error,
                Ok(_) => panic!("{recorded:?}: a send path was opened"),
            };
            assert_eq!(error.code, "session_unknown");
            assert_eq!(error.detail, Some(json!({"runner": runner})));
        }
        assert_eq!(local.0.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    struct Routes(Arc<FakeRoute>);
    #[async_trait]
    impl BrocaRoutes for Routes {
        async fn open(&self, resolved: &Resolved) -> Result<Arc<dyn BrocaRoute>, ReadError> {
            assert_eq!(
                resolved.project_root,
                std::path::PathBuf::from("/workspace/resolved-project")
            );
            assert_eq!(resolved.harness, "broca");
            assert_eq!(resolved.reference.session, "alfonso:s1");
            Ok(self.0.clone())
        }
    }

    fn serving(route: Arc<FakeRoute>) -> (Arc<BrocaSources>, Arc<super::super::AppReader>) {
        let sources = Arc::new(BrocaSources::new(
            Arc::new(Resolver::new(Arc::new(Lookup))),
            Arc::new(Routes(route)),
        ));
        let app = Arc::new(super::super::AppReader::new(sources.clone()));
        (sources, app)
    }

    fn params() -> Value {
        json!({"session":"alfonso:s1", "harness":"broca", "limit":3})
    }

    struct GatedConnector {
        calls: AtomicUsize,
        block: AtomicBool,
        fail: AtomicBool,
        started: tokio::sync::Notify,
        release: tokio::sync::Notify,
        sources: Arc<BrocaSources>,
    }
    #[async_trait]
    impl SourceConnector for GatedConnector {
        async fn connect(&self) -> Result<Arc<BrocaSources>, ReadError> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            if self.block.swap(false, Ordering::Relaxed) {
                self.started.notify_one();
                self.release.notified().await;
            }
            if self.fail.load(Ordering::Relaxed) {
                Err(ReadError::new("connect_failed", "daemon unavailable"))
            } else {
                Ok(self.sources.clone())
            }
        }
    }

    #[tokio::test]
    async fn lazy_consumers_share_failed_attempts_retry_and_cache_success() {
        let (sources, _) = serving(FakeRoute::new());
        let connector = Arc::new(GatedConnector {
            calls: AtomicUsize::new(0),
            block: AtomicBool::new(true),
            fail: AtomicBool::new(true),
            started: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
            sources,
        });
        let lazy = Arc::new(LazyBrocaSources::new(connector.clone()));
        assert_eq!(connector.calls.load(Ordering::Relaxed), 0);
        let first = {
            let lazy = lazy.clone();
            tokio::spawn(async move { lazy.connected().await })
        };
        connector.started.notified().await;
        let second = {
            let lazy = lazy.clone();
            tokio::spawn(async move { lazy.connected().await })
        };
        tokio::task::yield_now().await;
        assert_eq!(connector.calls.load(Ordering::Relaxed), 1);
        connector.release.notify_one();
        assert_eq!(
            first.await.unwrap().err().unwrap().code,
            "provider_unavailable"
        );
        assert_eq!(
            second.await.unwrap().err().unwrap().code,
            "provider_unavailable"
        );
        assert_eq!(connector.calls.load(Ordering::Relaxed), 1);
        assert_eq!(
            lazy.connected().await.err().unwrap().code,
            "provider_unavailable"
        );
        assert_eq!(connector.calls.load(Ordering::Relaxed), 2);
        connector.fail.store(false, Ordering::Relaxed);
        assert!(lazy
            .resolve("alfonso:s1", Some("broca"))
            .await
            .unwrap()
            .is_some());
        assert!(lazy
            .resolve("alfonso:s1", Some("broca"))
            .await
            .unwrap()
            .is_some());
        assert_eq!(connector.calls.load(Ordering::Relaxed), 3);
    }

    struct NetworkLookup(AtomicBool);
    #[async_trait]
    impl Entorhinal for NetworkLookup {
        async fn request(&self, method: &str, params: Value) -> Result<Value, ReadError> {
            let mut reply = Lookup.request(method, params).await?;
            if self.0.load(Ordering::Relaxed) {
                reply["result"]["network"] = json!("no");
                reply["result"]["network_history"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!({"network":"no", "since_ms":710}));
            }
            Ok(reply)
        }
    }

    #[tokio::test]
    async fn a_watched_source_refreshes_network_history_before_accepting_a_cache_token() {
        let route = FakeRoute::new();
        let lookup = Arc::new(NetworkLookup(AtomicBool::new(false)));
        let sources = BrocaSources::new(
            Arc::new(Resolver::new(lookup.clone())),
            Arc::new(Routes(route)),
        );
        let source = sources.source(&resolved().reference).await.unwrap();
        let _lease = source.acquire().await.unwrap();
        let reader = TranscriptReader::default();
        let first = reader.read(Some(source.as_ref()), params()).await.unwrap();
        assert_eq!(first["messages"][2]["network"], "yes");
        let token = first["activityToken"].clone();
        lookup.0.store(true, Ordering::Relaxed);
        let mut request = params();
        request["activityToken"] = token.clone();
        let next = reader.read(Some(source.as_ref()), request).await.unwrap();
        assert!(next.get("unchanged").is_none());
        assert_eq!(next["messages"][2]["network"], "no");
        assert_ne!(next["activityToken"], token);
    }

    struct SerialLookup {
        denied: AtomicBool,
        block: AtomicBool,
        started: tokio::sync::Notify,
        release: tokio::sync::Notify,
        inflight: AtomicUsize,
        maximum: AtomicUsize,
    }
    #[async_trait]
    impl Entorhinal for SerialLookup {
        async fn request(&self, method: &str, params: Value) -> Result<Value, ReadError> {
            let active = self.inflight.fetch_add(1, Ordering::Relaxed) + 1;
            self.maximum.fetch_max(active, Ordering::Relaxed);
            let denied = self.denied.load(Ordering::Relaxed);
            let mut reply = Lookup.request(method, params).await?;
            if self.block.swap(false, Ordering::Relaxed) {
                self.started.notify_one();
                self.release.notified().await;
            }
            if denied {
                reply["result"]["network"] = json!("no");
                reply["result"]["network_history"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!({"network":"no", "since_ms":710}));
            }
            self.inflight.fetch_sub(1, Ordering::Relaxed);
            Ok(reply)
        }
    }

    #[tokio::test]
    async fn concurrent_refreshes_cannot_publish_an_older_network_policy_last() {
        let lookup = Arc::new(SerialLookup {
            denied: AtomicBool::new(false),
            block: AtomicBool::new(false),
            started: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
            inflight: AtomicUsize::new(0),
            maximum: AtomicUsize::new(0),
        });
        let sources = Arc::new(BrocaSources::new(
            Arc::new(Resolver::new(lookup.clone())),
            Arc::new(Routes(FakeRoute::new())),
        ));
        let source = sources.source(&resolved().reference).await.unwrap();
        lookup.block.store(true, Ordering::Relaxed);
        let first = {
            let source = source.clone();
            tokio::spawn(async move { source.head().await })
        };
        lookup.started.notified().await;
        lookup.denied.store(true, Ordering::Relaxed);
        let second = {
            let sources = sources.clone();
            tokio::spawn(async move { sources.source(&resolved().reference).await })
        };
        tokio::task::yield_now().await;
        lookup.release.notify_one();
        first.await.unwrap().unwrap();
        second.await.unwrap().unwrap();
        assert_eq!(lookup.maximum.load(Ordering::Relaxed), 1);
        assert_eq!(source.network(), Network::No);
    }

    #[tokio::test]
    async fn a_plain_read_starts_no_subscription() {
        let route = FakeRoute::new();
        let (sources, app) = serving(route.clone());
        let page = app
            .read(super::super::TRANSCRIPT_PAGE, params())
            .await
            .unwrap();
        assert_eq!(page["messages"].as_array().unwrap().len(), 3);
        assert_eq!(route.attaches.load(Ordering::Relaxed), 0);
        assert!(app.display.projection("alfonso:s1").is_none());
        // A session named under another harness opens no Broca route either: one
        // Entorhinal doesn't know is refused naming no runner.
        for harness in ["opencode", "pi"] {
            let refused =
                match SourceResolver::resolve(sources.as_ref(), "not-broca", Some(harness)).await {
                    Err(error) => error,
                    Ok(_) => panic!("{harness}: a source was opened"),
                };
            assert_eq!(refused.code, "session_unknown", "{harness}");
            assert_eq!(refused.detail, Some(json!({"runner": null})), "{harness}");
        }
        assert_eq!(route.attaches.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn idle_activity_time_survives_source_rebuilds_and_advances_with_a_run() {
        let route = FakeRoute::new();
        *route.run_state.lock().unwrap() = json!({"run_id":"r1", "state":"completed"});
        let (sources, _) = serving(route.clone());
        let reader = TranscriptReader::default();
        for _ in 0..2 {
            let source = sources.source(&resolved().reference).await.unwrap();
            let weak = Arc::downgrade(&source);
            let reply = reader.read(Some(source.as_ref()), params()).await.unwrap();
            assert_eq!(reply["activity"], "idle");
            assert_eq!(reply["activityAtMs"], 730);
            drop(source);
            assert!(weak.upgrade().is_none());
        }
        *route.run_state.lock().unwrap() = json!({"run_id":"r2", "state":"active"});
        route.updated_at.store(740, Ordering::Relaxed);
        let source = sources.source(&resolved().reference).await.unwrap();
        let reply = reader.read(Some(source.as_ref()), params()).await.unwrap();
        assert_eq!(reply["activity"], "busy");
        assert_eq!(reply["activityAtMs"], 740);
        assert_eq!(route.attaches.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn a_lineage_head_without_its_required_update_time_is_malformed() {
        let route = FakeRoute::new();
        *route.run_state.lock().unwrap() = json!({"run_id":"r1", "state":"completed"});
        route.updated_at.store(u64::MAX, Ordering::Relaxed);
        let (sources, _) = serving(route.clone());
        let reader = TranscriptReader::default();
        let source = sources.source(&resolved().reference).await.unwrap();
        // updated_at is absent only before the session has a lineage; a written
        // session cannot report a partial head without its durable update time.
        let error = reader
            .read(Some(source.as_ref()), params())
            .await
            .unwrap_err();
        assert_eq!(error.code, "invalid_provider_reply");
        assert_eq!(
            error.message,
            "Broca session.head has inconsistent lineage metadata"
        );
    }

    #[tokio::test]
    async fn durable_tokens_survive_rebuilds_and_reader_restarts_but_not_a_run() {
        let route = FakeRoute::new();
        *route.run_state.lock().unwrap() = json!({"run_id":"r1", "state":"completed"});
        let mut token = Value::Null;
        for _ in 0..2 {
            let (sources, app) = serving(route.clone());
            let first = app
                .read(super::super::TRANSCRIPT_PAGE, params())
                .await
                .unwrap();
            assert!(first["activityToken"].is_string());
            if !token.is_null() {
                assert_eq!(first["activityToken"], token);
            }
            token = first["activityToken"].clone();
            assert!(sources
                .sources
                .lock()
                .await
                .values()
                .all(|slot| { slot.try_lock().unwrap().upgrade().is_none() }));
            route.calls.lock().unwrap().clear();
            let mut request = params();
            request["activityToken"] = token.clone();
            let hit = app
                .read(super::super::TRANSCRIPT_PAGE, request)
                .await
                .unwrap();
            assert_eq!(hit["unchanged"], true);
            assert_eq!(hit["activityAtMs"], 730);
            assert!(route
                .calls
                .lock()
                .unwrap()
                .iter()
                .all(|call| call["method"] != "session.read"));
        }
        *route.run_state.lock().unwrap() = json!({"run_id":"r2", "state":"active"});
        route.updated_at.store(740, Ordering::Relaxed);
        route
            .entries
            .lock()
            .unwrap()
            .push(entry("m23", Some(23), 740));
        let (_, app) = serving(route.clone());
        let mut request = params();
        request["activityToken"] = token.clone();
        let next = app
            .read(super::super::TRANSCRIPT_PAGE, request)
            .await
            .unwrap();
        assert!(next.get("unchanged").is_none());
        assert_ne!(next["activityToken"], token);
        assert_eq!(next["activityAtMs"], 740);
        *route.lineage.lock().unwrap() = "replacement-lineage".into();
        let replaced = app
            .read(super::super::TRANSCRIPT_PAGE, params())
            .await
            .unwrap();
        assert_ne!(replaced["activityToken"], next["activityToken"]);
        assert_eq!(route.attaches.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn a_recycled_session_key_cannot_match_old_mids_at_history_zero() {
        let route = FakeRoute::new();
        route.history.store(0, Ordering::Relaxed);
        *route.entries.lock().unwrap() = vec![entry("m0", Some(0), 700), entry("m1", Some(1), 710)];
        let source = BrocaSource::new(resolved(), route.clone());
        let reader = TranscriptReader::default();
        let old = reader.read(Some(source.as_ref()), params()).await.unwrap();
        let cursor = source.newest(1).await.unwrap().older.unwrap();
        *route.lineage.lock().unwrap() = "new-incarnation".into();
        route.entries.lock().unwrap()[0]["message"]["content"][0]["text"] =
            json!("unrelated replacement");
        let reply = reader.read(Some(source.as_ref()), json!({"session":"s1", "claim":{"heldFloorMessageId":"m0", "sinceMessageId":"m1", "heldVersion":old["version"]}})).await.unwrap();
        assert_eq!(reply["claim"], "cursor_expired");
        assert_ne!(reply["version"], old["version"]);
        assert_eq!(
            source
                .older(&Anchor::Cursor(cursor), 1)
                .await
                .unwrap_err()
                .code,
            "cursor_expired"
        );
    }

    #[tokio::test]
    async fn broca_written_at_reaches_page_history_full_and_claim_rows() {
        let route = FakeRoute::new();
        {
            let mut entries = route.entries.lock().unwrap();
            for entry in entries.iter_mut() {
                let at = entry
                    .as_object_mut()
                    .unwrap()
                    .remove("created_at_ms")
                    .unwrap();
                entry["written_at"] = at;
            }
            entries[2]["mid"] = json!("opaque-mid-not-ordinal-20");
            entries[0]["message"] = json!({"role":42});
        }
        let source = BrocaSource::new(resolved(), route);
        let reader = TranscriptReader::default();
        let page = reader.read(Some(source.as_ref()), params()).await.unwrap();
        assert_eq!(
            page["messages"][0]["messageId"],
            "opaque-mid-not-ordinal-20"
        );
        assert_eq!(page["messages"][0]["createdAtMs"], 705);
        let history = reader
            .read(
                Some(source.as_ref()),
                json!({"session":"s1", "beforeCursor":page["nextBeforeCursor"]}),
            )
            .await
            .unwrap();
        assert_eq!(history["messages"][0]["createdAtMs"], 699);
        assert_eq!(history["messages"][0]["unreadable"], true);
        let full = reader
            .read(
                Some(source.as_ref()),
                json!({"session":"s1", "messageOrdinal":20}),
            )
            .await
            .unwrap();
        assert_eq!(full["messages"][0]["createdAtMs"], 705);
        let delta = reader.read(Some(source.as_ref()), json!({"session":"s1", "claim":{"heldFloorMessageId":"opaque-mid-not-ordinal-20", "sinceMessageId":"m21", "heldVersion":page["version"]}})).await.unwrap();
        assert_eq!(delta["newTurns"][0]["createdAtMs"], 720);
    }

    #[tokio::test]
    async fn current_claim_matches_empty_while_current_activity_token_is_unchanged() {
        let route = FakeRoute::new();
        let (_, app) = serving(route);
        let page = app
            .read(super::super::TRANSCRIPT_PAGE, params())
            .await
            .unwrap();
        let mut request = params();
        request["activityToken"] = page["activityToken"].clone();
        let hit = app
            .read(super::super::TRANSCRIPT_PAGE, request)
            .await
            .unwrap();
        assert_eq!(hit["unchanged"], true);
        let mut request = params();
        request["claim"] = json!({"heldFloorMessageId":"m20", "sinceMessageId":"m22", "heldVersion":page["version"]});
        let matched = app
            .read(super::super::TRANSCRIPT_PAGE, request)
            .await
            .unwrap();
        assert_eq!(matched["claim"], "matched");
        assert_eq!(matched["newTurns"], json!([]));
        assert_eq!(matched["vouchedFromMessageId"], "m20");
        assert!(matched.get("unchanged").is_none());
    }

    async fn open_watch(
        connection: &mut super::super::Connection,
        tx: &mpsc::Sender<subc_protocol::Frame>,
        corr: u64,
        method: &str,
    ) {
        use subc_protocol::{BindIdentity, Flags, Frame, FrameType, Principal, Priority};
        let mut params = params();
        if method == super::super::TRANSCRIPT_WATCH {
            params["claim"] = json!({"heldFloorMessageId":"m20", "sinceMessageId":"m22", "heldVersion":"history:7"});
        } else {
            params.as_object_mut().unwrap().remove("limit");
        }
        let frame = Frame::build(
            FrameType::Request,
            Flags::new(false, Priority::Interactive, false),
            1,
            1,
            corr,
            json!({"method":method, "params":params})
                .to_string()
                .into_bytes(),
        )
        .unwrap();
        let binding = (
            Some(Principal::Reserved {
                module_id: "callosum".into(),
            }),
            RouteTarget::ManagementSurface {
                module_id: crate::MODULE_ID.into(),
            },
            None,
            Some(BindIdentity::new("fed-phone:test", "caller")),
            None,
        );
        connection
            .dispatch(frame, Some(binding), method.into(), params, None, tx)
            .await
            .unwrap();
    }

    async fn users(source: &BrocaSource, expected: usize) {
        for _ in 0..1000 {
            if source
                .feed
                .lock()
                .await
                .as_ref()
                .is_some_and(|feed| *feed.users.borrow() == expected)
            {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("upstream watcher count did not reach {expected}");
    }

    async fn ended(rx: &mut mpsc::Receiver<subc_protocol::Frame>, corr: u64) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let frame = rx.recv().await.unwrap();
                if frame.header.corr == corr
                    && frame.header.ty == subc_protocol::FrameType::StreamEnd
                {
                    break;
                }
                assert_ne!(
                    frame.header.ty,
                    subc_protocol::FrameType::Error,
                    "{}",
                    String::from_utf8_lossy(&frame.body)
                );
            }
        })
        .await
        .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn serving_watch_leases_share_feed_cancel_linger_and_drop_on_route_close() {
        let route = FakeRoute::new();
        let (sources, app) = serving(route.clone());
        let source = sources.source(&resolved().reference).await.unwrap();
        let mut connection = super::super::Connection::new(app.clone());
        let (tx, mut rx) = mpsc::channel(64);
        open_watch(&mut connection, &tx, 1, super::super::TRANSCRIPT_WATCH).await;
        open_watch(&mut connection, &tx, 2, super::super::DISPLAY_WATCH).await;
        for _ in 0..1000 {
            if source
                .feed
                .lock()
                .await
                .as_ref()
                .is_some_and(|feed| *feed.users.borrow() == 2)
            {
                break;
            }
            if let Ok(frame) = rx.try_recv() {
                assert_ne!(
                    frame.header.ty,
                    subc_protocol::FrameType::Error,
                    "{}",
                    String::from_utf8_lossy(&frame.body)
                );
            }
            tokio::task::yield_now().await;
        }
        users(&source, 2).await;
        assert_eq!(route.attaches.load(Ordering::Relaxed), 1);
        assert!(app.display.projection("alfonso:s1").is_some());
        connection.cancel((1, 1, 1));
        ended(&mut rx, 1).await;
        users(&source, 1).await;
        connection.cancel((1, 1, 2));
        ended(&mut rx, 2).await;
        users(&source, 0).await;
        tokio::task::yield_now().await;
        let mut live = source.feed_state();
        tokio::time::advance(SUBSCRIPTION_LINGER).await;
        live.changed().await.unwrap();
        assert_eq!(route.detaches.load(Ordering::Relaxed), 1);
        assert!(app.display.projection("alfonso:s1").is_none());

        open_watch(&mut connection, &tx, 3, super::super::DISPLAY_WATCH).await;
        users(&source, 1).await;
        assert_eq!(route.attaches.load(Ordering::Relaxed), 2);
        connection.end_route(1, 1);
        ended(&mut rx, 3).await;
        users(&source, 0).await;
        tokio::task::yield_now().await;
        let mut live = source.feed_state();
        tokio::time::advance(SUBSCRIPTION_LINGER).await;
        live.changed().await.unwrap();
        assert_eq!(route.detaches.load(Ordering::Relaxed), 2);
        connection.shutdown().await;
    }

    #[tokio::test]
    async fn provider_loss_ends_the_device_watch_and_a_new_watch_can_attach() {
        let route = FakeRoute::new();
        let (sources, app) = serving(route.clone());
        let source = sources.source(&resolved().reference).await.unwrap();
        let mut connection = super::super::Connection::new(app.clone());
        let (tx, mut rx) = mpsc::channel(64);
        open_watch(&mut connection, &tx, 1, super::super::DISPLAY_WATCH).await;
        users(&source, 1).await;
        let sender = route.senders.lock().unwrap().last().unwrap().clone();
        sender
            .send(Err(ReadError::new("provider_unavailable", "route gone")))
            .await
            .unwrap();
        ended(&mut rx, 1).await;
        users(&source, 0).await;
        assert!(!source.activity_feed_live());
        open_watch(&mut connection, &tx, 2, super::super::DISPLAY_WATCH).await;
        users(&source, 1).await;
        assert_eq!(route.attaches.load(Ordering::Relaxed), 2);
        connection.cancel((1, 1, 2));
        ended(&mut rx, 2).await;
        connection.shutdown().await;
    }

    struct MovingLookup(AtomicBool);
    #[async_trait]
    impl Entorhinal for MovingLookup {
        async fn request(&self, method: &str, params: Value) -> Result<Value, ReadError> {
            let mut reply = Lookup.request(method, params).await?;
            if self.0.load(Ordering::Relaxed) {
                reply["result"]["project_root"] = json!("/workspace/moved");
            }
            Ok(reply)
        }
    }
    struct MovingRoutes(Arc<FakeRoute>, Mutex<Vec<std::path::PathBuf>>);
    #[async_trait]
    impl BrocaRoutes for MovingRoutes {
        async fn open(&self, resolved: &Resolved) -> Result<Arc<dyn BrocaRoute>, ReadError> {
            self.1.lock().unwrap().push(resolved.project_root.clone());
            Ok(self.0.clone())
        }
    }

    #[tokio::test]
    async fn a_moved_binding_retires_the_old_feed_before_attaching_its_replacement() {
        let route = FakeRoute::new();
        let lookup = Arc::new(MovingLookup(AtomicBool::new(false)));
        let routes = Arc::new(MovingRoutes(route.clone(), Mutex::new(Vec::new())));
        let sources = BrocaSources::new(Arc::new(Resolver::new(lookup.clone())), routes.clone());
        let hub = Arc::new(DisplayHub::default());
        let old = sources.source(&resolved().reference).await.unwrap();
        let old_watch = sources
            .watch("alfonso:s1", Some("broca"), hub.clone())
            .await
            .unwrap();
        lookup.0.store(true, Ordering::Relaxed);
        let new = sources.source(&resolved().reference).await.unwrap();
        assert!(!Arc::ptr_eq(&old, &new));
        assert!(!old.activity_feed_live());
        assert_eq!(route.detaches.load(Ordering::Relaxed), 1);
        assert!(!old.observe(json!({"kind":"control", "unit":{"type":"RunStarted"}})));
        let _new_watch = sources
            .watch("alfonso:s1", Some("broca"), hub.clone())
            .await
            .unwrap();
        drop(old_watch);
        assert!(hub.projection("alfonso:s1").is_some());
        assert_eq!(
            *routes.1.lock().unwrap(),
            vec![
                std::path::PathBuf::from("/workspace/resolved-project"),
                std::path::PathBuf::from("/workspace/moved")
            ]
        );
    }

    mod bounded_reads;
    mod client_message_ids;
    mod contract_goldens;
    mod describe_samples;
    mod outside_window;
    mod part_keys;
    mod pi_display;
    #[path = "../../../../../thalamus-app-reader/tests/fixtures/broca_0_7.rs"]
    pub(crate) mod samples_0_7;
    mod session_facts;
    mod tag_rows;
    mod turn_system_1101;
}
