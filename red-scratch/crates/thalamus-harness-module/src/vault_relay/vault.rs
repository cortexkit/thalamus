//! The vault the relay answers from: Claustrum for credentials, insula for quota readings.
//! Both are reached through the daemon as this module, attested by its launch nonce, and
//! only with the request bodies [`super::server`] builds. This transport returns the
//! reply bytes unchanged to the relay server, which applies any plugin share filtering.

use async_trait::async_trait;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use subc_client_rs::{
    CallError, CallOptions, ConsumerOptions, SubcConsumer, SubscribeOptions, Subscription,
    SubscriptionEnd,
};
use subc_protocol::{BindIdentity, RouteTarget};

/// The module a request goes to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Service {
    /// The credential vault.
    Claustrum,
    /// The usage module, whose quota readings the plugins read.
    Insula,
}

impl Service {
    pub fn module_id(self) -> &'static str {
        match self {
            Self::Claustrum => "claustrum",
            Self::Insula => "insula",
        }
    }
}

/// Why a request got no reply body.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Failure {
    /// The module or the daemon answered on the error lane with this code, such as
    /// `invalid_params` or `unknown_method`.
    Refused(String),
    /// The daemon or the module couldn't be reached, or didn't answer in time.
    Unreachable,
}

/// How a held-open request ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum End {
    /// A final reply, as Claustrum ends a watch it refuses.
    Reply(Vec<u8>),
    /// The module ended the stream (it is draining or shutting down).
    Ended,
    /// An error-lane answer with this code, such as `unknown_method`.
    Refused(String),
    /// The route or the connection was lost.
    Lost,
}

/// A held-open request's notices.
#[async_trait]
pub trait Stream: Send {
    /// The next notice body as the module sent it, or `None` once the stream ended.
    async fn next(&mut self) -> Option<Vec<u8>>;
    /// How the stream ended; asked once `next` answered `None`.
    async fn end(&mut self) -> End;
}

/// Where the relay's requests go. The module's own [`Live`] reaches the daemon; tests
/// put a stand-in vault here and nothing else.
#[async_trait]
pub trait Vault: Send + Sync {
    /// Send `body` (`{"method", "params"}`) to `service`, answering its reply body.
    async fn call(&self, service: Service, body: Vec<u8>) -> Result<Vec<u8>, Failure>;
    /// Send `body` as a held-open request to `service`.
    async fn subscribe(&self, service: Service, body: Vec<u8>) -> Result<Box<dyn Stream>, Failure>;
}

/// How long one request may take, and how long a watch may take to open.
const TIMEOUT: Duration = Duration::from_secs(10);
/// How many notices a watch buffers before the daemon client drops it.
const WATCH_BUFFER: usize = 64;

/// The vault and insula reached through the daemon whose connection file is
/// `connection_file`, as `reserved:thalamus-harness`. A module the daemon didn't start
/// has neither a registration channel nor a launch nonce and reaches neither.
pub struct Live {
    connection_file: PathBuf,
    attested: bool,
    consumer: tokio::sync::Mutex<Option<Arc<SubcConsumer>>>,
    upgrade: Arc<crate::runner::daemon_upgrade::Upgrade>,
}

impl Live {
    pub fn new(connection_file: PathBuf, nonce: Option<&subc_os::LaunchNonce>) -> Self {
        Self::with_upgrade(connection_file, nonce, Default::default())
    }

    pub(crate) fn with_upgrade(
        connection_file: PathBuf,
        nonce: Option<&subc_os::LaunchNonce>,
        upgrade: Arc<crate::runner::daemon_upgrade::Upgrade>,
    ) -> Self {
        Self {
            connection_file,
            // Only this module's own principal: the one holding the `llm-provider`
            // grant. Pi heads moving into this module run under it too.
            attested: nonce.is_some() || subc_os::registration_channel::supervised(),
            consumer: tokio::sync::Mutex::new(None),
            upgrade,
        }
    }

    fn identity(&self) -> Result<(), Failure> {
        self.attested.then_some(()).ok_or(Failure::Unreachable)
    }

    async fn consumer(&self) -> Result<Arc<SubcConsumer>, Failure> {
        let mut slot = self.consumer.lock().await;
        if let Some(consumer) = slot.as_ref() {
            return Ok(consumer.clone());
        }
        let consumer = SubcConsumer::connect(
            &self.connection_file,
            ConsumerOptions {
                handshake_timeout: TIMEOUT,
                call_timeout: TIMEOUT,
                ..ConsumerOptions::default()
            },
        )
        .await
        .map_err(|error| {
            // The plugin only sees `unavailable`, so the cause is logged here.
            tracing::warn!(target: "vault_relay", %error,
                "the vault relay could not connect to the daemon");
            Failure::Unreachable
        })?;
        let consumer = Arc::new(consumer);
        *slot = Some(consumer.clone());
        Ok(consumer)
    }

    /// Forget `consumer` after a transport failure, so the next request connects again.
    async fn evict(&self, consumer: &Arc<SubcConsumer>) {
        let mut slot = self.consumer.lock().await;
        if slot
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, consumer))
        {
            *slot = None;
        }
    }

    fn binding() -> BindIdentity {
        BindIdentity::new(crate::MODULE_ID, "vault-relay")
    }

    fn target(service: Service) -> RouteTarget {
        RouteTarget::ManagementSurface {
            module_id: service.module_id().into(),
        }
    }
}

/// Keep codes from route-open refusals and module replies. Other call failures
/// provide no usable reply and may leave the outcome unknown.
fn failure(error: &CallError) -> Failure {
    if let Some(body) = error.route_open_refusal() {
        return Failure::Refused(body.code.clone());
    }
    match error {
        CallError::Module(body) => Failure::Refused(body.code.clone()),
        _ => Failure::Unreachable,
    }
}

#[async_trait]
impl Vault for Live {
    async fn call(&self, service: Service, body: Vec<u8>) -> Result<Vec<u8>, Failure> {
        self.identity()?;
        use crate::runner::daemon_upgrade::{transport_unavailable, Budget};
        let read_only = serde_json::from_slice::<serde_json::Value>(&body)
            .ok()
            .is_some_and(|body| {
                matches!(
                    body["method"].as_str(),
                    Some(
                        "credential.list_scoped"
                            | "credential.get_scoped"
                            | "credential.status"
                            | "usage.get"
                    )
                )
            });
        self.upgrade
            .replay(Budget::Attempt(TIMEOUT), read_only, |budget| {
                let body = body.clone();
                async move {
                    let consumer = self
                        .consumer()
                        .await
                        .map_err(|_| transport_unavailable("vault consumer unavailable"))?;
                    let result = consumer
                        .call(
                            Self::target(service),
                            Self::binding(),
                            body,
                            CallOptions {
                                timeout: budget,
                                ..CallOptions::default()
                            },
                        )
                        .await;
                    if let Err(error) = &result {
                        if failure(error) == Failure::Unreachable {
                            self.evict(&consumer).await;
                        }
                    }
                    result
                }
            })
            .await
            .map_err(|error| {
                let failed = failure(&error);
                if failed == Failure::Unreachable {
                    tracing::warn!(target: "vault_relay", service = service.module_id(), %error,
                    "a vault call through the relay found the vault unreachable");
                }
                failed
            })
    }

    async fn subscribe(&self, service: Service, body: Vec<u8>) -> Result<Box<dyn Stream>, Failure> {
        self.identity()?;
        if !self.upgrade.ready().await {
            return Err(Failure::Unreachable);
        }
        let consumer = self.consumer().await?;
        let options = SubscribeOptions {
            route_open_timeout: TIMEOUT,
            event_buffer: WATCH_BUFFER,
            ..SubscribeOptions::default()
        };
        match consumer
            .subscribe(Self::target(service), Self::binding(), body, options)
            .await
        {
            Ok(subscription) => Ok(Box::new(LiveStream(subscription))),
            Err(error) => {
                let failure = failure(&error);
                if failure == Failure::Unreachable {
                    tracing::warn!(target: "vault_relay", service = service.module_id(), %error,
                        "a vault watch through the relay found the vault unreachable");
                    self.evict(&consumer).await;
                }
                Err(failure)
            }
        }
    }
}

struct LiveStream(Subscription);

#[async_trait]
impl Stream for LiveStream {
    async fn next(&mut self) -> Option<Vec<u8>> {
        self.0.events().recv().await
    }

    async fn end(&mut self) -> End {
        match self.0.ended().await {
            SubscriptionEnd::Response(body) => End::Reply(body),
            SubscriptionEnd::StreamEnd | SubscriptionEnd::Cancelled => End::Ended,
            SubscriptionEnd::Error(body) => End::Refused(body.code),
            _ => End::Lost,
        }
    }
}
