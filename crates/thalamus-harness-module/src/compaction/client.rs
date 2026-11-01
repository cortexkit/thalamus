use super::contract::{
    describe::{check_describe, DescribeRequest, RoleDescribe},
    ride::{RideAnswer, RideRequest},
    setup::{SetupAnswer, SetupRequest},
    view::{ViewGetAnswer, ViewGetRequest},
    OpRequest,
};
use async_trait::async_trait;
use serde::{de::DeserializeOwned, Serialize};
use serde_json::Value;
use std::{path::PathBuf, sync::Arc, time::Duration};
use subc_client_rs::{CallOptions, ConsumerIdentity, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    Unavailable,
    Malformed,
    Describe(Vec<String>),
    Invalid(String),
    /// The provider refused the request itself as invalid (`invalid_params`). Sending
    /// the same request again can't change that, so callers stop retrying it.
    Refused {
        code: String,
        message: String,
    },
}

/// A compaction route: under the session's scope when it has one, otherwise
/// module-level. Tests substitute this transport, not the response decoding, so
/// unknown answer names are exercised by the real decoder.
#[async_trait]
pub trait Transport: Send + Sync {
    async fn request(&self, body: Vec<u8>, budget: Duration) -> Result<Vec<u8>, Error>;
}

/// Which of a module's surfaces a route opens: a provider's role ops (compaction,
/// tools) or its management surface (a query such as Astrocyte's `watermark.get`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Surface {
    Provider,
    Management,
}

pub struct SubcTransport {
    consumer: Arc<SubcConsumer>,
    root: PathBuf,
    provider: String,
    surface: Surface,
    identity: ConsumerIdentity,
    project_id: Option<String>,
    scope: Option<crate::management::SessionScope>,
}

fn shared_compaction_binding(root: &std::path::Path, project_id: Option<&str>) -> BindIdentity {
    // Setup supplies the actual session. This module-level route is shared
    // across sessions, so it must not attest a different non-empty session.
    let mut binding = BindIdentity::new(root, super::RUNNER_BIND_HARNESS, "");
    binding.project_id = project_id.map(str::to_owned);
    binding
}
impl SubcTransport {
    pub fn new(
        consumer: Arc<SubcConsumer>,
        root: PathBuf,
        provider: String,
        identity: ConsumerIdentity,
        project_id: Option<String>,
        scope: Option<crate::management::SessionScope>,
    ) -> Self {
        Self {
            consumer,
            root,
            provider,
            surface: Surface::Provider,
            identity,
            project_id,
            scope,
        }
    }
}
#[async_trait]
impl Transport for SubcTransport {
    async fn request(&self, body: Vec<u8>, budget: Duration) -> Result<Vec<u8>, Error> {
        if let Ok(envelope) = serde_json::from_slice::<Value>(&body) {
            if envelope["method"] == "compaction.setup" {
                tracing::info!(target: "thalamus-harness.compaction",
                    lineage = envelope["params"]["lineage_id"].as_str().unwrap_or(""),
                    request_id = envelope["params"]["request_id"].as_str().unwrap_or(""),
                    "COMPACTION_SETUP_RPC_DISPATCH");
            }
        }
        let target = match self.surface {
            Surface::Provider => RouteTarget::ToolProvider {
                module_id: self.provider.clone(),
            },
            Surface::Management => RouteTarget::ManagementSurface {
                module_id: self.provider.clone(),
            },
        };
        let binding = shared_compaction_binding(&self.root, self.project_id.as_deref());
        let options = CallOptions {
            timeout: budget,
            consumer_identity: Some(self.identity.clone()),
            ..CallOptions::default()
        };
        let reply = match &self.scope {
            // A hosted session's route opens under that session's scope (the session's
            // owner allows this module to call providers for it). The provider gets the
            // session's project from that scope, not from the route's binding, and the
            // client caches the route per scope.
            Some(scope) => {
                match self
                    .consumer
                    .open_route_scoped(target, binding, scope.selector(), options.clone())
                    .await
                {
                    Ok(route) => self.consumer.request(&route, body, options).await,
                    Err(error) => Err(error),
                }
            }
            None => self.consumer.call(target, binding, body, options).await,
        };
        reply.map_err(|error| {
                // A provider's own `invalid_params` is definitive. Everything else, the
                // daemon's failures and any other provider code included, reads as
                // unavailable and may be retried; the reason is kept in the log.
                if let subc_client_rs::CallError::Module(body) = &error {
                    if body.code == "invalid_params" {
                        tracing::warn!(target: "compaction", reason = "provider_refused", provider = %self.provider, code = %body.code, message = %body.message, "compaction provider refused the request");
                        return Error::Refused { code: body.code.clone(), message: body.message.clone() };
                    }
                }
                if self.provider == "astrocyte" {
                    tracing::info!(target: "runner", reason = "provider_call_failed", provider = %self.provider, error = %error, "billing watermark provider call failed");
                } else {
                    tracing::warn!(target: "compaction", reason = "provider_call_failed", provider = %self.provider, error = %error, "compaction provider call failed");
                }
                Error::Unavailable
            })
    }
}

pub struct Client {
    transport: Arc<dyn Transport>,
}

/// Provider routes over one lazily connected daemon consumer, shared by every
/// session. A failed connection is retried on the next call.
pub struct SubcRoutes {
    connection_file: PathBuf,
    consumer: tokio::sync::OnceCell<(Arc<SubcConsumer>, ConsumerIdentity)>,
}
impl SubcRoutes {
    /// A route to `module`'s management surface, for module-level queries.
    pub(crate) fn management_transport(
        self: &Arc<Self>,
        module: &str,
        root: PathBuf,
    ) -> Arc<dyn Transport> {
        Arc::new(LazyTransport {
            routes: self.clone(),
            provider: module.to_owned(),
            surface: Surface::Management,
            root,
            project_id: None,
            scope: None,
        })
    }
    pub fn new(connection_file: PathBuf) -> Arc<Self> {
        Arc::new(Self {
            connection_file,
            consumer: tokio::sync::OnceCell::new(),
        })
    }
}
/// Connects on first use, so building a client never blocks.
struct LazyTransport {
    routes: Arc<SubcRoutes>,
    provider: String,
    surface: Surface,
    root: PathBuf,
    project_id: Option<String>,
    scope: Option<crate::management::SessionScope>,
}
#[async_trait]
impl Transport for LazyTransport {
    async fn request(&self, body: Vec<u8>, budget: Duration) -> Result<Vec<u8>, Error> {
        let (consumer, identity) = self
            .routes
            .consumer
            .get_or_try_init(|| async {
                let nonce = subc_os::launch_nonce()
                    .ok()
                    .flatten()
                    .ok_or(Error::Unavailable)?;
                let consumer = SubcConsumer::connect(
                    &self.routes.connection_file,
                    subc_client_rs::ConsumerOptions::default(),
                )
                .await
                .map_err(|_| Error::Unavailable)?;
                Ok::<_, Error>((
                    Arc::new(consumer),
                    ConsumerIdentity {
                        module_id: crate::MODULE_ID.into(),
                        launch_nonce: nonce.value().into(),
                    },
                ))
            })
            .await?;
        let mut transport = SubcTransport::new(
            consumer.clone(),
            self.root.clone(),
            self.provider.clone(),
            identity.clone(),
            self.project_id.clone(),
            self.scope.clone(),
        );
        transport.surface = self.surface;
        transport.request(body, budget).await
    }
}
impl super::service::Routes for Arc<SubcRoutes> {
    fn client(&self, provider: &str, project: super::service::Project<'_>) -> Client {
        Client::new(Arc::new(LazyTransport {
            routes: self.clone(),
            provider: provider.to_owned(),
            surface: Surface::Provider,
            root: PathBuf::from(project.root),
            project_id: project.id.map(str::to_owned),
            scope: project.scope.cloned(),
        }))
    }
}
impl Client {
    pub fn new(transport: Arc<dyn Transport>) -> Self {
        Self { transport }
    }

    async fn call<P: Serialize + Sync, R: DeserializeOwned>(
        &self,
        method: &str,
        params: &P,
        budget: Duration,
    ) -> Result<R, Error> {
        let body =
            serde_json::to_vec(&OpRequest::new(method, params)).map_err(|_| Error::Malformed)?;
        let bytes = tokio::time::timeout(budget, self.transport.request(body, budget))
            .await
            .map_err(|_| Error::Unavailable)??;
        serde_json::from_slice(&bytes).map_err(|_| Error::Malformed)
    }

    /// A `step-transform-provider/v1` op on this provider's route. Its answer may come
    /// bare or as the role reply `{"result": answer}`.
    pub(crate) async fn step_transform<P: Serialize + Sync>(
        &self,
        method: &str,
        params: &P,
        budget: Duration,
    ) -> Result<Value, Error> {
        let answer: Value = self.call(method, params, budget).await?;
        Ok(match answer {
            Value::Object(mut object) if object.len() == 1 && object.contains_key("result") => {
                object.remove("result").unwrap_or(Value::Null)
            }
            other => other,
        })
    }

    pub(crate) fn setup_bytes(request: &SetupRequest) -> Result<Vec<u8>, Error> {
        serde_json::to_vec(&OpRequest::new("compaction.setup", request))
            .map_err(|_| Error::Malformed)
    }

    pub(crate) async fn send_raw(&self, body: &[u8], budget: Duration) -> Result<Vec<u8>, Error> {
        tokio::time::timeout(budget, self.transport.request(body.to_vec(), budget))
            .await
            .map_err(|_| Error::Unavailable)?
    }

    /// Admission must check the required operations by name before sending Setup.
    pub async fn describe(&self, budget: Duration) -> Result<RoleDescribe, Error> {
        let answer: Value = self
            .call("role.describe", &DescribeRequest::new(), budget)
            .await?;
        check_describe(&answer).map_err(|problems| {
            Error::Describe(
                problems
                    .iter()
                    .map(|p| match p {
                        super::contract::describe::DescribeProblem::MissingOp(op) => {
                            format!("missing_op:{op}")
                        }
                        other => other.name().into(),
                    })
                    .collect(),
            )
        })
    }

    pub async fn setup(
        &self,
        request: &SetupRequest,
        budget: Duration,
    ) -> Result<SetupAnswer, Error> {
        let bytes = self.send_raw(&Self::setup_bytes(request)?, budget).await?;
        Self::decode_setup(request, &bytes)
    }

    pub(crate) fn decode_setup(request: &SetupRequest, bytes: &[u8]) -> Result<SetupAnswer, Error> {
        let raw: Value = serde_json::from_slice(bytes).map_err(|_| Error::Malformed)?;
        // A provider may echo the serializer profile it will read entries in. An echo
        // naming another profile than the runner declared means the provider would
        // misread every entry, so that Setup fails. The 0.3.1 contract does not require
        // the echo, so its absence is accepted.
        let declared = request.params.get(super::SERIALIZER_PROFILE_PARAM);
        match raw.get(super::SERIALIZER_PROFILE_PARAM) {
            None => {}
            Some(echo) if echo.is_string() && Some(echo) == declared => {}
            Some(_) => return Err(Error::Invalid(super::SERIALIZER_PROFILE_PARAM.into())),
        }
        let answer: SetupAnswer = serde_json::from_value(raw).map_err(|_| Error::Malformed)?;
        if answer.request_id() != request.request_id {
            return Err(Error::Invalid("request_id".into()));
        }
        // The contract's own check of a ready answer's view members against what this
        // request declared. A checkpoint on descent is named by the Setup path itself, and
        // this runner asks for no ride wait, so a wait it never asked for is left unused.
        match answer.check_for(request) {
            Ok(())
            | Err(super::contract::setup::CHECKPOINT_ON_DESCENT)
            | Err(super::contract::setup::RIDE_WAIT_MS) => {}
            Err(field) => return Err(Error::Invalid(field.into())),
        }
        if let Some(initial) = answer.initial() {
            initial
                .check()
                .map_err(|e| Error::Invalid(e.name().into()))?;
        }
        if let Some(ceiling) = answer.ceiling() {
            ceiling
                .check()
                .map_err(|e| Error::Invalid(e.name().into()))?;
        }
        Ok(answer)
    }

    pub async fn view(
        &self,
        request: &ViewGetRequest,
        budget: Duration,
    ) -> Result<ViewGetAnswer, Error> {
        self.call("view.get", request, budget).await
    }

    /// Ride failures, including malformed and late answers, are always `nothing`.
    /// Successful answers retain cache_ttl even when the provider has no view.
    pub async fn ride(&self, request: &RideRequest) -> RideAnswer {
        self.ride_checked(request)
            .await
            .unwrap_or_else(|_| RideAnswer::nothing())
    }

    /// A ride whose failure is reported, so a ceiling hold can tell an unreachable
    /// provider (`provider_unavailable`) from one that had no view (`view_timeout`).
    pub async fn ride_checked(&self, request: &RideRequest) -> Result<RideAnswer, Error> {
        self.ride_logged(request, None).await
    }

    /// [`Client::ride_checked`], naming the newest view version the runner already
    /// holds for the session (`None` before any view): a ride asks the provider for a
    /// view newer than that one, since the request itself carries no version.
    ///
    /// Every ride sent is logged at info with its method, cause and that version, and
    /// its outcome is logged too: at info when the provider answered (with the answer
    /// kind and the version of any view it returned), at warn when it did not (the
    /// provider was unreachable, the answer was malformed or invalid, or the ride's
    /// deadline dropped it first). No view or provider message content is ever logged.
    pub async fn ride_logged(
        &self,
        request: &RideRequest,
        held_view_version: Option<u64>,
    ) -> Result<RideAnswer, Error> {
        if request.check().is_err() {
            return Ok(RideAnswer::nothing());
        }
        let cause = request.cause.as_str();
        tracing::info!(target: RIDE_LOG_TARGET, method = "compaction.ride",
            session = %request.session_ref, cause, held_view_version = ?held_view_version,
            deadline_ms = request.deadline_ms, "compaction ride sent");
        // The ride machine drops this future when the ride's deadline passes first; the
        // guard still records that the ride ended without an answer.
        let mut unanswered = UnansweredRide {
            cause,
            session: &request.session_ref,
            pending: true,
        };
        let result = self
            .call(
                "compaction.ride",
                request,
                Duration::from_millis(request.deadline_ms),
            )
            .await;
        unanswered.pending = false;
        let refused = |refusal: &str| {
            tracing::warn!(target: RIDE_LOG_TARGET, method = "compaction.ride",
                session = %request.session_ref, cause, refusal, "compaction ride refused");
        };
        match result {
            Ok(answer) => {
                let (outcome, view_version) = match &answer {
                    RideAnswer::View { view, .. } => ("view", Some(view.view_version)),
                    _ => ("nothing", None),
                };
                tracing::info!(target: RIDE_LOG_TARGET, method = "compaction.ride",
                    session = %request.session_ref, cause, outcome,
                    view_version = ?view_version, "compaction ride answered");
                Ok(answer)
            }
            Err(Error::Unavailable) => {
                refused("provider_unavailable");
                Err(Error::Unavailable)
            }
            Err(Error::Invalid(_)) => {
                refused("invalid_answer");
                Ok(RideAnswer::nothing())
            }
            Err(Error::Refused { .. }) => {
                refused("provider_refused");
                Ok(RideAnswer::nothing())
            }
            Err(_) => {
                refused("malformed_answer");
                Ok(RideAnswer::nothing())
            }
        }
    }
}

/// The log target of every `compaction.ride` the runner sends and its outcome.
pub(crate) const RIDE_LOG_TARGET: &str = "thalamus-harness.compaction";

/// Logs, when dropped while still pending, that a sent ride got no answer because the
/// caller stopped waiting for it (its deadline passed).
struct UnansweredRide<'a> {
    cause: &'a str,
    session: &'a str,
    pending: bool,
}
impl Drop for UnansweredRide<'_> {
    fn drop(&mut self) {
        if self.pending {
            tracing::warn!(target: RIDE_LOG_TARGET, method = "compaction.ride",
                session = %self.session, cause = self.cause, refusal = "deadline_passed",
                "compaction ride refused");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::Mutex;

    struct Fake {
        answer: Value,
        calls: Mutex<Vec<Value>>,
    }
    #[async_trait]
    impl Transport for Fake {
        async fn request(&self, body: Vec<u8>, _: Duration) -> Result<Vec<u8>, Error> {
            self.calls
                .lock()
                .unwrap()
                .push(serde_json::from_slice(&body).unwrap());
            Ok(serde_json::to_vec(&self.answer).unwrap())
        }
    }
    fn client(answer: Value) -> (Client, Arc<Fake>) {
        let fake = Arc::new(Fake {
            answer,
            calls: Mutex::new(Vec::new()),
        });
        (Client::new(fake.clone()), fake)
    }
    #[tokio::test]
    async fn describe_checks_each_required_op_by_name() {
        for missing in super::super::contract::REQUIRED_OPS {
            let ops: Vec<_> = super::super::contract::REQUIRED_OPS
                .iter()
                .filter(|op| *op != missing)
                .collect();
            let (client, _) = client(
                json!({"majors":[{"version":"compaction-provider/v1","ops":ops}],"implementation_version":"test","capabilities":[]}),
            );
            assert_eq!(
                client.describe(Duration::from_secs(1)).await.unwrap_err(),
                Error::Describe(vec![format!("missing_op:{missing}")])
            );
        }
    }
    #[tokio::test]
    async fn view_get_names_exact_version_and_preserves_unknown_refusal() {
        let (client, fake) =
            client(json!({"answer":"refuse","code":"future_code","reason":"wait"}));
        let request = ViewGetRequest::new("a".repeat(32), 42);
        assert!(
            matches!(client.view(&request, Duration::from_secs(1)).await.unwrap(), ViewGetAnswer::Refuse { code, .. } if code == "future_code")
        );
        assert_eq!(
            fake.calls.lock().unwrap()[0],
            json!({"method":"view.get","params":{"session_ref":"a".repeat(32),"view_version":42}})
        );
    }
    #[tokio::test]
    async fn ride_unknown_answer_is_nothing_and_overflow_is_not_guessed() {
        use super::super::contract::ride::{Overflow, RideCause};
        let (client, fake) = client(json!({"answer":"future"}));
        let request =
            RideRequest::new("a".repeat(32), RideCause::Ceiling, 25).with_overflow(Overflow::new());
        assert!(matches!(
            client.ride(&request).await,
            RideAnswer::Nothing { .. }
        ));
        assert_eq!(
            fake.calls.lock().unwrap()[0]["params"]["overflow"],
            json!({})
        );
    }

    #[tokio::test]
    async fn cache_lifetime_survives_setup_and_nothing_ride_answers() {
        use super::super::contract::{cache_ttl::CacheTtl, ride::RideCause};
        let lifetime = json!({"model":"test/model","ms":null,"configured":true});
        let (setup_client, _) = client(json!({"answer":"ready","request_id":"request",
            "initial":{"compaction_id":"head","version":1,"range":{"from":0,"to":0},"replacement":[]},"cache_ttl":lifetime}));
        let answer = setup_client
            .setup(&setup_request(), Duration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(
            answer.cache_ttl(),
            Some(&CacheTtl::new("test/model", None, true))
        );
        let (ride_client, _) = client(json!({"answer":"nothing","cache_ttl":lifetime}));
        let answer = ride_client
            .ride(&RideRequest::new(
                "a".repeat(32),
                RideCause::ModelChange,
                10000,
            ))
            .await;
        assert!(matches!(answer, RideAnswer::Nothing { .. }));
        assert_eq!(
            answer.cache_ttl(),
            Some(&CacheTtl::new("test/model", None, true))
        );
    }

    fn setup_request() -> SetupRequest {
        SetupRequest::new(
            "session",
            "opencode",
            "request",
            serde_json::Map::from_iter([("opaque".into(), json!(["composition"]))]),
            "test/model",
            7,
        )
        .with_item(
            Some("preset".into()),
            serde_json::Map::from_iter([("opaque".into(), json!(["params"]))]),
        )
        .with_lineage("l1")
        .with_model_details(Some("variant".into()), Some(1000), Some(10))
    }

    #[tokio::test]
    async fn setup_forwards_plan_verbatim_and_keeps_refusal_codes_separate() {
        for code in [
            "window_too_small",
            "provider_busy",
            "misconfigured",
            "history_unreadable",
            "future_code",
        ] {
            let (client, fake) = client(
                json!({"answer":"refuse","request_id":"request","code":code,"reason":"diagnostic","provider_code":"finer_reason","retryable":true}),
            );
            let request = setup_request();
            let answer = client
                .setup(&request, Duration::from_secs(1))
                .await
                .unwrap();
            assert!(
                matches!(answer, SetupAnswer::Refuse { code:ref role, provider_code:Some(ref detail), .. } if role.as_str() == code && detail == "finer_reason")
            );
            let calls = fake.calls.lock().unwrap();
            let params = &calls[0]["params"];
            assert_eq!(calls[0]["method"], "compaction.setup");
            assert_eq!(params["composition"], json!({"opaque":["composition"]}));
            assert_eq!(params["params"], json!({"opaque":["params"]}));
            assert_eq!(params["preset"], "preset");
            assert_eq!(params["harness"], "opencode");
            assert_eq!(params["context_window"], 1000);
            assert_eq!(params["variant"], "variant");
            assert!(params.get("descends_from").is_none());
        }
    }

    #[tokio::test]
    async fn setup_rejects_bad_request_id_inverted_initial_ceiling_and_unknown_answer() {
        let initial =
            json!({"compaction_id":"c1","version":1,"range":{"from":0,"to":0},"replacement":[]});
        let valid = json!({"answer":"ready","request_id":"request","initial":initial,"ceiling":{"at_share":0.8,"wait_ms":300000}});
        let (good, _) = client(valid.clone());
        assert!(matches!(
            good.setup(&setup_request(), Duration::from_secs(1))
                .await
                .unwrap(),
            SetupAnswer::Ready { .. }
        ));
        for pointer in [
            "/request_id",
            "/initial/range/from",
            "/ceiling/wait_ms",
            "/answer",
        ] {
            let mut invalid = valid.clone();
            *invalid.pointer_mut(pointer).unwrap() = match pointer {
                "/request_id" => json!("wrong"),
                "/initial/range/from" => json!(1),
                "/ceiling/wait_ms" => json!(300001),
                _ => json!("future"),
            };
            let (bad, _) = client(invalid);
            assert!(
                bad.setup(&setup_request(), Duration::from_secs(1))
                    .await
                    .is_err(),
                "{pointer}"
            );
        }
    }

    struct Slow;
    #[async_trait]
    impl Transport for Slow {
        async fn request(&self, _: Vec<u8>, _: Duration) -> Result<Vec<u8>, Error> {
            tokio::time::sleep(Duration::from_secs(60)).await;
            Ok(br#"{"answer":"nothing"}"#.to_vec())
        }
    }
    #[tokio::test(start_paused = true)]
    async fn setup_timeout_is_unavailable_and_late_ride_is_dropped_at_deadline() {
        use super::super::contract::ride::RideCause;
        let client = Client::new(Arc::new(Slow));
        assert_eq!(
            client
                .setup(&setup_request(), Duration::from_millis(10))
                .await
                .unwrap_err(),
            Error::Unavailable
        );
        let start = tokio::time::Instant::now();
        assert_eq!(
            client
                .ride(&RideRequest::new("a".repeat(32), RideCause::Ceiling, 50))
                .await,
            RideAnswer::nothing()
        );
        assert_eq!(start.elapsed(), Duration::from_millis(50));
    }

    /// Every log line written while `run` executes on this thread, without colour codes.
    /// Run `run` while collecting the log lines it writes, one per event: ` LEVEL
    /// target: message field=value…`. It goes through the process-wide test collector,
    /// which every callsite always sees, so a line is never lost to an interest another
    /// test thread cached first.
    async fn logged<F: std::future::Future>(run: F) -> (F::Output, String) {
        #[derive(Clone, Default)]
        struct Lines(Arc<Mutex<String>>);
        impl crate::test_tracing::Capture for Lines {
            fn event(&self, event: &tracing::Event<'_>) {
                struct Fields(String, String);
                impl tracing::field::Visit for Fields {
                    fn record_debug(
                        &mut self,
                        field: &tracing::field::Field,
                        value: &dyn std::fmt::Debug,
                    ) {
                        use std::fmt::Write;
                        if field.name() == "message" {
                            write!(self.0, "{value:?}").unwrap();
                        } else {
                            write!(self.1, " {}={value:?}", field.name()).unwrap();
                        }
                    }
                }
                let mut fields = Fields(String::new(), String::new());
                event.record(&mut fields);
                let metadata = event.metadata();
                let line = format!(
                    " {} {}: {}{}\n",
                    metadata.level(),
                    metadata.target(),
                    fields.0,
                    fields.1
                );
                self.0.lock().unwrap().push_str(&line);
            }
        }
        let lines = Lines::default();
        let _capture = crate::test_tracing::enter(lines.clone());
        let output = run.await;
        let text = lines.0.lock().unwrap().clone();
        (output, text)
    }

    #[tokio::test(start_paused = true)]
    async fn every_sent_ride_logs_its_cause_held_version_and_outcome_but_no_content() {
        use super::super::contract::{
            lineage::MessageRef,
            ride::RideCause,
            view::{CompactionView, ViewRange},
        };
        let session = "a".repeat(32);
        let view = CompactionView::new(
            &session,
            7,
            "l1",
            MessageRef {
                ordinal: 0,
                mid: "m0".into(),
            },
            vec![ViewRange::keep(0, 1)],
        );
        let (viewing, _) = client(serde_json::to_value(RideAnswer::view(view)).unwrap());
        let ((), lines) = logged(async {
            let answer = viewing
                .ride_logged(
                    &RideRequest::new(&session, RideCause::Ceiling, 1000),
                    Some(6),
                )
                .await
                .unwrap();
            assert!(matches!(answer, RideAnswer::View { .. }));
        })
        .await;
        let sent = lines.lines().find(|l| l.contains("compaction ride sent"));
        let sent = sent.unwrap_or_else(|| panic!("no sent line: {lines}"));
        for field in [
            " INFO ",
            "method=\"compaction.ride\"",
            "cause=\"ceiling\"",
            "held_view_version=Some(6)",
        ] {
            assert!(sent.contains(field), "{field} missing: {sent}");
        }
        let answered = lines
            .lines()
            .find(|l| l.contains("compaction ride answered"));
        let answered = answered.unwrap_or_else(|| panic!("no outcome line: {lines}"));
        for field in [
            " INFO ",
            "cause=\"ceiling\"",
            "outcome=\"view\"",
            "view_version=Some(7)",
        ] {
            assert!(answered.contains(field), "{field} missing: {answered}");
        }
        assert!(!lines.contains("m0"), "view content was logged: {lines}");

        // A malformed answer and an unreachable provider are refusals, logged at warn
        // by name only; the provider's text never reaches the log.
        let (garbled, _) = client(json!({"answer":"view","view":"provider secret text"}));
        let (answer, lines) = logged(garbled.ride_logged(
            &RideRequest::new(&session, RideCause::SurfaceChange, 1000),
            None,
        ))
        .await;
        assert_eq!(answer.unwrap(), RideAnswer::nothing());
        let refused = lines
            .lines()
            .find(|l| l.contains("compaction ride refused"));
        let refused = refused.unwrap_or_else(|| panic!("no refusal line: {lines}"));
        for field in [
            " WARN ",
            "cause=\"surface_change\"",
            "refusal=\"malformed_answer\"",
        ] {
            assert!(refused.contains(field), "{field} missing: {refused}");
        }
        assert!(!lines.contains("provider secret text"), "{lines}");

        // A ride whose deadline passes first is refused too, not silently dropped.
        let slow = Client::new(Arc::new(Slow));
        let (answer, lines) = logged(async {
            tokio::time::timeout(
                Duration::from_millis(20),
                slow.ride_logged(
                    &RideRequest::new(&session, RideCause::TtlExpired, 1000),
                    Some(3),
                ),
            )
            .await
        })
        .await;
        assert!(answer.is_err(), "the slow ride should have been dropped");
        let refused = lines
            .lines()
            .find(|l| l.contains("compaction ride refused"));
        let refused = refused.unwrap_or_else(|| panic!("no refusal line: {lines}"));
        for field in [
            " WARN ",
            "cause=\"ttl_expired\"",
            "refusal=\"deadline_passed\"",
        ] {
            assert!(refused.contains(field), "{field} missing: {refused}");
        }
        let (answer, lines) =
            logged(slow.ride_logged(&RideRequest::new(&session, RideCause::Ceiling, 50), None))
                .await;
        assert_eq!(answer.unwrap_err(), Error::Unavailable);
        assert!(
            lines.contains("refusal=\"provider_unavailable\"") && lines.contains(" WARN "),
            "{lines}"
        );
    }
    #[test]
    fn shared_compaction_route_binds_no_session() {
        let binding = shared_compaction_binding(std::path::Path::new("/project"), None);
        assert_eq!(binding.project_root, std::path::PathBuf::from("/project"));
        assert_eq!(binding.harness, "runner");
        assert!(binding.session.is_empty());
        assert!(!setup_request().session.is_empty());
    }
    #[test]
    fn compaction_binding_carries_optional_project_attribution() {
        for project_id in [None, Some("opaque-project")] {
            let binding = shared_compaction_binding(std::path::Path::new("/project"), project_id);
            assert_eq!(binding.project_id.as_deref(), project_id);
            assert!(binding.session.is_empty());
        }
    }
}
