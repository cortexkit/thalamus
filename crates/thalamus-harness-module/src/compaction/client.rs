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
}

/// A module-level, unscoped compaction route. Tests substitute this boundary, not
/// the contract decoder, so unknown answer names are exercised on the real path.
#[async_trait]
pub trait Transport: Send + Sync {
    async fn request(&self, body: Vec<u8>, budget: Duration) -> Result<Vec<u8>, Error>;
}

pub struct SubcTransport {
    consumer: Arc<SubcConsumer>,
    root: PathBuf,
    provider: String,
    identity: ConsumerIdentity,
    project_id: Option<String>,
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
    ) -> Self {
        Self {
            consumer,
            root,
            provider,
            identity,
            project_id,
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
        self.consumer
            .call(
                RouteTarget::ToolProvider {
                    module_id: self.provider.clone(),
                },
                shared_compaction_binding(&self.root, self.project_id.as_deref()),
                body,
                CallOptions {
                    timeout: budget,
                    consumer_identity: Some(self.identity.clone()),
                    ..CallOptions::default()
                },
            )
            .await
            .map_err(|error| {
                // The caller only distinguishes "unavailable"; the daemon's or provider's
                // own reason is kept in the log for diagnosis.
                tracing::warn!(target: "compaction", reason = "provider_call_failed", provider = %self.provider, error = %error, "compaction provider call failed");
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
    root: PathBuf,
    project_id: Option<String>,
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
        SubcTransport::new(
            consumer.clone(),
            self.root.clone(),
            self.provider.clone(),
            identity.clone(),
            self.project_id.clone(),
        )
        .request(body, budget)
        .await
    }
}
impl super::service::Routes for Arc<SubcRoutes> {
    fn client(&self, provider: &str, project: super::service::Project<'_>) -> Client {
        Client::new(Arc::new(LazyTransport {
            routes: self.clone(),
            provider: provider.to_owned(),
            root: PathBuf::from(project.root),
            project_id: project.id.map(str::to_owned),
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
        if request.check().is_err() {
            return Ok(RideAnswer::nothing());
        }
        match self
            .call(
                "compaction.ride",
                request,
                Duration::from_millis(request.deadline_ms),
            )
            .await
        {
            Err(Error::Unavailable) => Err(Error::Unavailable),
            Ok(answer) => Ok(answer),
            Err(_) => Ok(RideAnswer::nothing()),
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
