//! Accept launch-management RPCs only from the daemon-identified harness module.
//! Each provider request also reserves routing capacity and reports quota headers,
//! without sending credential material or raw provider responses to routing.
use super::{
    policy::{self, AnthropicPolicy, FrameOrigin},
    routing::RoutingClient,
    ClientConfig, CredentialClients, WallClock,
};
use async_trait::async_trait;
use hyper::HeaderMap;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};
use subc_protocol::Principal;
use thalamus_core::upstream_credential::*;

pub const OPS: [&str; 5] = [
    "instance.register",
    "instance.renew",
    "instance.admission",
    "instance.unregister",
    "instance.bind_thread",
];
#[path = "codex_config.rs"]
pub mod config;
const OWNER: &str = "reserved:thalamus-harness";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Register {
    instance_token: String,
    native_session_id: String,
    credential_source: String,
    provider: String,
    harness: String,
    model: String,
    lifetime_ms: u64,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Identity {
    instance_token: String,
    native_session_id: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Renew {
    instance_token: String,
    native_session_id: String,
    lifetime_ms: u64,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Admission {
    instance_token: String,
    native_session_id: String,
    status: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CodexRegister {
    instance_token: String,
    credential_source: String,
    provider: String,
    harness: String,
    model: String,
    lifetime_ms: u64,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CodexIdentity {
    instance_token: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CodexBind {
    instance_token: String,
    thread_id: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CodexRenew {
    instance_token: String,
    lifetime_ms: u64,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CodexAdmission {
    instance_token: String,
    status: String,
}

pub fn authorized(principal: Option<&Principal>) -> bool {
    matches!(principal, Some(Principal::Reserved { module_id }) if module_id == "thalamus-harness")
}

pub async fn manage(
    gateway: Option<Arc<GatewayCredentials>>,
    principal: Option<&Principal>,
    method: &str,
    params: Value,
) -> Result<Value, &'static str> {
    if !authorized(principal) {
        return Err("unauthorized_caller");
    }
    let gateway = gateway.ok_or("upstream_credentials_disabled")?;
    let invalid = |_| "invalid_registration";
    let unavailable = |_| "upstream_credential_unavailable";
    if params.get("native_session_id").is_none() {
        return match method {
            "instance.register" => {
                let p: CodexRegister = serde_json::from_value(params).map_err(invalid)?;
                if p.credential_source != "claustrum"
                    || p.provider != "openai"
                    || p.harness != "codex"
                {
                    return Err("invalid_registration");
                }
                let receipt = gateway
                    .registry
                    .register_codex(CodexRegistration {
                        owner: OWNER.into(),
                        instance_token: SecretBytes::new(p.instance_token.into_bytes()),
                        model: p.model,
                        lifetime_ms: p.lifetime_ms,
                        pool: CodexAccountPool::default(),
                    })
                    .await
                    .map_err(unavailable)?;
                Ok(json!({"expires_at_ms":receipt.expires_at_ms}))
            }
            "instance.bind_thread" => {
                let p: CodexBind = serde_json::from_value(params).map_err(invalid)?;
                gateway
                    .registry
                    .bind_thread(OWNER, p.instance_token.as_bytes(), &p.thread_id)
                    .await
                    .map_err(unavailable)?;
                Ok(json!({"status":"bound"}))
            }
            "instance.admission" => {
                let p: CodexAdmission = serde_json::from_value(params).map_err(invalid)?;
                let status = match p.status.as_str() {
                    "admitted" => AdmissionStatus::Admitted,
                    "refused" => AdmissionStatus::Refused,
                    _ => return Err("invalid_registration"),
                };
                gateway
                    .registry
                    .report_codex_admission(OWNER, p.instance_token.as_bytes(), status)
                    .await
                    .map_err(unavailable)?;
                Ok(json!({"status":p.status}))
            }
            "instance.renew" => {
                let p: CodexRenew = serde_json::from_value(params).map_err(invalid)?;
                let expiry = gateway
                    .registry
                    .renew_codex(OWNER, p.instance_token.as_bytes(), p.lifetime_ms)
                    .await
                    .map_err(unavailable)?;
                Ok(json!({"expires_at_ms":expiry}))
            }
            "instance.unregister" => {
                let p: CodexIdentity = serde_json::from_value(params).map_err(invalid)?;
                gateway
                    .registry
                    .unregister(OWNER, p.instance_token.as_bytes())
                    .await
                    .map_err(unavailable)?;
                Ok(json!({"status":"unregistered"}))
            }
            _ => Err("unknown_method"),
        };
    }
    match method {
        "instance.register" => {
            let p: Register = serde_json::from_value(params).map_err(invalid)?;
            if p.credential_source != "claustrum"
                || p.provider != "anthropic"
                || p.harness != "claude-code"
            {
                return Err("invalid_registration");
            }
            let receipt = gateway
                .registry
                .register(Registration {
                    owner: OWNER.into(),
                    instance_token: SecretBytes::new(p.instance_token.into_bytes()),
                    native_session_id: p.native_session_id,
                    model: p.model,
                    lifetime_ms: p.lifetime_ms,
                    pool: AccountPool::AnthropicSubscriptions,
                })
                .await
                .map_err(unavailable)?;
            Ok(json!({"expires_at_ms": receipt.expires_at_ms}))
        }
        "instance.renew" => {
            let p: Renew = serde_json::from_value(params).map_err(invalid)?;
            let expiry = gateway
                .registry
                .renew(
                    OWNER,
                    p.instance_token.as_bytes(),
                    &p.native_session_id,
                    p.lifetime_ms,
                )
                .await
                .map_err(unavailable)?;
            Ok(json!({"expires_at_ms":expiry}))
        }
        "instance.admission" => {
            let p: Admission = serde_json::from_value(params).map_err(invalid)?;
            let status = match p.status.as_str() {
                "admitted" => AdmissionStatus::Admitted,
                "refused" => AdmissionStatus::Refused,
                _ => return Err("invalid_registration"),
            };
            gateway
                .registry
                .report_admission(
                    OWNER,
                    p.instance_token.as_bytes(),
                    &p.native_session_id,
                    status,
                )
                .await
                .map_err(unavailable)?;
            Ok(json!({"status":p.status}))
        }
        "instance.unregister" => {
            let p: Identity = serde_json::from_value(params).map_err(invalid)?;
            // The owner confirms child exit before calling this operation.
            gateway
                .registry
                .report_admission(
                    OWNER,
                    p.instance_token.as_bytes(),
                    &p.native_session_id,
                    AdmissionStatus::Refused,
                )
                .await
                .map_err(unavailable)?;
            gateway
                .registry
                .unregister(OWNER, p.instance_token.as_bytes())
                .await
                .map_err(unavailable)?;
            Ok(json!({"status":"unregistered"}))
        }
        _ => Err("unknown_method"),
    }
}

pub async fn connect(
    config: ClientConfig,
) -> Result<(Arc<GatewayCredentials>, Arc<policy::CodexClient>), CredentialError> {
    let timeout = config.header_timeout_ms;
    let clients = CredentialClients::connect(config).await?;
    let registry = Arc::new(MemoryInstanceRegistry::new(RegistryServices {
        clock: Arc::new(WallClock),
        credentials: clients.vault.clone(),
        router: clients.routing.clone(),
        shape: Arc::new(shape::VerifiedNativeShape),
        header_timeout_ms: timeout,
    }));
    registry.install_codex_source(clients.codex.clone());
    let codex = clients.codex.clone();
    Ok((
        Arc::new(GatewayCredentials {
            registry,
            dispatch: Arc::new(Dispatches {
                routing: clients.routing.clone(),
                _clients: Some(clients),
            }),
        }),
        codex,
    ))
}

pub struct Dispatches {
    pub routing: Arc<RoutingClient>,
    pub _clients: Option<CredentialClients>,
}
struct Dispatch {
    events: tokio::sync::mpsc::Sender<Option<(u16, HeaderMap)>>,
}
#[async_trait]
impl CredentialDispatchProvider for Dispatches {
    async fn admit(
        &self,
        binding: &AccountBinding,
        model: &str,
        input_bytes: u64,
    ) -> Result<Box<dyn CredentialDispatch>, CredentialError> {
        let admission_id = self.routing.admit(binding, model, input_bytes).await?;
        let binding = binding.clone();
        let routing = self.routing.clone();
        // At most two provider attempts (one OAuth refresh retry), then terminal.
        let (events, mut receiver) = tokio::sync::mpsc::channel::<Option<(u16, HeaderMap)>>(3);
        tokio::spawn(async move {
            let mut last = (
                AttemptClassification::TransportFailure,
                HeaderMap::new(),
                FrameOrigin::Local,
            );
            while let Some(Some((status, headers))) = receiver.recv().await {
                let now = WallClock.now_ms();
                let classification = AnthropicPolicy.classify(binding.auth_kind, status, &headers);
                let report = AttemptReport {
                    event_id: String::new(),
                    admission_id: admission_id.clone(),
                    binding: binding.clone(),
                    kind: ReportKind::Attempt,
                    classification,
                    observed_at_ms: now,
                };
                let _ = tokio::time::timeout(
                    Duration::from_secs(5),
                    routing.observe_response(report, &headers, FrameOrigin::Upstream),
                )
                .await;
                last = (classification, headers, FrameOrigin::Upstream);
            }
            let report = AttemptReport {
                event_id: String::new(),
                admission_id,
                binding,
                kind: ReportKind::RunFinished,
                classification: last.0,
                observed_at_ms: WallClock.now_ms(),
            };
            let _ = tokio::time::timeout(
                Duration::from_secs(5),
                routing.observe_response(report, &last.1, last.2),
            )
            .await;
        });
        Ok(Box::new(Dispatch { events }))
    }
}
impl CredentialDispatch for Dispatch {
    fn observe(&mut self, status: u16, headers: &HeaderMap) {
        // Only policy-validated quota values may leave the request task. An upstream
        // echo in any other header never enters a report or diagnostic worker.
        let mut safe = HeaderMap::new();
        for (name, value) in policy::quota_headers(headers) {
            if let (Ok(name), Ok(value)) = (
                hyper::header::HeaderName::from_bytes(name.as_bytes()),
                hyper::header::HeaderValue::from_str(&value),
            ) {
                safe.insert(name, value);
            }
        }
        let _ = self.events.try_send(Some((status, safe)));
    }
}
impl Drop for Dispatch {
    fn drop(&mut self) {
        let _ = self.events.try_send(None);
    }
}
