//! The provider shares the gateway's daemon-attested connection. Route identity
//! is `runner`; the original harness remains explicit in Setup's session key.

use super::{
    contract::{
        self,
        ride::{RideAnswer, RideRequest},
        setup::SetupRequest,
        view::{ViewGetAnswer, ViewGetRequest},
    },
    Provider,
};
use async_trait::async_trait;
use serde::{de::DeserializeOwned, Serialize};
use serde_json::Value;
use std::{sync::Arc, time::Duration};
use subc_client_rs::{CallError, CallOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};
use thalamus_runner_core::compaction::rides::RideCall;

#[async_trait]
pub trait Transport: Send + Sync {
    async fn call(
        &self,
        target: RouteTarget,
        bind: BindIdentity,
        body: Vec<u8>,
        options: CallOptions,
    ) -> Result<Vec<u8>, CallError>;
}
#[async_trait]
impl Transport for SubcConsumer {
    async fn call(
        &self,
        target: RouteTarget,
        bind: BindIdentity,
        body: Vec<u8>,
        options: CallOptions,
    ) -> Result<Vec<u8>, CallError> {
        SubcConsumer::call(self, target, bind, body, options).await
    }
}

const MAX_ROLE_BODY_BYTES: usize = 4_194_304 - 21;

pub struct RoleClient {
    transport: Arc<dyn Transport>,
    target: RouteTarget,
    bind: BindIdentity,
}
impl RoleClient {
    pub fn new(
        transport: Arc<dyn Transport>,
        provider: String,
        project: String,
        session: String,
    ) -> Self {
        Self {
            transport,
            target: RouteTarget::ToolProvider {
                module_id: provider,
            },
            bind: BindIdentity::new(project, "runner", session),
        }
    }
    async fn raw<T: Serialize>(
        &self,
        method: &str,
        params: &T,
        budget: Duration,
    ) -> Result<Vec<u8>, String> {
        let body = serde_json::to_vec(&contract::OpRequest::new(method, params))
            .map_err(|_| "compaction_encode")?;
        if body.len() > MAX_ROLE_BODY_BYTES {
            return Err("compaction_request_too_large".into());
        }
        let options = CallOptions {
            timeout: budget,
            role_versions: Some(
                [
                    ("compaction-provider".into(), "v1".into()),
                    ("tool-provider".into(), "v1".into()),
                ]
                .into_iter()
                .collect(),
            ),
            ..CallOptions::default()
        };
        let wait = thalamus_core::decision_log::timing::wait(method, method == "compaction.setup");
        let profile = crate::cc_step_lane::profile::phase(crate::cc_step_lane::profile::MC_WAIT);
        let reply = tokio::time::timeout(
            budget,
            self.transport
                .call(self.target.clone(), self.bind.clone(), body, options),
        )
        .await
        .map_err(|_| "compaction_deadline")?;
        drop(wait);
        drop(profile);
        let wire = match reply {
            Ok(wire) => wire,
            Err(CallError::Module(error)) if error.code == "invalid_params" => {
                if error
                    .detail
                    .as_ref()
                    .and_then(|detail| detail["field"].as_str())
                    == Some("params.serializer_profile")
                {
                    return Err("invalid_params: params.serializer_profile".into());
                }
                return Err(format!("invalid_params: {}", error.message));
            }
            Err(CallError::Module(error)) => return Err(error.code),
            Err(_) => return Err("compaction_unavailable".into()),
        };
        if wire.len() > MAX_ROLE_BODY_BYTES {
            return Err("compaction_reply_too_large".into());
        }
        Ok(wire)
    }
    async fn rpc<T: Serialize, R: DeserializeOwned>(
        &self,
        method: &str,
        params: &T,
        budget: Duration,
    ) -> Result<R, String> {
        serde_json::from_slice(&self.raw(method, params, budget).await?)
            .map_err(|_| "compaction_invalid_reply".into())
    }
    pub async fn catalog(
        &self,
        request: &cortexkit_role_tool_provider::catalog::CatalogRequest,
    ) -> Result<cortexkit_role_tool_provider::catalog::CatalogAnswer, String> {
        self.rpc("tool.catalog", request, Duration::from_secs(5))
            .await
    }
}
#[async_trait]
impl Provider for RoleClient {
    async fn catalog(
        &self,
        request: &cortexkit_role_tool_provider::catalog::CatalogRequest,
    ) -> Result<cortexkit_role_tool_provider::catalog::CatalogAnswer, String> {
        RoleClient::catalog(self, request).await
    }
    async fn describe(&self) -> Result<Value, String> {
        self.rpc(
            "role.describe",
            &serde_json::json!({}),
            Duration::from_secs(5),
        )
        .await
    }
    async fn setup(&self, request: &SetupRequest, budget: Duration) -> Result<Vec<u8>, String> {
        self.raw("compaction.setup", request, budget).await
    }
    async fn view_get(&self, request: &ViewGetRequest) -> Result<ViewGetAnswer, String> {
        self.rpc("view.get", request, Duration::from_secs(5)).await
    }
}
impl RideCall for RoleClient {
    async fn call(&self, request: RideRequest) -> Result<RideAnswer, ()> {
        request.check().map_err(|_| ())?;
        self.rpc(
            "compaction.ride",
            &request,
            Duration::from_millis(request.deadline_ms),
        )
        .await
        .map_err(|_| ())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    struct UnknownProfile;
    #[async_trait]
    impl Transport for UnknownProfile {
        async fn call(
            &self,
            _target: RouteTarget,
            bind: BindIdentity,
            body: Vec<u8>,
            _options: CallOptions,
        ) -> Result<Vec<u8>, CallError> {
            let bind = serde_json::to_value(bind).unwrap();
            assert_eq!(bind["harness"], "runner");
            let request: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(request["method"], "compaction.setup");
            Err(CallError::Module(
                subc_protocol::ErrorBody::new("invalid_params", "not supported")
                    .with_detail(serde_json::json!({"field":"params.serializer_profile"})),
            ))
        }
    }
    #[tokio::test]
    async fn unknown_serializer_profile_is_refused_by_field_name_on_runner_route() {
        let client = RoleClient::new(
            Arc::new(UnknownProfile),
            "magic-context".into(),
            "/project".into(),
            "session".into(),
        );
        let request = SetupRequest::new(
            "session",
            "claude-code",
            "setup",
            serde_json::Map::new(),
            "model",
            1,
        );
        assert_eq!(
            Provider::setup(&client, &request, Duration::from_secs(1))
                .await
                .unwrap_err(),
            "invalid_params: params.serializer_profile"
        );
    }
}
