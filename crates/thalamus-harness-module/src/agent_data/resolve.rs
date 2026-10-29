//! Keep wire references separate from the frozen keys used by stores and Engram.
use super::*;
use crate::app_reader::resolve::{DaemonEntorhinal, Entorhinal};
use cortexkit_agent_identity::{AgentSessionForRefParams, AgentSessionForRefReply};
use cortexkit_project_identity::{Outcome, RefusalCode as IdentityRefusal};
use cortexkit_role_agent_data::refs::Ref;
use std::{path::PathBuf, sync::Arc};
use subc_client_rs::{consumer::SubcConsumer, ConsumerIdentity, ConsumerOptions};
use thalamus_harness::agent_data::SessionRecord;

pub(crate) struct LiveLookup {
    connection_file: PathBuf,
    root: PathBuf,
    principal: Option<ConsumerIdentity>,
    consumer: tokio::sync::Mutex<Option<Arc<SubcConsumer>>>,
}
impl LiveLookup {
    pub(crate) fn new(
        connection_file: PathBuf,
        root: PathBuf,
        nonce: Option<&subc_os::LaunchNonce>,
    ) -> Self {
        Self {
            connection_file,
            root,
            principal: nonce.map(|nonce| ConsumerIdentity {
                module_id: crate::MODULE_ID.into(),
                launch_nonce: nonce.value().into(),
            }),
            consumer: tokio::sync::Mutex::new(None),
        }
    }
}
#[async_trait::async_trait]
impl Entorhinal for LiveLookup {
    async fn request(
        &self,
        method: &str,
        params: Value,
    ) -> Result<Value, thalamus_app_reader::source::ReadError> {
        use thalamus_app_reader::source::ReadError;
        let principal = self.principal.clone().ok_or_else(|| {
            ReadError::new("provider_unavailable", "agent-data lookup is unattested")
        })?;
        let mut slot = self.consumer.lock().await;
        if slot.is_none() {
            *slot = Some(Arc::new(
                SubcConsumer::connect(&self.connection_file, ConsumerOptions::default())
                    .await
                    .map_err(|e| ReadError::new("provider_unavailable", e.to_string()))?,
            ));
        }
        let consumer = slot.as_ref().expect("connected consumer").clone();
        drop(slot);
        DaemonEntorhinal {
            consumer,
            identity: subc_protocol::BindIdentity::new(
                self.root.clone(),
                crate::MODULE_ID,
                "agent-data",
            ),
            principal,
        }
        .request(method, params)
        .await
    }
}

pub(crate) struct References(Vec<(Ref, Ref)>);
impl References {
    pub(crate) fn resolve(
        ledger: &thalamus_harness::Ledger,
        participant: Option<&Participant>,
        request: &Request,
        lookup: Option<&dyn Entorhinal>,
    ) -> Result<(Self, Request), ErrorBody> {
        let mut pairs = Vec::new();
        let mut params = request.params();
        let records = ledger.agent_session_records().map_err(unavailable)?;
        for (index, reference) in request.refs().into_iter().flatten().enumerate() {
            // A local frozen-key match must work without any Entorhinal traffic.
            let local = records
                .iter()
                .any(|r| r.reference().as_ref() == Some(reference))
                || (reference.ref_kind == "opencode-session"
                    && participant
                        .and_then(|p| p.opencode.as_ref())
                        .is_some_and(|p| p.engine.lookup(&reference.r#ref).is_ok()));
            let key = if local {
                reference.clone()
            } else if let Some(lookup) = lookup {
                let params = serde_json::to_value(AgentSessionForRefParams::new(
                    reference.ref_kind.clone(),
                    reference.r#ref.clone(),
                ))
                .map_err(unavailable)?;
                let reply = tokio::runtime::Handle::current()
                    .block_on(lookup.request("agent.session_for_ref", params))
                    .map_err(|e| unavailable(e.message))?;
                let reply: Outcome<AgentSessionForRefReply> =
                    serde_json::from_value(reply).map_err(unavailable)?;
                let binding = match reply {
                    Outcome::Success(success) => success.result,
                    Outcome::Refusal(refusal) if refusal.code == IdentityRefusal::NotFound => {
                        return Err(unknown(reference));
                    }
                    Outcome::Refusal(refusal) => return Err(unavailable(refusal.message)),
                };
                if binding.ref_kind != reference.ref_kind || binding.session_ref != reference.r#ref
                {
                    return Err(unavailable(
                        "Entorhinal returned a different session reference",
                    ));
                }
                let record = SessionRecord {
                    harness: serde_json::from_value(serde_json::json!(binding.harness))
                        .map_err(unavailable)?,
                    native_id: thalamus_harness::NativeSessionId(
                        binding
                            .session_id
                            .filter(|s| !s.is_empty())
                            .ok_or_else(|| {
                                unavailable("Entorhinal session binding has no native session")
                            })?,
                    ),
                    project_root: binding.project_root.filter(|s| !s.is_empty()).ok_or_else(
                        || unavailable("Entorhinal session binding has no project root"),
                    )?,
                    lane: String::new(),
                };
                let key = record.reference().ok_or_else(|| unknown(reference))?;
                if key.ref_kind != reference.ref_kind {
                    return Err(unavailable("Entorhinal returned a different harness"));
                }
                key
            } else {
                // When no lookup is available, pass the reference through unchanged.
                reference.clone()
            };
            params["refs"][index] = serde_json::to_value(&key).map_err(unavailable)?;
            pairs.push((key, reference.clone()));
        }
        let normalized = Request::decode(request.op().method(), &params)?;
        Ok((Self(pairs), normalized))
    }

    /// Rewrite only reference fields, never messages, digests, or stream bytes.
    /// Cached replies are stored with frozen keys and re-echoed for each request.
    pub(crate) fn echo(&self, value: &mut Value) {
        match value {
            Value::Array(values) => values.iter_mut().for_each(|v| self.echo(v)),
            Value::Object(object) => {
                for field in ["ref", "sessionRef"] {
                    if let Some((_, original)) = self.0.iter().find(|(key, _)| {
                        object.get(field).and_then(Value::as_str) == Some(key.r#ref.as_str())
                            && object
                                .get("ref_kind")
                                .is_none_or(|kind| kind == &key.ref_kind)
                    }) {
                        object.insert(field.into(), Value::String(original.r#ref.clone()));
                        if object.contains_key("ref_kind") {
                            object.insert(
                                "ref_kind".into(),
                                Value::String(original.ref_kind.clone()),
                            );
                        }
                    }
                }
                object.values_mut().for_each(|v| self.echo(v));
            }
            _ => {}
        }
    }
}
fn unavailable(error: impl std::fmt::Display) -> ErrorBody {
    ErrorBody::new(RefusalCode::Unavailable, error.to_string())
}
fn unknown(reference: &Ref) -> ErrorBody {
    ErrorBody::with_typed_detail(
        Detail::UnknownRef(UnknownRefDetail::new(&reference.ref_kind, &reference.r#ref)),
        "Entorhinal has no binding for this session reference",
    )
}
