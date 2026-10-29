//! Keep wire references separate from the frozen keys used by stores and Engram.
use super::*;
use crate::app_reader::resolve::{DaemonEntorhinal, Entorhinal};
use cortexkit_agent_identity::{AgentSessionForRefParams, AgentSessionForRefReply};
use cortexkit_project_identity::{Outcome, RefusalCode as IdentityRefusal};
use cortexkit_role_agent_data::refs::Ref;
use std::{path::PathBuf, sync::Arc};
use subc_client_rs::{consumer::SubcConsumer, ConsumerIdentity, ConsumerOptions};
use thalamus_app_reader::source::ReadError;
use thalamus_harness::agent_data::SessionRecord;

const LOOKUP_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

#[async_trait::async_trait]
trait Connect: Send + Sync {
    async fn connect(&self) -> Result<Arc<dyn Entorhinal>, ReadError>;
}

pub(crate) struct LiveLookup {
    connector: Box<dyn Connect>,
    connection: tokio::sync::Mutex<Option<Arc<dyn Entorhinal>>>,
}
struct DaemonConnector {
    connection_file: PathBuf,
    root: PathBuf,
    principal: Option<ConsumerIdentity>,
}
impl LiveLookup {
    pub(crate) fn new(
        connection_file: PathBuf,
        root: PathBuf,
        nonce: Option<&subc_os::LaunchNonce>,
    ) -> Self {
        Self {
            connector: Box::new(DaemonConnector {
                connection_file,
                root,
                principal: nonce.map(|nonce| ConsumerIdentity {
                    module_id: crate::MODULE_ID.into(),
                    launch_nonce: nonce.value().into(),
                }),
            }),
            connection: tokio::sync::Mutex::new(None),
        }
    }
}
#[async_trait::async_trait]
impl Connect for DaemonConnector {
    async fn connect(&self) -> Result<Arc<dyn Entorhinal>, ReadError> {
        let principal = self.principal.clone().ok_or_else(|| {
            ReadError::new("provider_unavailable", "agent-data lookup is unattested")
        })?;
        Ok(Arc::new(BoundedConnection(DaemonEntorhinal {
            consumer: Arc::new(
                SubcConsumer::connect(&self.connection_file, ConsumerOptions::default())
                    .await
                    .map_err(|e| ReadError::new("provider_unavailable", e.to_string()))?,
            ),
            identity: subc_protocol::BindIdentity::new(
                self.root.clone(),
                crate::MODULE_ID,
                "agent-data",
            ),
            principal,
        })))
    }
}
struct BoundedConnection(DaemonEntorhinal);
#[async_trait::async_trait]
impl Entorhinal for BoundedConnection {
    async fn request(&self, method: &str, params: Value) -> Result<Value, ReadError> {
        self.0
            .request_with_timeout(method, params, LOOKUP_TIMEOUT)
            .await
    }
}
#[async_trait::async_trait]
impl Entorhinal for LiveLookup {
    async fn request(&self, method: &str, params: Value) -> Result<Value, ReadError> {
        let deadline = tokio::time::Instant::now() + LOOKUP_TIMEOUT;
        let connection = tokio::time::timeout_at(deadline, async {
            let mut slot = self.connection.lock().await;
            if slot.is_none() {
                *slot = Some(self.connector.connect().await?);
            }
            Ok::<_, ReadError>(slot.as_ref().expect("connected lookup").clone())
        })
        .await
        .map_err(|_| lookup_timeout())??;
        let result = tokio::time::timeout_at(deadline, connection.request(method, params))
            .await
            .unwrap_or_else(|_| Err(lookup_timeout()));
        if result
            .as_ref()
            .is_err_and(|error| error.code == "provider_unavailable")
        {
            let mut slot = self.connection.lock().await;
            // A late failure from an earlier connection must not evict a newer cached connection.
            if slot
                .as_ref()
                .is_some_and(|cached| Arc::ptr_eq(cached, &connection))
            {
                *slot = None;
            }
        }
        result
    }
}
fn lookup_timeout() -> ReadError {
    ReadError::new(
        "provider_unavailable",
        "Entorhinal session lookup timed out",
    )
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
                    _ => return Err(unavailable("unrecognized Entorhinal session lookup reply")),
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

    /// Echo the caller's reference pair, never messages, digests, or stream bytes.
    /// `sessionRef` stays the Engram source id the bytes were admitted under: the
    /// per-folder reference computed from the native session, which never changes once
    /// the session's stream exists. Entorhinal seals that exact stream, independently of
    /// the echoed `(ref_kind, ref)` pair. Cached replies are stored under that per-folder
    /// reference and re-echoed for each request.
    pub(crate) fn echo(&self, value: &mut Value) {
        match value {
            Value::Array(values) => values.iter_mut().for_each(|v| self.echo(v)),
            Value::Object(object) => {
                if let Some((_, original)) = self.0.iter().find(|(key, _)| {
                    object.get("ref").and_then(Value::as_str) == Some(key.r#ref.as_str())
                        && object
                            .get("ref_kind")
                            .is_none_or(|kind| kind == &key.ref_kind)
                }) {
                    object.insert("ref".into(), Value::String(original.r#ref.clone()));
                    if object.contains_key("ref_kind") {
                        object.insert("ref_kind".into(), Value::String(original.ref_kind.clone()));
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

#[cfg(test)]
mod tests;
