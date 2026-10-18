use crate::{Error, MODULE_ID};
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex};
use thalamus_harness::{contract::*, ledger::*};

pub type SharedLedger = Arc<Mutex<Ledger>>;

#[derive(Debug, Deserialize)]
#[serde(tag = "method", deny_unknown_fields)]
pub enum Request {
    #[serde(rename = "harness.describe")]
    Describe {},
    #[serde(rename = "harness.open")]
    Open { params: OpenParams },
    #[serde(rename = "harness.close")]
    Close { params: SessionParams },
    #[serde(rename = "harness.read")]
    Read { params: ReadParams },
    #[serde(rename = "harness.status")]
    Status { params: SessionParams },
    #[serde(rename = "harness.delete")]
    Delete { params: SessionParams },
    #[serde(rename = "harness.interrupt")]
    Interrupt { params: SessionParams },
    #[serde(rename = "harness.deliver")]
    Deliver { params: DeliveryParams },
    #[serde(rename = "harness.user_session.enroll")]
    UserEnroll {
        params: crate::user_bridge::EnrollParams,
    },
    #[serde(rename = "harness.user_session.unenroll")]
    UserUnenroll {
        params: crate::user_bridge::UnenrollParams,
    },
    #[serde(rename = "harness.user_session.list")]
    UserList {
        #[serde(default)]
        params: crate::user_bridge::ListParams,
    },
}

/// Harnesses `harness.open` can name. OpenCode's major version is a host fact the module
/// reports, not a separate id, so both majors open as `opencode`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OpenHarness {
    #[default]
    Opencode,
    Pi,
    #[serde(rename = "claude-code")]
    ClaudeCode,
}
impl OpenHarness {
    pub fn identity(self) -> HarnessIdentity {
        match self {
            Self::Opencode => HarnessIdentity::Opencode,
            Self::Pi => HarnessIdentity::Pi,
            Self::ClaudeCode => HarnessIdentity::ClaudeCode,
        }
    }
}

/// The model a new session starts with. Fields are in alphabetical order so this struct
/// serializes to the same bytes inside the describe reply, whose object keys are sorted.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct OpenModel {
    pub id: String,
    pub provider: String,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct OpenParams {
    pub harness: OpenHarness,
    /// Optional only while decoding, so that a missing root gets a named refusal from
    /// `check` instead of an anonymous decode error.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_root: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<OpenModel>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub native_id: Option<NativeSessionId>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub requires_magic_context: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<SessionScope>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub native_tools: Vec<crate::native_tools::Selection>,
}

/// A configured project root that an open's `project_root` must equal, or the root an
/// already-open session for the same caller was opened with.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RootSource {
    MagicContext,
    NativeTools,
    OpenSession,
}

/// Named `harness.open` refusals, sent as `{"ok":false,"error":<name>}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpenRefusal {
    ProjectRootMissing,
    ProjectRootRelative,
    ModelInvalid,
    ProjectRootMismatch(RootSource),
}
impl OpenRefusal {
    pub fn reply(self) -> serde_json::Value {
        let error = match self {
            Self::ProjectRootMissing => "project_root_missing",
            Self::ProjectRootRelative => "project_root_relative",
            Self::ModelInvalid => "model_invalid",
            Self::ProjectRootMismatch(source) => {
                return serde_json::json!({"ok":false,"error":"project_root_mismatch","differs_from":source})
            }
        };
        serde_json::json!({"ok":false,"error":error})
    }
}

impl OpenParams {
    /// Validate what the module can judge without a host, and return the project root.
    /// A JSON string is always UTF-8 once decoded: a non-UTF-8 root (raw invalid bytes or
    /// a lone surrogate escape) never reaches this point, because the request decoder
    /// refuses the whole frame as `invalid_request`.
    pub fn check(&self) -> Result<std::path::PathBuf, OpenRefusal> {
        let root = self
            .project_root
            .as_deref()
            .ok_or(OpenRefusal::ProjectRootMissing)?;
        if !std::path::Path::new(root).is_absolute() {
            return Err(OpenRefusal::ProjectRootRelative);
        }
        if self
            .model
            .as_ref()
            .is_some_and(|model| model.provider.is_empty() || model.id.is_empty())
        {
            return Err(OpenRefusal::ModelInvalid);
        }
        Ok(root.into())
    }
}

/// One admitted session as `harness.describe` reports it under `sessions`. Fields are in
/// alphabetical order so serializing this struct gives the same bytes as the describe
/// reply, whose object keys are sorted. Core reads `turn_end_quality` here: `weak` means it
/// keeps its own quiet-period heuristics for this session, `strong` means it may drop them.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SessionDescription {
    pub harness: HarnessIdentity,
    pub lane: String,
    pub model: Option<OpenModel>,
    pub native_id: NativeSessionId,
    pub native_tools: Vec<crate::native_tools::Registration>,
    pub project_root: Option<String>,
    pub session: SessionId,
    pub turn_end_quality: Quality,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unreachable: Vec<String>,
    pub version: String,
}

pub fn open_reply(
    session: SessionHandle,
    native_tools: Vec<crate::native_tools::Registration>,
    disabled: bool,
    unreachable: Vec<String>,
    session_ref: &str,
) -> serde_json::Value {
    let mut reply = serde_json::json!({"ok":true,"session":session,"session_ref":session_ref,"native_tools":native_tools});
    if disabled {
        reply["native_tools_disabled"] = serde_json::json!(true);
    }
    if !unreachable.is_empty() {
        reply["unreachable"] = serde_json::json!(unreachable);
    }
    reply
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SessionScope {
    #[serde(deserialize_with = "scope_owner")]
    pub owner: subc_protocol::Principal,
    #[serde(rename = "ref")]
    pub scope_ref: String,
    pub epoch: u64,
}
fn scope_owner<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<subc_protocol::Principal, D::Error> {
    let mut owner = serde_json::Value::deserialize(deserializer)?;
    if let Some(module) = owner
        .as_str()
        .and_then(|owner| owner.strip_prefix("reserved:"))
    {
        owner = serde_json::json!({"kind":"reserved","module_id":module});
    }
    // Accept reserved:<module> on the management wire, then use SUBC's owner
    // decoder to reject a direct local client's non-module identity.
    let selector: subc_protocol::scope::ScopeSelector = serde_json::from_value(
        serde_json::json!({"owner":owner,"ref":"decode-owner","scope_epoch":1}),
    )
    .map_err(serde::de::Error::custom)?;
    Ok(selector.owner)
}
impl SessionScope {
    pub fn selector(&self) -> subc_protocol::scope::ScopeSelector {
        subc_protocol::scope::ScopeSelector {
            owner: self.owner.clone(),
            scope_ref: self.scope_ref.clone(),
            scope_epoch: Some(self.epoch),
        }
    }
    pub fn ledger_id(&self) -> ScopeId {
        // Preserve owner and epoch as well as ref: reuse of a scope name must
        // not grant a provider the old epoch's delivery authority.
        ScopeId(serde_json::to_string(self).expect("scope is JSON"))
    }
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionParams {
    pub session: SessionId,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ReadParams {
    pub session: SessionId,
    pub cursor: Option<String>,
    pub limit: usize,
}

// Reject unknown delivery RPC fields here. The ledger's DeliveryRequest also
// deserializes older persisted receipts, so wire-only strictness stays in this DTO.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeliveryParams {
    delivery_id: DeliveryId,
    session: SessionId,
    class: DeliveryClass,
    origin: DeliveryOrigin,
    text: String,
    caller: DeliveryCaller,
    hold_limit: Option<HoldLimit>,
}
impl From<DeliveryParams> for DeliveryRequest {
    fn from(p: DeliveryParams) -> Self {
        Self {
            delivery_id: p.delivery_id,
            session: p.session,
            class: p.class,
            origin: p.origin,
            text: p.text,
            caller: p.caller,
            hold_limit: p.hold_limit,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct DeliverRefusal {
    pub ok: bool,
    pub error: DeliverError,
    pub receipt: Receipt,
}

pub fn describe() -> serde_json::Value {
    serde_json::json!({"module_id":MODULE_ID,"contract_version":1,"operations":["harness.describe","harness.open","harness.deliver","harness.close","harness.delete","harness.interrupt","harness.read","harness.status"],"adapters":crate::opencode::descriptions(),"admitted_adapters":0,"sessions":[]})
}

pub fn dispatch(request: Request, ledger: &SharedLedger) -> Result<serde_json::Value, Error> {
    match request {
        // Without a running adapter manager there is no bridge listener to admit on.
        Request::UserEnroll { .. } | Request::UserUnenroll { .. } | Request::UserList { .. } => {
            Ok(serde_json::json!({"ok":false,"error":"user_bridge_disabled"}))
        }
        Request::Describe {} => Ok(describe()),
        Request::Open { params } => Ok(match params.check() {
            Err(refusal) => refusal.reply(),
            Ok(_) => serde_json::json!({"ok":false,"error":"no_adapter"}),
        }),
        Request::Close { .. }
        | Request::Delete { .. }
        | Request::Interrupt { .. }
        | Request::Read { .. }
        | Request::Status { .. } => Ok(serde_json::json!({"ok":false,"error":"no_adapter"})),
        Request::Deliver { params } => {
            let mut ledger = ledger.lock().map_err(|_| "ledger mutex poisoned")?;
            let request = DeliveryRequest::from(params);
            let id = request.delivery_id.clone();
            let admission = ledger.accept(request, crate::now())?;
            // Acceptance is durable before refusal. A duplicate of an accepted row
            // after a crash can finish this transition without pretending a host ran.
            let receipt = if matches!(admission.receipt.state, ReceiptState::Accepted) {
                ledger.transition(
                    &id,
                    ReceiptState::NotSent {
                        reason: NotSentReason::AdapterRefused {
                            refusal: DeliverError::NoAdapter,
                        },
                    },
                    crate::now(),
                )?
            } else {
                admission.receipt
            };
            Ok(serde_json::to_value(DeliverRefusal {
                ok: false,
                error: DeliverError::NoAdapter,
                receipt,
            })?)
        }
    }
}

pub async fn dispatch_live(
    request: Request,
    caller: Option<&str>,
    manager: &crate::opencode::Manager,
) -> Result<serde_json::Value, Error> {
    dispatch_live_as(request, caller, None, manager).await
}

/// `dispatch_live` with the daemon-stamped principal of the caller's route, which the
/// user-session operations check. Without a principal they refuse the caller.
pub async fn dispatch_live_as(
    request: Request,
    caller: Option<&str>,
    principal: Option<&subc_protocol::Principal>,
    manager: &crate::opencode::Manager,
) -> Result<serde_json::Value, Error> {
    dispatch_live_scoped(request, caller, principal, manager, None).await
}
pub(crate) async fn dispatch_live_scoped(
    request: Request,
    caller: Option<&str>,
    principal: Option<&subc_protocol::Principal>,
    manager: &crate::opencode::Manager,
    event_stamp: Option<&subc_protocol::scope::ScopeStamp>,
) -> Result<serde_json::Value, Error> {
    let Some(caller) = caller else {
        return Ok(serde_json::json!({"ok":false,"error":"not_admitted"}));
    };
    match request {
        Request::Describe {} => {
            let mut description = describe();
            description["sessions"] = serde_json::to_value(manager.sessions().await)?;
            Ok(description)
        }
        Request::Open { params } => {
            let project_root = match params.check() {
                Ok(root) => root,
                Err(refusal) => return Ok(refusal.reply()),
            };
            match manager
                .open_session_with_event_stamp(
                    caller,
                    crate::opencode::OpenOptions {
                        harness: params.harness,
                        native: params.native_id.as_ref(),
                        requires_magic_context: params.requires_magic_context,
                        scope: params.scope.as_ref(),
                        project_root: Some(&project_root),
                        model: params.model.as_ref(),
                        native_tools: &params.native_tools,
                    },
                    event_stamp,
                )
                .await
            {
                Ok(session) => {
                    let native_tools = manager.native_registrations(caller).await;
                    let session_ref = thalamus_harness::session_events::SessionBinding::new(
                        session.host.harness,
                        &project_root.to_string_lossy(),
                        &session.native_id.0,
                        None,
                    )
                    .expect("open harness has session event identity")
                    .session_ref;
                    let reply = open_reply(
                        session,
                        native_tools,
                        !params.native_tools.is_empty() && !manager.native_tools_enabled(),
                        manager.native_unreachable(caller).await,
                        session_ref.as_str(),
                    );
                    Ok(reply)
                }
                Err(crate::opencode::Refusal::NativeTools(error)) => Ok(error.reply()),
                Err(crate::opencode::Refusal::ProjectRootMismatch(source)) => {
                    Ok(OpenRefusal::ProjectRootMismatch(source).reply())
                }
                Err(error) => Ok(serde_json::json!({"ok":false,"error":error})),
            }
        }
        Request::Deliver { params } => {
            if let Some(holder) = manager.moving(caller, &params.session).await? {
                return Ok(
                    serde_json::json!({"ok":false,"error":"session_moving","holder":holder}),
                );
            }
            match manager.deliver(caller, params.into()).await {
                Ok(receipt) => Ok(serde_json::json!({"ok":true,"receipt":receipt})),
                Err(error) => Ok(serde_json::json!({"ok":false,"error":error})),
            }
        }
        Request::Close { params } => match manager.close(caller, &params.session).await {
            Ok(()) => Ok(serde_json::json!({"ok":true})),
            Err(error) => Ok(serde_json::json!({"ok":false,"error":error})),
        },
        Request::Read { params } => match manager
            .read(
                caller,
                &params.session,
                params.cursor.as_deref(),
                params.limit,
            )
            .await
        {
            Ok(page) => Ok(read_reply(page)?),
            Err(error) => Ok(serde_json::json!({"ok":false,"error":error})),
        },
        Request::Status { params } => match manager.status(caller, &params.session).await {
            Ok(status) => Ok(status),
            Err(error) => Ok(serde_json::json!({"ok":false,"error":error})),
        },
        Request::Delete { params } => {
            // Only the enrollment authority may learn whether an operator session is enrolled.
            let users = manager.user_session(principal, crate::user_bridge::Op::List);
            if users["sessions"].as_array().is_some_and(|sessions| {
                sessions
                    .iter()
                    .any(|s| s["session"].as_str() == Some(&params.session.0))
            }) {
                return Ok(serde_json::json!({"ok":false,"error":"unsupported_user_session"}));
            }
            Ok(manager.delete(caller, &params.session).await)
        }
        Request::Interrupt { params } => match manager.interrupt(caller, &params.session).await {
            Ok(()) => Ok(serde_json::json!({"ok":true})),
            Err(error) => Ok(serde_json::json!({"ok":false,"error":error})),
        },
        Request::UserEnroll { params } => {
            Ok(manager.user_session(principal, crate::user_bridge::Op::Enroll(params)))
        }
        Request::UserUnenroll { params } => {
            Ok(manager.user_session(principal, crate::user_bridge::Op::Unenroll(params)))
        }
        Request::UserList { .. } => {
            Ok(manager.user_session(principal, crate::user_bridge::Op::List))
        }
    }
}

pub fn read_reply(
    page: thalamus_harness::read_surface::Page,
) -> Result<serde_json::Value, serde_json::Error> {
    let mut reply = serde_json::to_value(page)?;
    reply["ok"] = true.into();
    Ok(reply)
}
pub fn status_reply(
    session: &SessionId,
    session_ref: &str,
    status: thalamus_harness::read_surface::Status,
) -> Result<serde_json::Value, serde_json::Error> {
    let mut reply = serde_json::to_value(status)?;
    reply["ok"] = true.into();
    reply["session"] = serde_json::to_value(session)?;
    reply["session_ref"] = session_ref.into();
    Ok(reply)
}
