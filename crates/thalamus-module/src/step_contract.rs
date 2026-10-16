//! Claude Code role requests over the gateway's existing daemon connection.
//! This client checks response correlation, raw view digests and capability pins;
//! it does not publish provider requests or persist state. Its caller must use
//! cc_step_state::LineageActor to record requests and answers before dispatch.

use async_trait::async_trait;
use cortexkit_role_compaction_provider as compaction;
use cortexkit_role_step_transform_provider as transform;
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{Map, Value};
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use subc_client_rs::{CallError, CallOptions, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};
use thalamus_core::mid::cc_step_state::StepFence;

pub mod adapters;
mod errors;
#[cfg(feature = "replay-harness")]
pub(crate) mod hook_tee;
pub(crate) mod reduce;
#[cfg(test)]
mod tests;
mod views;
pub use errors::{peer_failure, Failure};

fn status_envelope_overhead(status: &compaction::status::StepStatus) -> Result<usize, Failure> {
    debug_assert!(status.messages.is_empty() && !status.more);
    serde_json::to_vec(&compaction::OpRequest::new("compaction.step", status))
        .map(|wire| wire.len())
        .map_err(|_| Failure::local("encode"))
}

fn status_page_bytes(overhead: usize, payload: usize, more: bool) -> usize {
    // StepStatus omits `more` when false. The empty envelope already includes the
    // array brackets; the payload counts whole encoded messages and their commas.
    overhead + payload + if more { br#","more":true"#.len() } else { 0 }
}

fn step_answer_tag(answer: &compaction::answer::StepAnswer) -> &'static str {
    match answer {
        compaction::answer::StepAnswer::Noop { .. } => "noop",
        compaction::answer::StepAnswer::CompactionMessage { .. } => "compaction_message",
        compaction::answer::StepAnswer::Wait { .. } => "wait",
        compaction::answer::StepAnswer::Refuse { .. } => "refuse",
    }
}

#[async_trait]
pub trait StepTransport: Send + Sync {
    async fn call(
        &self,
        target: RouteTarget,
        bind: BindIdentity,
        body: Vec<u8>,
        options: CallOptions,
    ) -> Result<Vec<u8>, CallError>;
}

#[async_trait]
impl StepTransport for SubcConsumer {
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

#[derive(Clone, Debug, PartialEq)]
pub struct FrozenPlan {
    pub session: String,
    pub preset: Option<String>,
    pub params: Map<String, Value>,
    pub composition: Map<String, Value>,
    pub bundle: transform::claude_code::ClaudeCodeCapabilities,
    pub setup_descends_from: bool,
    pub declaration: transform::subscription::Declaration,
}

pub struct HookResult {
    pub fence: StepFence,
    pub answer: transform::answer::HookAnswer,
    pub wire: Vec<u8>,
}

pub struct VerifiedView {
    pub view: compaction::view::ViewRef,
    pub range: compaction::answer::Range,
    pub bytes: String,
}

/// Identities have no provider view ID. Magic Context recomputes this deterministic
/// ID from its answer for receipt matching, separately from its frozen view IDs.
pub(crate) fn identity_view_id(compaction_id: &str, version: u64) -> String {
    format!("identity:{compaction_id}:{version}")
}

pub struct StepResult {
    pub wire: Vec<u8>,
    pub answer: compaction::answer::StepAnswer,
    pub view: Option<VerifiedView>,
    /// The decoded replacement failed structural verification; `view` is absent.
    pub structural: Option<Failure>,
    pub cursor: Option<u64>,
}

pub struct SetupResult {
    pub wire: Vec<u8>,
    pub answer: compaction::setup::SetupAnswer,
    pub view: VerifiedView,
}

pub struct StepClient {
    transport: Arc<dyn StepTransport>,
    target: RouteTarget,
    bind: BindIdentity,
    session: String,
    lineage: Option<String>,
    plan: Option<FrozenPlan>,
    setup: Option<SetupResult>,
    request_sequence: Mutex<u64>,
    bootstrap: Option<compaction::bootstrap::BootstrapReceipt>,
    first_step_pending: std::sync::atomic::AtomicBool,
}

fn reject_filled_status(status: &compaction::status::StepStatus) -> Result<(), Failure> {
    // Magic Context (MC) treats `fill` as a request's reported input-token count. It
    // accepts that count only with admission, generation, and publication evidence
    // tying it to the request. The gateway lacks those proofs, so it refuses any `fill`;
    // sending one again requires a coordinated change with MC.
    if status.fill.is_some() {
        Err(Failure::local("fill_not_permitted"))
    } else {
        Ok(())
    }
}

impl StepClient {
    /// Reuse the gateway's existing SubcConsumer connection: the daemon attests
    /// its reserved:thalamus identity and binds admission to that connection.
    /// Bundle/body fields are compatibility data, not authentication.
    pub fn new(
        transport: Arc<dyn StepTransport>,
        module_id: String,
        project_root: String,
        session: String,
    ) -> Self {
        Self {
            transport,
            target: RouteTarget::ToolProvider { module_id },
            bind: BindIdentity::new(project_root, "claude-code", session.clone()),
            session,
            lineage: None,
            plan: None,
            setup: None,
            request_sequence: Mutex::new(0),
            bootstrap: None,
            first_step_pending: std::sync::atomic::AtomicBool::new(false),
        }
    }

    pub fn plan(&self) -> Result<&FrozenPlan, Failure> {
        self.plan
            .as_ref()
            .ok_or_else(|| Failure::local("undeclared_lane"))
    }

    #[cfg(feature = "replay-harness")]
    pub async fn replay_session_status(&self) -> Result<(String, Vec<u8>), CallError> {
        // Magic Context keys the conversation on the provider session this client was
        // bound with (`self.session`), which a fork may inherit from its parent lineage.
        // Never send the native Claude Code session id.
        let body = serde_json::to_vec(&serde_json::json!({
            "method": "session.status", "v": 1, "session_id": self.session,
        }))
        .expect("session status request is serializable");
        let tee_request = body.clone();
        let reply = self
            .transport
            .call(
                self.target.clone(),
                self.bind.clone(),
                body,
                CallOptions::default(),
            )
            .await;
        hook_tee::record(
            &tee_request,
            reply.as_ref().ok().map(Vec::as_slice),
            None,
            match &reply {
                Err(CallError::Module(error)) => Some(error.code.as_str()),
                Err(_) => Some("transport"),
                Ok(_) => None,
            },
        );
        let reply = reply?;
        Ok((self.session.clone(), reply))
    }

    async fn rpc<T: Serialize, R: DeserializeOwned>(
        &self,
        method: &str,
        params: &T,
        cap: usize,
        deadline: Instant,
    ) -> Result<(R, Vec<u8>), Failure> {
        self.rpc_with_hook_id(method, params, cap, deadline, None)
            .await
    }

    async fn rpc_with_hook_id<T: Serialize, R: DeserializeOwned>(
        &self,
        method: &str,
        params: &T,
        cap: usize,
        deadline: Instant,
        _hook_request_id: Option<&str>,
    ) -> Result<(R, Vec<u8>), Failure> {
        let body = serde_json::to_vec(&transform::OpRequest::new(method, params))
            .map_err(|_| Failure::local("encode"))?;
        if body.len() >= cap.min(transform::claude_code::MAX_ENVELOPE_BYTES) {
            return Err(peer_failure(
                "provider_message_too_large",
                None,
                "Encoded role request exceeds the negotiated envelope cap",
            ));
        }
        let remaining = deadline
            .checked_duration_since(Instant::now())
            .filter(|d| !d.is_zero())
            .ok_or_else(|| Failure::local("late"))?;
        let options = CallOptions {
            timeout: remaining,
            ..CallOptions::default()
        };
        let first_step = method == "compaction.step"
            && self
                .first_step_pending
                .swap(false, std::sync::atomic::Ordering::Relaxed);
        let wait = thalamus_core::decision_log::timing::wait(method, first_step);
        let profile = crate::cc_step_lane::profile::phase(crate::cc_step_lane::profile::MC_WAIT);
        #[cfg(feature = "replay-harness")]
        let tee_request = body.clone();
        let result = tokio::time::timeout(
            remaining,
            self.transport
                .call(self.target.clone(), self.bind.clone(), body, options),
        )
        .await;
        drop(wait);
        drop(profile);
        let reply_was_late = Instant::now() >= deadline;
        #[cfg(feature = "replay-harness")]
        {
            let error_code = match &result {
                Ok(Err(CallError::Module(error))) => Some(error.code.as_str()),
                Ok(Err(_)) => Some("transport"),
                Err(_) => Some("late"),
                Ok(Ok(_)) => None,
            };
            let lost = hook_tee::record(
                &tee_request,
                result
                    .as_ref()
                    .ok()
                    .and_then(|reply| reply.as_ref().ok())
                    .map(Vec::as_slice),
                _hook_request_id,
                error_code,
            );
            if lost {
                return Err(Failure::local("replay_hook_crash"));
            }
        }
        let wire = match result {
            Ok(Ok(wire)) => wire,
            Ok(Err(CallError::Module(error))) => {
                errors::module_result(&error.code, &error.message)?
            }
            Ok(Err(error)) => {
                return Err(Failure::Unavailable {
                    code: "transport".into(),
                    message: error.to_string(),
                })
            }
            Err(_) => return Err(Failure::local("late")),
        };
        if reply_was_late {
            return Err(Failure::local("late"));
        }
        if wire.len() >= transform::claude_code::MAX_ENVELOPE_BYTES {
            return Err(Failure::local("envelope_too_large"));
        }
        let reply = serde_json::from_slice(&wire).map_err(|_| Failure::local("invalid_reply"))?;
        Ok((reply, wire))
    }

    pub async fn declare(
        &mut self,
        mut request: transform::subscription::DeclareRequest,
        session: String,
        budget: Duration,
    ) -> Result<&FrozenPlan, Failure> {
        if self.plan.is_some() {
            return Err(Failure::local("already_declared"));
        }
        if session != self.session {
            return Err(Failure::local("session"));
        }
        let deadline = Instant::now() + budget;
        let expected = request
            .claude_code
            .as_ref()
            .ok_or_else(|| Failure::local("claude_code"))?;
        let (discovery, _): (Value, _) = self
            .rpc(
                "role.describe",
                &serde_json::json!({}),
                transform::claude_code::MAX_ENVELOPE_BYTES,
                deadline,
            )
            .await?;
        let step = serde_json::from_value(discovery.clone())
            .map_err(|_| Failure::local("role.describe"))?;
        let comp: compaction::describe::RoleDescribe =
            serde_json::from_value(discovery).map_err(|_| Failure::local("role.describe"))?;
        let bundle = crate::attach_check::freeze_step_bundle(&step, &comp, expected)
            .map_err(|_| Failure::local("claude_code"))?;
        if request
            .params
            .get("serializer_profile")
            .and_then(Value::as_str)
            != Some(bundle.profile.as_str())
            || request.params.get("observation").and_then(Value::as_str) != Some("answer")
        {
            return Err(Failure::local("params"));
        }
        request.claude_code = Some(bundle.clone());
        let (declaration, _): (transform::subscription::Declaration, _) = self
            .rpc(
                "transform.declare",
                &request,
                transform::claude_code::MAX_ENVELOPE_BYTES,
                deadline,
            )
            .await?;
        if declaration.claude_code.as_ref() != Some(&bundle) || !declaration.check().is_empty() {
            return Err(Failure::local("claude_code"));
        }
        self.plan = Some(FrozenPlan {
            session,
            preset: request.preset,
            params: request.params,
            composition: request.composition.unwrap_or_default(),
            bundle,
            setup_descends_from: comp.setup_descends_from,
            declaration,
        });
        self.plan()
    }

    pub async fn setup(
        &mut self,
        request: compaction::setup::SetupRequest,
        sources: &[thalamus_core::mid::cc_step_state::SourceMessage],
        budget: Duration,
    ) -> Result<&SetupResult, Failure> {
        if self.setup.is_some() {
            return Err(Failure::local("setup_already_recorded"));
        }
        let plan = self.plan()?;
        if request.session != plan.session
            || request.harness != "claude-code"
            || request.claude_code.as_ref() != Some(&plan.bundle)
            || request.preset != plan.preset
            || request.params != plan.params
            || request.composition != plan.composition
        {
            return Err(Failure::local("setup_plan_drift"));
        }
        let deadline = Instant::now() + budget;
        let (answer, wire): (compaction::setup::SetupAnswer, _) = self
            .rpc(
                "compaction.setup",
                &request,
                plan.bundle.caps.ingress_envelope_bytes,
                deadline,
            )
            .await?;
        if answer.request_id() != request.request_id {
            return Err(Failure::local("superseded_request"));
        }
        let initial = match &answer {
            compaction::setup::SetupAnswer::Ready { initial, .. } => initial,
            compaction::setup::SetupAnswer::Refuse {
                code,
                reason,
                provider_code,
                ..
            } => {
                return Err(peer_failure(
                    code.as_str(),
                    provider_code.as_deref(),
                    reason,
                ))
            }
        };
        initial
            .check()
            .map_err(|_| Failure::local("range_inverted"))?;
        let end = request
            .newest
            .as_ref()
            .map_or(Some(0), |m| m.ordinal.checked_add(1))
            .ok_or_else(|| Failure::local("range_beyond_newest"))?;
        if initial.range.to > end {
            return Err(Failure::local("range_beyond_newest"));
        }
        let view = self
            .verify_view(
                initial,
                None,
                &request.request_id,
                request
                    .lineage_id
                    .as_deref()
                    .ok_or_else(|| Failure::local("lineage_id"))?,
                sources,
                deadline,
            )
            .await
            .map_err(views::ViewFailure::into_failure)?;
        self.lineage = request.lineage_id.clone();
        self.setup = Some(SetupResult { answer, view, wire });
        self.first_step_pending
            .store(true, std::sync::atomic::Ordering::Relaxed);
        Ok(self.setup.as_ref().unwrap())
    }

    pub async fn hook(
        &self,
        request: &transform::hook::HookCall,
        fence: &StepFence,
        budget: Duration,
    ) -> Result<HookResult, Failure> {
        let plan = self.plan()?;
        if request.session != plan.session
            || request.harness != "claude-code"
            || request.preset != plan.preset
            || request.params != plan.params
            || request.subject_mid.as_deref() != Some(fence.source_mid.as_str())
            || request.lineage_id != self.lineage
            || self.setup.is_none()
            || fence.declaration_generation != plan.bundle.provider_generation
        {
            return Err(Failure::local("hook_fence"));
        }
        request
            .check_host_fields()
            .map_err(|_| Failure::local("hook_fence"))?;
        let raw = request
            .raw_message
            .as_deref()
            .ok_or_else(|| Failure::local("raw_message"))?;
        let decoded_raw = serde_json::value::RawValue::from_string(raw.to_string())
            .map_err(|_| Failure::local("raw_message"))?;
        let native = crate::cc_step_codec::IngestMessage::from_raw(&decoded_raw)
            .map_err(|_| Failure::local("raw_message"))?;
        if native.raw().get() != raw {
            return Err(Failure::local("raw_message"));
        }
        if compaction::view::sha256(raw.as_bytes()) != fence.input_digest
            || serde_json::from_str::<Value>(raw).ok().as_ref() != request.message.as_ref()
        {
            return Err(Failure::local("hook_fence"));
        }
        let declared = plan
            .declaration
            .subscriptions
            .iter()
            .find(|s| s.hook == request.subject.hook() && s.phase == request.subject.phase())
            .ok_or_else(|| Failure::local("not_subscribed"))?;
        let lane = transform::claude_code::ClaudeCodeLane::admit(
            transform::claude_code::PRINCIPAL,
            "consumer",
            Some(plan.bundle.clone()),
        )
        .map_err(|_| Failure::local("claude_code"))?;
        request
            .validate_claude_code(&lane, transform::claude_code::PRINCIPAL, "consumer")
            .map_err(|_| {
                peer_failure(
                    "provider_message_too_large",
                    None,
                    "Hook exceeds native lane caps",
                )
            })?;
        let (answer, wire) = self
            .rpc_with_hook_id(
                "transform.hook",
                request,
                plan.bundle.caps.hook_envelope_bytes,
                Instant::now() + budget.min(Duration::from_millis(declared.budget_ms)),
                Some(&fence.request_id),
            )
            .await?;
        transform::answer::check_answer(&request.subject, &declared.ops, None, &answer)
            .map_err(|_| Failure::local("disallowed_hook_answer"))?;
        Ok(HookResult {
            fence: fence.clone(),
            answer,
            wire,
        })
    }
}

impl StepClient {
    /// Split status messages by the negotiated encoded-envelope byte cap. The
    /// caller must persist a fresh request ID and deadline for each page so late
    /// replies cannot publish a view. An entry that cannot fit fails the call;
    /// no entry is truncated or sent alone over the cap.
    pub fn status_page(
        &self,
        mut status: compaction::status::StepStatus,
    ) -> Result<compaction::status::StepStatus, Failure> {
        reject_filled_status(&status)?;
        let bundle = &self.plan()?.bundle;
        let messages = std::mem::take(&mut status.messages);
        status.more = false;
        let overhead = status_envelope_overhead(&status)?;
        let cap = bundle
            .caps
            .ingress_envelope_bytes
            .min(transform::claude_code::MAX_ENVELOPE_BYTES);
        if overhead >= cap {
            return Err(peer_failure(
                "provider_message_too_large",
                None,
                "Native status metadata cannot fit its encoded envelope",
            ));
        }
        let count = messages.len();
        let mut payload = 0;
        for (index, message) in messages.into_iter().enumerate() {
            let bytes = compaction::status::message_bytes(&message);
            if bytes > bundle.caps.single_message_bytes {
                return Err(peer_failure(
                    "provider_message_too_large",
                    None,
                    "Native status message exceeds the negotiated cap",
                ));
            }
            let more = index + 1 < count;
            let candidate = payload + bytes + usize::from(index > 0);
            if status_page_bytes(overhead, candidate, more) >= cap {
                status.more = true;
                if status.messages.is_empty() {
                    return Err(peer_failure(
                        "provider_message_too_large",
                        None,
                        "Native status message cannot fit its encoded envelope",
                    ));
                }
                return Ok(status);
            }
            payload = candidate;
            status.messages.push(message);
            status.more = more;
        }
        Ok(status)
    }

    pub async fn step(
        &mut self,
        status: &compaction::status::StepStatus,
        fence: &compaction::fence::FenceState,
        sources: &[thalamus_core::mid::cc_step_state::SourceMessage],
        budget: Duration,
    ) -> Result<StepResult, Failure> {
        reject_filled_status(status)?;
        let plan = self.plan()?;
        if status.session != plan.session
            || status.harness != "claude-code"
            || status.request_id != fence.newest_request_id
            || status.newest.as_ref().map(|m| m.ordinal) != fence.newest_ordinal
            || status.last_applied.as_ref().map(|v| v.version) != fence.last_applied_version
            || self.setup.is_none()
            || self.lineage.as_deref() != Some(status.lineage_id.as_str())
            || fence.newest_ordinal == Some(u64::MAX)
        {
            return Err(Failure::local("request_fence"));
        }
        let frontier = sources.last().map(|source| compaction::status::MessageRef {
            ordinal: source.ordinal,
            mid: source.mid.clone(),
        });
        if status.newest != frontier {
            return Err(Failure::local("source_fence"));
        }
        for message in &status.messages {
            let source = sources
                .iter()
                .find(|source| source.mid == message.mid && source.ordinal == message.ordinal)
                .ok_or_else(|| Failure::local("source_fence"))?;
            if adapters::status_message(source)? != *message {
                return Err(Failure::local("source_fence"));
            }
        }
        let lane = transform::claude_code::ClaudeCodeLane::admit(
            transform::claude_code::PRINCIPAL,
            "consumer",
            Some(plan.bundle.clone()),
        )
        .map_err(|_| Failure::local("claude_code"))?;
        status
            .validate_claude_code(&lane, transform::claude_code::PRINCIPAL, "consumer")
            .map_err(|error| Failure::local(error.field))?;
        let deadline = Instant::now() + budget;
        let started = Instant::now();
        thalamus_core::decision_log::timing::step_sent(
            status
                .prefix_rebuilding
                .as_ref()
                .map(|reason| reason.reason.as_str()),
        );
        let (answer, wire): (compaction::answer::StepAnswer, _) = self
            .rpc(
                "compaction.step",
                status,
                plan.bundle.caps.ingress_envelope_bytes,
                deadline,
            )
            .await?;
        // Record the response kind before validation can reject it, without
        // serializing potentially large replacement messages just for their tag.
        thalamus_core::decision_log::timing::step_answered(step_answer_tag(&answer));
        let arrived = status
            .now
            .saturating_add(started.elapsed().as_millis() as u64);
        let disposition = compaction::fence::dispose(fence, &answer, arrived);
        if disposition != compaction::fence::Disposition::Act {
            return Err(Failure::local(disposition.name()));
        }
        answer
            .validate_claude_code(&lane, transform::claude_code::PRINCIPAL, "consumer")
            .map_err(|e| Failure::local(e.field))?;
        let mut structural = None;
        let (view, completion) = match &answer {
            compaction::answer::StepAnswer::Refuse {
                code,
                reason,
                provider_code,
                ..
            } => {
                return Err(peer_failure(
                    code.as_str(),
                    provider_code.as_deref(),
                    reason,
                ))
            }
            compaction::answer::StepAnswer::Wait { .. } if !status.more => {
                return Err(Failure::local("final_page_wait"))
            }
            compaction::answer::StepAnswer::Wait { .. } => (None, None),
            compaction::answer::StepAnswer::Noop {
                bootstrap_complete,
                channel2_directive,
                ..
            } => {
                if status.more && (bootstrap_complete.is_some() || channel2_directive.is_some()) {
                    return Err(Failure::local("incomplete_ingress"));
                }
                (None, bootstrap_complete.as_deref())
            }
            compaction::answer::StepAnswer::CompactionMessage {
                compaction,
                coverage,
                bootstrap_complete,
                ..
            } => {
                if status.more {
                    return Err(Failure::local("incomplete_ingress"));
                }
                let view = match self
                    .verify_view(
                        compaction,
                        coverage.as_ref(),
                        &status.request_id,
                        &status.lineage_id,
                        sources,
                        deadline,
                    )
                    .await
                {
                    Ok(view) => Some(view),
                    Err(views::ViewFailure::Structural(failure)) => {
                        structural = Some(failure);
                        None
                    }
                    Err(views::ViewFailure::Refused(failure)) => return Err(failure),
                };
                (view, bootstrap_complete.as_deref())
            }
        };
        if let Some(receipt) = completion {
            self.validate_bootstrap(receipt, &status.lineage_id, sources)?;
            if self
                .bootstrap
                .as_ref()
                .is_some_and(|previous| previous != receipt)
            {
                return Err(Failure::local("bootstrap_complete"));
            }
            self.bootstrap = Some(receipt.clone());
        }
        Ok(StepResult {
            wire,
            answer,
            view,
            structural,
            cursor: status
                .messages
                .last()
                .map(|m| m.ordinal)
                .or(status.after_ordinal),
        })
    }

    /// Send a status the caller prepared and return Magic Context's raw answer, for
    /// the compaction hook, whose cut adapter parses and fences the answer itself.
    /// The status must belong to this client's session and lineage.
    pub async fn raw_step(
        &self,
        status: &compaction::status::StepStatus,
        budget: Duration,
    ) -> Result<Vec<u8>, Failure> {
        reject_filled_status(status)?;
        let plan = self.plan()?;
        if status.session != plan.session
            || status.harness != "claude-code"
            || self.setup.is_none()
            || self.lineage.as_deref() != Some(status.lineage_id.as_str())
        {
            return Err(Failure::local("request_fence"));
        }
        let lane = transform::claude_code::ClaudeCodeLane::admit(
            transform::claude_code::PRINCIPAL,
            "consumer",
            Some(plan.bundle.clone()),
        )
        .map_err(|_| Failure::local("claude_code"))?;
        status
            .validate_claude_code(&lane, transform::claude_code::PRINCIPAL, "consumer")
            .map_err(|error| Failure::local(error.field))?;
        let (_, wire): (Value, _) = self
            .rpc(
                "compaction.step",
                status,
                plan.bundle.caps.ingress_envelope_bytes,
                Instant::now() + budget,
            )
            .await?;
        Ok(wire)
    }

    fn validate_bootstrap(
        &self,
        receipt: &compaction::bootstrap::BootstrapReceipt,
        lineage: &str,
        sources: &[thalamus_core::mid::cc_step_state::SourceMessage],
    ) -> Result<(), Failure> {
        receipt
            .validate(&self.plan()?.bundle)
            .map_err(|e| Failure::local(e.field))?;
        let initial = &self
            .setup
            .as_ref()
            .ok_or_else(|| Failure::local("bootstrap_complete"))?
            .view
            .view;
        let messages = sources
            .iter()
            .map(adapters::status_message)
            .collect::<Result<Vec<_>, _>>()?;
        let frontier = messages.last().map(|m| compaction::status::MessageRef {
            ordinal: m.ordinal,
            mid: m.mid.clone(),
        });
        if sources
            .iter()
            .enumerate()
            .any(|(i, s)| s.ordinal != i as u64)
            || receipt.lineage_id != lineage
            || receipt.source_frontier != frontier
            || receipt.message_count != messages.len() as u64
            || receipt.source_sha256
                != compaction::bootstrap::source_sha256(&messages)
                    .map_err(|_| Failure::local("bootstrap_complete"))?
            || receipt.initial_view.view_id != initial.view_id
            || receipt.initial_view.version != initial.version
        {
            return Err(Failure::local("bootstrap_complete"));
        }
        Ok(())
    }
}
