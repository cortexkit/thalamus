//! Which caller may call which op on a session this runner hosts: the owner, plan-named
//! senders and readers, the session's compaction provider, and this module's own app
//! reader.
use super::*;

/// The `role_versions` entry every provider's read route must declare for this role.
pub const RUNNER_ROLE: &str = "llm-runner";
pub const RUNNER_ROLE_VERSION: &str = "v1";

/// The llm-runner ops a session's compaction provider may call: all read. Its own
/// reads and views go on the `compaction-runner/v1` route instead.
const PROVIDER_OPS: &[&str] = &[
    ops::SESSION_OUTPUT_REFS,
    ops::SESSION_OUTPUT_REF_READ,
    ops::ROLE_DESCRIBE,
    ops::SESSION_READ,
    ops::SESSION_HISTORY,
    ops::SESSION_MEDIA_READ,
    ops::SESSION_HEAD,
];

/// The session reads a plan's `readers` list governs (llm-runner `app_readers`);
/// `role.describe` is admitted before any session check.
const APP_READ_OPS: &[&str] = &[
    ops::SESSION_HEAD,
    ops::SESSION_READ,
    ops::SESSION_PLAN_VIEW,
    ops::SESSION_HISTORY,
    ops::RUN_STATUS,
    ops::SESSION_SUBSCRIBE,
];

/// The ops that read a session's state rather than act on it. A non-owner refused one
/// of these learns only that it was refused, never who owns the session.
const READ_OPS: &[&str] = &[
    ops::SESSION_OUTPUT_REFS,
    ops::SESSION_OUTPUT_REF_READ,
    ops::SESSION_READ,
    ops::SESSION_PLAN_VIEW,
    ops::SESSION_HISTORY,
    ops::SESSION_MEDIA_READ,
    ops::SESSION_HEAD,
    ops::SESSION_SUBSCRIBE,
    ops::RUN_STATUS,
    ops::RUN_RESULT,
    ops::RUN_TOOL_CALLS,
    ops::SEND_STATUS,
    ops::SESSION_SEND_STATUS,
];

/// What the in-process app reader may call on a session it doesn't own.
pub(crate) const APP_READER_OPS: [&str; 8] = [
    ops::SESSION_OUTPUT_REFS,
    ops::SESSION_OUTPUT_REF_READ,
    ops::ROLE_DESCRIBE,
    ops::SESSION_HEAD,
    ops::SESSION_READ,
    ops::SESSION_HISTORY,
    ops::RUN_STATUS,
    ops::SESSION_SUBSCRIBE,
];

/// What a local operator tool may read on any session: a route that presents no consumer
/// identity (`direct`), which only a process holding this computer's daemon connection
/// opens, such as the person's own command-line client (`ck`). The llm-runner contract leaves these reads to
/// each runner ("local operator tools on a direct connection"); Broca admits these too.
/// Send statuses stay with their senders, since a send is found by who sent it. It reads
/// only: sends, cancels and every owner operation stay refused.
const OPERATOR_READ_OPS: &[&str] = &[
    ops::SESSION_HEAD,
    ops::SESSION_READ,
    ops::SESSION_MEDIA_READ,
    ops::SESSION_PLAN_VIEW,
    ops::SESSION_HISTORY,
    ops::RUN_STATUS,
    ops::SESSION_SUBSCRIBE,
];

impl Runner {
    pub(super) fn unserved_method(
        &self,
        binding: &Binding,
        method: &str,
    ) -> Result<Refusal, Refusal> {
        let session = binding.session_ref()?;
        let message = format!("{} doesn't serve {method}", binding.harness());
        if self
            .unserved_ops
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert((session.clone(), method.to_owned()))
        {
            tracing::warn!(target: "runner", %session, harness = binding.harness(), method, "{message}");
        }
        Ok(Refusal::new(
            "invalid_params",
            &message,
            Some(json!({"field": "method"})),
        ))
    }

    /// Admit a local operator tool's read (`OPERATOR_READ_OPS`) on any session, with the
    /// same refusal of sessions older than verified window storage that every reader gets.
    fn admit_operator_read(&self, binding: &Binding, method: &str) -> Result<(), Refusal> {
        let reference = binding.session_ref()?;
        if self
            .store
            .snapshot(&reference, |tx| tx.admission())?
            .is_some()
            && self
                .store
                .snapshot(&reference, |tx| tx.window_session_is_legacy())?
        {
            return Err(Refusal::new(
                "runner_session_predates_window_store",
                "this session predates verified window storage",
                Some(json!({"reason":"runner_session_predates_window_store"})),
            ));
        }
        tracing::debug!(target: "runner", session = %reference, method, "local operator read admitted");
        Ok(())
    }

    /// Admit the caller before recovery, observation, or operation-specific store reads.
    /// Provider authority comes from the recorded principal, never the bind harness.
    /// Modules named as senders in the frozen plan may send, upload, read their own
    /// send.status and read the session head.
    pub(super) fn admit_session(&self, binding: &Binding, method: &str) -> Result<(), Refusal> {
        self.admit_session_call(binding, method, None)
    }

    pub(super) fn admit_session_call(
        &self,
        binding: &Binding,
        method: &str,
        params: Option<&Value>,
    ) -> Result<(), Refusal> {
        if method == ops::ROLE_DESCRIBE {
            return Ok(());
        }
        // A local operator tool presents no consumer identity, so it never counts as an
        // attested module below; it is admitted to the operator reads alone.
        if matches!(binding.principal, Some(Principal::Direct))
            && OPERATOR_READ_OPS.contains(&method)
        {
            return self.admit_operator_read(binding, method);
        }
        let module = match binding.attested() {
            Some(Principal::Reserved { module_id }) => module_id,
            _ => return Err(Refusal::not_owner(None)),
        };
        // Admission needs only the frozen identity and grants, not host/tag state.
        let reference = binding.session_ref()?;
        let session = self.store.snapshot(&reference, |tx| tx.admission())?;
        let Some(session) = session else {
            return Ok(());
        };
        let window = || -> Result<(), Refusal> {
            if self
                .store
                .snapshot(&reference, |tx| tx.window_session_is_legacy())?
            {
                return Err(Refusal::new(
                    "runner_session_predates_window_store",
                    "this session predates verified window storage",
                    Some(json!({"reason":"runner_session_predates_window_store"})),
                ));
            }
            Ok(())
        };
        if session.owner.admits(binding) {
            return window();
        }
        // A retract is authorized by the sender of this submission, not by the session's
        // current reader grants.
        // Refuse a different caller before host catch-up; retract checks again under
        // the session lock before writing anything.
        if let Some(params) = params.filter(|_| {
            method == ops::SESSION_RETRACT
                && declares_group(binding.harness(), groups::RETRACT_OWN_SEND)
        }) {
            let admitted = self.store.snapshot(&reference, |tx| {
                let Some(send) = send::retract_submission(tx, params)? else {
                    return Ok(false);
                };
                let session =
                    tx.session_projection::<(String, String)>(&["$.harness", "$.lineage"])?;
                Ok(session.is_some_and(|(harness, lineage)| {
                    declares_group(&harness, groups::RETRACT_OWN_SEND)
                        && send::is_retract_sender(binding, &lineage, &send)
                }))
            })?;
            return if admitted {
                window()
            } else {
                Err(Refusal::not_owner(Some(&session.owner)))
            };
        }
        // A plan naming readers decides its six session reads (llm-runner `app_readers`):
        // only the listed modules besides the owner, admitted above, and the compaction
        // provider, whose own check below still applies. Thalamus's own app reader is one
        // more module here, read only when listed. Other ops keep their own rules.
        if let Some(readers) = &session.readers {
            // A media read is admitted exactly as a read of the session is
            // (llm-runner `attachments`).
            let method = if method == ops::SESSION_MEDIA_READ {
                ops::SESSION_READ
            } else {
                method
            };
            if APP_READ_OPS.contains(&method) {
                let plan = json!({"readers": readers,
                    "compaction_item": session.provider.as_ref().map(|provider| json!({"provider": provider}))});
                // The owner was admitted above, so no caller is the owner here.
                let admitted = cortexkit_role_llm_runner::app_readers::admit(
                    plan.as_object().expect("plan is an object"),
                    None,
                    crate::module_identity::matching_module(
                        module,
                        readers
                            .iter()
                            .map(String::as_str)
                            .chain(session.provider.as_deref()),
                    ),
                    "",
                    method,
                    cortexkit_role_llm_runner::app_readers::ReadAdmission::new(false),
                )
                .map_err(Refusal::invalid)?;
                if !admitted {
                    tracing::info!(target: "runner", method, caller = %module,
                        "session read refused: caller is not among the plan's readers");
                    return Err(Refusal::not_owner(None));
                }
                if !session
                    .provider
                    .as_deref()
                    .is_some_and(|provider| crate::module_identity::same_module(provider, module))
                {
                    return window();
                }
            }
        }
        // A daemon-attested bind under the session's exact scope epoch has already
        // checked that the scope lets this caller reach this module. The route's scope
        // stamp doesn't list the modules the scope admits, so a stamp for any other scope
        // grants no access here.
        if matches!(
            method,
            ops::SESSION_OUTPUT_REFS | ops::SESSION_OUTPUT_REF_READ
        ) && session
            .scope
            .as_ref()
            .zip(binding.stamp.as_ref())
            .is_some_and(|(scope, stamp)| {
                crate::module_identity::same_principal(&scope.owner, &stamp.owner)
                    && scope.scope_ref == stamp.scope_ref
                    && scope.epoch == stamp.scope_epoch
            })
        {
            return window();
        }
        // A host-started head has no recorded owner for adopt until its first adoption
        //: any attested caller reaches adopt, which checks the send_id and
        // the plan, and binds the caller only when both pass.
        if method == ops::SESSION_ADOPT && session.awaiting_adopt {
            return window();
        }
        // Thalamus's own app reader observes a session this runner hosts, in process and
        // under this module's own principal, for the apps the reader already admitted.
        // It may only observe: no send, upload, cancel or owner operation.
        if module == crate::MODULE_ID && APP_READER_OPS.contains(&method) {
            return window();
        }
        // Person-only command replies belong to the owner, never a plan sender or provider.
        match method {
            ops::SESSION_USER_COMMAND | ops::SESSION_USER_COMMAND_STATUS => {
                return Err(Refusal::not_owner(Some(&session.owner)));
            }
            _ => {}
        }
        // A plan-named sender whose grant has `interrupt` may cancel this session's run,
        // immediately only (`cancel`): it could already end that turn with an interrupting
        // send, so this lets it stop without starting a new turn (`run_cancel_by_interrupt`).
        // The same sender may stop everything the session runs (`stop_all`), which ends
        // the turn the same way first and checks the grant again itself.
        if matches!(method, ops::RUN_CANCEL | ops::SESSION_STOP_ALL)
            && delivery::sender_grant(&session.senders, module)
                .is_some_and(|sender| sender.interrupt)
        {
            return window();
        }
        // A plan-named sender may send, read its own send status, read the head, and
        // upload attachments for its sends. In llm-runner 0.6.4 the head's `sender`
        // member is the calling sender's own grant, and its `input` tells a sender what
        // a send can carry before it uploads. None of these reveal history; every
        // history read stays refused below. It may also promote its own queued send,
        // which checks its steer grant itself (`runner::promote`).
        if matches!(
            method,
            ops::SESSION_SEND
                | ops::SESSION_PROMOTE
                | ops::SEND_STATUS
                | ops::SESSION_SEND_STATUS
                | ops::SESSION_HEAD
                | ops::SESSION_UPLOAD_BEGIN
                | ops::SESSION_UPLOAD_APPEND
                | ops::SESSION_UPLOAD_STATUS
                | ops::SESSION_UPLOAD_COMMIT
        ) && delivery::sender_grant(&session.senders, module).is_some()
        {
            return window();
        }
        let declared = binding
            .role_versions
            .as_ref()
            .and_then(|v| v.get(RUNNER_ROLE))
            .is_some_and(|v| v == RUNNER_ROLE_VERSION);
        let provider = session.provider.as_deref();
        let is_provider =
            provider.is_some_and(|provider| crate::module_identity::same_module(provider, module));
        if !PROVIDER_OPS.contains(&method) || !declared || !is_provider {
            // The log names the caller and the op, so a refused provider or sender can be
            // diagnosed; the refusal itself still names nobody.
            tracing::info!(target: "runner", method, caller = %module, runner_role_declared = declared,
                is_provider, "session operation refused: caller is not the owner");
            // A refused read names nobody: the owner's principal would tell a stranger
            // who runs the session. A refusal of any other operation this runner serves
            // keeps the owner in its detail; a method this runner doesn't serve names
            // nobody either.
            let owner_only = super::OPS.contains(&method) && !READ_OPS.contains(&method);
            let owner = owner_only.then_some(&session.owner);
            return Err(Refusal::not_owner(owner));
        }
        window()
    }

    /// Whether `binding` reads this session as its attested compaction provider. Such a
    /// read is served from the store without waiting for the session's recovery: that
    /// recovery may be waiting on this same provider's Setup, and a provider that reads
    /// the session before answering would otherwise wait on it until both time out.
    pub(super) fn reads_as_provider(&self, binding: &Binding, method: &str) -> bool {
        if !PROVIDER_OPS.contains(&method) {
            return false;
        }
        let Some(Principal::Reserved { module_id }) = binding.attested() else {
            return false;
        };
        let Ok(reference) = binding.session_ref() else {
            return false;
        };
        self.store
            .snapshot(&reference, |tx| tx.admission())
            .ok()
            .flatten()
            .is_some_and(|session| {
                session.provider.as_deref().is_some_and(|provider| {
                    crate::module_identity::same_module(provider, module_id)
                })
            })
    }
}
