//! The refusal of work that needs a harness's program while this computer has none that
//! can run. It is given at admission, before anything is recorded, so the same request can
//! be made again once the program is installed.
use super::{host, session_lock::SessionGuard, Refusal, Runner, SessionRecord};
use cortexkit_role_llm_runner::errors::{
    provider_codes, run_error_classes, CAUSE_SWITCHED_OFF, HARNESS_BROKEN, HARNESS_NOT_INSTALLED,
    TRANSIENT,
};
use cortexkit_role_llm_runner::ops;
use cortexkit_role_llm_runner::run::RunError;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;

/// Why no program can run for a harness.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NoProgram {
    NotInstalled,
    /// Every copy found is known to be broken or can't be started; with the first reason.
    Broken(String),
    /// The only copies found are of an earlier generation, which this module never runs. An
    /// import can go on with a copy that this module installs, whatever the old one holds.
    Outdated(String),
    /// One is there and didn't say its version in time, which a busy computer or an update of
    /// the program causes. The next try usually works.
    NoAnswer(String),
}

/// [`host::Host::program_refusal`]'s answer, once its search finished.
pub type ProgramCheck<'a> = Pin<Box<dyn Future<Output = Option<NoProgram>> + Send + 'a>>;

impl NoProgram {
    pub fn code(&self) -> &'static str {
        match self {
            Self::NotInstalled => HARNESS_NOT_INSTALLED,
            Self::Broken(_) | Self::Outdated(_) => HARNESS_BROKEN,
            Self::NoAnswer(_) => TRANSIENT,
        }
    }

    /// `subject` names the harness, so an app can offer to install it.
    pub fn refusal(&self, harness: &str) -> Refusal {
        let missing;
        let message = match self {
            Self::NotInstalled => {
                missing = format!("{} isn't installed on this computer", display_name(harness));
                &missing
            }
            Self::Broken(reason) | Self::Outdated(reason) => reason,
            Self::NoAnswer(reason) => {
                missing = format!(
                    "{} didn't answer in time, which a busy computer can cause. Try again in a moment. ({reason})",
                    display_name(harness)
                );
                &missing
            }
        };
        Refusal::new(
            self.code(),
            message,
            Some(json!({"subject": {"harness": harness}})),
        )
    }

    /// The same refusal from [`host::Host::launch`], for a program that went away after
    /// the send was admitted. [`Self::from_launch`] reads it back.
    pub fn launch_reply(&self, harness: &str) -> Value {
        let refusal = self.refusal(harness);
        json!({"ok": false, "error": refusal.code, "message": refusal.message, "detail": refusal.detail})
    }

    /// Whether `reply` is a [`Self::launch_reply`].
    pub fn is_launch_reply(reply: &Value) -> bool {
        Self::from_launch(reply).is_some()
    }

    pub(super) fn from_launch(reply: &Value) -> Option<Refusal> {
        let code = reply["error"].as_str()?;
        matches!(code, HARNESS_NOT_INSTALLED | HARNESS_BROKEN).then(|| {
            Refusal::new(
                code,
                reply["message"].as_str().unwrap_or_default(),
                Some(reply["detail"].clone()),
            )
        })
    }
}

/// The harnesses that this module knows and the person switched off, with the name each one has
/// in the apps. The module's assembly fills it in ([`Runner::set_switched_off`]).
pub type SwitchedOff = BTreeMap<String, String>;

/// What the person was about to do, which the refusal's last words name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Wanted {
    Send,
    Read,
    Import,
    /// An answer that was under way.
    Answer,
    Other,
}

impl Wanted {
    pub(super) fn of(method: &str) -> Self {
        match method {
            ops::SESSION_SEND => Self::Send,
            ops::SESSION_PLAN_VIEW
            | ops::SESSION_BASELINE
            | ops::SESSION_MEDIA_READ
            | ops::SESSION_OUTPUT_REFS
            | ops::SESSION_OUTPUT_REF_READ
            | ops::RUN_TOOL_CALLS
            | super::export::SESSION_EXPORT => Self::Read,
            method if super::recovery_reads::stored_read(method) => Self::Read,
            _ => Self::Other,
        }
    }
}

/// The refusal of work for `harness`, called `name` in the apps, while it is switched off. Its
/// program may be there and fine, so an app must not offer to install it: `cause` says so.
fn switched_off(harness: &str, name: &str, wanted: Wanted) -> Refusal {
    let then = match wanted {
        Wanted::Send => ", then send your message again",
        Wanted::Read => ", to read this chat",
        Wanted::Import => ", then import the chat again",
        Wanted::Answer => ", then send a message to go on",
        Wanted::Other => ", then try again",
    };
    Refusal::new(
        HARNESS_BROKEN,
        &format!(
            "{name} is switched off. Switch it on in Alfonso's settings, under Third-Party Harnesses{then}."
        ),
        Some(json!({"subject": {"harness": harness}, "cause": CAUSE_SWITCHED_OFF})),
    )
}

fn display_name(harness: &str) -> &str {
    match harness {
        host::CLAUDE_CODE => "Claude Code",
        host::ANTIGRAVITY => "Antigravity",
        host::OPENCODE2 => "OpenCode",
        host::PI => "Pi",
        other => other,
    }
}

impl Runner {
    /// Name the harnesses that the person switched off. Called once, before anything is served.
    pub fn set_switched_off(&self, harnesses: SwitchedOff) {
        let _ = self.switched_off.set(harnesses);
    }

    /// The refusal of `wanted` work for `harness` while the person has it switched off. `None`
    /// for a harness that has a host here, and for a name that this module doesn't know.
    pub(super) fn switched_off(&self, harness: &str, wanted: Wanted) -> Option<Refusal> {
        if self.hosts.contains_key(harness) {
            return None;
        }
        let name = self.switched_off.get()?.get(harness)?;
        let refusal = switched_off(harness, name, wanted);
        if !super::causes::enabled() {
            return Some(refusal);
        }
        let Ok(program) = super::causes::Thing::new(harness) else {
            return Some(refusal);
        };
        let cause = super::causes::RunnerCause::ProgramOff { program };
        let started = (wanted == Wanted::Send).then(|| cortexkit_causes::Started::NO.into());
        Some(refusal.with_cause(cause, started))
    }

    /// Whether the person has switched any harness off.
    pub(super) fn any_switched_off(&self) -> bool {
        self.switched_off.get().is_some_and(|off| !off.is_empty())
    }

    /// The error of a run that ends because its `harness` is switched off, or `None` when it isn't.
    /// `wanted` is what the person did: sent a message, or waited for an answer.
    pub(super) fn switched_off_run_error(&self, harness: &str, wanted: Wanted) -> Option<Value> {
        let off = self.switched_off(harness, wanted)?;
        let mut error = RunError::new(
            run_error_classes::HOST_UNAVAILABLE,
            off.message,
            provider_codes::PROVIDER_ERROR,
        )
        .with_cause(CAUSE_SWITCHED_OFF);
        error.detail = off.detail;
        Some(json!(error))
    }

    /// End what waits in the chat, when its harness is switched off: an answer that the module's
    /// restart cut, and the messages behind it. The person switched it off, and it doesn't come
    /// back by itself. Whether it is switched off. A chat on hold stays as it is: nothing of it
    /// speaks up before it is woken. The caller holds the session's lock.
    pub(super) fn end_switched_off(
        &self,
        session_ref: &str,
        harness: &str,
    ) -> Result<bool, super::Error> {
        if self.switched_off(harness, Wanted::Other).is_none() {
            return Ok(false);
        }
        if !self.held(session_ref) {
            self.settle_restart_wait(session_ref, None)?;
            self.end_undeliverable(session_ref)?;
        }
        Ok(true)
    }

    /// Why this module has no host for `harness`, as a run's error names the cause. `None` for a
    /// harness that has one.
    pub(super) fn no_host_cause(&self, harness: &str) -> Option<&'static str> {
        (!self.hosts.contains_key(harness)).then_some("host_unreachable")
    }

    /// [`Self::switched_off`] for `method` on the session `binding` names. A stored session
    /// keeps the harness it has, whatever the route says.
    pub(super) fn method_switched_off(
        &self,
        binding: &super::Binding,
        method: &str,
    ) -> Result<Option<Refusal>, Refusal> {
        // Asked for every message and read, so the record is only read when it can matter.
        if !self.any_switched_off() {
            return Ok(None);
        }
        let session = self.session(&binding.session_ref()?)?;
        let harness = session
            .as_ref()
            .map_or(binding.harness(), |session| &session.harness);
        Ok(self.switched_off(harness, Wanted::of(method)))
    }

    /// Refuse a request that would start a program of `harness` when none can run. `live`
    /// is the session it is for, when that one exists: work its running process can take
    /// starts nothing and is never refused. The search may start a program to ask its
    /// version, so the session's lock is released meanwhile.
    pub(super) async fn check_program(
        &self,
        reference: &str,
        guard: &mut Option<SessionGuard>,
        harness: &str,
        live: Option<&SessionRecord>,
    ) -> Result<(), Refusal> {
        let host = match live {
            Some(session) => self.host_for(session)?,
            None => self.host_for_harness(harness)?,
        };
        let Some(check) = host.program_refusal(live.map(|session| session.key.as_str())) else {
            return Ok(());
        };
        match self.session_io_host(reference, guard, check).await? {
            Some(missing) => Err(refused(reference, harness, &missing)),
            None => {
                host.program_needed();
                Ok(())
            }
        }
    }

    /// Refuse an import into `harness` when none of its programs can run. An import records
    /// nothing before it asks, so the same request goes on once the program is installed.
    pub(super) async fn check_import_program(&self, harness: &str) -> Result<(), Refusal> {
        if let Some(off) = self.switched_off(harness, Wanted::Import) {
            return Err(off);
        }
        let Ok(host) = self.host_for_harness(harness) else {
            return Ok(());
        };
        let Some(check) = host.program_refusal(None) else {
            return Ok(());
        };
        match check.await {
            Some(NoProgram::Outdated(_)) => Err(refused("", harness, &NoProgram::NotInstalled)),
            Some(missing) => Err(refused("", harness, &missing)),
            None => {
                host.program_needed();
                Ok(())
            }
        }
    }

    /// `refusal` of a request about the session `binding` names, or the reason behind it: a
    /// host whose chats are read through its program can't answer while none is installed, and
    /// a harness that is switched off has no host at all.
    pub(super) async fn explain_missing_program(
        &self,
        binding: &super::Binding,
        method: &str,
        refusal: Refusal,
    ) -> Refusal {
        if let Ok(Some(off)) = self.method_switched_off(binding, method) {
            return off;
        }
        let session = binding
            .session_ref()
            .ok()
            .and_then(|reference| Some((self.session(&reference).ok()??, reference)));
        let named = |host: &dyn host::Host, refusal: Refusal| match host.setup_trouble() {
            Some(message) => Refusal { message, ..refusal },
            None => refusal,
        };
        let Some((session, reference)) = session else {
            // A chat that couldn't be started has no record.
            return match self.host_for_harness(binding.harness()) {
                Ok(host) => named(host.as_ref(), refusal),
                Err(_) => refusal,
            };
        };
        let Ok(host) = self.host_for(&session) else {
            return refusal;
        };
        if !host.reads_through_program() {
            return refusal;
        }
        if host.program_waits() {
            return refused(&reference, &session.harness, &NoProgram::NotInstalled);
        }
        let Some(check) = host.program_refusal(Some(&session.key)) else {
            return refusal;
        };
        match check.await {
            Some(missing) => refused(&reference, &session.harness, &missing),
            None => named(host.as_ref(), refusal),
        }
    }

    /// Whether an import of a chat is under way.
    pub fn imports_under_way(&self) -> bool {
        !self
            .import_gate
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_empty()
    }

    /// [`Self::check_program`] for a side question on `session`, which holds no lock.
    pub(super) async fn check_fork_program(&self, session: &SessionRecord) -> Result<(), Refusal> {
        let host = self.host_for(session)?;
        let Some(check) = host.program_refusal(Some(&session.key)) else {
            return Ok(());
        };
        match check.await {
            Some(missing) => Err(refused(
                &session.launch.session_ref,
                &session.harness,
                &missing,
            )),
            None => {
                host.program_needed();
                Ok(())
            }
        }
    }
}

/// Whether `refusal` can come from a host that didn't answer.
pub(super) fn host_may_be_missing(refusal: &Refusal) -> bool {
    refusal.code == cortexkit_role_llm_runner::errors::TRANSIENT
}

fn refused(session: &str, harness: &str, missing: &NoProgram) -> Refusal {
    tracing::info!(target: "runner", %session, harness, code = missing.code(),
        "refused: no program can run for this harness");
    missing.refusal(harness)
}
