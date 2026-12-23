//! The refusal of work that needs a harness's program while this computer has none that
//! can run. It is given at admission, before anything is recorded, so the same request can
//! be made again once the program is installed.
use super::{host, session_lock::SessionGuard, Refusal, Runner, SessionRecord};
use cortexkit_role_llm_runner::errors::{HARNESS_BROKEN, HARNESS_NOT_INSTALLED};
use serde_json::{json, Value};
use std::future::Future;
use std::pin::Pin;

/// Why no program can run for a harness.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NoProgram {
    NotInstalled,
    /// Every copy found is known to be broken or can't be started; with the first reason.
    Broken(String),
}

/// [`host::Host::program_refusal`]'s answer, once its search finished.
pub type ProgramCheck<'a> = Pin<Box<dyn Future<Output = Option<NoProgram>> + Send + 'a>>;

impl NoProgram {
    pub fn code(&self) -> &'static str {
        match self {
            Self::NotInstalled => HARNESS_NOT_INSTALLED,
            Self::Broken(_) => HARNESS_BROKEN,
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
            Self::Broken(reason) => reason,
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
            None => Ok(()),
        }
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
            None => Ok(()),
        }
    }
}

fn refused(session: &str, harness: &str, missing: &NoProgram) -> Refusal {
    tracing::info!(target: "runner", %session, harness, code = missing.code(),
        "refused: no program can run for this harness");
    missing.refusal(harness)
}
