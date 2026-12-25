//! What the runner needs to know about whether the model catalog is still trusted.
//!
//! A signed model catalog can be withdrawn. From then on no program on the computer may
//! send a new model request built from it, and work that started under one period of trust
//! stays bound to that period: when the catalog is trusted again under another id, that
//! work ends or its program is replaced. The module reads the trust state and decides; the
//! types here are what a run records and what a refusal says.

use super::{Refusal, RunRecord, Runner, SendRecord, SendState, SessionRecord};
use cortexkit_role_llm_runner::{
    errors::{causes, CatalogWithdrawnDetail, CATALOG_WITHDRAWN},
    run::RunError,
};
use fusiform_protocol::CatalogTrust;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::time::Instant;

/// What a program or a run holds from the model catalog.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Held {
    /// Nothing: it was started while no catalog was in use. Only a withdrawal stops it.
    NoCatalogData,
    /// Data read under this trust id. Without an id, the data was read before Model
    /// Catalog had one.
    Data(Option<String>),
}

/// Why a new model request may not go out. Callers get one code for all of them,
/// `catalog_withdrawn`, with the cause beside it (llm-runner §14.8).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TrustRefusal {
    /// The catalog is withdrawn.
    Withdrawn,
    /// A catalog is trusted, but not the one the data came from.
    Changed,
    /// Neither the trust record on this computer nor Model Catalog can tell.
    Unchecked,
    /// A catalog is trusted under a new id, and its data couldn't be read yet.
    RefreshFailed,
}

impl TrustRefusal {
    /// The contract's name for the cause. A withdrawal has none.
    pub fn cause(self) -> Option<&'static str> {
        match self {
            Self::Withdrawn => None,
            Self::Changed => Some(causes::MODEL_LIST_REPLACED),
            Self::Unchecked => Some(causes::TRUST_RECORD_UNREADABLE),
            Self::RefreshFailed => Some(causes::MODEL_LIST_REFRESH_FAILED),
        }
    }

    /// The name used inside the module: a refused step is stored under it, and the
    /// OpenCode plugin and the Pi extension report theirs with it.
    pub fn reason(self) -> &'static str {
        match self {
            Self::Withdrawn => "catalog_withdrawn",
            Self::Changed => "catalog_replaced",
            Self::Unchecked => "catalog_unchecked",
            Self::RefreshFailed => "catalog_refresh_failed",
        }
    }

    pub fn from_reason(reason: &str) -> Option<Self> {
        [
            Self::Withdrawn,
            Self::Changed,
            Self::Unchecked,
            Self::RefreshFailed,
        ]
        .into_iter()
        .find(|refusal| refusal.reason() == reason)
    }

    /// What a person reads about a request, a send or a side question that was refused.
    pub fn message(self) -> &'static str {
        match self {
            Self::Withdrawn | Self::Changed => {
                "The model list this agent was started with is no longer trusted, so nothing was sent."
            }
            Self::Unchecked => {
                "The model list for this agent can't be checked, so nothing was sent."
            }
            Self::RefreshFailed => {
                "The new model list for this agent couldn't be read yet, so nothing was sent."
            }
        }
    }

    /// The refusal of a send or a side question. Nothing was recorded for it, so the same
    /// one can be made again.
    pub fn refusal(self) -> Refusal {
        let detail = match self.cause() {
            Some(cause) => CatalogWithdrawnDetail::new().with_cause(cause),
            None => CatalogWithdrawnDetail::new(),
        };
        Refusal::new(CATALOG_WITHDRAWN, self.message(), Some(json!(detail)))
    }

    /// The error of a run whose next model request was refused.
    pub fn run_error(self) -> RunError {
        self.error(match self {
            Self::Withdrawn => "The model list was withdrawn. The next request was not sent.",
            Self::Changed => "The model list changed while this run was active.",
            Self::Unchecked => "The model list could not be checked.",
            Self::RefreshFailed => {
                "The new model list could not be read. The next request was not sent."
            }
        })
    }

    /// The error of a run that never started: its queued send was due, and no program may
    /// start a turn.
    pub(super) fn unstarted_run_error(self) -> RunError {
        self.error(match self {
            Self::Withdrawn => "The model list was withdrawn. Nothing was sent.",
            Self::Changed => "The model list changed. Nothing was sent.",
            Self::Unchecked => "The model list could not be checked. Nothing was sent.",
            Self::RefreshFailed => "The new model list could not be read. Nothing was sent.",
        })
    }

    fn error(self, message: &str) -> RunError {
        let error = RunError::new("transient", message, CATALOG_WITHDRAWN);
        match self.cause() {
            Some(cause) => error.with_cause(cause),
            None => error,
        }
    }
}

impl std::fmt::Display for TrustRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.message())
    }
}

/// The module's view of the trust state, as the catalog client reports to it and asks it.
pub trait TrustState: Send + Sync {
    /// Model Catalog answered a status question sent at `asked`. `None`: it answered
    /// without a trust object, as versions that can't withdraw a catalog do.
    fn status_answered(&self, asked: Instant, trust: Option<&CatalogTrust>);

    /// Model Catalog didn't answer a status question.
    fn status_unanswered(&self);

    /// Model Catalog refused a read because the catalog is withdrawn, and couldn't be
    /// asked for the trust object afterwards.
    fn refused_as_withdrawn(&self);

    /// Whether data read under `id` may be used now.
    fn permits(&self, id: Option<&str>) -> bool;
}

impl Runner {
    /// Why the program that serves `session` can't start a turn now, if it can't. Reads
    /// only local state, so it can be asked while the session is locked.
    pub(super) fn catalog_turn_refusal(&self, session: &SessionRecord) -> Option<TrustRefusal> {
        self.host_for(session)
            .ok()?
            .catalog_turn(&session.key, session.content.as_ref())
    }

    /// Whether no turn of `session` may start now. While the saved catalog data is stale, a
    /// pass reads the catalog again before it starts one
    /// ([`Self::end_sends_for_catalog`]).
    pub(super) fn catalog_holds(&self, session: &SessionRecord) -> bool {
        self.catalog_turn_refusal(session).is_some()
            || self
                .host_for(session)
                .is_ok_and(|host| host.catalog_stale())
    }

    /// Whether the catalog's trust state lets no program start a turn at all, whichever
    /// session it serves.
    pub(super) fn catalog_holds_starts(&self) -> bool {
        self.hosts
            .values()
            .any(|host| host.catalog_turn("", None).is_some() || host.catalog_stale())
    }

    /// Why no turn of a session `host` serves can start, after asking Model Catalog what
    /// this computer can't tell and reading a newly trusted catalog. `Changed` means that
    /// only the session's program is left to be replaced, which happens by itself.
    pub(super) async fn catalog_start_refusal(
        &self,
        reference: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
        host: &dyn super::host::Host,
        session: Option<&SessionRecord>,
    ) -> Result<Option<TrustRefusal>, super::Error> {
        let refused = || match session {
            Some(session) => host.catalog_turn(&session.key, session.content.as_ref()),
            None => host.catalog_turn(reference, None),
        };
        match refused() {
            Some(TrustRefusal::Withdrawn) => return Ok(Some(TrustRefusal::Withdrawn)),
            None if !host.catalog_stale() => return Ok(None),
            _ => {}
        }
        if let Err(refusal) = self
            .session_io_host(reference, guard, host.prepare_catalog())
            .await?
        {
            return Ok(Some(refusal));
        }
        Ok(refused())
    }

    /// End the session's accepted sends whose turn is due while no turn may start: each
    /// never ran, and says so together with its run. Sends that aren't due stay queued.
    pub(super) async fn end_sends_for_catalog(
        &self,
        reference: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
        session: &SessionRecord,
    ) -> Result<(), super::Error> {
        let Ok(host) = self.host_for(session) else {
            return Ok(());
        };
        if !self.catalog_holds(session) {
            return Ok(());
        }
        let waiting = self.store.snapshot(reference, |tx| {
            let sends: Vec<SendRecord> = tx.live_sends_on(&session.lineage)?;
            Ok(sends
                .iter()
                .any(|send| send.state == SendState::Accepted && send.delivered.is_none()))
        })?;
        if !waiting {
            return Ok(());
        }
        let refusal = self
            .catalog_start_refusal(reference, guard, &**host, Some(session))
            .await?;
        let Some(refusal) = refusal.filter(|refusal| *refusal != TrustRefusal::Changed) else {
            return Ok(());
        };
        // Each send that ends makes the next one due.
        while self.end_due_sends(reference, &session.lineage, refusal)? {}
        Ok(())
    }

    /// Refuse a side question whose base came from a catalog that isn't the trusted one,
    /// before anything is recorded for it.
    pub(super) async fn check_fork_catalog(
        &self,
        harness: &str,
        fork: &super::fork::ForkRecord,
    ) -> Result<(), Refusal> {
        let host = self.host_for_harness(harness)?;
        // A fork without a record of it was prepared before Model Catalog had a trust id.
        let held = fork.catalog.clone().unwrap_or(Held::Data(None));
        host.check_catalog(&held)
            .await
            .map_err(TrustRefusal::refusal)?;
        match self
            .session(&fork.session_ref)?
            .and_then(|session| self.catalog_turn_refusal(&session))
        {
            Some(refusal) => Err(refusal.refusal()),
            None => Ok(()),
        }
    }

    /// The trust period a run admitted now belongs to, on a host whose model requests are
    /// checked one by one against their run. `None` on every other host.
    pub(super) fn run_catalog_period(&self, session: &SessionRecord) -> Option<Held> {
        self.host_for(session).ok()?.catalog_period()
    }

    /// What the session's running turn holds from the catalog. A run without a record of
    /// it was admitted before Model Catalog had a trust id, or by an older build.
    pub fn run_catalog(&self, session_ref: &str) -> Held {
        self.session(session_ref)
            .ok()
            .flatten()
            .and_then(|session| self.request_run(session_ref, &session).ok().flatten())
            .and_then(|run: RunRecord| run.catalog)
            .unwrap_or(Held::Data(None))
    }

    /// A model request of the session was refused because of the catalog's trust state and
    /// never sent: its run ends with that code and message.
    pub fn refuse_step_for_catalog(&self, session_ref: &str, refusal: TrustRefusal) {
        self.refuse_step(session_ref, refusal.reason());
    }
}

#[cfg(test)]
mod tests;
