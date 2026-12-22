//! What the runner needs to know about whether the model catalog is still trusted.
//!
//! A signed model catalog can be withdrawn. From then on no program on the computer may
//! send a new model request built from it, and work that started under one period of trust
//! stays bound to that period: when the catalog is trusted again under another id, that
//! work ends or its program is replaced. The module reads the trust state and decides; the
//! types here are what a run records and what a refusal says.

use super::{errors, Refusal, RunRecord, Runner, SessionRecord};
use cortexkit_role_llm_runner::run::RunError;
use fusiform_protocol::CatalogTrust;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::time::Instant;

/// The run error and refusal detail for catalog data that is no longer trusted.
pub const CATALOG_WITHDRAWN: &str = "catalog_withdrawn";
/// The run error and refusal detail when this computer can't tell whether it is.
pub const CATALOG_UNCHECKED: &str = "catalog_unchecked";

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

/// Why a new model request may not go out.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TrustRefusal {
    /// The catalog is withdrawn.
    Withdrawn,
    /// A catalog is trusted, but not the one the data came from.
    Changed,
    /// The trust state on this computer can't be read.
    Unchecked,
}

impl TrustRefusal {
    pub fn code(self) -> &'static str {
        match self {
            Self::Withdrawn | Self::Changed => CATALOG_WITHDRAWN,
            Self::Unchecked => CATALOG_UNCHECKED,
        }
    }

    pub fn message(self) -> &'static str {
        message(self.code())
    }

    /// The error a run ends with when its model request was refused for this.
    pub fn run_error(self) -> RunError {
        RunError::new("runner", self.message(), self.code())
    }
}

fn message(code: &str) -> &'static str {
    if code == CATALOG_UNCHECKED {
        "The model list for this agent can't be checked, so nothing was sent."
    } else {
        "The model list this agent was started with is no longer trusted, so nothing was sent."
    }
}

/// The error a run ends with when `reason`, the code its model request was refused with,
/// is one of the codes here.
pub(super) fn run_error(reason: &str) -> Option<RunError> {
    matches!(reason, CATALOG_WITHDRAWN | CATALOG_UNCHECKED)
        .then(|| RunError::new("runner", message(reason), reason.to_owned()))
}

/// The refusal of a send whose turn could not start. An unreadable or withdrawn trust
/// state doesn't clear by itself, so it isn't retryable. A changed one clears once the
/// session's program has been replaced.
pub(super) fn send_refusal(refusal: TrustRefusal) -> Refusal {
    let code = match refusal {
        TrustRefusal::Withdrawn | TrustRefusal::Unchecked => errors::HOST_UNAVAILABLE,
        TrustRefusal::Changed => errors::TRANSIENT,
    };
    Refusal::new(
        code,
        refusal.message(),
        Some(json!({"host_error": refusal.code()})),
    )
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

    /// Whether the catalog's trust state lets no program start a turn at all, whichever
    /// session it serves.
    pub(super) fn catalog_holds_starts(&self) -> bool {
        self.hosts
            .values()
            .any(|host| host.catalog_turn("", None).is_some())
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
        self.refuse_step(session_ref, refusal.code());
    }
}

#[cfg(test)]
mod tests;
