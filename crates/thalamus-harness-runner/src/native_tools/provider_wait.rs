//! How long a tool call waits for a provider that is away.
//!
//! Only a call its provider certainly never got waits here: its route couldn't be opened,
//! its route turned out to be closed before the request was written, or the daemon refused
//! the request before forwarding it. A request that may have been forwarded is never
//! handled here, because sending it again could run the call twice.
use super::*;
use crate::absent::AWAY_BUDGET;
use subc_protocol::error_codes::is_retryable_route_open;
use tokio::time::Instant;

/// How long a call waits for a provider the daemon doesn't expect back but that nobody
/// switched off. The daemon also says this of a module it stops in order to move it, which
/// returns within seconds, so the call waits, but for less time than the daemon's word that
/// a module returns would earn it.
const UNPROMISED_BUDGET: Duration = Duration::from_secs(60);

/// The longest pause between two attempts.
const PAUSE_MAX: Duration = Duration::from_secs(5);

/// A wait shorter than this isn't logged, unless the call failed.
const LOGGED_WAIT: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Verdict {
    /// The provider returns by itself, or the daemon doesn't say otherwise.
    Returns,
    /// The daemon doesn't expect the provider back, but doesn't say that it was switched
    /// off or failed for good either.
    Unpromised,
    /// Asking again changes nothing.
    Gone,
}

impl RouteRefusal {
    /// Whether a call waits after this refusal. Reading a catalog when a lane opens uses
    /// [`FreezeError::absent_module`] instead: it leaves a switched-off provider out of the
    /// lane, so that the other providers' tools keep running, where a call of that
    /// provider's own tool has nothing to wait for.
    fn verdict(&self, federated: bool) -> Verdict {
        if federated {
            return if self.away() {
                Verdict::Returns
            } else {
                Verdict::Gone
            };
        }
        let Some(code) = &self.code else {
            return Verdict::Returns;
        };
        if !is_retryable_route_open(code) {
            return Verdict::Gone;
        }
        if self.detail["expected_back"] != Value::Bool(false) {
            return Verdict::Returns;
        }
        // Being disabled alone decides nothing: a module stopped for an update is disabled
        // too, and the daemon then says that it is expected back.
        if matches!(self.detail["state"].as_str(), Some("disabled" | "failed"))
            || self.detail["reason"] == "role_not_provided"
        {
            Verdict::Gone
        } else {
            Verdict::Unpromised
        }
    }

    /// A route that was found closed before the request was written to it.
    pub(super) fn closed_route() -> Self {
        Self::unanswered("route_closed")
    }

    /// The daemon's own refusal of a request it didn't forward.
    pub(super) fn reloading() -> Self {
        Self {
            code: Some(subc_protocol::error_codes::MODULE_RELOADING.into()),
            detail: Value::Null,
        }
    }

    fn unanswered(reason: &str) -> Self {
        Self {
            code: None,
            detail: json!({ "reason": reason }),
        }
    }
}

/// One call's wait for its provider, from its first need of a route to its last sending.
pub(super) struct ProviderWait {
    /// The provider is on another computer. Its calls keep the rules they had before calls
    /// here learned to wait past a closed route or an unpromised return, and to stop at
    /// their deadline.
    pub(super) federated: bool,
    /// The first refusal, and the latest with what it means.
    refused: Option<(Instant, RouteRefusal, Verdict)>,
    /// The first refusal that didn't promise a return.
    unpromised: Option<Instant>,
    pause: Duration,
}

impl ProviderWait {
    pub(super) fn new(module_id: &str) -> Self {
        Self {
            federated: super::tool_routes::on_another_computer(module_id),
            refused: None,
            unpromised: None,
            pause: Duration::from_secs(1),
        }
    }

    pub(super) fn note(&mut self, refusal: RouteRefusal) {
        let now = Instant::now();
        let verdict = refusal.verdict(self.federated);
        if verdict == Verdict::Unpromised {
            self.unpromised.get_or_insert(now);
        }
        let first = self.refused.as_ref().map_or(now, |(first, ..)| *first);
        self.refused = Some((first, refusal, verdict));
    }

    /// How much longer the call may wait after the refusals so far.
    fn left(&self) -> Duration {
        let Some((first, _, verdict)) = &self.refused else {
            return AWAY_BUDGET;
        };
        let left = AWAY_BUDGET.saturating_sub(first.elapsed());
        match (verdict, self.unpromised) {
            (Verdict::Gone, _) => Duration::ZERO,
            (Verdict::Unpromised, Some(since)) => {
                left.min(UNPROMISED_BUDGET.saturating_sub(since.elapsed()))
            }
            _ => left,
        }
    }

    /// An open that ended without the daemon's answer, as when the connection dropped while
    /// the daemon was working on it. No tool call goes out with an open, so nothing ran, and
    /// the provider counts as away.
    fn opening(&self, error: RouteOpenError, module_id: &str) -> RouteOpenError {
        match &error.outcome {
            Outcome::DeadlineExceeded | Outcome::OutcomeUnknown { .. }
                if error.refusal.is_none() && !self.federated =>
            {
                RouteOpenError {
                    outcome: Outcome::unavailable_for(module_id),
                    refusal: Some(Box::new(RouteRefusal::unanswered("open_unanswered"))),
                }
            }
            _ => error,
        }
    }

    /// Log a wait that took `waited` and ended as `ended` says, when it was long or the call
    /// failed unsent. The refusal's fields are what tells a restart, a module that was
    /// switched off and a lost connection apart afterwards.
    pub(super) fn log(&self, module_id: &str, tool: &str, waited: Duration, ended: WaitEnd) {
        if waited <= LOGGED_WAIT && ended != WaitEnd::Unavailable {
            return;
        }
        let refusal = self.refused.as_ref().map(|(_, refusal, _)| refusal);
        let detail = |name: &str| {
            refusal
                .and_then(|refusal| refusal.detail[name].as_str())
                .filter(|value| identifier(value))
                .unwrap_or("none")
        };
        let code = refusal
            .and_then(|refusal| refusal.code.as_deref())
            .unwrap_or_else(|| detail("code"));
        let expected_back =
            match refusal.and_then(|refusal| refusal.detail["expected_back"].as_bool()) {
                Some(true) => "true",
                Some(false) => "false",
                None => "none",
            };
        tracing::info!(target: "native_tools", provider = module_id, tool,
            waited_ms = waited.as_millis() as u64, ended = ended.name(), code,
            state = detail("state"), expected_back, reason = detail("reason"),
            "a tool call's wait for its provider ended");
    }
}

/// How a call's wait for its provider ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum WaitEnd {
    Sent,
    Unavailable,
    Cancelled,
    /// The module is stopping, or the call's host is.
    NotRun,
    /// The call failed for another reason, such as a refused scope.
    Refused,
}

impl WaitEnd {
    pub(super) fn of<T>(result: &Result<T, Outcome>) -> Self {
        match result {
            Ok(_) => Self::Sent,
            Err(Outcome::ProviderUnavailable { .. }) => Self::Unavailable,
            Err(Outcome::Cancelled) => Self::Cancelled,
            Err(outcome) if *outcome == Outcome::cut_by_restart() => Self::NotRun,
            Err(_) => Self::Refused,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Sent => "sent",
            Self::Unavailable => "unavailable",
            Self::Cancelled => "cancelled",
            Self::NotRun => "not_run",
            Self::Refused => "refused",
        }
    }
}

/// Until a call that hasn't been sent must not be sent any more, because the module or the
/// call's host is stopping. Never, for a call that has no place in the shutdown's wait set
/// or whose provider is on another computer.
pub(super) async fn sends_end(identity: &CallIdentity<'_>, federated: bool) {
    match identity.dispatch.filter(|_| !federated) {
        Some(dispatch) => dispatch.sends_end().await,
        None => std::future::pending().await,
    }
}

impl OwnerLane {
    /// Note `refusal`, and pause before the call asks for its provider again. False when it
    /// must not ask again: the provider is gone, or the wait is used up. The caller bounds
    /// the pause by the call's deadline and ends it for a stop.
    pub(super) async fn pause_for_provider(
        &self,
        session: &SessionHandle,
        wait: &mut ProviderWait,
        refusal: RouteRefusal,
    ) -> bool {
        let session = &session.native_id.0;
        wait.note(refusal);
        if matches!(&wait.refused, Some((_, _, Verdict::Gone))) {
            self.away.answered(session, &self.module_id);
            return false;
        }
        // Reading the session's clock starts it, so read it before asking what is left.
        if !self.away.waits(session, &self.module_id) || wait.left().is_zero() {
            return false;
        }
        let left = self
            .away
            .remaining(session, &self.module_id)
            .min(wait.left());
        tokio::time::sleep(wait.pause.min(left)).await;
        wait.pause = (wait.pause * 2).min(PAUSE_MAX);
        self.away.waits(session, &self.module_id) && !wait.left().is_zero()
    }

    /// The lane's route, waiting for a provider that is away.
    pub(super) async fn execution_route(
        &self,
        session: &SessionHandle,
        wait: &mut ProviderWait,
    ) -> Result<Arc<dyn Route>, Outcome> {
        loop {
            let error = match self.open_route(session.clone()).await {
                Ok(open) => {
                    self.away.answered(&session.native_id.0, &self.module_id);
                    return Ok(open.route);
                }
                Err(error) => wait.opening(error, &self.module_id),
            };
            let Some(refusal) = error.refusal else {
                self.away.answered(&session.native_id.0, &self.module_id);
                return Err(error.outcome);
            };
            if !self.pause_for_provider(session, wait, *refusal).await {
                return Err(error.outcome);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refusal(code: &str, detail: Value) -> RouteRefusal {
        RouteRefusal {
            code: Some(code.into()),
            detail,
        }
    }

    #[test]
    fn only_a_provider_that_is_switched_off_failed_or_unknown_is_gone() {
        for (code, detail, expected) in [
            (
                "target_unavailable",
                json!({"expected_back":true,"state":"stopped"}),
                Verdict::Returns,
            ),
            ("target_unavailable", Value::Null, Verdict::Returns),
            // A state alone is not the daemon's verdict.
            (
                "target_unavailable",
                json!({"state":"disabled"}),
                Verdict::Returns,
            ),
            // Stopped for an update: disabled, and expected back.
            (
                "target_unavailable",
                json!({"state":"disabled","expected_back":true,"reason":"updating","until_ms":1_800_000_600_000_u64}),
                Verdict::Returns,
            ),
            (
                "module_reloading",
                json!({"expected_back":true}),
                Verdict::Returns,
            ),
            (
                "module_warming",
                json!({"expected_back":true,"reason":"declared_not_ready"}),
                Verdict::Returns,
            ),
            ("module_timeout", Value::Null, Verdict::Returns),
            ("scope_not_synced", Value::Null, Verdict::Returns),
            (
                "target_unavailable",
                json!({"expected_back":false}),
                Verdict::Unpromised,
            ),
            (
                "target_unavailable",
                json!({"expected_back":false,"state":"stopped"}),
                Verdict::Unpromised,
            ),
            (
                "target_unavailable",
                json!({"expected_back":false,"state":"disabled"}),
                Verdict::Gone,
            ),
            (
                "target_unavailable",
                json!({"expected_back":false,"state":"failed"}),
                Verdict::Gone,
            ),
            (
                "target_unavailable",
                json!({"expected_back":false,"reason":"role_not_provided"}),
                Verdict::Gone,
            ),
            (
                "unknown_module",
                json!({"expected_back":true}),
                Verdict::Gone,
            ),
            ("scope_not_carrier", Value::Null, Verdict::Gone),
            ("some_new_code", Value::Null, Verdict::Gone),
        ] {
            assert_eq!(
                refusal(code, detail.clone()).verdict(false),
                expected,
                "{code} {detail}"
            );
        }
        // A computer's own refusal keeps the rule its calls had.
        assert_eq!(
            refusal("target_unavailable", json!({"expected_back":false})).verdict(true),
            Verdict::Gone
        );
    }
}
