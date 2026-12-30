//! What a stop does to this module's hosts and runs, decided from the daemon's drain
//! notice.
//!
//! Before a graceful stop the daemon sends `module.draining` on the
//! control connection. subc-client-rs hands that notice to `ModuleHandler::on_draining`,
//! but this module serves its control connection with its own frame loop
//! ([`crate::wire::serve_with_runner`]), which never runs the SDK's handler. So the loop
//! decodes the notice with [`decode`], which maps the reason with the SDK's own
//! [`RouteCloseReason::from_wire`], and hands it to [`Drain::on_draining`].
//!
//! When the control connection ends, the notice and the module's `carry_containment`
//! setting ([`crate::settings::Settings::carry_containment`]) pick one of two stop rows
//! ([`row`]):
//! - [`Row::KeepHosts`]: a `restart` while the setting says the daemon carries this
//!   module's containment across a restart. The held hosts (the OpenCode 2 server and the
//!   hosted Pi heads) and their runs are left alone. Claude Code never survives a restart,
//!   so its sessions' active runs are sealed and each `claude` is stopped.
//! - [`Row::StopHosts`]: every other reason, a reason this build doesn't know, or no
//!   notice at all (the control link closed while the module lives). Pi heads are closed
//!   to new runs and dispatch, every active run is sealed, and only then are the hosts
//!   stopped.
//!
//! A `daemon_shutdown` notice closes plan-tool admission immediately and gives tools
//! already out a bounded chance to answer before the control connection ends. An
//! accepting shutdown notice keeps provider routes open and asks for `module.drain_ready`.
//!
//! An accepting `restart` notice comes before the restart itself: the daemon goes on serving
//! this module until `module.drain_ready`, and a second notice without `accepting` starts the
//! stop. In between, Claude Code and Antigravity finish the step they are in
//! ([`crate::runner::restart_pause`]). Nothing else changes until the second notice.
//!
//! Either row uses [`stop_deadline`]: [`STOP_BOUND`] after the control connection ended,
//! whether or not a notice came. The notice's `deadline_ms` bounds the daemon's wait
//! during that phase of the drain, not the module's stop after disconnect.

use crate::runner::Runner;
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use subc_client_rs::RouteCloseReason;
use tokio::time::Instant;

/// How long the module gives itself to seal its runs and stop its hosts, from the end
/// of the control connection. During daemon-wide shutdown the daemon can signal the
/// module sooner: it measures its bound from the start of the drain.
pub(crate) const STOP_BOUND: Duration = Duration::from_secs(20);

/// The `op` of the daemon's drain notice, as `subc_protocol::session::ModuleControlCommand`
/// spells it.
const DRAINING_OP: &str = "module.draining";

/// One drain notice from the control connection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Notice {
    pub reason: RouteCloseReason,
    /// The wall-clock ceiling for the phase this notice starts. An accepting notice
    /// ends its wait at readiness or this deadline before the daemon drains forwarding.
    /// The deadline does not bound the module's stop ([`stop_deadline`]).
    pub deadline: SystemTime,
    pub accepting: bool,
}

/// The drain notice in a channel-0 push body, or `None` when the push is something else
/// (`route.closing`, `route.closed`) or a drain notice missing its reason or deadline.
///
/// A reason this build has no name for is kept as [`RouteCloseReason::Unknown`], with
/// its deadline, rather than dropped: `subc_protocol`'s own reason type has no catch-all,
/// so decoding through it would lose the notice and its deadline together.
pub(crate) fn decode(body: &[u8]) -> Option<Notice> {
    let body: serde_json::Value = serde_json::from_slice(body).ok()?;
    if body.get("op")?.as_str()? != DRAINING_OP {
        return None;
    }
    Some(Notice {
        reason: RouteCloseReason::from_wire(body.get("reason")?.as_str()?),
        deadline: deadline_of(body.get("deadline_ms")?.as_u64()?),
        accepting: body.get("accepting").and_then(serde_json::Value::as_bool) == Some(true),
    })
}

impl Notice {
    pub(crate) fn accepting_shutdown(&self) -> bool {
        self.reason == RouteCloseReason::DaemonShutdown && self.accepting
    }

    /// The daemon will restart this module, but serves it until it is ready.
    pub(crate) fn accepting_restart(&self) -> bool {
        self.reason != RouteCloseReason::DaemonShutdown && self.accepting
    }
}

/// `deadline_ms`, absolute Unix milliseconds, as a wall-clock time. A value this
/// platform's clock can't hold becomes "now": the deadline is a "no later than", so the
/// earliest reading is the safe one. subc-client-rs converts it the same way before
/// calling `on_draining`.
fn deadline_of(deadline_ms: u64) -> SystemTime {
    UNIX_EPOCH
        .checked_add(Duration::from_millis(deadline_ms))
        .unwrap_or_else(SystemTime::now)
}

/// Which stop a live module makes as its control connection ends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Row {
    /// The daemon keeps this module's containment for the next instance. Only the runs of
    /// Claude Code and Antigravity are sealed and their programs stopped; this module seals
    /// no other session's runs and stops no other host.
    KeepHosts,
    /// Close the Pi heads to new runs and dispatch, seal every active run under the
    /// runner's shutdown policy, then stop every host.
    StopHosts,
}

/// The stop row for the drain notice's `reason` (`None` when no notice came), given
/// whether this module's configuration says the daemon carries its containment across a
/// restart.
///
/// Only a `restart` with that setting on keeps the hosts. A `daemon_shutdown`
/// ends the containment even if the daemon would carry it on a module restart.
/// A daemon that predates the distinct shutdown notice can still send `restart`
/// inside a declared shutdown window. An unknown reason is terminal: it must not
/// leave hosts running for a module that isn't coming back.
pub(crate) fn row(reason: Option<&RouteCloseReason>, carry_containment: bool) -> Row {
    match reason {
        Some(RouteCloseReason::DaemonShutdown) => Row::StopHosts,
        Some(RouteCloseReason::Restart) if carry_containment => Row::KeepHosts,
        _ => Row::StopHosts,
    }
}

/// [`row`], made terminal when a restart would keep hosts the incoming instance can't adopt:
/// `differs` (asked only then) names why, each held host the next build would replace or
/// leave, or why the next build's answer can't be had
/// ([`crate::holder_launch::digest::next_instance_adopts`]). Such a host would stay unserved
/// beside the next instance, so this stop seals its runs and stops it now instead.
pub(crate) fn row_checked(
    reason: Option<&RouteCloseReason>,
    carry_containment: bool,
    differs: impl FnOnce() -> Vec<String>,
) -> Row {
    match row(reason, carry_containment) {
        Row::KeepHosts => {
            let differs = differs();
            if differs.is_empty() {
                Row::KeepHosts
            } else {
                tracing::warn!(target: "lifecycle", ?differs,
                    "the next instance can't adopt every held host; this restart stops the hosts");
                Row::StopHosts
            }
        }
        Row::StopHosts => Row::StopHosts,
    }
}

/// When a stop must be done: [`STOP_BOUND`] after `now`, the end of the control
/// connection.
///
/// A drain notice sets a deadline for the daemon's wait, not for sealing runs and
/// stopping hosts after the connection ends.
pub(crate) fn stop_deadline(now: Instant) -> Instant {
    now + STOP_BOUND
}

/// The drain notice this connection received, if any.
#[derive(Debug)]
pub(crate) struct Drain {
    state: Mutex<State>,
    /// Whether a notice came, for a start that must not go on once one has
    /// ([`Self::draining`]).
    noticed: tokio::sync::watch::Sender<bool>,
    /// Whether the daemon takes reports of what a restart waits for (`drain-waiting/v1`).
    takes_reports: std::sync::atomic::AtomicBool,
}

#[derive(Debug, Default)]
struct State {
    notice: Option<Notice>,
    runner: Weak<Runner>,
    personal: Weak<Runner>,
}

type Settle = crate::runner::shutdown_tools::Settle;

pub(crate) struct Settlements {
    managed: Option<Settle>,
    personal: Option<Settle>,
}

impl Settlements {
    pub(crate) async fn until(&self, deadline: Instant) {
        async fn settle(runner: Option<&Settle>, deadline: Instant) {
            if let Some(runner) = runner {
                runner.until(deadline).await;
            }
        }
        tokio::join!(biased; settle(self.managed.as_ref(), deadline), settle(self.personal.as_ref(), deadline));
    }

    pub(crate) async fn publish_unknown_until(&self, deadline: Instant) {
        async fn publish(runner: Option<&Settle>, deadline: Instant) {
            if let Some(runner) = runner {
                runner.publish_unknown_until(deadline).await;
            }
        }
        tokio::join!(biased; publish(self.managed.as_ref(), deadline), publish(self.personal.as_ref(), deadline));
    }
}

impl State {
    fn apply_notice(&self, runner: &Weak<Runner>, carries_hosts: bool) -> Option<Settle> {
        let notice = self.notice.as_ref()?;
        if notice.accepting_restart() {
            return None;
        }
        let runner = runner.upgrade()?;
        runner
            .set_restarting_with_hosts(carries_hosts && notice.reason == RouteCloseReason::Restart);
        runner.stop_waiting_for_providers();
        if !carries_hosts {
            runner.close_steer_replays();
        }
        if notice.reason == RouteCloseReason::DaemonShutdown {
            runner.begin_daemon_shutdown(notice.accepting)
        } else {
            None
        }
    }
}

impl Default for Drain {
    fn default() -> Self {
        Self {
            state: Mutex::new(State::default()),
            noticed: tokio::sync::watch::Sender::new(false),
            takes_reports: Default::default(),
        }
    }
}

impl Drain {
    /// Attach the runner before a held host can send it calls, even while the module's
    /// published runner surface is still starting. A notice may have arrived first.
    pub(crate) fn set_runner(&self, runner: &Arc<Runner>) {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        state.runner = Arc::downgrade(runner);
        // A notice before the runner was attached had no calls to wait for.
        state.apply_notice(&state.runner, true);
    }

    pub(crate) fn set_personal_runner(&self, runner: &Arc<Runner>) {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        state.personal = Arc::downgrade(runner);
        state.apply_notice(&state.personal, false);
    }

    pub(crate) fn runner(&self) -> Option<Arc<Runner>> {
        let state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        state.runner.upgrade()
    }

    pub(crate) fn set_takes_reports(&self, takes: bool) {
        self.takes_reports
            .store(takes, std::sync::atomic::Ordering::Relaxed);
    }

    pub(crate) fn takes_reports(&self) -> bool {
        self.takes_reports
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Record the notice and fence new tool calls on daemon shutdown. The caller waits
    /// for the returned settlement alongside the control reader. The stop itself runs
    /// after the control connection ends. A later notice replaces an earlier one.
    pub(crate) fn on_draining(&self, notice: Notice) -> Option<Settlements> {
        let remaining = notice
            .deadline
            .duration_since(SystemTime::now())
            .unwrap_or_default();
        let routes_wait_ms = remaining.as_millis();
        tracing::info!(target: "lifecycle", reason = ?notice.reason, notice.accepting, routes_wait_ms,
            "the daemon is draining this module");
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        state.notice = Some(notice);
        let managed = state.apply_notice(&state.runner, true);
        let personal = state.apply_notice(&state.personal, false);
        self.noticed.send_replace(true);
        (managed.is_some() || personal.is_some()).then_some(Settlements { managed, personal })
    }

    /// Once the daemon has sent a drain notice.
    pub(crate) async fn draining(&self) {
        let mut noticed = self.noticed.subscribe();
        let _ = noticed.wait_for(|noticed| *noticed).await;
    }

    /// The latest drain notice, or `None` when the daemon sent none.
    pub(crate) fn notice(&self) -> Option<Notice> {
        self.state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .notice
            .clone()
    }
}

#[cfg(test)]
mod tests;
