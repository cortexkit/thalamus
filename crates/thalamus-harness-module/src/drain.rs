//! What a stop does to this module's hosts and runs, decided from the daemon's drain
//! notice.
//!
//! Before every stop the daemon sends `module.draining {reason, deadline_ms}` on the
//! control connection. subc-client-rs hands that notice to `ModuleHandler::on_draining`,
//! but this module serves its control connection with its own frame loop
//! ([`crate::wire::serve_with_runner`]), which never runs the SDK's handler. So the loop
//! decodes the notice with [`decode`], which maps the reason with the SDK's own
//! [`RouteCloseReason::from_wire`], and hands it to [`Drain::on_draining`], which takes
//! the same arguments as `ModuleHandler::on_draining`.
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
//! already out a bounded chance to answer before the control connection ends.
//!
//! Either row must finish by [`stop_deadline`]: [`STOP_BOUND`] after the control
//! connection ended, whether or not a notice came. The notice's `deadline_ms` is not that
//! time. It says how long the daemon waits for this module's routes to go quiet before it
//! ends the connection, and the time the daemon gives the module to exit starts only then.

use crate::runner::Runner;
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use subc_client_rs::RouteCloseReason;
use tokio::time::Instant;

/// How long a stop may take to seal its runs and stop its hosts, from the end of the
/// control connection. It is shorter than the daemon's shortest wait for the module to
/// exit, so the stop's last writes are made before the daemon kills the module's process
/// group: the daemon waits its drain budget (30 s unless configured) after the GOODBYE of
/// a single module's stop or restart, and 25 s after it closed the connections at its own
/// shutdown.
pub(crate) const STOP_BOUND: Duration = Duration::from_secs(20);

/// The `op` of the daemon's drain notice, as `subc_protocol::session::ModuleControlCommand`
/// spells it.
const DRAINING_OP: &str = "module.draining";

/// One drain notice, in the form `ModuleHandler::on_draining` receives it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Notice {
    pub reason: RouteCloseReason,
    /// The wall-clock time until which the daemon waits for this module's routes to go
    /// quiet. After it, or as soon as they are quiet, the daemon ends the control
    /// connection. It is not the time by which the module must have exited
    /// ([`stop_deadline`]).
    pub deadline: SystemTime,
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
    })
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
    /// The daemon keeps this module's containment for the next instance. Only Claude
    /// Code's runs are sealed and its `claude` processes stopped; this module seals no
    /// other session's runs and stops no other host.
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
/// The drain notice's deadline plays no part. The daemon ends the connection at that
/// deadline, or a little before it, so a stop bounded by it would have no time left: its
/// runs would stay unsealed and its hosts would be left to their holders.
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
}

#[derive(Debug, Default)]
struct State {
    notice: Option<Notice>,
    runner: Weak<Runner>,
    connected: bool,
    settling: Option<tokio::task::JoinHandle<crate::runner::shutdown_tools::Counts>>,
}

impl State {
    fn settle_shutdown(&mut self) {
        let Some(notice) = self
            .notice
            .as_ref()
            .filter(|n| n.reason == RouteCloseReason::DaemonShutdown)
        else {
            return;
        };
        let Some(settle) = self
            .runner
            .upgrade()
            .and_then(|runner| runner.begin_daemon_shutdown())
        else {
            return;
        };
        if self.connected {
            let remaining = notice
                .deadline
                .duration_since(SystemTime::now())
                .unwrap_or_default();
            let deadline = Instant::now() + remaining.min(STOP_BOUND);
            self.settling = Some(tokio::spawn(async move { settle.until(deadline).await }));
        }
    }
}

/// If the daemon stops waiting early, the reader ends without waiting on any yield.
pub(crate) struct ControlConnection<'a>(&'a Drain);

impl Drop for ControlConnection<'_> {
    fn drop(&mut self) {
        let mut state = self.0.state.lock().unwrap_or_else(|p| p.into_inner());
        state.connected = false;
        if let Some(task) = state.settling.take() {
            task.abort();
        }
    }
}

impl Default for Drain {
    fn default() -> Self {
        Self {
            state: Mutex::new(State::default()),
            noticed: tokio::sync::watch::Sender::new(false),
        }
    }
}

impl Drain {
    pub(crate) fn connection(&self) -> ControlConnection<'_> {
        self.state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .connected = true;
        ControlConnection(self)
    }

    /// Attach the runner before a held host can send it calls, even while the module's
    /// published runner surface is still starting. A notice may have arrived first.
    pub(crate) fn set_runner(&self, runner: &Arc<Runner>) {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        state.runner = Arc::downgrade(runner);
        state.settle_shutdown();
    }

    /// The daemon has started draining this module, for `reason`, and waits until
    /// `deadline` at most for its routes to go quiet: this module's counterpart of
    /// `ModuleHandler::on_draining`. A daemon shutdown fences new tool calls now and
    /// settles existing calls in parallel with the control reader. The stop itself runs
    /// after the control connection ends. A later notice replaces an earlier one.
    pub(crate) fn on_draining(&self, reason: RouteCloseReason, deadline: SystemTime) {
        let remaining = deadline
            .duration_since(SystemTime::now())
            .unwrap_or_default();
        let routes_wait_ms = remaining.as_millis();
        tracing::info!(target: "lifecycle", ?reason, routes_wait_ms, "the daemon is draining this module");
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        state.notice = Some(Notice { reason, deadline });
        state.settle_shutdown();
        self.noticed.send_replace(true);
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
