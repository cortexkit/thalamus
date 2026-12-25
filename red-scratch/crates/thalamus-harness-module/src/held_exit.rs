//! The holder's recorded exit reason, as the runner's held-host endings read it
//! (`runner::held_ends::HeldExit`). The runner doesn't depend on the holder, so the module
//! converts the holder's reason here.
use crate::runner::held_ends::HeldExit;
use thalamus_holder::record::ExitReason;

/// `reason` as the runner's held-host endings name it.
pub(crate) fn held_exit(reason: ExitReason) -> HeldExit {
    match reason {
        ExitReason::HostExited => HeldExit::HostExited,
        ExitReason::KeeperLost => HeldExit::KeeperLost,
        ExitReason::Stopped => HeldExit::Stopped,
        ExitReason::OrphanStop => HeldExit::OrphanStop,
    }
}

/// The reason a run ends with when its host ended as the holder recorded or reported
/// `exit` ([`crate::runner::held_ends::reason_of`]).
pub(crate) fn reason_of(exit: Option<ExitReason>) -> &'static str {
    crate::runner::held_ends::reason_of(exit.map(held_exit))
}
